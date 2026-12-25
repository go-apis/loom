package loom

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/google/uuid"
)

// What ResourceInspection.NextAction can say.
const (
	ResourceActionStart     = "start"     // Loom starts it, by the deadline if one is set
	ResourceActionReconcile = "reconcile" // Loom looks for the instance, or how it stands
	ResourceActionResolve   = "resolve"   // the deadline passed: an operator must establish what became of the start
	ResourceActionObserve   = "observe"   // it runs
	ResourceActionDecide    = "decide"    // it ended: the loop restarts or releases it
	ResourceActionRelease   = "release"   // it is to be stopped and released
	ResourceActionWait      = "wait"      // queued behind an earlier attempt, or barred
	ResourceActionDriver    = "driver"    // nobody can work on it here: an operator must register its driver
	// ResourceActionOperatorRelease is for a held attempt that no loop will
	// release: its loop has ended, or this build has none of that aggregate. An
	// operator must, with ReleaseResource, unless another build still has the loop.
	ResourceActionOperatorRelease = "operator_release"
)

// ResourceInspection is an operator's view of one attempt. It holds neither
// the spec nor the backend's identity of the instance. Its JSON, which
// GET /resources and list --json show, also leaves out Scope.InstallationID: an
// operator confirms that one from a record kept elsewhere, and must not be able
// to copy it from here.
type ResourceInspection struct {
	ResourceRecord
	Scope             ResourceScope  `json:"scope"`
	Incarnation       string         `json:"incarnation"`
	Aggregate         string         `json:"aggregate"`
	Namespace         string         `json:"namespace"`
	InstanceID        string         `json:"instance_id"`
	Notes             []ResourceNote `json:"notes,omitempty"` // not delivered to a successful look yet
	ClaimEpoch        uint64         `json:"claim_epoch"`
	BarrierGeneration uint64         `json:"barrier_generation"`
	NextAction        string         `json:"next_action,omitempty"` // empty once released
	LastConfirmedAt   *time.Time     `json:"last_confirmed_at,omitempty"`
	// Deadline is when a start's time runs out. An unresolved start passes
	// it without failing: from then on it needs an operator.
	Deadline *time.Time `json:"deadline,omitempty"`
	// EndingDeadline is set while the loop is ending, on what it still has to
	// release: when it is told that this takes too long.
	EndingDeadline *time.Time `json:"ending_deadline,omitempty"`
	// WaitsFor is the outside name of the attempt that is released before this
	// one. An instance's resources are released one at a time, the last opened
	// first, so one that cannot be stopped holds up those opened before it.
	WaitsFor string `json:"waits_for,omitempty"`
}

// MarshalJSON leaves the installation out of the scope.
func (r ResourceInspection) MarshalJSON() ([]byte, error) {
	type inspection ResourceInspection // without this method
	type scope struct {
		Service string `json:"service"`
		Driver  string `json:"driver"`
	}
	return json.Marshal(struct {
		inspection
		Scope scope `json:"scope"` // in place of the embedded one
	}{inspection(r), scope{r.Scope.Service, r.Scope.Driver}})
}

// Resources reads every retained attempt of one instance, by name and
// attempt. It authorizes nobody: expose it only to trusted operators.
func (c *Client) Resources(ctx context.Context, aggregate, namespace string, id uuid.UUID) ([]ResourceInspection, error) {
	if kept, err := c.readableResources(ctx); err != nil || !kept {
		return nil, err
	}
	in := loopInstance{aggregate, namespace, id}
	marks, err := c.resourceMarks(ctx, in)
	if err != nil {
		return nil, err
	}
	attempts, err := c.queryResourceAttempts(ctx, c.db, resourceInstanceIs+` ORDER BY name, attempt, seq`, c.resourceInstanceArgs(in)...)
	if err != nil {
		return nil, err
	}
	return c.inspectResources(ctx, attempts, map[loopInstance]map[string]resourceMark{in: marks})
}

// HeldResources reads every attempt of one driver that is not released, of
// all the service's instances, or of every driver if driver is empty. Like
// Resources it authorizes nobody.
func (c *Client) HeldResources(ctx context.Context, driver string) ([]ResourceInspection, error) {
	if kept, err := c.readableResources(ctx); err != nil || !kept {
		return nil, err
	}
	marks, err := c.heldResourceMarks(ctx)
	if err != nil {
		return nil, err
	}
	// A successor queues behind its predecessor whatever driver that has, so
	// read them all.
	attempts, err := c.queryResourceAttempts(ctx, c.db, `installation=$1 AND service=$2 AND status<>'released'
		ORDER BY aggregate_type, namespace, aggregate_id, name, attempt, seq`, c.resourceInstallation(), c.reg.Service)
	if err != nil {
		return nil, err
	}
	all, err := c.inspectResources(ctx, attempts, marks)
	if err != nil || driver == "" {
		return all, err
	}
	return slices.DeleteFunc(all, func(r ResourceInspection) bool { return r.Scope.Driver != driver }), nil
}

// heldResourceMarks reads the mark of every resource with an attempt that is
// not released.
func (c *Client) heldResourceMarks(ctx context.Context) (map[loopInstance]map[string]resourceMark, error) {
	rows, err := c.db.Query(ctx, `SELECT aggregate_type, namespace, aggregate_id, name, last_attempt, barred, barrier_generation
		FROM loom_resource_owners mark WHERE installation=$1 AND service=$2 AND EXISTS (SELECT 1 FROM loom_resources held
			WHERE held.installation=mark.installation AND held.service=mark.service AND held.aggregate_type=mark.aggregate_type
			AND held.namespace=mark.namespace AND held.aggregate_id=mark.aggregate_id AND held.name=mark.name AND held.status<>'released')`,
		c.resourceInstallation(), c.reg.Service)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	marks := map[loopInstance]map[string]resourceMark{}
	for rows.Next() {
		var in loopInstance
		var name string
		var m resourceMark
		if err := rows.Scan(&in.aggregate, &in.namespace, &in.id, &name, &m.lastAttempt, &m.barred, &m.generation); err != nil {
			return nil, err
		}
		if marks[in] == nil {
			marks[in] = map[string]resourceMark{}
		}
		marks[in][name] = m
	}
	return marks, rows.Err()
}

// inspectResources describes attempts, each after the earlier ones of its
// name. marks must have been read before them.
func (c *Client) inspectResources(ctx context.Context, attempts []resourceAttempt, marks map[loopInstance]map[string]resourceMark) ([]ResourceInspection, error) {
	now, err := c.agentClock(ctx, c.db)
	if err != nil {
		return nil, err
	}
	endings, err := c.openResourceEndings(ctx, attempts)
	if err != nil {
		return nil, err
	}
	// Read after the attempts, and in one statement of its own, so that a loop
	// which ended in between does not leave its attempts looking abandoned.
	loopless, err := c.looplessAmong(ctx, attempts)
	if err != nil {
		return nil, err
	}
	out := make([]ResourceInspection, 0, len(attempts))
	type resource struct {
		in   loopInstance
		name string
	}
	held := map[resource]bool{} // those with an unreleased attempt so far
	releasing := map[loopInstance]resourceAttempt{}
	for _, a := range attempts {
		if first := releasing[a.instance]; a.desired == resourceRelease && a.status != ResourceReleased && a.seq > first.seq {
			releasing[a.instance] = a
		}
	}
	for _, a := range attempts {
		in, this := a.instance, resource{a.instance, a.name}
		mark := marks[in][a.name]
		r := ResourceInspection{
			ResourceRecord: a.record(held[this] && a.status == ResourceRequested, mark.barred),
			Scope:          a.key(c.reg.Service).Scope,
			Incarnation:    a.incarnation.String(), Aggregate: in.aggregate, Namespace: in.namespace, InstanceID: in.id.String(),
			ClaimEpoch: uint64(a.claimEpoch), BarrierGeneration: uint64(mark.generation),
			LastConfirmedAt: a.observedAt, Deadline: c.resourceDeadline(a),
		}
		for _, n := range a.notes {
			r.Notes = append(r.Notes, n.public())
		}
		r.NextAction = a.nextAction(r.Queued || mark.barred || mark.generation != a.barrier, r.Deadline, now)
		switch {
		case r.NextAction != "" && c.resourceDrivers[a.driver] == nil:
			r.NextAction = ResourceActionDriver // without it no release can be confirmed either
		case a.desired == resourceHold && a.status != ResourceReleased && loopless[a.outside]:
			r.NextAction = ResourceActionOperatorRelease
		}
		if first := releasing[in]; a.desired == resourceRelease && a.status != ResourceReleased && a.seq < first.seq {
			r.WaitsFor = first.outside
		}
		if at, ok := endings[in]; ok && a.status != ResourceReleased {
			r.EndingDeadline = &at
		}
		held[this] = held[this] || a.status != ResourceReleased
		out = append(out, r)
	}
	return out, nil
}

// looplessAmong answers the outside names of the held attempts that no loop
// will release, if any of these can be one. They are of one instance or of all.
func (c *Client) looplessAmong(ctx context.Context, attempts []resourceAttempt) (map[string]bool, error) {
	i := slices.IndexFunc(attempts, func(a resourceAttempt) bool { return a.desired == resourceHold && a.status != ResourceReleased })
	if i < 0 {
		return nil, nil
	}
	only := &attempts[i].instance
	if slices.ContainsFunc(attempts, func(a resourceAttempt) bool { return a.instance != *only }) {
		only = nil
	}
	all, err := c.looplessResources(ctx, only)
	if err != nil {
		return nil, err
	}
	names := make(map[string]bool, len(all))
	for _, r := range all {
		names[r.outside] = true
	}
	return names, nil
}

// openResourceEndings reads the deadline of each ending under way, if any of
// the attempts can belong to one.
func (c *Client) openResourceEndings(ctx context.Context, attempts []resourceAttempt) (map[loopInstance]time.Time, error) {
	if !slices.ContainsFunc(attempts, func(a resourceAttempt) bool { return a.desired == resourceRelease && a.status != ResourceReleased }) {
		return nil, nil
	}
	rows, err := c.db.Query(ctx, `SELECT aggregate_type, namespace, aggregate_id, deadline FROM loom_resource_endings
		WHERE installation=$1 AND service=$2 AND escalated_at IS NULL AND completed_at IS NULL`, c.resourceInstallation(), c.reg.Service)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	endings := map[loopInstance]time.Time{}
	for rows.Next() {
		var in loopInstance
		var deadline time.Time
		if err := rows.Scan(&in.aggregate, &in.namespace, &in.id, &deadline); err != nil {
			return nil, err
		}
		endings[in] = deadline
	}
	return endings, rows.Err()
}

func (a resourceAttempt) nextAction(withheld bool, deadline *time.Time, now time.Time) string {
	switch {
	case a.status == ResourceReleased:
		return ""
	case a.uncertainStart && deadline != nil && !now.Before(*deadline):
		return ResourceActionResolve
	case a.uncertainStart:
		return ResourceActionReconcile
	case a.desired == resourceRelease:
		return ResourceActionRelease
	case a.status == ResourceRequested && withheld:
		return ResourceActionWait
	case a.status == ResourceRequested:
		return ResourceActionStart
	case a.status == ResourceRunning:
		return ResourceActionObserve
	case a.status == ResourceStarting, a.status == ResourceUnknown:
		return ResourceActionReconcile
	}
	return ResourceActionDecide
}

// resourceDeadline is when the time to start an attempt ends: nil before its
// first try and once the start is settled. An uncertain start with no try on
// record, in a restored store, counts from when it opened.
func (c *Client) resourceDeadline(a resourceAttempt) *time.Time {
	from := a.firstStartAt
	if a.uncertainStart && from == nil {
		from = &a.openedAt
	}
	if from == nil || !a.uncertainStart && a.status != ResourceRequested {
		return nil
	}
	at := from.Add(c.resourceStartTimeout(a))
	return &at
}
