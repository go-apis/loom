package loom

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// What is open on one workflow instance, as an operator reviews it before a
// migration (workflow_migration.go) and as the record of one keeps it.

// OpenItem is one piece of open work. The fields that its kind lacks are empty.
type OpenItem struct {
	// Name is that of the approval, agent request, resource or effect, the ID
	// of the operation, and for a stored command the type of the command.
	Name string `json:"name"`
	// Owner is the role that an approval asks, and for a stored command where
	// it is stored: "timer", "batch" or "plan".
	Owner  string `json:"owner,omitempty"`
	Status string `json:"status,omitempty"`
	// Attempt is that of an agent request or a resource, Revision that of an
	// operation's run, and Version that of the look that advances the operation,
	// or of the stored command.
	Attempt  int   `json:"attempt,omitempty"`
	Revision int64 `json:"revision,omitempty"`
	Version  int   `json:"version,omitempty"`
	// Asked is when an approval was asked for, and Deadline when an approval or
	// an agent request ends, or a stored command is due or expires.
	Asked    *time.Time `json:"asked,omitempty"`
	Deadline *time.Time `json:"deadline,omitempty"`
}

// WorkflowOpen is the open work of an instance. For the record of a delivery it
// has only Effects.
type WorkflowOpen struct {
	// Waits leaves out those that belong to an approval, agent request or
	// operation listed here, and the one of a park or hold (LoopParkedWait).
	Waits     []Wait     `json:"waits,omitempty"`
	Approvals []OpenItem `json:"approvals,omitempty"`
	Agents    []OpenItem `json:"agents,omitempty"`
	// Resources are the attempts that are not released.
	Resources []OpenItem `json:"resources,omitempty"`
	// Operations are those whose plan is frozen and that have not joined. One that
	// no look has advanced yet has the Revision 0.
	Operations []OpenItem `json:"operations,omitempty"`
	// Commands are the stored commands for the instance: timers, batches and
	// plans of a command. They are not the workflow's, and need no naming.
	Commands []OpenItem `json:"commands,omitempty"`
	// Effects are those that a delivery to a process has begun.
	Effects []OpenItem `json:"effects,omitempty"`
}

func (o WorkflowOpen) own() WorkflowOpen {
	o.Waits = slices.Clone(o.Waits)
	for _, items := range []*[]OpenItem{&o.Approvals, &o.Agents, &o.Resources, &o.Operations, &o.Commands, &o.Effects} {
		*items = slices.Clone(*items)
		for i := range *items {
			item := &(*items)[i]
			item.Asked, item.Deadline = copied(item.Asked), copied(item.Deadline)
		}
	}
	return o
}

// copied is a pointer to a copy of what p points to.
func copied[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// WorkflowInspection is an instance with all that is open on it.
type WorkflowInspection struct {
	LoopDue
	Open WorkflowOpen `json:"open"`
	// Token stands for what was read, for WorkflowMigrationRequest.Token. It
	// changes with the instance's events, input, waits, failures, version and
	// hold, and with its open approvals, agent requests, resources and
	// operations. A look that changes none of these leaves it, and so does a
	// stored command.
	Token string `json:"token"`
}

// InspectWorkflow reads one instance of a @loop, everything open on it, and the
// token that a migration of it needs. ok is false if it has no loop row. As with
// LoopDue, the caller authorizes the scope and what is shown of the answer.
func (c *Client) InspectWorkflow(ctx context.Context, ref ChildRef) (out WorkflowInspection, ok bool, err error) {
	if out.LoopDue, ok, err = c.LoopDue(ctx, ref.Aggregate, ref.Namespace, ref.ID); err != nil || !ok {
		return WorkflowInspection{}, false, err
	}
	s, ok, err := c.readWorkflow(ctx, c.db, loopInstance{ref.Aggregate, ref.Namespace, ref.ID})
	if err != nil || !ok {
		return WorkflowInspection{}, false, err
	}
	out.Open, out.Token = s.Open, s.token()
	return out, true, nil
}

// workflowSnapshot is what a token stands for. It has no time of a look and no
// text that a build restates, since neither is a change of the instance.
type workflowSnapshot struct {
	Version                      int
	Event, Outside               int64 // in microseconds
	EventVersion, OutsideVersion int64
	Wake                         int64
	Notes, Fired                 string
	Failures                     int
	Parked, Held                 bool
	Failure                      string // of an instance that is not held
	Ending                       bool   // LookDone is releasing its resources
	Log                          int    // the version of the last event in the log
	Open                         WorkflowOpen

	waits  []Wait // all of them, as they are on the row
	missed bool   // the last event is not noted on the row (eventMissed)
}

func (s workflowSnapshot) token() string {
	s.Open.Commands = nil // not the workflow's, and a timer may fire at any time
	raw, err := json.Marshal(s)
	if err != nil {
		panic(fmt.Sprintf("loom: a workflow snapshot is plain data: %v", err))
	}
	return fmt.Sprintf("%x", sha256.Sum256(raw))[:32]
}

// fence is the token without what the commands and releases of a migration
// change themselves in its transaction. An event from anywhere else is in
// Outside as well, or a build without the loop has appended it
// (workflowMigration.appended).
func (s workflowSnapshot) fence() string {
	s.Event, s.EventVersion, s.Log, s.Open.Resources = 0, 0, 0, nil
	return s.token()
}

func unixMicros(t *time.Time) int64 {
	if t == nil {
		return 0
	}
	return t.UnixMicro()
}

// eventMissed reads the version of an instance's last event, and whether it came after
// the last one that its row, which is $1 to $4 of args, has noted: a build without the
// loop appends events and notes none. Whatever creates a row notes the events that are in
// the log by then. Only a wait in v0.223.0 did not. Its row has no event_at until the next
// event, and there an event is missed if it came after the row, or after its last look.
func eventMissed(ctx context.Context, q querier, args ...any) (last int, missed bool, err error) {
	var (
		at            time.Time
		noted, looked *time.Time
	)
	err = q.QueryRow(ctx, `SELECT e.version, e.at, d.event_at, d.looked_at
		FROM loom_events e JOIN loom_loop_due d ON d.service=e.service AND d.aggregate_type=e.aggregate_type AND d.namespace=e.namespace AND d.aggregate_id=e.aggregate_id
		WHERE e.service=$1 AND e.aggregate_type=$2 AND e.namespace=$3 AND e.aggregate_id=$4 ORDER BY e.version DESC LIMIT 1`, args...).Scan(&last, &at, &noted, &looked)
	if errors.Is(err, ErrNoRows) {
		return 0, false, nil
	}
	if noted == nil {
		noted = looked
	}
	return last, err == nil && (noted == nil || at.After(*noted)), err
}

// readWorkflow reads an instance and its open work. Whatever changes these in
// another transaction locks the loop row too, but for resources, stored commands
// and the events of a build without the loop. So with that row locked by q it is
// what stands until q commits.
func (c *Client) readWorkflow(ctx context.Context, q querier, in loopInstance) (s workflowSnapshot, found bool, err error) {
	var (
		version             *int
		event, outside      *time.Time
		waits, notes, fired []byte
		failureRaw, holdRaw []byte
		instance            = []any{c.reg.Service, in.aggregate, in.namespace, in.id}
		instanceIs          = ` WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`
	)
	err = q.QueryRow(ctx, `
		SELECT definition_version, event_at, outside_at, coalesce(event_version,0), coalesce(outside_version,0), wake_version,
		       child_notes, deadlines_fired, waits, failures, parked, workflow_failure, version_hold FROM loom_loop_due`+instanceIs, instance...).
		Scan(&version, &event, &outside, &s.EventVersion, &s.OutsideVersion, &s.Wake, &notes, &fired, &waits, &s.Failures, &s.Parked, &failureRaw, &holdRaw)
	if errors.Is(err, ErrNoRows) {
		return s, false, nil
	}
	if err != nil {
		return s, false, err
	}
	s.Version, s.Event, s.Outside, s.Notes, s.Fired = versionOf(version), unixMicros(event), unixMicros(outside), string(notes), string(fired)
	hold, err := storedHold(holdRaw, s.Parked, failureRaw)
	if err != nil {
		return s, false, err
	}
	if s.Log, s.missed, err = eventMissed(ctx, q, instance...); err != nil {
		return s, false, err
	}
	if s.Held = hold != nil; !s.Held {
		s.Failure = string(failureRaw)
	}
	if err := json.Unmarshal(waits, &s.waits); err != nil {
		return s, false, fmt.Errorf("loom: invalid workflow wait metadata: %w", err)
	}

	list := func(into *[]OpenItem, scan func(ScanRow, *OpenItem) error, query string, args ...any) error {
		rows, err := q.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		*into, err = collectRows(rows, func(row ScanRow) (o OpenItem, err error) { return o, scan(row, &o) })
		return err
	}
	at := func(t time.Time) *time.Time { t = t.UTC(); return &t }
	open := &s.Open
	if err := list(&open.Approvals, func(row ScanRow, o *OpenItem) error {
		var asked, deadline time.Time
		err := row.Scan(&o.Name, &o.Owner, &o.Status, &asked, &deadline)
		o.Asked, o.Deadline = at(asked), at(deadline)
		return err
	}, `SELECT name, role, status, asked_at, deadline FROM loom_approvals`+instanceIs+` AND status='`+ApprovalOpen+`' ORDER BY name`, instance...); err != nil {
		return s, false, err
	}
	if err := list(&open.Agents, func(row ScanRow, o *OpenItem) error {
		var deadline time.Time
		err := row.Scan(&o.Name, &o.Status, &o.Attempt, &deadline)
		o.Deadline = at(deadline)
		return err
	}, `SELECT name, status, attempt, deadline FROM loom_agents`+instanceIs+` AND status='`+AgentRequested+`' ORDER BY name`, instance...); err != nil {
		return s, false, err
	}
	if err := list(&open.Operations, func(row ScanRow, o *OpenItem) error { return row.Scan(&o.Name, &o.Revision, &o.Version) }, `
		SELECT p.operation_id, coalesce(r.revision, 0), `+planVersionSQL+` FROM loom_operation_plans p LEFT JOIN `+planRunSQL+`
		WHERE p.service=$1 AND p.aggregate_type=$2 AND p.namespace=$3 AND p.aggregate_id=$4 AND `+planOpenSQL+` ORDER BY p.operation_id`, instance...); err != nil {
		return s, false, err
	}
	// The store says what is held, whatever this build's schema declares.
	kept, err := c.findStoredResources(ctx, q, "")
	if err != nil {
		return s, false, err
	}
	if kept {
		if err := list(&open.Resources, func(row ScanRow, o *OpenItem) error {
			var desired string
			err := row.Scan(&o.Name, &o.Attempt, &desired, &o.Status)
			if desired == resourceRelease {
				o.Status = ResourceStopping
			}
			return err
		}, `SELECT name, attempt, desired, status FROM loom_resources`+instanceIs+` AND status<>'released' ORDER BY name, attempt`, instance...); err != nil {
			return s, false, err
		}
		if err := q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_resource_endings`+instanceIs+` AND escalated_at IS NULL AND completed_at IS NULL)`,
			instance...).Scan(&s.Ending); err != nil {
			return s, false, err
		}
	}
	args := []any{c.reg.Service, in.namespace, in.id.String(), retryTimerType}
	bind := func(arg any) string { args = append(args, arg); return "$" + strconv.Itoa(len(args)) }
	asked, err := c.askedCommands(ctx, q)
	if err != nil {
		return s, false, err
	}
	isAsked, asks := c.isAsked(asked, bind), c.timerSQL()
	// One query each: SQLite does not say that a column of a UNION is a time.
	for _, stored := range []struct {
		kind, query string
		args        []any
	}{
		{"batch", `SELECT i.command_type, i.command_version, NULL FROM loom_batch_items i
			JOIN loom_batches b ON b.service=i.service AND b.id=i.batch_id AND b.status='running'
			WHERE i.service=$1 AND i.status IN ('pending','working') AND ` + c.member(`i.command`, `aggregate_id`) + `=$3 AND ` + c.member(`i.command`, `namespace`) + `=$2
			ORDER BY i.command_type, i.batch_id`, args[:3]},
		{"plan", `SELECT command_type, command_version, expires_at FROM loom_plans
			WHERE service=$1 AND namespace=$2 AND target_id::text=$3 ORDER BY command_type, id`, args[:3]},
		{"timer", `SELECT command_type, command_version, fire_at FROM loom_timers
			WHERE service=$1 AND ` + asks.namespace + `=$2 AND command_type<>$4 AND ` + asks.target + `=$3 AND NOT ` + isAsked + `
			ORDER BY command_type, key`, args},
	} {
		var found []OpenItem
		if err := list(&found, func(row ScanRow, o *OpenItem) error {
			var due *time.Time
			err := row.Scan(&o.Name, &o.Version, &due)
			if o.Owner = stored.kind; due != nil {
				o.Deadline = at(*due)
			}
			return err
		}, stored.query, stored.args...); err != nil {
			return s, false, err
		}
		open.Commands = append(open.Commands, found...)
	}
	if len(asked) > 0 || c.pool == nil { // each timer of these, since only the command itself says where it goes
		args = []any{c.reg.Service, in.namespace, in.id.String()}
		which := asks.target + ` = ''` // the index has these
		if len(asked) > 0 {
			which = c.isAsked(asked, bind)
		}
		var found []OpenItem
		if err := list(&found, func(row ScanRow, o *OpenItem) error {
			var due time.Time
			var command []byte
			var is bool
			if err := row.Scan(&o.Name, &o.Version, &due, &command, &is); err != nil {
				return err
			}
			o.Owner, o.Deadline = "timer", at(due)
			if namespace, id, ok := c.storedTarget(o.Name, o.Version, command); ok {
				is = namespace == in.namespace && id == in.id
			}
			if !is {
				*o = OpenItem{}
			}
			return nil
		}, `SELECT command_type, command_version, fire_at, command, `+asks.namespace+`=$2 AND `+asks.target+`=$3 FROM loom_timers
			WHERE service=$1 AND `+which+` ORDER BY command_type, key`, args...); err != nil {
			return s, false, err
		}
		open.Commands = append(open.Commands, slices.DeleteFunc(found, func(o OpenItem) bool { return o.Name == "" })...)
	}
	// Another aggregate may have an instance of the same ID, and a ledger a transfer.
	open.Commands = slices.DeleteFunc(open.Commands, func(o OpenItem) bool {
		agg, _ := c.reg.aggregateForCommand(o.Name)
		return agg != nil && agg.Name != in.aggregate || agg == nil && c.reg.ledgerForCommand(o.Name) != nil
	})

	managed := map[string]bool{LoopParkedWait: true}
	for _, o := range open.Approvals {
		managed[approvalWait(o.Name)] = true
	}
	for _, o := range open.Agents {
		managed[AgentWait(o.Name)] = true
	}
	for _, o := range open.Operations {
		managed[operationWaitPrefix+o.Name] = true
	}
	for _, w := range s.waits {
		if !managed[w.Name] {
			w.Deadline = w.Deadline.UTC()
			open.Waits = append(open.Waits, w)
		}
	}
	return s, true, nil
}

// WorkflowRecord is what loom_workflow_audit keeps of a hold, a release or a
// migration of an instance or a delivery. It outlives the instance's loop.
type WorkflowRecord struct {
	ID int64 `json:"id,omitempty"`
	// Action is "hold", "release" or "migrate". Outcome is "done", or
	// "refused" for a migration that changed nothing else. Error is why.
	Action   string   `json:"action"`
	Outcome  string   `json:"outcome"`
	Instance ChildRef `json:"instance"`
	// Process and Event name a delivery. Instance is then that of its event.
	Process string `json:"process,omitempty"`
	Event   string `json:"event,omitempty"`
	From    int    `json:"from"`
	To      int    `json:"to,omitempty"`
	Actor   string `json:"actor,omitempty"`
	Reason  string `json:"reason,omitempty"`
	Error   string `json:"error,omitempty"`
	// Release and Generation are those of the build that did it.
	Release    int64 `json:"release"`
	Generation int64 `json:"generation"`
	// Before and After are what was open around a migration.
	Before *WorkflowOpen `json:"open_before,omitempty"`
	After  *WorkflowOpen `json:"open_after,omitempty"`
	At     time.Time     `json:"at"`
}

const (
	workflowMigrate = "migrate"
	workflowDone    = "done"
	workflowRefused = "refused"
)

// writeWorkflowRecord adds a record, with this build's release and generation.
func (c *Client) writeWorkflowRecord(ctx context.Context, q executor, r WorkflowRecord) error {
	open := [2][]byte{}
	for i, o := range []*WorkflowOpen{r.Before, r.After} {
		if o == nil {
			continue
		}
		var err error
		if open[i], err = json.Marshal(o); err != nil {
			return err
		}
	}
	_, err := q.Exec(ctx, `
		INSERT INTO loom_workflow_audit (service, action, outcome, aggregate_type, namespace, aggregate_id, process, event_key,
			from_version, to_version, actor, reason, error, release, generation, open_before, open_after, at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,NULLIF($10,0),$11,$12,$13,$14,$15,$16,$17,$18)`,
		c.reg.Service, r.Action, r.Outcome, r.Instance.Aggregate, r.Instance.Namespace, r.Instance.ID, r.Process, r.Event,
		r.From, r.To, r.Actor, r.Reason, r.Error, c.release, max(c.gen.n, 0), open[0], open[1], r.At)
	return err
}

// WorkflowRecords reads the records of an instance in the order they were made,
// also after its LookDone: its own, and those of the deliveries of its events.
// Start after zero and go on after the last ID. Limit is from 1 to 1000. The
// caller authorizes the scope, and the errors are for operators.
func (c *Client) WorkflowRecords(ctx context.Context, ref ChildRef, after int64, limit int) ([]WorkflowRecord, error) {
	if after < 0 || limit < 1 || limit > 1000 || ref.ID == uuid.Nil {
		return nil, errors.New("loom: reading workflow records needs an instance, a nonnegative ID and a limit from 1 to 1000")
	}
	rows, err := c.db.Query(ctx, `
		SELECT id, action, outcome, process, event_key, from_version, coalesce(to_version,0), actor, reason, error, release, generation, open_before, open_after, at
		FROM loom_workflow_audit WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND id>$5 ORDER BY id LIMIT $6`,
		c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, after, limit)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, func(row ScanRow) (WorkflowRecord, error) {
		r := WorkflowRecord{Instance: ref}
		var before, after []byte
		if err := row.Scan(&r.ID, &r.Action, &r.Outcome, &r.Process, &r.Event, &r.From, &r.To, &r.Actor, &r.Reason, &r.Error,
			&r.Release, &r.Generation, &before, &after, &r.At); err != nil {
			return r, err
		}
		r.At = r.At.UTC()
		for raw, into := range map[*[]byte]**WorkflowOpen{&before: &r.Before, &after: &r.After} {
			if len(*raw) > 0 {
				if err := json.Unmarshal(*raw, into); err != nil {
					return r, fmt.Errorf("loom: invalid workflow record %d: %w", r.ID, err)
				}
			}
		}
		return r, nil
	})
}
