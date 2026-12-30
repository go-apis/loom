package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// What a look says about its resources (spec §4), and how a turn commits it
// (§6.2). A look only stages intents. The runtime writes them, and drops the
// notes the look was given, in the transaction that settles the look and
// commits its commands. No driver is called here beyond pure validation.

const resourceRestart = "restart"

var (
	errResourceConflict   = errors.New("loom: conflicting intents for one resource in one look")
	errResourceUnresolved = errors.New("loom: resource restart refused while an earlier attempt's start or cleanup is unresolved")
)

// ErrResourcesDisabled refuses to hold, restart or release a resource, or to
// administer any, on a client with Config.ResourcesDisabled.
var ErrResourcesDisabled error = errResourcesDisabled

const errResourcesDisabled = resourceRequestError("loom: resource management is disabled on this client (Config.ResourcesDisabled)")

// ResourceIntent is one Hold, Restart or Release a look made.
type ResourceIntent struct {
	Name   string
	Action string          // "hold", "restart" or "release"
	Spec   json.RawMessage // validated; none for a release
}

type resourceIntent struct {
	ResourceIntent
	driver    string
	canonical []byte // the spec, for comparing two intents
	barrier   int64  // the barrier generation the look decided on
}

// lookResources is what Hold, Restart and Release need to know, and what
// they and the runner stage for settlement.
type lookResources struct {
	disabled bool // Config.ResourcesDisabled
	defs     []ResourceDef
	drivers  map[string]ResourceDriver
	refs     map[string]struct{}
	marks    map[string]resourceMark
	lost     map[string]string // the unregistered driver of a held attempt, by resource
	retired  map[string]bool   // resources with a superseded attempt, not released yet

	intents  []resourceIntent
	conflict error
	given    []givenResourceNotes
}

// givenResourceNotes names the notes of one attempt the look was given.
type givenResourceNotes struct {
	attempt resourceAttempt
	ids     []string
}

// Hold wants the instance's declared resource of that name held. It opens
// the first attempt, or the next one once every earlier one is released. For
// an unreleased attempt it does nothing: that attempt keeps the spec it was
// opened with, and only Restart takes another. An exited resource is not
// started again by a Hold.
//
// Hold, Restart and Release record an intent, committed with the look's
// commands. They fail outside a look, for an undeclared name and for a
// second, different intent for the same name, which also fails the look.
// Hold and Restart fail for an invalid spec or while an operator bars the
// resource, and cannot be combined with LookDone. All three fail with
// ErrResourcesDisabled on a client with Config.ResourcesDisabled.
func Hold(ctx context.Context, name string, spec any) error {
	return sayResource(ctx, "Hold", resourceHold, name, spec)
}

// Restart releases the current attempt, stopping it if it still runs, and
// opens the next one from spec. The next one stays queued until every earlier
// attempt is released. Restart is refused while an earlier attempt's start or
// cleanup is unresolved, so there is at most one queued attempt.
func Restart(ctx context.Context, name string, spec any) error {
	return sayResource(ctx, "Restart", resourceRestart, name, spec)
}

// Release wants the resource of that name stopped, and cancels an attempt
// that has not started. Releasing what is not held does nothing.
func Release(ctx context.Context, name string) error {
	return sayResource(ctx, "Release", resourceRelease, name, nil)
}

func sayResource(ctx context.Context, call, action, name string, spec any) error {
	s, ok := ctx.Value(lookSaidKey{}).(*lookSaid)
	if !ok {
		return fmt.Errorf("loom: %s outside a look: a resource is held by a @loop aggregate's look", call)
	}
	r := &s.resources
	i := slices.IndexFunc(r.defs, func(d ResourceDef) bool { return d.Name == name })
	if i < 0 {
		return fmt.Errorf("loom: %s: the aggregate declares no resource %q", call, name)
	}
	if r.disabled {
		return fmt.Errorf("loom: %s %s: %w", call, name, ErrResourcesDisabled)
	}
	intent := resourceIntent{
		ResourceIntent: ResourceIntent{Name: name, Action: action},
		driver:         r.defs[i].Driver, barrier: r.marks[name].generation,
	}
	if action != resourceRelease {
		var err error
		if intent.Spec, err = validateResourceSpec(r.drivers[intent.driver], r.refs, spec); err == nil {
			intent.canonical, err = canonicalResourceJSON(intent.Spec)
		}
		if err != nil {
			return fmt.Errorf("loom: %s %s: %w", call, name, err)
		}
	}
	for _, said := range r.intents {
		if said.Name != name {
			continue
		}
		if said.Action == action && bytes.Equal(said.canonical, intent.canonical) {
			return nil
		}
		r.conflict = fmt.Errorf("%w: %s was to %s and to %s", errResourceConflict, name, said.Action, action)
		return r.conflict
	}
	if action != resourceRelease {
		barred := r.marks[name].barred
		for _, held := range LookingAt(ctx).Resources {
			if held.Name != name {
				continue
			}
			barred = barred || held.Blocked
			if driver := r.lost[name]; action == resourceRestart && driver != "" {
				return fmt.Errorf("loom: %s %s: %w", call, name, lostResourceDriver(driver))
			}
			if action == resourceRestart && (held.Queued || r.retired[name] || unresolvedResource(held.Status)) {
				return fmt.Errorf("loom: %s %s: %w", call, name, errResourceUnresolved)
			}
		}
		if barred {
			return fmt.Errorf("loom: %s %s: %w", call, name, errResourceBarred)
		}
	}
	r.intents = append(r.intents, intent)
	return nil
}

// lostResourceDriver refuses a restart: nobody could stop the attempt that
// runs, and the next one would wait behind it without end.
func lostResourceDriver(driver string) error {
	return fmt.Errorf("%w: it is held by driver %q, which is not registered", errResourceUnresolved, driver)
}

func unresolvedResource(status string) bool {
	return status == ResourceStarting || status == ResourceUnknown || status == ResourceStopping
}

// validate refuses what cannot be settled, before any command runs.
func (r *lookResources) validate(done bool) error {
	if r.conflict != nil {
		return r.conflict
	}
	if done && slices.ContainsFunc(r.intents, func(i resourceIntent) bool { return i.Action != resourceRelease }) {
		return errors.New("loom: a completed look cannot hold or restart a resource")
	}
	return nil
}

// Resource is the oldest attempt of that name not yet released, or the last
// released one if none remains.
func (l Looking) Resource(name string) (ResourceRecord, bool) {
	var last ResourceRecord
	found := false
	for _, r := range l.Resources {
		if r.Name != name {
			continue
		}
		if r.Status != ResourceReleased {
			return r, true
		}
		last, found = r, true
	}
	return last, found
}

// --- the runtime ---

// neverClaimed reports that no worker can have acted on the attempt.
func (a resourceAttempt) neverClaimed() bool {
	return a.status == ResourceRequested && a.claimEpoch == 0 && !a.uncertainStart
}

// record is the attempt's public view. An observed state says stopping once
// release is wanted; an unsettled start stays visible as such.
func (a resourceAttempt) record(queued, blocked bool) ResourceRecord {
	status := a.status
	if a.desired == resourceRelease && status != ResourceReleased && !unresolvedResource(status) {
		status = ResourceStopping
	}
	return ResourceRecord{
		Name: a.name, Attempt: a.attempt, Outside: a.outside, Queued: queued, Blocked: blocked, Status: status,
		Last: a.last, Error: a.err, ErrorDetail: a.detail, OpenedAt: a.openedAt, StartedAt: a.startedAt, EndedAt: a.endedAt,
	}.public()
}

// supersededIn reports that the attempt is only left to be released while a
// later one already has its instance. Loom starts none before that release,
// so this is so only after TrustResources adopted the later one. The look is
// not told of the earlier attempt: it would take it for the current one.
func (a resourceAttempt) supersededIn(later []resourceAttempt) bool {
	return a.desired == resourceRelease && a.status != ResourceReleased && slices.ContainsFunc(later, func(b resourceAttempt) bool {
		return b.name == a.name && b.attempt > a.attempt && b.status != ResourceReleased && len(b.ref) > 0
	})
}

// prepareLookResources tells a look its resources and their notes, and notes
// what it was told for settlement.
func (c *Client) prepareLookResources(ctx context.Context, told *Looking, said *lookResources, defs []ResourceDef) error {
	in := loopInstance{told.Aggregate, told.Namespace, told.ID}
	said.disabled = c.resourcesDisabled
	said.defs, said.drivers, said.refs = defs, c.resourceDrivers, c.resourceSecretRefs
	// Read the barriers first: one that changes after this read has another
	// generation at settlement, whatever the attempts below say.
	var err error
	if said.marks, err = c.resourceMarks(ctx, in); err != nil {
		return err
	}
	// Released history can be long. Only the last attempt of each name, and
	// any with notes nobody has seen, still concern the look.
	attempts, err := c.queryResourceAttempts(ctx, c.db, resourceInstanceIs+` AND (status<>'released' OR notes<>'[]' OR NOT EXISTS (
		SELECT 1 FROM loom_resources later WHERE later.installation=$1 AND later.service=$2 AND later.aggregate_type=$3
		AND later.namespace=$4 AND later.aggregate_id=$5 AND later.name=loom_resources.name AND later.attempt>loom_resources.attempt))
		ORDER BY name, attempt, seq`, c.resourceInstanceArgs(in)...)
	if err != nil {
		return err
	}
	for i, a := range attempts {
		if a.status != ResourceReleased && c.resourceDrivers[a.driver] == nil {
			if said.lost == nil {
				said.lost = map[string]string{}
			}
			said.lost[a.name] = a.driver
		}
		if len(a.notes) > 0 {
			given := givenResourceNotes{attempt: a}
			for _, n := range a.notes {
				given.ids = append(given.ids, n.ID)
				told.ResourceNotes = append(told.ResourceNotes, n.public())
			}
			said.given = append(said.given, given)
		}
		if a.supersededIn(attempts[i+1:]) {
			if said.retired == nil {
				said.retired = map[string]bool{}
			}
			said.retired[a.name] = true
			continue
		}
		held := slices.ContainsFunc(attempts[:i], func(b resourceAttempt) bool { return b.name == a.name && b.status != ResourceReleased })
		if a.status == ResourceReleased && (held || slices.ContainsFunc(attempts[i+1:], func(b resourceAttempt) bool { return b.name == a.name })) {
			continue
		}
		record := a.record(held && a.status == ResourceRequested, said.marks[a.name].barred)
		record.Ref = slices.Clone(a.ref)
		told.Resources = append(told.Resources, record)
	}
	slices.SortStableFunc(told.ResourceNotes, func(a, b ResourceNote) int { return a.At.Compare(b.At) })
	return nil
}

func (c *Client) resourceMarks(ctx context.Context, in loopInstance) (map[string]resourceMark, error) {
	rows, err := c.db.Query(ctx, `SELECT name, last_attempt, barred, barrier_generation FROM loom_resource_owners WHERE `+resourceInstanceIs,
		c.resourceInstanceArgs(in)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	marks := map[string]resourceMark{}
	for rows.Next() {
		var name string
		var m resourceMark
		if err := rows.Scan(&name, &m.lastAttempt, &m.barred, &m.generation); err != nil {
			return nil, err
		}
		marks[name] = m
	}
	return marks, rows.Err()
}

// settleLookResources writes a successful look's intents and drops exactly
// the notes it was given. A failed look has none of either. It runs before
// the loop row is locked, in the order resource_store.go gives.
func (c *Client) settleLookResources(ctx context.Context, tx Tx, in loopInstance, said *lookSaid) error {
	r := &said.resources
	ends := said.done && len(r.defs) > 0 && !r.disabled
	if said.done && !ends {
		// Not declared, or disabled here, does not mean not held (resource_undeclared.go).
		var err error
		if ends, err = c.holdsResources(ctx, tx, in); err != nil {
			return err
		}
	}
	if len(r.intents) > 0 || ends {
		b, err := c.readResourceBinding(ctx, tx, " FOR SHARE")
		if err != nil {
			return err
		}
		if err := c.matchResourceBinding(b); err != nil {
			return err
		}
		if _, _, err := c.lockResourceInstance(ctx, tx, in); err != nil {
			return err
		}
	}
	for _, intent := range r.intents {
		canceled, err := c.settleResourceIntent(ctx, tx, in, intent)
		if err != nil {
			return fmt.Errorf("loom: %s %s: %w", intent.Action, intent.Name, err)
		}
		if canceled && (said.again == 0 || said.again > LoopSoon) {
			said.again = LoopSoon // its released note is waiting
		}
	}
	if ends {
		if err := c.beginLookEnding(ctx, tx, in, said); err != nil {
			return err
		}
	}
	for _, given := range r.given {
		if err := c.ackResourceNotes(ctx, tx, given.attempt, given.ids); err != nil {
			return err
		}
	}
	return nil
}

// settleResourceIntent applies one intent to the attempts as they now stand.
// canceled reports that it released an attempt outright.
func (c *Client) settleResourceIntent(ctx context.Context, tx Tx, in loopInstance, intent resourceIntent) (canceled bool, err error) {
	mark, err := c.lockResourceMark(ctx, tx, in, intent.Name)
	if err != nil {
		return false, err
	}
	if intent.Action != resourceRelease && (mark.barred || mark.generation != intent.barrier) {
		return false, errResourceBarred
	}
	held, err := c.queryResourceAttempts(ctx, tx, resourceInstanceIs+` AND name=$6 AND status<>'released' ORDER BY attempt, seq FOR UPDATE`,
		c.resourceInstanceArgs(in, intent.Name)...)
	if err != nil {
		return false, err
	}
	if intent.Action == resourceHold && len(held) > 0 {
		return false, nil
	}
	if i := slices.IndexFunc(held, func(a resourceAttempt) bool { return c.resourceDrivers[a.driver] == nil }); i >= 0 && intent.Action == resourceRestart {
		return false, lostResourceDriver(held[i].driver)
	}
	if intent.Action == resourceRestart && slices.ContainsFunc(held, func(a resourceAttempt) bool {
		return a.desired == resourceRelease || a.uncertainStart || unresolvedResource(a.status) ||
			a.status == ResourceRequested && !a.neverClaimed()
	}) {
		return false, errResourceUnresolved
	}
	for _, a := range held {
		done, err := c.releaseResourceAttempt(ctx, tx, a)
		if err != nil {
			return false, err
		}
		canceled = canceled || done
	}
	if intent.Action != resourceRelease {
		_, err = c.openResourceAttempt(ctx, tx, in, intent.Name, intent.driver, intent.Spec, intent.barrier)
	}
	return canceled, err
}

// releaseResourceAttempt withdraws the hold on an attempt the caller has
// locked. One nobody has claimed is released at once (true). Any other claim
// is invalidated, and the attempt waits to be reconciled.
func (c *Client) releaseResourceAttempt(ctx context.Context, tx Tx, a resourceAttempt) (bool, error) {
	if a.neverClaimed() {
		if _, err := tx.Exec(ctx, `UPDATE loom_resources SET desired='release', status='released', ended_at=clock_timestamp() WHERE `+resourceAttemptIs,
			c.resourceAttemptArgs(a)...); err != nil {
			return false, err
		}
		_, err := c.addResourceNote(ctx, tx, a, ResourceNote{What: ResourceReleased})
		return err == nil, err
	}
	// Only the first release clears a retry time: a start's backoff must not
	// delay it, and a repeat must not hurry a failing stop.
	_, err := tx.Exec(ctx, `UPDATE loom_resources SET desired='release', claim_id=NULL, claimed_by=NULL, lease_until=NULL, retry_at=NULL
		WHERE `+resourceAttemptIs+` AND desired='hold'`, c.resourceAttemptArgs(a)...)
	return false, err
}
