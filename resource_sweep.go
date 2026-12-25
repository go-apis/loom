package loom

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel/metric"
)

// The sweep finds instances a backend runs that no attempt accounts for
// (spec §7). A mistake here destroys work, so it reports by default, and
// everything it is not sure of keeps it from stopping anything:
//
//   - it needs a trusted store, the lead, and every driver's whole inventory;
//   - an instance is suspected only if its own metadata names it completely,
//     and the store has no attempt for it or a released one;
//   - it must be suspected in every sweep for ResourceOrphanGrace. The
//     sweep's memory is what proves that, so it is never stored: a restart, a
//     lost lead, a failed inventory or a changed binding starts it over;
//   - all suspects of all drivers are counted before the first is stopped;
//   - each is checked again under a claim that also excludes its adoption,
//     and stopped by the backend identity that was observed.
//
// A stop can hang for its whole timeout, and only so many are tried on one
// inventory. The least recently tried orphan is therefore first, and the time
// the sweep spends on stops is not taken for one in which nobody watched.
//
// An attempt whose instance is not listed is only looked into: a list proves
// nothing gone.

const (
	defaultResourceOrphanGrace = 2 * LoopEvery
	defaultResourceSweepMax    = 50
	// resourceSweepGap is the longest time between two sweeps that still
	// counts as watching without a break.
	resourceSweepGap = 3 * LoopEvery
	// resourceCleanOverhead is what clean may take beside the stop itself: the
	// wait for a probe slot, the last look, and recording the decision.
	resourceCleanOverhead = 2*resourceCallTimeout + resourceClaimMargin
)

var (
	errResourceLeadership = errors.New("loom: this controller does not lead, or lost the lead since its last sweep")
	errResourceOwnership  = errors.New("loom: the inventory holds an instance whose ownership is incomplete or contradicts the store")
	errResourceClaimed    = errors.New("loom: the instance is claimed by another, or an attempt accounts for it now")
)

// What a sweep decides about one suspected orphan, as audited and logged.
const (
	sweepQuarantined = "quarantined"  // suspected, and not yet for long enough
	sweepWouldStop   = "would_stop"   // eligible, and the sweep only reports
	sweepStopping    = "stopping"     // written before the driver is called
	sweepRemoved     = "removed"      // the driver confirmed it
	sweepStopFailed  = "stop_failed"  // not confirmed
	sweepUnconfirmed = "unconfirmed"  // the last look at it failed: not stopped
	sweepMissing     = "missing"      // the last look did not find it: not stopped, not proven gone
	sweepDeferred    = "deferred"     // no probe slot was free: not stopped
	sweepOverLimit   = "over_limit"   // the whole sweep: nothing is stopped
	sweepInterrupted = "interrupted"  // the controller is shutting down
	sweepFailed      = "sweep_failed" // the store did not answer
)

// What a sweep may do. It is the whole reason of a record about the sweep as
// a whole, and the beginning of one about a single orphan.
const (
	sweepCleanup    = "cleanup"
	sweepReportOnly = "report_only"
)

func sweepRefusal(err error) string {
	switch {
	case errors.Is(err, errResourceQuarantined):
		return "refused_quarantined"
	case errors.Is(err, errResourceLeadership):
		return "refused_leadership"
	case errors.Is(err, errResourceOwnership), errors.Is(err, errResourceIdentity):
		return "refused_ownership"
	case errors.Is(err, errResourceClaimed):
		return "refused_claimed"
	case errors.Is(err, context.Canceled):
		return sweepInterrupted
	}
	return cmp.Or(resourceRefusal(err), sweepFailed)
}

// resourceInstanceID tells backend instances apart, also under a reused name.
type resourceInstanceID struct{ driver, outside, backend string }

func (id resourceInstanceID) compare(other resourceInstanceID) int {
	return cmp.Or(strings.Compare(id.driver, other.driver), strings.Compare(id.outside, other.outside), strings.Compare(id.backend, other.backend))
}

// resourceOwnerRow is what the sweep reads of an attempt.
type resourceOwnerRow struct {
	key       ResourceKey
	status    string
	ref       json.RawMessage
	uncertain bool // its start may still take effect
	instance  loopInstance
	name      string
	attempt   int
}

type resourceOrphan struct {
	id      resourceInstanceID
	handle  ResourceHandle
	owner   *resourceOwnerRow // its released attempt, if there is one
	since   time.Time         // when the first sweep to suspect it had read the store
	sweeps  int
	matured bool // suspected for long enough
}

// resourceSweep is one controller's unbroken watch over suspected orphans.
// One goroutine uses it.
type resourceSweep struct {
	c        *Client
	term     int64 // the leadership it began under
	revision int64 // of the binding it was observed under
	ended    time.Time
	stopping time.Duration // spent on stops since ended, by this controller's clock
	orphans  map[resourceInstanceID]*resourceOrphan

	// When each was last tried, counted in tries. It only sets the order, so
	// it outlasts a grace that starts over. It is lost with the process, which
	// costs the others one more turn.
	tried map[resourceInstanceID]int
	tries int

	// what was recorded last, so that a decision is recorded once
	told    map[resourceInstanceID]string
	outcome string // of the last whole sweep, or empty if that is not settled
	// the conflicting instances a warning was given of
	warned map[resourceInstanceID]bool
}

type resourceSweepReport struct {
	outcome                           string // empty for a complete sweep within the limit
	listed, missing, orphans, matured int
	removed                           int
	conflicting                       int // instances of attempts resolved as gone
}

func (c *Client) newResourceSweep() *resourceSweep {
	s := &resourceSweep{c: c, told: map[resourceInstanceID]string{}, tried: map[resourceInstanceID]int{}, warned: map[resourceInstanceID]bool{}}
	s.reset()
	return s
}

// reset forgets every observation: each suspect waits its whole grace again.
func (s *resourceSweep) reset() {
	s.term, s.revision, s.ended, s.stopping = s.c.resourceLeader.term.Load(), 0, time.Time{}, 0
	s.orphans = map[resourceInstanceID]*resourceOrphan{}
}

// sweepResources sweeps at once and then every LoopEvery until ctx, this
// controller's turn at the service's resources, ends.
func (c *Client) sweepResources(ctx context.Context) {
	s := c.newResourceSweep()
	// A refusal that this controller logged and recorded in an earlier term is
	// no news in this one, unless another has recorded something else since.
	// Runners that lack different drivers lead in turns.
	if was := c.resourceSwept.Load(); was != nil && *was != sweepComplete {
		if last, err := c.lastSweepOutcome(ctx, c.db); err == nil && last == *was {
			s.outcome = last
		}
	}
	t := c.clock.NewTicker(ctx, LoopEvery)
	defer t.Stop()
	for {
		s.sweep(ctx)
		if outcome := s.outcome; outcome != "" {
			c.resourceSwept.Store(&outcome)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C():
		}
	}
}

// leads reports that this controller has had the lead since the last reset.
func (s *resourceSweep) leads() bool {
	c := s.c
	return c.leadsResources() && c.resourceLeader.term.Load() == s.term
}

// sweep takes one inventory, and with ResourceSweepCleanup stops what it
// proves orphaned. Any error forgets what was observed so far.
func (s *resourceSweep) sweep(ctx context.Context) (r resourceSweepReport) {
	began := s.c.clock.Now()
	err := s.observe(ctx, &r)
	if err == nil {
		err = s.decide(ctx, &r, began)
	}
	if err != nil {
		r.outcome = sweepRefusal(err)
		s.reset()
		if errors.Is(err, errResourceLeadership) && s.c.resourceLeader.left.Load() {
			return r // it gave the lead up itself, which is no trouble to tell
		}
	}
	if r.outcome == sweepInterrupted || ctx.Err() != nil {
		return r
	}
	s.c.countResource(ctx, func(r *resourceInstruments) metric.Int64Counter { return r.sweeps }, "", "", cmp.Or(r.outcome, sweepComplete))
	log := s.c.log.With("cleanup", s.c.resourceSweepCleanup, "listed", r.listed, "missing", r.missing, "conflicting", r.conflicting, "orphans", r.orphans, "eligible", r.matured, "removed", r.removed)
	switch {
	case r.outcome == sweepOverLimit: // on every sweep: it waits for a person
		log.ErrorContext(ctx, "resource sweep suspects more orphans than its limit: it stops none of them until an operator reviews them",
			"limit", s.c.resourceSweepMax, "by_driver", s.byDriver())
	case r.outcome != "" && r.outcome != s.outcome:
		log.WarnContext(ctx, "resource sweep refused: nothing more is stopped, and every suspect's grace starts over", "decision", r.outcome, "error", err)
	case r.outcome == "" && s.outcome == "": // the first: what an earlier controller refused is over
		log.InfoContext(ctx, "resource sweep complete")
	case r.outcome == "" && s.outcome != sweepComplete:
		log.InfoContext(ctx, "resource sweep complete again", "was", s.outcome)
	}
	outcome := cmp.Or(r.outcome, sweepComplete)
	if outcome == s.outcome {
		return r
	}
	if err := s.settle(ctx, outcome, r.orphans); err != nil {
		log.ErrorContext(ctx, "resource sweep decision not recorded", "decision", outcome, "error", err)
		// To be recorded by the next. The commit may have landed, so a
		// complete one after it must not rely on what was on record before.
		if outcome != sweepComplete {
			s.outcome = ""
		}
		return r
	}
	s.outcome = outcome
	return r
}

// settle puts a new outcome of the whole sweep on record. A complete one is
// only news if the last on record is another.
func (s *resourceSweep) settle(ctx context.Context, outcome string, orphans int) error {
	c := s.c
	record := resourceAudit{action: "sweep", outcome: outcome, actor: s.actor(), reason: s.mode()}
	if outcome == sweepOverLimit {
		record.evidence = fmt.Sprintf("orphans=%d limit=%d", orphans, c.resourceSweepMax)
	}
	return c.inTx(ctx, func(tx Tx) error {
		if outcome == sweepComplete {
			// The lock keeps two controllers from both recording it.
			if _, err := c.readResourceBinding(ctx, tx, " FOR UPDATE"); err != nil {
				return err
			}
			if last, err := c.lastSweepOutcome(ctx, tx); err != nil || last == "" || last == sweepComplete {
				return err
			}
		}
		return c.auditResource(ctx, tx, record)
	})
}

// lastSweepOutcome is the last outcome on record of a whole sweep of the
// service, or empty. The reason of a decision about one orphan also names its
// driver (audit), which tells the two apart.
func (c *Client) lastSweepOutcome(ctx context.Context, q querier) (outcome string, err error) {
	err = q.QueryRow(ctx, `SELECT outcome FROM loom_resource_audit
		WHERE service=$1 AND action='sweep' AND reason IN ($2, $3) ORDER BY id DESC LIMIT 1`,
		c.reg.Service, sweepCleanup, sweepReportOnly).Scan(&outcome)
	if errors.Is(err, ErrNoRows) {
		return "", nil
	}
	return outcome, err
}

func (s *resourceSweep) byDriver() map[string]int {
	n := map[string]int{}
	for id := range s.orphans {
		n[id.driver]++
	}
	return n
}

// observe compares the drivers' inventories with the store and carries the
// suspects over from the last sweep.
func (s *resourceSweep) observe(ctx context.Context, r *resourceSweepReport) error {
	c := s.c
	if !s.leads() {
		return errResourceLeadership
	}
	before, err := c.readResourceBinding(ctx, c.db, "")
	if err != nil {
		return err
	}
	if err := c.matchResourceBinding(before); err != nil {
		return err
	}
	if !before.Trusted {
		return errResourceQuarantined
	}
	began, err := c.agentClock(ctx, c.db)
	if err != nil {
		return err
	}
	inventory, err := c.resourceInventory(ctx)
	if err != nil {
		return err
	}
	r.listed = len(inventory)
	// Read the store after the drivers: whatever they list was launched by an
	// attempt committed before that.
	owners, ended, err := s.owners(ctx, before.revision)
	if err != nil {
		return err
	}
	if !s.leads() {
		return errResourceLeadership
	}
	suspects, err := c.suspectOrphans(inventory, owners)
	if err != nil {
		return err
	}
	c.lookForMissingResources(inventory, owners, r)
	r.conflicting = s.warnOfConflicts(ctx, inventory, owners)

	if s.revision != before.revision || !s.unbroken(began) {
		s.reset()
	}
	for id, o := range suspects {
		o.since, o.sweeps = ended, 1
		// An owner that appeared or went is a disagreement, not the same
		// observation again.
		if was := s.orphans[id]; was != nil && (was.owner == nil) == (o.owner == nil) {
			o.since, o.sweeps = was.since, was.sweeps+1
		}
		if o.matured = o.sweeps >= 2 && began.Sub(o.since) >= c.resourceOrphanGrace; o.matured {
			r.matured++
		}
	}
	s.revision, s.ended, s.stopping, s.orphans = before.revision, ended, 0, suspects
	maps.DeleteFunc(s.told, func(id resourceInstanceID, _ string) bool { return suspects[id] == nil })
	maps.DeleteFunc(s.tried, func(id resourceInstanceID, _ int) bool { return suspects[id] == nil })
	r.orphans = len(suspects)
	return nil
}

// unbroken reports that the suspects were watched from the last observation
// to one that begins now, by the store's clock. The sweep's own stops are left
// out: they are not longer than clean allows them to be, by another clock. So
// a controller that stood still, or a store's clock that was changed, shows
// also if it happened during a stop.
func (s *resourceSweep) unbroken(now time.Time) bool {
	gap := now.Sub(s.ended)
	idle := gap - s.stopping
	return gap >= 0 && idle >= -resourceClaimMargin && idle <= resourceSweepGap // the two clocks differ a little
}

// warnOfConflicts warns once of each instance whose attempt an operator
// resolved as gone, and answers how many there are. None of them is stopped:
// its attempt is not released, so its loop or an operator decides.
func (s *resourceSweep) warnOfConflicts(ctx context.Context, inventory []ResourceHandle, owners map[[2]string]*resourceOwnerRow) int {
	found := map[resourceInstanceID]bool{}
	for _, h := range inventory {
		owner := owners[[2]string{h.Key.Scope.Driver, h.Key.Name}]
		if owner == nil || !owner.resolvedGone() {
			continue
		}
		ref, err := canonicalResourceRef(h.Ref)
		if err != nil { // suspectOrphans has refused it
			continue
		}
		id := resourceInstanceID{h.Key.Scope.Driver, h.Key.Name, resourceBackendID(ref)}
		if found[id] = true; !s.warned[id] {
			s.c.log.WarnContext(ctx, "resource instance exists although its attempt was resolved as gone: it is not stopped until its loop or an operator releases the attempt",
				"driver", id.driver, "outside", id.outside, "resource", owner.name, "attempt", owner.attempt)
		}
	}
	s.warned = found
	return len(found)
}

// owners reads the service's attempts by driver and outside name, in one
// transaction with the binding they belong to.
func (s *resourceSweep) owners(ctx context.Context, revision int64) (owners map[[2]string]*resourceOwnerRow, at time.Time, err error) {
	c := s.c
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return nil, at, err
	}
	defer tx.Rollback(ctx)
	b, err := c.trustedResourceBinding(ctx, tx)
	if err != nil {
		return nil, at, err
	}
	if b.revision != revision {
		return nil, at, errResourceStale
	}
	if owners, err = c.resourceOwnerRows(ctx, tx); err != nil {
		return nil, at, err
	}
	at, err = c.agentClock(ctx, tx)
	return owners, at, err
}

// resourceOwnerRows reads the service's attempts by driver and outside name.
func (c *Client) resourceOwnerRows(ctx context.Context, q querier) (map[[2]string]*resourceOwnerRow, error) {
	rows, err := q.Query(ctx, `SELECT driver, outside, owner_digest, spec_digest, status, handle, uncertain_start, aggregate_type, namespace, aggregate_id, name, attempt
		FROM loom_resources WHERE installation=$1 AND service=$2`, c.resourceInstallation(), c.reg.Service)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	owners, held := map[[2]string]*resourceOwnerRow{}, heldByDriver{}
	for rows.Next() {
		var o resourceOwnerRow
		var driver string
		var ref []byte
		if err := rows.Scan(&driver, &o.key.Name, &o.key.OwnerDigest, &o.key.SpecDigest, &o.status, &ref, &o.uncertain,
			&o.instance.aggregate, &o.instance.namespace, &o.instance.id, &o.name, &o.attempt); err != nil {
			return nil, err
		}
		if o.status != ResourceReleased {
			held[driver]++
		}
		o.key.Scope, o.ref = c.resourceScope(driver), ref
		owners[[2]string{driver, o.key.Name}] = &o
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if missing := c.unregistered(held); len(missing) > 0 {
		return nil, missing.err(errResourceInventory)
	}
	return owners, nil
}

// suspectOrphans answers the instances no attempt accounts for. One whose
// ownership is in doubt fails the inventory as a whole: if one is not what
// it seems, the others may not be either.
func (c *Client) suspectOrphans(inventory []ResourceHandle, owners map[[2]string]*resourceOwnerRow) (map[resourceInstanceID]*resourceOrphan, error) {
	suspects := map[resourceInstanceID]*resourceOrphan{}
	names, backends := map[[2]string]bool{}, map[[2]string]bool{}
	for _, h := range inventory {
		driver := h.Key.Scope.Driver
		doubt := func(what string) error {
			// Its name may be any text of the backend's.
			return fmt.Errorf("%w: driver %q: %s", errResourceOwnership, driver, what)
		}
		ref, err := canonicalResourceRef(h.Ref)
		if err != nil || !completeResourceKey(h.Key) {
			return nil, doubt("incomplete metadata")
		}
		id := resourceInstanceID{driver, h.Key.Name, resourceBackendID(ref)}
		name, backend := [2]string{driver, id.outside}, [2]string{driver, id.backend}
		if names[name] || backends[backend] {
			return nil, doubt("one name or instance listed twice")
		}
		names[name], backends[backend] = true, true
		owner := owners[name]
		if owner != nil && owner.key != h.Key {
			return nil, doubt("another owner or spec than its attempt")
		}
		if owner != nil && (owner.status != ResourceReleased || owner.uncertain) {
			if len(owner.ref) > 0 && verifyResourceInstance(ResourceHandle{Key: owner.key, Ref: owner.ref}, h) != nil {
				return nil, doubt("another instance than its attempt's")
			}
			continue
		}
		suspects[id] = &resourceOrphan{id: id, handle: h, owner: owner}
	}
	return suspects, nil
}

// resolvedGone reports that an operator resolved the attempt's uncertain start
// as gone. An end that a driver confirmed has its instance on record.
func (o *resourceOwnerRow) resolvedGone() bool {
	return o.status == ResourceGone && !o.uncertain && len(o.ref) == 0
}

// expected reports that the attempt should have an instance.
func (o *resourceOwnerRow) expected() bool {
	switch o.status {
	case ResourceStarting, ResourceRunning, ResourceUnknown, ResourceStopping:
		return len(o.ref) > 0 || o.uncertain
	}
	return false
}

// lookForMissingResources has the runner probe the attempts that should have
// an instance and are not listed. Only what the probe says is recorded.
func (c *Client) lookForMissingResources(inventory []ResourceHandle, owners map[[2]string]*resourceOwnerRow, r *resourceSweepReport) {
	listed := make(map[[2]string]bool, len(inventory))
	for _, h := range inventory {
		listed[[2]string{h.Key.Scope.Driver, h.Key.Name}] = true
	}
	for name, o := range owners {
		if listed[name] {
			continue
		}
		if o.expected() {
			r.missing++
			c.hintResource(name[0], name[1])
		}
	}
}

// decide records what becomes of the suspects, and stops the eligible ones
// if that is enabled.
func (s *resourceSweep) decide(ctx context.Context, r *resourceSweepReport, began time.Time) error {
	c := s.c
	// Suspects still in their grace count too. Otherwise a mass
	// misjudgement would be acted on in portions as it matured.
	if r.orphans > c.resourceSweepMax {
		r.outcome = sweepOverLimit
		return nil
	}
	for _, id := range slices.SortedFunc(maps.Keys(s.orphans), s.compareTurns) {
		o := s.orphans[id]
		switch {
		case !o.matured:
			// One sweep alone often catches an instance that is just being
			// released.
			if o.sweeps >= 2 {
				if err := s.tell(ctx, o, sweepQuarantined); err != nil {
					return err
				}
			}
			continue
		case !c.resourceSweepCleanup:
			if err := s.tell(ctx, o, sweepWouldStop); err != nil {
				return err
			}
			continue
		case c.clock.Since(began) > LoopEvery:
			return nil // the inventory is old: the next sweep goes on
		}
		s.tries++
		s.tried[id] = s.tries
		tried := c.clock.Now()
		decision, err := s.clean(ctx, o)
		s.stopping += min(c.clock.Since(tried), c.orphanStopTimeout(id.driver)+resourceCleanOverhead)
		if err != nil {
			return err
		}
		if decision == sweepRemoved {
			r.removed++
		}
		s.told[id] = decision
		// Whatever is still there has to prove itself orphaned again.
		delete(s.orphans, id)
	}
	return nil
}

// compareTurns puts the least recently tried orphan first. Of those never
// tried it is the one suspected for longest: one that comes and goes, and is
// forgotten in between, does not get ahead of the others.
func (s *resourceSweep) compareTurns(a, b resourceInstanceID) int {
	return cmp.Or(cmp.Compare(s.tried[a], s.tried[b]), s.orphans[a].since.Compare(s.orphans[b].since), a.compare(b))
}

// clean stops one orphan under a cleanup claim. An error means that the
// ground for stopping any of them is gone. The decision is on record.
func (s *resourceSweep) clean(ctx context.Context, o *resourceOrphan) (decision string, err error) {
	c := s.c
	claim, ok, err := c.claimResourceCleanup(ctx, o.handle, c.loopWorker, resourceCleanOverhead)
	if err == nil && !ok {
		err = errResourceClaimed
	}
	if err != nil {
		return "", err
	}
	if decision, err = s.stop(ctx, o, claim); err != nil {
		decision = sweepRefusal(err)
	}
	s.log(ctx, o, decision)
	// Record what happened even if the controller is shutting down.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), resourceClaimMargin)
	defer cancel()
	return decision, errors.Join(err, c.inTx(ctx, func(tx Tx) error {
		if _, err := c.settleResourceInstance(ctx, tx, claim, decision); err != nil {
			return err
		}
		return c.auditResource(ctx, tx, s.audit(o, decision, claim.epoch))
	}))
}

func (s *resourceSweep) stop(ctx context.Context, o *resourceOrphan, claim resourceInstanceClaim) (decision string, err error) {
	c := s.c
	driver := c.resourceDrivers[o.id.driver]
	release, ok := c.takeResourceProbe(ctx, resourceCallTimeout)
	if !ok {
		return sweepDeferred, ctx.Err()
	}
	h, found, err := c.findResource(ctx, driver, o.handle.Key)
	release()
	switch {
	case ctx.Err() != nil:
		return "", ctx.Err()
	case errors.Is(err, errResourceIdentity):
		return "", err
	case err != nil:
		return sweepUnconfirmed, nil
	case !found:
		return sweepMissing, nil
	}
	if err := verifyResourceInstance(o.handle, h); err != nil {
		return "", err // its name belongs to another instance now
	}
	timeout := c.orphanStopTimeout(o.id.driver)
	// Counted from before the claim is extended, so that it ends first.
	call, cancel := c.clock.WithTimeout(ctx, timeout)
	defer cancel()
	if err := s.confirm(call, o, claim, timeout+resourceClaimMargin); err != nil {
		return "", err
	}
	if !s.leads() {
		return "", errResourceLeadership
	}
	if err := c.stopInstance(call, driver, o.handle); err != nil {
		return sweepStopFailed, nil
	}
	return sweepRemoved, nil
}

// confirm is the last check before a stop, and puts the stop on record. In
// one transaction the binding is the one observed, no attempt accounts for
// the instance, this controller leads, and the claim, which keeps an
// adoption out, is extended over the stop.
func (s *resourceSweep) confirm(ctx context.Context, o *resourceOrphan, claim resourceInstanceClaim, lease time.Duration) error {
	c := s.c
	return c.inTx(ctx, func(tx Tx) error {
		b, err := c.trustedResourceBinding(ctx, tx)
		if err != nil {
			return err
		}
		if b.revision != s.revision {
			return errResourceStale
		}
		tag, err := tx.Exec(ctx, `UPDATE loom_resource_cleanups SET lease_until=clock_timestamp() + $8 * interval '1 microsecond', updated_at=clock_timestamp()
			WHERE `+resourceClaimIs+` AND claim_id=$6 AND claim_epoch=$7 AND lease_until > clock_timestamp()`,
			c.resourceClaimArgs(claim, claim.id, claim.epoch, lease.Microseconds())...)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return errResourceClaimed
		}
		if orphaned, err := c.resourceOrphaned(ctx, tx, o.handle); err != nil {
			return err
		} else if !orphaned {
			return errResourceClaimed
		}
		if held, err := c.holdsResourceLease(ctx, tx); err != nil {
			return err
		} else if !held || !s.leads() {
			return errResourceLeadership
		}
		return c.auditResource(ctx, tx, s.audit(o, sweepStopping, claim.epoch))
	})
}

// holdsResourceLease asks the store whether the lead this controller believes
// in is still its session's. It is true where nothing is elected.
func (c *Client) holdsResourceLease(ctx context.Context, q querier) (bool, error) {
	if !c.electsResourceRunner() {
		return true, nil
	}
	var pid int32
	var app string
	err := q.QueryRow(ctx, leaseHolder, c.resourceLead().key(c.reg.Service)).Scan(&pid, &app)
	if errors.Is(err, ErrNoRows) {
		return false, nil
	}
	return err == nil && c.resourceLeader.Load() && pid == c.resourceLeader.pid.Load(), err
}

// orphanStopTimeout is the longest stop_timeout of the driver's resources:
// which of them an orphan was is not known.
func (c *Client) orphanStopTimeout(driver string) time.Duration {
	var longest time.Duration
	for _, aggregate := range c.reg.Aggregates {
		for _, def := range aggregate.Resources {
			if def.Driver == driver {
				longest = max(longest, def.StopTimeout)
			}
		}
	}
	if longest <= 0 {
		return time.Minute
	}
	return longest
}

// tell records a decision that needs no claim, once.
func (s *resourceSweep) tell(ctx context.Context, o *resourceOrphan, decision string) error {
	if s.told[o.id] == decision {
		return nil
	}
	if err := s.c.inTx(ctx, func(tx Tx) error { return s.c.auditResource(ctx, tx, s.audit(o, decision, 0)) }); err != nil {
		return err
	}
	s.log(ctx, o, decision)
	s.told[o.id] = decision
	return nil
}

func (s *resourceSweep) log(ctx context.Context, o *resourceOrphan, decision string) {
	s.c.countResource(ctx, func(r *resourceInstruments) metric.Int64Counter { return r.orphans }, o.id.driver, "", decision)
	text := "resource orphan suspected"
	if decision == sweepRemoved {
		text = "resource orphan removed: its driver confirmed that it is gone"
	}
	s.c.log.WarnContext(ctx, text, "decision", decision, "cleanup", s.c.resourceSweepCleanup,
		"driver", o.id.driver, "outside", o.id.outside, "since", o.since, "sweeps", o.sweeps, "released", o.owner != nil)
}

// audit describes a decision about one instance. It names the instance by
// its outside name, never by the backend's identity.
func (s *resourceSweep) audit(o *resourceOrphan, decision string, epoch int64) resourceAudit {
	a := resourceAudit{
		action: "sweep", outcome: decision, actor: s.actor(), claimEpoch: epoch,
		reason: s.mode() + " driver=" + o.id.driver, evidence: o.id.outside,
	}
	if o.owner != nil {
		a.target, a.name, a.attempt = o.owner.instance, o.owner.name, o.owner.attempt
	}
	return a
}

func (s *resourceSweep) actor() string { return "controller " + s.c.loopWorker }

func (s *resourceSweep) mode() string {
	if s.c.resourceSweepCleanup {
		return sweepCleanup
	}
	return sweepReportOnly
}

func (c *Client) inTx(ctx context.Context, f func(Tx) error) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := f(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
