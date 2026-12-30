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

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
)

// The sweep finds instances a backend runs that no attempt accounts for
// (spec §7). A mistake here destroys work, so it reports by default, and
// everything it is not sure of keeps it from stopping anything. It goes by
// driver: what is in doubt about one stops nothing of that one, and the others
// are swept all the same (resourceSweepReport.refused).
//
//   - it needs the lead, and of each driver the trust and the whole inventory;
//   - an instance is suspected only if its own metadata names it completely,
//     and the store has no attempt for it or a released one;
//   - it must be suspected in every sweep for ResourceOrphanGrace. The
//     sweep's memory is what proves that, so it is never stored: a restart, a
//     lost lead or a trust reset starts it over, and a failed inventory
//     that of its driver;
//   - all suspects of a driver are counted before its first is stopped;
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
	sweepOverLimit   = "over_limit"   // of a whole driver: nothing of it is stopped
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
	c           *Client
	term        int64     // the leadership it began under
	incarnation uuid.UUID // of the binding it was observed under
	ended       time.Time
	stopping    time.Duration // spent on stops since ended, by this controller's clock
	orphans     map[resourceInstanceID]*resourceOrphan

	// When each was last tried, counted in tries. It only sets the order, so
	// it outlasts a grace that starts over. It is lost with the process, which
	// costs the others one more turn.
	tried map[resourceInstanceID]int
	tries int

	// what was recorded last, so that a decision is recorded once
	told map[resourceInstanceID]string
	last resourceSweepOutcome // of the last whole sweep, or zero if that is not settled
	// the conflicting instances a warning was given of
	warned map[resourceInstanceID]bool
}

type resourceSweepReport struct {
	outcome                           string // empty for a complete sweep within the limit
	listed, missing, orphans, matured int
	removed                           int
	conflicting                       int // instances of attempts resolved as gone

	// The drivers of which nothing was stopped, or nothing more: for what was
	// in doubt, and for having more orphans than the limit, which are counted.
	// The rest of the report has neither the instances nor the orphans of one
	// whose inventory was refused.
	refused driverRefusals
	over    map[string]int
}

// resourceSweepOutcome is what is put on record of a whole sweep.
type resourceSweepOutcome struct {
	code     string
	drivers  []string // the code of each driver that was not swept, and its name
	evidence string   // the same with counts
}

func (o resourceSweepOutcome) same(other resourceSweepOutcome) bool {
	return o.code == other.code && slices.Equal(o.drivers, other.drivers)
}

// outcomeOf is the outcome of a sweep that nothing refused as a whole. Its code
// is that of the first driver by name that is in doubt, if there is any.
func (s *resourceSweep) outcomeOf(r *resourceSweepReport) resourceSweepOutcome {
	var o resourceSweepOutcome
	var evidence []string
	for _, driver := range slices.Sorted(maps.Keys(r.refused)) {
		code := sweepRefusal(r.refused[driver])
		o.code = cmp.Or(o.code, code)
		o.drivers = append(o.drivers, sweptNot(code, driver))
		evidence = append(evidence, sweptNot(code, driver))
	}
	for _, driver := range slices.Sorted(maps.Keys(r.over)) {
		o.code = cmp.Or(o.code, sweepOverLimit)
		o.drivers = append(o.drivers, sweptNot(sweepOverLimit, driver))
		evidence = append(evidence, fmt.Sprintf("orphans=%d limit=%d driver=%s", r.over[driver], s.c.resourceSweepMax, driver))
	}
	o.code = cmp.Or(o.code, sweepComplete)
	o.evidence = strings.Join(evidence, ", ")
	return o
}

func sweptNot(code, driver string) string { return code + " driver=" + driver }

func (c *Client) newResourceSweep() *resourceSweep {
	s := &resourceSweep{c: c, told: map[resourceInstanceID]string{}, tried: map[resourceInstanceID]int{}, warned: map[resourceInstanceID]bool{}}
	s.reset()
	return s
}

// reset forgets every observation: each suspect waits its whole grace again.
func (s *resourceSweep) reset() {
	s.term, s.incarnation, s.ended, s.stopping = s.c.resourceLeader.term.Load(), uuid.Nil, time.Time{}, 0
	s.orphans = map[resourceInstanceID]*resourceOrphan{}
}

// sweepResources sweeps at once and then every LoopEvery until ctx, this
// controller's turn at the service's resources, ends.
func (c *Client) sweepResources(ctx context.Context) {
	s := c.newResourceSweep()
	// A refusal that this controller logged and recorded in an earlier term is
	// no news in this one, unless another has recorded something else since.
	// Runners that lack different drivers lead in turns.
	if was := c.resourceSwept.Load(); was != nil && was.code != sweepComplete {
		if code, evidence, err := c.lastSweepOutcome(ctx, c.db); err == nil && code == was.code && evidence == was.evidence {
			s.last = *was
		}
	}
	t := c.clock.NewTicker(ctx, LoopEvery)
	defer t.Stop()
	for {
		s.sweep(ctx)
		if last := s.last; last.code != "" {
			c.resourceSwept.Store(&last)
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

// sweep takes the drivers' inventories, and with ResourceSweepCleanup stops
// what it proves orphaned. An error is about all drivers, and forgets what was
// observed so far.
func (s *resourceSweep) sweep(ctx context.Context) (r resourceSweepReport) {
	began := s.c.clock.Now()
	err := s.observe(ctx, &r)
	if err == nil {
		err = s.decide(ctx, &r, began)
	}
	outcome := s.outcomeOf(&r)
	if err != nil {
		outcome = resourceSweepOutcome{code: sweepRefusal(err)}
		s.reset()
	}
	if r.outcome = outcome.code; r.outcome == sweepComplete {
		r.outcome = ""
	}
	if errors.Is(err, errResourceLeadership) && s.c.resourceLeader.left.Load() {
		return r // it gave the lead up itself, which is no trouble to tell
	}
	if r.outcome == sweepInterrupted || ctx.Err() != nil {
		return r
	}
	s.c.countResource(ctx, func(r *resourceInstruments) metric.Int64Counter { return r.sweeps }, "", "", outcome.code)
	log := s.c.log.With("cleanup", s.c.resourceSweepCleanup, "listed", r.listed, "missing", r.missing, "conflicting", r.conflicting, "orphans", r.orphans, "eligible", r.matured, "removed", r.removed)
	if err == nil && len(r.over) > 0 { // on every sweep: it waits for a person
		log.ErrorContext(ctx, "resource sweep suspects more orphans than its limit: it stops none of them until an operator reviews them",
			"limit", s.c.resourceSweepMax, "by_driver", r.over)
	}
	switch {
	case err != nil && !outcome.same(s.last):
		log.WarnContext(ctx, "resource sweep refused: nothing more is stopped, and every suspect's grace starts over", "decision", r.outcome, "error", err)
	case err == nil:
		for _, driver := range slices.Sorted(maps.Keys(r.refused)) {
			code := sweepRefusal(r.refused[driver])
			if slices.Contains(s.last.drivers, sweptNot(code, driver)) {
				continue
			}
			log.WarnContext(ctx, "resource sweep refused for one driver: nothing more of it is stopped, and the grace of its suspects starts over",
				"decision", code, "driver", driver, "error", r.refused[driver])
		}
	}
	switch {
	case r.outcome == "" && s.last.code == "": // the first: what an earlier controller refused is over
		log.InfoContext(ctx, "resource sweep complete")
	case r.outcome == "" && s.last.code != sweepComplete:
		log.InfoContext(ctx, "resource sweep complete again", "was", s.last.code)
	}
	if outcome.same(s.last) {
		return r
	}
	if err := s.settle(ctx, outcome); err != nil {
		log.ErrorContext(ctx, "resource sweep decision not recorded", "decision", outcome.code, "error", err)
		// To be recorded by the next. The commit may have landed, so a
		// complete one after it must not rely on what was on record before.
		if outcome.code != sweepComplete {
			s.last = resourceSweepOutcome{}
		}
		return r
	}
	s.last = outcome
	return r
}

// settle puts a new outcome of the whole sweep on record. A complete one is
// only news if the last on record is another.
func (s *resourceSweep) settle(ctx context.Context, outcome resourceSweepOutcome) error {
	c := s.c
	record := resourceAudit{action: "sweep", outcome: outcome.code, actor: s.actor(), reason: s.mode(), evidence: outcome.evidence}
	return c.inTx(ctx, func(tx Tx) error {
		if outcome.code == sweepComplete {
			// The lock keeps two controllers from both recording it.
			if _, err := c.readResourceBinding(ctx, tx, " FOR UPDATE"); err != nil {
				return err
			}
			if last, _, err := c.lastSweepOutcome(ctx, tx); err != nil || last == "" || last == sweepComplete {
				return err
			}
		}
		return c.auditResource(ctx, tx, record)
	})
}

// lastSweepOutcome is the last outcome on record of a whole sweep of the
// service and its evidence, or empty. The reason of a decision about one orphan
// also names its driver (audit), which tells the two apart.
func (c *Client) lastSweepOutcome(ctx context.Context, q querier) (code, evidence string, err error) {
	err = q.QueryRow(ctx, `SELECT outcome, evidence FROM loom_resource_audit
		WHERE service=$1 AND action='sweep' AND reason IN ($2, $3) ORDER BY id DESC LIMIT 1`,
		c.reg.Service, sweepCleanup, sweepReportOnly).Scan(&code, &evidence)
	if errors.Is(err, ErrNoRows) {
		return "", "", nil
	}
	return code, evidence, err
}

// observe compares the drivers' inventories with the store and carries the
// suspects over from the last sweep. A driver in doubt is refused by itself.
func (s *resourceSweep) observe(ctx context.Context, r *resourceSweepReport) error {
	c := s.c
	r.refused, r.over = driverRefusals{}, map[string]int{}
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
	trusted := c.trustedDrivers(*before)
	if len(trusted) == 0 {
		return errResourceQuarantined
	}
	for _, driver := range c.quarantinedDrivers(*before) {
		r.refused[driver] = fmt.Errorf("%w: driver %q", errResourceQuarantined, driver)
	}
	began, err := c.agentClock(ctx, c.db)
	if err != nil {
		return err
	}
	inventories := c.resourceInventories(ctx, trusted)
	if err := ctx.Err(); err != nil {
		return err
	}
	// Read the store after the drivers: whatever they list was launched by an
	// attempt committed before that.
	owners, held, ended, err := s.owners(ctx, before.Incarnation)
	if err != nil {
		return err
	}
	if !s.leads() {
		return errResourceLeadership
	}
	for driver, n := range c.unregistered(held) {
		r.refused[driver] = heldByDriver{driver: n}.err(errResourceInventory)
	}
	// swept has the inventories that nothing is in doubt about. Nothing is
	// concluded about any other driver, neither from what it lists nor from
	// what it does not.
	swept, suspects := map[string][]ResourceHandle{}, map[resourceInstanceID]*resourceOrphan{}
	for _, driver := range trusted {
		inventory := inventories[driver]
		if inventory.err != nil {
			r.refused[driver] = inventory.err
			continue
		}
		r.listed += len(inventory.handles)
		found, err := c.suspectOrphans(inventory.handles, owners)
		if err != nil {
			r.refused[driver] = err
			continue
		}
		swept[driver] = inventory.handles
		maps.Copy(suspects, found)
	}
	c.lookForMissingResources(swept, owners, r)
	r.conflicting = s.warnOfConflicts(ctx, swept, owners)

	if s.incarnation != before.Incarnation || !s.unbroken(began) {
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
	// The suspects of a driver that was not swept are forgotten, so their grace
	// starts over.
	s.incarnation, s.ended, s.stopping, s.orphans = before.Incarnation, ended, 0, suspects
	past := func(id resourceInstanceID) bool {
		_, ok := swept[id.driver]
		return ok && suspects[id] == nil
	}
	maps.DeleteFunc(s.told, func(id resourceInstanceID, _ string) bool { return past(id) })
	maps.DeleteFunc(s.tried, func(id resourceInstanceID, _ int) bool { return past(id) })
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
func (s *resourceSweep) warnOfConflicts(ctx context.Context, swept map[string][]ResourceHandle, owners map[[2]string]*resourceOwnerRow) int {
	found := map[resourceInstanceID]bool{}
	for driver, inventory := range swept {
		for _, h := range inventory {
			owner := owners[[2]string{driver, h.Key.Name}]
			if owner == nil || !owner.resolvedGone() {
				continue
			}
			ref, err := canonicalResourceRef(h.Ref)
			if err != nil { // suspectOrphans has refused it
				continue
			}
			id := resourceInstanceID{driver, h.Key.Name, resourceBackendID(ref)}
			if found[id] = true; !s.warned[id] {
				s.c.log.WarnContext(ctx, "resource instance exists although its attempt was resolved as gone: it is not stopped until its loop or an operator releases the attempt",
					"driver", id.driver, "outside", id.outside, "resource", owner.name, "attempt", owner.attempt)
			}
		}
	}
	maps.DeleteFunc(s.warned, func(id resourceInstanceID, _ bool) bool {
		_, ok := swept[id.driver]
		return ok && !found[id]
	})
	maps.Copy(s.warned, found)
	return len(found)
}

// owners is resourceOwnerRows in one transaction with the binding they belong
// to. A reset refuses it. A driver trusted meanwhile is no matter to the others,
// and waits for the next sweep.
func (s *resourceSweep) owners(ctx context.Context, incarnation uuid.UUID) (owners map[[2]string]*resourceOwnerRow, held heldByDriver, at time.Time, err error) {
	c := s.c
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return nil, nil, at, err
	}
	defer tx.Rollback(ctx)
	b, err := c.lockTrustedBinding(ctx, tx)
	if err != nil {
		return nil, nil, at, err
	}
	if b.Incarnation != incarnation {
		return nil, nil, at, errResourceStale
	}
	if owners, held, err = c.resourceOwnerRows(ctx, tx); err != nil {
		return nil, nil, at, err
	}
	at, err = c.agentClock(ctx, tx)
	return owners, held, at, err
}

// resourceOwnerRows reads the service's attempts by driver and outside name, and
// counts those not released.
func (c *Client) resourceOwnerRows(ctx context.Context, q querier) (map[[2]string]*resourceOwnerRow, heldByDriver, error) {
	rows, err := q.Query(ctx, `SELECT driver, outside, owner_digest, spec_digest, status, handle, uncertain_start, aggregate_type, namespace, aggregate_id, name, attempt
		FROM loom_resources WHERE installation=$1 AND service=$2`, c.resourceInstallation(), c.reg.Service)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	owners, held := map[[2]string]*resourceOwnerRow{}, heldByDriver{}
	for rows.Next() {
		var o resourceOwnerRow
		var driver string
		var ref []byte
		if err := rows.Scan(&driver, &o.key.Name, &o.key.OwnerDigest, &o.key.SpecDigest, &o.status, &ref, &o.uncertain,
			&o.instance.aggregate, &o.instance.namespace, &o.instance.id, &o.name, &o.attempt); err != nil {
			return nil, nil, err
		}
		if o.status != ResourceReleased {
			held[driver]++
		}
		o.key.Scope, o.ref = c.resourceScope(driver), ref
		owners[[2]string{driver, o.key.Name}] = &o
	}
	return owners, held, rows.Err()
}

// suspectOrphans answers the instances of one driver that no attempt accounts
// for. One whose ownership is in doubt fails its whole inventory: if one is not what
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
// an instance and are not listed, by a driver that was swept. Only what the
// probe says is recorded.
func (c *Client) lookForMissingResources(swept map[string][]ResourceHandle, owners map[[2]string]*resourceOwnerRow, r *resourceSweepReport) {
	listed := map[[2]string]bool{}
	for driver, inventory := range swept {
		for _, h := range inventory {
			listed[[2]string{driver, h.Key.Name}] = true
		}
	}
	for name, o := range owners {
		if _, ok := swept[name[0]]; !ok || listed[name] {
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
	for id := range s.orphans {
		r.over[id.driver]++
	}
	maps.DeleteFunc(r.over, func(_ string, n int) bool { return n <= c.resourceSweepMax })
	for _, id := range slices.SortedFunc(maps.Keys(s.orphans), s.compareTurns) {
		o := s.orphans[id]
		if o == nil || r.over[id.driver] > 0 { // nil: its driver was refused meanwhile
			continue
		}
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
		decision, doubt, err := s.clean(ctx, o)
		s.stopping += min(c.clock.Since(tried), c.orphanStopTimeout(id.driver)+resourceCleanOverhead)
		if err != nil {
			return err
		}
		if doubt != nil {
			r.refused[id.driver] = fmt.Errorf("%w: driver %q", doubt, id.driver)
			maps.DeleteFunc(s.orphans, func(other resourceInstanceID, _ *resourceOrphan) bool { return other.driver == id.driver })
			continue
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

// clean stops one orphan under a cleanup claim. With a doubt the ground for
// stopping any other of its driver is gone, and with an error that for stopping
// any at all. The decision is on record.
func (s *resourceSweep) clean(ctx context.Context, o *resourceOrphan) (decision string, doubt, err error) {
	c := s.c
	claim, ok, err := c.claimResourceCleanup(ctx, o.handle, c.loopWorker, resourceCleanOverhead)
	if err != nil {
		return "", nil, err
	}
	if !ok {
		return "", errResourceClaimed, nil
	}
	if decision, err = s.stop(ctx, o, claim); err != nil {
		decision = sweepRefusal(err)
	}
	s.log(ctx, o, decision)
	// Record what happened even if the controller is shutting down.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), resourceClaimMargin)
	defer cancel()
	unrecorded := c.inTx(ctx, func(tx Tx) error {
		if _, err := c.settleResourceInstance(ctx, tx, claim, decision); err != nil {
			return err
		}
		return c.auditResource(ctx, tx, s.audit(o, decision, claim.epoch))
	})
	if unrecorded == nil && (errors.Is(err, errResourceIdentity) || errors.Is(err, errResourceClaimed)) {
		return decision, err, nil
	}
	return decision, nil, errors.Join(err, unrecorded)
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
// one transaction the binding is the one observed and trusts the driver, no
// attempt accounts for the instance, this controller leads, and the claim, which keeps an
// adoption out, is extended over the stop.
func (s *resourceSweep) confirm(ctx context.Context, o *resourceOrphan, claim resourceInstanceClaim, lease time.Duration) error {
	c := s.c
	return c.inTx(ctx, func(tx Tx) error {
		b, err := c.trustedResourceBinding(ctx, tx, o.id.driver)
		if err != nil {
			return err
		}
		if b.Incarnation != s.incarnation {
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
