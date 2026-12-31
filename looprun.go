package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/panics"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
)

// The loop runner. A @loop aggregate's look is called for each live
// instance by the rule in loop.go: no later than LoopEvery after its
// last look, within LoopSoon of an event for it, and at the first
// deadline among its waits. What the runtime has noted about each
// instance is one row of loom_loop_due:
//
//   - the first event of an instance writes its row, due at once;
//   - every later event sets event_at and brings next_look to within
//     LoopSoon, on the transaction that appends the event, so a rolled
//     back unit of work moves nothing;
//   - the runner claims the rows that are due, calls each look, runs
//     the commands it answers with as one unit of work, and writes the
//     next look by LoopState.NextLook.
//
// A look that says LookDone ends the instance's looks: its row is
// dropped, and an event that arrives for it later starts them again.
//
// A look that fails — it errs, a command it answers with is refused, or
// it panics, which is recovered and never kills the process — is
// counted (failures, last_error). LoopBackoff and Config.LoopFailureLimit
// pace retries. A classified failure without a retry time parks
// immediately. Classified holds require an explicit resume. A successful
// look clears the failure count.
//
// An instance is looked at by the look of the version it began with. One that
// no look of this build fits is held, and no other look runs
// (workflow_hold.go).
//
// A look that keeps sending the same commands while nothing recorded
// about its instance changes is held back (LoopState.Acting, loop.go): the events
// of a look's own commands are noted apart from events from outside
// (outside_at), the run is counted on the row (acting), and the look
// that begins a spell tells the service (Config.OnLoopActing).
//
// Looks run on every instance of the newest generation alive; a row is
// claimed with a lease. A paused runner can overlap a new claimant after
// expiry: commands must be idempotent, but only the current lease may
// settle the row or report a completed child.

const (
	// loopPoll is how often the runner asks for due looks. It bounds how
	// late a look is past its due time.
	loopPoll = 250 * time.Millisecond
	// loopLease is how long a claimed look is another runner's to leave
	// alone.
	loopLease = 30 * time.Second
	// loopBatch is how many due looks one pass claims.
	loopBatch = 50
)

// loops reports whether any aggregate of the registry declares a loop.
func (c *Client) loops() bool {
	for _, a := range c.reg.Aggregates {
		if a.Look != nil {
			return true
		}
	}
	return false
}

func (c *Client) looping(aggregate string) *AggregateDef {
	for _, a := range c.reg.Aggregates {
		if a.Name == aggregate && a.Look != nil {
			return a
		}
	}
	return nil
}

// loopInstance names one instance of a @loop aggregate.
type loopInstance struct {
	aggregate, namespace string
	id                   uuid.UUID
}

type ownLookKey struct{}

// withOwnLook marks ctx as the unit of work of a look's own commands:
// the events it appends on that instance are the look's doing.
func withOwnLook(ctx context.Context, in loopInstance) context.Context {
	return context.WithValue(ctx, ownLookKey{}, in)
}

// noteLoopEvents brings forward the next look of each looping instance
// evts belong to: created due at once, and after that within LoopSoon
// of the event. An event the instance's own look caused — appended by
// the unit of work of the commands it answered with — is noted as an
// event (event_at) and not as one from outside (outside_at): the look
// that ends writes the next look itself, and holds it back when its
// looks keep acting without progress (LoopState.NextLook).
func (c *Client) noteLoopEvents(ctx context.Context, tx Tx, evts []*Event) error {
	own, _ := ctx.Value(ownLookKey{}).(loopInstance)
	targets, _ := ctx.Value(loopHandoffTargetsKey{}).([]ChildRef)
	seen := map[loopInstance]bool{}
	for _, e := range evts {
		in := loopInstance{e.AggregateType, e.Namespace, e.AggregateID}
		if seen[in] || c.looping(e.AggregateType) == nil {
			continue
		}
		seen[in] = true
		outside := in != own
		ref := ChildRef{Aggregate: in.aggregate, Namespace: in.namespace, ID: in.id}
		bounded := slices.Contains(targets, ref)
		var lockTimeout string
		if bounded {
			// The command can reach a handoff row through an emitted event
			// before settlement reaches that same row.
			if err := tx.QueryRow(ctx, `SHOW lock_timeout`).Scan(&lockTimeout); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '100ms'`); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look, event_at, outside_at, event_version, outside_version, definition_version)
			VALUES ($1,$2,$3,$4, clock_timestamp(), clock_timestamp(), CASE WHEN $6 THEN clock_timestamp() END, 1, CASE WHEN $6 THEN 1 ELSE 0 END, `+c.newLoopVersionSQL(e.AggregateType, "$7")+`)
			ON CONFLICT (service, aggregate_type, namespace, aggregate_id) DO UPDATE
			SET event_at = clock_timestamp(),
			    event_version = COALESCE(loom_loop_due.event_version, 1) + 1,
			    outside_at = CASE WHEN $6 THEN clock_timestamp() ELSE loom_loop_due.outside_at END,
			    outside_version = CASE WHEN $6 THEN COALESCE(loom_loop_due.outside_version, 1) + 1 ELSE loom_loop_due.outside_version END,
			    next_look = LEAST(loom_loop_due.next_look, clock_timestamp() + $5 * interval '1 microsecond')`,
			c.reg.Service, e.AggregateType, e.Namespace, e.AggregateID, LoopSoon.Microseconds(), outside, c.newLoopVersion(e.AggregateType))
		if bounded {
			if err != nil {
				return handoffError(ref, err)
			}
			_, err = tx.Exec(ctx, `SELECT set_config('lock_timeout', $1, true)`, lockTimeout)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

type loopHandoffTargetsKey struct{}

// noteLoopAnswer brings a loop forward at once for an approval or agent answer.
func (c *Client) noteLoopAnswer(ctx context.Context, tx Tx, aggregate, namespace string, id uuid.UUID) error {
	_, err := tx.Exec(ctx, `
		UPDATE loom_loop_due SET event_at = clock_timestamp(), outside_at = clock_timestamp(),
		    event_version = COALESCE(event_version, 1) + 1,
		    outside_version = COALESCE(outside_version, 1) + 1,
		    next_look = LEAST(next_look, clock_timestamp())
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
		c.reg.Service, aggregate, namespace, id)
	return err
}

type loopInput struct {
	version int64
	pending bool
}

func readLoopInput(version *int64, at, looked time.Time, observed *time.Time) loopInput {
	if version == nil {
		// A pre-upgrade row has no observation to compare with yet.
		return loopInput{pending: at.After(looked)}
	}
	// A legacy writer can change the timestamp without advancing the version.
	// Keep the raw version for comparisons against the claim snapshot.
	return loopInput{version: *version, pending: *version != 0 || (observed != nil && !at.Equal(*observed))}
}

// readLoopInputs is the event and outside input a row holds for its next look,
// by the versions and observed times its last look left. state holds the row's
// Looked, Event and Outside.
func readLoopInputs(state LoopState, wakeVersion int64, eventVersion, outsideVersion *int64, eventObserved, outsideObserved *time.Time) (event, outside loopInput) {
	event = readLoopInput(eventVersion, state.Event, state.Looked, eventObserved)
	outside = readLoopInput(outsideVersion, state.Outside, state.Looked, outsideObserved)
	// An older writer may change only outside_at if event_at repeats.
	// Explicit wakes also change outside_at, with a separate wake version.
	if wakeVersion == 0 && outsideObserved != nil && !state.Outside.Equal(*outsideObserved) {
		event.pending = true
	}
	return event, outside
}

func (in loopInput) settledVersion(changed, succeeded bool) int64 {
	if changed || (in.pending && !succeeded) {
		// Carry legacy input forward as a pending version so recording the
		// observed timestamp cannot consume it on a failed or overlapping turn.
		return max(in.version, 1)
	}
	return 0
}

// startLoopRunner looks at due instances until ctx ends, once the
// instance knows where it stands among the generations.
func (c *Client) startLoopRunner(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	c.askHolds.Store(true)
	c.goClocked(ctx, "loops", func(ctx context.Context) {
		defer close(done)
		defer c.resourceRefreshes.Wait()
		select {
		case <-ctx.Done():
			return
		case <-c.beatReady():
		}
		// A build without any loop has nothing to do here, unless the store
		// still has instances of one. It asks when it becomes the newest.
		loops, every := c.loops(), loopPoll
		if !loops {
			every = LoopSoon
		}
		t := c.clock.NewTicker(ctx, every)
		defer t.Stop()
		var holds holdChecks
		for {
			// an instance a newer generation has superseded leaves the
			// looks to it: they are the newest build's code to run
			for c.newest() {
				if !loops {
					if !c.askHolds.Swap(false) {
						break
					}
					left, err := c.hasLoops(ctx)
					if err != nil {
						c.askHolds.Store(true)
						if ctx.Err() == nil {
							c.log.ErrorContext(ctx, "loop runner failed", "error", err)
						}
						break
					}
					if !c.holdsRemovedLoops() {
						if left {
							c.log.WarnContext(ctx, "the store has instances of loops that this build does not have: they are not looked at, and not held, since a build without a generation cannot tell whether a newer one has them")
						}
						return
					}
					if !left {
						if c.gen.n <= 0 {
							return // no other build runs beside this one
						}
						break
					}
					loops = true
					c.askHolds.Store(true)
				}
				c.checkVersionHolds(ctx, &holds)
				n, err := c.lookDue(ctx, loopBatch)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					c.log.ErrorContext(ctx, "loop runner failed", "error", err)
					break
				}
				if n < loopBatch {
					break
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C():
			}
		}
	})
	return done
}

// dueLook is one claimed row.
type dueLook struct {
	aggregate, namespace string
	id                   uuid.UUID
	state                LoopState
	leaseTo              time.Time // this claim's token; cleanup never clears a newer lease
	// fired is the declared deadlines that expired and have held since
	fired []string
	// notes is what happened to the instance's children since its last
	// look (supervise.go)
	notes         []ChildNote
	parentUnknown bool // failed to load the state naming the supervisor
	wakeVersion   int64
	eventInput    loopInput
	outsideInput  loopInput
	inboxThrough  int64 // last cursor exposed to the callback, zero for an empty batch
	inboxMore     bool
	contention    *HandoffContention
	// version is the definition_version of the row: the look's version, which
	// a plan frozen by it takes over. Nil means 1.
	version *int
}

// lookDue claims up to limit due looks and makes each. It answers how
// many it claimed.
func (c *Client) lookDue(ctx context.Context, limit int) (int, error) {
	var due []dueLook
	if c.pool == nil {
		d, err := c.lookDueSQLite(ctx, limit)
		if err != nil {
			c.releaseLooks(d)
			return 0, err
		}
		due = d
	} else {
		// Fix the claim set once: rescanning a locking LIMIT inside the
		// UPDATE join can pick different rows and exceed the batch limit.
		rows, err := c.db.Query(ctx, `
			WITH due AS MATERIALIZED (
				SELECT aggregate_type, namespace, aggregate_id FROM loom_loop_due
				WHERE service=$1 AND next_look <= now() AND (leased_until IS NULL OR leased_until < now()) AND `+loopRetryReady+`
				ORDER BY next_look
				LIMIT $2
				FOR UPDATE SKIP LOCKED
			)
			UPDATE loom_loop_due d SET leased_until = now() + $3 * interval '1 second',
			    lease_worker = $4, lease_worker_until = now() + $3 * interval '1 second'
			FROM due
			WHERE d.service=$1 AND d.aggregate_type=due.aggregate_type AND d.namespace=due.namespace AND d.aggregate_id=due.aggregate_id
			RETURNING d.aggregate_type, d.namespace, d.aggregate_id, d.leased_until, d.looked_at, d.event_at, d.waits, d.deadlines_fired, d.child_notes, d.wake_version,
			          d.outside_at, d.event_version, d.outside_version, d.event_observed_at, d.outside_observed_at, d.handoff_contention, d.definition_version`,
			c.reg.Service, limit, int(loopLease.Seconds()), c.loopWorker)
		if err != nil {
			return 0, err
		}
		for rows.Next() {
			var l dueLook
			if err := l.scanClaim(rows, &l.aggregate, &l.namespace, &l.id, &l.leaseTo); err != nil {
				rows.Close()
				return 0, err
			}
			due = append(due, l)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return 0, err
		}
	}
	for i, l := range due {
		if err := c.look(ctx, l); err != nil {
			if errors.Is(err, errHoldSuperseded) {
				c.releaseLooks(due[i+1:])
				// The next beat says the same, or that it has gone again.
				if !c.superseded.Swap(true) {
					c.log.InfoContext(ctx, "a newer generation is alive: this instance holds no workflow, and leaves its looks to it", c.genAttrs()...)
				}
				return i, nil
			}
			if ctx.Err() != nil {
				c.releaseLooks(due[i:])
				return len(due), err
			}
			c.log.ErrorContext(ctx, "look failed: it is looked at again after a backoff, and parked for its operators past the failure limit", "aggregate", l.aggregate, "namespace", l.namespace, "id", l.id, "error", err)
		}
	}
	return len(due), nil
}

// releaseLooks returns a cancelled runner's uncompleted claims, rather
// than making a clean restart wait for loopLease. A newer claimant may
// already own an expired item, so cleanup is conditional on our token.
func (c *Client) releaseLooks(due []dueLook) {
	if len(due) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, l := range due {
		if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=NULL, lease_worker=NULL, lease_worker_until=NULL
   WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND leased_until=$5`,
			c.reg.Service, l.aggregate, l.namespace, l.id, l.leaseTo); err != nil {
			c.log.WarnContext(ctx, "loop claim release failed; lease will expire", "aggregate", l.aggregate, "id", l.id, "error", err)
		}
	}
}

// lookDueSQLite is lookDue's claim on SQLite, where UPDATE cannot both
// join a FOR UPDATE SKIP LOCKED-claimed subquery and RETURNING the
// row's pre-update value. A single process has no other claimant to skip
// past, so claiming each candidate row with the same not-already-leased
// condition the read just saw, re-checked at update time, is enough.
func (c *Client) lookDueSQLite(ctx context.Context, limit int) ([]dueLook, error) {
	var due []dueLook
	rows, err := c.db.Query(ctx, `
		SELECT aggregate_type, namespace, aggregate_id FROM loom_loop_due
		WHERE service=$1 AND next_look <= now() AND (leased_until IS NULL OR leased_until < now()) AND `+loopRetryReady+`
		ORDER BY next_look
		LIMIT $2`, c.reg.Service, limit)
	if err != nil {
		return due, err
	}
	var candidates []loopInstance
	for rows.Next() {
		var cand loopInstance
		if err := rows.Scan(&cand.aggregate, &cand.namespace, &cand.id); err != nil {
			rows.Close()
			return due, err
		}
		candidates = append(candidates, cand)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return due, err
	}

	leaseTo := c.workflowNow().Add(loopLease)
	for _, cand := range candidates {
		l, claimed, err := c.claimLook(ctx, cand, leaseTo)
		if err != nil {
			return append(due, l), err
		}
		if claimed {
			due = append(due, l)
		} // else claimed, or looked at and unleashed, since the read above
	}
	return due, nil
}

// claimLook claims one due look, if it is still due and unclaimed. The look it
// answers with an error may be claimed all the same.
func (c *Client) claimLook(ctx context.Context, in loopInstance, leaseTo time.Time) (l dueLook, claimed bool, err error) {
	l = dueLook{aggregate: in.aggregate, namespace: in.namespace, id: in.id, leaseTo: leaseTo}
	tag, err := c.db.Exec(ctx, `
		UPDATE loom_loop_due SET leased_until = $5, lease_worker = $6, lease_worker_until = $5
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
		  AND next_look <= now() AND (leased_until IS NULL OR leased_until < now()) AND `+loopRetryReady,
		c.reg.Service, in.aggregate, in.namespace, in.id, leaseTo, c.loopWorker)
	if err != nil || tag.RowsAffected() == 0 {
		return l, false, err
	}
	row := c.db.QueryRow(ctx, `
		SELECT looked_at, event_at, waits, deadlines_fired, child_notes, wake_version, outside_at, event_version, outside_version,
		       event_observed_at, outside_observed_at, handoff_contention, definition_version FROM loom_loop_due
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
		c.reg.Service, in.aggregate, in.namespace, in.id)
	return l, true, l.scanClaim(row)
}

func (l *dueLook) scanClaim(row ScanRow, prefix ...any) error {
	var (
		looked, event, outside          *time.Time
		eventObserved, outsideObserved  *time.Time
		waits, fired, notes, contention []byte
		eventVersion, outsideVersion    *int64
	)
	if err := row.Scan(append(prefix, &looked, &event, &waits, &fired, &notes, &l.wakeVersion, &outside, &eventVersion, &outsideVersion,
		&eventObserved, &outsideObserved, &contention, &l.version)...); err != nil {
		return err
	}
	if looked != nil {
		l.state.Looked = *looked
	}
	if event != nil {
		l.state.Event = *event
	}
	if outside != nil {
		l.state.Outside = *outside
	}
	l.eventInput, l.outsideInput = readLoopInputs(l.state, l.wakeVersion, eventVersion, outsideVersion, eventObserved, outsideObserved)
	_ = json.Unmarshal(waits, &l.state.Waits)
	_ = json.Unmarshal(fired, &l.fired)
	l.notes, _ = decodeChildNotes(notes)
	if len(contention) > 0 {
		return json.Unmarshal(contention, &l.contention)
	}
	return nil
}

// look makes one claimed look and writes when the next is. A look that
// fails, panics, or whose commands are refused, is noted as made and
// counted: the instance is looked at again after LoopBackoff of its
// failures, or parked past the limit, and what it decides then it
// decides afresh.
func (c *Client) look(ctx context.Context, l dueLook) error {
	// Another runner can reclaim the tail of a slow batch before we
	// reach it. Check ownership in the existing clock read.
	entered := c.clock.Now()
	start, clockErr := c.lookClaimClock(ctx, l)
	if errors.Is(clockErr, ErrNoRows) {
		return nil
	}
	if clockErr != nil {
		return clockErr
	}
	// Do not charge a batch's slow neighbours to the next callback. Only
	// extend a still-live claim, and use the new token for cleanup too.
	if l.leaseTo.Sub(start) < loopLease-time.Second {
		until := start.Add(loopLease)
		// Give the parameter the same type in the assignment and CASE on PostgreSQL.
		tag, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$6::timestamptz,
			lease_worker_until=CASE WHEN lease_worker_until=leased_until THEN $6::timestamptz END
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
			AND leased_until=$5 AND leased_until >= clock_timestamp()`,
			c.reg.Service, l.aggregate, l.namespace, l.id, l.leaseTo, until)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		l.leaseTo = until
		defer func() {
			if ctx.Err() != nil {
				c.releaseLooks([]dueLook{l})
			}
		}()
	}
	return c.runLook(ctx, l, start, entered)
}

// lookClaimClock uses database time and confirms that the lease is still live.
func (c *Client) lookClaimClock(ctx context.Context, l dueLook) (time.Time, error) {
	row := c.db.QueryRow(ctx, `SELECT clock_timestamp() FROM loom_loop_due
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
		AND leased_until=$5 AND leased_until >= clock_timestamp()`, c.reg.Service, l.aggregate, l.namespace, l.id, l.leaseTo)
	var start time.Time
	var clockErr error
	if c.pool == nil {
		var us int64
		clockErr = row.Scan(&us)
		start = time.UnixMicro(us).UTC()
	} else {
		clockErr = row.Scan(&start)
	}
	return start, clockErr
}

// start is the database clock, entered the local time before the clock read.
func (c *Client) runLook(ctx context.Context, l dueLook, start, entered time.Time) (retErr error) {
	ctx, end := c.tel.span(ctx, "loom.loop.look", attribute.String("loom.aggregate", l.aggregate),
		attribute.String("loom.namespace", l.namespace), attribute.String("loom.aggregate_id", l.id.String()))
	defer func() { end(retErr) }()
	if l.contention != nil && l.contention.Attempts >= HandoffContentionLimit {
		if err := c.probeHandoff(ctx, l.contention.Target); err != nil {
			if busy := asHandoffBusy(err); busy != nil {
				return c.deferHandoff(ctx, l, busy)
			}
			return err
		}
	}
	loop := c.looping(l.aggregate)
	if loop == nil && !c.holdsRemovedLoops() {
		// this build's registry has no loop for it: leave the row to a
		// build that does
		c.log.WarnContext(ctx, "this build has no loop of the instance: it is left to a build that has", "aggregate", l.aggregate, "namespace", l.namespace, "id", l.id)
		_, err := c.looked(ctx, l, start, Looking{}, nil, l.fired, false, nil, nil, 0)
		return err
	}
	var def *AggregateDef // the loop at the instance's version
	if loop != nil {
		def = loop.ForVersion(versionOf(l.version))
	}
	// The store may hold resources of the instance that this build's schema no
	// longer declares. Only a service that has any is asked.
	resources := def != nil && len(def.Resources) > 0
	uses, err := c.knowsResources(ctx, c.db)
	if err != nil {
		return err
	}
	if resources || uses {
		held, known, err := c.holdEndingLook(ctx, l)
		if busy := asHandoffBusy(err); busy != nil {
			return c.deferHandoff(ctx, l, busy)
		}
		if err != nil || held {
			return err
		}
		resources = resources || known
	}
	if def == nil {
		return c.holdLook(ctx, l, start)
	}
	// Bound cooperative work to the remaining lease. Reserve the last
	// fifth for recording failure on the parent context. Use the store's
	// time difference to tolerate clock skew.
	limit := entered.Add(l.leaseTo.Sub(start) * 4 / 5)
	work, cancel := c.clock.WithDeadline(ctx, limit)
	defer cancel()
	var (
		parent *ChildRef // the instance's supervisor, when it declares one
		agg    AggregateState
	)
	// Count preparation errors and failed settlements in a fresh transaction.
	// Discard all pending requests. If a previous commit actually succeeded
	// despite an ambiguous error, its lease has gone and this does nothing.
	fail := func(cause error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		_, err := c.looked(ctx, l, start, Looking{}, &lookSaid{}, l.fired, true, cause, parent, 0)
		return errors.Join(cause, err)
	}
	if len(def.Deadlines) > 0 || def.Parent != nil {
		// the declared deadlines' waits follow the state as it stands,
		// and the state names the instance's parent
		state, _, err := c.load(work, c.db, l.aggregate, l.namespace, l.id)
		if err != nil {
			l.parentUnknown = def.Parent != nil
			return fail(err)
		}
		if def.Parent != nil {
			if pid := uuidOf(def.Parent.ID(state)); pid != uuid.Nil {
				parent = &ChildRef{Aggregate: def.Parent.Aggregate, Namespace: l.namespace, ID: pid}
			}
		}
		agg = state
	}
	turn := StartLook(l.state, l.fired, def.Deadlines, agg, start)
	turn.said.version = l.version
	// what AskAgent needs to know, beside whatever the deadlines said
	turn.Mesh(def.Agents, c.mesh != nil, c.meshTenant)
	turn.Aggregate(def)
	told := &turn.Told
	told.Aggregate, told.Namespace, told.ID = l.aggregate, l.namespace, l.id
	told.Event = l.eventInput.pending
	told.Woken = l.wakeVersion != 0
	if told.Woken {
		messages, err := c.readWorkflowInbox(work, l.aggregate, l.namespace, l.id, 0, workflowInboxBatch+1, true)
		if err != nil {
			return fail(err)
		}
		l.inboxMore = len(messages) > workflowInboxBatch
		told.Inbox = messages[:min(len(messages), workflowInboxBatch)]
		if len(told.Inbox) > 0 {
			l.inboxThrough = told.Inbox[len(told.Inbox)-1].Cursor
		}
	}
	if c.supervises(l.aggregate) {
		children, err := c.childrenOf(work, l.aggregate, l.namespace, l.id)
		if err != nil {
			return fail(err)
		}
		told.Children = children
	}
	// Drain notes queued before a schema change removed the last child type.
	told.ChildNotes = l.notes
	// an approval nobody answered takes its deadline action before the
	// look that is told its wait has expired
	if err := c.settleAtDeadline(work, l.aggregate, l.namespace, l.id, start, told.Expired); err != nil {
		return fail(err)
	}
	if told.Approvals, err = c.approvalsOf(work, l.aggregate, l.namespace, l.id); err != nil {
		return fail(err)
	}
	// Expire timed-out agents before the callback reads their attempts.
	if len(def.Agents) > 0 {
		if err := c.prepareLookAgents(work, told); err != nil {
			return fail(err)
		}
	}
	if resources {
		// On the runner's context: the look's deadline is no failed probe.
		if err := c.refreshLookResources(ctx, loopInstance{l.aggregate, l.namespace, l.id}); err != nil {
			return fail(err)
		}
		if err := c.prepareLookResources(work, told, &turn.said.resources, def.Resources); err != nil {
			return fail(err)
		}
	}
	lctx := turn.Context(withReader(work, c))
	var atomicAfter *lookedAs
	var sent []string // the commands the look answered with, by type
	lookErr := asked(func() (err error) {
		// a look that panics has failed; it does not take the process
		defer func() {
			if r := recover(); r != nil {
				text := panics.Text(r)
				err = fmt.Errorf("loom: look at %s %s panicked: %s", l.aggregate, l.id, text)
				c.log.ErrorContext(ctx, "look panicked", "aggregate", l.aggregate, "namespace", l.namespace, "id", l.id, "panic", text, "stack", string(debug.Stack()))
			}
		}()
		if err := work.Err(); err != nil {
			return err
		}
		cmds, err := def.Look(lctx)
		// If the client was stopped meanwhile no command starts, so a look that answers with
		// any is made again. One without has ended, and is recorded. The client's own context
		// may have a deadline too: the earlier of the two is the one that work has.
		// Work is asked once, or the stop could come between two answers.
		first, _ := work.Deadline()
		ended := work.Err()
		stopped := errors.Is(ended, context.Canceled) || ended != nil && first.Before(limit)
		if err == nil && !(stopped && len(cmds) == 0 && len(turn.said.operationCommands) == 0) {
			err = ended
		}
		if err == nil {
			err = turn.Validate()
		}
		if err == nil && len(turn.said.operationCommands) > 0 {
			cmds = slices.Concat(turn.said.operationCommands, cmds)
		}
		if err == nil && len(cmds) > 0 {
			sent = make([]string, len(cmds))
			for i, cmd := range cmds {
				sent[i] = cmd.LoomCommand()
			}
			turn.Sent(cmds...)
			// the events these commands emit on the instance are the
			// look's own: they do not count as news from outside
			dctx := withOwnLook(work, loopInstance{l.aggregate, l.namespace, l.id})
			dctx = WithMeta(dctx, Metadata{CausationID: "loop:" + l.aggregate + "/" + l.id.String()})
			// Staged operation decisions and their commands share the fenced
			// settlement, just like a supervised handoff. So do resource
			// intents and note acknowledgements.
			if parent == nil && !resources && len(turn.said.restarts) == 0 && turn.said.plan == nil && len(turn.said.operations) == 0 && len(turn.said.repairs) == 0 {
				return c.Dispatch(dctx, cmds...)
			}
			if c.pool != nil {
				var targets []ChildRef
				if parent != nil && (turn.said.done || len(told.Expired) > 0) {
					targets = append(targets, *parent)
				}
				for _, child := range told.Children {
					if slices.Contains(turn.said.restarts, child.ChildRef) {
						targets = append(targets, child.ChildRef)
					}
				}
				if len(targets) > 0 {
					dctx = context.WithValue(dctx, loopHandoffTargetsKey{}, targets)
				}
			}
			var settled LookTurn
			return c.dispatch(dctx, func(ctx context.Context, tx Tx) error {
				settled = *turn
				decision := *turn.said
				decision.waits = slices.Clone(decision.waits)
				decision.stopped = slices.Clone(decision.stopped)
				settled.said = &decision
				settled.settle(nil)
				return c.prepareLookRequests(ctx, tx, l, start, settled.Told, settled.said)
			}, func(ctx context.Context, tx Tx) error {
				after, err := c.settleLookTx(ctx, tx, l, start, settled.Told, settled.said, settled.Fired, true, nil, parent, len(settled.Told.ChildNotes))
				if err == nil && after.superseded {
					return errLoopClaimLost
				}
				if err == nil {
					atomicAfter = &after
				}
				return err
			}, cmds...)
		}
		return err
	}())
	// a look that failed started and ended nothing: what it said is
	// dropped with it, and the waits it was told had expired are told
	// again
	if errors.Is(lookErr, errOperationRunChanged) {
		c.releaseLooks([]dueLook{l})
		return nil
	}
	if errors.Is(lookErr, errLoopClaimLost) {
		return nil
	}
	if busy := asHandoffBusy(lookErr); busy != nil {
		return c.deferHandoff(ctx, l, busy)
	}
	var after lookedAs
	if atomicAfter != nil {
		if lookErr != nil {
			return fail(lookErr) // a lost commit reply is fenced by the original claim
		}
		after = *atomicAfter
	} else {
		turn.settle(lookErr)
		var err error
		record := ctx
		if lookErr == nil { // it has ended, and its commands have committed
			record = recording(ctx)
		}
		after, err = c.looked(record, l, start, turn.Told, turn.said, turn.Fired, true, lookErr, parent, len(turn.Told.ChildNotes))
		if errors.Is(err, errOperationRunChanged) {
			c.releaseLooks([]dueLook{l})
			return nil
		}
		if err != nil {
			return fail(errors.Join(lookErr, err))
		}
	}
	if after.superseded {
		return nil // another runner owns the outcome and any parent notification
	}
	// the look that makes it LoopActingFrom in a row begins the spell:
	// said once, here, and not again until something has moved
	if after.state.Acting == LoopActingFrom {
		c.loopActing(ctx, l, sent, after)
	}
	// the open requests with no job yet, this look's among them, are
	// offered once their waits are held
	if len(def.Agents) > 0 {
		c.offerAgents(ctx, l.aggregate, l.namespace, l.id)
	}
	// the look's intents are committed: a failed look has none
	if lookErr == nil && (len(turn.said.resources.intents) > 0 || turn.said.done || turn.said.ending != nil) {
		c.nudgeResources()
	}
	return lookErr
}

// looked notes a look made at start: the lease given up, the waits as
// the look left them (settleWaits, over what the row holds now, so a
// wait started from outside while it ran is kept), the look's outcome
// when made (LoopState.AfterLook, then ParkPast the failure limit), the
// declared deadlines that have fired, and the next look by
// LoopState.NextLook — an event that arrived after claim brings it to
// within LoopSoon. A look not made (no loop in this build) leaves the
// failures as they stand.
// It answers the instance as the look left it and when it is next
// looked at. A successful look consumes only the input it saw.
func (c *Client) looked(ctx context.Context, l dueLook, start time.Time, told Looking, said *lookSaid, fired []string, made bool, lookErr error, parent *ChildRef, toldNotes int) (after lookedAs, err error) {
	defer func() {
		if busy := asHandoffBusy(err); busy != nil {
			after, err = lookedAs{superseded: true}, c.deferHandoff(ctx, l, busy)
		}
	}()
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return after, err
	}
	defer tx.Rollback(ctx)
	if err := c.prepareLookRequests(ctx, tx, l, start, told, said); err != nil {
		return after, err
	}
	after, err = c.settleLookTx(ctx, tx, l, start, told, said, fired, made, lookErr, parent, toldNotes)
	if err != nil || after.superseded {
		return after, err
	}
	return after, tx.Commit(ctx)
}

var errLoopClaimLost = errors.New("loom: loop claim lost during command settlement")

func (c *Client) prepareLookRequests(ctx context.Context, tx Tx, l dueLook, start time.Time, told Looking, said *lookSaid) error {
	// Lock request rows before the loop row, as AnswerApproval and
	// settleAgent do. If the lease check below fails we roll everything
	// back: a request can never be visible without its matching deadline.
	if said != nil {
		if len(said.agents) > 0 {
			if err := c.openAgents(ctx, tx, l.aggregate, l.namespace, l.id, told, said, start); err != nil {
				return err
			}
		}
		// Last request of each name wins, as in settleWaits. If an answer
		// raced this turn, do not resurrect its already cleared wait.
		for i, a := range said.approvals {
			if slices.ContainsFunc(said.approvals[i+1:], func(b Approval) bool { return a.Name == b.Name }) {
				continue
			}
			opened, err := c.writeApproval(ctx, tx, l.aggregate, l.namespace, l.id, a, &told)
			if err != nil {
				return err
			}
			if !opened {
				said.waits = slices.DeleteFunc(said.waits, func(w Wait) bool { return w.Name == approvalWait(a.Name) })
			}
		}
		for _, r := range said.withdrawn {
			withdrawn, err := c.writeWithdrawn(ctx, tx, l.aggregate, l.namespace, l.id, r)
			if err != nil {
				return err
			}
			if withdrawn {
				said.stopped = append(said.stopped, approvalWait(r.Name))
			} else {
				said.done = false // the look has not seen what stands instead
			}
		}
		if err := c.settleLookResources(ctx, tx, loopInstance{l.aggregate, l.namespace, l.id}, said); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) settleLookTx(ctx context.Context, tx Tx, l dueLook, start time.Time, told Looking, said *lookSaid, fired []string, made bool, lookErr error, parent *ChildRef, toldNotes int) (after lookedAs, err error) {
	var (
		event, outside               *time.Time
		held, notes, priorFailure    []byte
		prior                        LoopState
		priorParentType              *string
		priorParentID                *uuid.UUID
		wakeVersion                  int64
		eventVersion, outsideVersion int64
	)
	err = tx.QueryRow(ctx, `
		SELECT event_at, outside_at, acting, acting_sent, waits, failures, last_error, parked, child_notes, parent_type, parent_id, wake_version,
		       coalesce(event_version,0), coalesce(outside_version,0), workflow_failure, workflow_retry_at FROM loom_loop_due
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND leased_until=$5
		FOR UPDATE`,
		c.reg.Service, l.aggregate, l.namespace, l.id, l.leaseTo).Scan(&event, &outside, &prior.Acting, &prior.Sent, &held, &prior.Failures, &prior.LastError, &prior.Parked, &notes, &priorParentType, &priorParentID, &wakeVersion, &eventVersion, &outsideVersion, &priorFailure, &prior.RetryAt)
	if errors.Is(err, ErrNoRows) {
		return lookedAs{superseded: true}, nil
	}
	if err != nil {
		return after, err
	}
	if made && lookErr == nil && said != nil && said.plan != nil {
		advances := slices.ContainsFunc(said.operations, func(d operationRunDraft) bool { return d.id == said.plan.id && d.raw != nil })
		if err := c.writeOperationPlan(ctx, tx, l, said.plan, advances); err != nil {
			return after, err
		}
	}
	if made && lookErr == nil && said != nil {
		self := ChildRef{l.aggregate, l.namespace, l.id}
		for _, operation := range said.operations {
			if err := c.updateOperationRun(ctx, tx, self, operation); err != nil {
				return after, err
			}
		}
		for _, repair := range said.repairs {
			if err := c.writeOperationRepair(ctx, tx, self, repair); err != nil {
				return after, err
			}
		}
		if said.done {
			active, err := c.operationRunsPending(ctx, tx, self)
			if err != nil {
				return after, err
			}
			said.done = !active
		}
	}
	if !made && len(priorFailure) > 0 {
		if err := json.Unmarshal(priorFailure, &prior.Failure); err != nil {
			return after, err
		}
	}
	var holding []Wait
	_ = json.Unmarshal(held, &holding)
	prior.Waits = holding
	if event != nil {
		prior.Event = *event
	}
	if outside != nil {
		prior.Outside = *outside
	}
	if l.parentUnknown && priorParentType != nil && priorParentID != nil {
		parent = &ChildRef{Aggregate: *priorParentType, Namespace: l.namespace, ID: *priorParentID}
	}
	// Write before the final lease check: if we expire waiting for a
	// busy parent, both changes must roll back.
	notify := func(done, parked bool, lastError string, failure *WorkflowFailure) error {
		if parent == nil {
			return nil
		}
		self := ChildRef{Aggregate: l.aggregate, Namespace: l.namespace, ID: l.id}
		var out []ChildNote
		if parked {
			out = append(out, ChildNote{ChildRef: self, What: ChildParked, LastError: lastError, Failure: failure, At: start})
		}
		for _, w := range told.Expired {
			if heldWaitTold(w, l.state.Looked) {
				continue
			}
			out = append(out, ChildNote{ChildRef: self, What: ChildWaitExpired, Wait: w.Name, At: start})
		}
		if done {
			out = append(out, ChildNote{ChildRef: self, What: ChildDone, At: start})
		}
		return c.noteParent(ctx, tx, *parent, out)
	}
	pending, err := decodeChildNotes(notes)
	if err != nil {
		return after, err
	}
	if lookErr == nil && said != nil && len(said.restarts) > 0 {
		self := ChildRef{Aggregate: l.aggregate, Namespace: l.namespace, ID: l.id}
		if err := c.restartChildren(ctx, tx, self, said.restarts); err != nil {
			return after, err
		}
	}
	if made && lookErr == nil && l.inboxThrough > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE loom_workflow_inbox SET handled=true
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND NOT handled AND cursor<=$5`,
			c.reg.Service, l.aggregate, l.namespace, l.id, l.inboxThrough); err != nil {
			return after, err
		}
	}
	newWake := wakeVersion != l.wakeVersion
	newOutside := outsideVersion != l.outsideInput.version || !prior.Outside.Equal(l.state.Outside)
	newEvent := eventVersion != l.eventInput.version || !prior.Event.Equal(l.state.Event) || (newOutside && !newWake)
	activity := lookActivity{
		outsideSinceLast: l.outsideInput.pending || newOutside,
		newEvent:         newEvent,
		newOutside:       newOutside,
	}
	if made && lookErr == nil && !newWake && !l.inboxMore {
		wakeVersion = 0
	}
	// The row lock protects the claim token, not the passage of time.
	// Check the live clock at each final write (now() on PostgreSQL is
	// transaction start). Losing the lease rolls back requests and handoffs.
	// LookDone is conditional on the snapshot we actually saw. An
	// external wait does not stamp event_at, and news can arrive between
	// claiming this batch and starting this look. Decide under the same
	// row lock as normal settlement; never delete a replacement claim.
	if said != nil && said.done && !newWake && !newEvent && !l.inboxMore && len(pending) == toldNotes && sameWaits(prior.Waits, l.state.Waits) {
		if err := notify(true, false, "", nil); err != nil {
			return after, err
		}
		if err := c.noteLoopEnded(ctx, tx, loopInstance{l.aggregate, l.namespace, l.id}); err != nil {
			return after, err
		}
		tag, err := tx.Exec(ctx, `DELETE FROM loom_loop_due
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
			AND leased_until >= clock_timestamp()`,
			c.reg.Service, l.aggregate, l.namespace, l.id)
		if err != nil {
			return after, err
		}
		if tag.RowsAffected() == 0 {
			return lookedAs{superseded: true}, nil
		}
		return lookedAs{done: true}, nil
	}
	state, next := lookEnded(prior, start, told, said, made, lookErr, c.loopFails, activity)
	if (newWake || (lookErr == nil && l.inboxMore)) && start.Before(next) {
		next = start
	}
	// Expired waits newly added by another writer were not in the turn's input.
	for _, w := range state.Waits {
		if w.Expired(start) && !slices.ContainsFunc(l.state.Waits, func(old Wait) bool { return old.Name == w.Name && old.Deadline.Equal(w.Deadline) }) && holdsWait(prior.Waits, w.Name) {
			next = start
			break
		}
	}
	if c.mesh != nil && made && lookErr == nil && !state.Parked && !state.ActingWithoutProgress() && slices.ContainsFunc(told.Agents, func(a AgentRecord) bool {
		return a.Status == AgentRequested && a.JobID == ""
	}) {
		// A wake can claim and settle a look before a pending offer is due.
		// Preserve its timer without using it as a floor for other inputs.
		var offerRetryAt time.Time
		err := tx.QueryRow(ctx, `SELECT offer_retry_at FROM loom_agents
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND status='requested' AND job_id=''
			  AND offer_retry_at > $5 AND offer_retry_at < deadline
			ORDER BY offer_retry_at LIMIT 1`,
			c.reg.Service, l.aggregate, l.namespace, l.id, start).Scan(&offerRetryAt)
		if err != nil && !errors.Is(err, ErrNoRows) {
			return after, err
		}
		if err == nil && offerRetryAt.Before(next) {
			next = offerRetryAt
		}
	}
	if state.RetryAt != nil && next.Before(*state.RetryAt) {
		next = *state.RetryAt
	}
	ending := lookErr == nil && said != nil && said.ending != nil
	if ending {
		next = said.ending.deadline // whatever comes before it is not looked at
	}
	failure, err := workflowFailureJSON(state.Failure)
	if err != nil {
		return after, err
	}
	raw, err := json.Marshal(state.Waits)
	if err != nil {
		return after, err
	}
	if fired == nil {
		fired = []string{}
	}
	firedRaw, err := json.Marshal(fired)
	if err != nil {
		return after, err
	}
	// the notes the look was told are done with; any that came while it
	// ran are kept for the next
	if lookErr == nil && toldNotes > 0 {
		pending = pending[min(toldNotes, len(pending)):]
	}
	if pending == nil {
		pending = []ChildNote{}
	}
	notesRaw, err := json.Marshal(pending)
	if err != nil {
		return after, err
	}
	var parentType *string
	var parentID *uuid.UUID
	if parent != nil {
		parentType, parentID = &parent.Aggregate, &parent.ID
	}
	if err := notify(false, state.Parked && !prior.Parked, state.LastError, state.Failure); err != nil {
		return after, err
	}
	succeeded := made && lookErr == nil
	eventInput := loopInput{version: eventVersion, pending: l.eventInput.pending}
	outsideInput := loopInput{version: outsideVersion, pending: l.outsideInput.pending}
	pendingEvent := eventInput.settledVersion(newEvent, succeeded)
	// A wait that another writer changed is news to a loop that is ending.
	pendingOutside := outsideInput.settledVersion(newOutside || ending && !sameWaits(prior.Waits, l.state.Waits), succeeded)
	// A zero timestamp records that the row had no event. NULL means no
	// upgraded settlement has established an observation for this row yet.
	tag, err := tx.Exec(ctx, `
		UPDATE loom_loop_due SET looked_at=$5, next_look=$6, waits=$7, leased_until=NULL,
		       lease_worker=NULL, lease_worker_until=NULL,
		       failures=$8, last_error=$9, parked=$10, deadlines_fired=$11, child_notes=$12,
		       parent_type=coalesce($13, parent_type), parent_id=coalesce($14, parent_id), acting=$15, acting_sent=$16, wake_version=$17,
		       event_version=$18, outside_version=$19,
		       event_observed_at=coalesce(event_at,$20), outside_observed_at=coalesce(outside_at,$20),
		       workflow_failure=$21, workflow_retry_at=$22, handoff_contention=NULL, version_hold=NULL
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
		AND leased_until >= clock_timestamp()`,
		c.reg.Service, l.aggregate, l.namespace, l.id, start, next, raw, state.Failures, state.LastError, state.Parked, firedRaw, notesRaw, parentType, parentID, state.Acting, state.Sent, wakeVersion, pendingEvent, pendingOutside, time.Time{}, failure, state.RetryAt)
	if err != nil {
		return after, err
	}
	if tag.RowsAffected() == 0 {
		return lookedAs{superseded: true}, nil
	}
	return lookedAs{state: state, next: next}, nil
}

// lookedAs is how a look left its instance: its loop state, when it is
// next looked at, and whether it completed or lost its claim.
type lookedAs struct {
	state      LoopState
	next       time.Time
	done       bool
	superseded bool
}

// LoopActing is what OnLoopActing is told: the looks of one instance of
// a @loop aggregate keep sending the same commands and nothing loom
// records about the instance has changed between them.
type LoopActing struct {
	// Service, Aggregate, Namespace and ID name the instance.
	Service   string    `json:"service"`
	Aggregate string    `json:"aggregate"`
	Namespace string    `json:"namespace"`
	ID        uuid.UUID `json:"id"`
	// Looks is how many looks in a row have acted without progress.
	Looks int `json:"looks"`
	// Commands is what the last of them sent, by type.
	Commands []string `json:"commands"`
	// At is when that look was made, and NextLook when the instance is
	// looked at next unless something from outside arrives first.
	At       time.Time `json:"at"`
	NextLook time.Time `json:"next_look"`
}

// loopActing says a spell of acting without progress has begun: logged,
// and told to the service (Config.OnLoopActing).
func (c *Client) loopActing(ctx context.Context, l dueLook, sent []string, after lookedAs) {
	acting := LoopActing{
		Service: c.reg.Service, Aggregate: l.aggregate, Namespace: l.namespace, ID: l.id,
		Looks: after.state.Acting, Commands: sent, At: after.state.Looked, NextLook: after.next,
	}
	c.log.WarnContext(ctx, "loop keeps acting without progress: its looks send the same commands and nothing recorded about the instance changes, so they are backed off until something does",
		"aggregate", l.aggregate, "namespace", l.namespace, "id", l.id, "looks", acting.Looks, "commands", sent, "next_look", after.next)
	if c.onLoopActing != nil {
		c.callHook(ctx, "OnLoopActing", func() { c.onLoopActing(ctx, acting) })
	}
}

// LoopDue is what the runtime holds about one looping instance.
type LoopDue struct {
	Aggregate string    `json:"aggregate"`
	Namespace string    `json:"namespace"`
	ID        uuid.UUID `json:"id"`
	// NextLook includes automatic retry and handoff pacing floors. A classified
	// hold requires Client.EndWait or RestartChild to resume. Its review
	// deadline is carried by the parking wait.
	NextLook time.Time `json:"next_look"`
	// EventPending reports event input that no successful look has consumed:
	// what a look claimed now is told in Looking.Event. Do not compare Event
	// with Looked for this. The two times can tie, or move backwards.
	EventPending bool `json:"event_pending"`
	// Ready and Leased describe claimability at the database observation.
	// An expired claim can be ready. Its worker is the last recorded claimant
	// for that lease. Handoff pacing has no worker or lease deadline.
	Ready        bool       `json:"ready"`
	Leased       bool       `json:"leased"`
	LeaseExpired bool       `json:"lease_expired"`
	LeasedUntil  *time.Time `json:"leased_until,omitempty"`
	Worker       string     `json:"worker,omitempty"`
	NextAction   LoopAction `json:"next_action"`
	// Parent is the instance's supervisor, once a look has read it from
	// the state (@supervised_by); RestartedAt and RestartedBy are its
	// last restart by that parent (RestartChild).
	Parent      *ChildRef          `json:"parent,omitempty"`
	RestartedAt *time.Time         `json:"restarted_at,omitempty"`
	RestartedBy string             `json:"restarted_by,omitempty"`
	Contention  *HandoffContention `json:"handoff_contention,omitempty"`
	// Version is the version of the loop that the instance began with.
	Version int `json:"version"`
	LoopState
}

// LoopAction describes what the runtime is waiting for or will do next.
// Owner names the party accountable for a recorded wait or failure. Deadline
// is its wait, review, or retry time. Reason is a workflow failure class,
// "classified_failure" for an unknown class, "lock_contention", or the code of
// the hold of the operation that Wait belongs to (OperationHold). Hold is set
// for the kind ResolveVersion: no handler fits the instance's version.
type LoopAction struct {
	Kind     string     `json:"kind"`
	Reason   string     `json:"reason,omitempty"`
	Wait     string     `json:"wait,omitempty"`
	Owner    string     `json:"owner,omitempty"`
	Deadline *time.Time `json:"deadline,omitempty"`

	Hold *WorkflowHold `json:"hold,omitempty"`
}

// LoopDue reads the schedule, lease, waits, and recorded recovery state of
// a @loop instance. ok is false when no loop row exists in the exact scope.
// Callers must authorize that scope and filter application data such as
// LastError, Failure.Remedy, NextAction.Hold and Contention.Target before sharing the result.
func (c *Client) LoopDue(ctx context.Context, aggregate, namespace string, id uuid.UUID) (LoopDue, bool, error) {
	due, err := scanLoopDue(c.db.QueryRow(ctx, c.loopInspectionSQL(" AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4")+loopDueSelect,
		c.reg.Service, aggregate, namespace, id))
	if errors.Is(err, ErrNoRows) {
		return LoopDue{}, false, nil
	}
	return due, err == nil, err
}

// An older runner can update the lease without updating its worker. Only
// report attribution if the stored worker was recorded for this lease token.
const loopDueSelect = `
	SELECT aggregate_type, namespace, aggregate_id, next_look, looked_at, event_at, outside_at, acting,
	       acting_sent, waits, failures, last_error, parked, parent_type, parent_id, restarted_at, restarted_by,
	       leased_until, ` + loopLiveClaim + `, (` + loopDueNow + loopUnclaimed + `), handoff_pacing,
	       CASE WHEN lease_worker_until = leased_until THEN coalesce(lease_worker, '') ELSE '' END,
	       workflow_failure, workflow_retry_at, handoff_contention,
	       wake_version, event_version, outside_version, event_observed_at, outside_observed_at,
	       definition_version, version_hold
	FROM inspected`

func scanLoopDue(row ScanRow) (due LoopDue, err error) {
	var (
		parentType                     *string
		parentID                       *uuid.UUID
		looked, event, outside         *time.Time
		eventObserved, outsideObserved *time.Time
		waits, failure, contention     []byte
		held                           []byte
		version                        *int
		pacing                         bool
		wakeVersion                    int64
		eventVersion, outsideVersion   *int64
	)
	err = row.Scan(&due.Aggregate, &due.Namespace, &due.ID, &due.NextLook, &looked, &event, &outside,
		&due.Acting, &due.Sent, &waits, &due.Failures, &due.LastError, &due.Parked, &parentType, &parentID,
		&due.RestartedAt, &due.RestartedBy, &due.LeasedUntil, &due.Leased, &due.Ready, &pacing, &due.Worker, &failure, &due.RetryAt, &contention,
		&wakeVersion, &eventVersion, &outsideVersion, &eventObserved, &outsideObserved, &version, &held)
	if err != nil {
		return LoopDue{}, err
	}
	if parentType != nil && parentID != nil {
		due.Parent = &ChildRef{Aggregate: *parentType, Namespace: due.Namespace, ID: *parentID}
	}
	if looked != nil {
		due.Looked = *looked
	}
	if event != nil {
		due.Event = *event
	}
	if outside != nil {
		due.Outside = *outside
	}
	input, _ := readLoopInputs(due.LoopState, wakeVersion, eventVersion, outsideVersion, eventObserved, outsideObserved)
	due.EventPending = input.pending
	if len(failure) > 0 {
		if err := json.Unmarshal(failure, &due.Failure); err != nil {
			return LoopDue{}, err
		}
	}
	if len(contention) > 0 {
		if err := json.Unmarshal(contention, &due.Contention); err != nil {
			return LoopDue{}, err
		}
	}
	if err := json.Unmarshal(waits, &due.Waits); err != nil {
		return LoopDue{}, fmt.Errorf("loom: invalid workflow wait metadata: %w", err)
	}
	var pace, retry *time.Time
	if pacing {
		pace = due.LeasedUntil
		due.LeasedUntil, due.Worker = nil, ""
	}
	if len(failure) > 0 {
		retry = due.RetryAt
	}
	due.NextLook = effectiveLoopSchedule(due.NextLook, retry, pace)
	due.LeaseExpired = due.LeasedUntil != nil && !due.Leased
	due.NextAction = due.nextAction(pace)
	due.Version = versionOf(version)
	hold, err := heldBy(held, due.Parked, due.Failure)
	if err != nil {
		return LoopDue{}, err
	}
	if hold != nil {
		due.NextAction.Kind = ResolveVersion
		due.NextAction.Hold = &WorkflowHold{Since: hold.Since, Version: due.Version, Carries: hold.Carries, Remedy: due.Failure.Remedy}
	}
	return due, nil
}

func (d LoopDue) nextAction(pace *time.Time) LoopAction {
	action := LoopAction{Kind: "scheduled_look"}
	switch {
	case d.Leased:
		action.Kind = "finish_look"
	case d.Ready && d.LeaseExpired:
		action.Kind = "reclaim_lease"
	case d.Parked && d.Failure != nil:
		action.Kind = "review_park"
	case d.Contention != nil && (pace != nil || d.Ready):
		kind := "retry_handoff"
		if d.Contention.Attempts >= HandoffContentionLimit {
			kind = "probe_handoff"
		}
		if pace == nil {
			pace = &d.NextLook
		}
		return LoopAction{Kind: kind, Reason: "lock_contention", Owner: d.Contention.Owner, Deadline: pace}
	case d.Parked && !d.Ready:
		action.Kind = "review_park"
	case d.Failures > 0:
		action.Kind = "retry_look"
	case d.Ready:
		action.Kind = "run_look"
	}

	if d.Failure != nil {
		switch d.Failure.Class {
		case FailureWork, FailureInfrastructure, FailureCapacity, FailureDependency, FailurePermission, FailureCancellation, FailureInvalidResult:
			action.Reason = string(d.Failure.Class)
		default:
			action.Reason = "classified_failure"
		}
		action.Owner = d.Failure.Owner
		if !d.Parked {
			action.Deadline = &d.NextLook
			return action
		}
	}

	var wait *Wait
	for i := range d.Waits {
		w := &d.Waits[i]
		if d.Parked {
			if w.Name == LoopParkedWait {
				wait = w
				break
			}
			continue
		}
		if wait == nil || (!w.Deadline.IsZero() && (wait.Deadline.IsZero() || w.Deadline.Before(wait.Deadline))) {
			wait = w
		}
	}
	if wait != nil {
		if action.Kind == "scheduled_look" {
			action.Kind = "await_wait"
		}
		action.Wait = wait.Name
		if wait.Owner != "" {
			action.Owner = wait.Owner
		}
		if !wait.Deadline.IsZero() {
			action.Deadline = &wait.Deadline
		}
		// Loom's own codes only: the reason of another wait is the application's text
		if action.Reason == "" && strings.HasPrefix(wait.Name, operationWaitPrefix) {
			action.Reason = wait.Reason
		}
	}
	if action.Kind == "retry_look" {
		action.Deadline = &d.NextLook
	}
	return action
}
