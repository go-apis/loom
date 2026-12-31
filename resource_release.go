package loom

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
)

// How an attempt is released, and how a loop that said LookDone ends (spec
// §6.5). An instance's attempts to release are worked on one at a time, the
// last opened first: resourceDueIs has only that one due. Work on it is one
// of four things, each under a claim of its own:
//
//   - nothing can have started: it is released without a driver call;
//   - an operator resolved that nothing is left of it: the driver is asked once
//     more. It is released if nothing is found. An instance that appeared after
//     all is put on record and stopped, before a successor can start;
//   - its start is not settled: the instance is looked for, and put on record
//     before anything stops it, so that a crash after the stop still knows
//     what was stopped. Finding nothing proves nothing, and it stays
//     unresolved;
//   - the instance is on record: that exact instance is stopped, again and
//     again until the driver confirms that it is gone.
//
// A loop that is ending is not looked at. The transaction that records the
// last release also removes the loop and tells its parent. If the ending
// takes too long it is left, and the loop is looked at with a stop_failed
// note while the release goes on. Another LookDone opens the next ending.

// resourceStopWindow is how many stop_timeouts a stop is retried for before
// the loop is told that it failed.
const resourceStopWindow = 3

// releaseResource does the next piece of work on an attempt to release.
func (c *Client) releaseResource(ctx context.Context, a resourceAttempt, now time.Time) (accepted bool, err error) {
	if len(a.ref) > 0 {
		return c.workResource(ctx, a, c.loopWorker, c.resourceStopTimeout(a), false, c.stopResource)
	}
	if !a.uncertainStart && (a.status == ResourceRequested || a.status == ResourceStartFailed) {
		return c.workResource(ctx, a, c.loopWorker, resourceCallTimeout, false, func(context.Context, ResourceDriver, resourceAttempt) resourceAnswer {
			return resourceAnswer{status: ResourceReleased}
		})
	}
	release, ok := c.takeResourceProbe(ctx, resourceCallTimeout)
	if !ok {
		return false, nil // it stays due
	}
	defer release()
	return c.workResource(ctx, a, c.loopWorker, 2*resourceCallTimeout, false, func(ctx context.Context, d ResourceDriver, claim resourceAttempt) resourceAnswer {
		key := claim.key(c.reg.Service)
		h, found, err := c.findResource(ctx, d, key)
		if err == nil && !found {
			if late, ok := c.resourceLate.of(claim); ok && late.handle == nil {
				return resourceAnswer{status: ResourceReleased}
			} else if ok && verifyResourceHandle(key, *late.handle) == nil {
				h, found = *late.handle, true
			}
		}
		switch {
		case err != nil && abandoned(ctx):
			return unsettled(claim)
		case err != nil && !claim.uncertainStart: // resolved as gone, and it stays that
			return resourceAnswer{status: claim.status, err: resourceErrorCode(err), retry: a.unresolvedWait(now)}
		case !found && !claim.uncertainStart:
			return resourceAnswer{status: ResourceReleased}
		case err != nil:
			return resourceAnswer{status: ResourceUnknown, err: resourceErrorCode(err), uncertain: true, retry: a.unresolvedWait(now)}
		case !found:
			return resourceAnswer{status: ResourceUnknown, err: ResourceStartUnresolved, uncertain: true, retry: a.unresolvedWait(now)}
		}
		return resourceAnswer{status: ResourceStopping, handle: &h}
	})
}

// stopResource stops the instance on record. Only the driver's confirmation
// releases it.
func (c *Client) stopResource(ctx context.Context, d ResourceDriver, claim resourceAttempt) resourceAnswer {
	err := c.stopInstance(ctx, d, ResourceHandle{Key: claim.key(c.reg.Service), Ref: claim.ref})
	switch {
	case err == nil:
		c.resourceMisses.clear(claim.outside)
		return resourceAnswer{status: ResourceReleased}
	case abandoned(ctx):
		return unsettled(claim)
	}
	return resourceAnswer{status: ResourceStopping, err: ResourceDriverError, retry: LoopBackoff(claim.stopTries)}
}

// stopInstance is Stop, where a panic is one more failed stop.
func (c *Client) stopInstance(ctx context.Context, d ResourceDriver, h ResourceHandle) (err error) {
	defer func() {
		if r := recover(); r != nil { // the value may hold backend text
			c.log.ErrorContext(ctx, "resource driver panicked", "outside", h.Key.Name, "driver", h.Key.Scope.Driver, "type", fmt.Sprintf("%T", r))
			err = errors.New("loom: resource stop panicked")
		}
	}()
	ctx, call := c.beginResourceCall(ctx, h.Key.Scope.Driver, resourceOpStop, h.Key.Name)
	defer call.end(resourceCallPanicked)
	h.Ref = slices.Clone(h.Ref)
	err = d.Stop(ctx, h)
	call.end(resourceCallOutcome(err))
	return err
}

// paceStop sets when a stop that failed is tried again, and answers whether
// its time is over: resourceStopWindow stop_timeouts since the first stop,
// or since the ending under way began if that was later. The last try before
// then is made as the time runs out.
func (c *Client) paceStop(a *resourceAttempt, e resourceEnding, now time.Time) (failed bool) {
	from := now
	if a.firstStopAt != nil {
		from = *a.firstStopAt
	}
	if e.open() && e.startedAt.After(from) {
		from = e.startedAt
	}
	left := from.Add(resourceStopWindow * c.resourceStopTimeout(*a)).Sub(now)
	again := now.Add(LoopEvery)
	if left > 0 {
		again = now.Add(min(a.retryAt.Sub(now), left))
	}
	a.retryAt = &again
	return left <= 0
}

func (c *Client) resourceStopTimeout(a resourceAttempt) time.Duration {
	if d := c.resourceDef(a).StopTimeout; d > 0 {
		return d
	}
	return time.Minute
}

// lateStarts keeps what a start established when its claim had been
// superseded or its recording failed. A release or a reconciliation that
// finds no instance may use it, under a claim of its own. It is lost with the
// process, which leaves the start unresolved.
type lateStarts struct {
	mu     sync.Mutex
	starts map[string]lateStart // by outside name
}

type lateStart struct {
	tries  int
	first  *time.Time      // of those tries: a restored store may count the same number again
	handle *ResourceHandle // nil if nothing started
	detail string          // why not, if the driver said so
	at     time.Time
}

func (l *lateStarts) add(claim resourceAttempt, answer resourceAnswer) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	for name, s := range l.starts {
		if now.Sub(s.at) > time.Hour {
			delete(l.starts, name)
		}
	}
	if l.starts == nil {
		l.starts = map[string]lateStart{}
	}
	l.starts[claim.outside] = lateStart{claim.startTries, claim.firstStartAt, answer.handle, answer.detail, now}
}

func (l *lateStarts) drop(outside string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.starts, outside)
}

// of answers for the attempt's last start only. An earlier one says nothing
// of those after it.
func (l *lateStarts) of(claim resourceAttempt) (s lateStart, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	s, ok = l.starts[claim.outside]
	same := s.first == nil && claim.firstStartAt == nil || s.first != nil && claim.firstStartAt != nil && s.first.Equal(*claim.firstStartAt)
	return s, ok && s.tries == claim.startTries && same
}

// --- the ending ---

// beginLookEnding has a look's LookDone release everything the instance
// holds. If something then is left to release, the loop enters an ending
// (said.ending) instead of being done. The caller holds the instance's lock.
func (c *Client) beginLookEnding(ctx context.Context, tx Tx, in loopInstance, said *lookSaid) error {
	// Like an open approval, an operation run keeps the loop from ending. It
	// needs further looks, so nothing is released yet.
	pending, err := c.operationRunsLeft(ctx, tx, ChildRef{in.aggregate, in.namespace, in.id}, said.operations)
	if err != nil {
		return err
	}
	if pending {
		said.done = false
		return nil
	}
	held, err := c.queryResourceAttempts(ctx, tx, resourceInstanceIs+` AND status<>'released' ORDER BY name, attempt`, c.resourceInstanceArgs(in)...)
	if err != nil {
		return err
	}
	for i, a := range held {
		if i > 0 && held[i-1].name == a.name {
			continue
		}
		if _, err := c.settleResourceIntent(ctx, tx, in, resourceIntent{ResourceIntent: ResourceIntent{Name: a.name, Action: resourceRelease}}); err != nil {
			return err
		}
	}
	left, err := c.queryResourceAttempts(ctx, tx, resourceInstanceIs+` AND status<>'released'`, c.resourceInstanceArgs(in)...)
	if err != nil || len(left) == 0 {
		return err
	}
	// They are stopped one after another, so each adds its time.
	var window time.Duration
	for _, a := range left {
		window += resourceStopWindow * c.resourceStopTimeout(a)
	}
	e, err := c.beginResourceEnding(ctx, tx, in, window)
	if err != nil {
		return err
	}
	// An earlier failure's backoff must not use up the new time.
	if _, err := tx.Exec(ctx, `UPDATE loom_resources SET retry_at=NULL WHERE `+resourceInstanceIs+` AND status<>'released'
		AND (lease_until IS NULL OR lease_until <= clock_timestamp())`, c.resourceInstanceArgs(in)...); err != nil {
		return err
	}
	said.done, said.ending = false, &e
	return nil
}

// operationRunsLeft is operationRunsPending as it will be once the turn's
// staged operations are written.
func (c *Client) operationRunsLeft(ctx context.Context, q querier, self ChildRef, staged []operationRunDraft) (bool, error) {
	if len(staged) == 0 {
		return c.operationRunsPending(ctx, q, self)
	}
	joins := map[string]bool{}
	for _, draft := range staged {
		joins[draft.id] = draft.joined
	}
	rows, err := q.Query(ctx, `SELECT operation_id FROM loom_operation_runs
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND NOT joined`,
		c.reg.Service, self.Aggregate, self.Namespace, self.ID)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return false, err
		}
		if _, ok := joins[id]; !ok {
			joins[id] = false
		}
	}
	for _, joined := range joins {
		if !joined {
			return true, rows.Err()
		}
	}
	return false, rows.Err()
}

// holdEndingLook keeps a claimed look from being made while its loop is
// ending. The claim is given up until the ending's deadline, whatever woke
// the loop, and past the deadline the ending is left and the look made. It
// also finishes an ending that has nothing left to release. known reports that
// the instance ever had a resource, whatever its schema declares now.
func (c *Client) holdEndingLook(ctx context.Context, l dueLook) (held, known bool, err error) {
	in := loopInstance{l.aggregate, l.namespace, l.id}
	var generation int64
	err = c.db.QueryRow(ctx, `SELECT ending_generation FROM loom_resource_instances WHERE `+resourceInstanceIs, c.resourceInstanceArgs(in)...).Scan(&generation)
	if errors.Is(err, ErrNoRows) {
		return false, false, nil
	}
	if err != nil || generation == 0 {
		return false, err == nil, err
	}
	held, err = c.holdOpenEnding(ctx, l, in, generation)
	return held, true, err
}

func (c *Client) holdOpenEnding(ctx context.Context, l dueLook, in loopInstance, generation int64) (held bool, err error) {
	// The ending may have finished since the claim, and the loop with it.
	claimed := func() (held bool, err error) {
		if _, err = c.lookClaimClock(ctx, l); errors.Is(err, ErrNoRows) {
			return true, nil
		}
		return false, err
	}
	if e, err := c.resourceEnding(ctx, c.db, in, generation); err != nil {
		return false, err
	} else if !e.open() {
		return claimed()
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	if _, generation, err = c.lockResourceInstance(ctx, tx, in); err != nil {
		return false, err
	}
	e, err := c.resourceEnding(ctx, tx, in, generation)
	if err != nil {
		return false, err
	}
	if !e.open() {
		if err := tx.Rollback(ctx); err != nil {
			return false, err
		}
		return claimed()
	}
	if completed, done, err := c.finishResourceEnding(ctx, tx, in, e); err != nil {
		return false, err
	} else if completed {
		return done, tx.Commit(ctx)
	}
	late, err := c.escalateResourceEnding(ctx, tx, in, generation, false)
	if err != nil {
		return false, err
	}
	if late {
		driver, err := c.noteLateEnding(ctx, tx, in)
		if err != nil {
			return false, err
		}
		if err := tx.Commit(ctx); err != nil {
			return false, err
		}
		if driver != "" {
			c.countResourceTransition(ctx, driver, ResourceStopFailed)
		}
		return false, nil
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_loop_due SET next_look=$6, leased_until=NULL, lease_worker=NULL, lease_worker_until=NULL, handoff_contention=NULL
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND leased_until=$5`,
		c.reg.Service, l.aggregate, l.namespace, l.id, l.leaseTo, e.deadline); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

// noteLateEnding says which attempt an ending past its deadline waits for:
// the next to release, which holds up the others. It answers its driver.
func (c *Client) noteLateEnding(ctx context.Context, tx Tx, in loopInstance) (driver string, err error) {
	left, err := c.queryResourceAttempts(ctx, tx, resourceInstanceIs+` AND status<>'released' ORDER BY seq DESC LIMIT 1`, c.resourceInstanceArgs(in)...)
	if err != nil || len(left) == 0 {
		return "", err
	}
	a := left[0]
	if len(a.ref) > 0 { // so that its next failure is not reported again
		if _, err := tx.Exec(ctx, `UPDATE loom_resources SET error=$9, error_detail='' WHERE `+resourceAttemptIs, c.resourceAttemptArgs(a, ResourceStopFailed)...); err != nil {
			return "", err
		}
	}
	_, err = c.addResourceNote(ctx, tx, a, ResourceNote{What: ResourceStopFailed, Error: cmp.Or(a.err, ResourceStopFailed)})
	return a.driver, err
}

// finishResourceEnding completes an ending with nothing left to release. In
// the same transaction the loop is removed and its parent told, as at a
// LookDone with nothing held. Input that came during the ending still has to
// be looked at: then the loop is completed but not done. The caller holds
// the instance's lock.
func (c *Client) finishResourceEnding(ctx context.Context, tx Tx, in loopInstance, e resourceEnding) (completed, done bool, err error) {
	if completed, err = c.completeResourceEnding(ctx, tx, in, e.generation); err != nil || !completed {
		return false, false, err
	}
	var (
		l          dueLook
		parentType *string
		parentID   *uuid.UUID
	)
	loop := []any{c.reg.Service, in.aggregate, in.namespace, in.id}
	const loopIs = ` WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`
	err = l.scanClaim(tx.QueryRow(ctx, `
		SELECT parent_type, parent_id, looked_at, event_at, waits, deadlines_fired, child_notes, wake_version, outside_at, event_version, outside_version,
		       event_observed_at, outside_observed_at, handoff_contention, definition_version FROM loom_loop_due`+loopIs+` FOR UPDATE`, loop...), &parentType, &parentID)
	if errors.Is(err, ErrNoRows) {
		return true, true, nil
	}
	if err != nil {
		return false, false, err
	}
	// The look that began the ending consumed its own input, its own
	// commands' events included. Whatever is pending came from outside.
	if l.wakeVersion != 0 || l.outsideInput.pending || len(l.notes) > 0 ||
		slices.ContainsFunc(l.state.Waits, func(w Wait) bool { return ManagedWait(w.Name) }) {
		_, err = tx.Exec(ctx, `UPDATE loom_loop_due SET next_look=LEAST(next_look, clock_timestamp())`+loopIs, loop...)
		return true, false, err
	}
	if parentType != nil && parentID != nil {
		at, err := c.agentClock(ctx, tx)
		if err != nil {
			return false, false, err
		}
		if err := c.noteParent(ctx, tx, ChildRef{Aggregate: *parentType, Namespace: in.namespace, ID: *parentID},
			[]ChildNote{{ChildRef: ChildRef{in.aggregate, in.namespace, in.id}, What: ChildDone, At: at}}); err != nil {
			return false, false, err
		}
	}
	if err := c.noteLoopEnded(ctx, tx, in); err != nil {
		return false, false, err
	}
	_, err = tx.Exec(ctx, `DELETE FROM loom_loop_due`+loopIs, loop...)
	return true, true, err
}

// noteEndingWait has an ending loop looked at after its last release because
// of a wait started from outside, which leaves no other mark on its row.
func (c *Client) noteEndingWait(ctx context.Context, tx Tx, in loopInstance) error {
	if uses, err := c.knowsResources(ctx, tx); err != nil || !uses {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE loom_loop_due SET outside_version=coalesce(outside_version, 1) + 1
		WHERE service=$2 AND aggregate_type=$3 AND namespace=$4 AND aggregate_id=$5 AND EXISTS (
			SELECT 1 FROM loom_resource_endings e WHERE e.installation=$1 AND e.service=$2 AND e.aggregate_type=$3
			AND e.namespace=$4 AND e.aggregate_id=$5 AND e.escalated_at IS NULL AND e.completed_at IS NULL)`, c.resourceInstanceArgs(in)...)
	return err
}
