package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
)

// Claims on resource attempts and the answers of the work done under them
// (spec §6.2). A driver call can outlive its worker's right to report it, so
// each step is a short transaction of its own that compares the claim's
// token, epoch, revision, intent and lease with the stored row:
//
//	claim -> record a possible start -> driver call, no transaction -> answer
//
// Leases and due times are compared with the store's clock.

// resourceClaimMargin is how much longer a lease lasts than the call it
// covers, and the bound on recording that call's answer.
const resourceClaimMargin = 5 * time.Second

// resourceLease bounds how long an abandoned claim keeps others out. The
// claim of a longer call is renewed while the call runs.
var resourceLease = time.Minute

// boundResourceTimes disbelieves times that Loom cannot have written by the
// store's clock as it is now. After that clock stepped back, everything
// written before lies up to the size of the step too far ahead, and would
// hold up a retry, a probe or a claim's successor for that long. The runner
// that leads calls it, once any driver is trusted, when it takes the lead and then
// every LoopEvery, so nothing waits longer than that and its proper time. If it
// answers skipped, it left a row alone that was locked, and is to be called again
// on the next turn.
//
//   - No retry is ever put off by more than LoopEvery. One further ahead is due
//     now. That only has the attempt claimed, which anybody may do.
//   - A claim's lease is not ended, since its holder may still work. No claim
//     or renewal asks for more than resourceLease and the margin, so the lease
//     is cut to that much from now. That is safe, because the holder had at
//     most as much left when the clock stepped: its call ends by its own clock
//     before the lease it asked for, and the lease it gets here is no shorter.
//     A call that takes longer goes on renewing from the store's new time. If
//     its answer comes late all the same, the claim's epoch refuses it, as it
//     does after any lease that ran out.
//   - A sweep's claim lasts as long as its driver's stop, which another build
//     may have set. How long it was given is on record, and it is given that
//     much again from now.
//   - An ending keeps its window, counted from now.
//   - What happened in the future happened now.
func (c *Client) boundResourceTimes(ctx context.Context) (skipped bool, err error) {
	if b, err := c.readResourceBinding(ctx, c.db, ""); err != nil || b == nil || !b.trustsAny() {
		return false, err
	}
	const (
		now   = `clock_timestamp()`
		late  = now + ` + $3 * interval '1 microsecond'`
		lease = now + ` + $4 * interval '1 microsecond'`
		wrong = `installation=$1 AND service=$2 AND status<>'released' AND (retry_at > ` + late + ` OR lease_until > ` + lease + `
			OR first_start_at > ` + now + ` OR first_stop_at > ` + now + ` OR observed_at > ` + now + `)`
	)
	args := []any{c.resourceInstallation(), c.reg.Service, LoopEvery.Microseconds(), longestResourceLease().Microseconds()}
	past := func(column string) string {
		return column + `=CASE WHEN ` + column + ` > ` + now + ` THEN ` + now + ` ELSE ` + column + ` END`
	}
	// A locked row is somebody's at this moment: it is left for the next
	// turn, since a look's settlement locks several in its own order.
	if _, err := c.db.Exec(ctx, `UPDATE loom_resources SET
			retry_at=CASE WHEN retry_at > `+late+` THEN NULL ELSE retry_at END,
			lease_until=CASE WHEN lease_until > `+lease+` THEN `+lease+` ELSE lease_until END,
			`+past("first_start_at")+`, `+past("first_stop_at")+`, `+past("observed_at")+`
		WHERE installation=$1 AND service=$2 AND outside IN (SELECT outside FROM loom_resources
			WHERE `+wrong+` FOR UPDATE SKIP LOCKED)`, args...); err != nil {
		return false, err
	}
	if err := c.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_resources WHERE `+wrong+`)`, args...).Scan(&skipped); err != nil {
		return false, err
	}
	if err := c.boundResourceEndings(ctx); err != nil {
		return false, err
	}
	return skipped, c.inTx(ctx, func(tx Tx) error { return c.boundSweepClaims(ctx, tx) })
}

// longestResourceLease is the most that a claim on an attempt asks for.
func longestResourceLease() time.Duration { return resourceLease + resourceClaimMargin }

// boundSweepClaims is boundResourceTimes for the claims on single instances.
func (c *Client) boundSweepClaims(ctx context.Context, tx Tx) error {
	now, err := c.agentClock(ctx, tx)
	if err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT driver, outside, backend_id, claim_epoch, lease_until, updated_at FROM loom_resource_cleanups
		WHERE installation=$1 AND service=$2 AND lease_until > $3 AND updated_at > $3`, c.resourceInstallation(), c.reg.Service, now)
	if err != nil {
		return err
	}
	defer rows.Close()
	type claim struct {
		driver, outside, backend string
		epoch                    int64
		until, given             time.Time
	}
	var claims []claim
	for rows.Next() {
		var s claim
		if err := rows.Scan(&s.driver, &s.outside, &s.backend, &s.epoch, &s.until, &s.given); err != nil {
			return err
		}
		claims = append(claims, s)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	for _, s := range claims {
		if _, err := tx.Exec(ctx, `UPDATE loom_resource_cleanups SET lease_until=$7, updated_at=$8
			WHERE `+resourceClaimIs+` AND claim_epoch=$6 AND updated_at=$9`,
			c.resourceInstallation(), c.reg.Service, s.driver, s.outside, s.backend, s.epoch, now.Add(s.until.Sub(s.given)), now, s.given); err != nil {
			return err
		}
	}
	return nil
}

// boundResourceEndings is boundResourceTimes for the endings under way. Each
// loop's next look waits for the deadline of its ending.
func (c *Client) boundResourceEndings(ctx context.Context) error {
	rows, err := c.db.Query(ctx, `SELECT aggregate_type, namespace, aggregate_id FROM loom_resource_endings
		WHERE installation=$1 AND service=$2 AND escalated_at IS NULL AND completed_at IS NULL AND started_at > clock_timestamp()`,
		c.resourceInstallation(), c.reg.Service)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ahead []loopInstance
	for rows.Next() {
		var in loopInstance
		if err := rows.Scan(&in.aggregate, &in.namespace, &in.id); err != nil {
			return err
		}
		ahead = append(ahead, in)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	for _, in := range ahead {
		if err := c.inTx(ctx, func(tx Tx) error {
			_, generation, err := c.lockResourceInstance(ctx, tx, in)
			if err != nil {
				return err
			}
			e, err := c.resourceEnding(ctx, tx, in, generation)
			if err != nil || !e.open() {
				return err
			}
			now, err := c.agentClock(ctx, tx)
			if err != nil || !e.startedAt.After(now) {
				return err
			}
			deadline := now.Add(e.deadline.Sub(e.startedAt))
			if _, err := tx.Exec(ctx, `UPDATE loom_resource_endings SET started_at=$7, deadline=$8 WHERE `+resourceInstanceIs+` AND generation=$6`,
				c.resourceInstanceArgs(in, generation, now, deadline)...); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `UPDATE loom_loop_due SET next_look=LEAST(next_look, $5)
				WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
				c.reg.Service, in.aggregate, in.namespace, in.id, deadline)
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

var errResourceAnswer = errors.New("loom: a resource answer contradicts its attempt")

// resourceLaunchIs holds for an attempt that may be started: every earlier
// attempt of its name is released, and the barrier is clear and of the
// generation the hold was decided on. Attempt numbers repeat only across
// incarnations. The barrier is a scalar subquery, by its primary key: PostgreSQL
// would answer an EXISTS from a hash of all owners, built for each query.
const resourceLaunchIs = `NOT EXISTS (SELECT 1 FROM loom_resources earlier
		WHERE earlier.installation=loom_resources.installation AND earlier.service=loom_resources.service
		AND earlier.aggregate_type=loom_resources.aggregate_type AND earlier.namespace=loom_resources.namespace
		AND earlier.aggregate_id=loom_resources.aggregate_id AND earlier.name=loom_resources.name
		AND earlier.attempt<=loom_resources.attempt AND earlier.outside<>loom_resources.outside AND earlier.status<>'released')
	AND coalesce((SELECT NOT mark.barred AND mark.barrier_generation=loom_resources.barrier_generation FROM loom_resource_owners mark
		WHERE mark.installation=loom_resources.installation AND mark.service=loom_resources.service
		AND mark.aggregate_type=loom_resources.aggregate_type AND mark.namespace=loom_resources.namespace
		AND mark.aggregate_id=loom_resources.aggregate_id AND mark.name=loom_resources.name), false)`

// resourceReleaseIs holds for an attempt whose turn it is to be released: no
// later opened one of its instance is still to be released, nor is any other
// being worked on. claimResourceAttempt evaluates it under the instance's
// lock, so two of them are never claimed at once.
//
// other.desired is wrapped so that the subquery cannot use the index
// loom_resources_release, only the owner's. With statistics from before a mass
// release PostgreSQL takes that index for empty, and would read all of it for
// each candidate.
const resourceReleaseIs = `NOT EXISTS (SELECT 1 FROM loom_resources other
		WHERE other.installation=loom_resources.installation AND other.service=loom_resources.service
		AND other.aggregate_type=loom_resources.aggregate_type AND other.namespace=loom_resources.namespace
		AND other.aggregate_id=loom_resources.aggregate_id AND other.outside<>loom_resources.outside
		AND coalesce(other.desired, '')='release' AND other.status<>'released'
		AND (other.seq>loom_resources.seq OR other.lease_until > clock_timestamp()))`

// resourceDueIs holds for an attempt with work to claim now. A held attempt
// that ended waits for its loop. A request whose start is certain not to
// have happened can only be launched, so it must be launchable.
const resourceDueIs = `(lease_until IS NULL OR lease_until <= clock_timestamp())
	AND (retry_at IS NULL OR retry_at <= clock_timestamp())
	AND status<>'released' AND (desired='release' OR status NOT IN ('exited', 'gone', 'start_failed'))
	AND (status<>'requested' OR desired='release' OR uncertain_start OR (` + resourceLaunchIs + `))
	AND (desired<>'release' OR (` + resourceReleaseIs + `))`

// dueResourceAttempts reads up to limit attempts to claim, longest due first,
// of the drivers this client has and matching every condition in only.
// Reading one gives no right to it: only claimResourceAttempt does.
func (c *Client) dueResourceAttempts(ctx context.Context, limit int, only ...string) ([]resourceAttempt, error) {
	return c.dueAttemptsOf(ctx, c.driverNames(), limit, only...)
}

// dueAttemptsOf is dueResourceAttempts of the named drivers.
func (c *Client) dueAttemptsOf(ctx context.Context, names []string, limit int, only ...string) ([]resourceAttempt, error) {
	if len(names) == 0 {
		return nil, nil
	}
	where := `installation=$1 AND service=$2 AND ` + resourceDueIs
	for _, condition := range only {
		where += ` AND (` + condition + `)`
	}
	args := []any{c.resourceInstallation(), c.reg.Service, limit}
	var drivers []string
	for _, name := range names {
		args = append(args, name)
		drivers = append(drivers, fmt.Sprintf("$%d", len(args)))
	}
	return c.queryResourceAttempts(ctx, c.db, where+` AND driver IN (`+strings.Join(drivers, ", ")+`)
		ORDER BY coalesce(retry_at, opened_at), seq LIMIT $3`, args...)
}

// claimResourceAttempt takes the right to launch, observe or stop an attempt
// as the caller last read it. It is a transaction of its own, over before
// any driver call. ok is false when the row moved on, is not due or has a
// live claim. Claiming an attempt to release that has an instance on record
// is claiming a stop, which it counts and dates.
func (c *Client) claimResourceAttempt(ctx context.Context, a resourceAttempt, worker string, lease time.Duration) (claimed resourceAttempt, ok bool, err error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return a, false, err
	}
	defer tx.Rollback(ctx)
	if _, err := c.trustedResourceBinding(ctx, tx, a.driver); err != nil {
		return a, false, err
	}
	if a.desired == resourceRelease {
		if _, _, err := c.lockResourceInstance(ctx, tx, a.instance); err != nil {
			return a, false, err
		}
	}
	token := uuid.New()
	const stop = `CASE WHEN desired='release' AND handle IS NOT NULL THEN `
	tag, err := tx.Exec(ctx, `
		UPDATE loom_resources SET claim_id=$9, claim_epoch=claim_epoch+1, claimed_by=$10,
			lease_until=clock_timestamp() + $11 * interval '1 microsecond',
			status=`+stop+`'stopping' ELSE status END, stop_tries=`+stop+`stop_tries+1 ELSE stop_tries END,
			first_stop_at=`+stop+`coalesce(first_stop_at, clock_timestamp()) ELSE first_stop_at END
		WHERE `+resourceAttemptIs+` AND claim_epoch=$12 AND observation_rev=$13 AND status=$14 AND desired=$15 AND `+resourceDueIs,
		c.resourceAttemptArgs(a, token, worker, lease.Microseconds(), a.claimEpoch, a.observationRev, a.status, a.desired)...)
	if err != nil || tag.RowsAffected() == 0 {
		return a, false, err
	}
	if claimed, err = c.resourceAttempt(ctx, tx, a); err != nil {
		return a, false, err
	}
	if err := c.commitResource(ctx, tx, a, func(got resourceAttempt) bool { return got.claimID != nil && *got.claimID == token }); err != nil {
		return a, false, err
	}
	return claimed, true, nil
}

// commitResource commits. If the acknowledgement is lost it reads the row
// back: landed tells whether it shows this transaction's write. An error
// means the write is not known to have landed, so the caller must not act
// on it.
func (c *Client) commitResource(ctx context.Context, tx Tx, a resourceAttempt, landed func(resourceAttempt) bool) error {
	err := tx.Commit(ctx)
	if err == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), resourceClaimMargin)
	defer cancel()
	if got, readErr := c.resourceAttempt(ctx, c.db, a); readErr == nil && landed(got) {
		return nil
	}
	return err
}

// beginResourceStart records that a claimed attempt may be starting. Only
// after ok may the claimant call Start: whoever reads the row from then on
// must look for an instance first. It checks the barrier again, under the
// lock that sets it. An attempt that may already have started is started
// again only by a driver that is safe to replay.
func (c *Client) beginResourceStart(ctx context.Context, claim resourceAttempt) (started resourceAttempt, ok bool, err error) {
	if driver := c.resourceDrivers[claim.driver]; driver == nil || claim.uncertainStart && !driver.ReplaySafe() {
		return claim, false, nil
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return claim, false, err
	}
	defer tx.Rollback(ctx)
	if _, err := c.lockResourceMark(ctx, tx, claim.instance, claim.name); err != nil {
		return claim, false, err
	}
	tag, err := tx.Exec(ctx, `
		UPDATE loom_resources SET status='starting', uncertain_start=true, start_tries=start_tries+1, error_detail='',
			first_start_at=coalesce(first_start_at, clock_timestamp()), observation_rev=observation_rev+1
		WHERE `+resourceAttemptIs+` AND claim_id=$9 AND claim_epoch=$10 AND observation_rev=$11 AND lease_until > clock_timestamp()
		AND desired='hold' AND handle IS NULL AND (status='requested' OR uncertain_start) AND `+resourceLaunchIs,
		c.resourceAttemptArgs(claim, claim.claimID, claim.claimEpoch, claim.observationRev)...)
	if err != nil || tag.RowsAffected() == 0 {
		return claim, false, err
	}
	if started, err = c.resourceAttempt(ctx, tx, claim); err != nil {
		return claim, false, err
	}
	if err := c.commitResource(ctx, tx, claim, func(got resourceAttempt) bool {
		return got.claimID != nil && *got.claimID == *claim.claimID && got.observationRev == started.observationRev
	}); err != nil {
		return claim, false, err
	}
	return started, true, nil
}

// resourceAnswer is what one driver call established about an attempt.
type resourceAnswer struct {
	status    string
	handle    *ResourceHandle // nil keeps the recorded instance
	last      *ResourceStatus // nil keeps the last confirmed observation
	err       string          // a safe code
	detail    string          // the driver's public words on err
	uncertain bool            // a start may still take effect
	retry     time.Duration   // until the attempt is due again; 0 is at once
}

// apply gives the attempt as the answer leaves it at now, and the note its
// transition owes the loop. An answer that changes no status owes none.
func (r resourceAnswer) apply(a resourceAttempt, service string, now time.Time) (resourceAttempt, *ResourceNote, error) {
	from := a.status
	if r == unsettled(a) {
		a.retryAt = nil
		return a, nil, nil
	}
	if r.handle != nil {
		key := a.key(service)
		var err error
		if len(a.ref) == 0 {
			err = verifyResourceHandle(key, *r.handle)
		} else {
			err = verifyResourceInstance(ResourceHandle{Key: key, Ref: a.ref}, *r.handle)
		}
		if err != nil {
			return a, nil, err
		}
		a.ref = r.handle.Ref
	}
	a.status, a.err, a.detail, a.uncertainStart, a.retryAt = r.status, r.err, r.detail, r.uncertain, nil
	if r.retry > 0 {
		at := now.Add(r.retry)
		a.retryAt = &at
	}
	if r.last != nil {
		a.last, a.observedAt = r.last, &now
	}
	note := &ResourceNote{What: a.status, Error: a.err}
	valid := true
	switch a.status {
	case ResourceRequested: // proof that nothing started
		valid, note = len(a.ref) == 0 && !a.uncertainStart && a.desired == resourceHold, nil
	case ResourceRunning:
		valid, a.endedAt = len(a.ref) > 0 && !a.uncertainStart, nil
		if note.What = "recovered"; a.startedAt == nil {
			note.What, a.startedAt = "started", &now
		}
	case ResourceStopping:
		valid, note = a.desired == resourceRelease, nil
	case ResourceStarting: // unsettled, and to be looked into before the loop is told
		valid, note = len(a.ref) == 0 && a.uncertainStart && a.desired == resourceHold, nil
	case ResourceUnknown:
	case ResourceExited, ResourceGone, ResourceStartFailed, ResourceReleased:
		valid = !a.uncertainStart && (a.status != ResourceReleased || a.desired == resourceRelease)
		if a.endedAt == nil {
			a.endedAt = &now
		}
		if a.status == ResourceExited && a.last != nil {
			note.ExitCode = a.last.ExitCode
		}
	default:
		valid = false
	}
	if !valid {
		return a, nil, fmt.Errorf("%w: %s, wanted %s, to %q", errResourceAnswer, from, a.desired, r.status)
	}
	if a.status == from {
		note = nil
	}
	return a, note, nil
}

// completeResourceClaim records an answer and gives the claim up. The new
// state, its note and the loop's wake-up commit together, or not at all.
// accepted is false when the claim no longer covers the attempt: it expired,
// was taken over or answered already, or the loop wants something else now.
// Such an answer changes no recorded state. It may still be news, so the
// attempt becomes due and the next claimant finds out for itself.
//
// While the loop is ending, notes wait for it without waking it. The last
// release ends the loop, and a stop that failed ends the ending, in the same
// transaction.
func (c *Client) completeResourceClaim(ctx context.Context, claim resourceAttempt, answer resourceAnswer) (bool, error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	accepted, what, err := c.recordResourceAnswer(ctx, tx, claim, answer)
	if err != nil {
		return false, err
	}
	if !accepted {
		return false, tx.Commit(ctx)
	}
	// Under one epoch only its claimant advances the revision.
	if err := c.commitResource(ctx, tx, claim, func(got resourceAttempt) bool {
		return got.claimEpoch == claim.claimEpoch && got.observationRev > claim.observationRev
	}); err != nil {
		return false, err
	}
	c.countResourceTransition(ctx, claim.driver, what)
	return true, nil
}

// recordResourceAnswer is completeResourceClaim in the caller's transaction,
// to be committed whether or not the answer is accepted.
// what is the note the loop was given, if any.
func (c *Client) recordResourceAnswer(ctx context.Context, tx Tx, claim resourceAttempt, answer resourceAnswer) (accepted bool, what string, err error) {
	var ending resourceEnding
	reported := false // the loop has been told that this stop failed
	if claim.desired == resourceRelease {
		_, generation, err := c.lockResourceInstance(ctx, tx, claim.instance)
		if err != nil {
			return false, "", err
		}
		if ending, err = c.resourceEnding(ctx, tx, claim.instance, generation); err != nil {
			return false, "", err
		}
		now, err := c.resourceAttempt(ctx, tx, claim) // noteLateEnding may have marked it
		if err != nil {
			return false, "", err
		}
		reported = now.err == ResourceStopFailed
	}
	now, err := c.agentClock(ctx, tx)
	if err != nil {
		return false, "", err
	}
	next, note, err := answer.apply(claim, c.reg.Service, now)
	if err != nil {
		return false, "", err
	}
	failed := next.status == ResourceStopping && answer.retry > 0 && c.paceStop(&next, ending, now)
	if next.status == ResourceStopping && (failed || reported) {
		next.err, next.detail = ResourceStopFailed, ""
	}
	if ok, err := c.saveResourceAttempt(ctx, tx, next, true); err != nil {
		return false, "", err
	} else if !ok {
		return false, "", c.hastenResource(ctx, tx, claim)
	}
	if failed {
		tell := !reported
		if ending.open() { // once in each ending, whatever was said before it
			if tell, err = c.escalateResourceEnding(ctx, tx, claim.instance, ending.generation, true); err != nil {
				return false, "", err
			}
			ending.escalatedAt = &now
		}
		if tell {
			note = &ResourceNote{What: ResourceStopFailed, Error: answer.err}
		}
	}
	if note != nil {
		if _, err := c.addResourceNote(ctx, tx, claim, *note); err != nil {
			return false, "", err
		}
		what = note.What
	}
	if ending.open() {
		if next.status == ResourceReleased {
			if _, _, err := c.finishResourceEnding(ctx, tx, claim.instance, ending); err != nil {
				return false, "", err
			}
		}
	} else if note != nil {
		if err := c.noteLoopAnswer(ctx, tx, claim.instance.aggregate, claim.instance.namespace, claim.instance.id); err != nil {
			return false, "", err
		}
	}
	return true, what, nil
}

// hastenResource makes an attempt due now because of an answer that could
// not be recorded. It leaves the backoff of a start alone, since being due
// would mean another launch, and does nothing for a repeated answer.
func (c *Client) hastenResource(ctx context.Context, tx Tx, claim resourceAttempt) error {
	_, err := tx.Exec(ctx, `UPDATE loom_resources SET retry_at=NULL WHERE `+resourceAttemptIs+`
		AND retry_at > clock_timestamp() AND status<>'released' AND (desired='release' OR status<>'requested')
		AND NOT (claim_epoch=$9 AND observation_rev>$10)`, c.resourceAttemptArgs(claim, claim.claimEpoch, claim.observationRev)...)
	return err
}

// workResource claims an attempt, makes one driver call within timeout and
// records its answer. No transaction is open during the call, and with
// launch the possible start is on record before it. call must not write to
// the store. accepted is false if there was nothing to claim or launch, or
// if the answer came too late. A claim that may not launch is given up.
func (c *Client) workResource(ctx context.Context, a resourceAttempt, worker string, timeout time.Duration, launch bool,
	call func(context.Context, ResourceDriver, resourceAttempt) resourceAnswer) (accepted bool, err error) {
	driver := c.resourceDrivers[a.driver]
	if driver == nil {
		return false, fmt.Errorf("loom: resource driver %q is not registered", a.driver)
	}
	// Count the call's time from before the claim, so that it ends before
	// the lease whatever the two clocks say.
	work, cancel := c.clock.WithTimeout(ctx, timeout)
	defer cancel()
	claim, ok, err := c.claimResourceAttempt(work, a, worker, min(timeout, resourceLease)+resourceClaimMargin)
	if err != nil || !ok {
		return false, err
	}
	if timeout > resourceLease {
		defer c.renewResourceClaim(work, cancel, claim)()
	}
	before := claim
	launched := true
	if launch {
		if claim, launched, err = c.beginResourceStart(work, claim); err != nil {
			return false, err
		}
	}
	var answer resourceAnswer
	if !launched {
		// It may not start now, by a barrier or a newer intent. Give the
		// claim up rather than let it run out.
		answer = resourceAnswer{status: ResourceRequested, err: claim.err, detail: claim.detail}
		if claim.uncertainStart {
			answer = resourceAnswer{status: ResourceUnknown, err: ResourceStartUnresolved, uncertain: true, retry: LoopEvery}
		}
	} else if launch && work.Err() != nil && !before.uncertainStart {
		answer = resourceAnswer{status: ResourceRequested} // the call was never made
	} else {
		if launch && claim.startTries > 1 || claim.operation(launch) == resourceOpStop && claim.stopTries > 1 {
			c.countResource(ctx, func(r *resourceInstruments) metric.Int64Counter { return r.retries }, a.driver, claim.operation(launch), "")
		}
		answer = call(work, driver, claim)
	}
	// Record what the call established even if the worker is shutting down.
	record, done := context.WithTimeout(context.WithoutCancel(ctx), resourceClaimMargin)
	defer done()
	settled := launch && launched && !answer.uncertain
	if settled {
		c.resourceLate.add(claim, answer)
	}
	var cause error // why the last try that had its time failed
	for try := 1; ; try++ {
		accepted, err = c.completeResourceClaim(record, claim, answer)
		if err == nil && !accepted && try > 1 {
			// An earlier try may have landed without a word: under one epoch
			// only its claimant advances the revision.
			got, readErr := c.resourceAttempt(record, c.db, claim)
			accepted = readErr == nil && got.claimEpoch == claim.claimEpoch && got.observationRev > claim.observationRev
		}
		if err == nil || errors.Is(err, errResourceAnswer) || errors.Is(err, errResourceIdentity) {
			break // recorded, refused, or no answer to this attempt
		}
		// The store failed, or the loop's end could not be handed to its
		// parent, which is busy. What the call established is known only
		// here: without another try a proof that nothing started would be
		// lost, and an instance stopped again.
		if record.Err() != nil {
			return false, errors.Join(cause, err)
		}
		cause = err
		select {
		case <-record.Done():
			return false, err
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err == nil && !accepted {
		c.countResource(record, func(r *resourceInstruments) metric.Int64Counter { return r.stale }, a.driver, claim.operation(launch), "")
	}
	if settled && accepted {
		c.resourceLate.drop(claim.outside)
	}
	return accepted && launched, err
}

// renewResourceClaim extends a claim until work ends, never further than the
// call's own deadline and the margin. A claim that was superseded cancels
// the call, whose answer could not be recorded. The returned function ends
// the renewal and waits for it.
func (c *Client) renewResourceClaim(work context.Context, cancel context.CancelFunc, claim resourceAttempt) func() {
	end, _ := work.Deadline()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	c.asOwned(work, func(work context.Context) {
		c.clock.Go(work, func(work context.Context) {
			defer wg.Done()
			t := c.clock.NewTicker(work, (resourceLease+resourceClaimMargin)/3)
			defer t.Stop()
			for {
				select {
				case <-stop:
					return
				case <-work.Done():
					return
				case <-t.C():
				}
				lease := min(c.clock.Until(end), resourceLease) + resourceClaimMargin
				tag, err := c.extendResourceLease(work, claim, lease)
				if err == nil && tag.RowsAffected() == 0 {
					cancel()
					return
				}
				// After an error the lease still has two more tries in it.
			}
		})
	})
	return func() { close(stop); wg.Wait() }
}

// extendResourceLease has a claim run out only after lease from now, if it is
// still the one on record. If it is not, no row is affected.
func (c *Client) extendResourceLease(ctx context.Context, claim resourceAttempt, lease time.Duration) (CommandTag, error) {
	return c.db.Exec(ctx, `UPDATE loom_resources SET lease_until=clock_timestamp() + $12 * interval '1 microsecond'
		WHERE `+resourceAttemptIs+` AND claim_id=$9 AND claim_epoch=$10 AND desired=$11 AND lease_until > clock_timestamp()`,
		c.resourceAttemptArgs(claim, claim.claimID, claim.claimEpoch, claim.desired, lease.Microseconds())...)
}
