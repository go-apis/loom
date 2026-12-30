package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/go-apis/loom/internal/retry"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
)

// Durable retries are a process's `@retry(max, min..max)`. A reaction
// that exhausts its immediate in-process attempts (reactWithRetry) does
// not park: it is written to loom_timers as a retry record, marked by
// command_type retryTimerType and keyed by (process, event), and the timer
// runner re-fires the same reaction after a backoff. Each durable attempt
// is one reaction; a failure re-arms the row with the next backoff until
// Max durable attempts have failed, and only then does the event park to
// dead letters exactly as an undeclared process's would.
// An active effect submission lease also arms a retry at lease expiry,
// with or without @retry. Waiting for the lease spends no attempt. Without
// @retry, the resumed delivery gets the normal immediate attempts.
//
// Reusing loom_timers costs no new table or loop: the retry is leased
// with the same SKIP LOCKED claim as a scheduled command, survives a
// restart, and shows on /retries with its reason (and on /timers, and in
// /stats' timers_pending) while it waits, so a reaction between its immediate attempts and its eventual
// park is never invisible.

// retryTimerType marks a loom_timers row as a durable retry rather than a
// scheduled command. No command type can carry a ':'.
const retryTimerType = "loom:retry"

// isRetry is the condition that a row of loom_timers is one. Its key alone does not say so: WithKey gives an
// ordinary timer any key.
const isRetry = `command_type='` + retryTimerType + `'`

// retryRecord is a durable retry's command column: which process, the
// event as it would rest in a dead letter, the durable and total attempts
// made so far, whether the timer is waiting for a lease, and the last failure.
type retryRecord struct {
	Process       string           `json:"process"`
	Attempts      int              `json:"attempts"`
	TotalAttempts *int             `json:"total_attempts,omitempty"` // absent in older @retry rows
	LeaseWait     bool             `json:"lease_wait,omitempty"`
	MaxAttempts   int              `json:"max_attempts,omitempty"` // @retry's, for a reader without the registry
	Version       int              `json:"version,omitempty"`      // the delivery's, if it is recorded (workflow_delivery.go)
	LastError     string           `json:"last_error"`             // see hiddenError
	NotYet        *bool            `json:"not_yet,omitempty"`      // absent in older rows, whose LastError is as it was
	Failure       *WorkflowFailure `json:"failure,omitempty"`
	Event         json.RawMessage  `json:"event"`
}

// retryKey keys a durable retry by (process, event): a redelivery or a
// duplicate firing lands on the same row instead of arming a second retry.
func retryKey(process string, evt *Event) string {
	return fmt.Sprintf("%s:process:%s/%s:%d", retryTimerType, process, evt.Service, evt.GlobalSeq)
}

// backoff is the wait before durable attempt n (1-based): full jitter over
// [Min, min(Min·2^(n-1), MaxBackoff)].
func (r *RetryPolicy) backoff(n int) time.Duration {
	return retry.Jitter(r.Min, r.MaxBackoff, n)
}

// retryBackoff is p's backoff, without the jitter in a replay, where the same
// run must give the same times.
func (c *Client) retryBackoff(p *ReactorDef, n int) time.Duration {
	if c.isolated != nil {
		return retry.Ceiling(p.Retry.Min, p.Retry.MaxBackoff, n)
	}
	return p.Retry.backoff(n)
}

// allowed is how many durable attempts a process has: none without @retry.
func (r *RetryPolicy) allowed() int {
	if r == nil {
		return 0
	}
	return r.Max
}

// exhausted handles a reaction that cannot proceed: park it, or arm a
// durable retry for an active submission lease or @retry policy. p is the
// process as the delivery's version has it (reactionAt).
//
// An attempt that lost its delivery meanwhile does neither, and answers
// ErrDeliveryLost. If an ordinary timer has the key of the retry, that stays, and the event is parked.
func (c *Client) exhausted(ctx context.Context, runner string, p *ReactorDef, evt *Event, cause error, attempts int) error {
	said := asked(cause)
	if errors.Is(said, ErrDeliveryLost) || errors.Is(said, errProcessGone) {
		return cause
	}
	if c.refusedCall(said) {
		return nil // where a replay ends for this event
	}
	at, pending := submissionRetryAt(said)
	requested, classified := workflowRetryAt(said)
	switch {
	case IsPersistent(said):
		return c.parkNow(ctx, runner, evt, cause, attempts, p.Version)
	case pending:
		c.log.InfoContext(ctx, "waiting for effect submission lease", "runner", runner, "type", evt.Type, "until", at)
	case p.Retry == nil || (classified && (requested.IsZero() || p.Retry.Max <= 0)):
		if IsNotYet(said) {
			// loud, and once: there is nothing to look again with
			cause = errorf("process %s answered NotYet and declares no @retry to look again with: %w", p.Name, cause)
		}
		return c.parkNow(ctx, runner, evt, cause, attempts, p.Version)
	case IsNotYet(said):
		at = c.workflowNow().Add(c.retryBackoff(p, 1))
		c.log.InfoContext(ctx, "reaction not ready; looking again later", "runner", runner, "type", evt.Type, "reason", said.Error())
	default:
		at = c.workflowNow().Add(c.retryBackoff(p, 1))
		c.log.WarnContext(ctx, "reaction failed; retrying durably", "runner", runner, "type", evt.Type, "error", cause)
	}
	if classified && requested.After(at) {
		at = requested
	}
	kept := c.hideEvent(evt, cause)
	envelope, err := c.sealedEnvelope(ctx, c.db, evt)
	if err != nil {
		return err
	}
	rec, err := json.Marshal(retryRecord{Process: p.Name, TotalAttempts: &attempts, LeaseWait: pending, MaxAttempts: p.Retry.allowed(), Version: p.Version,
		LastError: keptText(kept), NotYet: ptr(IsNotYet(said)), Failure: keptFailure(kept), Event: envelope})
	if err != nil {
		return err
	}
	a := c.attemptAt(ctx, runner, evt, p.Version)
	key := retryKey(p.Name, evt)
	cond, args := a.fence(c.reg.Service, evt.Namespace, key, retryTimerType, rec, at)
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := a.holds(ctx, tx); err != nil {
		return err
	}
	for range 3 {
		// DO NOTHING: an existing retry is the same one, further along
		tag, err := tx.Exec(ctx, `
			INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at)
			SELECT $1::text,$2::text,$3::text,$4::text,$5::jsonb,'{}'::jsonb,$6::timestamptz WHERE `+cond+`
			ON CONFLICT (service, key) DO NOTHING`, args...)
		if err != nil {
			return err
		}
		if tag.RowsAffected() > 0 { // what it did is noted with the retry
			if err := a.ended(ctx, tx); err != nil {
				return err
			}
			return tx.Commit(ctx)
		}
		if err := a.stands(ctx, tx); err != nil {
			return err // and what holds wrote goes too
		}
		var has string
		err = tx.QueryRow(ctx, `SELECT command_type FROM loom_timers WHERE service=$1 AND key=$2`, c.reg.Service, key).Scan(&has)
		switch {
		case errors.Is(err, ErrNoRows): // it has just gone
		case err != nil:
			return err
		case has == retryTimerType:
			return tx.Commit(ctx)
		default:
			if err := tx.Rollback(ctx); err != nil {
				return err
			}
			return c.parkNow(ctx, runner, evt, fmt.Errorf("no retry could be armed, since a timer of %s has its key %q (WithKey): %w", has, key, cause), attempts, p.Version)
		}
	}
	return fmt.Errorf("loom: timers with the key %q come and go, so no retry could be armed", key)
}

// retryPending reports whether a durable retry already owns evt for p.
func (c *Client) retryPending(ctx context.Context, p *ReactorDef, evt *Event) (bool, error) {
	if !p.armsRetries() {
		return false, nil
	}
	return c.retryArmed(ctx, p, evt)
}

// armsRetries says whether anything in the build can arm a durable retry for p.
func (p *ReactorDef) armsRetries() bool {
	return p.Retry != nil || len(p.Effects) > 0 || slices.ContainsFunc(p.Carried, func(r ReactionDef) bool { return len(r.Effects) > 0 })
}

// retryArmed is retryPending for a delivery that another build may have begun.
func (c *Client) retryArmed(ctx context.Context, p *ReactorDef, evt *Event) (bool, error) {
	var one int
	err := c.db.QueryRow(ctx, `SELECT 1 FROM loom_timers WHERE service=$1 AND key=$2 AND `+isRetry,
		c.reg.Service, retryKey(p.Name, evt)).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// fireRetry delivers the retry row the timer runner leased and committed.
// The reaction runs outside a transaction. Afterwards a short transaction
// clears a successful delivery, re-arms a lease wait or a retry with
// backoff, or parks the failed delivery and clears the row. Timer writes
// are conditional on the row still being the version the claim leased.
//
// If the reaction panics, that is a failed attempt. A panic anywhere else would come again
// each time, so then the event is parked with it.
func (c *Client) fireRetry(ctx context.Context, d dueTimer) error {
	var panicked error
	err := func() (err error) {
		defer c.caught(ctx, "a durable retry", &panicked)
		return c.fireRetryRow(ctx, d)
	}()
	if panicked == nil {
		return err
	}
	var rec retryRecord
	if json.Unmarshal(d.cmd, &rec) != nil || len(rec.Event) == 0 {
		rec.Event = d.cmd
	}
	return c.parkRetryRaw(recording(ctx), d, rec.Event, panicked.Error())
}

func (c *Client) fireRetryRow(ctx context.Context, d dueTimer) (retErr error) {
	var rec retryRecord
	if err := json.Unmarshal(d.cmd, &rec); err != nil {
		return c.parkRetryRaw(ctx, d, d.cmd, "unreadable retry record: "+err.Error())
	}
	runner := "process:" + rec.Process
	p := c.process(rec.Process)
	of, err := c.openLetterDelivery(ctx, c.db, runner, "", rec.Event)
	if err != nil {
		return err
	}
	if p == nil && (rec.Version == 0 || of == nil) {
		return c.parkRetryRaw(ctx, d, rec.Event, "retry for unknown process "+rec.Process)
	}
	if of == nil {
		// the event names no source service
		var evt Event
		if err := json.Unmarshal(rec.Event, &evt); err != nil {
			return c.parkRetryRaw(ctx, d, rec.Event, err.Error())
		}
		of = ptr(c.eventDelivery(runner, &evt))
	}
	// Before the store is asked about the delivery, since it can take long, and another
	// attempt can settle the delivery meanwhile. That it fails counts only if there is a reaction to run.
	evt, undecodable := func() (evt *Event, err error) {
		defer c.caught(ctx, "decoding the event of a retry", &err)
		return c.openEnvelope(ctx, c.db, rec.Event, envelopeSealed(rec.Event, sealedWhen{at: d.storedAt}))
	}()
	// Whatever began it, and also if this build declares no version: the delivery
	// may have been moved to another one, or settled, since the retry was armed.
	at, a, err := c.resumeDelivery(ctx, p, *of, envelopeType(rec.Event), rec.Version, d.claimed)
	if lost := settledDelivery(err); lost != nil {
		return c.dropRetry(ctx, d, lost)
	}
	if err != nil {
		return err
	}
	if at == nil {
		return c.holdRetry(ctx, d, rec, *of, a.version)
	}
	p, rec.Version = at, at.Version
	if undecodable != nil {
		return c.parkRetryRaw(ctx, d, rec.Event, keptText(undecodable))
	}
	ctx, end := c.tel.span(ctx, "loom.retry.fire",
		attribute.String("loom.runner", runner), attribute.String("loom.event", evt.Type),
		attribute.Int64("loom.global_seq", evt.GlobalSeq), attribute.Int("loom.attempt", rec.Attempts+1))
	defer func() { end(retErr) }()

	limit := 1
	if rec.LeaseWait && p.Retry == nil {
		limit = processRetries
	}
	defer a.leave(ctx)
	attempts, cause := func() (n int, err error) {
		defer a.rest()
		defer c.caught(ctx, "a reaction", &err)
		counted := *p
		counted.React = func(ctx context.Context, evt *Event) ([]Command, error) {
			n++ // for a panic, after which reactWithRetry does not say
			return p.React(ctx, evt)
		}
		return c.reactWithRetry(withAttempt(ctx, a), &counted, evt, limit)
	}()
	if cutOff(ctx, cause) && !IsNotYet(asked(cause)) { // which is an answer, and no error
		return ctx.Err()
	}
	ctx = recording(ctx)
	if err := c.settleRetry(ctx, d, a, rec, evt, runner, p, attempts, cause); err != nil {
		var lost *lostDelivery
		switch {
		case !errors.As(err, &lost):
			return err
		case lost.settled:
			return c.dropRetry(ctx, d, lost)
		}
		// Moved while it ran. The retry goes on at the new version, and this
		// attempt does not count.
		c.log.InfoContext(ctx, "a delivery was moved while its retry ran", "error", err)
		at := c.workflowNow()
		if p.Retry != nil {
			at = at.Add(c.retryBackoff(p, rec.Attempts+1))
		}
		rec.Version = lost.now
		// The texts of the attempt before are written again.
		kept, err := c.protectLetter(ctx, DeadLetter{Runner: "retry", Envelope: rec.Event, Error: rec.LastError, Failure: rec.Failure},
			envelopeSealed(rec.Event, sealedWhen{at: d.storedAt}))
		if err != nil { // the retry goes on all the same
			kept.Error, kept.Failure = storedTexts(rec.LastError, rec.Failure, false)
		}
		rec.LastError, rec.Failure = kept.Error, kept.Failure
		tx, err := c.db.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		return c.rearmRetry(ctx, tx, d, rec, at)
	}
	return nil
}

// dropRetry removes the timer of a delivery that is over, and what says so if
// nobody else needs it.
func (c *Client) dropRetry(ctx context.Context, d dueTimer, lost *lostDelivery) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := c.deleteClaimed(ctx, tx, d); err != nil {
		return err
	}
	if err := (&attempt{delivery: lost.delivery, c: c, settled: true}).closeDelivery(ctx, tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// settleRetry is what follows the reaction of a retry: see fireRetry. It answers
// ErrDeliveryLost, and has changed nothing, if the attempt lost its delivery.
func (c *Client) settleRetry(ctx context.Context, d dueTimer, a *attempt, rec retryRecord, evt *Event, runner string, p *ReactorDef, attempts int, cause error) error {
	said := asked(cause)
	if errors.Is(said, ErrDeliveryLost) {
		return said
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if cause == nil || c.refusedCall(said) {
		if err := c.deleteClaimed(ctx, tx, d); err != nil {
			return err
		}
		if cause == nil {
			if err := a.closeDelivery(ctx, tx); err != nil {
				return err
			}
		} else if c.foreign(a.delivery) {
			if err := c.markProcessedOn(ctx, tx, a.process, a.key()); err != nil {
				return err
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		a.over()
		return nil
	}
	total := rec.total() + attempts
	rec.TotalAttempts = &total
	kept := c.hideEvent(evt, cause)
	rec.LastError, rec.NotYet, rec.MaxAttempts = keptText(kept), ptr(IsNotYet(said)), p.Retry.allowed()
	rec.Failure = keptFailure(kept)
	requested, classified := workflowRetryAt(said)
	at, pending := submissionRetryAt(said)
	rec.LeaseWait = pending && !IsPersistent(said)
	ctx = withAttempt(ctx, a)
	if rec.LeaseWait {
		return c.rearmRetry(ctx, tx, d, rec, at)
	}
	rec.Attempts++
	// a policy removed or tightened since the row was armed still ends
	if p.Retry == nil || rec.Attempts >= p.Retry.Max || IsPersistent(said) || (classified && requested.IsZero()) {
		if IsNotYet(said) {
			cause = errorf("still not ready after looking %d more times: %w", rec.Attempts, cause)
		}
		if err := c.deleteClaimed(ctx, tx, d); err != nil {
			return err
		}
		if err := c.parkOn(ctx, tx, runner, evt, cause, total, p.Version); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	if IsNotYet(said) {
		c.log.InfoContext(ctx, "reaction still not ready; looking again later", "runner", runner, "type", evt.Type,
			"attempt", rec.Attempts, "max", p.Retry.Max, "reason", said.Error())
	} else {
		c.log.WarnContext(ctx, "durable retry failed; re-arming", "runner", runner, "type", evt.Type,
			"attempt", rec.Attempts, "max", p.Retry.Max, "error", cause)
	}
	at = c.workflowNow().Add(c.retryBackoff(p, rec.Attempts+1))
	if classified && requested.After(at) {
		at = requested
	}
	return c.rearmRetry(ctx, tx, d, rec, at)
}

// total is how many attempts were made, the immediate ones included.
func (rec retryRecord) total() int {
	if rec.TotalAttempts != nil {
		return *rec.TotalAttempts
	}
	return processRetries + rec.Attempts // older @retry rows assumed three immediate attempts
}

// holdRetry ends the retry of a delivery that no reaction fits as a dead letter.
// Nothing is decoded: this build may not know the event.
func (c *Client) holdRetry(ctx context.Context, d dueTimer, rec retryRecord, of delivery, version int) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// The timer first, as whoever cancels it.
	if err := c.deleteClaimed(ctx, tx, d); err != nil {
		return err
	}
	if err := c.holdDelivery(ctx, tx, of, version, markSealed(rec.Event, sealedWhen{at: d.storedAt}), rec.total()); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// rearmRetry moves this claim to its next deadline and commits the write.
func (c *Client) rearmRetry(ctx context.Context, tx Tx, d dueTimer, rec retryRecord, at time.Time) error {
	next, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		UPDATE loom_timers SET command=$5, fire_at=$6
		WHERE service=$1 AND key=$2 AND fire_at=$3 AND command=$4`,
		c.reg.Service, d.key, d.leasedAt, d.cmd, next, at)
	if err != nil {
		return err
	}
	if a := attemptOf(ctx); a != nil && tag.RowsAffected() > 0 {
		if err := a.ended(ctx, tx); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// parkRetryRaw parks a retry row that cannot be re-fired at all, so it is
// loud in dead letters rather than failing the timer batch forever.
func (c *Client) parkRetryRaw(ctx context.Context, d dueTimer, envelope []byte, cause string) error {
	if !json.Valid(envelope) {
		envelope, _ = json.Marshal(map[string]string{"retry_key": d.key})
	}
	envelope = markSealed(envelope, sealedWhen{at: d.storedAt})
	c.log.ErrorContext(ctx, "parking unfireable durable retry", "key", d.key, "error", cause)
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := c.writeLetter(ctx, tx, nil, newLetter{runner: "retry", envelope: envelope, text: storableText(cause), retryKey: &d.key}); err != nil {
		return err
	}
	if err := c.deleteClaimed(ctx, tx, d); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
