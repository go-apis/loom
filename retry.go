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
	LastError     string           `json:"last_error"`             // see retryReason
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
func (c *Client) exhausted(ctx context.Context, runner string, p *ReactorDef, evt *Event, cause error, attempts int) error {
	if c.refusedCall(cause) {
		return nil // where a replay ends for this event
	}
	at, pending := submissionRetryAt(cause)
	requested, classified := workflowRetryAt(cause)
	switch {
	case IsPersistent(cause):
		return c.parkOn(ctx, c.db, runner, evt, cause, attempts, p.Version)
	case pending:
		c.log.InfoContext(ctx, "waiting for effect submission lease", "runner", runner, "type", evt.Type, "until", at)
	case p.Retry == nil || (classified && (requested.IsZero() || p.Retry.Max <= 0)):
		if IsNotYet(cause) {
			// loud, and once: there is nothing to look again with
			cause = fmt.Errorf("process %s answered NotYet and declares no @retry to look again with: %w", p.Name, cause)
		}
		return c.parkOn(ctx, c.db, runner, evt, cause, attempts, p.Version)
	case IsNotYet(cause):
		at = c.workflowNow().Add(c.retryBackoff(p, 1))
		c.log.InfoContext(ctx, "reaction not ready; looking again later", "runner", runner, "type", evt.Type, "reason", cause.Error())
	default:
		at = c.workflowNow().Add(c.retryBackoff(p, 1))
		c.log.WarnContext(ctx, "reaction failed; retrying durably", "runner", runner, "type", evt.Type, "error", cause)
	}
	if classified && requested.After(at) {
		at = requested
	}
	rec, err := json.Marshal(retryRecord{Process: p.Name, TotalAttempts: &attempts, LeaseWait: pending, MaxAttempts: p.Retry.allowed(), Version: p.Version,
		LastError: c.retryReason(evt, cause), NotYet: ptr(IsNotYet(cause)), Failure: reactionWorkflowFailure(cause), Event: c.sealedEnvelope(ctx, c.db, evt)})
	if err != nil {
		return err
	}
	// DO NOTHING: an existing row is the same retry, further along
	_, err = c.db.Exec(ctx, `
		INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at)
		VALUES ($1,$2,$3,$4,$5,'{}',$6)
		ON CONFLICT (service, key) DO NOTHING`,
		c.reg.Service, evt.Namespace, retryKey(p.Name, evt), retryTimerType, rec, at)
	return err
}

// retryPending reports whether a durable retry already owns evt for p.
func (c *Client) retryPending(ctx context.Context, p *ReactorDef, evt *Event) (bool, error) {
	if p.Retry == nil && len(p.Effects) == 0 && !slices.ContainsFunc(p.Carried, func(r ReactionDef) bool { return len(r.Effects) > 0 }) {
		return false, nil
	}
	return c.retryArmed(ctx, p, evt)
}

// retryArmed is retryPending for a delivery that another build may have begun.
func (c *Client) retryArmed(ctx context.Context, p *ReactorDef, evt *Event) (bool, error) {
	var one int
	err := c.db.QueryRow(ctx, `SELECT 1 FROM loom_timers WHERE service=$1 AND key=$2`,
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
func (c *Client) fireRetry(ctx context.Context, d dueTimer) (retErr error) {
	var rec retryRecord
	if err := json.Unmarshal(d.cmd, &rec); err != nil {
		return c.parkRetryRaw(ctx, d, d.cmd, "unreadable retry record: "+err.Error())
	}
	runner := "process:" + rec.Process
	p := c.process(rec.Process)
	of := letterDelivery(runner, "", rec.Event)
	if p == nil && (rec.Version == 0 || of == nil) {
		return c.parkRetryRaw(ctx, d, rec.Event, "retry for unknown process "+rec.Process)
	}
	if of != nil && (rec.Version > 0 || p.Version > 0) {
		var at *ReactorDef
		version, err := c.startedAt(ctx, *of, rec.Version)
		if err != nil {
			return err
		}
		version = max(version, 1) // one from before versions is 1
		if p != nil {
			if at, version, err = c.beginDelivery(ctx, p, *of, version); err != nil {
				return err
			}
		}
		if at == nil {
			return c.holdRetry(ctx, d, rec, *of, version)
		}
		p, rec.Version = at, version
	}
	evt, err := c.openEnvelope(ctx, c.db, rec.Event, envelopeSealed(rec.Event, sealedWhen{at: d.storedAt}))
	if err != nil {
		return c.parkRetryRaw(ctx, d, rec.Event, err.Error())
	}
	ctx, end := c.tel.span(ctx, "loom.retry.fire",
		attribute.String("loom.runner", runner), attribute.String("loom.event", evt.Type),
		attribute.Int64("loom.global_seq", evt.GlobalSeq), attribute.Int("loom.attempt", rec.Attempts+1))
	defer func() { end(retErr) }()

	limit := 1
	if rec.LeaseWait && p.Retry == nil {
		limit = processRetries
	}
	attempts, cause := c.reactWithRetry(ctx, p, evt, limit)

	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if cause == nil || c.refusedCall(cause) {
		if evt.Service != c.reg.Service {
			if err := c.markProcessedOn(ctx, tx, p.Name, fmt.Sprintf("%s:%d", evt.Service, evt.GlobalSeq)); err != nil {
				return err
			}
		}
		if rec.Version > 0 && cause == nil {
			if err := c.endDelivery(ctx, tx, *of); err != nil {
				return err
			}
		}
		if err := c.deleteClaimed(ctx, tx, d); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	total := rec.total() + attempts
	rec.TotalAttempts = &total
	rec.LastError, rec.NotYet, rec.MaxAttempts = c.retryReason(evt, cause), ptr(IsNotYet(cause)), p.Retry.allowed()
	rec.Failure = reactionWorkflowFailure(cause)
	requested, classified := workflowRetryAt(cause)
	at, pending := submissionRetryAt(cause)
	rec.LeaseWait = pending && !IsPersistent(cause)
	if rec.LeaseWait {
		return c.rearmRetry(ctx, tx, d, rec, at)
	}
	rec.Attempts++
	// a policy removed or tightened since the row was armed still ends
	if p.Retry == nil || rec.Attempts >= p.Retry.Max || IsPersistent(cause) || (classified && requested.IsZero()) {
		if IsNotYet(cause) {
			cause = fmt.Errorf("still not ready after looking %d more times: %w", rec.Attempts, cause)
		}
		if err := c.parkOn(ctx, tx, runner, evt, cause, total, p.Version); err != nil {
			return err
		}
		if err := c.deleteClaimed(ctx, tx, d); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	if IsNotYet(cause) {
		c.log.InfoContext(ctx, "reaction still not ready; looking again later", "runner", runner, "type", evt.Type,
			"attempt", rec.Attempts, "max", p.Retry.Max, "reason", cause.Error())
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
	if err := c.holdDelivery(ctx, tx, of, version, markSealed(rec.Event, sealedWhen{at: d.storedAt}), rec.total()); err != nil {
		return err
	}
	if err := c.deleteClaimed(ctx, tx, d); err != nil {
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
	if _, err := tx.Exec(ctx, `
		UPDATE loom_timers SET command=$5, fire_at=$6
		WHERE service=$1 AND key=$2 AND fire_at=$3 AND command=$4`,
		c.reg.Service, d.key, d.leasedAt, d.cmd, next, at); err != nil {
		return err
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
	if _, err := tx.Exec(ctx, `
		INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, retry_key)
		VALUES ($1,'retry',$2,$3,0,$4)`,
		c.reg.Service, envelope, cause, d.key); err != nil {
		return err
	}
	if err := c.deleteClaimed(ctx, tx, d); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
