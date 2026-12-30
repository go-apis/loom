package loom

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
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
// restart, and shows on /timers (and in /stats' timers_pending) while it
// waits, so a reaction between its immediate attempts and its eventual
// park is never invisible.
//
// A process that Config.ProcessConcurrency names fires the retries of its own
// service's events itself, because they hold up their instance
// (process_flight.go). The timer runner fires all others.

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
	LastError     string           `json:"last_error"`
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

// exhausted handles a reaction that cannot proceed: park it, or arm a
// durable retry for an active submission lease or @retry policy.
func (c *Client) exhausted(ctx context.Context, runner string, p *ReactorDef, evt *Event, cause error, attempts int) error {
	at, pending := submissionRetryAt(cause)
	requested, classified := workflowRetryAt(cause)
	switch {
	case IsPersistent(cause):
		return c.parkOn(ctx, c.db, runner, evt, cause, attempts)
	case pending:
		c.log.InfoContext(ctx, "waiting for effect submission lease", "runner", runner, "type", evt.Type, "until", at)
	case p.Retry == nil || (classified && (requested.IsZero() || p.Retry.Max <= 0)):
		if IsNotYet(cause) {
			// loud, and once: there is nothing to look again with
			cause = fmt.Errorf("process %s answered NotYet and declares no @retry to look again with: %w", p.Name, cause)
		}
		return c.parkOn(ctx, c.db, runner, evt, cause, attempts)
	case IsNotYet(cause):
		at = c.workflowNow().Add(p.Retry.backoff(1))
		c.log.InfoContext(ctx, "reaction not ready; looking again later", "runner", runner, "type", evt.Type, "reason", cause.Error())
	default:
		at = c.workflowNow().Add(p.Retry.backoff(1))
		c.log.WarnContext(ctx, "reaction failed; retrying durably", "runner", runner, "type", evt.Type, "error", cause)
	}
	if classified && requested.After(at) {
		at = requested
	}
	rec, err := json.Marshal(retryRecord{Process: p.Name, TotalAttempts: &attempts, LeaseWait: pending,
		LastError: cause.Error(), Failure: reactionWorkflowFailure(cause), Event: c.sealedEnvelope(ctx, c.db, evt)})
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
	if p.Retry == nil && len(p.Effects) == 0 {
		return false, nil
	}
	var one int
	err := c.db.QueryRow(ctx, `SELECT 1 FROM loom_timers WHERE service=$1 AND key=$2`,
		c.reg.Service, retryKey(p.Name, evt)).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// localRetryPrefix is what the keys of a process's durable retries of this
// service's own events begin with.
func (c *Client) localRetryPrefix(p *ReactorDef) string {
	return fmt.Sprintf("%s:process:%s/%s:", retryTimerType, p.Name, c.reg.Service)
}

// leaveFlightRetries is the condition, and its arguments after args, by which
// the timer runner leaves the local retries of a concurrent process to its
// flight (process_flight.go).
func (c *Client) leaveFlightRetries(args []any) (string, []any) {
	sql := ""
	for _, p := range c.reg.Processes {
		if local, _ := c.splitSubscriptions(p); c.processSlots[p.Name] == nil || len(local) == 0 {
			continue
		}
		args = append(args, c.localRetryPrefix(p))
		sql += fmt.Sprintf(" AND NOT (command_type = '%s' AND substr(key, 1, length($%[2]d::text)) = $%[2]d::text)", retryTimerType, len(args))
	}
	return sql, args
}

// localRetry is a durable retry of one of this service's own events.
type localRetry struct {
	key instanceKey
	seq int64
	typ string
}

// localRetries lists a process's durable retries of local events, in log
// order. One whose record cannot be read has no instance: firing it parks it.
func (c *Client) localRetries(ctx context.Context, p *ReactorDef) ([]localRetry, error) {
	prefix := c.localRetryPrefix(p)
	rows, err := c.db.Query(ctx, `
		SELECT key, command FROM loom_timers
		WHERE service=$1 AND substr(key, 1, length($2::text)) = $2::text AND command_type=$3`,
		c.reg.Service, prefix, retryTimerType)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []localRetry
	for rows.Next() {
		var key string
		var cmd []byte
		if err := rows.Scan(&key, &cmd); err != nil {
			return nil, err
		}
		seq, err := strconv.ParseInt(strings.TrimPrefix(key, prefix), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("loom: durable retry %q: %w", key, err)
		}
		r := localRetry{seq: seq}
		var rec retryRecord
		var evt Event
		if json.Unmarshal(cmd, &rec) == nil && json.Unmarshal(rec.Event, &evt) == nil {
			r.key, r.typ = instanceKey{evt.Namespace, evt.AggregateType, evt.AggregateID}, evt.Type
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b localRetry) int { return cmp.Compare(a.seq, b.seq) })
	return out, rows.Err()
}

// fireOwnRetry fires a concurrent process's durable retry if it is due, and
// answers when to look at it again: zero once there is none left.
func (c *Client) fireOwnRetry(ctx context.Context, key string) (time.Time, error) {
	for fired := false; ; fired = true {
		d := dueTimer{key: key, cmdType: retryTimerType}
		var due bool
		err := c.db.QueryRow(ctx, `
			SELECT command, fire_at, fire_at <= now() FROM loom_timers
			WHERE service=$1 AND key=$2 AND command_type=$3`,
			c.reg.Service, key, retryTimerType).Scan(&d.cmd, &d.dueAt, &due)
		if errors.Is(err, ErrNoRows) {
			return time.Time{}, nil
		}
		if err != nil || !due || fired {
			return d.dueAt, err
		}
		// the timer runner's lease, for the same reason (claimDueTimers)
		d.leasedAt = nowUTC().Add(timerLease)
		tag, err := c.db.Exec(ctx, `
			UPDATE loom_timers SET fire_at=$5, claimed_by=$6, claimed_until=$5, claimed_due=$3
			WHERE service=$1 AND key=$2 AND fire_at=$3 AND command=$4`,
			c.reg.Service, key, d.dueAt, d.cmd, d.leasedAt, c.loopWorker)
		if err != nil {
			return d.dueAt, err
		}
		if tag.RowsAffected() == 0 {
			continue // somebody else has it
		}
		if err := c.fireRetry(ctx, d); err != nil {
			c.releaseTimers([]dueTimer{d})
			return d.dueAt, err
		}
	}
}

// fireRetryInSlot is fireRetry for the timer runner. It does not wait for a
// slot of the process, which would hold up every other timer: without one the
// retry is put off by a second.
func (c *Client) fireRetryInSlot(ctx context.Context, d dueTimer) error {
	var rec retryRecord
	_ = json.Unmarshal(d.cmd, &rec) // fireRetry parks what cannot be read
	slots := c.processSlots[rec.Process]
	if !slots.try() {
		d.dueAt = nowUTC().Add(time.Second)
		c.releaseTimers([]dueTimer{d})
		return nil
	}
	defer slots.give()
	return c.fireRetry(ctx, d)
}

// fireRetry delivers the retry row that was leased and committed.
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
	if p == nil {
		return c.parkRetryRaw(ctx, d, rec.Event, "retry for unknown process "+rec.Process)
	}
	evt, err := c.openEnvelope(ctx, c.db, rec.Event)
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
	es, attempts, cause := c.reactWithRetry(ctx, p, evt, limit)

	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if cause == nil {
		if err := c.retireEffects(ctx, tx, es); err != nil {
			return err
		}
		if evt.Service != c.reg.Service {
			if err := c.markProcessedOn(ctx, tx, p.Name, fmt.Sprintf("%s:%d", evt.Service, evt.GlobalSeq)); err != nil {
				return err
			}
		}
		if err := c.deleteClaimed(ctx, tx, d); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	total := processRetries + rec.Attempts // older @retry rows assumed three immediate attempts
	if rec.TotalAttempts != nil {
		total = *rec.TotalAttempts
	}
	total += attempts
	rec.TotalAttempts = &total
	rec.LastError = cause.Error()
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
		if err := c.parkOn(ctx, tx, runner, evt, cause, total); err != nil {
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
	at = c.workflowNow().Add(p.Retry.backoff(rec.Attempts + 1))
	if classified && requested.After(at) {
		at = requested
	}
	return c.rearmRetry(ctx, tx, d, rec, at)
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
	ctx, end := c.tel.span(ctx, "loom.retry.fire", attribute.String("loom.timer", d.key))
	defer end(errors.New(cause))
	c.log.ErrorContext(ctx, "parking unfireable durable retry", "key", d.key, "error", cause)
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `
		INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, trace)
		VALUES ($1,'retry',$2,$3,0,$4)`,
		c.reg.Service, envelope, cause, storedTrace(ctx)); err != nil {
		return err
	}
	if err := c.deleteClaimed(ctx, tx, d); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
