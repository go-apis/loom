package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

// Timers are durable scheduled commands: "dispatch this later", written in
// the same transaction as the unit of work that decided it. Reactions
// return them through the ordinary command channel:
//
//	return []loom.Command{
//		loom.After(&ExpireDocRequest{...}, 3*365*24*time.Hour),
//	}, nil
//
// Keys make scheduling idempotent (default: command type + target), so
// redelivered reactions overwrite rather than duplicate, and CancelTimer
// with the same key deletes the pending timer.

type scheduledCommand struct {
	Command
	at  time.Time
	key string
	in  *time.Duration // from now, as After was given it
}

type cancelTimer struct {
	Command
	key string
}

// At schedules cmd to be dispatched at t.
func At(cmd Command, t time.Time) Command {
	return &scheduledCommand{Command: cmd, at: t.UTC()}
}

// After schedules cmd to be dispatched d from now.
func After(cmd Command, d time.Duration) Command {
	return &scheduledCommand{Command: cmd, at: time.Now().Add(d).UTC(), in: &d}
}

// fireAt is when a scheduled command is due. In a replay After counts from the
// replay's time.
func (c *Client) fireAt(sc *scheduledCommand) time.Time {
	if c.isolated != nil && sc.in != nil {
		return c.workflowNow().Add(*sc.in)
	}
	return sc.at
}

// WithKey overrides a timer's idempotency key. Apply to the result of
// At/After (or to CancelTimer's argument) when the default key — command
// type + target aggregate — is not unique enough.
func WithKey(cmd Command, key string) Command {
	switch c := cmd.(type) {
	case *scheduledCommand:
		c.key = key
		return c
	case *cancelTimer:
		c.key = key
		return c
	default:
		return &scheduledCommand{Command: cmd, at: time.Now().UTC(), key: key, in: new(time.Duration)}
	}
}

// CancelTimer deletes the pending timer that would dispatch a command like
// cmd (same type, same target, or the same explicit key).
func CancelTimer(cmd Command) Command {
	return &cancelTimer{Command: cmd}
}

func timerKey(cmd Command, explicit string) string {
	if explicit != "" {
		return explicit
	}
	ns, id := cmd.CommandTarget()
	return cmd.LoomCommand() + "/" + ns + "/" + id.String()
}

func (c *Client) writeTimer(ctx context.Context, tx Tx, sc *scheduledCommand, meta Metadata) error {
	data, err := json.Marshal(sc.Command)
	if err != nil {
		return err
	}
	if data, err = c.sealCommand(ctx, tx, sc.Command, data); err != nil {
		return err
	}
	metaRaw, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	ns, _ := sc.CommandTarget()
	_, err = tx.Exec(ctx, `
		INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at, command_version)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (service, key)
		DO UPDATE SET command_type = EXCLUDED.command_type, command = EXCLUDED.command, meta = EXCLUDED.meta, fire_at = EXCLUDED.fire_at, command_version = EXCLUDED.command_version,
			created_at = now()`,
		c.reg.Service, ns, timerKey(sc.Command, sc.key), sc.LoomCommand(), data, metaRaw, c.fireAt(sc), c.commandVersion(sc.LoomCommand()))
	return err
}

func (c *Client) deleteTimer(ctx context.Context, tx Tx, ct *cancelTimer) error {
	key := timerKey(ct.Command, ct.key)
	tag, err := tx.Exec(ctx, `DELETE FROM loom_timers WHERE service=$1 AND key=$2`, c.reg.Service, key)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	if of := c.letterDelivery("retry", key, nil); of != nil {
		return c.dropDelivery(ctx, tx, *of, true)
	}
	return nil
}

// timerLease is how long a claimed timer is hidden from other pollers
// while it fires. A claim pushes fire_at this far out and commits; if the
// process dies before the post-fire delete, the row comes due again when
// the lease runs out and is re-fired (at-least-once, as before). A fire
// that outlasts the lease may be fired a second time by another poller —
// the same duplicate a crash could always cause.
//
// On SQLite the lease is only the fallback: a claim is given back as soon as
// whoever fired it has gone, and never before that (timer_hold.go).
const timerLease = 5 * time.Minute

// dueTimer is one claimed loom_timers row. leasedAt and cmd are the row's
// version as the claim left it: the post-fire delete (and a retry's
// re-arm) only touches the row if both still match, so a timer the fired
// command's reactions re-armed under the same key survives.
type dueTimer struct {
	key, cmdType string
	cmdVersion   int // the command's @v when it was stored
	cmd, meta    []byte
	leasedAt     time.Time
	dueAt        time.Time
	storedAt     time.Time // cmd, sealed as it is
}

// No transaction across a dispatch (docs/adr/0002). The audit, per
// runner:
//
//   - timers (timer_runner.go): claim -> commit -> fire. The claim is one
//     autocommitted UPDATE that leases the row; its fire, park and
//     conditional delete run after it, with no claim transaction open.
//     Before this, the claim transaction held the rows' FOR UPDATE locks
//     across each fire: a fired command whose reactions re-armed the same
//     key waited on that row lock while holding the namespace append lock
//     (appendEvents' pg_advisory_xact_lock), and the poller waited on the
//     dispatch — a cycle half in the application, which Postgres cannot
//     see (runsheet on v0.50.0, 2026-09-25).
//   - durable reaction retries and effect lease waits (retry.go fireRetry):
//     claimed by the same lease;
//     c.react runs with no transaction open, and only its outcome (clear,
//     re-arm, park) is written, in a short transaction of its own.
//   - batches (batch.go batchStep): already claim -> commit -> work; each
//     item's dispatch runs after the claim committed.
//   - process runners (runner_process.go processStep, subscribeForeign): no
//     transaction at all around a reaction. The checkpoint read, the
//     dedup check, markProcessed and the checkpoint write are single
//     statements before or after react; react and its Dispatch run with
//     nothing open.
//   - relay (relay.go drainBatch): the exception. It holds its claim
//     transaction (relay advisory lock, FOR UPDATE on its outbox rows)
//     across bus.Publish, which is not a command dispatch and takes no
//     append lock. Under MemoryBus a consuming service's reaction does
//     dispatch inline, but it is another service's: its append lock,
//     outbox and timer rows are none the relay holds, so it cannot close
//     this cycle. Documented, not changed.

// fireClaimed fires one leased timer. Nothing here runs inside the claim.
func (c *Client) fireClaimed(ctx context.Context, d dueTimer) error {
	if d.cmdType == retryTimerType { // a durable reaction retry (retry.go)
		return c.fireRetry(ctx, d)
	}
	if strings.HasPrefix(d.key, scheduleKeyPrefix) { // a schedule's tick (schedules.go)
		return c.fireSchedule(ctx, d)
	}
	return c.settleFired(ctx, d, c.fireTimer(ctx, d.key, d.cmdType, d.cmdVersion, d.cmd, d.meta, sealedWhen{at: d.storedAt}))
}

// settleFired records how the command of a leased timer ended.
func (c *Client) settleFired(ctx context.Context, d dueTimer, fireErr error) error {
	if fireErr == nil {
		// Its command has committed, so it is removed also if the runner stops now.
		ctx, cancel := pastStop(ctx, timerStopGrace)
		defer cancel()
		return c.deleteClaimed(ctx, c.db, d) // one statement, so no transaction around it
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	c.log.ErrorContext(ctx, "timer dispatch failed; parking", "key", d.key, "error", fireErr)
	if err := c.parkTimer(ctx, tx, d.key, d.cmdType, d.cmdVersion, d.cmd, d.storedAt, fireErr); err != nil {
		return err
	}
	if err := c.deleteClaimed(ctx, tx, d); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// timerStopGrace is how long the bookkeeping of a timer may go on after its runner
// was told to stop.
const timerStopGrace = 5 * time.Second

// pastStop is ctx for a short statement that is not to be cut off when ctx ends: it
// has grace from then on. While ctx lives there is no limit, as there is none on
// ctx: a statement that waits for a lock has not failed.
func pastStop(ctx context.Context, grace time.Duration) (context.Context, context.CancelFunc) {
	past, cancel := context.WithCancel(context.WithoutCancel(ctx))
	end := context.AfterFunc(ctx, func() {
		late := time.NewTimer(grace)
		defer late.Stop()
		select {
		case <-late.C:
			cancel()
		case <-past.Done():
		}
	})
	return past, func() { end(); cancel() }
}

// deleteClaimed deletes a fired timer only if it is still the row the
// claim leased: a same-key re-arm (writeTimer's upsert) changed fire_at
// and command, and is the next firing — not this one's to clear.
func (c *Client) deleteClaimed(ctx context.Context, q executor, d dueTimer) error {
	_, err := q.Exec(ctx, `
		DELETE FROM loom_timers
		WHERE service=$1 AND key=$2 AND fire_at=$3 AND command=$4`,
		c.reg.Service, d.key, d.leasedAt, d.cmd)
	return err
}

// releaseTimer hands a claim back (the runner is stopping, or a fire's
// bookkeeping failed), restoring its due time so the next poll takes it
// instead of waiting out the lease. Best effort: a release that fails
// leaves the lease to expire, or on SQLite the claim to be found by the next
// pass.
func (c *Client) releaseTimer(d dueTimer) (released bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.db.Exec(ctx, `
		UPDATE loom_timers SET fire_at=$5
		WHERE service=$1 AND key=$2 AND fire_at=$3 AND command=$4`,
		c.reg.Service, d.key, d.leasedAt, d.cmd, d.dueAt); err != nil {
		c.log.WarnContext(ctx, "timer release failed; lease will expire", "key", d.key, "error", err)
		return false
	}
	return true
}

func (c *Client) fireTimer(ctx context.Context, key, cmdType string, cmdVersion int, cmdRaw, metaRaw []byte, sealed sealedWhen) (retErr error) {
	ctx, end := c.tel.span(ctx, "loom.timer.fire",
		attribute.String("loom.timer", key), attribute.String("loom.command", cmdType))
	defer func() { end(retErr) }()
	c.tel.count(ctx, c.tel.timersFired, 1)
	var cmd Command
	opened := ctx // with the key of the command
	open := func() error {
		opened, _ = c.trackKeys(ctx)
		raw, err := c.openCommand(opened, c.db, cmdType, cmdRaw, sealed)
		if err == nil {
			cmd, err = c.decodeStoredCommand(cmdType, cmdVersion, raw)
		}
		return err
	}
	if err := open(); err != nil {
		return err
	}
	var meta Metadata
	_ = json.Unmarshal(metaRaw, &meta)
	meta.CausationID = "timer:" + key
	var lastErr error
	for attempt := 0; attempt < processRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		lastErr = c.Dispatch(WithMeta(opened, meta), cmd)
		for again := 1; errors.Is(lastErr, errKeyReplaced) && again < keyAttempts; again++ {
			if err := open(); err != nil {
				return err
			}
			lastErr = c.Dispatch(WithMeta(opened, meta), cmd)
		}
		if lastErr == nil {
			return nil
		}
		if attempt+1 == processRetries {
			break
		}
		if err := c.pauseRetry(ctx, attempt); err != nil {
			return err
		}
	}
	return lastErr
}

func (c *Client) parkTimer(ctx context.Context, q executor, key, cmdType string, cmdVersion int, cmdRaw []byte, stored time.Time, cause error) error {
	envelope, _ := json.Marshal(map[string]any{"timer_key": key, "command_type": cmdType, "command_version": cmdVersion, "command": json.RawMessage(cmdRaw)})
	envelope = markSealed(envelope, sealedWhen{at: stored})
	_, err := q.Exec(ctx, `
		INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, redrive_at)
		VALUES ($1,'timer',$2,$3,$4,$5)`,
		c.reg.Service, envelope, cause.Error(), processRetries, c.firstRedrive("timer", cause))
	return err
}

func (c *Client) decodeCommand(cmdType string, raw []byte) (Command, error) {
	for _, agg := range c.reg.Aggregates {
		for _, def := range agg.Commands {
			if def.Name == cmdType {
				cmd := def.New()
				return cmd, json.Unmarshal(raw, cmd)
			}
		}
	}
	for _, rec := range c.reg.Records {
		for _, def := range rec.Commands {
			if def.Name == cmdType {
				cmd := def.New()
				return cmd, json.Unmarshal(raw, cmd)
			}
		}
	}
	return nil, fmt.Errorf("loom: timer holds unknown command type %q", cmdType)
}

// Schedule writes a timer outside any unit of work — for API-layer code.
func (c *Client) Schedule(ctx context.Context, cmd Command) error {
	ctx, leave, err := c.enter(ctx, "schedule")
	if err != nil {
		return err
	}
	defer leave()
	sc, ok := cmd.(*scheduledCommand)
	if !ok {
		return fmt.Errorf("loom: Schedule wants loom.At/loom.After")
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := c.writeTimer(ctx, tx, sc, MetaFrom(ctx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
