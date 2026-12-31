package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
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

	fromNow bool          // After, or WithKey alone: due wait from now, which at holds by the real clock
	wait    time.Duration // of fromNow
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
	return &scheduledCommand{Command: cmd, at: time.Now().Add(d).UTC(), fromNow: true, wait: d}
}

// dueAt is when a timer falls due. A stepped client counts from its own clock.
func (c *Client) dueAt(sc *scheduledCommand) time.Time {
	if c.stepped && sc.fromNow {
		return c.workflowNow().Add(sc.wait)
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
		return &scheduledCommand{Command: cmd, at: time.Now().UTC(), key: key, fromNow: true}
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
		DO UPDATE SET command_type = EXCLUDED.command_type, command = EXCLUDED.command, meta = EXCLUDED.meta, fire_at = EXCLUDED.fire_at, command_version = EXCLUDED.command_version`,
		c.reg.Service, ns, timerKey(sc.Command, sc.key), sc.LoomCommand(), data, metaRaw, c.dueAt(sc), c.commandVersion(sc.LoomCommand()))
	return err
}

func (c *Client) deleteTimer(ctx context.Context, tx Tx, ct *cancelTimer) error {
	_, err := tx.Exec(ctx, `DELETE FROM loom_timers WHERE service=$1 AND key=$2`,
		c.reg.Service, timerKey(ct.Command, ct.key))
	return err
}

// startTimerRunner fires due timers until ctx ends. Runs on every
// instance of the newest generation alive (every instance, with no
// generations); SKIP LOCKED leases make concurrent runners safe.
func (c *Client) startTimerRunner(ctx context.Context, poll time.Duration) {
	c.goWorker(func() {
		select {
		case <-ctx.Done():
			return
		case <-c.beatReady():
		}
		t := time.NewTicker(poll)
		defer t.Stop()
		var ensured time.Time
		for {
			// the newest build's registry is the schedule: read it into
			// the timer table now and again (schedules.go)
			if c.newest() && time.Since(ensured) >= scheduleEnsure {
				if err := c.ensureSchedules(ctx); err != nil {
					if ctx.Err() != nil {
						return
					}
					c.log.ErrorContext(ctx, "schedules not written", "error", err)
				} else {
					ensured = time.Now()
				}
			}
			// an instance a newer generation has superseded leaves the
			// timers to it: they hold commands, and the newest build is
			// the one to run them (instances.go)
			if err := c.drainTimers(ctx, 50); err != nil {
				if ctx.Err() != nil {
					return
				}
				c.log.ErrorContext(ctx, "timer runner failed", "error", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	})
}

// drainTimers fires batches of up to limit until nothing more is due. A
// schedule whose interval is shorter than a batch takes is due again after
// each one, so a batch of nothing but schedules that this drain has already
// ticked ends it: the next poll takes them on.
func (c *Client) drainTimers(ctx context.Context, limit int) error {
	ticked := map[string]bool{}
	for c.newest() {
		batch, err := c.fireDueBatch(ctx, limit)
		if err != nil {
			return err
		}
		more := false
		for _, d := range batch {
			if !ticked[d.key] {
				more = true
			}
			if strings.HasPrefix(d.key, scheduleKeyPrefix) {
				ticked[d.key] = true
			}
		}
		if !more {
			return nil
		}
	}
	return nil
}

// timerLease is how long a claimed timer is hidden from other pollers
// while it fires. A claim pushes fire_at this far out and commits; if the
// process dies before the post-fire delete, the row comes due again when
// the lease runs out and is re-fired (at-least-once, as before). A fire
// that outlasts the lease may be fired a second time by another poller —
// the same duplicate a crash could always cause.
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
}

// No transaction across a dispatch (docs/adr/0002). The audit, per
// runner:
//
//   - timers (fireDueTimers, here): claim -> commit -> fire. The claim is
//     one autocommitted UPDATE that leases the batch; every fire, park and
//     conditional delete runs after it, with no claim transaction open.
//     Before this, the claim transaction held the rows' FOR UPDATE locks
//     across each fire: a fired command whose reactions re-armed the same
//     key waited on that row lock while holding the namespace append lock
//     (appendEvents' pg_advisory_xact_lock), and the poller waited on the
//     dispatch — a cycle half in the application, which Postgres cannot
//     see (runsheet on v0.50.0, 2026-09-25).
//   - durable reaction retries and effect lease waits (retry.go fireRetry):
//     claimed in the same lease, or one by one in the same way by the
//     flight of a concurrent process (fireOwnRetry);
//     c.react runs with no transaction open, and only its outcome (clear,
//     re-arm, park) is written, in a short transaction of its own.
//   - batches (batch.go batchStep): already claim -> commit -> work; each
//     item's dispatch runs after the claim committed.
//   - process runners (runner_process.go processStep, subscribeForeign): no
//     transaction at all around a reaction. The checkpoint read, the
//     dedup check, markProcessed and the checkpoint write are single
//     statements before or after react; react and its Dispatch run with
//     nothing open. A failure is settled after react, in a short transaction
//     that writes the dead letter or the retry with the checkpoint or the
//     receipt (settle).
//   - relay (relay.go drainBatch): the exception. It holds its claim
//     transaction (relay advisory lock, FOR UPDATE on its outbox rows)
//     across bus.Publish, which is not a command dispatch and takes no
//     append lock. Under MemoryBus a consuming service's reaction does
//     dispatch inline, but it is another service's: its append lock,
//     outbox and timer rows are none the relay holds, so it cannot close
//     this cycle. Documented, not changed.

// fireDueTimers leases a batch of due timers, then — the claim committed —
// dispatches each in its own unit of work and deletes the fired row if it
// is still the version it claimed. A timer whose dispatch keeps failing is
// parked to dead letters — fired loudly-broken, never lost.
func (c *Client) fireDueTimers(ctx context.Context, limit int) (int, error) {
	batch, err := c.fireDueBatch(ctx, limit)
	return len(batch), err
}

// fireDueBatch is fireDueTimers, and returns the timers it fired.
func (c *Client) fireDueBatch(ctx context.Context, limit int) ([]dueTimer, error) {
	batch, err := c.claimDueTimers(ctx, limit)
	if err != nil {
		return nil, err
	}
	for i, d := range batch {
		if err := c.fireClaimed(ctx, d); err != nil {
			c.releaseTimers(batch[i:])
			return nil, err
		}
	}
	return batch, nil
}

// claimDueTimers leases up to limit due timers in one autocommitted
// statement: SKIP LOCKED keeps concurrent pollers apart for the instant of
// the claim, and the pushed-out fire_at keeps them apart afterwards, with
// no lock held. A row whose claim ran out is still due when it was before
// that claim, which claimed_due says.
func (c *Client) claimDueTimers(ctx context.Context, limit int) ([]dueTimer, error) {
	if c.pool == nil {
		return c.claimDueTimersSQLite(ctx, limit)
	}
	leave, args := c.leaveFlightRetries([]any{c.reg.Service, limit, timerLease.Seconds(), c.loopWorker})
	rows, err := c.db.Query(ctx, `
		UPDATE loom_timers t SET fire_at = now() + make_interval(secs => $3),
			claimed_by = $4, claimed_until = now() + make_interval(secs => $3), claimed_due = due.due_at
		FROM (
			SELECT service, key, CASE WHEN claimed_until = fire_at THEN coalesce(claimed_due, fire_at) ELSE fire_at END AS due_at
			FROM loom_timers
			WHERE service = $1 AND fire_at <= now()`+leave+`
			ORDER BY fire_at ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		) due
		WHERE t.service = due.service AND t.key = due.key
		RETURNING t.key, t.command_type, t.command_version, t.command, t.meta, t.fire_at, due.due_at`,
		args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var batch []dueTimer
	for rows.Next() {
		var d dueTimer
		if err := rows.Scan(&d.key, &d.cmdType, &d.cmdVersion, &d.cmd, &d.meta, &d.leasedAt, &d.dueAt); err != nil {
			return nil, err
		}
		batch = append(batch, d)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sort.SliceStable(batch, func(i, j int) bool { return batch[i].dueAt.Before(batch[j].dueAt) })
	return batch, nil
}

// claimDueTimersSQLite is claimDueTimers on SQLite, where UPDATE cannot
// both join a FOR UPDATE SKIP LOCKED-claimed subquery and RETURNING the
// row's pre-update value. A single process has no other claimant to
// skip past, so the CAS on fire_at — update only if it still reads what
// this read just saw — is enough: a row that changed between the two
// (another poller, in theory, or the row firing twice) is simply
// skipped, exactly as a lost SKIP LOCKED race would be.
func (c *Client) claimDueTimersSQLite(ctx context.Context, limit int) ([]dueTimer, error) {
	leave, args := c.leaveFlightRetries([]any{c.reg.Service, limit})
	rows, err := c.db.Query(ctx, `
		SELECT service, key, fire_at, claimed_until, claimed_due FROM loom_timers
		WHERE service = $1 AND fire_at <= now()`+leave+`
		ORDER BY fire_at ASC
		LIMIT $2`, args...)
	if err != nil {
		return nil, err
	}
	type seen struct {
		service, key  string
		fireAt, dueAt time.Time
	}
	var dues []seen
	for rows.Next() {
		var s seen
		var claimedUntil, claimedDue *time.Time
		if err := rows.Scan(&s.service, &s.key, &s.fireAt, &claimedUntil, &claimedDue); err != nil {
			rows.Close()
			return nil, err
		}
		s.dueAt = s.fireAt
		if claimedUntil != nil && claimedDue != nil && claimedUntil.Equal(s.fireAt) {
			s.dueAt = *claimedDue
		}
		dues = append(dues, s)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	leaseTo := c.workflowNow().Add(timerLease)
	var batch []dueTimer
	for _, s := range dues {
		tag, err := c.db.Exec(ctx, `
			UPDATE loom_timers SET fire_at = $4, claimed_by = $5, claimed_until = $4, claimed_due = $6
			WHERE service = $1 AND key = $2 AND fire_at = $3`,
			s.service, s.key, s.fireAt, leaseTo, c.loopWorker, s.dueAt)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() == 0 {
			continue // claimed, deleted or rearmed since the read above
		}
		var d dueTimer
		d.key = s.key
		d.dueAt = s.dueAt
		d.leasedAt = leaseTo
		if err := c.db.QueryRow(ctx, `
			SELECT command_type, command_version, command, meta FROM loom_timers
			WHERE service = $1 AND key = $2`, s.service, s.key).
			Scan(&d.cmdType, &d.cmdVersion, &d.cmd, &d.meta); err != nil {
			if errors.Is(err, ErrNoRows) {
				continue
			}
			return nil, err
		}
		batch = append(batch, d)
	}
	sort.SliceStable(batch, func(i, j int) bool { return batch[i].dueAt.Before(batch[j].dueAt) })
	return batch, nil
}

// fireClaimed fires one leased timer. Nothing here runs inside the claim.
func (c *Client) fireClaimed(ctx context.Context, d dueTimer) error {
	if d.cmdType == retryTimerType { // a durable reaction retry (retry.go)
		return c.fireRetryInSlot(ctx, d)
	}
	if strings.HasPrefix(d.key, scheduleKeyPrefix) { // a schedule's tick (schedules.go)
		return c.fireSchedule(ctx, d)
	}
	ctx, end := c.timerSpan(ctx, d.key, d.cmdType)
	var fireErr error
	defer func() { end(fireErr) }()
	fireErr = c.dispatchTimer(ctx, d.key, d.cmdType, d.cmdVersion, d.cmd, d.meta)
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if fireErr != nil {
		c.log.ErrorContext(ctx, "timer dispatch failed; parking", "key", d.key, "error", fireErr)
		if err := c.parkTimer(ctx, tx, d.key, d.cmdType, d.cmdVersion, d.cmd, fireErr); err != nil {
			return err
		}
	}
	if _, err := c.deleteClaimed(ctx, tx, d); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// deleteClaimed deletes a fired timer only if it is still the row the
// claim leased: a same-key re-arm (writeTimer's upsert) changed fire_at
// and command, and is the next firing — not this one's to clear. It reports
// whether it was. The commands are compared as text: SQLite keeps one that was
// inserted as a string apart from the same bytes.
func (c *Client) deleteClaimed(ctx context.Context, q executor, d dueTimer) (bool, error) {
	tag, err := q.Exec(ctx, `
		DELETE FROM loom_timers
		WHERE service=$1 AND key=$2 AND fire_at=$3 AND CAST(command AS text)=CAST($4 AS text)`,
		c.reg.Service, d.key, d.leasedAt, d.cmd)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

// releaseTimers hands claims back unfired (the runner is stopping, or a
// fire's bookkeeping failed), restoring their due time so the next poll
// takes them instead of waiting out the lease. Best effort: a release that
// fails leaves the lease to expire.
func (c *Client) releaseTimers(batch []dueTimer) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, d := range batch {
		if _, err := c.db.Exec(ctx, `
			UPDATE loom_timers SET fire_at=$5
			WHERE service=$1 AND key=$2 AND fire_at=$3 AND command=$4`,
			c.reg.Service, d.key, d.leasedAt, d.cmd, d.dueAt); err != nil {
			c.log.WarnContext(ctx, "timer release failed; lease will expire", "key", d.key, "error", err)
			return
		}
	}
}

func (c *Client) fireTimer(ctx context.Context, key, cmdType string, cmdVersion int, cmdRaw, metaRaw []byte) (retErr error) {
	ctx, end := c.timerSpan(ctx, key, cmdType)
	defer func() { end(retErr) }()
	return c.dispatchTimer(ctx, key, cmdType, cmdVersion, cmdRaw, metaRaw)
}

func (c *Client) timerSpan(ctx context.Context, key, cmdType string) (context.Context, func(error)) {
	return c.tel.span(ctx, "loom.timer.fire",
		attribute.String("loom.timer", key), attribute.String("loom.command", cmdType))
}

func (c *Client) dispatchTimer(ctx context.Context, key, cmdType string, cmdVersion int, cmdRaw, metaRaw []byte) error {
	c.tel.count(ctx, c.tel.timersFired, 1)
	cmdRaw, err := c.openCommand(ctx, c.db, cmdType, cmdRaw)
	if err != nil {
		return err
	}
	cmd, err := c.decodeStoredCommand(cmdType, cmdVersion, cmdRaw)
	if err != nil {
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
		lastErr = c.Dispatch(WithMeta(ctx, meta), cmd)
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

func (c *Client) parkTimer(ctx context.Context, q executor, key, cmdType string, cmdVersion int, cmdRaw []byte, cause error) error {
	envelope, _ := json.Marshal(map[string]any{"timer_key": key, "command_type": cmdType, "command_version": cmdVersion, "command": json.RawMessage(cmdRaw)})
	_, err := q.Exec(ctx, `
		INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, redrive_at, trace)
		VALUES ($1,'timer',$2,$3,$4,$5,$6)`,
		c.reg.Service, envelope, cause.Error(), processRetries, c.firstRedrive("timer", cause), storedTrace(ctx))
	return err
}

func (c *Client) decodeCommand(cmdType string, raw []byte) (Command, error) {
	if cmd := newSettingCommand(cmdType); cmd != nil {
		return cmd, json.Unmarshal(raw, cmd)
	}
	if cmdType == SeriesAppendCommand {
		return c.reg.decodeSeriesAppend(raw)
	}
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
