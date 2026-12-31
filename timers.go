package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/panics"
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
//
// Never wait for a timer inside an open transaction (At).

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
//
// Do not wait, inside an open transaction, for something that a timer or a
// process has to do first: not in a handler, not in a reaction, nor anywhere
// else, and whatever Config.TimerConcurrency says, also with one timer at a time.
// The store cannot see such a wait, and it can last for ever. Two examples: the
// transaction holds the row of a timer that another timer cancels too, which then
// takes the only slot; or it cancels more than 500 earlier timers of one instance
// and waits for a later one. v0.223.0 got through both, so look for such code
// before you upgrade. Commit first, then wait (docs/cloud-run.md, "Waits inside a
// transaction").
func At(cmd Command, t time.Time) Command {
	return &scheduledCommand{Command: cmd, at: t.UTC()}
}

// After schedules cmd to be dispatched d from now. Do not wait for it, or for
// anything else that a timer or a process has to do first, inside an open
// transaction: that can last for ever (At).
func After(cmd Command, d time.Duration) Command {
	return &scheduledCommand{Command: cmd, at: time.Now().Add(d).UTC(), in: &d}
}

// fireAt is when a scheduled command is due. In a replay, and on a client that
// loomtest's stepper polls, After counts from that client's own clock.
func (c *Client) fireAt(sc *scheduledCommand) time.Time {
	if (c.isolated != nil || c.stepped) && sc.in != nil {
		return c.workflowNow().Add(*sc.in)
	}
	return sc.at
}

// WithKey overrides a timer's idempotency key. Apply to the result of
// At/After (or to CancelTimer's argument) when the default key — command
// type + target aggregate — is not unique enough.
//
// Keys that begin with "loom:retry:process:" are those of durable retries. A timer
// armed with the key of one that waits replaces it.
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
//
// The transaction holds the row of that timer until it ends. Do not wait in it
// for something that a timer or a process has to do first, also with one timer at
// a time: that can last for ever (At). Commit first, then wait.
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
		DO UPDATE SET namespace = EXCLUDED.namespace, command_type = EXCLUDED.command_type, command = EXCLUDED.command, meta = EXCLUDED.meta, fire_at = EXCLUDED.fire_at, command_version = EXCLUDED.command_version,
			created_at = now()`,
		c.reg.Service, ns, timerKey(sc.Command, sc.key), sc.LoomCommand(), data, metaRaw, c.fireAt(sc), c.commandVersion(sc.LoomCommand()))
	return err
}

func (c *Client) deleteTimer(ctx context.Context, tx Tx, ct *cancelTimer) error {
	key := timerKey(ct.Command, ct.key)
	var was string
	var record []byte
	err := tx.QueryRow(ctx, `DELETE FROM loom_timers WHERE service=$1 AND key=$2 RETURNING command_type, command`, c.reg.Service, key).Scan(&was, &record)
	if errors.Is(err, ErrNoRows) {
		return nil
	}
	if err != nil || was != retryTimerType {
		return err
	}
	if of := storedRetryDelivery(key, record); of != nil {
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
//
// Once ctx has ended nothing starts, and the claim is to be given back. What has begun by
// then and runs to its end is recorded all the same (recording). What it answers with an error
// after the stop may be the stop's doing (cutOff), so it is given back too, and runs again.
//
// A panic of the service's code is an error like any other: the command is parked, a retry goes on by
// its policy, a schedule has its next tick (caught).
func (c *Client) fireClaimed(ctx context.Context, d dueTimer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d.cmdType == retryTimerType { // a durable reaction retry (retry.go)
		return c.fireRetry(ctx, d)
	}
	if strings.HasPrefix(d.key, scheduleKeyPrefix) { // a schedule's tick (schedules.go)
		return c.fireSchedule(ctx, d)
	}
	// The span covers the park as well, so that a dead letter has the timer's trace.
	ctx, end := c.timerSpan(ctx, d.key, d.cmdType)
	fireErr := c.dispatchTimer(ctx, d.key, d.cmdType, d.cmdVersion, d.cmd, d.meta, sealedWhen{at: d.storedAt})
	defer end(fireErr)
	return c.settleFired(ctx, d, fireErr)
}

var errPanicked = errors.New("panicked")

// caught has a panic in the work of a timer or of a batch end that work with an error (errPanicked), and not the process. A
// process that has gone would leave the row, and the next one would come to the same panic. Defer it as it is.
func (c *Client) caught(ctx context.Context, what string, err *error) {
	if r := recover(); r != nil {
		text := panics.Text(r)
		*err = fmt.Errorf("loom: %s %w: %s", what, errPanicked, text)
		if c.reg.hasPII() {
			// It can quote any value that the work has read, and not only those of its own command or event. v0.223.0 stored no panic.
			*err = fmt.Errorf("loom: %s %w: a %T, which the log has", what, errPanicked, r)
		}
		c.log.ErrorContext(ctx, "work panicked", "work", what, "panic", text, "stack", string(debug.Stack()))
	}
}

// settleFired records how the command of a leased timer ended.
func (c *Client) settleFired(ctx context.Context, d dueTimer, fireErr error) error {
	if cutOff(ctx, fireErr) {
		return ctx.Err()
	}
	// Nothing cancels this one before the return. But with a context that cannot be canceled,
	// timers to many instances fired 4% slower on SQLite in memory.
	ctx, cancel := context.WithCancel(recording(ctx))
	defer cancel()
	if fireErr == nil {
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

// recording is ctx for the record of work that has ended: it goes on when ctx ends, for as long
// as the store takes. Given up, the work would run again, and only because its runner
// stopped. Nor does the runner wait for it any longer than it is asked to: that is up to the
// context of Close.
func recording(ctx context.Context) context.Context { return context.WithoutCancel(ctx) }

// timerStopGrace is how long a claim, or the commit of a command, may go on after its runner
// was told to stop, and how long it may take to give a claim back. Only a test has another (Client.stopGrace).
const timerStopGrace = 5 * time.Second

// cutOff says that work which ended with err may have done so because ctx has ended. Ask as
// soon as it has returned.
func cutOff(ctx context.Context, err error) bool { return err != nil && ctx.Err() != nil }

// pastStop is ctx for a claim or a commit. What it is for has not taken effect yet, so it may
// be given up, but not at once when ctx ends: it could take effect all the same. It
// has grace from then on. While ctx lives there is no limit, as there is none on
// ctx: a statement that waits for a lock has not failed.
func pastStop(ctx context.Context, grace time.Duration) (context.Context, context.CancelFunc) {
	return pastStopOf(ctx, ctx, grace)
}

// pastStopOf is that if it is run whose end is the stop. The end of ctx is not heeded.
func pastStopOf(ctx, run context.Context, grace time.Duration) (context.Context, context.CancelFunc) {
	past, cancel := context.WithCancel(context.WithoutCancel(ctx))
	end := context.AfterFunc(run, func() {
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
// claim leased (stillClaimed): a same-key re-arm (writeTimer's upsert) is the
// next firing, and not this one's to clear.
func (c *Client) deleteClaimed(ctx context.Context, q executor, d dueTimer) error {
	_, err := q.Exec(withSQLiteKept(ctx), timerDelete, c.reg.Service, d.key, d.leasedAt, d.cmd)
	return err
}

const timerDelete = `DELETE FROM loom_timers WHERE ` + stillClaimed

// stillClaimed is the condition that a row is as a claim left it. Arming a key again changes fire_at and
// command, but not if it is for the end of the lease, to the microsecond, with a command that reads the same. It always
// takes the mark of the claim away.
const stillClaimed = `service=$1 AND key=$2 AND fire_at=$3 AND command=$4 AND meta->>'` + timerClaimed + `' IS NOT NULL`

// releaseTimer hands a claim back (the runner is stopping, or a fire's
// bookkeeping failed), restoring its due time so the next poll takes it
// instead of waiting out the lease. Best effort: a release that fails
// leaves the lease to expire, or on SQLite the claim to be found by the next
// pass.
func (c *Client) releaseTimer(d dueTimer) (released bool) {
	ctx, cancel := context.WithTimeout(context.Background(), c.stopGrace)
	defer cancel()
	if _, err := c.db.Exec(ctx, `
		UPDATE loom_timers SET fire_at=$5 WHERE `+stillClaimed,
		c.reg.Service, d.key, d.leasedAt, d.cmd, d.dueAt); err != nil {
		c.log.WarnContext(ctx, "timer release failed; lease will expire", "key", d.key, "error", err)
		return false
	}
	return true
}

func (c *Client) fireTimer(ctx context.Context, key, cmdType string, cmdVersion int, cmdRaw, metaRaw []byte, sealed sealedWhen) (retErr error) {
	ctx, end := c.timerSpan(ctx, key, cmdType)
	defer func() { end(retErr) }()
	return c.dispatchTimer(ctx, key, cmdType, cmdVersion, cmdRaw, metaRaw, sealed)
}

func (c *Client) timerSpan(ctx context.Context, key, cmdType string) (context.Context, func(error)) {
	return c.tel.span(ctx, "loom.timer.fire",
		attribute.String("loom.timer", key), attribute.String("loom.command", cmdType))
}

func (c *Client) dispatchTimer(ctx context.Context, key, cmdType string, cmdVersion int, cmdRaw, metaRaw []byte, sealed sealedWhen) (retErr error) {
	c.tel.count(ctx, c.tel.timersFired, 1)
	var cmd Command
	var plain []byte
	defer func() { retErr = c.hideCommand(cmdType, plain, retErr) }()
	opened := ctx // with the key of the command
	open := func() (err error) {
		defer c.caught(ctx, "reading the command of a timer", &err)
		opened, _ = c.trackKeys(ctx)
		raw, err := c.openCommand(opened, c.db, cmdType, cmdRaw, sealed)
		if err == nil {
			plain = raw
			cmd, err = c.decodeStoredCommand(cmdType, cmdVersion, raw)
		}
		return err
	}
	send := func(meta Metadata) (err error) {
		defer c.caught(ctx, "the command of a timer", &err)
		return c.Dispatch(WithMeta(opened, meta), cmd)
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
		lastErr = send(meta)
		for again := 1; lastErr == errKeyReplaced && again < keyAttempts; again++ {
			if err := open(); err != nil {
				return err
			}
			lastErr = send(meta)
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

// parkTimer keeps the command of a timer as it was stored, with its @pii fields sealed, also if it is from before they were @pii. It is
// an error if there is no key for that now: the timer stays, and is due again.
func (c *Client) parkTimer(ctx context.Context, q dbConn, key, cmdType string, cmdVersion int, cmdRaw []byte, storedAt time.Time, cause error) error {
	command := json.RawMessage(cmdRaw)
	if !json.Valid(cmdRaw) {
		command, _ = json.Marshal(string(cmdRaw))
	}
	doc := map[string]any{"timer_key": key, "command_type": cmdType, "command_version": cmdVersion, "command": command}
	if fields := c.reg.piiForCommand(cmdType); len(fields) > 0 {
		var target CommandBase
		_ = json.Unmarshal(cmdRaw, &target)
		sealed, err := c.sealStored(ctx, q, target.Namespace, target.AggregateID, command, fields)
		if err != nil {
			return errorf("loom: the command %s cannot be sealed for its dead letter: %w", cmdType, asked(err))
		}
		doc["command"] = sealed
	}
	envelope, _ := json.Marshal(doc)
	envelope = markSealed(envelope, sealedWhen{at: storedAt})
	cause = asked(cause)
	_, err := c.writeLetter(ctx, q, nil, newLetter{runner: "timer", envelope: envelope, text: keptText(cause), attempts: processRetries, redriveAt: c.firstRedrive("timer", cause)})
	return err
}

func (c *Client) decodeCommand(cmdType string, raw []byte) (Command, error) {
	if cmd := newSettingCommand(cmdType); cmd != nil {
		return cmd, json.Unmarshal(raw, cmd)
	}
	if cmdType == SeriesAppendCommand {
		return c.reg.decodeSeriesAppend(raw)
	}
	if empty := c.newCommand(cmdType); empty != nil {
		cmd := empty()
		return cmd, json.Unmarshal(raw, cmd)
	}
	return nil, fmt.Errorf("loom: timer holds unknown command type %q", cmdType)
}

// newCommand is what makes an empty command of a type, or nil if the registry has none.
func (c *Client) newCommand(cmdType string) func() Command {
	for _, agg := range c.reg.Aggregates {
		for _, def := range agg.Commands {
			if def.Name == cmdType {
				return def.New
			}
		}
	}
	for _, rec := range c.reg.Records {
		for _, def := range rec.Commands {
			if def.Name == cmdType {
				return def.New
			}
		}
	}
	return nil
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
