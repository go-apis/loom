package loom

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/panics"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Background-work hooks tell a service when its processes, runners or
// effects go wrong, so it need not poll for it. The instance holding the
// process lease (election.go) runs one watchdog loop, every poll, that:
//
//   - redrives the dead letters whose turn on Config.RedriveLadder has
//     come, so a passing failure heals itself;
//   - calls Config.OnDeadLetter once for each letter that is past its
//     ladder (or was parked with a Persistent error, or has no redrive),
//     unless it was dismissed before;
//   - calls Config.OnRunnerLag once when a projection or local-event
//     process runner falls behind by more than Config.RunnerLagThreshold,
//     and again only after it has caught up;
//   - calls Config.OnEffectInDoubt once for each effect a reaction recorded
//     as in doubt and that is still unsettled.
//
// "Once" is kept in the store, not in memory (loom_dead_letters.notified_at,
// loom_checkpoints.lag_notified_at, loom_effects.doubt_notified_at): each
// is claimed before its hook is called, so a hook runs at most once per
// occurrence across a change of leader. A hook runs on the watchdog's
// goroutine; one that blocks holds the next sweep, and a panic is
// recovered and logged.
//
// The context a hook is given carries the span of the work it is about,
// though that work ran earlier and perhaps on another instance: a row keeps
// it (loom_dead_letters.trace, loom_effects.trace,
// loom_checkpoints.step_trace). A runner at work on this instance is known in
// memory first (Client.handling). A row written before those columns, or with
// no tracing installed, has none.

// RunnerLag is what OnRunnerLag is told: Runner ("projection:<name>" or
// "process:<name>") has not handled the event at Seq, one of the types it
// subscribes to, appended Behind ago; its checkpoint is at Checkpoint.
type RunnerLag struct {
	Runner     string        `json:"runner"`
	Checkpoint int64         `json:"checkpoint"`
	Seq        int64         `json:"seq"`
	Behind     time.Duration `json:"behind"`
}

// defaultRunnerLagThreshold is Config.RunnerLagThreshold's default.
const defaultRunnerLagThreshold = time.Minute

// persistentError marks an error that will not pass on its own.
type persistentError struct{ err error }

func (e *persistentError) Error() string { return e.err.Error() }
func (e *persistentError) Unwrap() error { return e.err }

// Persistent marks err as one that will not pass by trying again — a
// malformed request, a refusal, a missing record. A process reaction
// failing with it is dead-lettered at once: no immediate retries, no
// @retry backoff, no turn on the redrive ladder, and OnDeadLetter is
// called. Any other error is retried as before. Persistent(nil) is nil.
func Persistent(err error) error {
	if err == nil {
		return nil
	}
	return &persistentError{err: err}
}

// IsPersistent reports whether err, or any error it wraps, was marked
// with Persistent.
func IsPersistent(err error) bool {
	var p *persistentError
	return errors.As(err, &p)
}

// watching reports whether any hook or the ladder needs the watchdog.
func (c *Client) watching() bool {
	return c.onDeadLetter != nil || c.onRunnerLag != nil || c.onEffectInDoubt != nil || len(c.ladder) > 0
}

// redrivable reports whether RedriveDeadLetter can re-run a runner's
// letters (a parked projection event has none).
func redrivable(runner string) bool {
	return strings.HasPrefix(runner, "process:") || runner == "timer"
}

// firstRedrive is when a letter parked now by runner with cause takes
// its first turn on the ladder; nil means none: it is reported at once.
func (c *Client) firstRedrive(runner string, cause error) *time.Time {
	if !redrivable(runner) {
		return nil
	}
	if errors.Is(cause, errPanicked) && runner != "timer" {
		return nil // nothing catches a reaction's panic in a redrive, and here that would end the process
	}
	return c.nextRedrive(0, cause)
}

// nextRedrive is when a letter that the ladder has redriven this many times,
// and that failed now with cause, takes its next turn on it; nil means none.
// If the delivery was dismissed with another letter of it, no redrive will
// ever run this one.
func (c *Client) nextRedrive(redrives int, cause error) *time.Time {
	_, classified := workflowRetryAt(cause)
	if redrives >= len(c.ladder) || IsPersistent(cause) || classified || errors.Is(cause, ErrDeadLetterDismissed) {
		return nil
	}
	at := c.workflowNow().Add(c.ladder[redrives])
	return &at
}

// runWatchdog sweeps every poll while this instance holds the lease.
func (c *Client) runWatchdog(ctx context.Context, poll time.Duration) {
	t := time.NewTicker(poll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		c.watch(ctx)
	}
}

// watch is one sweep of the watchdog, if this instance leads.
func (c *Client) watch(ctx context.Context) {
	term := c.leader.term.Load()
	leads := func() bool { return c.leadsSince(term) }
	if !leads() {
		return
	}
	for _, sweep := range []func(context.Context) error{
		func(ctx context.Context) error { return c.redriveDue(whileLeading(ctx, leads)) }, c.notifyDeadLetters, c.checkLag, c.notifyInDoubt,
	} {
		if err := sweep(ctx); err != nil && ctx.Err() == nil {
			c.log.ErrorContext(ctx, "loom watchdog sweep failed", "error", err)
		}
	}
}

// callHook runs a service's hook, recovering a panic.
func (c *Client) callHook(ctx context.Context, name string, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			c.log.ErrorContext(ctx, "loom hook panicked", "hook", name, "panic", panics.Text(r))
		}
	}()
	fn()
}

// collectRows reads every row of a query result with scan, closing rows
// whether it read to the end or stopped on an error.
func collectRows[T any](rows Rows, scan func(ScanRow) (T, error)) ([]T, error) {
	defer rows.Close()
	var out []T
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// redriveDue redrives the letters whose ladder step is due. A live
// submission lease defers the same step. Other failures take the next
// step or leave the letter for notifyDeadLetters. If the lead is lost meanwhile (whileLeading),
// no reaction begins, and what is due is left to the next leader.
//
// A sweep takes one page, those that are due for the longest time first. No letter of it may stay where it is, or
// a page of them would keep all others from their turn. So each that is still there and that no other redrive has gets
// another time or none, whatever the redrive answered.
func (c *Client) redriveDue(ctx context.Context) error {
	_, err := c.stepLadder(ctx)
	return err
}

// stepLadder is redriveDue, and answers how many letters it dealt with. Each of
// those has gone, or is due at another time or never.
func (c *Client) stepLadder(ctx context.Context) (stepped int, err error) {
	if len(c.ladder) == 0 {
		return 0, nil
	}
	rows, err := c.db.Query(ctx, `
		SELECT id, redrives, redrive_at FROM loom_dead_letters
		WHERE service=$1 AND redrive_at <= now()
			AND (redriving_until IS NULL OR redriving_until <= now()) -- or those that another redrive has could fill the page
		ORDER BY redrive_at, id LIMIT 50`, c.reg.Service)
	if err != nil {
		return 0, err
	}
	type due struct {
		id       int64
		redrives int
		at       time.Time
	}
	letters, err := collectRows(rows, func(r ScanRow) (due, error) {
		var d due
		return d, r.Scan(&d.id, &d.redrives, &d.at)
	})
	if err != nil {
		return 0, err
	}
	for _, d := range letters {
		cause := asked(c.redriveLetter(ctx, d.id, &d.at, nil))
		if errors.Is(cause, errProcessGone) {
			return stepped, nil
		}
		if errors.Is(cause, ErrDeadLetterRedriving) || errors.Is(cause, ErrDeliveryLost) || errors.Is(cause, errRedriveLost) {
			// An operator was faster, the delivery was moved while this ran, or the claim was lost: no step
			// was taken. It has another turn in a second, after the others that are due: in a replay the clock stands still between two sweeps.
			tag, err := c.db.Exec(ctx, `
				UPDATE loom_dead_letters SET redrive_at=now() + make_interval(secs => 1)
				WHERE service=$1 AND id=$2 AND redrives=$3 AND redrive_at=$4 AND redrive_claim IS NULL`,
				c.reg.Service, d.id, d.redrives, d.at)
			if err != nil {
				return stepped, err
			}
			stepped += int(tag.RowsAffected())
			continue
		}
		if cause == nil {
			c.log.InfoContext(ctx, "dead letter healed on redrive", "id", d.id, "redrives", d.redrives+1)
			stepped++
			continue
		}
		var next *time.Time
		redrives := d.redrives
		if at, pending := submissionRetryAt(cause); pending && !IsPersistent(cause) {
			next = &at
			c.log.InfoContext(ctx, "dead letter waiting for effect submission lease", "id", d.id, "until", at)
		} else {
			redrives++
			next = c.nextRedrive(redrives, cause)
			c.log.WarnContext(ctx, "dead letter redrive failed", "id", d.id, "redrives", redrives, "error", cause)
		}
		failure, err := workflowFailureJSON(keptFailure(cause))
		if err != nil {
			return stepped, err
		}
		// One that is gone is not found. One that was put on hold is off the ladder already (holdLetter), and stays so.
		steps := func(text string, failure []byte) (CommandTag, error) {
			return c.db.Exec(ctx, `
				UPDATE loom_dead_letters SET redrives=$3, error=$4, redrive_at=$5, workflow_failure=$8
				WHERE service=$1 AND id=$2 AND redrives=$6 AND (redrive_at=$7 OR redrive_at IS NULL AND $5::timestamptz IS NULL) AND redrive_claim IS NULL`,
				c.reg.Service, d.id, redrives, text, next, d.redrives, d.at, failure)
		}
		tag, err := steps(keptText(cause), failure)
		if refusedValue(err) != "" { // PostgreSQL holds no zero byte, and no text that is not UTF-8. The step is taken all the same
			tag, err = steps(strings.ToValidUTF8(strings.ReplaceAll(keptText(cause), "\x00", ""), "\uFFFD"), nil)
		}
		if err != nil {
			return stepped, err
		}
		stepped += int(tag.RowsAffected())
	}
	return stepped, nil
}

// notifyDeadLetters calls OnDeadLetter once for each letter off the ladder.
func (c *Client) notifyDeadLetters(ctx context.Context) error {
	_, err := c.tellDeadLetters(ctx)
	return err
}

// tellDeadLetters is notifyDeadLetters, and answers how many letters it has dealt with. It
// takes a page of them. There may be more unless it answers none.
func (c *Client) tellDeadLetters(ctx context.Context) (int, error) {
	if c.onDeadLetter == nil {
		return 0, nil
	}
	rows, err := c.db.Query(ctx, `
		UPDATE loom_dead_letters SET notified_at=now()
		WHERE id IN (
			SELECT id FROM loom_dead_letters
			WHERE service=$1 AND redrive_at IS NULL AND notified_at IS NULL
			ORDER BY id LIMIT 100
			FOR UPDATE SKIP LOCKED)
		RETURNING id, runner, envelope, error, attempts, redrives, parked_at, workflow_failure, trace`, c.reg.Service)
	if err != nil {
		return 0, err
	}
	type parked struct {
		DeadLetter
		trace *string
	}
	letters, err := collectRows(rows, func(r ScanRow) (parked, error) {
		var d parked
		var failure []byte
		err := r.Scan(&d.ID, &d.Runner, stored(&d.Envelope), &d.Error, &d.Attempts, &d.Redrives, &d.ParkedAt, &failure, &d.trace)
		if err == nil && len(failure) > 0 {
			err = json.Unmarshal(failure, &d.Failure)
		}
		return d, err
	})
	if err != nil {
		return 0, err
	}
	for _, d := range letters {
		// the hooks before this one may have taken long enough for it to be
		// dismissed or redriven meanwhile
		var open bool
		if err := c.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM loom_dead_letters WHERE service=$1 AND id=$2)`,
			c.reg.Service, d.ID).Scan(&open); err == nil && !open {
			continue
		}
		ctx := withStoredTrace(ctx, d.trace)
		c.callHook(ctx, "OnDeadLetter", func() { c.onDeadLetter(ctx, d.DeadLetter) })
	}
	return len(letters), nil
}

// checkLag measures each checkpointed runner: its lag is how long ago the
// oldest event it subscribes to and has not handled was appended (zero
// when it has handled all of them). Past the threshold OnRunnerLag is
// called once; under it again, the runner has recovered and may be
// reported again.
func (c *Client) checkLag(ctx context.Context) error {
	if c.onRunnerLag == nil {
		return nil
	}
	var runners []watchedRunner
	for _, p := range c.reg.Projections {
		runners = append(runners, watchedRunner{"projection:" + p.Name, p.Events})
	}
	for _, p := range c.reg.Processes {
		// foreign events come off the bus and have no checkpoint
		if local, _ := c.splitSubscriptions(p); len(local) > 0 {
			runners = append(runners, watchedRunner{"process:" + p.Name, local})
		}
	}
	for _, w := range runners {
		lag, err := c.readLag(ctx, c.db, w)
		if errors.Is(err, pgx.ErrNoRows) {
			continue // never stepped: nothing to be behind on yet
		}
		if err != nil {
			return err
		}
		if lag.Behind <= c.lagThreshold {
			c.lagWaits.Delete(w.runner)
			if lag.notified {
				c.log.InfoContext(ctx, "runner caught up", "runner", w.runner)
				if _, err := c.db.Exec(ctx, `
					UPDATE loom_checkpoints SET lag_notified_at=NULL WHERE service=$1 AND runner=$2`,
					c.reg.Service, w.runner); err != nil {
					return err
				}
			}
			continue
		}
		if lag.notified {
			continue
		}
		lag, claimed, err := c.claimLag(ctx, w, lag)
		if err != nil {
			return err
		}
		if claimed {
			ctx, end := c.lagContext(ctx, lag)
			c.log.WarnContext(ctx, "runner behind", "runner", w.runner, "behind", lag.Behind.String(), "seq", lag.Seq)
			c.callHook(ctx, "OnRunnerLag", func() { c.onRunnerLag(ctx, lag.RunnerLag) })
			end(nil)
		}
	}
	return nil
}

// watchedRunner is a checkpointed runner and the events it subscribes to.
type watchedRunner struct {
	runner string
	events []string
}

// measuredLag is a runner's lag and what is known of the step at lag.Seq.
type measuredLag struct {
	RunnerLag
	notified bool
	known    bool    // a step is known to stand at Seq, or to have stalled there
	working  any     // its trace.SpanContext, of a step on this instance
	step     *string // its span as the row keeps it; nil when it had none
}

// readLag measures a runner; ErrNoRows when it has no checkpoint.
func (c *Client) readLag(ctx context.Context, q querier, w watchedRunner) (lag measuredLag, err error) {
	lag.Runner = w.runner
	var stepSeq int64
	err = q.QueryRow(ctx, `
		SELECT global_seq, lag_notified_at IS NOT NULL, step_trace, step_seq FROM loom_checkpoints
		WHERE service=$1 AND runner=$2`, c.reg.Service, w.runner).Scan(&lag.Checkpoint, &lag.notified, &lag.step, &stepSeq)
	if err != nil {
		return lag, err
	}
	var at time.Time
	in, eventsArg := c.typeIn("type", 3, w.events)
	err = q.QueryRow(ctx, `
		SELECT global_seq, at FROM loom_events
		WHERE service=$1 AND global_seq > $2 AND `+in+`
		ORDER BY global_seq LIMIT 1`, c.reg.Service, lag.Checkpoint, eventsArg).Scan(&lag.Seq, &at)
	if errors.Is(err, pgx.ErrNoRows) {
		return lag, nil // it has handled them all
	}
	if err != nil {
		return lag, err
	}
	lag.Behind = c.workflowNow().Sub(at)
	if stepSeq != lag.Seq {
		lag.step = nil
	}
	lag.working, lag.known = c.atWork.Load(eventAt{lag.Runner, lag.Seq})
	lag.known = lag.known || stepSeq == lag.Seq
	return lag, nil
}

// claimLag claims the report of a runner that is behind: in the store, so a
// hand-over between leaders reports once.
//
// A projection may be at work on another instance, in a step that has not
// noted its span yet (Client.folding). So with no step known, the claim is
// made under the lock every step holds: with it no step is at work, and the
// lag is measured again, as one may just have ended. Without it one is, and
// the report waits for a later sweep to find its note.
func (c *Client) claimLag(ctx context.Context, w watchedRunner, lag measuredLag) (measuredLag, bool, error) {
	claim := func(q executor) (bool, error) {
		tag, err := q.Exec(ctx, `
			UPDATE loom_checkpoints SET lag_notified_at=now()
			WHERE service=$1 AND runner=$2 AND lag_notified_at IS NULL`, c.reg.Service, w.runner)
		return err == nil && tag.RowsAffected() == 1, err
	}
	if lag.known || !strings.HasPrefix(w.runner, "projection:") {
		claimed, err := claim(c.db)
		if !lag.known { // a process, which may have come to the event since
			lag.working, _ = c.atWork.Load(eventAt{lag.Runner, lag.Seq})
		}
		c.lagWaits.Delete(w.runner)
		return lag, claimed, err
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return lag, false, err
	}
	defer tx.Rollback(ctx)
	if c.pool != nil {
		// longer than a step goes without a note
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '200ms'`); err != nil {
			return lag, false, err
		}
	}
	_, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('loom_' || $1 || '_' || $2))`, c.reg.Service, w.runner)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
		tx.Rollback(ctx)
		since, _ := c.lagWaits.LoadOrStore(w.runner, time.Now())
		if time.Since(since.(time.Time)) < lagWait {
			return lag, false, nil
		}
		claimed, err := claim(c.db)
		c.lagWaits.Delete(w.runner)
		return lag, claimed, err
	}
	if err != nil {
		return lag, false, err
	}
	c.lagWaits.Delete(w.runner)
	lag, err = c.readLag(ctx, tx, w)
	if err != nil || lag.notified || lag.Behind <= c.lagThreshold {
		return lag, false, err
	}
	claimed, err := claim(tx)
	if err != nil {
		return lag, false, err
	}
	return lag, claimed, tx.Commit(ctx)
}

// lagWait is how long a report waits for the note of a step at work before it
// is made without: an instance of an older build writes none.
const lagWait = 10 * time.Second

// lagContext carries the span that holds a runner up at lag.Seq: of the step
// at work on it on this instance, or the one a projection's row keeps, of a
// step that runs elsewhere or stalled there. With neither, the lag check is an
// operation of its own.
func (c *Client) lagContext(ctx context.Context, lag measuredLag) (context.Context, func(error)) {
	if sc, ok := lag.working.(trace.SpanContext); ok {
		return trace.ContextWithSpanContext(ctx, sc), func(error) {}
	}
	if lag.step != nil {
		return withStoredTrace(ctx, lag.step), func(error) {}
	}
	return c.tel.span(ctx, "loom.runner.lag",
		attribute.String("loom.runner", lag.Runner), attribute.Int64("loom.global_seq", lag.Seq))
}

// markInDoubt records that a reaction found the effect in doubt, for
// notifyInDoubt. Once the row settles or is re-claimed the mark clears.
func (c *Client) markInDoubt(ctx context.Context, scope, key string) {
	if c.onEffectInDoubt == nil {
		return
	}
	if _, err := c.db.Exec(ctx, `
		UPDATE loom_effects SET in_doubt_at=now(), trace=coalesce(trace, $4)
		WHERE service=$1 AND scope=$2 AND key=$3 AND status='running' AND in_doubt_at IS NULL`,
		c.reg.Service, scope, key, storedTrace(ctx)); err != nil {
		c.log.ErrorContext(ctx, "marking effect in doubt", "scope", scope, "key", key, "error", err)
	}
}

// notifyInDoubt calls OnEffectInDoubt once for each effect still in doubt.
func (c *Client) notifyInDoubt(ctx context.Context) error {
	_, err := c.tellInDoubt(ctx)
	return err
}

// tellInDoubt is notifyInDoubt, and answers how many effects it has told of, as tellDeadLetters does.
func (c *Client) tellInDoubt(ctx context.Context) (int, error) {
	if c.onEffectInDoubt == nil {
		return 0, nil
	}
	rows, err := c.db.Query(ctx, `
		UPDATE loom_effects SET doubt_notified_at=now()
		WHERE service=$1 AND (scope, key) IN (
			SELECT scope, key FROM loom_effects
			WHERE service=$1 AND status='running' AND in_doubt_at IS NOT NULL AND doubt_notified_at IS NULL
			LIMIT 100
			FOR UPDATE SKIP LOCKED)
		RETURNING scope, key, status, result, error, attempts, started_at, settled_at, COALESCE(provider_key,''), in_doubt_at, trace`, c.reg.Service)
	if err != nil {
		return 0, err
	}
	type doubt struct {
		EffectRecord
		trace *string
	}
	effects, err := collectRows(rows, func(r ScanRow) (d doubt, err error) {
		d.EffectRecord, err = scanEffectRecordWith(r, &d.trace)
		return d, err
	})
	if err != nil {
		return 0, err
	}
	for _, e := range effects {
		ctx := withStoredTrace(ctx, e.trace)
		c.callHook(ctx, "OnEffectInDoubt", func() { c.onEffectInDoubt(ctx, e.EffectRecord) })
	}
	return len(effects), nil
}
