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

// projectionStep folds one batch into the read model. Entity writes and the
// checkpoint advance share a transaction guarded by the runner's advisory
// lock — exactly-once effects on read models, and rebuild is just a
// checkpoint reset.
//
// The step works from the position it holds in memory (runner_checkpoint.go):
// a batch the projection folds nothing of is passed without a
// transaction, and written at most every Config.CheckpointEvery; a batch
// it folds commits only with a checkpoint write conditional on the row
// still holding what the runner last wrote or read, so a fold from a
// position somebody else moved rolls back and the runner reads the row
// again. An idle step is free, or one statement when the row is due a
// look (probeCheckpoint).
//
// An event the projection cannot decode, fold, or write halts it rather
// than being skipped (folding past it would leave the read model wrong
// in ways no later event repairs): the events before it commit, the
// checkpoint stops just short of it, and the row records the stall —
// see haltProjection. The step's stallError backs the runner off, and
// the next step that gets past the event clears the stall.
func (c *Client) projectionStep(p *ProjectionDef, pos *runnerPos) func(ctx context.Context) (int, error) {
	runner := "projection:" + p.Name
	return func(ctx context.Context) (n int, retErr error) {
		// a superseded build leaves the fold to the newest: it would
		// step over events only the newer build's projection folds, and
		// move the checkpoint past them for good
		pos.mu.Lock()
		defer pos.mu.Unlock()
		if !c.newest() {
			pos.forget()
			return 0, nil
		}
		pos.begin()
		if ok, err := c.lookCheckpoint(ctx, pos, true); !ok || err != nil {
			return 0, err
		}
		events, covered := c.fan.tail(pos.seq, logBatch)
		if covered && len(events) == 0 {
			return 0, c.idle(ctx, pos)
		}
		if covered && !anySubscribed(events, p.Events) {
			// nothing here to fold: pass it in memory (runner_checkpoint.go)
			last := events[len(events)-1].GlobalSeq
			if len(events) == logBatch {
				// the batch ended inside a run of events this projection
				// does not fold: pass the rest of the run too (skip.go)
				var err error
				if last, err = c.ignoredAhead(ctx, c.db, last, p.Events); err != nil {
					pos.forget()
					return 0, err
				}
			}
			if _, err := c.passed(ctx, pos, last); err != nil {
				return 0, err
			}
			return len(events), nil
		}

		tx, err := c.db.Begin(ctx)
		if err != nil {
			return 0, err
		}
		defer tx.Rollback(ctx)
		locked, err := c.tryRunnerLock(ctx, tx, runner)
		if err != nil || !locked {
			return 0, err
		}
		from := pos.seq
		events, err = c.readEvents(ctx, tx, from, logBatch)
		if err != nil {
			pos.forget()
			return 0, err
		}
		if len(events) == 0 {
			return 0, nil
		}
		// span only when there is work: an idle poll is not a trace
		ctx, end := c.tel.span(ctx, "loom.projection.step",
			attribute.String("loom.runner", runner), attribute.Int("loom.events", len(events)))
		start := nowUTC()
		defer func() {
			end(retErr)
			c.tel.step(ctx, runner, len(events), start, retErr)
		}()
		defer c.folding(ctx, runner, events[ignoredRun(events, p.Events):])()

		if i, err := c.foldEvents(ctx, tx, p, events); err != nil {
			// the failed statement may have aborted the transaction:
			// start clean and commit only the events before the failure
			tx.Rollback(ctx)
			pos.forget()
			if err == errKeyReplaced {
				// not the event's fault: read it again with the key there is
				c.clearKeyCache()
				c.fan.flush()
				return 1, nil
			}
			return 0, c.haltProjection(ctx, p, from, pos.persisted, events[:i], events[i], err)
		}

		last := events[len(events)-1].GlobalSeq
		if len(events) == logBatch && !contains(p.Events, events[len(events)-1].Type) {
			// the batch ended inside a run of events this projection does
			// not fold: pass the rest of the run in this step (skip.go)
			if last, err = c.ignoredAhead(ctx, tx, last, p.Events); err != nil {
				pos.forget()
				return 0, err
			}
		}
		moved, err := passCheckpoint(ctx, tx, c.reg.Service, runner, pos.persisted, last)
		if err != nil || !moved {
			// the row moved under this step (a rebuild, a skip, another
			// instance): the folds roll back, and the next step reads
			// the row and goes on from there
			pos.forget()
			if err != nil {
				return 0, err
			}
			return 1, nil
		}
		if err := tx.Commit(ctx); err != nil {
			pos.forget()
			return 0, err
		}
		pos.wrote(last)
		return len(events), nil
	}
}

// folding notes ctx's span as the one of the step that stands at the first of
// events, for OnRunnerLag, until ended is called. The watchdog may run on
// another instance, and have the hook where this one has none, so a step that
// takes longer than stepNoteAfter always writes the note on its checkpoint row
// as well, beside its own transaction; until then its lock tells the watchdog
// to wait for it (Client.claimLag).
func (c *Client) folding(ctx context.Context, runner string, events []*Event) (ended func()) {
	if len(events) == 0 {
		return func() {}
	}
	first := events[0]
	finished := c.handling(ctx, runner, first.GlobalSeq)
	step := storedTrace(ctx)
	if c.pool == nil { // a SQLite store has one instance
		return func() { finished(true) }
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for wait := stepNoteAfter; ; wait = time.Second {
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
			_, err := c.db.Exec(ctx, `
				UPDATE loom_checkpoints SET step_trace=$3, step_seq=$4
				WHERE service=$1 AND runner=$2 AND global_seq < $4`,
				c.reg.Service, runner, step, first.GlobalSeq)
			if err == nil || ctx.Err() != nil {
				return
			}
			c.log.WarnContext(ctx, "noting a projection step", "runner", runner, "error", err)
		}
	}()
	return func() {
		cancel()
		<-done
		finished(true)
	}
}

// stepNoteAfter is how long a step folds before it notes itself in the store:
// short steps pay nothing for it.
const stepNoteAfter = 100 * time.Millisecond

// anySubscribed reports whether any of events is of a subscribed type.
func anySubscribed(events []*Event, subscribed []string) bool {
	return ignoredRun(events, subscribed) < len(events)
}

func (c *Client) tryRunnerLock(ctx context.Context, tx Tx, runner string) (bool, error) {
	var locked bool
	err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtext('loom_' || $1 || '_' || $2))`, c.reg.Service, runner).Scan(&locked)
	return locked, err
}

// haltProjection stalls a projection on the event it cannot get past. In
// a fresh transaction (the step's own may be aborted) it refolds the
// events before the failing one, checkpoints just short of it, and
// records the stall on the checkpoint row: failing_seq, attempts (reset
// when a different event fails), last_error, and stalled_since, set on
// the first failure only, and step_trace, the span of the last. The
// refold is the cost of a failure, not of every step: the happy path pays
// no savepoint per event.
//
// from is where the step read from, persisted what the runner last knew
// the row to hold: the stall is recorded only while the row still holds
// it.
func (c *Client) haltProjection(ctx context.Context, p *ProjectionDef, from, persisted int64, before []*Event, failing *Event, cause error) error {
	runner := "projection:" + p.Name
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return errors.Join(cause, err)
	}
	defer tx.Rollback(ctx)
	locked, err := c.tryRunnerLock(ctx, tx, runner)
	if err != nil {
		return errors.Join(cause, err)
	}
	if !locked {
		return cause // another instance took the step; it records its own
	}
	if seq, _, err := checkpointRow(ctx, tx, c.reg.Service, runner); err != nil {
		return errors.Join(cause, err)
	} else if seq != persisted {
		return cause // moved under us (rebuild, skip): the next step decides
	}
	seq := from
	if len(before) > 0 {
		if _, err := c.foldEvents(ctx, tx, p, before); err != nil {
			return err // a prefix that folded a moment ago doesn't now: retry
		}
		seq = before[len(before)-1].GlobalSeq
	}
	var attempts int
	err = tx.QueryRow(ctx, `
		INSERT INTO loom_checkpoints AS c (service, runner, global_seq, failing_seq, attempts, last_error, stalled_since, step_trace, step_seq, updated_at)
		VALUES ($1,$2,$3,$4,1,$5, now(), $6, $4, now())
		ON CONFLICT (service, runner) DO UPDATE SET
			global_seq    = EXCLUDED.global_seq,
			attempts      = CASE WHEN c.failing_seq = EXCLUDED.failing_seq THEN c.attempts + 1 ELSE 1 END,
			failing_seq   = EXCLUDED.failing_seq,
			last_error    = EXCLUDED.last_error,
			stalled_since = coalesce(c.stalled_since, now()),
			step_trace    = EXCLUDED.step_trace,
			step_seq      = EXCLUDED.step_seq,
			updated_at    = now()
		RETURNING attempts`,
		c.reg.Service, runner, seq, failing.GlobalSeq, keptText(c.hideEvent(failing, cause)), storedTrace(ctx)).Scan(&attempts)
	if err != nil {
		return errors.Join(cause, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return errors.Join(cause, err)
	}
	return &stallError{runner: runner, seq: failing.GlobalSeq, attempts: attempts, err: cause}
}

// Rebuild resets a projection: checkpoint to zero and its read model
// emptied. The runner refolds the full log on its next pass.
// The read model is emptied with DELETE … WHERE service, never truncated or
// dropped: the table and its indexes — including a @table's declared ones
// (TableDef.Indexes), built CONCURRENTLY by Migrate — survive the rebuild,
// and other services sharing the table keep their rows.
func (c *Client) Rebuild(ctx context.Context, projection string) error {
	ctx, leave, err := c.enter(ctx, "rebuild")
	if err != nil {
		return err
	}
	defer leave()
	var def *ProjectionDef
	for _, p := range c.reg.Projections {
		if p.Name == projection {
			def = p
		}
	}
	if def == nil {
		return fmt.Errorf("loom: unknown projection %s", projection)
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if table := c.tables[def.Entity]; table != nil {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE service=$1`, table.def.Name), c.reg.Service); err != nil {
			return err
		}
	} else if _, err := tx.Exec(ctx, `DELETE FROM loom_entities WHERE service=$1 AND entity_type=$2`, c.reg.Service, def.Entity); err != nil {
		return err
	}
	if err := c.invalidateProjectionPages(ctx, tx, projection); err != nil {
		return err
	}
	if err := saveCheckpoint(ctx, tx, c.reg.Service, "projection:"+projection, 0); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	// the rebuilt projection re-reads from seq 0 (post-shred rebuilds
	// must not fold pre-shred buffered plaintext); wake everyone — only
	// the runner whose checkpoint moved has work
	c.fan.flush()
	c.fan.wakeAll()
	c.fan.kickRunner("projection:" + projection) // out of any stall backoff
	return nil
}

// ErrNotStalled is returned by SkipStalled for a projection that is not
// halted on an event.
var ErrNotStalled = errors.New("loom: projection is not stalled")

// SkipStalled moves a stalled projection past the event it halted on:
// the event is parked to loom_dead_letters (with the stall's error and
// attempts), the checkpoint advances to its seq, and the stall clears —
// one transaction, under the runner's advisory lock, so it never races a
// step. The read model never sees the skipped event; a parked
// projection event has no redrive — fix the fold and Rebuild instead.
// runner is the projection's name, with or without the "projection:"
// prefix. Returns the skipped event's global_seq.
func (c *Client) SkipStalled(ctx context.Context, runner string) (int64, error) {
	ctx, leave, err := c.enter(ctx, "skip stalled")
	if err != nil {
		return 0, err
	}
	defer leave()
	name := strings.TrimPrefix(runner, "projection:")
	var def *ProjectionDef
	for _, p := range c.reg.Projections {
		if p.Name == name {
			def = p
		}
	}
	if def == nil {
		return 0, fmt.Errorf("loom: unknown projection %s", runner)
	}
	runner = "projection:" + name

	tx, err := c.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	// wait out an in-flight step rather than failing beside it
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('loom_' || $1 || '_' || $2))`, c.reg.Service, runner); err != nil {
		return 0, err
	}
	var failingSeq int64
	var attempts int
	var lastError string
	var stall *string
	err = tx.QueryRow(ctx, `
		SELECT failing_seq, attempts, last_error, CASE WHEN step_seq = failing_seq THEN step_trace END FROM loom_checkpoints
		WHERE service=$1 AND runner=$2`,
		c.reg.Service, runner).Scan(&failingSeq, &attempts, &lastError, &stall)
	if errors.Is(err, ErrNoRows) || (err == nil && failingSeq == 0) {
		return 0, fmt.Errorf("%w: %s", ErrNotStalled, runner)
	}
	if err != nil {
		return 0, err
	}

	evts, err := c.readLogFor(ctx, tx, failingSeq-1, 1)
	if err != nil {
		return 0, err
	}
	if len(evts) == 0 || evts[0].GlobalSeq != failingSeq {
		return 0, fmt.Errorf("loom: %s stalled at seq %d, which is not in the log", runner, failingSeq)
	}
	evt, err := c.decodeEvent(ctx, evts[0])
	if err != nil { // undecodable is one way to stall: park the raw payload
		raw := *evts[0]
		raw.Data = json.RawMessage(raw.raw)
		evt = &raw
	}
	known, _, _, err := c.loggedValues(ctx, tx, failingSeq, evt.Type, evt.AggregateID)
	if err != nil {
		return 0, err
	}
	lastError, _ = storedTexts(lastError, nil, known != nil, known)
	if err := c.parkOn(withStoredTrace(ctx, stall), tx, runner, evt, errors.New(lastError), attempts, 0); err != nil {
		return 0, err
	}
	if err := saveCheckpoint(ctx, tx, c.reg.Service, runner, failingSeq); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	c.fan.kickRunner(runner)
	return failingSeq, nil
}
