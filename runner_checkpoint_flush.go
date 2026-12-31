package loom

import (
	"context"
	"slices"
	"time"
)

// runCheckpointFlusher flushes every CheckpointEvery until ctx ends. It also
// carries the question whether the service has resources by now
// (resource_late.go), because every started client has this goroutine.
func (c *Client) runCheckpointFlusher(ctx context.Context) {
	t := time.NewTicker(c.checkpointEvery)
	defer t.Stop()
	failed := logLimiter{every: time.Minute}
	resources := c.newResourceQuestion(ctx)
	defer resources.stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-resources.due(ctx):
			resources.ask(ctx)
			continue
		case <-t.C:
		}
		if err := c.flushCheckpoints(ctx); err != nil && ctx.Err() == nil {
			if count, ok := failed.allow(time.Now()); ok {
				c.log.ErrorContext(ctx, "checkpoint flush failed", "error", err, "failures", count)
			}
		}
	}
}

// storedCheckpoint is a runner's row as the flusher reads it back.
type storedCheckpoint struct {
	seq     int64
	touched int64 // of a process: see Client.touchCheckpoint
}

// flushCheckpoints writes the position of every runner not in a step
// that has passed events its row does not hold yet, and reads every
// runner's row back, in one statement. Each write moves the row only
// from where the runner last left it; a row that holds something else
// (moved under the runner, here or on another instance) has the runner
// read it again on its next step.
func (c *Client) flushCheckpoints(ctx context.Context) error {
	c.posMu.Lock()
	all := slices.Clone(c.positions)
	c.posMu.Unlock()
	var (
		held       []*runnerPos
		runners    []string
		froms, tos []int64
	)
	for _, p := range all {
		if !p.mu.TryLock() {
			continue // in a step: the next flush
		}
		if !p.known {
			p.mu.Unlock()
			continue
		}
		held = append(held, p)
		if p.dirty() {
			runners = append(runners, p.runner)
			froms = append(froms, p.persisted)
			tos = append(tos, p.seq)
		}
	}
	if len(held) == 0 {
		return nil
	}
	defer func() {
		for _, p := range held {
			p.mu.Unlock()
		}
	}()
	if runners == nil {
		runners, froms, tos = []string{}, []int64{}, []int64{}
	}
	// the rows are locked in runner order before they are written, and
	// a row somebody else holds (a step's transaction on another
	// instance, an operator's hand) is skipped, not waited for: a flush
	// holds every idle runner's position while it runs, so one held row
	// must not stall them all. A skipped row is written at the next
	// flush. The outer select reads the rows as they stood before the
	// update, so a written row reads its new value from the update's own
	// answer
	var stored map[string]storedCheckpoint
	if c.pool == nil {
		var err error
		if stored, err = c.flushCheckpointsSQLite(ctx, runners, froms, tos); err != nil {
			return err
		}
	} else {
		rows, err := c.db.Query(ctx, `
			WITH v AS (
				SELECT * FROM unnest($2::text[], $3::bigint[], $4::bigint[]) AS v(runner, from_seq, to_seq)
			), l AS (
				SELECT c.runner FROM loom_checkpoints c JOIN v ON v.runner = c.runner AND c.global_seq = v.from_seq
				WHERE c.service = $1
				ORDER BY c.runner
				FOR UPDATE OF c SKIP LOCKED
			), u AS (
				UPDATE loom_checkpoints c SET global_seq = v.to_seq, updated_at = now(),
					failing_seq = CASE WHEN c.runner LIKE 'process:%' THEN `+keepsTouch("c.", "v.to_seq")+` ELSE 0 END, attempts = 0, last_error = '', stalled_since = NULL
				FROM v, l
				WHERE c.service = $1 AND c.runner = v.runner AND l.runner = v.runner AND c.global_seq = v.from_seq
				RETURNING c.runner, c.global_seq, c.failing_seq
			)
			SELECT c.runner, coalesce(u.global_seq, c.global_seq), coalesce(u.failing_seq, c.failing_seq)
			FROM loom_checkpoints c LEFT JOIN u ON u.runner = c.runner
			WHERE c.service = $1`,
			c.reg.Service, runners, froms, tos)
		if err != nil {
			return err
		}
		stored = map[string]storedCheckpoint{}
		for rows.Next() {
			var runner string
			var seq storedCheckpoint
			if err := rows.Scan(&runner, &seq.seq, &seq.touched); err != nil {
				rows.Close()
				return err
			}
			stored[runner] = seq
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}
	for _, p := range held {
		row, exists := stored[p.runner]
		seq := row.seq
		p.touched = row.touched
		switch {
		case exists && seq == p.seq:
			// written now, or already where the runner is
			p.wrote(seq)
		case exists && seq == p.persisted:
			// still what the runner knew
		case !exists && !p.exists:
		default:
			// moved under the runner: a rebuild, a skip, a rewind,
			// another instance; it reads the row again
			p.forget()
		}
	}
	return nil
}

// flushCheckpointsSQLite is flushCheckpoints' write+reread on SQLite,
// where the Postgres statement's unnest and UPDATE...FROM...RETURNING
// alias mixing have no equivalent: a single process has nothing to
// race a checkpoint write against, so a plain per-runner UPDATE
// followed by one reread is the same outcome without either.
func (c *Client) flushCheckpointsSQLite(ctx context.Context, runners []string, froms, tos []int64) (map[string]storedCheckpoint, error) {
	for i, r := range runners {
		if _, err := c.db.Exec(ctx, `
			UPDATE loom_checkpoints SET global_seq = $4, updated_at = now(),
				failing_seq = CASE WHEN runner LIKE 'process:%' THEN `+keepsTouch("", "$4")+` ELSE 0 END, attempts = 0, last_error = '', stalled_since = NULL
			WHERE service = $1 AND runner = $2 AND global_seq = $3`,
			c.reg.Service, r, froms[i], tos[i]); err != nil {
			return nil, err
		}
	}
	rows, err := c.db.Query(ctx, `SELECT runner, global_seq, failing_seq FROM loom_checkpoints WHERE service = $1`, c.reg.Service)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	stored := map[string]storedCheckpoint{}
	for rows.Next() {
		var runner string
		var seq storedCheckpoint
		if err := rows.Scan(&runner, &seq.seq, &seq.touched); err != nil {
			return nil, err
		}
		stored[runner] = seq
	}
	return stored, rows.Err()
}
