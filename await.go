package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Read models are async: a request that dispatches and then reads a
// projection in the same breath — a sign-in that grants and then mints
// the token — races the runner, and usually wins by milliseconds. Head
// and AwaitProjection make that read-your-writes explicit: take the
// log head after the dispatch, wait for the projection's checkpoint to
// reach it (bound the wait with the ctx), then read.

// Head is the service's log head: the global sequence of its latest
// event, taken after a Dispatch so the caller knows what to wait for.
func (c *Client) Head(ctx context.Context) (int64, error) {
	return c.maxLogSeq(ctx)
}

// AwaitProjection returns once the named projection's checkpoint has
// reached seq — its rows reflect every event up to there — or when ctx
// ends. The runner may be on another instance; the checkpoint is polled
// with a short back-off, since checkpoint advances are not notified.
//
// Reached counts only the events the projection folds: a checkpoint
// short of seq with none of them between it and seq has folded all
// there is. A runner writes the position it reached by passing events
// it does not fold at most every Config.CheckpointEvery (runner_checkpoint.go),
// so a wait on the checkpoint alone would pay up to that bound whenever
// the head was somebody else's event.
func (c *Client) AwaitProjection(ctx context.Context, projection string, seq int64) error {
	runner := "projection:" + projection
	var folds []string
	for _, p := range c.reg.Projections {
		if p.Name == projection {
			folds = p.Events
		}
	}
	wait := 5 * time.Millisecond
	for {
		var reached bool
		var err error
		if folds == nil {
			var cur int64
			cur, err = c.readCheckpoint(ctx, runner)
			reached = cur >= seq
		} else {
			reached, err = c.foldedThrough(ctx, runner, folds, seq)
		}
		if err != nil {
			return err
		}
		if reached {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		if wait < 100*time.Millisecond {
			wait *= 2
		}
	}
}

// foldedThrough reports whether a runner's checkpoint is at seq or past
// it, or short of it by events none of which are of the types it folds
// with seq already in the log (a sequence past the head is reached only
// by the checkpoint). A runner with no row has folded nothing.
//
// (service, runner) is the checkpoint key, so there is at most one row:
// an EXISTS over it, which both stores speak, rather than an aggregate.
func (c *Client) foldedThrough(ctx context.Context, runner string, folds []string, seq int64) (bool, error) {
	in, foldsArg := c.typeIn("e.type", 4, folds)
	var reached bool
	err := c.db.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM loom_checkpoints c
			WHERE c.service=$1 AND c.runner=$2 AND (c.global_seq >= $3 OR (
				$3 <= (SELECT coalesce(max(e.global_seq), 0) FROM loom_events e WHERE e.service=$1)
				AND NOT EXISTS (
					SELECT 1 FROM loom_events e
					WHERE e.service=$1 AND e.global_seq > c.global_seq AND e.global_seq <= $3
						AND `+in+`))))`,
		c.reg.Service, runner, seq, foldsArg).Scan(&reached)
	return reached, err
}

// typeIn is the predicate "col is one of types", with the parameter $n
// it binds, in the store's dialect: a text[] for Postgres' = ANY, a JSON
// array read through json_each for SQLite, which has no arrays to bind.
func (c *Client) typeIn(col string, n int, types []string) (string, any) {
	if types == nil {
		types = []string{}
	}
	if c.pool == nil {
		return fmt.Sprintf("%s IN (SELECT value FROM json_each($%d))", col, n), jsonStrings(types)
	}
	return fmt.Sprintf("%s = ANY($%d::text[])", col, n), types
}

// jsonStrings encodes strings as a JSON array (a []string cannot fail to
// marshal).
func jsonStrings(s []string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// RunnersBehind names the runners whose checkpoint row is short of seq
// by an event they apply: the projections and local-event processes of
// this client's registry with an event of a type they subscribe to past
// their row and at or before seq. A runner's row trails what it has got
// through by up to Config.CheckpointEvery over events it does not
// subscribe to (runner_checkpoint_flush.go), so "every row at the head" is not how
// to tell that every runner has caught up; an empty answer is. A row of
// a runner this registry does not declare is named whenever it is short
// of seq, since what it subscribes to is not known here; a runner with
// no row is not named.
func (c *Client) RunnersBehind(ctx context.Context, seq int64) ([]string, error) {
	var runners, types []string
	add := func(runner string, events []string) {
		// event types are identifiers: a comma never appears in one
		runners, types = append(runners, runner), append(types, strings.Join(events, ","))
	}
	for _, p := range c.reg.Projections {
		add("projection:"+p.Name, p.Events)
	}
	for _, p := range c.reg.Processes {
		if local, _ := c.splitSubscriptions(p); len(local) > 0 {
			add("process:"+p.Name, local)
		}
	}
	if runners == nil {
		runners, types = []string{}, []string{}
	}
	sql := `
		WITH s AS (SELECT * FROM unnest($2::text[], $3::text[]) AS s(runner, types))
		SELECT c.runner FROM loom_checkpoints c LEFT JOIN s ON s.runner = c.runner
		WHERE c.service = $1 AND c.global_seq < $4
			AND (s.runner IS NULL OR EXISTS (
				SELECT 1 FROM loom_events e
				WHERE e.service = $1 AND e.global_seq > c.global_seq AND e.global_seq <= $4
					AND e.type = ANY(string_to_array(s.types, ','))))
		ORDER BY c.runner`
	var runnersArg, typesArg any = runners, types
	if c.pool == nil {
		// SQLite has no arrays: the two lists go over as JSON arrays,
		// zipped by position, and a runner's types are matched as a
		// ','-delimited list (event types never hold a comma)
		sql = `
		WITH s AS (SELECT r.value AS runner, t.value AS types
			FROM json_each($2) r JOIN json_each($3) t ON t.key = r.key)
		SELECT c.runner FROM loom_checkpoints c LEFT JOIN s ON s.runner = c.runner
		WHERE c.service = $1 AND c.global_seq < $4
			AND (s.runner IS NULL OR EXISTS (
				SELECT 1 FROM loom_events e
				WHERE e.service = $1 AND e.global_seq > c.global_seq AND e.global_seq <= $4
					AND instr(',' || s.types || ',', ',' || e.type || ',') > 0))
		ORDER BY c.runner`
		runnersArg, typesArg = jsonStrings(runners), jsonStrings(types)
	}
	rows, err := c.db.Query(ctx, sql, c.reg.Service, runnersArg, typesArg, seq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var behind []string
	for rows.Next() {
		var runner string
		if err := rows.Scan(&runner); err != nil {
			return nil, err
		}
		behind = append(behind, runner)
	}
	return behind, rows.Err()
}
