package loom

import (
	"context"
	"errors"
)

// seedProcessCheckpoint fixes a brand-new process's start position
// before its runner can take a step. Without a checkpoint row a process
// reads from sequence 0 — it would react to the service's entire
// history on its first run, which is how a newly deployed process ends
// up re-notifying every member it ever had. The default (@from(head),
// and what an unset From means) seeds the row at the current head, so
// the process reacts to what happens after it exists. @from(origin) is
// the explicit opt-in to replay everything, and a process that has
// checkpointed before — a redeploy, another instance that started
// first — keeps the row it has: the insert never overwrites.
func (c *Client) seedProcessCheckpoint(ctx context.Context, p *ReactorDef, head int64) error {
	if p.From == FromOrigin || head == 0 {
		return nil
	}
	_, err := c.db.Exec(ctx, `
		INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at)
		VALUES ($1,$2,$3, now())
		ON CONFLICT (service, runner) DO NOTHING`,
		c.reg.Service, "process:"+p.Name, head)
	return err
}

func (c *Client) readCheckpoint(ctx context.Context, runner string) (int64, error) {
	return checkpoint(ctx, c.db, c.reg.Service, runner)
}

func checkpoint(ctx context.Context, q querier, service, runner string) (int64, error) {
	seq, _, err := checkpointRow(ctx, q, service, runner)
	return seq, err
}

// checkpointRow reads a runner's checkpoint and whether its row exists.
func checkpointRow(ctx context.Context, q querier, service, runner string) (int64, bool, error) {
	var seq int64
	err := q.QueryRow(ctx, `
		SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner=$2`,
		service, runner).Scan(&seq)
	if errors.Is(err, ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return seq, true, nil
}

// saveCheckpoint advances (or resets) a runner's checkpoint. Any write
// through here means the runner got past where it was, so it clears a
// projection's stall.
func saveCheckpoint(ctx context.Context, q executor, service, runner string, seq int64) error {
	_, err := q.Exec(ctx, `
		INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at)
		VALUES ($1,$2,$3, now())
		ON CONFLICT (service, runner) DO UPDATE SET global_seq = EXCLUDED.global_seq, updated_at = now(),
			failing_seq = 0, attempts = 0, last_error = '', stalled_since = NULL,
			step_trace = NULL, step_seq = 0`,
		service, runner, seq)
	return err
}

// probeCheckpointSQL is probeCheckpoint's statement: $1 service, $2
// runner, $3 the position held in memory, $4 the row as the runner last
// knew it (-1: none), $5 whether to try the step lock.
//
// Whether an event lies past the position is the first such event's
// sequence, read in global_seq order with LIMIT 1, not an EXISTS. The
// position comes from the row, so it is an InitPlan the planner cannot
// see: it guesses a third of the service's events lie past it, and for
// an EXISTS (which Postgres plans to stop at the first row, and from
// which it strips any ORDER BY or LIMIT) a sequential scan that expects
// a match within a few pages costs less than an index descent. For a
// runner that is caught up nothing matches, and that scan reads the
// whole of loom_events: v0.132.0 did that on every look, 3.6 GB a time
// in runsheet's log. Asking for the first event in order makes the
// (service, global_seq) index the only cheap plan whatever the guess,
// and it answers from one index page. TestCheckpointProbeUsesTheIndex
// holds it there on a seeded log.
const probeCheckpointSQL = `
		WITH c AS (SELECT global_seq FROM loom_checkpoints WHERE service=$1 AND runner=$2)
		SELECT
			CASE WHEN $5::bool THEN pg_try_advisory_xact_lock(hashtext('loom_' || $1 || '_' || $2)) ELSE true END,
			(SELECT global_seq FROM c),
			(SELECT e.global_seq FROM loom_events e WHERE e.service=$1 AND e.global_seq > (
				CASE WHEN coalesce((SELECT global_seq FROM c), 0) = $4::bigint THEN $3::bigint
				ELSE coalesce((SELECT global_seq FROM c), 0) END)
			ORDER BY e.global_seq LIMIT 1) IS NOT NULL`

// probeCheckpoint is a runner's look at the store, in one statement and
// so with no transaction: whether its step lock is free (lock: a
// projection's; a process is elected by the lease instead), its row, and
// whether any event of the service lies past where it is. Where it is
// counts from the position held in memory while the row is still what
// the runner knew, else from the row.
//
// The transaction-scoped lock is taken and let go within the statement:
// false says another step (another instance's, or a Reset or SkipStalled
// in flight) holds it now, and the runner leaves the look to it.
func (c *Client) probeCheckpoint(ctx context.Context, q querier, pos *runnerPos, lock bool) (locked bool, seq int64, exists, more bool, err error) {
	knew := int64(-1) // a runner that knew no row counts from the row
	if pos.known {
		knew = pos.persisted
	}
	var row *int64
	err = q.QueryRow(ctx, probeCheckpointSQL,
		c.reg.Service, pos.runner, pos.seq, knew, lock).Scan(&locked, &row, &more)
	if err != nil {
		return false, 0, false, false, err
	}
	if row != nil {
		// one at 0 only says that a leader has come to the first event (touchCheckpoint)
		seq, exists = *row, *row > 0
	}
	return locked, seq, exists, more, nil
}
