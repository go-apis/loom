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
			failing_seq = 0, attempts = 0, last_error = '', stalled_since = NULL`,
		service, runner, seq)
	return err
}
