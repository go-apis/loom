package loom

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// retentionSweepEvery is how often runRetention looks for ended
// instances past Config.Retention. A single SQLite process has no
// scale to justify a shorter tick, and a longer one just leaves an
// ended instance's rows around a little longer.
const retentionSweepEvery = time.Hour

// runRetention sweeps ended @loop instances past Config.Retention until
// ctx ends. Every instance would run it (idempotent: a swept instance
// just answers no rows the next tick), but Start only starts it on
// SQLite, where one process is the whole deployment.
func (c *Client) runRetention(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := c.sweepRetention(ctx); err != nil && ctx.Err() == nil {
			c.log.ErrorContext(ctx, "retention sweep failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// sweepRetention removes every @loop instance whose look has finished
// for good (no loom_loop_due row left) and whose last event is older
// than Config.Retention: its events, snapshot, waits (loom_approvals,
// loom_agents), timers and journal (loom_effects) rows. A live or
// parked instance keeps its loom_loop_due row and is never found here.
// A zero Config.Retention is a no-op — called directly by a test, not
// just gated at Start, so it stays safe to call regardless.
func (c *Client) sweepRetention(ctx context.Context) error {
	if c.retention <= 0 {
		return nil
	}
	cutoff := nowUTC().Add(-c.retention)
	for _, agg := range c.reg.Aggregates {
		if agg.Look == nil {
			continue
		}
		ended, err := c.endedInstances(ctx, agg.Name, cutoff)
		if err != nil {
			return err
		}
		for _, in := range ended {
			if err := c.removeEndedInstance(ctx, in.aggregate, in.namespace, in.id); err != nil {
				return err
			}
		}
	}
	return nil
}

// endedInstances finds every instance of aggType with events logged but
// no loom_loop_due row left (its look is done for good — looprun.go
// deletes the row once nothing is left to act on) whose last event is
// older than cutoff.
func (c *Client) endedInstances(ctx context.Context, aggType string, cutoff time.Time) ([]loopInstance, error) {
	rows, err := c.db.Query(ctx, `
		SELECT e.namespace, e.aggregate_id
		FROM loom_events e
		WHERE e.service=$1 AND e.aggregate_type=$2
		AND NOT EXISTS (
			SELECT 1 FROM loom_loop_due d
			WHERE d.service=e.service AND d.aggregate_type=e.aggregate_type
			AND d.namespace=e.namespace AND d.aggregate_id=e.aggregate_id
		)
		GROUP BY e.namespace, e.aggregate_id
		HAVING max(e.at) < $3`,
		c.reg.Service, aggType, cutoff)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []loopInstance
	for rows.Next() {
		var in loopInstance
		in.aggregate = aggType
		if err := rows.Scan(&in.namespace, &in.id); err != nil {
			return nil, err
		}
		out = append(out, in)
	}
	return out, rows.Err()
}

// removeEndedInstance deletes one ended instance's rows across the
// store, in one transaction. The journal (loom_effects) is deleted
// first: its rows are found by joining through the instance's own
// loom_events (a journal row's scope carries the triggering event's
// global_seq, not the instance directly — effects.go's
// withEffectScope), which must still be there to find them.
func (c *Client) removeEndedInstance(ctx context.Context, aggType, namespace string, id uuid.UUID) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `
		DELETE FROM loom_effects
		WHERE service=$1 AND EXISTS (
			SELECT 1 FROM loom_events e
			WHERE e.service=$1 AND e.namespace=$2 AND e.aggregate_type=$3 AND e.aggregate_id=$4
			AND loom_effects.scope LIKE '%:' || e.global_seq::text
		)`,
		c.reg.Service, namespace, aggType, id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM loom_agents WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
		c.reg.Service, aggType, namespace, id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM loom_approvals WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
		c.reg.Service, aggType, namespace, id); err != nil {
		return err
	}
	// a timer's key has no aggregate_type column of its own — only the
	// default format timers.go's timerKey writes, command/namespace/id —
	// so a timer set with a custom WithKey key is not found here
	if _, err := tx.Exec(ctx, `
		DELETE FROM loom_timers WHERE service=$1 AND key LIKE '%/' || $2 || '/' || $3`,
		c.reg.Service, namespace, id.String()); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM loom_snapshots WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
		c.reg.Service, aggType, namespace, id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM loom_events WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
		c.reg.Service, aggType, namespace, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
