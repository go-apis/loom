package loom

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// HandoffContentionLimit caps full turns for a consecutive lock-contention
// episode. At the limit only the row lock is probed until it can be acquired.
const HandoffContentionLimit = 3

// HandoffContention describes recovery of a PostgreSQL parent/child handoff.
// Attempts saturates at HandoffContentionLimit. Deadline is when Loom will
// next try recovery. The owner can investigate the transaction holding Target.
type HandoffContention struct {
	Attempts int       `json:"attempts"`
	Target   ChildRef  `json:"target"`
	Owner    string    `json:"owner"`
	Reason   string    `json:"reason"`
	Deadline time.Time `json:"deadline"`
}

// deferHandoff runs after rollback. Replacing the live claim with a retry
// deadline makes later wakes durable without letting them bypass the pacing.
func (c *Client) deferHandoff(ctx context.Context, l dueLook, busy *handoffBusy) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	attempts := 1
	if l.contention != nil {
		attempts = min(l.contention.Attempts+1, HandoffContentionLimit)
	}
	delay := time.Duration(attempts) * 2 * time.Second
	if attempts == HandoffContentionLimit {
		delay = 30 * time.Second
	}
	now, err := c.lookClaimClock(ctx, l)
	if errors.Is(err, ErrNoRows) {
		return nil
	}
	if err != nil {
		c.log.WarnContext(ctx, "reading handoff claim clock failed", "id", l.id, "error", err)
		return err
	}
	recovery := HandoffContention{
		Attempts: attempts, Target: busy.target, Owner: LoopParkedOwner,
		Reason:   "parent or child row locked; release the blocking transaction",
		Deadline: now.Add(delay),
	}
	raw, err := json.Marshal(recovery)
	if err != nil {
		return err
	}
	tag, err := c.db.Exec(ctx, `UPDATE loom_loop_due
		SET leased_until=$6, handoff_contention=$7, lease_worker=NULL, lease_worker_until=NULL
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
		AND leased_until=$5 AND leased_until >= clock_timestamp()`,
		c.reg.Service, l.aggregate, l.namespace, l.id, l.leaseTo, recovery.Deadline, raw)
	if err != nil || tag.RowsAffected() != 0 {
		c.log.WarnContext(ctx, "workflow handoff lock contention", "aggregate", l.aggregate,
			"namespace", l.namespace, "id", l.id, "target", recovery.Target,
			"attempts", recovery.Attempts, "owner", recovery.Owner, "reason", recovery.Reason,
			"recovery_deadline", recovery.Deadline, "error", busy, "record_error", err)
	}
	return err
}

// probeHandoff also detects an uncommitted insert of the target. Rolling
// back leaves an absent target absent and preserves existing state.
func (c *Client) probeHandoff(ctx context.Context, target ChildRef) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if c.pool != nil {
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '100ms'`); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look)
		VALUES ($1,$2,$3,$4,clock_timestamp())
		ON CONFLICT (service, aggregate_type, namespace, aggregate_id)
		DO UPDATE SET next_look=loom_loop_due.next_look`, c.reg.Service, target.Aggregate, target.Namespace, target.ID)
	return handoffError(target, err)
}
