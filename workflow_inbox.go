package loom

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
)

// ErrWorkflowInactive means there is no active loop for this target.
var ErrWorkflowInactive = errors.New("loom: workflow target has no active loop")

// ErrWorkflowDeliveryConflict means the delivery key already belongs to
// a different target in this service and namespace.
var ErrWorkflowDeliveryConflict = errors.New("loom: workflow delivery key names another target")

// WorkflowDelivery is a JSON observation identified by its source and stable
// delivery ID. The caller authenticates the source and authorizes the target.
type WorkflowDelivery struct {
	Source     string          `json:"source"`
	DeliveryID string          `json:"delivery_id"`
	Payload    json.RawMessage `json:"payload"`
}

// WorkflowMessage is an accepted observation and its position in one target's
// inbox. Cursor order is acceptance order, independent of provider order.
type WorkflowMessage struct {
	WorkflowDelivery
	Cursor int64 `json:"cursor"`
}

const workflowInboxBatch = 100

// WakeLoop makes an existing loop due now. Repeated wakes coalesce before a
// claim, and a wake during that turn keeps the loop due for another turn.
func (c *Client) WakeLoop(ctx context.Context, aggregate, namespace string, id uuid.UUID) error {
	ctx, leave, err := c.enter(ctx, "wake loop")
	if err != nil {
		return err
	}
	defer leave()
	return c.wakeLoop(ctx, c.db, aggregate, namespace, id)
}

func (c *Client) wakeLoop(ctx context.Context, q executor, aggregate, namespace string, id uuid.UUID) error {
	tag, err := q.Exec(ctx, `
		UPDATE loom_loop_due
		SET wake_version=wake_version+1, outside_at=clock_timestamp(),
		    outside_version=COALESCE(outside_version, 1) + 1,
		    next_look=LEAST(next_look, clock_timestamp())
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
		c.reg.Service, aggregate, namespace, id)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrWorkflowInactive
	}
	return err
}

// DeliverWorkflowMessage commits an observation and its wake together. The
// first acceptance for (service, namespace, source, delivery ID) owns the
// payload and cursor. Retrying it returns that cursor, including after closure.
// A new delivery requires an existing loop. A zero cursor accompanies errors.
func (c *Client) DeliverWorkflowMessage(ctx context.Context, aggregate, namespace string, id uuid.UUID, msg WorkflowDelivery) (int64, error) {
	ctx, leave, err := c.enter(ctx, "deliver workflow message")
	if err != nil {
		return 0, err
	}
	defer leave()
	if msg.Source == "" || msg.DeliveryID == "" || !json.Valid(msg.Payload) {
		return 0, errors.New("loom: workflow delivery needs a source, delivery ID, and valid JSON payload")
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	// The due row serializes acceptance for this target, including
	// sequence allocation and races with LookDone. SQLite uses
	// BEGIN IMMEDIATE and serializes writers across targets. A row counts
	// also if this build has no such loop: its instance is then held.
	var one int
	err = tx.QueryRow(ctx, `SELECT 1 FROM loom_loop_due
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 FOR UPDATE`,
		c.reg.Service, aggregate, namespace, id).Scan(&one)
	if err != nil && !errors.Is(err, ErrNoRows) {
		return 0, err
	}
	if err == nil {
		var cursor int64
		err := tx.QueryRow(ctx, `
			INSERT INTO loom_workflow_inbox (service, aggregate_type, namespace, aggregate_id, cursor, source, delivery_id, payload)
			VALUES ($1,$2,$3,$4, (SELECT coalesce(max(cursor),0)+1 FROM loom_workflow_inbox
				WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4), $5,$6,$7)
			ON CONFLICT (service, namespace, source, delivery_id) DO NOTHING RETURNING cursor`,
			c.reg.Service, aggregate, namespace, id, msg.Source, msg.DeliveryID, []byte(msg.Payload)).Scan(&cursor)
		if err == nil {
			if err := c.wakeLoop(ctx, tx, aggregate, namespace, id); err != nil {
				return 0, err
			}
			if err := tx.Commit(ctx); err != nil {
				return 0, err
			}
			return cursor, nil
		}
		if !errors.Is(err, ErrNoRows) {
			return 0, err
		}
	}
	var cursor int64
	var priorAggregate string
	var priorID uuid.UUID
	err = tx.QueryRow(ctx, `SELECT cursor, aggregate_type, aggregate_id FROM loom_workflow_inbox
		WHERE service=$1 AND namespace=$2 AND source=$3 AND delivery_id=$4`,
		c.reg.Service, namespace, msg.Source, msg.DeliveryID).Scan(&cursor, &priorAggregate, &priorID)
	if errors.Is(err, ErrNoRows) {
		return 0, ErrWorkflowInactive
	}
	if err != nil {
		return 0, err
	}
	if priorAggregate != aggregate || priorID != id {
		return 0, ErrWorkflowDeliveryConflict
	}
	return cursor, nil
}

// WorkflowInbox replays accepted observations for one target after cursor,
// in cursor order, including observations already handled or from a closed
// loop. Start at zero and continue with the last returned cursor. Limit must
// be between 1 and 1000. Replay does not change delivery to a look.
func (c *Client) WorkflowInbox(ctx context.Context, aggregate, namespace string, id uuid.UUID, after int64, limit int) ([]WorkflowMessage, error) {
	if after < 0 || limit < 1 || limit > 1000 {
		return nil, errors.New("loom: workflow inbox needs a nonnegative cursor and a limit from 1 to 1000")
	}
	return c.readWorkflowInbox(ctx, aggregate, namespace, id, after, limit, false)
}

func (c *Client) readWorkflowInbox(ctx context.Context, aggregate, namespace string, id uuid.UUID, after int64, limit int, pending bool) ([]WorkflowMessage, error) {
	filter := ""
	if pending {
		filter = " AND NOT handled"
	}
	rows, err := c.db.Query(ctx, `
		SELECT cursor, source, delivery_id, payload FROM loom_workflow_inbox
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND cursor>$5`+filter+`
		ORDER BY cursor LIMIT $6`, c.reg.Service, aggregate, namespace, id, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var messages []WorkflowMessage
	for rows.Next() {
		var msg WorkflowMessage
		var raw []byte
		if err := rows.Scan(&msg.Cursor, &msg.Source, &msg.DeliveryID, &raw); err != nil {
			return nil, err
		}
		msg.Payload = raw
		messages = append(messages, msg)
	}
	return messages, rows.Err()
}
