package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
)

// Batches are the bulk-dispatch primitive: N commands persisted durably up
// front, worked through in claimed chunks, each item succeeding or failing
// on its own. The failure shape this kills: a handler fanning 50k commands
// into one giant transaction (or holding them only in memory) and losing
// the tail on a crash. Items survive restarts; processing is at-least-once,
// so batch commands want deterministic aggregate ids, like every other
// redeliverable reaction in the system.

const (
	batchChunk        = 50
	batchStaleReclaim = 2 * time.Minute
)

type asBatch struct {
	Command
	id   uuid.UUID // zero = mint one
	cmds []Command
}

// AsBatch wraps commands so a reaction can fan out durably: the unit of
// work enqueues them as a batch (atomic with the triggering event) instead
// of executing them inline, under a fresh batch id.
func AsBatch(cmds ...Command) Command {
	if len(cmds) == 0 {
		return nil
	}
	return &asBatch{Command: cmds[0], cmds: cmds}
}

// AsBatchKeyed is AsBatch with a caller-chosen batch id — use the
// triggering event's aggregate id so a redelivered reaction converges on
// the batch it already enqueued (the duplicate enqueue no-ops) and the
// batch is findable from the aggregate.
func AsBatchKeyed(id uuid.UUID, cmds ...Command) Command {
	if len(cmds) == 0 {
		return nil
	}
	return &asBatch{Command: cmds[0], id: id, cmds: cmds}
}

// Batch is the progress row.
type Batch struct {
	ID        uuid.UUID `json:"id"`
	Namespace string    `json:"namespace"`
	Status    string    `json:"status"` // running | completed
	Total     int       `json:"total"`
	Done      int       `json:"done"`
	Failed    int       `json:"failed"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// BatchFailure is one failed item: which command, and why.
type BatchFailure struct {
	Seq         int             `json:"seq"`
	CommandType string          `json:"command_type"`
	Command     json.RawMessage `json:"command"`
	Error       string          `json:"error"`
	// Code and Details are what a caller from outside gets of the refusal of a ledger (LedgerRefusal),
	// empty for any other failure.
	Code    string            `json:"code,omitempty"`
	Details map[string]string `json:"details,omitempty"`
}

// EnqueueBatch persists a batch outside any unit of work (API-layer use)
// and returns its id. The batch runner works it asynchronously.
func (c *Client) EnqueueBatch(ctx context.Context, namespace string, cmds []Command) (uuid.UUID, error) {
	ctx, leave, err := c.enter(ctx, "enqueue batch")
	if err != nil {
		return uuid.Nil, err
	}
	defer leave()
	if len(cmds) == 0 {
		return uuid.Nil, fmt.Errorf("loom: empty batch")
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return uuid.Nil, err
	}
	defer tx.Rollback(ctx)
	id := uuid.New()
	if err := c.enqueueBatchTx(ctx, tx, id, namespace, cmds); err != nil {
		return uuid.Nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return uuid.Nil, err
	}
	c.nudgeBatches()
	return id, nil
}

func (c *Client) enqueueBatchTx(ctx context.Context, tx Tx, id uuid.UUID, namespace string, cmds []Command) error {
	// keyed batches converge: a redelivered reaction re-enqueueing the same
	// id is a no-op rather than a duplicate fan-out. So this comes first: a
	// duplicate seals nothing, and needs no key.
	tag, err := tx.Exec(ctx, `
		INSERT INTO loom_batches (service, namespace, id, status, total)
		VALUES ($1,$2,$3,'running',$4)
		ON CONFLICT DO NOTHING`,
		c.reg.Service, namespace, id, len(cmds))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return nil
	}
	rows := make([][]any, 0, len(cmds))
	for i, cmd := range cmds {
		raw, err := c.reg.storedJSON(cmd)
		if err != nil {
			return fmt.Errorf("batch item %d (%s): %w", i, cmd.LoomCommand(), err)
		}
		if raw, err = c.sealCommand(ctx, tx, cmd, raw); err != nil {
			return fmt.Errorf("batch item %d (%s): %w", i, cmd.LoomCommand(), err)
		}
		rows = append(rows, []any{c.reg.Service, id, i, cmd.LoomCommand(), raw, c.commandVersion(cmd.LoomCommand())})
	}
	if c.pool == nil && c.keys != nil {
		// The time of the batch tells whether its commands are older than a key
		// (pii_replaced.go), and they can be what the key was made for. On PostgreSQL
		// both have the time of the transaction. On SQLite each has its own, and so has
		// each now() of a statement.
		sealed, err := sqliteNow(ctx, tx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE loom_batches SET created_at=$3, updated_at=$3 WHERE service=$1 AND id=$2`, c.reg.Service, id, sealed); err != nil {
			return err
		}
	}
	_, err = tx.CopyFrom(ctx,
		pgx.Identifier{"loom_batch_items"},
		[]string{"service", "batch_id", "seq", "command_type", "command", "command_version"},
		pgx.CopyFromRows(rows))
	return err
}

func (c *Client) nudgeBatches() {
	select {
	case c.batchNudge <- struct{}{}:
	default:
	}
}

// GetBatch reads a batch's progress row (nil if absent).
func (c *Client) GetBatch(ctx context.Context, id uuid.UUID) (*Batch, error) {
	b := &Batch{ID: id}
	err := c.db.QueryRow(ctx, `
		SELECT namespace, status, total, done, failed, created_at, updated_at
		FROM loom_batches WHERE service=$1 AND id=$2`,
		c.reg.Service, id).Scan(&b.Namespace, &b.Status, &b.Total, &b.Done, &b.Failed, &b.CreatedAt, &b.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return b, nil
}

// BatchFailures lists a batch's failed items.
func (c *Client) BatchFailures(ctx context.Context, id uuid.UUID) ([]BatchFailure, error) {
	rows, err := c.db.Query(ctx, `
		SELECT seq, command_type, command, error FROM loom_batch_items
		WHERE service=$1 AND batch_id=$2 AND status='failed'
		ORDER BY seq`,
		c.reg.Service, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []BatchFailure
	for rows.Next() {
		var f BatchFailure
		if err := rows.Scan(&f.Seq, &f.CommandType, &f.Command, &f.Error); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	return out, c.batchRefusals(ctx, id, out)
}

func (c *Client) startBatchRunner(ctx context.Context, poll time.Duration) {
	c.goWork(ctx, "batches", func(ctx context.Context) {
		t := time.NewTicker(poll)
		defer t.Stop()
		for {
			for {
				n, err := c.batchTurn(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					c.log.ErrorContext(ctx, "batch runner failed", "error", err)
					break
				}
				if n == 0 {
					break
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-c.batchNudge:
			case <-t.C:
			}
		}
	})
}

// batchTurn completes the batches that an older build left, and works one chunk.
func (c *Client) batchTurn(ctx context.Context) (int, error) {
	// Before each chunk, so that a long backlog does not delay it. It runs no
	// command, so any build may do it.
	if err := c.completeSettledBatches(ctx); err != nil {
		return 0, err
	}
	// batch items hold commands, as timers do: the newest build alive runs
	// them (instances.go)
	if !c.newest() {
		return 0, nil
	}
	return c.batchStep(ctx)
}

// completeSettledBatches completes the batches that are running with every item
// settled. This build leaves none (markBatchItem), but v0.223.0 and older
// completed a batch only at the end of a chunk, and so not if they were stopped
// before. One can still run beside this build and be stopped at any time, so
// this is looked for all the time and not only at the start. The index
// loom_batches_running keeps that cheap. An older build that does get to the end
// of its chunk finds the batch completed and changes nothing.
func (c *Client) completeSettledBatches(ctx context.Context) error {
	tag, err := c.db.Exec(ctx, `
		UPDATE loom_batches SET status='completed', updated_at=now()
		WHERE service=$1 AND status='running' AND id IN (
			SELECT id FROM loom_batches
			WHERE service=$1 AND status='running' AND done + failed >= total
			FOR UPDATE SKIP LOCKED
		)`, c.reg.Service)
	if err != nil {
		return fmt.Errorf("complete settled batches: %w", err)
	}
	if tag.RowsAffected() > 0 {
		c.broadcastLog()
	}
	return nil
}

// batchStep claims one chunk of pending items and works it: dispatch each
// command in its own unit of work, and record how it ended. Items claimed by a
// crashed instance reclaim after a timeout.
func (c *Client) batchStep(ctx context.Context) (int, error) {
	type item struct {
		batchID uuid.UUID
		seq     int
		cmdType string
		version int
		raw     []byte
	}

	tx, err := c.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	// reclaim stale claims first (crashed workers)
	if _, err := tx.Exec(ctx, `
		UPDATE loom_batch_items SET status='pending', claimed_at=NULL
		WHERE service=$1 AND status='working' AND claimed_at < now() - make_interval(secs => $2::float8)`,
		c.reg.Service, batchStaleReclaim.Seconds()); err != nil {
		return 0, err
	}

	rows, err := tx.Query(ctx, `
		UPDATE loom_batch_items SET status='working', claimed_at=now()
		WHERE (service, batch_id, seq) IN (
			SELECT service, batch_id, seq FROM loom_batch_items
			WHERE service=$1 AND status='pending'
			ORDER BY batch_id, seq
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		)
		RETURNING batch_id, seq, command_type, command_version, command`,
		c.reg.Service, batchChunk)
	if err != nil {
		return 0, err
	}
	var chunk []item
	for rows.Next() {
		var it item
		if err := rows.Scan(&it.batchID, &it.seq, &it.cmdType, &it.version, &it.raw); err != nil {
			rows.Close()
			return 0, err
		}
		chunk = append(chunk, it)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	if len(chunk) == 0 {
		return 0, nil
	}

	for _, it := range chunk {
		if err := ctx.Err(); err != nil { // no command starts after a stop
			return 0, err
		}
		var dispatchErr error
		for range keyAttempts { // more than one only if the stream is shredded meanwhile
			ctx, _ := c.trackKeys(ctx)
			var raw []byte
			err := func() (err error) {
				defer c.caught(ctx, "the command of a batch", &err)
				if raw, err = c.openCommand(ctx, c.db, it.cmdType, it.raw, c.batchSealed(it.batchID)); err != nil {
					return err
				}
				cmd, err := c.decodeStoredCommand(it.cmdType, it.version, raw)
				if err != nil {
					return err
				}
				return c.Dispatch(ctx, cmd)
			}()
			dispatchErr = asked(c.hideCommand(it.cmdType, raw, err))
			if !errors.Is(dispatchErr, errKeyReplaced) {
				break
			}
		}
		if cutOff(ctx, dispatchErr) {
			return 0, ctx.Err()
		}
		status, msg := "done", ""
		counter := "done"
		if dispatchErr != nil {
			status, msg, counter = "failed", keptText(dispatchErr), "failed"
		}
		c.tel.count(ctx, c.tel.batchItems, 1, attribute.String("loom.status", status))
		if err := c.batchItemEnded(ctx, it.batchID, it.seq, status, msg, counter, refusalOf(ctx, dispatchErr)); err != nil {
			return 0, err
		}
	}

	c.broadcastLog() // progress watchers wake like everything else
	return len(chunk), nil
}

// batchItemEnded is markBatchItem for an item whose command has ended, also if the runner
// stops now: it would run again otherwise.
func (c *Client) batchItemEnded(ctx context.Context, batchID uuid.UUID, seq int, status, msg, counter string, refused *LedgerRefusal) error {
	return c.markBatchItem(recording(ctx), batchID, seq, status, msg, counter, refused)
}

// markBatchItem records how a claimed item ended and counts it, once. The last
// item completes its batch in the same transaction, so nothing can stop between
// the two. Instances that settle items of one batch at the same time take turns
// at its row, and the later one counts from what the earlier one committed.
func (c *Client) markBatchItem(ctx context.Context, batchID uuid.UUID, seq int, status, msg, counter string, refused *LedgerRefusal) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	marked, err := tx.Exec(ctx, `
		UPDATE loom_batch_items SET status=$4, error=$5, claimed_at=NULL
		WHERE service=$1 AND batch_id=$2 AND seq=$3 AND status='working'`,
		c.reg.Service, batchID, seq, status, msg)
	if err != nil || marked.RowsAffected() == 0 {
		return err
	}
	if refused != nil {
		if err := c.keepBatchRefusal(ctx, tx, batchID, seq, refused); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`
		UPDATE loom_batches SET %s = %s + 1, updated_at=now(),
			status = CASE WHEN done + failed + 1 >= total THEN 'completed' ELSE status END
		WHERE service=$1 AND id=$2`, counter, counter),
		c.reg.Service, batchID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
