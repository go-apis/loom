package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// A batch runs after its caller has gone, so what a ledger refused is kept for them as they would
// have got it: with its code. loom_batch_items has the text of any failure, and
// loom_ledger_batch_refusals the rest of this one.

// refusalOf is the refusal of a ledger in err, nil if there is none.
func refusalOf(ctx context.Context, err error) *LedgerRefusal {
	var refused *LedgerRefusal
	if errors.As(LedgerOutside(ctx, err), &refused) {
		return refused
	}
	return nil
}

type keptRefusal struct {
	Code    string            `json:"code"`
	Details map[string]string `json:"details"`
}

func (c *Client) keepBatchRefusal(ctx context.Context, tx Tx, batch uuid.UUID, seq int, refused *LedgerRefusal) error {
	raw, err := json.Marshal(keptRefusal{refused.Code, refused.Details})
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO loom_ledger_batch_refusals (service, batch_id, seq, refusal) VALUES ($1,$2,$3,$4)`, c.reg.Service, batch, seq, string(raw))
	return err
}

// batchRefusals adds to the failures of a batch what the ledgers refused.
func (c *Client) batchRefusals(ctx context.Context, batch uuid.UUID, failures []BatchFailure) error {
	if len(failures) == 0 {
		return nil
	}
	if kept, err := c.keepsLedgers(ctx); err != nil || !kept {
		return err
	}
	rows, err := c.db.Query(ctx, `SELECT seq, refusal FROM loom_ledger_batch_refusals WHERE service=$1 AND batch_id=$2`, c.reg.Service, batch)
	if err != nil {
		return noLedgerError("refusals of a batch", err)
	}
	defer rows.Close()
	bySeq := map[int]keptRefusal{}
	for rows.Next() {
		var seq int
		var raw string
		var kept keptRefusal
		if err := rows.Scan(&seq, &raw); err != nil {
			return err
		}
		if err := json.Unmarshal([]byte(raw), &kept); err != nil {
			return fmt.Errorf("the refusal of item %d of batch %s: %w", seq, batch, err)
		}
		bySeq[seq] = kept
	}
	for i := range failures {
		kept := bySeq[failures[i].Seq]
		failures[i].Code, failures[i].Details = kept.Code, kept.Details
	}
	return rows.Err()
}
