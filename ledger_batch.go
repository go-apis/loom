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
// loom_ledger_batch_refusals the rest of this one. The dead letter of a timer has the code where
// any other one has it (DeadLetter.Failure).

// refusalOf is the refusal of a ledger in err as Loom stores it, nil if there is none. A command with @pii fields may have
// led to it, by a policy that posts a transfer. So its details are looked through as the text of err is (keptText). The
// code is Loom's own.
func refusalOf(ctx context.Context, err error) *LedgerRefusal {
	err = asked(err)
	var refused *LedgerRefusal
	if !errors.As(LedgerOutside(ctx, err), &refused) {
		return nil
	}
	kept := &LedgerRefusal{Code: refused.Code, Details: map[string]string{}, text: hiddenIn(err, refused.text)}
	for name, said := range refused.Details {
		kept.Details[name] = hiddenIn(err, said)
	}
	return kept
}

// refusedLetter is what the dead letter of a timer says of a command that a ledger refused, nil for any other. The letter goes
// on the ladder as it would without it: an account that has too little may have enough later. It may read
// from the store, so ask outside a transaction.
func refusedLetter(ctx context.Context, err error) *WorkflowFailure {
	refused := refusalOf(ctx, err)
	if refused == nil {
		return nil
	}
	return &WorkflowFailure{Class: FailureWork, Code: refused.Code, Remedy: "a ledger refused the command: put right what the error names and redrive the letter, or dismiss it"}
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

// batchFailures lists the failed items of a batch, each with what a ledger refused, in one statement. A build that knows of no ledger
// sends the one that it would send if there were none. Only an item that says that its refusal is kept (markBatchItem) has it ask further.
func (c *Client) batchFailures(ctx context.Context, batch uuid.UUID) ([]BatchFailure, error) {
	known := len(c.reg.Ledgers) > 0 || c.ledgerFound.Load()
	refusal, from := `NULL, i.claimed_at IS NOT NULL`, ``
	if known {
		refusal, from = `r.refusal, false`, ` LEFT JOIN loom_ledger_batch_refusals r ON r.service=i.service AND r.batch_id=i.batch_id AND r.seq=i.seq`
	}
	rows, err := c.db.Query(ctx, `
		SELECT i.seq, i.command_type, i.command, i.error, `+refusal+` FROM loom_batch_items i`+from+`
		WHERE i.service=$1 AND i.batch_id=$2 AND i.status='failed'
		ORDER BY i.seq`, c.reg.Service, batch)
	if err != nil {
		return nil, noLedgerError("refusals of a batch", err)
	}
	more := false
	out, err := collectRows(rows, func(row ScanRow) (f BatchFailure, err error) {
		var raw *string
		var kept bool
		if err := row.Scan(&f.Seq, &f.CommandType, &f.Command, &f.Error, &raw, &kept); err != nil {
			return f, err
		}
		if more = more || kept; raw == nil {
			return f, nil
		}
		var refused keptRefusal
		if err := json.Unmarshal([]byte(*raw), &refused); err != nil {
			return f, fmt.Errorf("the refusal of item %d of batch %s: %w", f.Seq, batch, err)
		}
		f.Code, f.Details = refused.Code, refused.Details
		return f, nil
	})
	if err != nil {
		return nil, noLedgerError("refusals of a batch", err)
	}
	if more {
		if found, err := c.keepsLedgers(ctx, c.db); err != nil || found {
			if err != nil {
				return nil, err
			}
			return c.batchFailures(ctx, batch)
		}
	}
	return out, nil
}
