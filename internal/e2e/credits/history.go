package credits

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/credits/loomgen"
)

// guide:begin movement
// movement is the transfer that says what an event did to the balance, nil if it moved
// nothing. The policy and the import both call it. So an event has the same transfer,
// with the same id, date and amount, whoever posts it and however often.
func movement(namespace string, customer uuid.UUID, version int, at time.Time, data any) (loom.Command, error) {
	id := uuid.NewSHA1(customer, fmt.Appendf(nil, "credits %d", version)) // the event: its stream and version
	account := loomgen.CreditsCustomer(customer)
	var moved int64
	switch e := data.(type) {
	case *loomgen.CreditsGranted:
		moved = e.Moved
	case *loomgen.CreditsSpent:
		moved = e.Moved
	case *loomgen.CreditsCorrected:
		moved = e.Moved
	case *loomgen.CreditsClawedBack:
		if e.Moved == 0 {
			return nil, nil // there was nothing left to take
		}
		return &loomgen.PostClawback{Namespace: namespace, TransferID: id, Customer: account, Amount: -e.Moved, At: at, GrantID: e.GrantId}, nil
	default:
		return nil, fmt.Errorf("no movement is known for %T", data)
	}
	switch {
	case moved > 0:
		return &loomgen.PostCreditIn{Namespace: namespace, TransferID: id, Customer: account, Amount: moved, At: at}, nil
	case moved < 0:
		return &loomgen.PostCreditOut{Namespace: namespace, TransferID: id, Customer: account, Amount: -moved, At: at}, nil
	}
	return nil, nil
}

// guide:end movement

// guide:begin import
// ImportHistory posts the events after a position in the log, at most limit of them, in one
// dispatch: all or none. It returns the position to go on from, which is after itself at the
// end of the log. What is posted already does nothing, so it may stop anywhere, begin
// again from 0 and run beside the policy.
func ImportHistory(ctx context.Context, cli *loom.Client, after int64, limit int) (int64, error) {
	entries, err := cli.QueryLog(ctx, loom.LogQuery{AggregateType: "Customer", AfterSeq: after, Ascending: true, Limit: limit})
	if err != nil {
		return after, err
	}
	next := after
	var cmds []loom.Command
	for _, e := range entries {
		customer, err := uuid.Parse(e.AggregateID)
		if err != nil {
			return after, err
		}
		data, err := decode(e)
		if err != nil {
			return after, fmt.Errorf("event %d: %w", e.GlobalSeq, err)
		}
		cmd, err := movement(e.Namespace, customer, e.Version, e.At, data)
		if err != nil {
			return after, fmt.Errorf("event %d: %w", e.GlobalSeq, err)
		}
		if cmd != nil {
			cmds = append(cmds, cmd)
		}
		next = e.GlobalSeq
	}
	if len(cmds) > 0 {
		if err := cli.Dispatch(ctx, cmds...); err != nil {
			return after, err
		}
	}
	return next, nil
}

// guide:end import

// decode reads the payload as the event's generated type. Each is still at its first
// version. Of a type with versions, SchemaVersion says which one the entry has.
func decode(e loom.LogEntry) (any, error) {
	var data any
	switch e.Type {
	case "CreditsGranted":
		data = &loomgen.CreditsGranted{}
	case "CreditsSpent":
		data = &loomgen.CreditsSpent{}
	case "CreditsCorrected":
		data = &loomgen.CreditsCorrected{}
	case "CreditsClawedBack":
		data = &loomgen.CreditsClawedBack{}
	default:
		return nil, fmt.Errorf("no type is known for %s", e.Type)
	}
	return data, json.Unmarshal(e.Data, data)
}

// guide:begin compare
// Difference is a customer whose two balances do not agree.
type Difference struct {
	Customer        uuid.UUID
	Account, Ledger int64
}

// Differences compares what each customer has with what the ledger says. The two are read
// one after the other, so look again at a customer who was spending meanwhile.
func Differences(ctx context.Context, cli *loom.Client, namespace string) ([]Difference, error) {
	rows, err := loom.Every(ctx, cli.ListEntities("Customer"), loom.Query{Namespace: namespace})
	if err != nil {
		return nil, err
	}
	var out []Difference
	for _, row := range rows {
		id, err := uuid.Parse(row.ID)
		if err != nil {
			return nil, err
		}
		var customer loomgen.Customer
		if err := json.Unmarshal(row.Data, &customer); err != nil {
			return nil, err
		}
		ledger, err := cli.Balance(ctx, namespace, loomgen.CreditsCustomer(id), "")
		if err != nil {
			return nil, err
		}
		if ledger.Balance != customer.Balance {
			out = append(out, Difference{Customer: id, Account: customer.Balance, Ledger: ledger.Balance})
		}
	}
	return out, nil
}

// guide:end compare
