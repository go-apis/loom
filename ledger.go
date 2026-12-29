package loom

import (
	"fmt"
	"time"

	"github.com/google/uuid"
)

// LedgerAccount names one account of a ledger in a namespace.
type LedgerAccount struct {
	Ledger string
	Name   string
	// ID tells the accounts of that name apart. It is uuid.Nil for an account
	// that is declared without an id, of which a namespace has one.
	ID uuid.UUID
}

// AccountRef is implemented by the generated references to accounts, one type
// for each account of a ledger: loomgen.PayoutsOrg(id), loomgen.PayoutsFees{}.
type AccountRef interface {
	LoomAccount() LedgerAccount
}

// LedgerDef mirrors a schema `ledger` (ADR 0023).
type LedgerDef struct {
	// Name is also the aggregate type of the streams that its transfers are.
	Name string
	// Unit is the declared unit. With UnitPerTransfer (`unit currency`) each
	// transfer says its own.
	Unit            string
	UnitPerTransfer bool
	// Scale is the number of decimals: amounts are whole numbers of the
	// smallest part.
	Scale     int
	Accounts  []LedgerAccountDef
	Transfers []LedgerTransferDef
	// Settle, Fail and Return are the commands for the later steps.
	Settle, Fail, Return LedgerStepDef
	// Pending is the event of a transfer that was posted and waits. An instant
	// one has Settled as its first event.
	Pending string
	// Doc — see AggregateDef.Doc.
	Doc string
}

// LedgerAccountDef is a declared account.
type LedgerAccountDef struct {
	Name string
	// HasID is false for one account in each namespace.
	HasID bool
	// Min is the balance that no new transfer takes it below, nil for none.
	Min *int64
	Doc string
}

// LedgerTransferDef is a declared transfer.
type LedgerTransferDef struct {
	Name     string
	From, To string
	// Instant settles it in the step that posts it.
	Instant bool
	// Timeout is how long it may be pending before it fails, 0 for ever.
	Timeout time.Duration
	// Command posts it, and New makes an empty one.
	Command string
	New     func() Command
	// Doc and FieldDocs — see CommandDef.Doc.
	Doc       string
	FieldDocs map[string]string
}

// LedgerStepDef is the command for a later step, and the event that it writes.
type LedgerStepDef struct {
	Command string
	Event   string
	New     func() Command
}

// ledgerForCommand is the ledger that the command belongs to, nil for none.
func (r *Registry) ledgerForCommand(cmdName string) *LedgerDef {
	for _, l := range r.Ledgers {
		for _, t := range l.Transfers {
			if t.Command == cmdName {
				return l
			}
		}
		if cmdName == l.Settle.Command || cmdName == l.Fail.Command || cmdName == l.Return.Command {
			return l
		}
	}
	return nil
}

// refuseLedgerCommand is the answer to each command of a ledger until this
// build can keep its balances: an event without them would be money that no
// account has.
func refuseLedgerCommand(l *LedgerDef, cmdName string) error {
	return fmt.Errorf("loom: %s: ledger %s is declared, but this version of loom does not post transfers yet", cmdName, l.Name)
}
