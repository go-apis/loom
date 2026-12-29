package loom

import (
	"time"

	"github.com/google/uuid"
)

// LedgerAccount names one account of a ledger in a namespace.
type LedgerAccount struct {
	Ledger string `json:"ledger"`
	Name   string `json:"name"`
	// ID tells the accounts of that name apart. It is uuid.Nil for an account
	// that is declared without an id, of which a namespace has one.
	ID uuid.UUID `json:"id,omitzero"`
}

func (a LedgerAccount) String() string {
	if a.ID == uuid.Nil {
		return a.Ledger + " " + a.Name
	}
	return a.Ledger + " " + a.Name + " " + a.ID.String()
}

// LoomAccount makes an account that Loom answered with, such as that of an
// InsufficientError or an OverdrawnAccount, a reference to it.
func (a LedgerAccount) LoomAccount() LedgerAccount { return a }

// AccountRef is implemented by the generated references to accounts, one type
// for each account of a ledger: loomgen.PayoutsOrg(id), loomgen.PayoutsFees{}.
// A LedgerAccount is one as well.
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
	Totals    []LedgerTotalDef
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
	// ReadRoles (@role) and ReadAllow (@allow) say who may read it from outside
	// (LedgerGateway). Without either, whoever has the namespace may.
	ReadRoles []string
	ReadAllow []Rule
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
	// Required are the declared fields that a caller has to give (`!`).
	Required []string
	// Roles (@role) and Allow (@allow) open its command to callers from outside
	// (LedgerGateway). Without either it is for the service itself.
	Roles []string
	Allow []Rule
}

// LedgerTotalDef is a declared total: what some transfers bring into the accounts of one
// kind in each calendar year.
type LedgerTotalDef struct {
	Name string
	// On is the kind of account.
	On string
	// Zone is the IANA name of the time zone whose years it counts by.
	Zone string
	// Step is the step that counts, and whose date gives the year: TransferPending or
	// TransferSettled. An instant transfer has both at once.
	Step TransferState
	// Transfers are the names of those that count.
	Transfers []string
	Doc       string
}

// LedgerStepDef is the command for a later step, and the event that it writes.
type LedgerStepDef struct {
	Command string
	Event   string
	New     func() Command
	// Roles and Allow — see LedgerTransferDef.Roles.
	Roles []string
	Allow []Rule
}

// ledgerForCommand is the ledger that the command belongs to, nil for none.
func (r *Registry) ledgerForCommand(cmdName string) *LedgerDef {
	for _, l := range r.Ledgers {
		for _, t := range l.Transfers {
			if t.Command == cmdName {
				return l
			}
		}
		if cmdName == l.Settle.Command || cmdName == l.Fail.Command || cmdName == l.Return.Command || cmdName == timeoutCommand(l.Name) {
			return l
		}
	}
	return nil
}

// newLedgerCommand is an empty command of that name that a caller may give, nil if no ledger
// has it.
func (r *Registry) newLedgerCommand(cmdName string) Command {
	l := r.ledgerForCommand(cmdName)
	if l == nil {
		return nil
	}
	if t := l.transferFor(cmdName); t != nil {
		return t.New()
	}
	for _, step := range []LedgerStepDef{l.Settle, l.Fail, l.Return} {
		if step.Command == cmdName {
			return step.New()
		}
	}
	return nil
}

// transferFor is the transfer that the command posts, nil for a later step.
func (l *LedgerDef) transferFor(cmdName string) *LedgerTransferDef {
	for i := range l.Transfers {
		if l.Transfers[i].Command == cmdName {
			return &l.Transfers[i]
		}
	}
	return nil
}

// validator is what checks the command before its unit of work begins. A command
// that posts a transfer is checked in it (postTransfer): the ledger may have its
// id already, and then the answer is whether it is the same transfer.
func (r *Registry) validator(cmd Command) (Validator, bool) {
	name := cmd.LoomCommand()
	if l := r.ledgerForCommand(name); l != nil && l.transferFor(name) != nil {
		return nil, false
	}
	v, ok := cmd.(Validator)
	return v, ok
}

// accountFields names the fields of the transfer's command that hold the ids of
// its accounts, as the generator does (schema.Ledger.AccountFields): empty for an
// account without an id, and from_ and to_ between two accounts of one kind.
func (l *LedgerDef) accountFields(t *LedgerTransferDef) (from, to string) {
	for _, a := range l.Accounts {
		if a.HasID && a.Name == t.From {
			from = a.Name
		}
		if a.HasID && a.Name == t.To {
			to = a.Name
		}
	}
	if from != "" && from == to {
		return "from_" + from, "to_" + to
	}
	return from, to
}
