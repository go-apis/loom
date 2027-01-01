package loom

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/google/uuid"
)

// LedgerBalance is what an account has in one unit, in its smallest part.
type LedgerBalance struct {
	// Available is what may be spent. Balance also counts what is on its way in. What is
	// on its way out has left both.
	//
	// JSON has each number as a string of digits: a reader may keep a JSON number as a float,
	// which loses digits of a large one. So have all amounts of a ledger.
	Available int64 `json:"available,string"`
	Balance   int64 `json:"balance,string"`
	// PendingIn and PendingOut are what is on its way in and out.
	PendingIn  int64 `json:"pending_in,string"`
	PendingOut int64 `json:"pending_out,string"`
}

// BalanceQuery asks for a balance as it was at a date.
type BalanceQuery struct {
	Namespace string
	Account   AccountRef
	// Unit is needed for a ledger whose transfers each say their own.
	Unit string
	// At is the date. A step counts if it counts from then or before.
	At time.Time
	// RecordedBy is a position in the log (Event.GlobalSeq, StatementEntry.GlobalSeq). What
	// was recorded after it is left out, so the answer is what was known then. Client.Head is the newest. With nil it
	// is what is known now.
	RecordedBy *int64
}

// StatementQuery asks for a page of the steps of an account.
type StatementQuery struct {
	Namespace string
	Account   AccountRef
	// Unit leaves out the steps in other units. Empty is all of them.
	Unit string
	// After is the GlobalSeq of the last entry of the page before, 0 for the first page.
	After int64
	// Limit is how many entries a page has at most, from 1 to 1000.
	Limit int
}

// StatementEntry is a step of a transfer, and what it changed of the account.
type StatementEntry struct {
	// GlobalSeq is the position of the step in the log, by which a statement is ordered.
	GlobalSeq  int64     `json:"global_seq"`
	TransferID uuid.UUID `json:"transfer_id"`
	// Version is which step of the transfer it is, from 1.
	Version int `json:"version"`
	// Step is what the transfer did: it was pending, settled, failed or returned, for a
	// part as well.
	Step TransferState `json:"step"`
	Unit string        `json:"unit"`
	// Change is what the step added to each number of the account.
	Change LedgerBalance `json:"change"`
	// At is when it happened, as it was reported. CountsFrom is the date from which
	// BalanceAt counts it: At, or the CountsFrom of the step before it if that is later.
	// RecordedAt is when Loom recorded it.
	At         time.Time `json:"at"`
	CountsFrom time.Time `json:"counts_from"`
	RecordedAt time.Time `json:"recorded_at"`
}

// LedgerTransfer is a transfer with all that has happened to it.
type LedgerTransfer struct {
	Ledger    string    `json:"ledger"`
	Namespace string    `json:"namespace"`
	ID        uuid.UUID `json:"id"`
	// Name is the declared transfer, such as Pay.
	Name   string        `json:"name"`
	From   LedgerAccount `json:"from"`
	To     LedgerAccount `json:"to"`
	Amount int64         `json:"amount,string"`
	Unit   string        `json:"unit"`
	State  TransferState `json:"state"`
	// Returned is what came back so far, and Left what still may.
	Returned int64 `json:"returned,string"`
	Left     int64 `json:"left,string"`
	// Replaces is the transfer that it was posted in place of, uuid.Nil for none.
	Replaces uuid.UUID `json:"replaces,omitzero"`
	// Posted is the event of its first step. Its Data is the generated event, which has
	// the declared fields.
	Posted *Event `json:"-"`
	// Steps are in the order in which they were recorded.
	Steps []TransferStep `json:"steps"`
}

// TransferStep is a step of a transfer. The dates are those of a StatementEntry.
type TransferStep struct {
	GlobalSeq  int64         `json:"global_seq"`
	Step       TransferState `json:"step"`
	Amount     int64         `json:"amount,string"`
	Reason     string        `json:"reason,omitempty"`
	ReturnID   uuid.UUID     `json:"return_id,omitzero"`
	At         time.Time     `json:"at"`
	CountsFrom time.Time     `json:"counts_from"`
	RecordedAt time.Time     `json:"recorded_at"`
}

// Balance is what an account has now, with all steps that are recorded. An account that
// no transfer has named yet has nothing. Unit may be empty for a ledger with one unit.
//
// A handler or a policy uses the function Balance, which reads in its transaction.
func (c *Client) Balance(ctx context.Context, namespace string, account AccountRef, unit string) (LedgerBalance, error) {
	return c.balance(ctx, c.db, namespace, account, unit)
}

func (c *Client) balance(ctx context.Context, q querier, namespace string, account AccountRef, unit string) (LedgerBalance, error) {
	var b LedgerBalance
	a, unit, err := c.readsAccount(ctx, q, namespace, account, unit, true)
	if err != nil {
		return b, fmt.Errorf("loom: balance: %w", err)
	}
	err = q.QueryRow(ctx, `SELECT available, balance, pending_in, pending_out FROM loom_ledger_balances WHERE `+ledgerBalanceKey,
		c.reg.Service, namespace, a.Ledger, a.Name, a.ID, unit).Scan(&b.Available, &b.Balance, &b.PendingIn, &b.PendingOut)
	if errors.Is(err, ErrNoRows) {
		return b, nil
	}
	return b, err
}

// BalanceAt is what an account had at a date, as far as is known now: a step that is
// recorded late changes the answer for the dates after it happened. With RecordedBy it is
// the answer that was given when the log had come that far. A date to come counts what has been
// recorded for it.
//
// It adds up the steps of the account, so it takes longer the more there are.
func (c *Client) BalanceAt(ctx context.Context, query BalanceQuery) (LedgerBalance, error) {
	a, unit, err := c.readsAccount(ctx, c.db, query.Namespace, query.Account, query.Unit, true)
	if err == nil {
		err = query.problem()
	}
	if err != nil {
		return LedgerBalance{}, fmt.Errorf("loom: balance at a date: %w", err)
	}
	args := []any{c.reg.Service, query.Namespace, a.Ledger, a.Name, a.ID, unit, query.At}
	known := ""
	if query.RecordedBy != nil {
		known = ` AND global_seq<=$8`
		args = append(args, *query.RecordedBy)
	}
	var parts [4][ledgerParts]int64
	var columns []string
	var into []any
	for i, counter := range []string{"available", "balance", "pending_in", "pending_out"} {
		columns = append(columns, ledgerPartSums(counter)...)
		for j := range parts[i] {
			into = append(into, &parts[i][j])
		}
	}
	if err := c.db.QueryRow(ctx, `SELECT `+strings.Join(columns, ", ")+` FROM loom_ledger_entries
		WHERE `+ledgerBalanceKey+` AND counts_from<=$7`+known, args...).Scan(into...); err != nil {
		return LedgerBalance{}, err
	}
	var at [4]int64
	for i := range parts {
		sum := ledgerSum(parts[i])
		if !sum.IsInt64() {
			return LedgerBalance{}, fmt.Errorf("loom: balance at a date: %s had %s %s then, which does not fit 64 bits", a, sum, unit)
		}
		at[i] = sum.Int64()
	}
	return LedgerBalance{Available: at[0], Balance: at[1], PendingIn: at[2], PendingOut: at[3]}, nil
}

func (query *BalanceQuery) problem() error {
	if query.At.IsZero() {
		return errors.New("the date is missing: Balance is what the account has now")
	}
	if year := query.At.UTC().Year(); year < 0 || year > 9999 {
		return errors.New("the date is not in the years 0 to 9999, which a step can have")
	}
	return nil
}

// Steps that count from other dates may be left out, so a sum of entries may pass the 64
// bits that the balance itself never does. SQLite then stops, also if later steps would bring
// it back. So each number is cut in parts of 16 bits, which are added up apart. All but the
// first are zero or more. The sum of a part fits 64 bits for 2^47 steps, more than either
// store has room for, whatever the numbers are.
const (
	ledgerParts    = 4
	ledgerPartBits = 64 / ledgerParts
)

// ledgerPartSums are the columns that add up the parts of a counter, the highest first.
func ledgerPartSums(counter string) (columns []string) {
	for i := range ledgerParts {
		part := fmt.Sprintf("%s >> %d", counter, (ledgerParts-1-i)*ledgerPartBits)
		if i > 0 { // the first keeps the sign
			part = fmt.Sprintf("(%s) & %d", part, 1<<ledgerPartBits-1)
		}
		columns = append(columns, "CAST(COALESCE(SUM("+part+"), 0) AS bigint)")
	}
	return columns
}

// ledgerSum puts the sums of the parts together.
func ledgerSum(parts [ledgerParts]int64) *big.Int {
	sum := new(big.Int)
	for _, part := range parts {
		sum.Add(sum.Lsh(sum, ledgerPartBits), big.NewInt(part))
	}
	return sum
}

// Statement is a page of the steps of an account, in the order in which they were recorded.
// Go on with the GlobalSeq of the last entry as After, until a page is empty. A step
// that is recorded meanwhile comes at the end, whatever its date is, so each is read once.
func (c *Client) Statement(ctx context.Context, query StatementQuery) ([]StatementEntry, error) {
	a, unit, err := c.readsAccount(ctx, c.db, query.Namespace, query.Account, query.Unit, false)
	if err == nil {
		err = query.problem()
	}
	if err != nil {
		return nil, fmt.Errorf("loom: statement: %w", err)
	}
	// Appends take turns on the log lock until they are committed, so no step ever appears
	// at a position before one that can be read already.
	rows, err := c.db.Query(ctx, `
		SELECT global_seq, transfer_id, version, step, unit, available, balance, pending_in, pending_out, at, counts_from, recorded_at
		FROM loom_ledger_entries
		WHERE service=$1 AND namespace=$2 AND ledger=$3 AND account=$4 AND account_id=$5 AND ($6='' OR unit=$6) AND global_seq>$7
		ORDER BY global_seq LIMIT $8`,
		c.reg.Service, query.Namespace, a.Ledger, a.Name, a.ID, unit, query.After, query.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StatementEntry
	for rows.Next() {
		var e StatementEntry
		if err := rows.Scan(&e.GlobalSeq, &e.TransferID, &e.Version, &e.Step, &e.Unit,
			&e.Change.Available, &e.Change.Balance, &e.Change.PendingIn, &e.Change.PendingOut,
			&e.At, &e.CountsFrom, &e.RecordedAt); err != nil {
			return nil, err
		}
		e.At, e.CountsFrom, e.RecordedAt = e.At.UTC(), e.CountsFrom.UTC(), e.RecordedAt.UTC()
		out = append(out, e)
	}
	return out, rows.Err()
}

func (query *StatementQuery) problem() error {
	if query.Limit < 1 || query.Limit > 1000 {
		return errors.New("the limit is from 1 to 1000")
	}
	return nil
}

// readsAccount is the account and unit that a caller asks for. It refuses what this build
// does not declare and an account without its id: nothing would be found, and that would
// look like an account that has nothing. Without needsUnit, an empty unit is every unit.
func (c *Client) readsAccount(ctx context.Context, q querier, namespace string, ref AccountRef, unit string, needsUnit bool) (LedgerAccount, string, error) {
	if ref == nil {
		return LedgerAccount{}, "", errors.New("the account is missing")
	}
	a := ref.LoomAccount()
	l, err := c.readsLedger(ctx, q, a.Ledger, namespace)
	if err != nil {
		return a, "", err
	}
	unit, err = l.asks(a, unit, needsUnit)
	return a, unit, err
}

// asks is the unit that somebody asks for who reads this account (readsAccount).
func (l *LedgerDef) asks(a LedgerAccount, unit string, needsUnit bool) (string, error) {
	declared := false
	for _, d := range l.Accounts {
		if d.Name != a.Name {
			continue
		}
		declared = true
		if d.HasID != (a.ID != uuid.Nil) {
			if d.HasID {
				return "", fmt.Errorf("the id of %s is missing", a)
			}
			return "", fmt.Errorf("%s has an id, and a namespace has one account of that name", a)
		}
	}
	switch {
	case !declared:
		return "", fmt.Errorf("ledger %s has no account %q in this build", a.Ledger, a.Name)
	case !l.UnitPerTransfer && unit == "":
		unit = l.Unit
	case !l.UnitPerTransfer && unit != l.Unit:
		return "", fmt.Errorf("ledger %s counts in %s, not in %q", l.Name, l.Unit, unit)
	case unit == "" && needsUnit:
		return "", fmt.Errorf("the unit is missing: ledger %s keeps a balance for each, such as USD", l.Name)
	case unit != strings.TrimSpace(unit):
		return "", fmt.Errorf("the unit %q has a space around it", unit)
	}
	return unit, nil
}

// readsLedger is a ledger that this build may read: one that the store has, and counts as
// this build does. The amounts would mean others if it did not.
func (c *Client) readsLedger(ctx context.Context, q querier, name, namespace string) (*LedgerDef, error) {
	if namespace == "" {
		return nil, errors.New("the namespace is missing")
	}
	for _, l := range c.reg.Ledgers {
		if l.Name != name {
			continue
		}
		kept, err := c.keptLedger(ctx, q, l)
		if err == nil && !kept.counts(l) {
			err = kept.differs(l)
		}
		if err != nil {
			return nil, fmt.Errorf("ledger %s: %w", name, err)
		}
		return l, nil
	}
	return nil, fmt.Errorf("this build has no ledger %q", name)
}

// Transfer is a transfer with its steps, nil if the ledger has none with this id. A handler
// or a policy uses the function Transfer, which reads in its transaction.
func (c *Client) Transfer(ctx context.Context, ledger, namespace string, id uuid.UUID) (*LedgerTransfer, error) {
	return c.transfer(ctx, c.db, ledger, namespace, id)
}

func (c *Client) transfer(ctx context.Context, q querier, ledger, namespace string, id uuid.UUID) (*LedgerTransfer, error) {
	l, err := c.readsLedger(ctx, q, ledger, namespace)
	var was *transferSoFar
	if err == nil {
		was, err = c.readTransfer(ctx, q, l, namespace, id)
	}
	if err != nil {
		return nil, fmt.Errorf("loom: transfer: %w", err)
	}
	return c.transferView(ctx, l, namespace, id, was)
}

// transferView is a transfer as a reader gets it, nil if it has no steps.
func (c *Client) transferView(ctx context.Context, l *LedgerDef, namespace string, id uuid.UUID, was *transferSoFar) (*LedgerTransfer, error) {
	if len(was.steps) == 0 {
		return nil, nil
	}
	ledger, first := l.Name, was.steps[0]
	posted, err := c.decodeEvent(ctx, first.evt)
	if err != nil {
		return nil, fmt.Errorf("loom: transfer %s: %w", id, err)
	}
	t := &LedgerTransfer{
		Ledger: ledger, Namespace: namespace, ID: id, Name: first.Transfer,
		From:   LedgerAccount{Ledger: ledger, Name: first.From, ID: first.FromID},
		To:     LedgerAccount{Ledger: ledger, Name: first.To, ID: first.ToID},
		Amount: first.Amount, Unit: first.Unit, State: was.state,
		Returned: was.returned, Left: was.left(), Replaces: first.Replaces, Posted: posted,
	}
	states := map[string]TransferState{
		l.Pending: TransferPending, l.Settle.Event: TransferSettled, l.Fail.Event: TransferFailed, l.Return.Event: TransferReturned,
	}
	for _, s := range was.steps {
		t.Steps = append(t.Steps, TransferStep{
			GlobalSeq: s.evt.GlobalSeq, Step: states[s.evt.Type], Amount: s.Amount, Reason: s.Reason, ReturnID: s.ReturnID,
			At: s.At.UTC(), CountsFrom: s.CountsFrom.UTC(), RecordedAt: s.evt.At.UTC(),
		})
	}
	return t, nil
}

// LedgerReader is what handlers see behind the functions Balance, Total and Transfer. A Client is
// one. A fake StateReader for a test of a handler that reads a ledger needs these methods too.
type LedgerReader interface {
	Balance(ctx context.Context, namespace string, account AccountRef, unit string) (LedgerBalance, error)
	Total(ctx context.Context, query TotalQuery) (LedgerTotal, error)
	Transfer(ctx context.Context, ledger, namespace string, id uuid.UUID) (*LedgerTransfer, error)
}

func (r txReader) Balance(ctx context.Context, namespace string, account AccountRef, unit string) (LedgerBalance, error) {
	return r.c.balance(ctx, r.q, namespace, account, unit)
}

func (r txReader) Transfer(ctx context.Context, ledger, namespace string, id uuid.UUID) (*LedgerTransfer, error) {
	return r.c.transfer(ctx, r.q, ledger, namespace, id)
}

func ledgerReader(ctx context.Context) (LedgerReader, error) {
	c, err := reader(ctx)
	if err != nil {
		return nil, err
	}
	l, ok := c.(LedgerReader)
	if !ok {
		return nil, fmt.Errorf("loom: %T reads no ledgers: it has to be a LedgerReader", c)
	}
	return l, nil
}

// Balance is what an account has, from inside a handler or reaction. In a unit of work it
// reads in the transaction that is under way, so it sees what was posted there before.
//
// It takes no lock: another transfer may change the balance until the unit of work has
// appended something. What an account must never go below is a min in the schema, which the
// transfer itself checks.
func Balance(ctx context.Context, namespace string, account AccountRef, unit string) (LedgerBalance, error) {
	c, err := ledgerReader(ctx)
	if err != nil {
		return LedgerBalance{}, err
	}
	return c.Balance(ctx, namespace, account, unit)
}

// Transfer is a transfer of a ledger with its steps, from inside a handler or reaction. It is
// nil if there is none with this id. It reads where Balance does, and takes no lock either.
func Transfer(ctx context.Context, ledger, namespace string, id uuid.UUID) (*LedgerTransfer, error) {
	c, err := ledgerReader(ctx)
	if err != nil {
		return nil, err
	}
	return c.Transfer(ctx, ledger, namespace, id)
}
