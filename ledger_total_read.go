package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// LedgerTotal is what a yearly total says of an account in one unit, in its smallest part.
type LedgerTotal struct {
	// Counted is what came in in that year, and TakenOff what of it failed or came back
	// since, in whatever year that was.
	Counted  int64 `json:"counted,string"`
	TakenOff int64 `json:"taken_off,string"`
	// Net is the difference of the two, and never below zero.
	Net int64 `json:"net,string"`
}

// TotalQuery asks for the total of one account in one year.
type TotalQuery struct {
	Namespace string
	Account   AccountRef
	// Total is the declared name, such as earnings.
	Total string
	// Unit is needed for a ledger whose transfers each say their own.
	Unit string
	// Year is the calendar year in the zone of the total. 0 is a year like the others.
	Year int
	// RecordedBy — see BalanceQuery.RecordedBy.
	RecordedBy *int64
}

// TotalsQuery asks for a page of the accounts that have a total in one year.
type TotalsQuery struct {
	Namespace     string
	Ledger, Total string
	Year          int
	// Unit leaves out the other units. Empty is all of them, a line for each.
	Unit string
	// Least leaves out the accounts whose net is smaller, in the smallest part of the unit.
	Least int64
	// Accounts are the only ones to look at, at most 1000. Nil is every account. A list with
	// nothing in it finds none.
	Accounts []AccountRef
	// RecordedBy — see BalanceQuery.RecordedBy.
	RecordedBy *int64
	// After is the last line of the page before, and is left empty for the first page.
	After AccountTotal
	// Limit is how many lines a page has at most, from 1 to 1000.
	Limit int
}

// AccountTotal is the total of an account.
type AccountTotal struct {
	Account LedgerAccount `json:"account"`
	Unit    string        `json:"unit"`
	LedgerTotal
}

// TotalChangesQuery asks for a page of the steps that changed one year of a total.
type TotalChangesQuery struct {
	Namespace     string
	Ledger, Total string
	Year          int
	// Account and Unit leave out the others. Nil and empty are all of them.
	Account AccountRef
	Unit    string
	// After is a position in the log: only what was recorded after it is listed. For the next
	// page it is the GlobalSeq of the last change.
	After int64
	// Limit is how many changes a page has at most, from 1 to 1000.
	Limit int
}

// TotalChange is a step of a transfer that changed a total.
type TotalChange struct {
	GlobalSeq  int64     `json:"global_seq"`
	TransferID uuid.UUID `json:"transfer_id"`
	// Version is which step of the transfer it is, from 1.
	Version int           `json:"version"`
	Step    TransferState `json:"step"`
	Account LedgerAccount `json:"account"`
	Unit    string        `json:"unit"`
	// Counted or TakenOff is what the step added to the total, and the other is zero.
	Counted  int64 `json:"counted,string"`
	TakenOff int64 `json:"taken_off,string"`
	// The dates are those of a StatementEntry. What is taken off has its own dates, which
	// may lie in a later year than the one that it changed.
	At         time.Time `json:"at"`
	CountsFrom time.Time `json:"counts_from"`
	RecordedAt time.Time `json:"recorded_at"`
}

// TotalNotFilledError refuses to read a total that was declared after transfers were
// posted, until loom ledger rebuild (Client.RebuildLedgers) has counted those.
type TotalNotFilledError struct{ Ledger, Total string }

func (e *TotalNotFilledError) Error() string {
	return fmt.Sprintf("total %s of ledger %s does not count all transfers yet, so it would be too small: run loom ledger rebuild", e.Total, e.Ledger)
}

// Total is what the transfers of a total brought into an account in one year, and what of it
// failed or came back. An account that has none in that year has nothing. With RecordedBy it
// is the answer that was given when the log had come that far.
//
// A handler or a policy uses the function Total, which reads in its transaction.
func (c *Client) Total(ctx context.Context, query TotalQuery) (LedgerTotal, error) {
	return c.total(ctx, c.db, query)
}

func (c *Client) total(ctx context.Context, q querier, query TotalQuery) (t LedgerTotal, err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("loom: total: %w", err)
		}
	}()
	a, unit, err := c.readsAccount(ctx, q, query.Namespace, query.Account, query.Unit, true)
	if err != nil {
		return t, err
	}
	l, d, err := c.totalOn(a, query.Total)
	if err != nil {
		return t, err
	}
	args := []any{c.reg.Service, query.Namespace, l.Name, d.Name, a.ID, unit, query.Year}
	page := `SELECT counted, taken_off FROM loom_ledger_totals WHERE ` + ledgerTotalKey + ` AND year=$7`
	if query.RecordedBy != nil {
		page = `SELECT ` + totalSums + ` FROM loom_ledger_total_steps WHERE ` + ledgerTotalKey + ` AND year=$7 AND global_seq<=$8`
		args = append(args, *query.RecordedBy)
	}
	var counted, takenOff *int64
	err = c.readTotal(ctx, q, d, page, "", args, []any{&counted, &takenOff}, func() {
		if counted != nil {
			t = ledgerTotal(*counted, *takenOff)
		}
	})
	return t, err
}

// Of a number of steps, no sum is more than that of all, which fits.
const totalSums = `CAST(SUM(counted) AS bigint) AS counted, CAST(SUM(taken_off) AS bigint) AS taken_off`

func ledgerTotal(counted, takenOff int64) LedgerTotal {
	return LedgerTotal{Counted: counted, TakenOff: takenOff, Net: counted - takenOff}
}

// totalOn is the total of that name that this build declares on the account.
func (c *Client) totalOn(a LedgerAccount, total string) (*LedgerDef, *LedgerTotalDef, error) {
	l, d, err := c.declaredTotal(a.Ledger, total)
	if err == nil && a.Name != d.On {
		err = fmt.Errorf("total %s of ledger %s is on %s, not on %s", d.Name, l.Name, d.On, a.Name)
	}
	return l, d, err
}

// declaredTotal is a total that this build declares.
func (c *Client) declaredTotal(ledger, total string) (*LedgerDef, *LedgerTotalDef, error) {
	for _, l := range c.reg.Ledgers {
		if l.Name != ledger {
			continue
		}
		d := l.total(total)
		if d == nil {
			return nil, nil, fmt.Errorf("ledger %s has no total %q in this build", ledger, total)
		}
		return l, d, nil
	}
	return nil, nil, fmt.Errorf("this build has no ledger %q", ledger)
}

// readTotal runs a query of a total, whose first four arguments are the service, the
// namespace, the ledger and the total, and calls add for each row that it scanned. The rule
// of the total is read in the same statement: it may stop being filled at any moment, and
// what is read then must not be taken for all there is. If there is no row, the pointers in into
// are nil once.
func (c *Client) readTotal(ctx context.Context, q querier, d *LedgerTotalDef, page, order string, args, into []any, add func()) error {
	rows, err := q.Query(ctx, `
		SELECT `+totalRuleColumns+`, page.*
		FROM loom_ledger_total_rules LEFT JOIN (`+page+`) AS page ON true
		WHERE loom_ledger_total_rules.service=$1 AND loom_ledger_total_rules.ledger=$3 AND loom_ledger_total_rules.total=$4`+order, args...)
	if missingTable(err) {
		return errNoLedger
	}
	if err != nil {
		return err
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		r, err := scanTotalRule(rows, into...)
		if err != nil {
			return err
		}
		if err := r.differs(d); err != nil {
			return err
		}
		if !r.filled {
			return &TotalNotFilledError{Ledger: args[2].(string), Total: d.Name}
		}
		found = true
		add()
	}
	if err := rows.Err(); err != nil {
		if missingTable(err) {
			return errNoLedger
		}
		return err
	}
	if !found {
		return fmt.Errorf("total %s: %w", d.Name, errNoLedger)
	}
	return nil
}

// pagesTotal is what Totals and TotalChanges check before they read.
func (c *Client) pagesTotal(ctx context.Context, namespace, ledger, total, unit string, limit int) (*LedgerDef, *LedgerTotalDef, error) {
	if _, err := c.readsLedger(ctx, c.db, ledger, namespace); err != nil {
		return nil, nil, err
	}
	l, d, err := c.declaredTotal(ledger, total)
	switch {
	case err != nil:
	case limit < 1 || limit > 1000:
		err = errors.New("the limit is from 1 to 1000")
	case !l.UnitPerTransfer && unit != "" && unit != l.Unit:
		err = fmt.Errorf("ledger %s counts in %s, not in %q", l.Name, l.Unit, unit)
	case unit != strings.TrimSpace(unit):
		err = fmt.Errorf("the unit %q has a space around it", unit)
	}
	return l, d, err
}

// totalAccount is the id of an account that is asked for in a total.
func (l *LedgerDef) totalAccount(d *LedgerTotalDef, ref AccountRef) (id uuid.UUID, err error) {
	if ref == nil {
		return id, errors.New("an account is missing")
	}
	a := ref.LoomAccount()
	if a.Ledger != l.Name || a.Name != d.On {
		return id, fmt.Errorf("total %s of ledger %s is on %s, not on %s", d.Name, l.Name, d.On, a)
	}
	for _, declared := range l.Accounts {
		if declared.Name == d.On && declared.HasID != (a.ID != uuid.Nil) {
			return id, fmt.Errorf("%s has an id that it should not have, or lacks one", a)
		}
	}
	return a.ID, nil
}

// Totals is a page of the accounts that have a total in one year, in the order of their id
// and unit: all of them, or those of a list, and only those with a net of Least or more. Go on
// with the last line as After, until a page is empty. An account that got nothing in that year
// is not in it, also if it is in the list. With RecordedBy it is the answer that was given when the log had come that far,
// which adds up the steps of the year.
//
// A page is as of the moment at which it is read. For pages that belong together
// while transfers go on, give each the same RecordedBy, such as Client.Head gave.
func (c *Client) Totals(ctx context.Context, query TotalsQuery) (out []AccountTotal, err error) {
	defer func() {
		if err != nil {
			out, err = nil, fmt.Errorf("loom: totals: %w", err)
		}
	}()
	l, d, err := c.pagesTotal(ctx, query.Namespace, query.Ledger, query.Total, query.Unit, query.Limit)
	if err == nil && query.Least < 0 {
		err = errors.New("the least net is zero or more: no total is below zero")
	}
	if err == nil && len(query.Accounts) > 1000 {
		err = errors.New("a list has at most 1000 accounts")
	}
	if err != nil {
		return nil, err
	}
	args := []any{c.reg.Service, query.Namespace, l.Name, d.Name}
	arg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	where := ` WHERE service=$1 AND namespace=$2 AND ledger=$3 AND total=$4 AND year=` + arg(query.Year) +
		` AND (account_id, unit) > (` + arg(query.After.Account.ID) + `, ` + arg(query.After.Unit) + `)`
	if query.Unit != "" {
		where += ` AND unit=` + arg(query.Unit)
	}
	if query.Accounts != nil {
		list := []string{"NULL"} // which nothing is equal to
		for _, ref := range query.Accounts {
			id, err := l.totalAccount(d, ref)
			if err != nil {
				return nil, err
			}
			list = append(list, arg(id))
		}
		where += ` AND account_id IN (` + strings.Join(list, ",") + `)`
	}
	least := arg(query.Least)
	page := `SELECT account_id, unit, counted, taken_off FROM loom_ledger_totals` + where + ` AND counted-taken_off>=` + least
	if query.RecordedBy != nil {
		page = `SELECT account_id, unit, ` + totalSums + ` FROM loom_ledger_total_steps` + where + ` AND global_seq<=` + arg(*query.RecordedBy) +
			` GROUP BY account_id, unit HAVING CAST(SUM(counted)-SUM(taken_off) AS bigint)>=` + least
	}
	page += ` ORDER BY account_id, unit LIMIT ` + arg(query.Limit)
	var id *uuid.UUID
	var unit *string
	var counted, takenOff *int64
	err = c.readTotal(ctx, c.db, d, page, ` ORDER BY page.account_id, page.unit`, args, []any{&id, &unit, &counted, &takenOff}, func() {
		if id != nil {
			out = append(out, AccountTotal{LedgerAccount{Ledger: l.Name, Name: d.On, ID: *id}, *unit, ledgerTotal(*counted, *takenOff)})
		}
	})
	return out, err
}

// TotalChanges is a page of the steps that were recorded after a position in the log and
// changed one year of a total, in the order in which they were recorded. So with the
// position up to which a form was filed, it finds what the form does not have. Go on with the
// GlobalSeq of the last change as After, until a page is empty.
func (c *Client) TotalChanges(ctx context.Context, query TotalChangesQuery) (out []TotalChange, err error) {
	defer func() {
		if err != nil {
			out, err = nil, fmt.Errorf("loom: total changes: %w", err)
		}
	}()
	l, d, err := c.pagesTotal(ctx, query.Namespace, query.Ledger, query.Total, query.Unit, query.Limit)
	if err != nil {
		return nil, err
	}
	args := []any{c.reg.Service, query.Namespace, l.Name, d.Name, query.Year, query.After, query.Limit}
	page := `
		SELECT global_seq, transfer_id, version, step AS taken, account_id, unit, counted, taken_off, at, counts_from, recorded_at
		FROM loom_ledger_total_steps
		WHERE service=$1 AND namespace=$2 AND ledger=$3 AND total=$4 AND year=$5 AND global_seq>$6`
	if query.Account != nil {
		id, err := l.totalAccount(d, query.Account)
		if err != nil {
			return nil, err
		}
		args = append(args, id)
		page += fmt.Sprintf(` AND account_id=$%d`, len(args))
	}
	if query.Unit != "" {
		args = append(args, query.Unit)
		page += fmt.Sprintf(` AND unit=$%d`, len(args))
	}
	page += ` ORDER BY global_seq LIMIT $7`
	var seq, counted, takenOff *int64
	var transfer, account *uuid.UUID
	var version *int
	var step, unit *string
	var at, countsFrom, recordedAt *time.Time
	into := []any{&seq, &transfer, &version, &step, &account, &unit, &counted, &takenOff, &at, &countsFrom, &recordedAt}
	err = c.readTotal(ctx, c.db, d, page, ` ORDER BY page.global_seq`, args, into, func() {
		if seq != nil {
			out = append(out, TotalChange{
				GlobalSeq: *seq, TransferID: *transfer, Version: *version, Step: TransferState(*step),
				Account: LedgerAccount{Ledger: l.Name, Name: d.On, ID: *account}, Unit: *unit,
				Counted: *counted, TakenOff: *takenOff, At: at.UTC(), CountsFrom: countsFrom.UTC(), RecordedAt: recordedAt.UTC(),
			})
		}
	})
	return out, err
}

func (r txReader) Total(ctx context.Context, query TotalQuery) (LedgerTotal, error) {
	return r.c.total(ctx, r.q, query)
}

// Total is what a yearly total says of an account, from inside a handler or reaction. In a
// unit of work it reads in the transaction that is under way, so it sees what was posted there before.
// It takes no lock, as Balance.
func Total(ctx context.Context, query TotalQuery) (LedgerTotal, error) {
	c, err := ledgerReader(ctx)
	if err != nil {
		return LedgerTotal{}, err
	}
	return c.Total(ctx, query)
}
