package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/zone"
)

// LedgerRebuildOptions says what RebuildLedgers writes again.
type LedgerRebuildOptions struct {
	// Ledger and Total leave out the others. Empty is all of them.
	Ledger, Total string
	// All also writes the totals again that are filled already.
	All bool
	// Progress is called after each account, and once a total is done. An error of it stops
	// the rebuild. It must not wait for Close.
	Progress func(LedgerRebuild) error
}

// LedgerRebuild is how far a total has come.
type LedgerRebuild struct {
	Ledger string `json:"ledger"`
	Total  string `json:"total"`
	// Accounts are those that this call wrote.
	Accounts int `json:"accounts"`
	// Done is a total that is filled, and can be read.
	Done bool `json:"done"`
}

// RebuildLedgers fills the yearly totals that were declared after transfers were posted,
// from the entries of the ledger. It is what loom ledger rebuild does.
//
// It takes one account at a time, and computes and writes it in one transaction under the
// log lock. So transfers go on in between, and none is missed or counted twice: one that is
// posted before its account was written is in the entries, and one after it adds to what
// was written. It can be stopped at any moment. The next call goes on with the next
// account, and a total that is filled already is left alone, unless All is set. Totals
// that are filled can be read all the time.
//
// It goes by what the store keeps, so the build need not declare the ledger. It answers how far
// each total has come, also with an error.
func (c *Client) RebuildLedgers(ctx context.Context, o LedgerRebuildOptions) ([]LedgerRebuild, error) {
	ctx, leave, err := c.enter(ctx, "ledger rebuild")
	if err != nil {
		return nil, err
	}
	defer leave()
	out, err := c.totalsToRebuild(ctx, o)
	if err != nil {
		return nil, fmt.Errorf("loom: ledger rebuild: %w", err)
	}
	for i := range out {
		if err := c.rebuildTotal(ctx, &out[i], o); err != nil {
			return out, fmt.Errorf("loom: ledger rebuild: total %s of ledger %s, after %d accounts: %w", out[i].Total, out[i].Ledger, out[i].Accounts, err)
		}
	}
	return out, nil
}

func (c *Client) totalsToRebuild(ctx context.Context, o LedgerRebuildOptions) (out []LedgerRebuild, err error) {
	rows, err := c.db.Query(ctx, `SELECT ledger, total FROM loom_ledger_total_rules
		WHERE service=$1 AND ($2='' OR ledger=$2) AND ($3='' OR total=$3) ORDER BY ledger, total`, c.reg.Service, o.Ledger, o.Total)
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var r LedgerRebuild
			if err := rows.Scan(&r.Ledger, &r.Total); err != nil {
				return nil, err
			}
			out = append(out, r)
		}
		err = rows.Err()
	}
	if missingTable(err) || err == nil && len(out) == 0 {
		return nil, fmt.Errorf("the store has no such total of service %s: a total is there once Migrate of a build that declares it has run", c.reg.Service)
	}
	return out, err
}

// ledgerPlace is an account by its order in the entries. Empty is before the first.
type ledgerPlace struct {
	namespace string
	id        uuid.UUID
}

func (c *Client) rebuildTotal(ctx context.Context, r *LedgerRebuild, o LedgerRebuildOptions) error {
	var at ledgerPlace // the last account that this call wrote
	for {
		wrote, err := c.rebuildNext(ctx, r, o.All, &at)
		if err != nil {
			return err
		}
		if wrote {
			r.Accounts++
		}
		if o.Progress != nil && (wrote || r.Done) {
			if err := o.Progress(*r); err != nil {
				return err
			}
		}
		if r.Done {
			return nil
		}
	}
}

// rebuildNext writes the next account of a total, or finds that it is done.
func (c *Client) rebuildNext(ctx context.Context, r *LedgerRebuild, all bool, at *ledgerPlace) (wrote bool, err error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	if err := c.lockLog(ctx, tx); err != nil {
		return false, err
	}
	var kept ledgerPlace
	rule, err := scanTotalRule(tx.QueryRow(ctx, `SELECT `+totalRuleColumns+`, filled_namespace, filled_account
		FROM loom_ledger_total_rules WHERE service=$1 AND ledger=$2 AND total=$3`, c.reg.Service, r.Ledger, r.Total), &kept.namespace, &kept.id)
	if err != nil {
		return false, err
	}
	if rule.filled && !all {
		r.Done = true // before this call, or by another one beside it
		return false, nil
	}
	if !rule.filled {
		// the store knows how far it is, from an earlier call or another one beside this. It
		// goes back to the start only if a step had to set the total aside, and then this
		// call would go round for as long as that happens
		if kept == (ledgerPlace{}) && r.Accounts > 0 {
			return false, errors.New("a step that it could not take has set it aside meanwhile: see the log of the service for the reason, and start again")
		}
		*at = kept
	}
	next, found, err := c.nextLedgerAccount(ctx, tx, r.Ledger, rule.account, *at)
	if err != nil {
		return false, err
	}
	switch {
	case found:
		if err := c.rebuildAccountTotal(ctx, tx, r.Ledger, &rule, next); err != nil {
			return false, fmt.Errorf("account %s %s in namespace %s: %w", rule.account, next.id, next.namespace, err)
		}
		*at = next
	case rule.filled:
		r.Done = true
		return false, nil
	}
	if !rule.filled {
		if _, err := tx.Exec(ctx, `UPDATE loom_ledger_total_rules SET filled=$4, filled_namespace=$5, filled_account=$6
			WHERE service=$1 AND ledger=$2 AND total=$3`, c.reg.Service, r.Ledger, r.Total, !found, at.namespace, at.id); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	r.Done = !found
	return found, nil
}

// nextLedgerAccount finds the next account of that name with entries. An account whose first
// entry is written later, and which comes before this one, needs no rebuild: all its
// transfers were counted as they were posted. Each query is a look into the key of the entries.
func (c *Client) nextLedgerAccount(ctx context.Context, tx Tx, ledger, account string, after ledgerPlace) (next ledgerPlace, found bool, err error) {
	next = after
	if after.namespace != "" { // no namespace is empty
		err = tx.QueryRow(ctx, `SELECT account_id FROM loom_ledger_entries
			WHERE service=$1 AND namespace=$2 AND ledger=$3 AND account=$4 AND account_id>$5 ORDER BY account_id LIMIT 1`,
			c.reg.Service, after.namespace, ledger, account, after.id).Scan(&next.id)
		if !errors.Is(err, ErrNoRows) {
			return next, err == nil, err
		}
	}
	for {
		err = tx.QueryRow(ctx, `SELECT namespace FROM loom_ledger_entries WHERE service=$1 AND namespace>$2 ORDER BY namespace LIMIT 1`,
			c.reg.Service, next.namespace).Scan(&next.namespace)
		if errors.Is(err, ErrNoRows) {
			return after, false, nil
		}
		if err != nil {
			return after, false, err
		}
		err = tx.QueryRow(ctx, `SELECT account_id FROM loom_ledger_entries
			WHERE service=$1 AND namespace=$2 AND ledger=$3 AND account=$4 ORDER BY account_id LIMIT 1`,
			c.reg.Service, next.namespace, ledger, account).Scan(&next.id)
		if !errors.Is(err, ErrNoRows) {
			return next, err == nil, err
		}
	}
}

// rebuildAccountTotal computes the total of one account from its entries and puts it in
// place. The caller holds the log lock. It goes through the transfers that count a page at a
// time, so an account with many of them needs no more memory than one with few. The year of
// each is worked out here, as it is when a transfer is posted, and the database does the rest.
func (c *Client) rebuildAccountTotal(ctx context.Context, tx Tx, ledger string, rule *totalRule, a ledgerPlace) error {
	z, err := zone.Load(rule.zone)
	if err != nil {
		return err
	}
	for _, table := range []string{"loom_ledger_total_steps", "loom_ledger_totals"} {
		if _, err := tx.Exec(ctx, `DELETE FROM `+table+` WHERE service=$1 AND namespace=$2 AND ledger=$3 AND total=$4 AND account_id=$5`,
			c.reg.Service, a.namespace, ledger, rule.name, a.id); err != nil {
			return err
		}
	}
	const account = `n.service=$1 AND n.namespace=$2 AND n.ledger=$3 AND n.account=$4 AND n.account_id=$5`
	key := []any{c.reg.Service, a.namespace, ledger, rule.account, a.id}
	list := func(args []any, items []any) ([]any, string) {
		var in []string
		for _, item := range items {
			args = append(args, item)
			in = append(in, fmt.Sprintf("$%d", len(args)))
		}
		return args, strings.Join(in, ",")
	}
	// n is the entry that is counted. Of a transfer between two accounts of one kind, only the
	// receiver has more after it. The first step of a transfer changes the balance, pending
	// or not, and the one that settles it changes what is available.
	counts, amount := `n.version=1 AND n.balance>0`, `n.balance`
	if rule.step == TransferSettled {
		counts, amount = `n.step='settled' AND n.available>0`, `n.available`
	}
	var names []any
	for _, t := range rule.transfers {
		names = append(names, t)
	}
	const page = 100
	pageArgs, transfers := list(append(key[:5:5], int64(0)), names)
	for {
		years, last, err := c.countedYears(ctx, tx, z, `SELECT n.global_seq, n.counts_from FROM loom_ledger_entries n
			WHERE `+account+` AND n.global_seq>$6 AND n.transfer IN (`+transfers+`) AND `+counts+fmt.Sprintf(` ORDER BY n.global_seq LIMIT %d`, page), pageArgs)
		if err != nil {
			return err
		}
		if len(years) == 0 {
			break
		}
		pageArgs[5] = last
		for year, seqs := range years {
			args, in := list(append(key[:5:5], rule.name, year), seqs)
			// e is that entry, or one that takes off: it lowers the balance of the receiver.
			// Its year is that of n
			if _, err := tx.Exec(ctx, `
				INSERT INTO loom_ledger_total_steps (service, namespace, ledger, total, year, global_seq, account_id, unit,
					transfer_id, version, step, counted, taken_off, at, counts_from, recorded_at)
				SELECT e.service, e.namespace, e.ledger, CAST($6 AS text), CAST($7 AS int), e.global_seq, e.account_id, e.unit,
					e.transfer_id, e.version, e.step,
					CASE WHEN e.version=n.version THEN `+amount+` ELSE 0 END, CASE WHEN e.version=n.version THEN 0 ELSE -e.balance END,
					e.at, e.counts_from, e.recorded_at
				FROM loom_ledger_entries n
				JOIN loom_ledger_entries e ON e.service=n.service AND e.namespace=n.namespace AND e.ledger=n.ledger AND e.transfer_id=n.transfer_id
					AND e.account=n.account AND e.account_id=n.account_id AND (e.version=n.version OR e.version>n.version AND e.balance<0)
				WHERE `+account+` AND n.global_seq IN (`+in+`)`, args...); err != nil {
				return fmt.Errorf("the steps of %d: %w", year, err)
			}
		}
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO loom_ledger_totals (service, namespace, ledger, total, account_id, unit, year, counted, taken_off)
		SELECT service, namespace, ledger, total, account_id, unit, year, `+totalSums+`
		FROM loom_ledger_total_steps WHERE service=$1 AND namespace=$2 AND ledger=$3 AND total=$4 AND account_id=$5
		GROUP BY service, namespace, ledger, total, account_id, unit, year`,
		c.reg.Service, a.namespace, ledger, rule.name, a.id); err != nil {
		return fmt.Errorf("the sums, each of which has to fit 64 bits: %w", err)
	}
	return nil
}

// countedYears reads a page of entries, and gives their positions by the year in which each counts.
func (c *Client) countedYears(ctx context.Context, tx Tx, z *zone.Zone, query string, args []any) (years map[int][]any, last int64, err error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	years = map[int][]any{}
	for rows.Next() {
		var from time.Time
		if err := rows.Scan(&last, &from); err != nil {
			return nil, 0, err
		}
		years[z.Year(from)] = append(years[z.Year(from)], last)
	}
	return years, last, rows.Err()
}
