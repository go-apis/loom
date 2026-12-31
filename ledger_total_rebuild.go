package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/zone"
)

// ledgerPlace is an account by its order in the entries. Empty is before the first.
type ledgerPlace struct {
	namespace string
	id        uuid.UUID
}

// rebuildTotal writes a total for each account with entries, from where it is until it is filled. It leaves one that is
// filled alone, unless All is set.
func (c *Client) rebuildTotal(ctx context.Context, r *LedgerRebuild, o LedgerRebuildOptions) error {
	var at *ledgerPlace // the last account that this call wrote
	for {
		wrote, err := c.rebuildNext(ctx, r, o.All, at)
		if err != nil || wrote == nil {
			return err
		}
		at = wrote
		r.Accounts++
		if o.Progress != nil {
			if err := o.Progress(*r); err != nil {
				return err
			}
		}
	}
}

// rebuildNext writes the next account of a total. It answers nil if there is none, and the total is filled.
func (c *Client) rebuildNext(ctx context.Context, r *LedgerRebuild, all bool, last *ledgerPlace) (wrote *ledgerPlace, err error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err := c.lockLog(ctx, tx); err != nil {
		return nil, err
	}
	var at ledgerPlace
	rule, err := scanTotalRule(tx.QueryRow(ctx, `SELECT `+totalRuleColumns+`, filled_namespace, filled_account
		FROM loom_ledger_total_rules WHERE service=$1 AND ledger=$2 AND total=$3`, c.reg.Service, r.Ledger, r.Total), &at.namespace, &at.id)
	if err != nil {
		return nil, err
	}
	switch {
	case !rule.filled:
		// the store knows how far it is, from an earlier call or another one beside this. It
		// goes back to the start only if a step had to set the total aside, and then this
		// call would go round for as long as that happens
		if at == (ledgerPlace{}) && last != nil {
			return nil, errors.New("a step that it could not take has set it aside meanwhile: see the log of the service for the reason, and start again")
		}
	case !all:
		return nil, nil // before this call, or by another one beside it
	case last != nil:
		at = *last
	default:
		at = ledgerPlace{}
	}
	next, found, err := c.nextLedgerAccount(ctx, tx, r.Ledger, rule.account, at)
	if err != nil || !found && rule.filled {
		return nil, err
	}
	if found {
		if err := c.rebuildAccountTotal(ctx, tx, r.Ledger, &rule, next); err != nil {
			return nil, fmt.Errorf("account %s %s in namespace %s: %w", rule.account, next.id, next.namespace, err)
		}
		at, wrote = next, &next
	}
	if !rule.filled {
		if _, err := tx.Exec(ctx, `UPDATE loom_ledger_total_rules SET filled=$4, filled_namespace=$5, filled_account=$6
			WHERE service=$1 AND ledger=$2 AND total=$3`, c.reg.Service, r.Ledger, r.Total, !found, at.namespace, at.id); err != nil {
			return nil, err
		}
	}
	return wrote, tx.Commit(ctx)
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
		err = tx.QueryRow(ctx, `SELECT namespace FROM loom_ledger_entries WHERE service=$1 AND namespace>$2`+c.ofText("namespace")+` ORDER BY namespace LIMIT 1`,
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
	for _, table := range totalTables {
		if _, err := tx.Exec(ctx, `DELETE FROM `+table.name+` WHERE service=$1 AND namespace=$2 AND ledger=$3 AND total=$4 AND account_id=$5`,
			c.reg.Service, a.namespace, ledger, rule.name, a.id); err != nil {
			return err
		}
	}
	key := sqlArgs{c.reg.Service, a.namespace, ledger, rule.account, a.id}
	const page = 100
	pageArgs := slices.Clone(key)
	after := pageArgs.add(int64(0))
	const account = `n.service=$1 AND n.namespace=$2 AND n.ledger=$3 AND n.account=$4 AND n.account_id=$5`
	is, amount := rule.counted()
	counted := `SELECT n.global_seq, n.transfer_id, n.counts_from FROM loom_ledger_entries n WHERE ` + account + ` AND n.global_seq>` + after +
		` AND n.transfer IN (` + pageArgs.list(rule.transfers) + `) AND ` + is + fmt.Sprintf(` ORDER BY n.global_seq LIMIT %d`, page)
	for {
		years, last, err := c.countedYears(ctx, tx, z, counted, pageArgs)
		if err != nil {
			return err
		}
		if len(years) == 0 {
			break
		}
		pageArgs[len(key)] = last
		for year, transfers := range years {
			args := slices.Clone(key)
			total, in := args.add(rule.name), args.add(year)
			// n is the entry that counts, or one after it that takes off. A row there is only one that something has
			// given to another account
			if _, err := tx.Exec(ctx, `
				INSERT INTO loom_ledger_total_steps (service, namespace, ledger, total, year, global_seq, account_id, unit,
					transfer_id, version, step, counted, taken_off, at, counts_from, recorded_at)
				SELECT n.service, n.namespace, n.ledger, CAST(`+total+` AS text), CAST(`+in+` AS int), n.global_seq, n.account_id, n.unit,
					n.transfer_id, n.version, n.step, CASE WHEN `+is+` THEN `+amount+` ELSE 0 END, CASE WHEN `+is+` THEN 0 ELSE -n.balance END, n.at, n.counts_from, n.recorded_at
				FROM loom_ledger_entries n WHERE `+account+` AND n.transfer_id IN (`+args.list(transfers)+`) AND (`+is+` OR n.balance<0)
				ON CONFLICT (service, namespace, ledger, total, year, global_seq) DO UPDATE SET account_id=EXCLUDED.account_id, unit=EXCLUDED.unit,
					transfer_id=EXCLUDED.transfer_id, version=EXCLUDED.version, step=EXCLUDED.step, counted=EXCLUDED.counted, taken_off=EXCLUDED.taken_off,
					at=EXCLUDED.at, counts_from=EXCLUDED.counts_from, recorded_at=EXCLUDED.recorded_at`, args...); err != nil {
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

// counted is the condition for an entry n that the total counts, and its amount. Of a transfer
// between two accounts of one kind, only the receiver has such a one. The first step of a transfer changes
// the balance, pending or not, and the one that settles it changes what is available.
func (r *totalRule) counted() (is, amount string) {
	if r.step == TransferSettled {
		return `n.step='settled' AND n.available>0`, `n.available`
	}
	return `n.version=1 AND n.balance>0`, `n.balance`
}

// countedYears reads a page of entries that count, and gives their transfers by the year in which each counts.
func (c *Client) countedYears(ctx context.Context, tx Tx, z *zone.Zone, query string, args []any) (years map[int][]string, last int64, err error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	years = map[int][]string{}
	for rows.Next() {
		var transfer uuid.UUID
		var from time.Time
		if err := rows.Scan(&last, &transfer, &from); err != nil {
			return nil, 0, err
		}
		years[z.Year(from)] = append(years[z.Year(from)], transfer.String())
	}
	return years, last, rows.Err()
}
