package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/zone"
)

// A yearly total has two tables (internal/postgres/ledger.go). loom_ledger_totals has the
// sums of an account, unit and year, which are only ever added to. loom_ledger_total_steps
// has the steps that they are the sums of. The year of a step that takes off is read from the
// row of the step that was counted: so it is the same one, whatever the date of either is and
// whichever build works it out.

// declaresTotals reports whether a ledger of the service has a total.
func (r *Registry) declaresTotals() bool {
	return slices.ContainsFunc(r.Ledgers, func(l *LedgerDef) bool { return len(l.Totals) > 0 })
}

// total is the declared total of that name, nil for none.
func (l *LedgerDef) total(name string) *LedgerTotalDef {
	for i := range l.Totals {
		if l.Totals[i].Name == name {
			return &l.Totals[i]
		}
	}
	return nil
}

// totalRule is a total as the store keeps it.
type totalRule struct {
	name, account string
	step          TransferState
	zone          string
	transfers     []string
	// filled is false for a total that was declared after transfers were posted, until
	// RebuildLedgers has counted those. No number of it is given until then.
	filled bool
}

const totalRuleColumns = `total, account, step, zone, transfers, filled`

func scanTotalRule(row interface{ Scan(...any) error }, more ...any) (r totalRule, err error) {
	var transfers string
	if err = row.Scan(append([]any{&r.name, &r.account, &r.step, &r.zone, &transfers, &r.filled}, more...)...); err != nil {
		return r, err
	}
	if err = json.Unmarshal([]byte(transfers), &r.transfers); err != nil {
		err = fmt.Errorf("the transfers of total %s: %w", r.name, err)
	}
	return r, err
}

// counts reports whether the total counts a transfer of that name into that account.
func (r *totalRule) counts(transfer, to string) bool {
	return r.account == to && slices.Contains(r.transfers, transfer)
}

// differs is an error if the build declares another rule under the name of the total.
func (r *totalRule) differs(d *LedgerTotalDef) error {
	declared := slices.Sorted(slices.Values(d.Transfers))
	if r.account == d.On && r.step == d.Step && r.zone == d.Zone && slices.Equal(r.transfers, declared) {
		return nil
	}
	return fmt.Errorf("the store keeps total %s on %s by year(%q) { %s %s }, and this build declares it on %s by year(%q) { %s %s }. A total does not change: declare another one instead",
		r.name, r.account, r.zone, r.step, strings.Join(r.transfers, ", "), d.On, d.Zone, d.Step, strings.Join(declared, ", "))
}

// keptTotals are the totals of a ledger as the store keeps them, in the order in which
// every transaction changes their rows.
func (c *Client) keptTotals(ctx context.Context, q querier, ledger string) (rules []totalRule, err error) {
	rows, err := q.Query(ctx, `SELECT `+totalRuleColumns+` FROM loom_ledger_total_rules WHERE service=$1 AND ledger=$2 ORDER BY total`, c.reg.Service, ledger)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		r, err := scanTotalRule(rows)
		if err != nil {
			return nil, err
		}
		rules = append(rules, r)
	}
	return rules, rows.Err()
}

// migrateTotals writes the totals that the store does not have. One that it has stays as it
// is, also if this build does not declare it: its schema may be an older one. The
// caller holds the log lock, so each transfer is posted either before the total is there, and
// is then found by RebuildLedgers, or after it, and is then counted.
func (c *Client) migrateTotals(ctx context.Context, tx Tx, l *LedgerDef) error {
	if len(l.Totals) == 0 {
		return nil
	}
	rules, err := c.keptTotals(ctx, tx, l.Name)
	if err != nil {
		return err
	}
	posted, err := c.ledgerPosted(ctx, tx, l)
	if err != nil {
		return err
	}
	for i := range l.Totals {
		d := &l.Totals[i]
		if at := slices.IndexFunc(rules, func(r totalRule) bool { return r.name == d.Name }); at >= 0 {
			if err := rules[at].differs(d); err != nil {
				return err
			}
			continue
		}
		if _, err := zone.Load(d.Zone); err != nil {
			return fmt.Errorf("total %s: %w", d.Name, err)
		}
		transfers, err := json.Marshal(slices.Sorted(slices.Values(d.Transfers)))
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO loom_ledger_total_rules (service, ledger, total, account, step, zone, transfers, filled)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
			c.reg.Service, l.Name, d.Name, d.On, string(d.Step), d.Zone, string(transfers), !posted); err != nil {
			return err
		}
		if posted {
			c.log.WarnContext(ctx, "loom: a new total cannot be read until loom ledger rebuild has filled it", "ledger", l.Name, "total", d.Name)
		}
	}
	_, err = tx.Exec(ctx, `UPDATE loom_ledgers SET totals=true WHERE service=$1 AND name=$2`, c.reg.Service, l.Name)
	return err
}

// checkTotals refuses a build that declares another rule under a name that the store has.
func (c *Client) checkTotals(ctx context.Context, l *LedgerDef) error {
	rules, err := c.keptTotals(ctx, c.db, l.Name)
	if err != nil {
		return err
	}
	for i := range rules {
		if d := l.total(rules[i].name); d != nil {
			if err := rules[i].differs(d); err != nil {
				return err
			}
		}
	}
	return nil
}

// countPosted counts a new transfer in the totals that count it at once, and refuses one for
// which a total has no room, now or once it settles, since nothing may refuse a settle. The
// entries and balances are written already.
func (c *Client) countPosted(ctx context.Context, tx Tx, rules []totalRule, p *posting, e ledgerEntry) error {
	for i := range rules {
		r := &rules[i]
		if !r.counts(p.transfer.Name, p.to.Name) {
			continue
		}
		fits, err := true, error(nil)
		now := r.step == TransferPending || p.transfer.Instant
		if now {
			fits, err = c.countInTotal(ctx, tx, r, p.to, e, p.amount)
		}
		if err == nil && fits && (r.step == TransferSettled || !r.filled) {
			fits, err = c.totalHasRoom(ctx, tx, r, p.to, e, now)
		}
		if err != nil {
			return err
		}
		if !fits {
			return &LedgerRangeError{Account: p.to, Unit: p.unit, Amount: p.amount, Total: r.name}
		}
	}
	return nil
}

// countStep changes the totals by a later step of a transfer: what settles is counted where
// that counts, and what fails or comes back is taken off where the transfer was counted.
func (c *Client) countStep(ctx context.Context, tx Tx, rules []totalRule, l *LedgerDef, was *transferSoFar, to TransferState, e ledgerEntry, amount int64) error {
	first := was.steps[0]
	account := LedgerAccount{Ledger: l.Name, Name: first.To, ID: first.ToID}
	for i := range rules {
		r := &rules[i]
		if !r.counts(first.Transfer, first.To) {
			continue
		}
		if to == TransferSettled {
			if r.step != TransferSettled {
				continue
			}
			fits, err := c.countInTotal(ctx, tx, r, account, e, amount)
			if err == nil && !fits {
				err = c.setTotalAside(ctx, tx, r, account, "what it counts in the year does not fit 64 bits")
			}
			if err != nil {
				return err
			}
			continue
		}
		counted := &first
		if r.step == TransferSettled {
			if counted = was.settledBy(l); counted == nil {
				continue // it failed before it was counted
			}
		}
		if err := c.takeOffTotal(ctx, tx, r, account, e, amount, counted); err != nil {
			return err
		}
	}
	return nil
}

// settledBy is the step that settled the transfer, nil if none did.
func (was *transferSoFar) settledBy(l *LedgerDef) *transferStep {
	for i := range was.steps {
		if was.steps[i].evt.Type == l.Settle.Event {
			return &was.steps[i]
		}
	}
	return nil
}

const ledgerTotalKey = `service=$1 AND namespace=$2 AND ledger=$3 AND total=$4 AND account_id=$5 AND unit=$6`

func (c *Client) totalKey(r *totalRule, a LedgerAccount, e ledgerEntry) []any {
	return []any{c.reg.Service, e.evt.Namespace, a.Ledger, r.name, a.ID, e.unit}
}

// countInTotal adds what a step counts to the year of its date. It is false if the sum would
// not fit 64 bits, and nothing is counted then.
func (c *Client) countInTotal(ctx context.Context, tx Tx, r *totalRule, a LedgerAccount, e ledgerEntry, amount int64) (fits bool, err error) {
	z, err := zone.Load(r.zone)
	if err != nil { // this Loom has older zones than the one that declared the total
		return true, c.setTotalAside(ctx, tx, r, a, err.Error())
	}
	year := z.Year(e.countsFrom)
	key := append(c.totalKey(r, a, e), year)
	if _, err := tx.Exec(ctx, `
		INSERT INTO loom_ledger_totals (service, namespace, ledger, total, account_id, unit, year)
		VALUES ($1,$2,$3,$4,$5,$6,$7)
		ON CONFLICT DO NOTHING`, key...); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, `UPDATE loom_ledger_totals SET counted=counted+$8 WHERE `+ledgerTotalKey+` AND year=$7 AND counted<=$9`,
		append(key, amount, math.MaxInt64-amount)...)
	if err != nil || tag.RowsAffected() != 1 {
		return false, err
	}
	return true, c.addTotalStep(ctx, tx, key, e, amount, 0)
}

// takeOffTotal takes off what failed or came back, in the year in which the transfer was
// counted.
func (c *Client) takeOffTotal(ctx context.Context, tx Tx, r *totalRule, a LedgerAccount, e ledgerEntry, amount int64, counted *transferStep) error {
	key := c.totalKey(r, a, e)
	// no zone is more than a day from UTC, and with the year this is a look into the index
	utc := counted.CountsFrom.UTC().Year()
	var year int
	err := tx.QueryRow(ctx, `SELECT year FROM loom_ledger_total_steps
		WHERE `+ledgerTotalKey+` AND year IN ($7,$8,$9) AND global_seq=$10`,
		append(key, utc-1, utc, utc+1, counted.evt.GlobalSeq)...).Scan(&year)
	if errors.Is(err, ErrNoRows) {
		if !r.filled {
			return nil // RebuildLedgers has not come to the account yet, and will find both steps
		}
		return c.setTotalAside(ctx, tx, r, a, "the step that was counted is missing")
	}
	if err != nil {
		return err
	}
	key = append(key, year)
	tag, err := tx.Exec(ctx, `UPDATE loom_ledger_totals SET taken_off=taken_off+$8 WHERE `+ledgerTotalKey+` AND year=$7 AND taken_off<=counted-$8`,
		append(key, amount)...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return c.setTotalAside(ctx, tx, r, a, "more would be taken off than was counted")
	}
	return c.addTotalStep(ctx, tx, key, e, 0, amount)
}

// addTotalStep records which step changed the total.
func (c *Client) addTotalStep(ctx context.Context, tx Tx, key []any, e ledgerEntry, counted, takenOff int64) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO loom_ledger_total_steps (service, namespace, ledger, total, account_id, unit, year,
			counted, taken_off, global_seq, transfer_id, version, step, at, counts_from, recorded_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`,
		append(key[:7:7], counted, takenOff, e.evt.GlobalSeq, e.evt.AggregateID, e.evt.Version, e.step, e.at, e.countsFrom, e.evt.At)...)
	return err
}

// totalHasRoom reports whether a transfer that has just been posted leaves room in each year
// that it can reach: for what the year has counted, and for all that waits to settle and can
// reach it too. That is its own year if it is counted now. If it waits, it is that one and all
// later ones, since no step counts from an earlier date than the one before it. Only if the
// clocks are about to be put back over the new year is the year before asked too. So every
// settle of a transfer that was posted since the total was declared fits.
//
// The rows of the total and of the balance answer it nearly always: all that waits is no less
// than what can reach a year. If that has no room, or RebuildLedgers has not come to the
// account yet, the entries of the account say it exactly.
func (c *Client) totalHasRoom(ctx context.Context, tx Tx, r *totalRule, a LedgerAccount, e ledgerEntry, now bool) (bool, error) {
	z, err := zone.Load(r.zone)
	if err != nil {
		return true, nil // see countInTotal
	}
	year := z.Year(e.countsFrom)
	if !now {
		year = z.EarliestYear(e.countsFrom)
	}
	var whole bool
	var most, pending int64
	if err := tx.QueryRow(ctx, `
		SELECT (SELECT filled OR filled_namespace>$2 OR filled_namespace=$2 AND filled_account>=$5
				FROM loom_ledger_total_rules WHERE service=$1 AND ledger=$3 AND total=$4),
			COALESCE((SELECT MAX(counted) FROM loom_ledger_totals WHERE `+ledgerTotalKey+` AND year>=$8), 0), pending_in
		FROM loom_ledger_balances WHERE service=$1 AND namespace=$2 AND ledger=$3 AND account=$7 AND account_id=$5 AND unit=$6`,
		append(c.totalKey(r, a, e), a.Name, year)...).Scan(&whole, &most, &pending); err != nil {
		return false, err
	}
	if whole && most <= math.MaxInt64-max(pending, 0) {
		return true, nil
	}

	rows, err := tx.Query(ctx, `SELECT transfer, transfer_id, version, step, balance, available, pending_in, counts_from FROM loom_ledger_entries
		WHERE `+ledgerBalanceKey+` ORDER BY global_seq`, c.reg.Service, e.evt.Namespace, a.Ledger, a.Name, a.ID, e.unit)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	type waiting struct {
		year   int // the earliest that it can reach
		amount uint64
	}
	counted, waits := map[int]uint64{year: 0}, map[uuid.UUID]waiting{}
	for rows.Next() {
		var transfer, step string
		var id uuid.UUID
		var version int
		var balance, available, in int64
		var from time.Time
		if err := rows.Scan(&transfer, &id, &version, &step, &balance, &available, &in, &from); err != nil {
			return false, err
		}
		if !slices.Contains(r.transfers, transfer) {
			continue
		}
		by := int64(0) // as rebuildAccountTotal counts
		if r.step == TransferPending && version == 1 {
			by = balance
		} else if r.step == TransferSettled && step == string(TransferSettled) {
			by = available
		}
		// a sum that is past 64 bits already stays there
		if in := z.Year(from); by > 0 && counted[in] <= math.MaxInt64 {
			counted[in] += uint64(by)
		}
		switch {
		case r.step != TransferSettled:
		case in > 0:
			waits[id] = waiting{z.EarliestYear(from), uint64(in)}
		case in < 0:
			delete(waits, id)
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	for y, sum := range counted {
		if y < year || now && y > year {
			continue
		}
		for _, w := range waits { // all of them are no more than the balance has pending
			if w.year <= y {
				sum += w.amount
			}
		}
		if sum > math.MaxInt64 {
			return false, nil
		}
	}
	return true, nil
}

// setTotalAside is for a step that a total cannot take. A step reports what has happened, and
// a total never refuses it. So the step is recorded, and the total is not read until
// RebuildLedgers has filled it again. That is only so after something other than Loom has
// changed its rows, for a total that was added with history that does not fit it, or in a
// build whose time zones are older than the total's.
func (c *Client) setTotalAside(ctx context.Context, tx Tx, r *totalRule, a LedgerAccount, why string) error {
	c.log.ErrorContext(ctx, "loom: a total cannot be read any more until loom ledger rebuild has filled it again", "ledger", a.Ledger, "total", r.name, "account", a.String(), "why", why)
	_, err := tx.Exec(ctx, `UPDATE loom_ledger_total_rules SET filled=false, filled_namespace='', filled_account=$4 WHERE service=$1 AND ledger=$2 AND total=$3`,
		c.reg.Service, a.Ledger, r.name, uuid.Nil)
	return err
}
