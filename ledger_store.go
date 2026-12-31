package loom

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

// ledgerLimit is how far from zero a new transfer may take a counter: half of
// what 64 bits hold. It is not for MovedIn and MovedOut, which may use all 64
// bits.
const ledgerLimit = 1<<62 - 1

// ledgerCounters is what the store counts for one account and unit, or what a
// step adds to it. PendingOut is on its way out, and has left the other two
// already. PendingIn is on its way in, and is in Balance already.
//
// MovedIn and MovedOut are all that ever came in and went out, pending or
// settled, less what failed or came back. Balance is always the difference of
// the two. They are what makes room for returns: a settled transfer is in no
// other counter any more, and may still come back years later. Whatever comes
// back, in any order, Available and Balance stay between -MovedOut and MovedIn, and
// these two only fall. So as long as they fit, each later step does.
type ledgerCounters struct {
	Available, Balance, PendingIn, PendingOut, MovedIn, MovedOut int64
}

// list is the counters in the order of the columns.
func (n ledgerCounters) list() [6]int64 {
	return [6]int64{n.Available, n.Balance, n.PendingIn, n.PendingOut, n.MovedIn, n.MovedOut}
}

// ledgerChange is what a step does to one of its two accounts.
type ledgerChange struct {
	account LedgerAccount
	by      ledgerCounters
	// minimum is what the step may not take Available below, nil for none
	minimum *int64
}

// guarded is a change that a held account refuses: a new transfer out of one that has a
// minimum. Whether it has enough is not known until loom ledger rebuild has put its balance right.
func (ch ledgerChange) guarded() bool { return ch.minimum != nil && ch.by.Available < 0 }

// byKey is the order in which every transaction changes balances.
func byKey(a, b ledgerChange) int {
	return cmp.Or(cmp.Compare(a.account.Name, b.account.Name), bytes.Compare(a.account.ID[:], b.account.ID[:]))
}

// ledgerEntry is the step that changes belong to.
type ledgerEntry struct {
	evt *Event
	// transfer is the declared name, such as Pay
	transfer, step, unit string
	at, countsFrom       time.Time
	// replaces is the transfer that this one is posted in place of, uuid.Nil for none
	replaces uuid.UUID
	// reported is a step that says what has happened already. No limit refuses it
	reported bool
}

const ledgerBalanceKey = `service=$1 AND namespace=$2 AND ledger=$3 AND account=$4 AND account_id=$5 AND unit=$6`

// The row is changed only where each sum stays in its bounds and above the
// minimum, in the statement that adds. The bounds are for the counter as it is,
// not for the sum: PostgreSQL would stop at a sum that is too large, and SQLite
// would go on with a float.
const addToBalanceSQL = `
	UPDATE loom_ledger_balances SET
		available=available+$7, balance=balance+$8, pending_in=pending_in+$9, pending_out=pending_out+$10,
		moved_in=moved_in+$11, moved_out=moved_out+$12
	WHERE ` + ledgerBalanceKey + `
	  AND available BETWEEN $13 AND $14 AND balance BETWEEN $15 AND $16
	  AND pending_in BETWEEN $17 AND $18 AND pending_out BETWEEN $19 AND $20
	  AND moved_in BETWEEN $21 AND $22 AND moved_out BETWEEN $23 AND $24
	  AND (held IS NULL OR $25)`

const insertEntrySQL = `
	INSERT INTO loom_ledger_entries (service, namespace, ledger, account, account_id, unit,
		available, balance, pending_in, pending_out, moved_in, moved_out,
		global_seq, transfer_id, transfer, version, step, at, counts_from, recorded_at, replaces)
	VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21)`

// keptReplaces is how an entry has the transfer that its own replaces: null for none.
func keptReplaces(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

// writeLedgerStep writes the entries of a step and adds them to the balances. The caller
// holds the log lock and has appended the event. The changes are made in the order of
// their keys, so two units of work that share accounts lock them in one order.
//
// The limit of a new transfer leaves room for all that can come after it. So a step that
// reports what has happened is bounded by the 64 bits alone, and only for a balance that
// something else has changed.
//
// With a gate on ctx, a new transfer that one account refuses is still asked of the other one
// (refusedAccounts). The caller rolls all of it back.
func (c *Client) writeLedgerStep(ctx context.Context, tx Tx, e ledgerEntry, changes []ledgerChange) error {
	slices.SortFunc(changes, byKey)
	var refused refusedAccounts
	for _, ch := range changes {
		key := []any{c.reg.Service, e.evt.Namespace, ch.account.Ledger, ch.account.Name, ch.account.ID, e.unit}
		// a row that is not there yet is put in at zero, so the first debit of
		// an account is checked like any other
		if _, err := tx.Exec(ctx, `
			INSERT INTO loom_ledger_balances (service, namespace, ledger, account, account_id, unit)
			VALUES ($1,$2,$3,$4,$5,$6)
			ON CONFLICT DO NOTHING`, key...); err != nil {
			return err
		}
		args := key[:len(key):len(key)]
		for _, by := range ch.by.list() {
			args = append(args, by)
		}
		for _, room := range ch.room(e.reported) {
			args = append(args, room[0], room[1])
		}
		args = append(args, !ch.guarded())
		tag, err := tx.Exec(ctx, addToBalanceSQL, args...)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			err := c.ledgerRefusal(ctx, tx, key, e, ch)
			if ledgerGate(ctx) == nil || !refused.add(err) {
				return err
			}
			continue
		}
		if _, err := tx.Exec(ctx, insertEntrySQL,
			append(args[:12:12], e.evt.GlobalSeq, e.evt.AggregateID, e.transfer, e.evt.Version, e.step, e.at, e.countsFrom, e.evt.At, keptReplaces(e.replaces))...); err != nil {
			return err
		}
	}
	return refused.orNil()
}

// room is between what each counter must be for the change to be made.
func (ch ledgerChange) room(reported bool) (room [6][2]int64) {
	for i, by := range ch.by.list() {
		limit := int64(ledgerLimit)
		if i >= 4 || reported { // MovedIn and MovedOut may always use them all
			limit = math.MaxInt64
		}
		low, high := ledgerRoom(by, limit)
		if i == 0 && ch.minimum != nil {
			// by is below zero here, and a minimum is zero or more
			if *ch.minimum > math.MaxInt64+by {
				low, high = 0, -1 // no number is enough, and none is between these
			} else {
				low = max(low, *ch.minimum-by)
			}
		}
		room[i] = [2]int64{low, high}
	}
	return room
}

// ledgerRoom is between what a counter must be for by to be added, so that the sum
// is not past the limit. Only the side that it moves to counts: an account that steps
// from outside took past the limit may still be brought back.
func ledgerRoom(by, limit int64) (low, high int64) {
	switch {
	case by < 0:
		return -limit - by, math.MaxInt64
	case by > 0:
		return math.MinInt64, limit - by
	}
	return math.MinInt64, math.MaxInt64
}

// ledgerRefusal says why the row was not changed. The unit of work still holds
// the log lock, so the row is as the statement found it.
func (c *Client) ledgerRefusal(ctx context.Context, tx Tx, key []any, e ledgerEntry, ch ledgerChange) error {
	if e.reported {
		return fmt.Errorf("the balance of %s has no room for a step that was reported: it is not the sum of its entries, as something other than Loom has changed it. Run loom ledger verify, and loom ledger rebuild", ch.account)
	}
	var available int64
	var held bool
	if err := tx.QueryRow(ctx, `SELECT available, held IS NOT NULL FROM loom_ledger_balances WHERE `+ledgerBalanceKey, key...).Scan(&available, &held); err != nil {
		return fmt.Errorf("the balance of %s was not changed: %w", ch.account, err)
	}
	if held && ch.guarded() {
		return &AccountHeldError{Account: ch.account, Unit: e.unit}
	}
	return ch.refusal(e.unit, available)
}

// refusal says why a new transfer has no room in an account with so much available.
func (ch ledgerChange) refusal(unit string, available int64) error {
	// a minimum is zero or more, so what is above it is a number that fits
	if ch.minimum != nil && (available < *ch.minimum || available-*ch.minimum < -ch.by.Available) {
		return &InsufficientError{Account: ch.account, Unit: unit, Available: available, Asked: -ch.by.Available, Min: *ch.minimum}
	}
	return &LedgerRangeError{Account: ch.account, Unit: unit, Amount: max(ch.by.Balance, -ch.by.Balance)}
}

// errNoLedger is a ledger that Migrate has not written to this store.
var errNoLedger = errors.New("the store does not have it: run Migrate")

// missingTable reports a table that the store does not have.
func missingTable(err error) bool {
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		return pg.Code == "42P01"
	}
	return err != nil && strings.Contains(err.Error(), "no such table: loom_ledger")
}

// keepsLedgers reports whether this build declares a ledger, or its store has one of its service. Another
// build may have posted there, as before a rollback or beside this one in the first rollout of a ledger. That there
// is one is remembered, as no declaration is ever taken away. That there is none may change at any moment: whoever
// needs to know of what they have read asks after they have read it.
func (c *Client) keepsLedgers(ctx context.Context, q querier) (bool, error) {
	if len(c.reg.Ledgers) > 0 || c.ledgerFound.Load() {
		return true, nil
	}
	look := `SELECT EXISTS (SELECT 1 FROM loom_ledger_accounts WHERE service=$1)`
	if c.pool != nil && !c.knowsLedgerTables() {
		look = maybeLedgerLook
	}
	var found bool
	if err := q.QueryRow(ctx, look, c.reg.Service).Scan(&found); err != nil {
		if c.pool == nil && missingTable(err) {
			return false, nil
		}
		return false, fmt.Errorf("loom: whether the store has a ledger: %w", err)
	}
	if c.pool == nil {
		c.ledgerAccounts.Store(true)
	}
	if found {
		c.ledgerFound.Store(true)
	}
	return found, nil
}

// maybeLedgerLook is one statement for a store that may not have the table. PostgreSQL would refuse one that names it, and write that to its
// log for each request. So the name is in a text, which it only runs if the table is there, and which answers nothing if there is no row.
const maybeLedgerLook = `SELECT CASE WHEN to_regclass('loom_ledger_accounts') IS NULL THEN false
	ELSE query_to_xml(format('SELECT 1 FROM loom_ledger_accounts WHERE service=%L LIMIT 1', $1::text), false, true, '')::text <> '' END`

// ledgerLook is the same as a condition within another statement, whose $1 is the service. SQLite refuses one that names a missing
// table. So as long as this client has not seen the table there, one that is there now counts as a ledger.
func (c *Client) ledgerLook() string {
	switch {
	case c.pool == nil && !c.ledgerAccounts.Load():
		return `EXISTS (SELECT 1 FROM sqlite_schema WHERE type='table' AND name='loom_ledger_accounts')`
	case c.pool != nil && !c.knowsLedgerTables():
		return `(` + maybeLedgerLook + `)`
	}
	return `EXISTS (SELECT 1 FROM loom_ledger_accounts WHERE service=$1)`
}

// knowsLedgerTables says whether the store has the tables of ledgers as far as this client knows, for a ledger of any service. Nothing
// takes them away.
func (c *Client) knowsLedgerTables() bool { return len(c.reg.Ledgers) > 0 || c.ledgerTables.Load() }

// ledgerTablesThere is whether it has them. A first Migrate makes one after the other.
const ledgerTablesThere = `(to_regclass('loom_ledger_accounts') IS NOT NULL AND to_regclass('loom_ledger_pending') IS NOT NULL)`

// timersArmed counts the timers of the service, and has the same statement say whether the store has the tables of ledgers, so that
// ledgersPending may name them.
func (c *Client) timersArmed(ctx context.Context) (n int64, err error) {
	if c.knowsLedgerTables() {
		err = c.db.QueryRow(ctx, `SELECT count(*) FROM loom_timers WHERE service=$1`, c.reg.Service).Scan(&n)
		return n, err
	}
	var there bool
	err = c.db.QueryRow(ctx, `SELECT count(*), `+ledgerTablesThere+` FROM loom_timers WHERE service=$1`, c.reg.Service).Scan(&n, &there)
	if err == nil && there {
		c.ledgerTables.Store(true)
	}
	return n, err
}

// ledgersPending counts the transfers of the service that are pending. kept is false if the store has no ledger of it. It
// is a part of the statement that counts the effects, so that a service without a ledger sends no more than that. Ask timersArmed first.
func (c *Client) ledgersPending(ctx context.Context, effectsRunning, effectsFailed *int64) (waiting int64, kept bool, err error) {
	ledgers := `false, 0`
	if c.knowsLedgerTables() {
		ledgers = `EXISTS (SELECT 1 FROM loom_ledger_accounts WHERE service=$1), (SELECT count(*) FROM loom_ledger_pending WHERE service=$1)`
	}
	err = c.db.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status='running'), count(*) FILTER (WHERE status='failed'), `+ledgers+`
		FROM loom_effects WHERE service=$1 AND status <> 'done'`, c.reg.Service).Scan(effectsRunning, effectsFailed, &kept, &waiting)
	return waiting, kept || len(c.reg.Ledgers) > 0, noLedgerError("pending transfers", err)
}

// keptLedger is a ledger's declaration as the store keeps it.
type keptLedger struct {
	unit    string
	scale   int
	release int64
	// totals is set once a build has declared a total of the ledger, whether this one does
	// or not
	totals bool
}

func (k keptLedger) counts(l *LedgerDef) bool { return k.unit == l.Unit && k.scale == l.Scale }

func (k keptLedger) differs(l *LedgerDef) error {
	return fmt.Errorf("the store counts it in %s with %d decimals, and this build declares %s with %d. The amounts that are stored would mean others: declare another ledger instead",
		k.unit, k.scale, l.Unit, l.Scale)
}

func (c *Client) keptLedger(ctx context.Context, q querier, l *LedgerDef) (k keptLedger, err error) {
	err = q.QueryRow(ctx, `SELECT unit, scale, release, totals FROM loom_ledgers WHERE service=$1 AND name=$2`,
		c.reg.Service, l.Name).Scan(&k.unit, &k.scale, &k.release, &k.totals)
	if errors.Is(err, ErrNoRows) || missingTable(err) {
		err = errNoLedger
	}
	return k, err
}

// keptMinimum is the minimum of an account as the store keeps it, nil for none.
func (c *Client) keptMinimum(ctx context.Context, q querier, ledger, account string) (minimum *int64, err error) {
	err = q.QueryRow(ctx, `SELECT minimum FROM loom_ledger_accounts WHERE service=$1 AND ledger=$2 AND account=$3`,
		c.reg.Service, ledger, account).Scan(&minimum)
	if errors.Is(err, ErrNoRows) {
		err = errNoLedger
	}
	return minimum, err
}

// ledgerPosted reports whether the store has a transfer of the ledger. The
// entries count as well as the log: amounts without their events, which only a
// Loom that knows no ledgers could leave, are amounts all the same.
func (c *Client) ledgerPosted(ctx context.Context, q querier, l *LedgerDef) (posted bool, err error) {
	err = q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_events WHERE service=$1 AND aggregate_type=$2)
		OR EXISTS (SELECT 1 FROM loom_ledger_entries WHERE service=$1 AND ledger=$2)`,
		c.reg.Service, l.Name).Scan(&posted)
	return posted, err
}

// migrateLedgers writes the declaration of each ledger, which every build then
// obeys. It holds the log lock, as a transfer does, so no transfer is posted
// between the check and the change. A build whose release is older than the one
// that wrote the declaration changes nothing of it: a rollback keeps the minimums.
func (c *Client) migrateLedgers(ctx context.Context) error {
	if len(c.reg.Ledgers) == 0 {
		return nil
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := c.lockLog(ctx, tx); err != nil {
		return err
	}
	for _, l := range c.reg.Ledgers {
		if err := c.migrateLedger(ctx, tx, l); err != nil {
			return fmt.Errorf("loom: ledger %s: %w", l.Name, err)
		}
	}
	return tx.Commit(ctx)
}

func (c *Client) migrateLedger(ctx context.Context, tx Tx, l *LedgerDef) error {
	kept, err := c.keptLedger(ctx, tx, l)
	if err != nil && !errors.Is(err, errNoLedger) {
		return err
	}
	older := err == nil && c.release != 0 && c.release < kept.release
	if err == nil && !kept.counts(l) {
		posted, err := c.ledgerPosted(ctx, tx, l)
		if err != nil {
			return err
		}
		if posted || older {
			return kept.differs(l)
		}
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO loom_ledgers (service, name, unit, scale, release) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (service, name) DO UPDATE SET unit=EXCLUDED.unit, scale=EXCLUDED.scale, release=EXCLUDED.release`,
		c.reg.Service, l.Name, l.Unit, l.Scale, max(kept.release, c.release)); err != nil {
		return err
	}
	for _, a := range l.Accounts {
		minimum, err := c.keptMinimum(ctx, tx, l.Name, a.Name)
		if err != nil && !errors.Is(err, errNoLedger) {
			return err
		}
		if err == nil && older {
			continue
		}
		if minimum != nil && (a.Min == nil || *a.Min < *minimum) {
			c.log.WarnContext(ctx, "loom: Migrate lowers or removes the minimum of an account", "ledger", l.Name, "account", a.Name, "was", *minimum)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO loom_ledger_accounts (service, ledger, account, has_id, minimum) VALUES ($1,$2,$3,$4,$5)
			ON CONFLICT (service, ledger, account) DO UPDATE SET has_id=EXCLUDED.has_id, minimum=EXCLUDED.minimum`,
			c.reg.Service, l.Name, a.Name, a.HasID, a.Min); err != nil {
			return err
		}
	}
	if err := c.migrateTransfers(ctx, tx, l); err != nil {
		return err
	}
	return c.migrateTotals(ctx, tx, l)
}

// checkLedgers refuses to start a build that declares another unit or scale than
// the one in which transfers are stored, or another rule for a total. One that Migrate has not run for yet
// may start, and cannot post until it has.
func (c *Client) checkLedgers(ctx context.Context) error {
	for _, l := range c.reg.Ledgers {
		kept, err := c.keptLedger(ctx, c.db, l)
		if errors.Is(err, errNoLedger) {
			continue
		}
		if err == nil && !kept.counts(l) {
			var posted bool
			if posted, err = c.ledgerPosted(ctx, c.db, l); err == nil && posted {
				err = kept.differs(l)
			}
		}
		if err == nil && kept.totals && len(l.Totals) > 0 {
			err = c.checkTotals(ctx, l)
		}
		if err != nil {
			return fmt.Errorf("loom: ledger %s: %w", l.Name, err)
		}
	}
	return nil
}

// transferVersion is the version that a transfer is at, 0 for none.
func (c *Client) transferVersion(ctx context.Context, q querier, l *LedgerDef, namespace string, id uuid.UUID) (version int, err error) {
	err = q.QueryRow(ctx, `
		SELECT COALESCE(MAX(version), 0) FROM loom_events
		WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4`,
		c.reg.Service, namespace, l.Name, id).Scan(&version)
	return version, err
}

// ErrTransferStays is DeleteStream refusing an id that a transfer has. The
// history of a ledger is never deleted: its balances would then hold what no
// event says, and the same transfer could be posted again.
var ErrTransferStays = errors.New("a transfer of a ledger has this id, and is never deleted")

// refuseTransferDeletion refuses a delete that has removed events of these types
// of stream, if one of them is a ledger. The store says which are, and not this
// build: another one may have declared the ledger. The caller rolls back.
func (c *Client) refuseTransferDeletion(ctx context.Context, tx Tx, namespace string, id uuid.UUID, removed map[string]bool) error {
	rows, err := tx.Query(ctx, `SELECT name FROM loom_ledgers WHERE service=$1`, c.reg.Service)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var ledger string
		if err := rows.Scan(&ledger); err != nil {
			return err
		}
		if removed[ledger] {
			return fmt.Errorf("loom: %s/%s of ledger %s: %w", namespace, id, ledger, ErrTransferStays)
		}
	}
	return rows.Err()
}

// refuseLostTransfer refuses to post a transfer that is in the balances and not in
// the log. No build that knows ledgers deletes its event, but an older Loom does, and
// so may a person with SQL. To post it again would move the money twice.
func (c *Client) refuseLostTransfer(ctx context.Context, q querier, l *LedgerDef, namespace string, id uuid.UUID) error {
	var counted bool
	if err := q.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM loom_ledger_entries WHERE service=$1 AND namespace=$2 AND ledger=$3 AND transfer_id=$4)`,
		c.reg.Service, namespace, l.Name, id).Scan(&counted); err != nil {
		return err
	}
	if counted {
		return fmt.Errorf("transfer %s of ledger %s is in the balances already, and its event is gone from the log: it is not posted a second time", id, l.Name)
	}
	return nil
}
