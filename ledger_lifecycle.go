package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ledgerDeclarations are the tables in which Migrate says what the ledgers are. Their rows are schema, not data: they
// survive a reset, and a store that has only these is empty.
var ledgerDeclarations = []string{"loom_ledgers", "loom_ledger_accounts", "loom_ledger_transfers", "loom_ledger_total_rules"}

// notForLedgers refuses op, which works on the streams of an aggregate or on a projection, for the name of a ledger. It
// is nil for any other name.
func (r *Registry) notForLedgers(op, name, instead string) error {
	if !slices.ContainsFunc(r.Ledgers, func(l *LedgerDef) bool { return l.Name == name }) {
		return nil
	}
	return fmt.Errorf("loom: %s: %s is a ledger, %s", op, name, instead)
}

const (
	keepsSteps      = "whose steps all stay in the log as they are"
	hasNoSnapshots  = "whose balances are kept beside its steps, so it needs no snapshots"
	staysInItsStore = "whose transfers are half of a balance that others share, so none is taken out of its store"
	hasNoState      = "which has no state to go back to: read the transfer, or a statement of its account"
	rebuildsItself  = "which no projection writes: use RebuildLedgers, or loom ledger rebuild"
)

// ErrResetBusy says that Reset found no moment in which nobody wrote to a store with a ledger, and changed nothing. Not each long wait of
// Reset ends with it: see there.
var ErrResetBusy = errors.New("loom: reset: the store of a ledger was in use all the time, and nothing was reset")

// errResetAgain ends one attempt of Reset, which has to be made again.
var errResetAgain = errors.New("loom: reset: the store was in use")

// resetWait bounds each of the two waits of fenceLedgers. Both together stay below the second after which PostgreSQL looks
// for a deadlock (deadlock_timeout), so that of a reset and a dispatch that wait for each other the reset gives way.
const resetWait = 300 * time.Millisecond

// resetUntilFree makes attempts until one finds a moment in which nobody writes. After Config.LogLockWait it begins no other one. That does not
// end an attempt that waits for something before or after fenceLedgers: only ctx does.
func (c *Client) resetUntilFree(ctx context.Context) ([]string, error) {
	for start := time.Now(); ; {
		tables, err := c.resetOnce(ctx)
		if !errors.Is(err, errResetAgain) {
			return tables, err
		}
		c.forgetsLook(ctx)
		if time.Since(start) >= c.logLockWait {
			return nil, fmt.Errorf("%w (for %s)", ErrResetBusy, c.logLockWait)
		}
	}
}

// fenceLedgers keeps every writer out of a PostgreSQL store with a ledger until the reset commits. A step is in the
// log, the entries, the balances and the totals, and a reset that empties one table after the other would leave
// what such a step writes to a table that is empty already.
//
// The log locks come first, in their queue: whoever has one writes to its end, and whoever waits for one has written
// nothing of a ledger. Such a one may have locked other rows, those of a record for example, and a DELETE that waits
// for them would never end. So all tables are locked next, and if that takes too long the reset lets go of everything,
// which gives the others their turn, and is made again.
func (c *Client) fenceLedgers(ctx context.Context, tx Tx, tables []string) error {
	var was string
	if err := tx.QueryRow(ctx, `SELECT current_setting('statement_timeout')`).Scan(&was); err != nil {
		return err
	}
	bound := func(limit string) error {
		_, err := tx.Exec(ctx, `SELECT set_config('statement_timeout', $1, true)`, limit)
		return err
	}
	if err := bound(strconv.FormatInt(resetWait.Milliseconds(), 10)); err != nil {
		return err
	}
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = pgx.Identifier{t}.Sanitize()
	}
	slices.Sort(names)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('loom_log_' || service))
		FROM (SELECT service FROM loom_ledgers UNION SELECT $1::text ORDER BY 1) s`, c.reg.Service); err != nil {
		return resetGivesWay(ctx, err)
	}
	if _, err := tx.Exec(ctx, `LOCK TABLE `+strings.Join(names, ", ")+` IN EXCLUSIVE MODE`); err != nil {
		return resetGivesWay(ctx, err)
	}
	return bound(was)
}

// resetGivesWay is errResetAgain for a wait that took too long, or in which PostgreSQL chose the reset to end a deadlock.
func resetGivesWay(ctx context.Context, err error) error {
	var pg *pgconn.PgError
	if ctx.Err() == nil && errors.As(err, &pg) && (pg.Code == "57014" || pg.Code == "55P03" || pg.Code == "40P01") {
		return errResetAgain
	}
	return err
}

// ledgerTableCame is whether PostgreSQL has a table of a ledger that is not in the list $1. The first Migrate of a ledger, or of a total, makes
// one table after the other, each in a transaction of its own, so a reset may have looked when only some of them were there. A transfer
// is posted only when all that it writes to are there. So a statement that sees its event sees its tables too.
const ledgerTableCame = `EXISTS (SELECT 1 FROM pg_tables WHERE schemaname=current_schema() AND tablename LIKE 'loom\_ledger%' AND tablename::text <> ALL($1::text[]))`

// emptyTables are those of the tables that have no row. A ledger adds tables to a store, also for the services that have none, so a reset asks for
// all of them in one statement and empties only the others. Nobody else writes meanwhile: fenceLedgers keeps them out, and SQLite has one writer.
//
// The locks are on the tables that the reset listed before it had one. So the same statement asks whether another one of a ledger came since,
// which may have rows by now: then the reset is made again. One that comes later has rows only of what is posted after the reset.
func (c *Client) emptyTables(ctx context.Context, tx Tx, tables, listed []string) (map[string]bool, error) {
	var came bool
	look, args := `false`, []any(nil)
	if c.pool != nil {
		look, args = ledgerTableCame, []any{listed}
	}
	looks, full, into := []string{look}, make([]bool, len(tables)), []any{&came}
	for i, t := range tables {
		looks, into = append(looks, `EXISTS (SELECT 1 FROM `+pgx.Identifier{t}.Sanitize()+`)`), append(into, &full[i])
	}
	if err := tx.QueryRow(ctx, `SELECT `+strings.Join(looks, ", "), args...).Scan(into...); err != nil {
		return nil, err
	}
	if came {
		return nil, errResetAgain
	}
	empty := map[string]bool{}
	for i, t := range tables {
		empty[t] = !full[i]
	}
	return empty, nil
}

// emptyLogLast is the last DELETE of the reset of a PostgreSQL store that had no ledger when the reset looked. If a table of
// one came since, transfers may have been posted and half of them emptied. If not, whatever is posted later is
// later than every DELETE of the reset.
func emptyLogLast(ctx context.Context, tx Tx, listed []string) error {
	var came bool
	if err := tx.QueryRow(ctx, `WITH gone AS (DELETE FROM loom_events) SELECT `+ledgerTableCame, listed).Scan(&came); err != nil {
		return err
	}
	if came {
		return errResetAgain
	}
	return nil
}
