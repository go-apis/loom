package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"
)

// LedgerRebuildOptions says what RebuildLedgers writes again.
type LedgerRebuildOptions struct {
	// Ledger leaves out the other ledgers, and Total the other yearly totals. Empty is all of them.
	// The entries and balances of a ledger are put right first also if a Total is named, since
	// it is counted from them.
	Ledger, Total string
	// All also writes the totals again that are right already.
	All bool
	// DropLost removes entries of a transfer that is gone from the log: no event there has its id. Without it they stay, their
	// accounts stay held, and the rebuild ends with an error: they are the last trace of a transfer,
	// and once they are gone a transfer with the same id is posted as a new one. It does nothing in a
	// ledger whose log lacks a step of a transfer that goes on, or has one that is not sound.
	DropLost bool
	// Progress is called once the accounts that differ are held, after each account, and once a
	// ledger or a total is done. An error of it stops the rebuild. It must not wait for Close.
	Progress func(LedgerRebuild) error
}

// LedgerRebuild is how far a ledger or a total has come.
type LedgerRebuild struct {
	Ledger string `json:"ledger"`
	// Total is a yearly total, and empty for the entries and balances.
	Total string `json:"total,omitempty"`
	// Held are the balances that differed, or whose entries did, one for each account and unit.
	Held int `json:"held,omitempty"`
	// Steps are the steps whose entries, or whose place in the list of what is pending, were
	// written again.
	Steps int `json:"steps,omitempty"`
	// Accounts are those that this call wrote, for balances one for each unit.
	Accounts int `json:"accounts"`
	// Done is a ledger that holds no account any more, or a total that is filled and can be read.
	Done bool `json:"done"`
}

// RebuildLedgers writes again what differs from the log: entries, the list of what is pending, balances and
// yearly totals. It also fills the totals that were declared after transfers were posted. It is what loom
// ledger rebuild does, and nothing in Loom calls it by itself. VerifyLedgers finds the same differences and
// changes nothing.
//
// The log is what is right. First it holds each account that differs. Until the balance of one is right
// again, a new transfer out of it is refused with an AccountHeldError if it has a minimum, so nobody spends what is not
// there. All other transfers and steps go on. Then it writes the entries of each step that differs as the
// step says them, and then one balance at a time as the sum of its entries, which ends the hold. Totals
// come last, one account at a time.
//
// Whatever it writes, it computes and puts in place in one transaction under the log lock. So no transfer is
// overwritten: one that is posted before is in the sum, and one after it adds to what was written. It
// can be stopped at any moment. What was held stays held, and the next call goes on with it. Two calls may
// run beside each other. Each takes over what it finds held, and one that ends while the other one, or one that was
// stopped, still holds an account ends with an error, as it cannot say that all is well. Only the log lock is held for long, by an account with very many entries.
//
// What the log does not say is not made up. If it lacks a step of a ledger, or has one that is not as Loom writes it, nobody knows which accounts
// that step moved. Then nothing is written in that ledger, in no namespace and whatever the options are, and no account of it
// is let go. The error names the steps. Only the hold is still set on the accounts there that differ: it changes no number, and keeps what a wrong
// balance shows from being spent. That is stricter than some accounts need, and money that comes from a wrong repair is worse. The
// same goes for a ledger whose declaration in the store cannot be right, and for a step that its entries
// contradict and no balance confirms, as then it may be the step that was changed.
//
// It goes by what the store keeps, so the build need not declare the ledger. It answers each ledger in which something
// differed, and how far each total has come, also with an error.
func (c *Client) RebuildLedgers(ctx context.Context, o LedgerRebuildOptions) ([]LedgerRebuild, error) {
	ctx, leave, err := c.enter(ctx, "ledger rebuild")
	if err != nil {
		return nil, err
	}
	defer leave()
	totals, err := c.totalsToRebuild(ctx, o)
	if err != nil {
		return nil, fmt.Errorf("loom: ledger rebuild: %w", err)
	}
	r := newLedgerRepair(c, o)
	err = r.rebuild(ctx, totals)
	out := append(r.report(), totals...)
	if err != nil {
		return out, fmt.Errorf("loom: ledger rebuild: %w", err)
	}
	return out, nil
}

// rebuild does all of it, and counts in totals how far each of these has come.
func (r *ledgerRepair) rebuild(ctx context.Context, totals []LedgerRebuild) error {
	stays := r.run(ctx)
	if stays != nil && !errors.Is(stays, errStaysHeld) {
		return stays
	}
	for i := range totals {
		t := &totals[i]
		if r.stays[t.Ledger] {
			continue // it would be counted from entries that nobody can prove
		}
		if err := r.c.repairTotal(ctx, t, r.o); err != nil {
			return fmt.Errorf("total %s of ledger %s, after %d accounts: %w", t.Total, t.Ledger, t.Accounts, err)
		}
	}
	if r.o.Total == "" {
		if err := r.dropUnknownTotals(ctx); err != nil {
			return err
		}
	}
	return errors.Join(stays, r.heldElsewhere(ctx))
}

// heldElsewhere finds accounts that another call holds. It has seen a difference that this one may not have, so
// only that one, or a later one, may let them go. No ledger of these is done.
func (r *ledgerRepair) heldElsewhere(ctx context.Context) error {
	rows, err := r.c.db.Query(ctx, `SELECT ledger, COUNT(*) FROM loom_ledger_balances WHERE service=$1 AND held IS NOT NULL AND held<>$2 AND ($3='' OR ledger=$3)
		GROUP BY ledger`, r.c.reg.Service, r.id, r.o.Ledger)
	if err != nil {
		return err
	}
	defer rows.Close()
	all := 0
	for rows.Next() {
		var ledger string
		var n int
		if err := rows.Scan(&ledger, &n); err != nil {
			return err
		}
		all += n
		r.of(ledger).Done = false
	}
	if err := rows.Err(); err != nil || all == 0 {
		return err
	}
	return fmt.Errorf("%d accounts are held by another rebuild, which has begun since or was stopped. Once no other one runs, start it again", all)
}

// totalsToRebuild are the totals that the store has. That a build declares totals which it does not
// have is an error: Migrate has not run.
func (c *Client) totalsToRebuild(ctx context.Context, o LedgerRebuildOptions) (out []LedgerRebuild, err error) {
	ledgers, _, err := c.declaredLedgers(ctx, c.db, o.Ledger)
	if missingTable(err) {
		return nil, errNoLedger
	}
	if err != nil {
		return nil, err
	}
	for _, l := range ledgers {
		for _, r := range l.rules {
			if o.Total == "" || o.Total == r.name {
				out = append(out, LedgerRebuild{Ledger: l.def.Name, Total: r.name})
			}
		}
	}
	switch {
	case len(ledgers) == 0:
		return nil, fmt.Errorf("the store has no such ledger, and no such total of service %s: both are there once Migrate of a build that declares them has run", c.reg.Service)
	case len(out) == 0 && (o.Total != "" || o.Ledger == "" && c.reg.declaresTotals()):
		return nil, fmt.Errorf("the store has no such total of service %s: a total is there once Migrate of a build that declares it has run", c.reg.Service)
	}
	return out, nil
}

// errStaysHeld is a repair that has done all it can, and left something to a person.
var errStaysHeld = errors.New("the log does not say what is right")

// ledgerRepair writes the entries and balances again that differ.
type ledgerRepair struct {
	c *Client
	o LedgerRebuildOptions
	// id marks what this call holds (loom_ledger_balances.held). A later call takes over what it finds held.
	id uuid.UUID
	// done is what was done, by ledger.
	done map[string]*LedgerRebuild
	// broken are the ledgers whose log lacks a step or has one that is not as Loom writes it, or whose declaration cannot be right. Nothing
	// is written there but holds. unread is how many of these steps there are, counted those that the walk now has found, and
	// steps and undeclared name them.
	broken            map[string]bool
	unread, counted   int
	steps, undeclared []string
	// lost are the balances with an entry whose step is gone.
	lost int
	// odd are the entries that are in a form which Loom does not write, and whose step is gone, and unknown where
	// they are. Nobody knows whose they are.
	odd     int
	unknown map[ledgerOf]bool
	// declared are the ledgers as the last walk has found them declared.
	declared map[string]*declaredLedger
	// adds is set once the log is proven: a balance that is missing may then be put in to be held. absent is set if there was one before.
	adds, absent bool
	// stays are the ledgers of which something stays held for one of these reasons.
	stays map[string]bool
}

func newLedgerRepair(c *Client, o LedgerRebuildOptions) *ledgerRepair {
	return &ledgerRepair{c: c, o: o, id: uuid.New(), done: map[string]*LedgerRebuild{}, broken: map[string]bool{}, unknown: map[ledgerOf]bool{}, stays: map[string]bool{}}
}

// shut reports whether no account that differs there may be let go.
func (r *ledgerRepair) shut(l ledgerOf) bool { return r.broken[l.name] || r.unknown[l] }

func (r *ledgerRepair) of(ledger string) *LedgerRebuild {
	if r.done[ledger] == nil {
		r.done[ledger] = &LedgerRebuild{Ledger: ledger}
	}
	return r.done[ledger]
}

func (r *ledgerRepair) report() (out []LedgerRebuild) {
	for _, ledger := range sortedKeys(r.done, strings.Compare) {
		out = append(out, *r.done[ledger])
	}
	return out
}

func (r *ledgerRepair) progress(ledger string) error {
	if r.o.Progress == nil {
		return nil
	}
	return r.o.Progress(*r.of(ledger))
}

func (r *ledgerRepair) run(ctx context.Context) error {
	differs := false
	hold := func(tx Tx, d LedgerDifference) error { return r.hold(ctx, tx, d) }
	// the accounts are held at once, before it is known whether the log is whole
	if err := r.prove(ctx, &ledgerWalk{balances: true}, r.hundreds(ctx, func(tx Tx, d LedgerDifference) error {
		differs = differs || d.Kind != DiffersDeclaration
		return hold(tx, d)
	})); err != nil {
		return err
	}
	if err := r.setTotalsFlags(ctx); err != nil {
		return err
	}
	r.adds = true
	if !differs {
		return r.left()
	}
	if r.absent {
		if err := r.walk(ctx, &ledgerWalk{forms: true, steps: true, balances: true}, r.hundreds(ctx, hold)); err != nil {
			return err
		}
	}
	if err := r.countHeld(ctx); err != nil {
		return err
	}
	// a log that broke since then is seen before anything is written
	if err := r.prove(ctx, &ledgerWalk{}, r.hundreds(ctx, hold)); err != nil {
		return err
	}
	// This pass proves or writes each entry that is added up below. The rows in another form go before that, as they may be
	// at the place of a right one.
	if err := r.walk(ctx, &ledgerWalk{forms: true, steps: true}, r.hundreds(ctx, func(tx Tx, d LedgerDifference) error {
		switch {
		case r.broken[d.Ledger] || d.Kind == DiffersLog:
			return r.hold(ctx, tx, d)
		case d.table != nil:
			return r.writeForm(ctx, tx, d)
		case d.Kind == DiffersEntry || d.Kind == DiffersPending:
			return r.writeStep(ctx, tx, d)
		}
		return nil
	})); err != nil {
		return err
	}
	if err := r.writeBalances(ctx); err != nil {
		return err
	}
	return r.left()
}

// left is the error that says what was left to a person, nil for nothing.
func (r *ledgerRepair) left() error {
	var left []string
	if r.lost > 0 {
		left = append(left, fmt.Sprintf("%d accounts stay held, as they have entries whose step is gone from the log. loom ledger verify lists these. If their transfers are to be forgotten, --drop-lost (DropLost) removes them", r.lost))
	}
	if r.odd > 0 {
		left = append(left, fmt.Sprintf("%d entries cannot be read, and the log has no step from which to write them. loom ledger verify lists these. Until they are gone, all accounts that differ in their ledger and namespace stay held. If their transfers are to be forgotten, --drop-lost (DropLost) removes them", r.odd))
	}
	if r.unread > 0 {
		more := ""
		if r.unread > len(r.steps) {
			more = " and others, which loom ledger verify lists"
		}
		left = append(left, fmt.Sprintf("%d steps are missing in the log, or are not as Loom writes them: %s%s. Until the log is restored, nothing is written in their ledgers, and no account there is let go", r.unread, strings.Join(r.steps, "; "), more))
	}
	if len(r.undeclared) > 0 {
		left = append(left, fmt.Sprintf("the store declares a ledger in a way that cannot be right: %s. Until that is restored, nothing is written in it, and no account there is let go", strings.Join(r.undeclared, "; ")))
	}
	if len(left) > 0 {
		return fmt.Errorf("%w: %s", errStaysHeld, strings.Join(left, "; "))
	}
	return nil
}

// noteBroken keeps in mind that a ledger lacks a step in the log or has one that is not sound, or is not declared as it
// can be.
func (r *ledgerRepair) noteBroken(d LedgerDifference) {
	if d.Kind != DiffersLog && (d.Kind != DiffersDeclaration || d.flag) {
		return
	}
	r.broken[d.Ledger], r.stays[d.Ledger] = true, true
	r.of(d.Ledger)
	const named = 10
	note := func(names *[]string, name string) {
		if len(*names) < named && !slices.Contains(*names, name) {
			*names = append(*names, name)
		}
	}
	why := d.Has
	if why == "" {
		why = "it has not " + d.Want
	}
	if d.Kind == DiffersDeclaration {
		note(&r.undeclared, fmt.Sprintf("ledger %s: %s", d.Ledger, why))
	} else if d.Account == "" {
		r.counted++
		note(&r.steps, fmt.Sprintf("step %d of transfer %s of ledger %s in namespace %q, at %d (%s)", d.Version, d.TransferID, d.Ledger, d.Namespace, d.GlobalSeq, why))
	}
}

// prove walks through the whole log of the ledgers, and what else w says, and finds each step that is not sound. Among these are the ones that
// their entries contradict and that no balance confirms.
func (r *ledgerRepair) prove(ctx context.Context, w *ledgerWalk, act func([]LedgerDifference) error) error {
	w.forms, w.log, w.steps, w.doubts = true, true, true, map[balanceOf][]LedgerDifference{}
	if err := r.walk(ctx, w, act); err != nil || len(w.doubts) == 0 {
		return err
	}
	again := &ledgerWalk{forms: true, steps: true, sums: map[balanceOf]*[6]sum128{}}
	for of := range w.doubts {
		again.sums[of] = new([6]sum128)
	}
	if err := r.walk(ctx, again, func([]LedgerDifference) error { return nil }); err != nil {
		return err
	}
	return r.c.inSnapshot(ctx, func(q querier) error {
		steps, err := again.unconfirmed(ctx, q, w.doubts)
		for _, d := range steps {
			r.noteBroken(d)
		}
		r.unread = max(r.unread, r.counted)
		return err
	})
}

// walk compares what w says, a page at a time, and calls act with the differences of a page once it is
// read. A page is a snapshot of its own, and never open while something is written: a rebuild needs
// one connection at a time, so it cannot wait for itself. A ledger that is broken is known as such before act is called.
func (r *ledgerRepair) walk(ctx context.Context, w *ledgerWalk, act func([]LedgerDifference) error) error {
	w.c, w.ledger = r.c, r.o.Ledger
	if w.total == nil {
		w.total = func(string, string) bool { return false }
	}
	r.counted = 0
	var differs []LedgerDifference
	w.found = func(d LedgerDifference) error {
		r.noteBroken(d)
		// a total is written for all years of an account at once
		if n := len(differs); n > 0 && d.Kind == DiffersTotal && d.Account != "" && differs[n-1].AccountID == d.AccountID && differs[n-1].Total == d.Total {
			return nil
		}
		differs = append(differs, d)
		return nil
	}
	w.page = func(read func(querier) error) error {
		differs = differs[:0]
		if err := r.c.inSnapshot(ctx, read); err != nil {
			return err
		}
		if w.ledgers != nil {
			r.declared = w.ledgers
		}
		return act(differs)
	}
	err := w.walk(ctx)
	r.unread = max(r.unread, r.counted)
	return err
}

// hundreds calls write for each difference, for up to a hundred of them in one transaction under the
// log lock.
func (r *ledgerRepair) hundreds(ctx context.Context, write func(Tx, LedgerDifference) error) func([]LedgerDifference) error {
	return func(differs []LedgerDifference) error {
		for some := range slices.Chunk(differs, 100) {
			if err := r.c.underLogLock(ctx, func(tx Tx) error {
				for _, d := range some {
					if err := write(tx, d); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	}
}

func (c *Client) inSnapshot(ctx context.Context, read func(querier) error) error {
	tx, err := c.beginHistory(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	return read(tx)
}

func (c *Client) underLogLock(ctx context.Context, write func(Tx) error) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := c.lockLog(ctx, tx); err != nil {
		return err
	}
	if err := write(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// hold marks the balance of a difference. A row that is missing is put in at zero, once the log is proven: from it nothing
// can be taken either. In a ledger that is broken none is. For a row in another form there is none: whose it should be is missing one that is found as well.
func (r *ledgerRepair) hold(ctx context.Context, tx Tx, d LedgerDifference) error {
	switch {
	case d.table != nil:
		return nil
	case d.Kind == DiffersLog && d.Account != "":
	case d.Kind != DiffersEntry && d.Kind != DiffersBalance && d.Kind != DiffersHeld:
		return nil // it is about no account
	}
	if !r.adds || r.broken[d.Ledger] {
		tag, err := tx.Exec(ctx, `UPDATE loom_ledger_balances SET held=$7 WHERE `+ledgerBalanceKey, r.c.reg.Service, d.Namespace, d.Ledger, d.Account, d.AccountID, d.Unit, r.id)
		r.absent = r.absent || err == nil && tag.RowsAffected() == 0
		return err
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO loom_ledger_balances (service, namespace, ledger, account, account_id, unit, held) VALUES ($1,$2,$3,$4,$5,$6,$7)
		ON CONFLICT (service, namespace, ledger, account, account_id, unit) DO UPDATE SET held=EXCLUDED.held`,
		r.c.reg.Service, d.Namespace, d.Ledger, d.Account, d.AccountID, d.Unit, r.id)
	return err
}

func (r *ledgerRepair) countHeld(ctx context.Context) error {
	rows, err := r.c.db.Query(ctx, `SELECT ledger, COUNT(*) FROM loom_ledger_balances WHERE service=$1 AND held=$2 GROUP BY ledger ORDER BY ledger`, r.c.reg.Service, r.id)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ledgers []string
	for rows.Next() {
		var ledger string
		var n int
		if err := rows.Scan(&ledger, &n); err != nil {
			return err
		}
		r.of(ledger).Held = n
		ledgers = append(ledgers, ledger)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, ledger := range ledgers {
		if err := r.progress(ledger); err != nil {
			return err
		}
	}
	return nil
}

// writeStep writes what a step left in the tables once more, as its event says it now, under the
// lock. An entry that belongs to no step is removed, unless its step is gone from the log.
func (r *ledgerRepair) writeStep(ctx context.Context, tx Tx, d LedgerDifference) error {
	l, of := ledgerOf{d.Namespace, d.Ledger}, stepKey{d.TransferID, d.Version}
	// what differs only since the accounts were held is not held yet
	if err := r.hold(ctx, tx, d); err != nil {
		return err
	}
	events, err := r.c.queryEvents(ctx, tx, `SELECT `+eventColumns+` FROM loom_events
		WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4 AND version=$5 AND `+ofLedger+` AND `+r.c.rowForm(&eventTable), r.c.reg.Service, l.namespace, l.name, of.id, of.version)
	if err != nil {
		return err
	}
	if len(events) == 0 {
		if d.Kind == DiffersPending {
			r.of(l.name).Steps++
			return r.writePending(ctx, tx, l, of.id, nil, "")
		}
		return r.dropEntry(ctx, tx, l, d)
	}
	step, said, err := (&stepReader{c: r.c, l: r.declared[l.name]}).content(events[0])
	if err != nil {
		return fmt.Errorf("step %d of transfer %s: %w", of.version, of.id, err)
	}
	r.of(l.name).Steps++
	if d.Kind == DiffersPending {
		return r.writePending(ctx, tx, l, of.id, &said, step)
	}
	return r.writeEntries(ctx, tx, l, loggedEntries(step, &said))
}

func (r *ledgerRepair) writeEntries(ctx context.Context, tx Tx, l ledgerOf, entries [2]entry) error {
	service := r.c.reg.Service
	of := entries[0].of.stepKey
	if _, err := tx.Exec(ctx, `DELETE FROM loom_ledger_entries WHERE `+transferKey+` AND transfer_id=$4 AND version=$5`,
		service, l.namespace, l.name, of.id, of.version); err != nil {
		return err
	}
	for _, e := range entries {
		// a row at its place in the log is one that something has given to another step
		if _, err := tx.Exec(ctx, `DELETE FROM loom_ledger_entries WHERE `+ledgerAccountKey+` AND account_id=$5 AND global_seq=$6`,
			service, l.namespace, l.name, e.of.account, e.of.accountUnit.id, e.row.seq); err != nil {
			return err
		}
		args := sqlArgs{service, l.namespace, l.name, e.of.account, e.of.accountUnit.id, e.of.unit}
		for _, n := range e.row.counters {
			args.add(n.n)
		}
		if _, err := tx.Exec(ctx, insertEntrySQL, append(args, e.row.seq, of.id, e.row.transfer, of.version, e.row.step,
			microsTime(e.row.at), microsTime(e.row.countsFrom), microsTime(e.row.when), keptReplaces(e.row.replaces))...); err != nil {
			return err
		}
	}
	return nil
}

// ofLedger is the condition for an event that is a step of a ledger, and not of an aggregate. In a ledger that has no row there nothing
// is written that depends on it.
const ofLedger = `aggregate_type IN (SELECT name FROM loom_ledgers WHERE service=$1)`

// dropEntry removes an entry that no step of its transfer wrote. If the log has no step at its place
// either that can be read, its own is gone, and the entry stays unless the caller has said otherwise. Beside an entry of
// which nobody knows whose it is it stays in any case.
func (r *ledgerRepair) dropEntry(ctx context.Context, tx Tx, l ledgerOf, d LedgerDifference) error {
	if r.shut(l) {
		return nil
	}
	if !r.o.DropLost {
		if known, err := r.stepAt(ctx, tx, d.GlobalSeq); err != nil || !known {
			return err
		}
	}
	r.of(l.name).Steps++
	_, err := tx.Exec(ctx, `DELETE FROM loom_ledger_entries WHERE `+ledgerAccountKey+` AND account_id=$5 AND global_seq=$6 AND transfer_id=$7 AND version=$8`,
		r.c.reg.Service, l.namespace, l.name, d.Account, d.AccountID, d.GlobalSeq, d.TransferID, d.Version)
	return err
}

// writePending writes whether a transfer waits. said is its first step, nil if the log has none.
func (r *ledgerRepair) writePending(ctx context.Context, tx Tx, l ledgerOf, id uuid.UUID, said *transferStep, step TransferState) error {
	if _, err := tx.Exec(ctx, `DELETE FROM loom_ledger_pending WHERE `+transferKey+` AND transfer_id=$4`, r.c.reg.Service, l.namespace, l.name, id); err != nil {
		return err
	}
	if said == nil || step != TransferPending {
		return nil
	}
	over, err := r.c.hasStep(ctx, tx, l, stepKey{id, 2})
	if err != nil || over {
		return err
	}
	return r.c.addPending(ctx, tx, l.name, said.Transfer, said.evt)
}

// writeBalances writes each balance that this call holds as the sum of its entries, and lets it go. Those
// that another call holds by now are written by that one. In a ledger whose log is broken all stay held. The entries
// would add up all the same, but one that cannot be proven, or is gone, may make the sum higher than it should be.
func (r *ledgerRepair) writeBalances(ctx context.Context) error {
	var at *balanceOf
	for {
		of, found, err := r.nextHeld(ctx, at)
		if err != nil {
			return err
		}
		if !found {
			break
		}
		at = &of
		if r.shut(ledgerOf{of.namespace, of.ledger}) {
			continue
		}
		wrote := false
		if err := r.c.underLogLock(ctx, func(tx Tx) (err error) {
			wrote, err = r.writeBalance(ctx, tx, of)
			return err
		}); err != nil {
			return fmt.Errorf("account %s %s of ledger %s in namespace %s: %w", of.account, of.id, of.ledger, of.namespace, err)
		}
		if !wrote {
			continue
		}
		done := r.of(of.ledger)
		done.Accounts++
		if err := r.progress(of.ledger); err != nil {
			return err
		}
	}
	for _, ledger := range sortedKeys(r.done, strings.Compare) {
		var held bool
		if err := r.c.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_ledger_balances WHERE service=$1 AND held IS NOT NULL AND ledger=$2)`,
			r.c.reg.Service, ledger).Scan(&held); err != nil {
			return err
		}
		if held || r.stays[ledger] {
			continue
		}
		r.done[ledger].Done = true
		if err := r.progress(ledger); err != nil {
			return err
		}
	}
	return nil
}

// balanceOf is the key of a balance.
type balanceOf struct {
	namespace, ledger, account string
	accountUnit
}

// nextHeld is the next balance that this call holds.
func (r *ledgerRepair) nextHeld(ctx context.Context, last *balanceOf) (of balanceOf, found bool, err error) {
	args, later := sqlArgs{r.c.reg.Service, r.id}, ""
	if last != nil {
		later = ` AND (namespace, ledger, account, account_id, unit) > (` + args.add(last.namespace) + `,` + args.add(last.ledger) + `,` + args.add(last.account) + `,` + args.add(last.id) + `,` + args.add(last.unit) + `)`
	}
	err = r.c.db.QueryRow(ctx, `SELECT namespace, ledger, account, account_id, unit FROM loom_ledger_balances
		WHERE service=$1 AND held=$2`+later+` ORDER BY namespace, ledger, account, account_id, unit LIMIT 1`, args...).
		Scan(&of.namespace, &of.ledger, &of.account, &of.id, &of.unit)
	if errors.Is(err, ErrNoRows) {
		return of, false, nil
	}
	return of, err == nil, err
}

// writeBalance puts one balance right. The caller holds the log lock, so no step comes between the
// sum and the row.
func (r *ledgerRepair) writeBalance(ctx context.Context, tx Tx, of balanceOf) (wrote bool, err error) {
	key := []any{r.c.reg.Service, of.namespace, of.ledger, of.account, of.id, of.unit}
	var mine, lost bool
	// COUNT keeps PostgreSQL from making a join of it, which without statistics may read all steps for each entry
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_ledger_balances WHERE `+ledgerBalanceKey+` AND held=$7), EXISTS (
			SELECT 1 FROM loom_ledger_entries WHERE `+ledgerBalanceKey+` AND 0=(
				SELECT COUNT(*) FROM loom_events e WHERE e.service=loom_ledger_entries.service AND e.namespace=loom_ledger_entries.namespace
					AND e.aggregate_type=loom_ledger_entries.ledger AND e.aggregate_id=loom_ledger_entries.transfer_id AND e.version=loom_ledger_entries.version AND e.`+ofLedger+`))`,
		append(key[:6:6], r.id)...).Scan(&mine, &lost); err != nil || !mine {
		return false, err
	}
	if lost {
		r.lost++
		r.stays[of.ledger] = true
		return false, nil
	}
	sum, err := r.c.entrySum(ctx, tx, "loom_ledger_entries", key)
	if err != nil {
		return false, err
	}
	if sum == nil {
		_, err := tx.Exec(ctx, `DELETE FROM loom_ledger_balances WHERE `+ledgerBalanceKey, key...)
		return err == nil, err
	}
	args := sqlArgs(key[:6:6])
	for i, n := range keptSums(sum) {
		if n.odd != "" {
			return false, fmt.Errorf("%s adds up to %s", counterNames[i], n)
		}
		args.add(n.n)
	}
	_, err = tx.Exec(ctx, `UPDATE loom_ledger_balances SET available=$7, balance=$8, pending_in=$9, pending_out=$10, moved_in=$11, moved_out=$12, held=NULL
		WHERE `+ledgerBalanceKey, args...)
	return err == nil, err
}

// entrySum adds up the entries of one balance. It is nil if there are none.
func (c *Client) entrySum(ctx context.Context, q querier, entries string, key []any) (sum *[6]sum128, err error) {
	rows, err := q.Query(ctx, `SELECT `+counterColumns+` FROM `+entries+` WHERE `+ledgerBalanceKey, key...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var n keptCounters
	into := n.into()
	for rows.Next() {
		if err := rows.Scan(into...); err != nil {
			return nil, err
		}
		if sum == nil {
			sum = new([6]sum128)
		}
		for i := range n {
			sum[i].add(n[i])
		}
	}
	return sum, rows.Err()
}

// repairTotal fills a total, and then finds and writes the accounts that differ. That is all there is to do for one that
// is filled, and with All every account is written first. What differs after that are rows of accounts that
// have no entries, which filling does not come to.
func (c *Client) repairTotal(ctx context.Context, t *LedgerRebuild, o LedgerRebuildOptions) error {
	if err := c.rebuildTotal(ctx, t, o); err != nil {
		return err
	}
	r := newLedgerRepair(c, LedgerRebuildOptions{Ledger: t.Ledger})
	w := &ledgerWalk{total: func(ledger, total string) bool { return ledger == t.Ledger && total == t.Total }}
	if err := r.walk(ctx, w, func(differs []LedgerDifference) error {
		for _, d := range differs {
			if d.Year == nil {
				continue // it is not filled any more, and is filled below
			}
			at := ledgerPlace{d.Namespace, d.AccountID}
			if err := c.underLogLock(ctx, func(tx Tx) error {
				rule, err := scanTotalRule(tx.QueryRow(ctx, `SELECT `+totalRuleColumns+` FROM loom_ledger_total_rules WHERE service=$1 AND ledger=$2 AND total=$3`,
					c.reg.Service, t.Ledger, t.Total))
				if err != nil {
					return err
				}
				return c.rebuildAccountTotal(ctx, tx, t.Ledger, &rule, at)
			}); err != nil {
				return fmt.Errorf("account %s %s in namespace %s: %w", d.Account, at.id, at.namespace, err)
			}
			t.Accounts++
			if o.Progress != nil {
				if err := o.Progress(*t); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		return err
	}
	// a step that came to a wrong row before it was written again has set the total aside
	o.All = false
	if err := c.rebuildTotal(ctx, t, o); err != nil {
		return err
	}
	if t.Done = true; o.Progress != nil {
		return o.Progress(*t)
	}
	return nil
}

// dropUnknownTotals removes the rows of totals that the store does not declare. No step writes such a row and
// nobody reads one. Migrate declares a total before a step counts it, so what is there under the lock without a
// rule is of none.
func (r *ledgerRepair) dropUnknownTotals(ctx context.Context) error {
	return r.walk(ctx, &ledgerWalk{unknown: true}, r.hundreds(ctx, func(tx Tx, d LedgerDifference) error {
		if d.Kind != DiffersTotal || d.Account != "" || r.broken[d.Ledger] {
			return nil
		}
		for _, table := range totalTables {
			if _, err := tx.Exec(ctx, `DELETE FROM `+table.name+` WHERE service=$1 AND namespace=$2 AND ledger=$3 AND total=$4
				AND NOT EXISTS (SELECT 1 FROM loom_ledger_total_rules WHERE service=$1 AND ledger=$3 AND total=$4)`,
				r.c.reg.Service, d.Namespace, d.Ledger, d.Total); err != nil {
				return err
			}
		}
		return nil
	}))
}
