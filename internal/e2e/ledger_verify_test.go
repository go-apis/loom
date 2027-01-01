package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// verifyCases runs each case in a store of its own, beside the others. What verify finds and what rebuild makes of it has some 190 cases that
// all compute, so each of the tests below has about as many as end within 5 seconds.
type verifyCases struct {
	*testing.T
	store e2e.ResourceStore
}

func verifyStores(t *testing.T, test func(c verifyCases)) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) { test(verifyCases{t, store}) })
}

func (c verifyCases) run(name string, test func(t *testing.T, b *ledgerBooks)) {
	c.Run(name, func(t *testing.T) {
		t.Parallel()
		test(t, openBooks(t, c.store.Own(t)))
	})
}

// split shares the damages of a longer case among some that run side by side.
func (c verifyCases) split(name string, parts int, test func(t *testing.T, b *ledgerBooks, mine func(damage int) bool)) {
	for part := range parts {
		c.run(fmt.Sprintf("%s, %d of %d", name, part+1, parts), func(t *testing.T, b *ledgerBooks) {
			test(t, b, func(damage int) bool { return damage%parts == part })
		})
	}
}

// TestLedgerVerify: what loom ledger verify finds, and what loom ledger rebuild makes of it. The tests after it have the rest of the cases.
func TestLedgerVerify(t *testing.T) {
	verifyStores(t, func(c verifyCases) {
		c.run("nothing differs", testVerifySound)
		c.run("a step is gone from the log", testVerifyLost)
		c.run("a step cannot be read", testVerifyUnread)
		c.run("a ledger with the name of an aggregate", testVerifyAggregate)
		c.run("a transfer commits meanwhile", testVerifyMeanwhile)
		c.run("beside a busy service", testVerifyBusy)
		c.run("a total that is not filled", testVerifyNotFilled)
		c.run("steps that are other sound ones", testVerifyLimits)
		c.run("a first step that the transfer never has", testVerifyInstant)
		c.run("steps that do not follow each other", testVerifyFollow)
		if c.store.Postgres() {
			c.run("one connection", testVerifyOneConnection)
			return
		}
		c.run("an id in capitals", testVerifyCapitals)
		c.run("an id in capitals and no step", testVerifyCapitalsLost)
		c.run("a step with an id in capitals", testVerifyCapitalsLogged)
		c.run("names that are blobs in a broken log", testVerifyBlobs)
		c.run("a declaration that is a blob", testVerifyDeclared)
	})
}

// TestLedgerVerifyPages: more of something than verify reads at a time.
func TestLedgerVerifyPages(t *testing.T) {
	verifyStores(t, func(c verifyCases) {
		c.run("many units", testVerifyUnits)
		c.run("more than a page", testVerifyPages)
		c.run("more returns than a page has", testVerifyReturns)
		c.run("more entries than a page has", testVerifyEntries)
		c.run("more replacements than a page has", testVerifyReplacesPages)
		if !c.store.Postgres() {
			c.run("a thousand ids in capitals", testVerifyCapitalsPages)
		}
	})
}

// TestLedgerVerifyRebuild: a rebuild beside transfers and other repairs, and with a log that it cannot read.
func TestLedgerVerifyRebuild(t *testing.T) {
	verifyStores(t, func(c verifyCases) {
		c.run("a step cannot be read, and its entry is too high", testRebuildUnread)
		c.run("a step cannot be read any more during a rebuild", testRebuildUnreadMeanwhile)
		c.run("totals of accounts without entries", testRebuildSpuriousTotals)
		c.run("a balance too high is held", testRebuildHolds)
		c.run("repaired while transfers go on", testRebuildBusy)
		c.run("another repair takes over and is stopped", testRebuildTakenOver)
		c.run("an entry of a step that is elsewhere and cannot be read", testRebuildElsewhere)
		if c.store.Postgres() {
			c.run("each write waits for the log lock", testRebuildLocks)
			c.run("another repair takes over before the write", testRebuildTakenBefore)
		}
	})
}

// TestLedgerVerifyDamages: what somebody may do to each table (verifyDamages).
func TestLedgerVerifyDamages(t *testing.T) {
	verifyStores(t, func(c verifyCases) { c.damages(false) })
}

// TestLedgerVerifyDamagedNames: the same with rows that lack a name.
func TestLedgerVerifyDamagedNames(t *testing.T) {
	verifyStores(t, func(c verifyCases) { c.damages(true) })
}

func (c verifyCases) damages(nameless bool) {
	for group, damages := range verifyDamages {
		if (group == "rows without a name") == nameless {
			c.split("damaged "+group, 1+len(damages)/6, func(t *testing.T, b *ledgerBooks, mine func(int) bool) { testVerifyDamages(t, b, damages, mine) })
		}
	}
}

// TestLedgerVerifyFormsOfEntries: values in a form that Loom does not write (formTables), here the ids and names of the entries, and the log.
func TestLedgerVerifyFormsOfEntries(t *testing.T) {
	verifyStores(t, func(c verifyCases) {
		c.forms("entries")
		c.split("a step in a form that Loom does not write", 3, testVerifyLogForms)
	})
}

// TestLedgerVerifyFormsOfNumbers: the same in the numbers and dates of the entries and of the steps of the totals.
func TestLedgerVerifyFormsOfNumbers(t *testing.T) {
	verifyStores(t, func(c verifyCases) { c.forms("numbers of entries", "numbers of steps of totals") })
}

// TestLedgerVerifyFormsOfTotals: the same in the totals, and in the ids and names of their steps.
func TestLedgerVerifyFormsOfTotals(t *testing.T) {
	verifyStores(t, func(c verifyCases) { c.forms("totals", "steps of totals") })
}

// TestLedgerVerifyForms: the same in each table that no test above names.
func TestLedgerVerifyForms(t *testing.T) {
	verifyStores(t, func(c verifyCases) {
		var others []string
		for _, table := range formTables {
			if !strings.HasSuffix(table.part, "entries") && !strings.HasSuffix(table.part, "totals") {
				others = append(others, table.part)
			}
		}
		c.forms(others...)
	})
}

func (c verifyCases) forms(parts ...string) {
	for _, part := range parts {
		table := formTables[slices.IndexFunc(formTables, func(table formTable) bool { return table.part == part })]
		c.split("a form that Loom does not write, "+part, 4, func(t *testing.T, b *ledgerBooks, mine func(int) bool) { testVerifyForms(t, b, table, mine) })
	}
}

// TestLedgerVerifyFields: each field and column of the step that begins a transfer (damagedSteps).
func TestLedgerVerifyFields(t *testing.T) {
	verifyStores(t, func(c verifyCases) { c.fields(func(of damagedStep) bool { return of.version == 1 }) })
}

// TestLedgerVerifyLaterFields: the same of each later step.
func TestLedgerVerifyLaterFields(t *testing.T) {
	verifyStores(t, func(c verifyCases) { c.fields(func(of damagedStep) bool { return of.version != 1 }) })
}

func (c verifyCases) fields(mine func(of damagedStep) bool) {
	for name, of := range damagedSteps {
		if mine(of) {
			c.run("each field and column of a step, "+name, func(t *testing.T, b *ledgerBooks) { testVerifySteps(t, b, of) })
		}
	}
}

// TestLedgerVerifyDoubts: steps that are not sound, or that their entries contradict.
func TestLedgerVerifyDoubts(t *testing.T) {
	verifyStores(t, func(c verifyCases) {
		for _, kind := range []string{"what was spent", "pending"} {
			c.run("a step that its entries contradict, "+kind, func(t *testing.T, b *ledgerBooks) { testVerifyDoubted(t, b, kind) })
		}
		c.run("steps that their entries contradict", testVerifyDoubtedTogether)
		c.run("one step that is not sound", testVerifyOneStep)
		c.split("a declared field that every step of a transfer lacks", 3, testVerifyMissingField)
	})
}

// TestLedgerVerifyMisnamed: steps under the name of another.
func TestLedgerVerifyMisnamed(t *testing.T) {
	verifyStores(t, func(c verifyCases) {
		c.split("a step under another name", 2, testVerifyMisnamed)
		c.split("one step under another name", 4, testVerifyMisnamedAlone)
	})
}

// TestLedgerVerifyOrder: steps out of their order.
func TestLedgerVerifyOrder(t *testing.T) {
	verifyStores(t, func(c verifyCases) {
		c.split("steps out of their order in the log", 2, testVerifyOrder)
		c.run("a place before the first of the log", testVerifyFirstPlace)
	})
}

// TestLedgerVerifyReplacements: transfers that replace another.
func TestLedgerVerifyReplacements(t *testing.T) {
	verifyStores(t, func(c verifyCases) { c.split("a transfer that replaces another", 3, testVerifyReplaces) })
}

// TestLedgerVerifyDeclarations: what the store says of a ledger, and what a build with another schema makes of it.
func TestLedgerVerifyDeclarations(t *testing.T) {
	verifyStores(t, func(c verifyCases) {
		c.run("a field of a later schema", testVerifyLaterSchema)
		c.run("a field of an earlier schema", testVerifyEarlierSchema)
		c.split("each column of a declaration", 3, testVerifyDeclaration)
		c.run("whether a ledger has totals", testVerifyTotalsFlag)
		c.run("every row of a declaration", testVerifyDeclarationRows)
	})
}

// kept is all that the tables of the ledgers have, a line for each row, in an order of its own.
func (b *ledgerBooks) kept() []string {
	b.t.Helper()
	const counters = `available, balance, pending_in, pending_out, moved_in, moved_out`
	lines := slices.Concat(
		b.lines(`SELECT 'entry', namespace, ledger, account, CAST(account_id AS text), unit, global_seq, CAST(transfer_id AS text), transfer, version, step, `+counters+`, at, counts_from, recorded_at FROM loom_ledger_entries`),
		b.lines(`SELECT 'balance', namespace, ledger, account, CAST(account_id AS text), unit, `+counters+`, held IS NOT NULL FROM loom_ledger_balances`),
		b.lines(`SELECT 'pending', namespace, ledger, CAST(transfer_id AS text), transfer, global_seq, recorded_at FROM loom_ledger_pending`),
		b.lines(`SELECT 'total', namespace, ledger, total, CAST(account_id AS text), unit, year, counted, taken_off FROM loom_ledger_totals`),
		b.lines(`SELECT 'total step', namespace, ledger, total, year, global_seq, CAST(account_id AS text), unit, CAST(transfer_id AS text), version, step, counted, taken_off, at, counts_from, recorded_at FROM loom_ledger_total_steps`),
	)
	slices.Sort(lines)
	return lines
}

func verify(t *testing.T, c *loom.Client) (found []loom.LedgerDifference, proof loom.LedgerProof) {
	t.Helper()
	proof, err := c.VerifyLedgers(t.Context(), func(d loom.LedgerDifference) error {
		found = append(found, d)
		return nil
	})
	if len(found) == 0 && err != nil || len(found) > 0 && !errors.Is(err, loom.ErrLedgerDiffers) || proof.Differences != int64(len(found)) {
		t.Fatalf("verify found %+v and answered %+v, %v", found, proof, err)
	}
	return found, proof
}

// proven checks that nothing differs, by verify and by the rules of the other tests, which have SQL of their own.
func (b *ledgerBooks) proven() {
	b.t.Helper()
	if found, _ := verify(b.t, b.Client); len(found) > 0 {
		b.t.Errorf("verify found %+v", found)
	}
	b.totalsSound()
}

// kinds counts the differences of each kind.
func kinds(found []loom.LedgerDifference) string {
	n := map[string]int{}
	for _, d := range found {
		n[d.Kind]++
	}
	var out []string
	for _, kind := range slices.Sorted(maps.Keys(n)) {
		out = append(out, fmt.Sprintf("%s %d", kind, n[kind]))
	}
	return strings.Join(out, ", ")
}

// history posts one transfer of each kind, and takes some of them through every later step. The first worker
// has one that was counted in 2025 and came back in part in 2026.
type history struct {
	org, payee, customer, worker uuid.UUID
	waits                        uuid.UUID    // pending, from org to payee
	came                         uuid.UUID    // a salary that settled, and came back in two parts
	later                        [8]uuid.UUID // workers whom round pays first
}

func (b *ledgerBooks) history() history {
	b.t.Helper()
	h := history{org: uuid.New(), payee: uuid.New(), customer: uuid.New(), worker: uuid.New()}
	for i := range h.later {
		h.later[i] = uuid.New()
	}
	day := func(year int, month time.Month) time.Time {
		return time.Date(year, month, 20, 1, 2, 3, 456789000, time.UTC)
	}
	waits, settles, fails := pay(h.org, h.payee, 100), pay(h.org, h.payee, 40), pay(h.org, h.payee, 7)
	euro, there := *settles, *settles
	euro.TransferID, euro.Unit = uuid.New(), "EUR"
	there.TransferID, there.Namespace = uuid.New(), "us"
	b.must(waits, settles, fails, &euro, &there, purchase(h.customer, 9007199254740993), unlock(h.customer, 30))
	b.must(&booksgen.SettlePayouts{Namespace: "eu", TransferID: settles.TransferID, At: day(2024, 2)},
		&booksgen.FailPayouts{Namespace: "eu", TransferID: fails.TransferID, Reason: "R03"})
	first, bounce, extra := salary(h.worker, 500), salary(h.worker, 60), bonus(h.worker, 11)
	first.At, bounce.At, extra.At = day(2025, 12), day(2025, 12), day(2024, 5)
	other := bonus(uuid.New(), 8)
	other.At = day(2025, 5)
	lend := &booksgen.PostLend{Namespace: "eu", TransferID: uuid.New(), FromWorker: booksgen.WagesWorker(h.worker), ToWorker: other.Worker, Amount: 3, Unit: "USD", At: day(2025, 6)}
	b.must(first, bounce, extra, other, lend)
	b.must(arrived(first.TransferID, day(2025, 12)), arrived(lend.TransferID, day(2025, 6)), bounced(bounce.TransferID, day(2026, 1)),
		cameBack(first.TransferID, 100, day(2026, 2)), cameBack(first.TransferID, 50, day(2026, 3)))
	h.waits, h.came = waits.TransferID, first.TransferID
	return h
}

func testVerifySound(t *testing.T, b *ledgerBooks) {
	if found, proof := verify(t, b.Client); len(found) > 0 || proof != (loom.LedgerProof{}) {
		t.Errorf("an empty store: %+v, %+v", found, proof)
	}
	b.history()
	before := b.kept()
	c := b.Client
	if b.lite == nil {
		// on connections that may write nothing
		cfg := b.store.DB.Config()
		cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		c = booksClient(t, e2e.ResourceStore{DB: pool}, 0, &loom.Registry{Service: b.Registry().Service}) // and without any code of the service
	}
	found, proof := verify(t, c)
	steps, balances, totals := len(b.lines(`SELECT 1 FROM loom_events WHERE aggregate_type<>'Payment'`)), len(b.lines(`SELECT 1 FROM loom_ledger_balances`)), len(b.lines(`SELECT 1 FROM loom_ledger_totals`))
	if want := (loom.LedgerProof{Steps: int64(steps), Balances: int64(balances), Totals: int64(totals)}); len(found) > 0 || proof != want || steps < 15 {
		t.Errorf("got %+v and %+v, want %+v", found, proof, want)
	}
	// a rebuild of what is right writes nothing, and holds nobody
	done, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{})
	if want := []loom.LedgerRebuild{{Ledger: "Wages", Total: "earned", Done: true}, {Ledger: "Wages", Total: "paid", Done: true}}; err != nil || !slices.Equal(done, want) {
		t.Errorf("a rebuild answered %+v, %v", done, err)
	}
	if after := b.kept(); !slices.Equal(before, after) {
		t.Errorf("verify or rebuild changed what was right")
	}
	b.proven()

	nobody := booksClient(t, b.store, 0, &loom.Registry{Service: "boks"})
	_, no := nobody.VerifyLedgers(t.Context(), nil)
	_, none := nobody.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{})
	_, unknown := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{Ledger: "Payots"})
	for _, err := range []error{no, none, unknown} {
		if err == nil || !strings.Contains(err.Error(), "the store has no") {
			t.Errorf("a service or a ledger that is not there: %v", err)
		}
	}
}

type verifyDamage struct {
	what string
	sql  string
	want string // what verify finds, by kind
}

// verifyDamages is what somebody may do to each table. In the SQL, {org}, {payee}, {customer}, {worker}, {waits} and {came} are the
// ids of a history, and {new} is one that nobody has.
var verifyDamages = map[string][]verifyDamage{
	"entries": {
		// the balance is right
		{"another amount", `UPDATE loom_ledger_entries SET available=available+1 WHERE account='customer' AND available>1000`, "balance 1, entry 1"},
		{"two that are wrong and add up", `UPDATE loom_ledger_entries SET available=available+CASE WHEN available>0 THEN 1 ELSE -1 END WHERE account='customer'`, "entry 2"},
		// cut to 64 bits, these add up to what the balance has
		{"more than 64 bits hold", `UPDATE loom_ledger_entries SET available=CASE WHEN available>0 THEN -9218868437227405326 ELSE -9218868437227405327 END WHERE account='customer'`, "balance 1, entry 2"},
		{"a counter that no balance shows", `UPDATE loom_ledger_entries SET pending_out=0 WHERE account_id='{org}' AND transfer_id='{waits}'`, "balance 1, entry 1"},
		{"another date", `UPDATE loom_ledger_entries SET at=recorded_at WHERE transfer_id='{came}' AND version=2 AND account='worker'`, "entry 1, total 1"},
		{"another date from which it counts", `UPDATE loom_ledger_entries SET counts_from=recorded_at WHERE transfer_id='{came}' AND version=3`, "entry 2, total 2"},
		{"another date of recording", `UPDATE loom_ledger_entries SET recorded_at=at WHERE transfer_id='{came}' AND version=1 AND account='employer'`, "entry 1"},
		{"another name", `UPDATE loom_ledger_entries SET transfer='Fee', step='settled' WHERE transfer_id='{waits}'`, "entry 2"},
	},
	"entries of another": {
		{"another place in the log", `UPDATE loom_ledger_entries SET global_seq=global_seq+100000 WHERE transfer_id='{waits}'`, "entry 2"},
		{"another transfer", `UPDATE loom_ledger_entries SET transfer_id='{new}' WHERE transfer_id='{waits}'`, "entry 4"},
		{"another account", `UPDATE loom_ledger_entries SET account_id='{new}' WHERE account_id='{payee}' AND transfer_id='{waits}'`, "balance 2, entry 2"},
		{"another unit", `UPDATE loom_ledger_entries SET unit='CHF' WHERE transfer_id='{waits}'`, "balance 4, entry 4"},
		{"another namespace", `UPDATE loom_ledger_entries SET namespace='zz' WHERE transfer_id='{waits}'`, "balance 4, entry 4"},
		{"another ledger", `UPDATE loom_ledger_entries SET ledger='Payots' WHERE transfer_id='{waits}'`, "balance 4, entry 4"},
		{"one is gone", `DELETE FROM loom_ledger_entries WHERE transfer_id='{waits}' AND account='org'`, "balance 1, entry 1"},
		{"all are gone", `DELETE FROM loom_ledger_entries`, "balance 14, entry 38, total 6"},
		{"one too many", `INSERT INTO loom_ledger_entries (service, namespace, ledger, account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at)
			SELECT service, namespace, ledger, account, '{new}', unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at FROM loom_ledger_entries WHERE transfer_id='{waits}' AND account='payee'`, "balance 1, entry 1"},
	},
	"balances": {
		{"more than there is", `UPDATE loom_ledger_balances SET available=available+1000, balance=balance+1000 WHERE account='customer'`, "balance 1, unit 1"},
		{"more available alone", `UPDATE loom_ledger_balances SET available=available+1000 WHERE account='customer'`, "balance 1"},
		{"two that add up to zero", `UPDATE loom_ledger_balances SET balance=balance+CASE WHEN account='customer' THEN 5 ELSE -5 END WHERE ledger='Credits'`, "balance 2"},
		{"what moved", `UPDATE loom_ledger_balances SET moved_in=0`, "balance 7"},
		{"one is gone", `DELETE FROM loom_ledger_balances WHERE account='customer'`, "balance 1, unit 1"},
		{"all are gone", `DELETE FROM loom_ledger_balances`, "balance 14"},
		{"one too many", `INSERT INTO loom_ledger_balances (service, namespace, ledger, account, account_id, unit, balance) SELECT service, namespace, ledger, account, '{new}', unit, 5 FROM loom_ledger_balances WHERE account='customer'`, "balance 1, unit 1"},
		{"another account", `UPDATE loom_ledger_balances SET account_id='{new}' WHERE account='customer'`, "balance 2"},
	},
	"pending": {
		{"one is gone", `DELETE FROM loom_ledger_pending WHERE transfer_id='{waits}'`, "pending 1"},
		{"another", `UPDATE loom_ledger_pending SET transfer='PayOut', global_seq=1 WHERE transfer_id='{waits}'`, "pending 1"},
		{"one that is over", `INSERT INTO loom_ledger_pending (service, namespace, ledger, transfer_id, transfer, global_seq, recorded_at) SELECT service, namespace, 'Wages', '{came}', 'Salary', 1, recorded_at FROM loom_ledger_pending WHERE transfer_id='{waits}'`, "pending 1"},
		{"one that nobody posted", `UPDATE loom_ledger_pending SET transfer_id='{new}' WHERE transfer_id='{waits}'`, "pending 2"},
		{"one with the smallest id", `UPDATE loom_ledger_pending SET transfer_id='00000000-0000-0000-0000-000000000000' WHERE transfer_id='{waits}'`, "pending 2"},
	},
	"rows without a name": {
		{"an entry in no namespace", `INSERT INTO loom_ledger_entries (service, namespace, ledger, account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at) SELECT service, '', ledger, account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at FROM loom_ledger_entries WHERE transfer_id='{waits}' AND account='payee'`, "balance 1, entry 1"},
		{"an entry in no ledger", `INSERT INTO loom_ledger_entries (service, namespace, ledger, account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at) SELECT service, namespace, '', account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at FROM loom_ledger_entries WHERE transfer_id='{waits}' AND account='payee'`, "balance 1, entry 1"},
		{"an entry of no account", `INSERT INTO loom_ledger_entries (service, namespace, ledger, account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at) SELECT service, namespace, ledger, '', account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at FROM loom_ledger_entries WHERE transfer_id='{waits}' AND account='payee'`, "balance 1, entry 1"},
		{"an entry in no unit", `INSERT INTO loom_ledger_entries (service, namespace, ledger, account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at) SELECT service, namespace, ledger, account, '{new}', '', global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at FROM loom_ledger_entries WHERE transfer_id='{waits}' AND account='payee'`, "balance 1, entry 1"},
		{"an entry of nothing", `INSERT INTO loom_ledger_entries (service, namespace, ledger, account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at) SELECT service, '', '', '', '00000000-0000-0000-0000-000000000000', '', global_seq, '00000000-0000-0000-0000-000000000000', transfer, -1, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at FROM loom_ledger_entries WHERE transfer_id='{waits}' AND account='payee'`, "balance 1, entry 1"},
		{"an entry in a ledger with the name of an aggregate", `INSERT INTO loom_ledger_entries (service, namespace, ledger, account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at) SELECT service, namespace, 'Payment', account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at FROM loom_ledger_entries WHERE transfer_id='{waits}' AND account='payee'`, "balance 1, entry 1"},
		{"a balance in no namespace", `INSERT INTO loom_ledger_balances (service, namespace, ledger, account, account_id, unit, balance) SELECT service, '', ledger, account, account_id, unit, 5 FROM loom_ledger_balances WHERE account='customer'`, "balance 1, unit 1"},
		{"a balance in no ledger", `INSERT INTO loom_ledger_balances (service, namespace, ledger, account, account_id, unit, balance) SELECT service, namespace, '', account, account_id, unit, 5 FROM loom_ledger_balances WHERE account='customer'`, "balance 1, unit 1"},
		{"a balance of no account", `INSERT INTO loom_ledger_balances (service, namespace, ledger, account, account_id, unit, balance) SELECT service, namespace, ledger, '', account_id, unit, 5 FROM loom_ledger_balances WHERE account='customer'`, "balance 1, unit 1"},
		{"a balance in no unit", `INSERT INTO loom_ledger_balances (service, namespace, ledger, account, account_id, unit, balance) SELECT service, namespace, ledger, account, account_id, '', 5 FROM loom_ledger_balances WHERE account='customer'`, "balance 1, unit 1"},
		{"a balance of nothing", `INSERT INTO loom_ledger_balances (service, namespace, ledger, account, account_id, unit, balance) SELECT service, '', '', '', '00000000-0000-0000-0000-000000000000', '', 5 FROM loom_ledger_balances WHERE account='customer'`, "balance 1, unit 1"},
		{"something pending in no namespace", `INSERT INTO loom_ledger_pending (service, namespace, ledger, transfer_id, transfer, global_seq, recorded_at) SELECT service, '', ledger, transfer_id, transfer, global_seq, recorded_at FROM loom_ledger_pending WHERE transfer_id='{waits}'`, "pending 1"},
		{"something pending in no ledger", `INSERT INTO loom_ledger_pending (service, namespace, ledger, transfer_id, transfer, global_seq, recorded_at) SELECT service, namespace, '', transfer_id, transfer, global_seq, recorded_at FROM loom_ledger_pending WHERE transfer_id='{waits}'`, "pending 1"},
		{"a total in no namespace", `INSERT INTO loom_ledger_totals (service, namespace, ledger, total, account_id, unit, year, counted, taken_off) SELECT service, '', ledger, total, account_id, unit, year, counted, taken_off FROM loom_ledger_totals WHERE total='paid' AND year=2025 AND account_id='{worker}'`, "total 1"},
		{"a total in no ledger", `INSERT INTO loom_ledger_totals (service, namespace, ledger, total, account_id, unit, year, counted, taken_off) SELECT service, namespace, '', total, account_id, unit, year, counted, taken_off FROM loom_ledger_totals WHERE total='paid' AND year=2025 AND account_id='{worker}'`, "total 1"},
		{"a total without a name", `INSERT INTO loom_ledger_totals (service, namespace, ledger, total, account_id, unit, year, counted, taken_off) SELECT service, namespace, ledger, '', account_id, unit, year, counted, taken_off FROM loom_ledger_totals WHERE total='paid' AND year=2025 AND account_id='{worker}'`, "total 1"},
		{"a total in no unit", `INSERT INTO loom_ledger_totals (service, namespace, ledger, total, account_id, unit, year, counted, taken_off) SELECT service, namespace, ledger, total, account_id, '', year, counted, taken_off FROM loom_ledger_totals WHERE total='paid' AND year=2025 AND account_id='{worker}'`, "total 1"},
		{"a total that nobody declares", `INSERT INTO loom_ledger_totals (service, namespace, ledger, total, account_id, unit, year, counted, taken_off) SELECT service, namespace, ledger, 'gone', account_id, unit, year, counted, taken_off FROM loom_ledger_totals WHERE total='paid' AND year=2025 AND account_id='{worker}'`, "total 1"},
	},
	"totals": {
		{"another sum", `UPDATE loom_ledger_totals SET counted=counted+1 WHERE account_id='{worker}' AND total='paid'`, "total 2"},
		{"less taken off", `UPDATE loom_ledger_totals SET taken_off=0 WHERE total='earned'`, "total 1"},
		{"a row is gone", `DELETE FROM loom_ledger_totals WHERE total='earned' AND year=2025 AND account_id='{worker}'`, "total 1"},
		{"another year", `UPDATE loom_ledger_totals SET year=1999 WHERE total='earned' AND year=2024`, "total 2"},
		{"all rows are gone", `DELETE FROM loom_ledger_totals`, "total 6"},
		{"a step is gone", `DELETE FROM loom_ledger_total_steps WHERE transfer_id='{came}' AND version=3`, "total 2"},
		{"a step with another amount", `UPDATE loom_ledger_total_steps SET taken_off=taken_off+1 WHERE transfer_id='{came}' AND version=3 AND total='paid'`, "total 1"},
		{"a step with another date", `UPDATE loom_ledger_total_steps SET at=recorded_at WHERE transfer_id='{came}' AND version=1`, "total 1"},
		{"a step of another account", `UPDATE loom_ledger_total_steps SET account_id='{new}' WHERE transfer_id='{came}'`, "total 4"},
		{"a step of the smallest account", `UPDATE loom_ledger_total_steps SET account_id='ffffffff-ffff-ffff-ffff-ffffffffffff' WHERE transfer_id='{came}'`, "total 4"},
		{"all steps are gone", `DELETE FROM loom_ledger_total_steps`, "total 6"},
	},
}

// testVerifyDamages: verify finds each damage, and a rebuild leaves every table as it was.
func testVerifyDamages(t *testing.T, b *ledgerBooks, damages []verifyDamage, mine func(damage int) bool) {
	h := b.history()
	right := b.kept()
	if b.lite != nil && damages[0].want == verifyDamages["balances"][0].want {
		damages = append(slices.Clone(damages), verifyDamage{"a number that is not whole", `UPDATE loom_ledger_balances SET available=0.5 WHERE account='customer'`, "balance 1"})
	}
	for i, d := range damages {
		if !mine(i) {
			continue
		}
		b.exec(strings.NewReplacer("{org}", h.org.String(), "{payee}", h.payee.String(), "{customer}", h.customer.String(), "{worker}", h.worker.String(),
			"{waits}", h.waits.String(), "{came}", h.came.String(), "{new}", uuid.NewString()).Replace(d.sql))
		found, _ := verify(t, b.Client)
		if got := kinds(found); got != d.want {
			t.Errorf("%s: verify found %s, want %s. The first are\n%+v", d.what, got, d.want, found[:min(len(found), 3)])
		}
		for _, f := range found {
			if f.Kind == "" || f.Has == "" && f.Want == "" {
				t.Errorf("%s: a difference does not say what it is: %+v", d.what, f)
			}
		}
		done, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{})
		if err != nil {
			t.Fatalf("%s: %v", d.what, err)
		}
		if slices.ContainsFunc(done, func(r loom.LedgerRebuild) bool { return !r.Done }) {
			t.Errorf("%s: the rebuild answered %+v", d.what, done)
		}
		if now := b.kept(); !slices.Equal(now, right) {
			t.Fatalf("%s: after the rebuild the store has\n%s\nwant\n%s", d.what, strings.Join(now, "\n"), strings.Join(right, "\n"))
		}
	}
	b.proven()
}

// formTable is a table of a ledger, with its columns by what Loom writes in them.
type formTable struct {
	part, name                string
	ids, texts, whole, moment []string
}

var formTables = []formTable{
	{"entries", "loom_ledger_entries", []string{"account_id", "transfer_id"}, []string{"service", "namespace", "ledger", "account", "unit", "transfer", "step"}, nil, nil},
	{"numbers of entries", "loom_ledger_entries", nil, nil, []string{"global_seq", "version", "available"}, []string{"at", "counts_from", "recorded_at"}},
	{"balances", "loom_ledger_balances", []string{"account_id"}, []string{"service", "namespace", "ledger", "account", "unit"}, []string{"balance"}, nil},
	{"pending", "loom_ledger_pending", []string{"transfer_id"}, []string{"service", "namespace", "ledger", "transfer"}, []string{"global_seq"}, []string{"recorded_at"}},
	{"steps of totals", "loom_ledger_total_steps", []string{"account_id", "transfer_id"}, []string{"service", "namespace", "ledger", "total", "unit", "step"}, nil, nil},
	{"numbers of steps of totals", "loom_ledger_total_steps", nil, nil, []string{"global_seq", "version", "year", "counted"}, []string{"at", "counts_from", "recorded_at"}},
	{"totals", "loom_ledger_totals", []string{"account_id"}, []string{"service", "namespace", "ledger", "total", "unit"}, []string{"year", "counted"}, nil},
}

// testVerifyForms: SQLite keeps any value in any column. One that Go reads as the right id, name, number or date is
// still another one for each statement that looks for it. PostgreSQL has the types, and dates that are none.
func testVerifyForms(t *testing.T, b *ledgerBooks, table formTable, mine func(damage int) bool) {
	b.history()
	right := b.kept()
	var damages []string
	each := func(columns []string, values ...string) {
		for _, column := range columns {
			for _, value := range values {
				damages = append(damages, column+"="+strings.ReplaceAll(value, "{}", column))
			}
		}
	}
	some := ` WHERE recorded_at>'-infinity'`
	if b.lite == nil {
		each(table.moment, `'infinity'`, `'-infinity'`)
	} else {
		some = ` WHERE rowid%2=(SELECT MIN(rowid)%2 FROM ` + table.name + `)`
		each(table.ids, `upper({})`, `CAST({} AS blob)`, `replace({}, '-', '')`, `'{' || {} || '}'`, `{} || char(0)`, `'x' || rowid`)
		each(table.texts, `CAST({} AS blob)`)
		each(table.whole, `{}+0.5`, `CAST({} AS blob)`)
		each(table.moment, `{}+0.5`, `CAST({} AS blob)`, `strftime('%Y-%m-%dT%H:%M:%SZ', {}/1000000, 'unixepoch')`)
	}
	for i, damage := range damages {
		if !mine(i) {
			continue
		}
		b.exec(`UPDATE ` + table.name + ` SET ` + damage + some)
		if found, _ := verify(t, b.Client); len(found) == 0 {
			t.Errorf("%s: verify found nothing", damage)
		}
		if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
			t.Fatalf("%s: %v", damage, err)
		}
		if now := b.kept(); !slices.Equal(now, right) {
			t.Fatalf("%s: after the rebuild the store has\n%s\nwant\n%s", damage, strings.Join(now, "\n"), strings.Join(right, "\n"))
		}
		if found, _ := verify(t, b.Client); len(found) > 0 {
			t.Fatalf("%s: after the rebuild verify found %+v", damage, found)
		}
	}
}

// capitals writes an id of some rows in capitals, which is the same id for Go and another one for SQLite.
func (b *ledgerBooks) capitals(table, column, where string) {
	b.t.Helper()
	b.exec(`UPDATE ` + table + ` SET ` + column + `=upper(` + column + `) WHERE ` + where)
}

// testVerifyCapitals: whoever has a balance has none if its id is in capitals, and has too much if only what it spent is.
func testVerifyCapitals(t *testing.T, b *ledgerBooks) {
	customer := uuid.New()
	b.must(purchase(customer, 100))
	b.capitals("loom_ledger_entries", "account_id", "account='customer'")
	b.capitals("loom_ledger_balances", "account_id", "account='customer'")
	if found, _ := verify(t, b.Client); kinds(found) != "balance 1, entry 2, unit 1" {
		t.Errorf("verify found %+v", found)
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()
	if got := b.counters(booksgen.CreditsCustomer(customer)); got != "100 100 0 0" {
		t.Errorf("the customer has %s", got)
	}

	b.must(unlock(customer, 60))
	for _, damage := range []func(){
		func() { b.capitals("loom_ledger_entries", "account_id", "account='customer' AND balance<0") },
		func() { b.capitals("loom_ledger_entries", "transfer_id", "balance<0 AND account='customer'") },
		func() { // beside the right one
			b.exec(`INSERT INTO loom_ledger_entries SELECT service, namespace, ledger, account, upper(account_id), unit, global_seq, transfer_id, transfer, version, step, 1000, 1000, 0, 0, 1000, 0, at, counts_from, recorded_at, replaces FROM loom_ledger_entries WHERE account='customer' AND balance<0`)
		},
		func() {
			b.exec(`INSERT INTO loom_ledger_balances (service, namespace, ledger, account, account_id, unit, available, balance) SELECT service, namespace, ledger, account, upper(account_id), unit, 1000, 1000 FROM loom_ledger_balances WHERE account='customer'`)
		},
	} {
		damage()
		if found, _ := verify(t, b.Client); len(found) == 0 {
			t.Error("verify found nothing")
		}
		if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{Progress: func(r loom.LedgerRebuild) error {
			if r.Held > 0 && r.Accounts == 0 {
				b.refused("is held", unlock(customer, 60))
			}
			return nil
		}}); err != nil {
			t.Fatal(err)
		}
		if got := b.counters(booksgen.CreditsCustomer(customer)); got != "40 40 0 0" {
			t.Errorf("the customer has %s", got)
		}
		b.proven()
		wantInsufficient(t, b.refused("is too much", unlock(customer, 60)), booksgen.CreditsCustomer(customer), 40, 60)
	}
}

// testVerifyCapitalsLost: such an entry is of a step that is gone from the log. It is not thrown away, and no account that
// differs is let go beside it, since it may be of any.
func testVerifyCapitalsLost(t *testing.T, b *ledgerBooks) {
	customer, other := uuid.New(), uuid.New()
	spent := unlock(customer, 60)
	b.must(purchase(customer, 100), spent, purchase(other, 5))
	b.exec(`DELETE FROM loom_events WHERE aggregate_id='` + spent.TransferID.String() + `'`)
	b.capitals("loom_ledger_entries", "account_id", "account='customer' AND balance<0")
	b.exec(`UPDATE loom_ledger_balances SET available=7 WHERE account_id='` + other.String() + `'`)
	entries := `SELECT * FROM loom_ledger_entries ORDER BY rowid`
	before := b.lines(entries)
	for range 2 {
		done, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{})
		if err == nil || !strings.Contains(err.Error(), "1 entries cannot be read") || !strings.Contains(err.Error(), "--drop-lost") || len(done) != 3 || done[0].Ledger != "Credits" || done[0].Done {
			t.Fatalf("the rebuild answered %+v, %v", done, err)
		}
		if after := b.lines(entries); !slices.Equal(before, after) {
			t.Error("the rebuild has changed the entries")
		}
		b.refused("is held", unlock(customer, 1))
		b.refused("is held", unlock(other, 1))
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{DropLost: true}); err != nil {
		t.Fatal(err)
	}
	b.proven()
	b.must(unlock(customer, 100), unlock(other, 5))
	b.proven()
}

// testVerifyCapitalsLogged: the step itself has such an id. Nothing finds its transfer any more, so the log is broken.
func testVerifyCapitalsLogged(t *testing.T, b *ledgerBooks) {
	customer := uuid.New()
	bought := purchase(customer, 100)
	b.must(bought, unlock(customer, 60))
	b.capitals("loom_events", "aggregate_id", "aggregate_id='"+bought.TransferID.String()+"'")
	found, _ := verify(t, b.Client)
	if !slices.ContainsFunc(found, func(d loom.LedgerDifference) bool {
		return d.Kind == loom.DiffersLog && d.TransferID == bought.TransferID && strings.Contains(d.Has, strings.ToUpper(bought.TransferID.String()))
	}) {
		t.Errorf("verify found %+v", found)
	}
	// what is in such a form stays as well, as long as the log is broken
	b.exec(`UPDATE loom_ledger_entries SET transfer_id=upper(transfer_id), account_id=upper(account_id) WHERE balance<0 AND account='customer'`)
	b.capitals("loom_ledger_entries", "account_id", "transfer_id='"+bought.TransferID.String()+"' AND account='customer'")
	right := b.lines(`SELECT * FROM loom_ledger_entries WHERE transfer_id='` + bought.TransferID.String() + `' OR transfer_id<>lower(transfer_id) ORDER BY rowid`)
	if len(right) != 3 {
		t.Fatalf("there are %q", right)
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{DropLost: true}); err == nil || !strings.Contains(err.Error(), "1 steps are missing in the log, or are not as Loom writes them") {
		t.Errorf("the rebuild answered %v", err)
	}
	if now := b.lines(`SELECT * FROM loom_ledger_entries WHERE transfer_id='` + bought.TransferID.String() + `' OR transfer_id<>lower(transfer_id) ORDER BY rowid`); !slices.Equal(now, right) {
		t.Error("the rebuild has changed the entries")
	}
	if got := b.counters(booksgen.CreditsCustomer(customer)); got != "40 40 0 0" {
		t.Errorf("the customer has %s", got)
	}
	b.exec(`UPDATE loom_events SET aggregate_id=lower(aggregate_id)`)
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()
}

// testVerifyLogForms: a customer has bought 100 and spent 60, and the step that spent it cannot be found or read in the log. Verify
// says so, also if nothing else is left of it. A repair does not take its entries for wrong ones, which would give the 60 back.
func testVerifyLogForms(t *testing.T, b *ledgerBooks, mine func(damage int) bool) {
	customer := uuid.New()
	spent := unlock(customer, 60)
	b.must(purchase(customer, 100), spent)
	damages := []string{`at='infinity'`, `at='-infinity'`}
	if b.lite != nil {
		damages = []string{`aggregate_id=upper(aggregate_id)`, `version=version+0.5`, `schema_version=schema_version+0.5`, `at=at+0.5`}
		for _, column := range []string{"service", "namespace", "aggregate_type", "aggregate_id", "version", "type", "schema_version", "at"} {
			damages = append(damages, column+`=CAST(`+column+` AS blob)`)
		}
		damages = append(damages, `service=CAST(service AS blob), namespace=CAST(namespace AS blob), aggregate_type=CAST(aggregate_type AS blob)`)
	}
	tables := []string{"loom_events", "loom_ledger_entries", "loom_ledger_balances"}
	for _, table := range tables {
		b.exec(`CREATE TABLE kept_` + table + ` AS SELECT * FROM ` + table)
	}
	logged := func(what string) {
		t.Helper()
		found, _ := verify(t, b.Client)
		if n := len(slices.DeleteFunc(found, func(d loom.LedgerDifference) bool {
			return d.Kind != loom.DiffersLog || d.Account != "" || d.Namespace != "eu" || d.Ledger != "Credits" || d.TransferID != spent.TransferID
		})); n == 0 {
			t.Errorf("%s: verify does not name the step", what)
		}
	}
	entries, back := `SELECT * FROM loom_ledger_entries ORDER BY global_seq, account`, ``
	if b.lite == nil {
		back = ` OVERRIDING SYSTEM VALUE`
	}
	for i, damage := range damages {
		if !mine(i) {
			continue
		}
		b.exec(`UPDATE loom_events SET ` + damage + ` WHERE aggregate_id='` + spent.TransferID.String() + `'`)
		logged(damage)
		right := b.lines(entries)
		for _, o := range []loom.LedgerRebuildOptions{{}, {DropLost: true}, {Ledger: "Credits", All: true}} {
			done, err := b.RebuildLedgers(t.Context(), o)
			if err == nil || !strings.Contains(err.Error(), "1 steps are missing in the log, or are not as Loom writes them") || len(done) == 0 || done[0].Ledger != "Credits" || done[0].Done {
				t.Errorf("%s: the rebuild answered %+v, %v", damage, done, err)
			}
			if now := b.lines(entries); !slices.Equal(now, right) {
				t.Errorf("%s: the rebuild has changed the entries", damage)
			}
			if got := b.counters(booksgen.CreditsCustomer(customer)); got != "40 40 0 0" {
				t.Errorf("%s: the customer has %s", damage, got)
			}
			b.refused("Credits customer", unlock(customer, 60))
		}
		// all that was worked out from the step is gone as well
		b.exec(`DELETE FROM loom_ledger_entries`)
		b.exec(`DELETE FROM loom_ledger_balances`)
		logged(damage + ", and no entry")
		for _, table := range tables {
			b.exec(`DELETE FROM ` + table)
			b.exec(`INSERT INTO ` + table + back + ` SELECT * FROM kept_` + table)
		}
		b.proven()
	}
}

// testRebuildElsewhere: an entry has come into another namespace, and its step cannot be read. The entry is the last that says
// what it was, so it stays, though the log has an event at its place.
func testRebuildElsewhere(t *testing.T, b *ledgerBooks) {
	customer := uuid.New()
	spent := unlock(customer, 60)
	b.must(purchase(customer, 100), spent)
	form, back := `at='infinity'`, `at=now()`
	if b.lite != nil {
		form, back = `aggregate_id=upper(aggregate_id)`, `aggregate_id=lower(aggregate_id)`
	}
	entry := `SELECT * FROM loom_ledger_entries WHERE namespace='us'`
	for damage, restore := range map[string]string{`type='CreditsPaused'`: `type='CreditsSettled'`, form: back} {
		b.exec(`UPDATE loom_events SET ` + damage + ` WHERE aggregate_id='` + spent.TransferID.String() + `'`)
		b.exec(`UPDATE loom_ledger_entries SET namespace='us' WHERE account='customer' AND balance<0`)
		right := b.lines(entry)
		if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err == nil || !strings.Contains(err.Error(), "1 steps are missing in the log") {
			t.Errorf("%s: the rebuild answered %v", damage, err)
		}
		if now := b.lines(entry); len(right) != 1 || !slices.Equal(now, right) {
			t.Errorf("%s: the entry is %q, and was %q", damage, now, right)
		}
		b.refused("is held", unlock(customer, 1))
		b.exec(`UPDATE loom_events SET ` + restore + ` WHERE global_seq=2`)
		if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
			t.Fatal(err)
		}
		b.proven()
		if got := b.counters(booksgen.CreditsCustomer(customer)); got != "40 40 0 0" {
			t.Errorf("%s: restored, the customer has %s", damage, got)
		}
	}
}

// testVerifyBlobs: a blob comes after every text in SQLite, whatever it says. The rows of one ledger have such names, and stay, as
// its log is broken. The other ledgers are compared and repaired all the same.
func testVerifyBlobs(t *testing.T, b *ledgerBooks) {
	h := b.history()
	right := b.lines(`SELECT * FROM loom_ledger_totals ORDER BY rowid`)
	for _, table := range []string{"loom_ledger_entries", "loom_ledger_balances", "loom_ledger_pending"} {
		b.exec(`UPDATE ` + table + ` SET namespace=CASE WHEN rowid%2=0 THEN CAST(namespace AS blob) ELSE namespace END, ledger=CAST(ledger AS blob) WHERE ledger='Payouts'`)
	}
	b.exec(`UPDATE loom_events SET namespace=CAST(namespace AS blob) WHERE aggregate_id='` + h.waits.String() + `'`)
	b.exec(`UPDATE loom_events SET type='PayoutsPaused' WHERE version=2 AND aggregate_type='Payouts'`)
	b.exec(`UPDATE loom_ledger_totals SET counted=counted+5`)
	b.exec(`UPDATE loom_ledger_total_rules SET filled=false WHERE total='paid'`)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if _, err := b.VerifyLedgers(ctx, nil); !errors.Is(err, loom.ErrLedgerDiffers) {
		t.Errorf("verify answered %v", err)
	}
	done, err := b.RebuildLedgers(ctx, loom.LedgerRebuildOptions{})
	if err == nil || !strings.Contains(err.Error(), "steps are missing in the log, or are not as Loom writes them") || len(done) != 3 || done[0].Ledger != "Payouts" || done[0].Done || !done[1].Done || !done[2].Done {
		t.Errorf("the rebuild answered %+v, %v", done, err)
	}
	if now := b.lines(`SELECT * FROM loom_ledger_totals ORDER BY rowid`); len(now) != len(right) {
		t.Errorf("the totals are %q, and were %q", now, right)
	}
	if blobs := b.lines(`SELECT 1 FROM loom_ledger_entries WHERE typeof(namespace)='blob'`); len(blobs) == 0 {
		t.Error("the rebuild has removed the entries")
	}
	if _, err := b.VerifyLedgers(ctx, func(d loom.LedgerDifference) error {
		if d.Ledger != "Payouts" {
			return fmt.Errorf("%+v", d)
		}
		return nil
	}); !errors.Is(err, loom.ErrLedgerDiffers) {
		t.Errorf("after the rebuild verify answered %v", err)
	}
}

// testVerifyDeclared: a ledger or a total whose name is a blob is not left out. Nothing says what is right there, so it is an error.
func testVerifyDeclared(t *testing.T, b *ledgerBooks) {
	b.history()
	for table, columns := range map[string][]string{"loom_ledgers": {"service", "name"}, "loom_ledger_total_rules": {"service", "ledger", "total", "account"}} {
		for _, column := range columns {
			b.exec(`UPDATE ` + table + ` SET ` + column + `=CAST(` + column + ` AS blob) WHERE rowid=(SELECT MAX(rowid) FROM ` + table + `)`)
			_, proof := b.VerifyLedgers(t.Context(), nil)
			_, repair := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{})
			for _, err := range []error{proof, repair} {
				if err == nil || !strings.Contains(err.Error(), "a declaration in "+table) {
					t.Errorf("%s of %s: got %v", column, table, err)
				}
			}
			b.exec(`UPDATE ` + table + ` SET ` + column + `=CAST(` + column + ` AS text)`)
		}
	}
	b.proven()
}

// testVerifyCapitalsPages: more rows than are read at a time.
func testVerifyCapitalsPages(t *testing.T, b *ledgerBooks) {
	b.fakeUnits(1200, "eu", uuid.New())
	b.capitals("loom_ledger_entries", "account_id", "true")
	if found, _ := verify(t, b.Client); kinds(found) != "entry 1200" {
		t.Errorf("verify found %s", kinds(found))
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{DropLost: true}); err != nil {
		t.Fatal(err)
	}
	b.proven()
}

// testVerifyLost: entries whose event is gone are the last that is known of a transfer. A rebuild leaves them, and
// what they belong to is held, until somebody says that they are to go.
func testVerifyLost(t *testing.T, b *ledgerBooks) {
	h := b.history()
	gone := purchase(h.customer, 1000)
	b.must(gone)
	b.exec(`DELETE FROM loom_events WHERE aggregate_id='` + gone.TransferID.String() + `'`)
	before := b.lines(`SELECT * FROM loom_ledger_entries ORDER BY global_seq, account`)
	if got, _ := verify(t, b.Client); kinds(got) != "entry 2" {
		t.Errorf("verify found %+v", got)
	}
	for range 2 {
		done, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{})
		if err == nil || !strings.Contains(err.Error(), "2 accounts stay held") || !strings.Contains(err.Error(), "--drop-lost") || len(done) != 3 || done[0].Ledger != "Credits" || done[0].Done || !done[1].Done {
			t.Fatalf("the rebuild answered %+v, %v", done, err)
		}
	}
	if after := b.lines(`SELECT * FROM loom_ledger_entries ORDER BY global_seq, account`); !slices.Equal(before, after) {
		t.Error("the rebuild has changed the entries")
	}
	b.refused("is held", unlock(h.customer, 1))
	b.refused("is not posted a second time", gone)
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{DropLost: true}); err != nil {
		t.Fatal(err)
	}
	b.proven()
	b.must(unlock(h.customer, 1))
	b.proven()
}

// testVerifyUnread: what the log does not say cannot be written again, and nothing is made up.
func testVerifyUnread(t *testing.T, b *ledgerBooks) {
	h := b.history()
	// a rebuild of what cannot be proven changes nothing but that its two accounts are held
	kept := b.lines(`SELECT namespace, ledger, account, CAST(account_id AS text), unit, available, balance FROM loom_ledger_balances ORDER BY namespace, ledger, account, account_id, unit`)
	entries := b.lines(`SELECT * FROM loom_ledger_entries ORDER BY global_seq, account`)
	for what, damage := range map[string]string{
		"a type that is no step": `UPDATE loom_events SET type='PayoutsPaused' WHERE aggregate_id='` + h.waits.String() + `'`,
		"nothing in it":          `UPDATE loom_events SET type='PayoutsPending', data='{}' WHERE aggregate_id='` + h.waits.String() + `'`,
	} {
		b.exec(damage)
		if got, _ := verify(t, b.Client); strings.TrimPrefix(kinds(got), "held 2, ") != "log 3" || slices.ContainsFunc(got, func(d loom.LedgerDifference) bool { return d.Kind == loom.DiffersLog && d.TransferID != h.waits }) {
			t.Errorf("%s: verify found %+v", what, got)
		}
		if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err == nil || !strings.Contains(err.Error(), "1 steps are missing in the log, or are not as Loom writes them") {
			t.Errorf("%s: the rebuild answered %v", what, err)
		}
		if !slices.Equal(kept, b.lines(`SELECT namespace, ledger, account, CAST(account_id AS text), unit, available, balance FROM loom_ledger_balances ORDER BY namespace, ledger, account, account_id, unit`)) ||
			!slices.Equal(entries, b.lines(`SELECT * FROM loom_ledger_entries ORDER BY global_seq, account`)) {
			t.Errorf("%s: the rebuild has changed something", what)
		}
		if held := b.lines(`SELECT account FROM loom_ledger_balances WHERE held IS NOT NULL ORDER BY account`); len(held) != 2 {
			t.Errorf("%s: held are %v", what, held)
		}
	}
	// a step between two others
	b.exec(`DELETE FROM loom_events WHERE version=3 AND aggregate_id='` + h.came.String() + `'`)
	got, _ := verify(t, b.Client)
	got = slices.DeleteFunc(got, func(d loom.LedgerDifference) bool { return d.TransferID != h.came })
	// the step after it, and that its entries are there while the log still has other steps of the transfer
	if kinds(got) != "entry 2, log 2" {
		t.Errorf("a step between two others: verify found %+v", got)
	}
}

// testRebuildUnread: a step that cannot be read has an entry that is too high, or too few entries. The balance is
// right, and is not replaced by the wrong sum: it stays held until the log can be read again.
func testRebuildUnread(t *testing.T, b *ledgerBooks) {
	customer, other := uuid.New(), uuid.New()
	bought, spent := purchase(customer, 100), unlock(customer, 30)
	b.must(bought, spent, purchase(other, 7))
	for what, damage := range map[string][2]string{
		"its entry is too high":     {bought.TransferID.String(), "UPDATE loom_ledger_entries SET available=available+1000, balance=balance+1000, moved_in=moved_in+1000 WHERE account='customer'"},
		"its entries are gone":      {spent.TransferID.String(), "DELETE FROM loom_ledger_entries WHERE TRUE"},
		"its entry has another id":  {spent.TransferID.String(), "UPDATE loom_ledger_entries SET account_id='" + uuid.NewString() + "' WHERE account='customer'"},
		"its entry has another key": {spent.TransferID.String(), "UPDATE loom_ledger_entries SET transfer_id='" + uuid.NewString() + "' WHERE account='customer'"},
	} {
		of := ` WHERE aggregate_id='` + damage[0] + `'`
		b.exec(`UPDATE loom_events SET type='CreditsPaused'` + of)
		b.exec(damage[1] + ` AND transfer_id='` + damage[0] + `'`)
		seqs := b.lines(`SELECT MAX(global_seq) FROM loom_ledger_entries`)
		entries := `SELECT * FROM loom_ledger_entries WHERE global_seq<=` + seqs[0] + ` ORDER BY global_seq, account`
		left := b.lines(entries)
		for range 2 {
			done, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{DropLost: true})
			if err == nil || !strings.Contains(err.Error(), "is no step of ledger Credits") || len(done) == 0 || done[0].Ledger != "Credits" || done[0].Done {
				t.Errorf("%s: the rebuild answered %+v, %v", what, done, err)
			}
			if got := b.counters(booksgen.CreditsCustomer(customer)); got != "70 70 0 0" {
				t.Errorf("%s: the customer has %s after the rebuild", what, got)
			}
			var held *loom.AccountHeldError
			if err := b.refused("is held", unlock(customer, 71)); !errors.As(err, &held) {
				t.Errorf("%s: %v", what, err)
			}
			b.must(purchase(other, 1))
			if now := b.lines(entries); !slices.Equal(now, left) {
				t.Errorf("%s: the rebuild has changed the entries, which may be of that step", what)
			}
		}
		// with the log as it was, all of it can be repaired
		b.exec(`UPDATE loom_events SET type='CreditsSettled'` + of)
		if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
			t.Fatalf("%s: with the log restored: %v", what, err)
		}
		b.proven()
		if got := b.counters(booksgen.CreditsCustomer(customer)); got != "70 70 0 0" {
			t.Errorf("%s: repaired, the customer has %s", what, got)
		}
	}
	wantInsufficient(t, b.refused("is too much", unlock(customer, 71)), booksgen.CreditsCustomer(customer), 70, 71)

	// nor is a yearly total counted from such an entry, also not with All
	paid := bonus(uuid.New(), 50)
	b.must(paid)
	year := `SELECT total, year, counted, taken_off FROM loom_ledger_totals ORDER BY total`
	totals := b.lines(year)
	b.exec(`UPDATE loom_events SET type='WagesPaused' WHERE aggregate_id='` + paid.TransferID.String() + `'`)
	b.exec(`UPDATE loom_ledger_entries SET available=available*3, balance=balance*3 WHERE transfer_id='` + paid.TransferID.String() + `'`)
	for _, all := range []bool{false, true} {
		done, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{All: all})
		if err == nil || !slices.Equal(done, []loom.LedgerRebuild{{Ledger: "Wages", Held: 2}, {Ledger: "Wages", Total: "earned"}, {Ledger: "Wages", Total: "paid"}}) {
			t.Errorf("the rebuild answered %+v, %v", done, err)
		}
		if now := b.lines(year); len(totals) != 2 || !slices.Equal(now, totals) {
			t.Errorf("the totals are %v, and were %v", now, totals)
		}
	}
	// and it is not done if there is nothing left to hold
	b.exec(`DELETE FROM loom_ledger_entries WHERE ledger='Wages'`)
	b.exec(`DELETE FROM loom_ledger_balances WHERE ledger='Wages'`)
	if done, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err == nil || len(done) != 3 || done[0] != (loom.LedgerRebuild{Ledger: "Wages"}) {
		t.Errorf("with nothing to hold the rebuild answered %+v, %v", done, err)
	}
}

// testRebuildUnreadMeanwhile: the log breaks once the accounts are held, before the entries are written again. The
// wrong entry can then not be put right, so its sum is no balance, and no total is counted from it.
func testRebuildUnreadMeanwhile(t *testing.T, b *ledgerBooks) {
	paid := bonus(uuid.New(), 50)
	b.must(paid)
	of := `transfer_id='` + paid.TransferID.String() + `'`
	tables := func() []string {
		return append(b.lines(`SELECT account, available, balance FROM loom_ledger_balances ORDER BY account`),
			b.lines(`SELECT total, year, counted, taken_off FROM loom_ledger_totals ORDER BY total`)...)
	}
	right := tables()
	b.exec(`UPDATE loom_ledger_entries SET available=available*3, balance=balance*3 WHERE ` + of)
	broke := false
	done, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{All: true, Progress: func(loom.LedgerRebuild) error {
		if !broke {
			broke = true
			b.exec(`UPDATE loom_events SET type='WagesPaused' WHERE aggregate_id='` + paid.TransferID.String() + `'`)
		}
		return nil
	}})
	if err == nil || !strings.Contains(err.Error(), "1 steps are missing in the log, or are not as Loom writes them") || len(done) == 0 || done[0] != (loom.LedgerRebuild{Ledger: "Wages", Held: 2}) {
		t.Errorf("the rebuild answered %+v, %v", done, err)
	}
	if now := tables(); !slices.Equal(now, right) {
		t.Errorf("the balances and totals are %v, and were %v", now, right)
	}
	if held := b.lines(`SELECT account FROM loom_ledger_balances WHERE held IS NOT NULL`); len(held) != 2 {
		t.Errorf("held are %v", held)
	}
	b.exec(`UPDATE loom_events SET type='WagesSettled' WHERE aggregate_id='` + paid.TransferID.String() + `'`)
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatalf("with the log restored: %v", err)
	}
	b.proven()
	if now := tables(); !slices.Equal(now, right) {
		t.Errorf("repaired, the balances and totals are %v, and were %v", now, right)
	}
}

// testVerifyAggregate: an entry has the name of an aggregate for its ledger, and names an event of that. It is
// no step of a ledger, and the events of the aggregate are not taken for steps.
func testVerifyAggregate(t *testing.T, b *ledgerBooks) {
	b.must(&booksgen.Approve{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: uuid.New()}, Org: uuid.New(), Payee: uuid.New(), Amount: 5})
	right := b.kept()
	b.exec(`INSERT INTO loom_ledger_entries (service, namespace, ledger, account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at)
		SELECT n.service, n.namespace, 'Payment', n.account, n.account_id, n.unit, e.global_seq, e.aggregate_id, n.transfer, e.version, n.step, n.available, n.balance, n.pending_in, n.pending_out, n.moved_in, n.moved_out, n.at, n.counts_from, n.recorded_at
		FROM loom_ledger_entries n, loom_events e WHERE n.account='org' AND e.aggregate_type='Payment'`)
	if found, _ := verify(t, b.Client); kinds(found) != "balance 1, entry 1, log 1" {
		t.Errorf("verify found %+v", found)
	}
	// the log has an event with the id of its transfer, so nobody can say that it is lost
	wrong := b.kept()
	for _, o := range []loom.LedgerRebuildOptions{{}, {DropLost: true}} {
		if _, err := b.RebuildLedgers(t.Context(), o); err == nil || !strings.Contains(err.Error(), `a PaymentApproved of aggregate type "Payment"`) {
			t.Errorf("with %+v the rebuild answered %v", o, err)
		}
		if now := b.kept(); !slices.Equal(now, wrong) {
			t.Errorf("with %+v the rebuild has made it\n%s", o, strings.Join(now, "\n"))
		}
	}
	b.exec(`DELETE FROM loom_ledger_entries WHERE ledger='Payment'`)
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	if now := b.kept(); !slices.Equal(now, right) {
		t.Errorf("after the rebuild the store has\n%s\nwant\n%s", strings.Join(now, "\n"), strings.Join(right, "\n"))
	}
	b.proven()
}

// testRebuildSpuriousTotals: a total has rows of accounts that no transfer has paid. Whichever way it is
// written again, they go.
func testRebuildSpuriousTotals(t *testing.T, b *ledgerBooks) {
	b.history()
	right := b.kept()
	unfill := `UPDATE loom_ledger_total_rules SET filled=false, filled_namespace='', filled_account='00000000-0000-0000-0000-000000000000'`
	for what, how := range map[string]struct {
		before string
		o      loom.LedgerRebuildOptions
	}{
		"what differs":    {"", loom.LedgerRebuildOptions{}},
		"all":             {"", loom.LedgerRebuildOptions{All: true}},
		"all, not filled": {unfill, loom.LedgerRebuildOptions{All: true}},
		"not filled":      {unfill, loom.LedgerRebuildOptions{}},
	} {
		// before and after all accounts that there are, in a namespace that has none, and of a total that nobody declares
		for _, change := range []string{`'00000000-0000-0000-0000-000000000001'`, `'ffffffff-ffff-ffff-ffff-fffffffffff1'`} {
			for _, namespace := range []string{"'eu'", "'zz'", "''"} {
				b.exec(`INSERT INTO loom_ledger_totals (service, namespace, ledger, total, account_id, unit, year, counted, taken_off)
					SELECT service, ` + namespace + `, ledger, total, ` + change + `, unit, year, counted, taken_off FROM loom_ledger_totals WHERE year=2024 AND namespace='eu' AND account_id NOT IN ('00000000-0000-0000-0000-000000000001', 'ffffffff-ffff-ffff-ffff-fffffffffff1')`)
			}
			b.exec(`INSERT INTO loom_ledger_total_steps (service, namespace, ledger, total, year, global_seq, account_id, unit, transfer_id, version, step, counted, taken_off, at, counts_from, recorded_at)
				SELECT service, namespace, ledger, total, 1990, global_seq, ` + change + `, unit, transfer_id, version, step, counted, taken_off, at, counts_from, recorded_at FROM loom_ledger_total_steps WHERE year=2024 AND account_id<>` + change + `
				ON CONFLICT DO NOTHING`)
		}
		b.exec(`UPDATE loom_ledger_totals SET total=total || 'gone' WHERE namespace='zz'`)
		if how.before != "" {
			b.exec(how.before)
		}
		done, err := b.RebuildLedgers(t.Context(), how.o)
		if err != nil || slices.ContainsFunc(done, func(r loom.LedgerRebuild) bool { return !r.Done }) {
			t.Fatalf("%s: the rebuild answered %+v, %v", what, done, err)
		}
		b.proven()
		if now := b.kept(); !slices.Equal(now, right) {
			t.Errorf("%s: after the rebuild the store has\n%s\nwant\n%s", what, strings.Join(now, "\n"), strings.Join(right, "\n"))
		}
	}
}

// testVerifyUnits: one account has more units than are compared at a time, which is 2000.
func testVerifyUnits(t *testing.T, b *ledgerBooks) {
	b.fakeUnits(4001, "eu", uuid.New())
	b.exec(`INSERT INTO loom_ledger_balances (service, namespace, ledger, account, account_id, unit, available, balance, moved_in)
		SELECT service, namespace, ledger, account, account_id, unit, available, balance, moved_in FROM loom_ledger_entries`)
	b.exec(`UPDATE loom_ledger_balances SET available=6 WHERE unit IN ('U00001', 'U02000', 'U02001', 'U04000', 'U04001')`)
	b.exec(`UPDATE loom_ledger_balances SET unit='V' || unit WHERE unit='U02002'`)
	// entries that no step has written, and two totals of each unit: earned and paid
	found, proof := verify(t, b.Client)
	if got, want := kinds(found), "balance 7, entry 4001, total 8002, unit 4001"; got != want || proof.Balances != 4001 || proof.Totals != 8002 {
		t.Errorf("verify found %s, %+v, want %s", got, proof, want)
	}
}

// fakeUnits writes entries that no step has written: one for each of n units, all of one account.
func (b *ledgerBooks) fakeUnits(n int, namespace string, account uuid.UUID) {
	b.t.Helper()
	id, now := `CAST('00000000-0000-4000-8000-' || lpad(CAST(x AS text), 12, '0') AS uuid)`, `now()`
	unit := `'U' || lpad(CAST(x AS text), 5, '0')`
	if b.lite != nil {
		id, now, unit = `printf('00000000-0000-4000-8000-%012d', x)`, `1767225600000000`, `printf('U%05d', x)`
	}
	b.exec(fmt.Sprintf(`WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM s WHERE x<%d)
		INSERT INTO loom_ledger_entries (service, namespace, ledger, account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at)
		SELECT '%s', '%s', 'Wages', 'worker', '%s', %s, 1000000+x, %s, 'Bonus', 1, 'settled', 5, 5, 0, 0, 5, 0, %s, %s, %s FROM s`,
		n, b.Registry().Service, namespace, account, unit, id, now, now, now))
}

// TestLedgerVerifyMemory: what verify keeps does not grow with the number of units of one account, whichever table has
// them. It is not parallel to others, since it looks at the heap.
func TestLedgerVerifyMemory(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		b := openBooks(t, store)
		const units = 16000 // eight times what verify adds up at a time
		b.fakeUnits(units, "eu", uuid.New())
		b.exec(`INSERT INTO loom_ledger_balances (service, namespace, ledger, account, account_id, unit, balance)
			SELECT service, 'us', ledger, account, account_id, unit, 1 FROM loom_ledger_entries`)
		b.exec(`INSERT INTO loom_ledger_totals (service, namespace, ledger, total, account_id, unit, year, counted, taken_off)
			SELECT service, 'us', ledger, 'paid', account_id, 'USD', global_seq, 1, 0 FROM loom_ledger_entries`)
		live := func() int64 {
			var m runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&m)
			return int64(m.HeapAlloc)
		}
		base, most, n := live(), int64(0), 0
		proof, err := b.VerifyLedgers(t.Context(), func(loom.LedgerDifference) error {
			if n++; n%2500 == 0 {
				most = max(most, live()-base)
			}
			return nil
		})
		// an entry, a balance and two totals for each unit in eu, and a balance and a year in us. Each unit adds up to more than 0 in us
		if want := int64(7 * units); !errors.Is(err, loom.ErrLedgerDiffers) || proof.Differences != want {
			t.Fatalf("verify answered %+v, %v, want %d differences", proof, err, want)
		}
		// 3 MiB for 40,000 units, so 78 bytes for each. What verify keeps of one page is within that too, and does not get less with fewer units
		if limit := int64(3<<20) * units / 40000; most > limit {
			t.Errorf("verify kept up to %d KiB, want at most %d", most>>10, limit>>10)
		}
		t.Logf("verify kept up to %d KiB", most>>10)
	})
}

// returnedOften posts a transfer that came back in n parts of 1, and writes all but the first of these into the log without their entries.
func (b *ledgerBooks) returnedOften(n int) (id uuid.UUID) {
	b.t.Helper()
	cmd := pay(uuid.New(), uuid.New(), int64(n)+5)
	id = cmd.TransferID
	b.must(cmd, settle(id), giveBack(id, 1))
	data, more := `data || jsonb_build_object('returned', n, 'left', `+fmt.Sprint(n+5)+`-n, 'return_id', '00000000-0000-4000-8000-' || lpad(to_hex(n), 12, '0'))`, `generate_series(2, `+fmt.Sprint(n)+`) AS n`
	if b.lite != nil {
		data = `json_set(data, '$.returned', n, '$.left', ` + fmt.Sprint(n+5) + `-n, '$.return_id', '00000000-0000-4000-8000-' || printf('%012x', n))`
		more = `(WITH RECURSIVE s(n) AS (SELECT 2 UNION ALL SELECT n+1 FROM s WHERE n<` + fmt.Sprint(n) + `) SELECT n FROM s)`
	}
	b.exec(`INSERT INTO loom_events (service, namespace, aggregate_type, aggregate_id, version, type, at, data)
		SELECT service, namespace, aggregate_type, aggregate_id, n+2, type, at, ` + data + ` FROM loom_events CROSS JOIN ` + more + ` WHERE version=3 ORDER BY n`)
	return id
}

// testVerifyReturns: a return with the ReturnID of another one is found however many are between them.
func testVerifyReturns(t *testing.T, b *ledgerBooks) {
	const n = 1300
	id := b.returnedOften(n)
	steps := func() (out []int) {
		found, proof := verify(t, b.Client)
		for _, d := range found {
			if d.Kind == loom.DiffersLog && d.Account == "" {
				if out = append(out, d.Version); !strings.Contains(d.Has, "with the return_id of one before it") {
					t.Errorf("verify found %+v", d)
				}
			}
		}
		if proof.Steps != n+2 {
			t.Errorf("verify compared %d steps", proof.Steps)
		}
		return out
	}
	if got := steps(); len(got) > 0 {
		t.Errorf("each has an id of its own, and verify names %v", got)
	}
	for _, at := range [][2]int{{4, 5}, {4, 500}, {4, 501}, {500, 502}, {600, 1000}, {10, 1301}, {1290, 1302}} {
		set := func(from int) {
			if b.lite != nil {
				b.exec(fmt.Sprintf(`UPDATE loom_events SET data=json_set(data, '$.return_id', '00000000-0000-4000-8000-' || printf('%%012x', %d)) WHERE aggregate_id='%s' AND version=%d`, from-2, id, at[1]))
			} else {
				b.exec(fmt.Sprintf(`UPDATE loom_events SET data=data || jsonb_build_object('return_id', '00000000-0000-4000-8000-' || lpad(to_hex(%d), 12, '0')) WHERE aggregate_id='%s' AND version=%d`, from-2, id, at[1]))
			}
		}
		set(at[0])
		if got := steps(); !slices.Equal(got, at[1:]) {
			t.Errorf("step %d has the id of step %d, and verify names %v", at[1], at[0], got)
		}
		set(at[1])
	}
	set := `UPDATE loom_events SET data=(SELECT k.data FROM loom_events k WHERE k.version=700) WHERE version=701`
	b.exec(set)
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err == nil || !strings.Contains(err.Error(), "step 701 of transfer "+id.String()) {
		t.Errorf("the rebuild answered %v", err)
	}
}

// TestLedgerVerifyReturnsMemory: what verify keeps of a transfer does not grow with the number of its returns.
func TestLedgerVerifyReturnsMemory(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		b := openBooks(t, store)
		const n = 8000
		b.returnedOften(n)
		var early, late int64
		found := 0
		_, err := b.VerifyLedgers(t.Context(), func(d loom.LedgerDifference) error {
			if d.Kind == loom.DiffersLog {
				t.Errorf("verify found %+v", d)
			}
			// two entries are missing for each return
			if found++; found%2000 == 0 {
				var m runtime.MemStats
				runtime.GC()
				runtime.ReadMemStats(&m)
				if found <= 4000 {
					early = max(early, int64(m.HeapAlloc))
				} else {
					late = max(late, int64(m.HeapAlloc))
				}
			}
			return nil
		})
		if !errors.Is(err, loom.ErrLedgerDiffers) || found < 2*(n-1) {
			t.Fatalf("verify answered %v, %d differences", err, found)
		}
		// 8 bytes for each return, so that 16 more for each, which an id has, are found although the first 2,000 and a page do not count
		if limit := int64(8 * n); late-early > limit {
			t.Errorf("verify kept %d KiB more after %d returns than after 2000, want at most %d", (late-early)>>10, n, limit>>10)
		}
		t.Logf("verify kept %d KiB more after %d returns than after 2000", (late-early)>>10, n)
	})
}

// TestLedgerVerifyOrphansMemory: what verify keeps does not grow with the number of entries that say the same step, which the log does not have.
func TestLedgerVerifyOrphansMemory(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		b := openBooks(t, store)
		const n = 10000
		b.must(purchase(uuid.New(), 5))
		id, rows := `CAST(lpad(to_hex(x), 32, '0') AS uuid)`, `generate_series(1, %d) AS x`
		if b.lite != nil {
			id, rows = `'00000000-0000-0000-0000-' || printf('%%012x', x)`, `(WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM s WHERE x<%d) SELECT x FROM s)`
		}
		b.exec(fmt.Sprintf(`INSERT INTO loom_ledger_entries (service, namespace, ledger, account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at)
			SELECT service, namespace, ledger, account, `+id+`, unit, 1000+x, transfer_id, transfer, version+100, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at
			FROM loom_ledger_entries CROSS JOIN `+rows+` WHERE account='customer'`, n))
		var early, late int64
		found, looked := 0, 0
		_, err := b.VerifyLedgers(t.Context(), func(d loom.LedgerDifference) error {
			// each entry, then the event of the transfer that the log does have, once for some of the entries, and then each balance
			inside := d.Kind == loom.DiffersLog
			if inside {
				looked++
			}
			if found++; found%2000 == 0 || inside {
				var m runtime.MemStats
				runtime.GC()
				runtime.ReadMemStats(&m)
				if found <= 4000 && !inside {
					early = max(early, int64(m.HeapAlloc))
				} else {
					late = max(late, int64(m.HeapAlloc))
				}
			}
			return nil
		})
		if !errors.Is(err, loom.ErrLedgerDiffers) || found < 2*n || looked == 0 {
			t.Fatalf("verify answered %v, %d differences, and looked %d times for the steps", err, found, looked)
		}
		if limit := int64(256 << 10); late-early > limit {
			t.Errorf("verify kept %d KiB more after %d entries than after 2000, want at most %d", (late-early)>>10, n, limit>>10)
		}
		t.Logf("verify kept %d KiB more after %d entries than after 2000, and looked %d times for their steps", (late-early)>>10, n, looked)
	})
}

// pages posts more than is compared at a time, which is 500 steps and 100 accounts. The last transfer has its first
// step at the end of a page and the others on the next one, and the accounts end with a page.
func (b *ledgerBooks) pages() (last uuid.UUID) {
	b.t.Helper()
	org := uuid.New()
	var pays []loom.Command
	for i := range 500 {
		cmd := pay(org, uuid.New(), 20)
		cmd.TransferID = uuid.UUID{0: 1, 14: byte(i >> 8), 15: byte(i)}
		pays, last = append(pays, cmd), cmd.TransferID
	}
	b.must(pays...)
	b.must(settle(last), giveBack(last, 1), giveBack(last, 1))
	found, proof := verify(b.t, b.Client)
	if want := (loom.LedgerProof{Steps: 503, Balances: 501}); len(found) > 0 || proof != want {
		b.t.Fatalf("got %+v and %+v, want %+v", found, proof, want)
	}
	return last
}

func testVerifyPages(t *testing.T, b *ledgerBooks) {
	last := b.pages()
	right := b.kept()
	// both sides of the end of a page, and accounts and transfers on each page
	b.exec(`UPDATE loom_ledger_entries SET step='failed' WHERE version IN (1, 2) AND transfer_id='` + last.String() + `'`)
	some := ` WHERE global_seq%25=0`
	pending := len(b.lines(`SELECT 1 FROM loom_ledger_pending` + some))
	b.exec(`DELETE FROM loom_ledger_pending` + some)
	b.exec(`DELETE FROM loom_ledger_balances WHERE account_id IN (SELECT account_id FROM loom_ledger_entries` + some + ` AND account='payee')`)
	if found, _ := verify(t, b.Client); pending < 19 || kinds(found) != fmt.Sprintf("balance %d, entry 4, pending %d, unit 1", 20, pending) {
		t.Errorf("verify found %s, and %d are no more pending", kinds(found), pending)
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	if now := b.kept(); !slices.Equal(now, right) {
		t.Error("the rebuild has not made it what it was")
	}
	// the second page begins within a transfer
	b.exec(`DELETE FROM loom_events WHERE version=1 AND aggregate_id='` + last.String() + `'`)
	if found, _ := verify(t, b.Client); !slices.ContainsFunc(found, func(d loom.LedgerDifference) bool {
		return d.Kind == loom.DiffersLog && d.Version == 2 && d.Want == "a step 1 before it"
	}) {
		t.Errorf("without its first step: %+v", found)
	}
}

// testVerifyEntries: a page has to end earlier if there are more entries than its steps wrote.
func testVerifyEntries(t *testing.T, b *ledgerBooks) {
	b.pages()
	b.exec(`INSERT INTO loom_ledger_entries (service, namespace, ledger, account, account_id, unit, global_seq, transfer_id, transfer, version, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at)
		SELECT service, namespace, ledger, account, account_id, unit, global_seq+100000*n, transfer_id, transfer, version+100*n, step, available, balance, pending_in, pending_out, moved_in, moved_out, at, counts_from, recorded_at
		FROM loom_ledger_entries, (SELECT 1 AS n UNION SELECT 2) AS more`)
	// the log has other steps of each transfer, so these entries are not of one that is lost: that is said once for each, and twice for the one that is on
	// two pages
	if found, proof := verify(t, b.Client); kinds(found) != "balance 501, entry 2012, log 502" || proof.Steps != 503 {
		t.Errorf("with three times the entries: %s, %+v", kinds(found), proof)
	}
}

// testVerifyMeanwhile posts and settles while verify has read a part: all it finds is what was wrong before.
func testVerifyMeanwhile(t *testing.T, b *ledgerBooks) {
	h := b.history()
	_, before := verify(t, b.Client)
	b.exec(`UPDATE loom_ledger_entries SET step='failed' WHERE ledger='Credits' AND account='sales'`) // the first ledger that it looks at
	var found []loom.LedgerDifference
	proof, err := b.VerifyLedgers(t.Context(), func(d loom.LedgerDifference) error {
		found = append(found, d)
		cmd := salary(h.worker, 77)
		b.must(purchase(h.customer, 5), unlock(h.customer, 5), pay(h.org, h.payee, 9), cmd, arrived(cmd.TransferID, time.Time{}), cameBack(cmd.TransferID, 7, time.Time{}))
		return nil
	})
	if !errors.Is(err, loom.ErrLedgerDiffers) || kinds(found) != "entry 2" {
		t.Errorf("verify found %+v, %v", found, err)
	}
	// it is one snapshot: nothing that was posted since is counted, in the ledgers that it came to later either
	before.Differences = 2
	if proof != before {
		t.Errorf("verify compared %+v, and when it began there were %+v", proof, before)
	}
	stop := errors.New("enough")
	if _, err := b.VerifyLedgers(t.Context(), func(loom.LedgerDifference) error { return stop }); !errors.Is(err, stop) || errors.Is(err, loom.ErrLedgerDiffers) {
		t.Errorf("stopped by its caller, verify answered %v", err)
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()
}

// round takes a few transfers through each of their steps, all on accounts of h, of which some have nothing before. It is
// done to its end, so that no unit of work is cut off by the test.
func (b *ledgerBooks) round(c *loom.Client, h history) error {
	first, second, paid := salary(h.worker, 10), salary(h.later[rand.IntN(len(h.later))], 6), pay(h.org, h.payee, 4)
	lost, instead := pay(h.org, h.payee, 2), pay(h.org, h.payee, 2)
	instead.Replaces = lost.TransferID
	for _, cmds := range [][]loom.Command{
		{first, second, paid, lost, purchase(h.customer, 3)},
		{arrived(first.TransferID, time.Time{}), bounced(second.TransferID, time.Time{}), fail(lost.TransferID), instead},
		{cameBack(first.TransferID, 4, time.Time{}), &booksgen.SettlePayouts{Namespace: "eu", TransferID: paid.TransferID}},
	} {
		if err := c.Dispatch(b.t.Context(), cmds...); err != nil {
			return fmt.Errorf("%s: %w", cmds[0].LoomCommand(), err)
		}
	}
	return nil
}

// traffic does one round after the other until stop is called: by one caller on each of two clients, or by one
// on SQLite, which has one writer at a time.
func (b *ledgerBooks) traffic(h history) (rounds *atomic.Int64, stop func()) {
	b.t.Helper()
	ctx, cancel := context.WithCancel(b.t.Context())
	clients := []*loom.Client{b.Client}
	if b.lite == nil {
		clients = append(clients, ledgerClient(b.t, b.store, 0, nil))
	}
	rounds = new(atomic.Int64)
	var all sync.WaitGroup
	for _, c := range clients {
		all.Go(func() {
			for ctx.Err() == nil {
				if err := b.round(c, h); err != nil {
					b.t.Error(err)
					return
				}
				rounds.Add(1)
			}
		})
	}
	return rounds, func() { cancel(); all.Wait() }
}

func testVerifyBusy(t *testing.T, b *ledgerBooks) {
	h := b.history()
	least := 8
	if b.lite != nil {
		least = 3
	}
	rounds, stop := b.traffic(h)
	defer stop()
	deadline := time.Now().Add(30 * time.Second)
	for n := 0; n < least || rounds.Load() < int64(least); n++ {
		if found, _ := verify(t, b.Client); len(found) > 0 {
			t.Fatalf("a false alarm: %+v", found)
		}
		if time.Now().After(deadline) || t.Failed() {
			t.Fatalf("the callers did %d rounds beside %d proofs", rounds.Load(), n)
		}
	}
	stop()
	b.proven()
}

// testRebuildHolds: of two customers with 100, the balance says 1100.
func testRebuildHolds(t *testing.T, b *ledgerBooks) {
	ctx := t.Context()
	customer, unheld := uuid.New(), uuid.New()
	bought := purchase(customer, 100)
	b.must(bought, purchase(unheld, 100))
	raise := `UPDATE loom_ledger_balances SET available=available+1000, balance=balance+1000 WHERE account_id='%s'`

	// this is what the hold is for: nothing else refuses it
	b.exec(fmt.Sprintf(raise, unheld))
	b.must(unlock(unheld, 600))
	if _, err := b.RebuildLedgers(ctx, loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := b.counters(booksgen.CreditsCustomer(unheld)); got != "-500 -500 0 0" {
		t.Errorf("without a hold the customer has %s", got)
	}
	b.proven()

	b.exec(fmt.Sprintf(raise, customer))
	held := func(c *loom.Client, amount int64) {
		t.Helper()
		var held *loom.AccountHeldError
		if err := b.refusedBy(c, "is held", unlock(customer, amount)); !errors.As(err, &held) || held.Account != booksgen.CreditsCustomer(customer).LoomAccount() || held.Unit != "credit" {
			t.Errorf("got %v", err)
		}
	}
	calls := 0
	done, err := b.RebuildLedgers(ctx, loom.LedgerRebuildOptions{Progress: func(r loom.LedgerRebuild) error {
		calls++
		if r != (loom.LedgerRebuild{Ledger: "Credits", Held: 1}) {
			t.Errorf("the first that is told is %+v", r)
		}
		held(b.Client, 600) // which only the wrong balance allows
		held(b.Client, 5)
		return errStop
	}})
	if !errors.Is(err, errStop) || calls != 1 || len(done) != 3 || done[0] != (loom.LedgerRebuild{Ledger: "Credits", Held: 1}) {
		t.Fatalf("after %d calls the rebuild answered %+v, %v", calls, done, err)
	}

	// it was stopped: the account stays held, for every client, and all else goes on
	if found, _ := verify(t, b.Client); kinds(found) != "balance 1, held 1, unit 1" {
		t.Errorf("verify found %+v", found)
	}
	another := ledgerClient(t, b.store, 0, nil)
	held(another, 600)
	b.must(purchase(customer, 10), &booksgen.ReturnCredits{Namespace: "eu", TransferID: bought.TransferID, ReturnID: uuid.New(), Amount: 30, Reason: "R"}, purchase(unheld, 1000), unlock(unheld, 1))

	done, err = another.RebuildLedgers(ctx, loom.LedgerRebuildOptions{})
	if err != nil || done[0] != (loom.LedgerRebuild{Ledger: "Credits", Held: 1, Accounts: 1, Done: true}) {
		t.Fatalf("the second rebuild answered %+v, %v", done, err)
	}
	b.proven()
	wantInsufficient(t, b.refused("is too much", unlock(customer, 600)), booksgen.CreditsCustomer(customer), 80, 600)
	b.must(unlock(customer, 80))
	b.proven()

	// an account without a minimum may always pay
	org, payee := uuid.New(), uuid.New()
	b.must(pay(org, payee, 5))
	b.exec(`UPDATE loom_ledger_balances SET available=77 WHERE account='org'`)
	if _, err := b.RebuildLedgers(ctx, loom.LedgerRebuildOptions{Progress: func(r loom.LedgerRebuild) error {
		if r.Accounts == 0 && r.Total == "" {
			b.must(pay(org, payee, 5))
		}
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
	b.proven()
}

// testRebuildTakenOver: a second repair takes over what the first one holds, and is stopped. The first one cannot say that
// all is well.
func testRebuildTakenOver(t *testing.T, b *ledgerBooks) {
	customer, worker := uuid.New(), uuid.New()
	b.must(purchase(customer, 100), bonus(worker, 5))
	raise := func() { b.exec(`UPDATE loom_ledger_balances SET available=1100 WHERE account='customer'`) }
	second := func(stop error) func(loom.LedgerRebuild) error {
		calls := 0
		return func(loom.LedgerRebuild) error {
			if calls++; calls > 1 {
				return nil
			}
			_, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{Progress: func(loom.LedgerRebuild) error { return stop }})
			if !errors.Is(err, stop) {
				t.Errorf("the second repair answered %v", err)
			}
			return nil
		}
	}
	raise()
	done, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{Progress: second(errStop)})
	if err == nil || !strings.Contains(err.Error(), "1 accounts are held by another rebuild") || len(done) == 0 || done[0].Ledger != "Credits" || done[0].Done {
		t.Errorf("the first repair answered %+v, %v", done, err)
	}
	b.refused("is held", unlock(customer, 600))
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()

	// nothing differs when the first one looks, and the second one holds an account while it writes the totals
	b.exec(`UPDATE loom_ledger_total_rules SET filled=false`)
	calls := 0
	done, err = b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{Progress: func(r loom.LedgerRebuild) error {
		if calls++; calls == 1 {
			raise()
			return second(errStop)(r)
		}
		return nil
	}})
	if err == nil || !strings.Contains(err.Error(), "1 accounts are held by another rebuild") || calls < 2 || !slices.Contains(done, loom.LedgerRebuild{Ledger: "Credits"}) {
		t.Errorf("after %d calls the first repair answered %+v, %v", calls, done, err)
	}
	// of another ledger it is no matter
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{Ledger: "Wages"}); err != nil {
		t.Errorf("the repair of another ledger answered %v", err)
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()

	// if the second one comes to its end, the first one has nothing left to do
	raise()
	if done, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{Progress: second(nil)}); err != nil || !done[0].Done {
		t.Errorf("the first repair answered %+v, %v", done, err)
	}
	b.proven()
}

// testRebuildTakenBefore: another repair takes over the account while this one waits for the log lock to write its balance.
func testRebuildTakenBefore(t *testing.T, b *ledgerBooks) {
	customer := uuid.New()
	b.must(purchase(customer, 100))
	b.exec(`UPDATE loom_ledger_balances SET available=1100 WHERE account='customer'`)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	taken := make(chan error, 1)
	_, err := b.RebuildLedgers(ctx, loom.LedgerRebuildOptions{Progress: func(r loom.LedgerRebuild) error {
		if r != (loom.LedgerRebuild{Ledger: "Credits", Held: 1}) {
			return nil
		}
		tx, err := b.store.DB.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('loom_log_' || $1))`, b.Registry().Service); err != nil {
			return errors.Join(err, tx.Rollback(ctx))
		}
		go func() {
			var err error
			for waits := false; err == nil && !waits; {
				err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory' AND NOT granted
					AND database=(SELECT oid FROM pg_database WHERE datname=current_database()))`).Scan(&waits)
			}
			if err == nil {
				_, err = tx.Exec(ctx, `UPDATE loom_ledger_balances SET held=gen_random_uuid() WHERE held IS NOT NULL`)
			}
			if err == nil {
				err = tx.Commit(ctx)
			} else {
				err = errors.Join(err, tx.Rollback(ctx))
			}
			taken <- err
		}()
		return nil
	}})
	if err := <-taken; err != nil {
		t.Fatal(err)
	}
	if err == nil || !strings.Contains(err.Error(), "1 accounts are held by another rebuild") {
		t.Errorf("the repair answered %v", err)
	}
	b.refused("is held", unlock(customer, 600))
	if _, err := b.RebuildLedgers(ctx, loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()
}

// execLocked runs a statement under the log lock. Beside transfers one that changes many balances needs it: it takes these
// in no order, and could wait for a transfer that waits for it.
func (b *ledgerBooks) execLocked(stmt string) {
	b.t.Helper()
	if b.lite != nil {
		b.exec(stmt)
		return
	}
	if err := pgx.BeginFunc(b.t.Context(), b.store.DB, func(tx pgx.Tx) error {
		if _, err := tx.Exec(b.t.Context(), `SELECT pg_advisory_xact_lock(hashtext('loom_log_' || $1))`, b.Registry().Service); err != nil {
			return err
		}
		_, err := tx.Exec(b.t.Context(), stmt)
		return err
	}); err != nil {
		b.t.Fatal(err)
	}
}

// testRebuildBusy damages every table, and repairs it by two calls while transfers go on. One of the two is stopped
// each time it tells how far it is, a little later each time, and starts again. On PostgreSQL all of them run at once.
// SQLite has one writer at a time, and those that wait give up after 5 seconds. So there the transfers and the other
// call come between two transactions of the repair.
func testRebuildBusy(t *testing.T, b *ledgerBooks) {
	h := b.history()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	rounds, stop := new(atomic.Int64), func() {}
	if b.lite == nil {
		rounds, stop = b.traffic(h)
		defer stop()
	}
	for _, damage := range []string{
		`UPDATE loom_ledger_balances SET available=available+100000, balance=balance+100000, moved_in=moved_in+1 WHERE account IN ('customer', 'worker', 'org')`,
		`UPDATE loom_ledger_entries SET available=available+3, step='failed' WHERE version=1 AND account IN ('customer', 'payee')`,
		`DELETE FROM loom_ledger_entries WHERE version=2 AND account='employer'`,
		`DELETE FROM loom_ledger_pending`,
		`UPDATE loom_ledger_totals SET counted=counted+5`,
		`DELETE FROM loom_ledger_total_steps WHERE version=1 AND total='earned'`,
	} {
		b.execLocked(damage)
	}
	found, _ := verify(t, b.Client)
	for _, kind := range []string{"entry", "pending", "balance", "unit", "total"} {
		if !strings.Contains(kinds(found), kind) {
			t.Errorf("verify found %s, and nothing of %s", kinds(found), kind)
		}
	}
	before := rounds.Load()
	whole := func() {
		if _, err := b.RebuildLedgers(ctx, loom.LedgerRebuildOptions{}); err != nil {
			t.Error(err)
		}
	}
	// a call that ends while the other one holds accounts has to say so
	elsewhere := func(err error) bool {
		return err != nil && strings.Contains(err.Error(), "are held by another rebuild")
	}
	var both sync.WaitGroup
	if b.lite == nil {
		both.Go(func() {
			if _, err := b.RebuildLedgers(ctx, loom.LedgerRebuildOptions{}); err != nil && !elsewhere(err) {
				t.Error(err)
			}
		})
	}
	stops := 0
	for err := errStop; err != nil; stops++ {
		if !errors.Is(err, errStop) && !elsewhere(err) || stops > 50 {
			t.Fatalf("after %d stops: %v", stops, err)
		}
		told := 0
		_, err = b.RebuildLedgers(ctx, loom.LedgerRebuildOptions{Progress: func(r loom.LedgerRebuild) error {
			told++
			if b.lite != nil {
				if told%3 == 1 {
					if err := b.round(b.Client, h); err != nil {
						return err
					}
					rounds.Add(1)
				}
				if stops == 3 && told == 5 {
					whole()
				}
			}
			if told > 4*stops && !r.Done {
				return errStop
			}
			return nil
		}})
	}
	both.Wait()
	for rounds.Load() < before+3 && ctx.Err() == nil && !t.Failed() {
		time.Sleep(time.Millisecond) // real time: the rounds write to a real database, and ctx has their limit
	}
	stop()
	if got := rounds.Load() - before; got < 3 || stops < 3 {
		t.Errorf("only %d rounds went on beside the repair, which was stopped %d times", got, stops-1)
	}
	if left := b.lines(`SELECT account FROM loom_ledger_balances WHERE held IS NOT NULL`); len(left) > 0 {
		t.Errorf("still held are %v", left)
	}
	// a step that found a damaged total has set it aside. One more call fills it
	whole()
	b.proven()
}

func testVerifyNotFilled(t *testing.T, b *ledgerBooks) {
	b.history()
	b.exec(`UPDATE loom_ledger_total_rules SET filled=false WHERE total='earned'`)
	if found, _ := verify(t, b.Client); kinds(found) != "total 1" || found[0].Total != "earned" || !strings.Contains(found[0].Want, "loom ledger rebuild") {
		t.Errorf("verify found %+v", found)
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.exec(`UPDATE loom_ledger_totals SET total='gone' WHERE total='paid'`)
	found, _ := verify(t, b.Client)
	if !slices.ContainsFunc(found, func(d loom.LedgerDifference) bool {
		return d.Total == "gone" && strings.Contains(d.Has, "does not declare")
	}) {
		t.Errorf("rows of a total that is not declared: %+v", found)
	}
}

// testVerifyOneConnection: neither waits for a second connection while it has the first.
func testVerifyOneConnection(t *testing.T, b *ledgerBooks) {
	b.history()
	b.exec(`UPDATE loom_ledger_balances SET available=1`)
	b.exec(`DELETE FROM loom_ledger_entries WHERE account='org'`)
	b.exec(`DELETE FROM loom_ledger_totals`)
	cfg := b.store.DB.Config()
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	c := booksClient(t, e2e.ResourceStore{DB: pool}, 0, books.NewRegistry())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if _, err := c.VerifyLedgers(ctx, nil); !errors.Is(err, loom.ErrLedgerDiffers) {
		t.Errorf("verify answered %v", err)
	}
	if _, err := c.RebuildLedgers(ctx, loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()
}

// testRebuildLocks: another transaction has the log lock, as a transfer that is under way does, before the repair
// begins and again after each account. It lets go once somebody waits for the lock. The repair has to be that one before it
// reads what it adds up: a transfer that commits then would be missing in the sum. SQLite has one writer for that.
func testRebuildLocks(t *testing.T, b *ledgerBooks) {
	b.history()
	right := b.kept()
	b.exec(`UPDATE loom_ledger_balances SET available=1 WHERE ledger='Payouts'`)
	b.exec(`UPDATE loom_ledger_entries SET step='failed' WHERE ledger='Credits'`)
	b.exec(`UPDATE loom_ledger_totals SET counted=counted+5`)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var locks sync.WaitGroup
	defer locks.Wait() // before the context ends
	// lock takes the lock. waited ends it, and says whether anybody has waited for it
	lock := func() (waited func() bool) {
		tx, err := b.store.DB.Begin(ctx)
		if err == nil {
			_, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('loom_log_' || $1))`, b.Registry().Service)
		}
		if err != nil {
			t.Fatal(err)
		}
		stop, seen := make(chan struct{}), make(chan bool, 1)
		locks.Go(func() {
			waits := false
			for ended := false; err == nil && !waits && !ended; {
				select {
				case <-stop:
					ended = true
				case <-time.After(time.Millisecond):
					err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory' AND NOT granted
						AND database=(SELECT oid FROM pg_database WHERE datname=current_database()))`).Scan(&waits)
				}
			}
			seen <- waits // before the lock is free, so before the one that waits goes on
			if err := errors.Join(err, tx.Rollback(ctx)); err != nil {
				t.Error(err)
			}
		})
		return func() bool { close(stop); return <-seen }
	}
	calls, waited := 0, lock()
	_, err := b.RebuildLedgers(ctx, loom.LedgerRebuildOptions{Progress: func(r loom.LedgerRebuild) error {
		// the first call comes after accounts were held, and one with a number of accounts after one was written
		if calls++; !waited() && !r.Done && (calls == 1 || r.Accounts > 0) {
			t.Errorf("it came to %+v while another transaction had the log lock", r)
		}
		waited = lock()
		return nil
	}})
	waited()
	if err != nil || calls < 10 {
		t.Fatalf("after %d calls: %v", calls, err)
	}
	if now := b.kept(); !slices.Equal(now, right) {
		t.Error("the rebuild has not made it what it was")
	}
}
