package e2e_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
	"github.com/go-apis/loom/internal/faultschedule"
)

// half is how far from zero a new transfer may take a counter.
const half = int64(1<<62 - 1)

// ledgerBooks is one store with the books service on it, read with plain SQL.
type ledgerBooks struct {
	*loom.Client
	t     *testing.T
	store e2e.ResourceStore
	lite  *sql.DB
}

// ledgerClient is a build of the books service. change edits what it declares.
func ledgerClient(t *testing.T, store e2e.ResourceStore, release int64, change func(credits, payouts *loom.LedgerDef)) *loom.Client {
	t.Helper()
	reg := books.NewRegistry()
	if change != nil {
		change(reg.Ledgers[0], reg.Ledgers[1])
	}
	return booksClient(t, store, release, reg)
}

func booksClient(t *testing.T, store e2e.ResourceStore, release int64, reg *loom.Registry) *loom.Client {
	t.Helper()
	c, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg, Release: release, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return c
}

func openBooks(t *testing.T, store e2e.ResourceStore) *ledgerBooks {
	t.Helper()
	return openBooksWith(t, store, ledgerClient(t, store, 0, nil))
}

// openBooksWith is openBooks with a build of the test's own, whose Migrate is the first.
func openBooksWith(t *testing.T, store e2e.ResourceStore, c *loom.Client) *ledgerBooks {
	t.Helper()
	b := &ledgerBooks{Client: c, t: t, store: store}
	if store.DB == nil {
		var err error
		if b.lite, err = sql.Open("sqlite", "file:"+store.SQLitePath+"?_busy_timeout=5000"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { b.lite.Close() })
	}
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return b
}

// exec runs a statement that both stores know, without parameters.
func (b *ledgerBooks) exec(stmt string) {
	b.t.Helper()
	var err error
	if b.lite != nil {
		_, err = b.lite.ExecContext(b.t.Context(), stmt)
	} else {
		_, err = b.store.DB.Exec(b.t.Context(), stmt)
	}
	if err != nil {
		b.t.Fatal(err)
	}
}

// lines is a query's rows, each column as text.
func (b *ledgerBooks) lines(query string) []string {
	b.t.Helper()
	var out []string
	add := func(vals []any) {
		words := make([]string, len(vals))
		for i, v := range vals {
			if at, ok := v.(time.Time); ok {
				v = at.UTC().Format(time.RFC3339Nano)
			}
			words[i] = fmt.Sprint(v)
		}
		out = append(out, strings.Join(words, " "))
	}
	if b.lite != nil {
		rows, err := b.lite.QueryContext(b.t.Context(), query)
		if err != nil {
			b.t.Fatal(err)
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		for rows.Next() {
			vals, into := make([]any, len(cols)), make([]any, len(cols))
			for i := range vals {
				into[i] = &vals[i]
			}
			if err := rows.Scan(into...); err != nil {
				b.t.Fatal(err)
			}
			add(vals)
		}
		if err := rows.Err(); err != nil {
			b.t.Fatal(err)
		}
		return out
	}
	rows, err := b.store.DB.Query(b.t.Context(), query)
	if err != nil {
		b.t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			b.t.Fatal(err)
		}
		add(vals)
	}
	if err := rows.Err(); err != nil {
		b.t.Fatal(err)
	}
	return out
}

// everything is all that a transfer writes: events, entries, balances and what is pending.
func (b *ledgerBooks) everything() string {
	b.t.Helper()
	return strings.Join(slices.Concat(
		b.lines(`SELECT 'event', type, CAST(aggregate_id AS text), version FROM loom_events ORDER BY global_seq`),
		b.lines(`SELECT 'entry', account, CAST(account_id AS text), unit, global_seq, available, balance, pending_in, pending_out, moved_in, moved_out FROM loom_ledger_entries ORDER BY global_seq, account, account_id`),
		b.lines(`SELECT 'balance', account, CAST(account_id AS text), unit, available, balance, pending_in, pending_out, moved_in, moved_out FROM loom_ledger_balances ORDER BY account, account_id, unit`),
		b.lines(`SELECT 'pending', ledger, transfer, CAST(transfer_id AS text), global_seq FROM loom_ledger_pending ORDER BY global_seq`),
	), "\n")
}

// counters is available, balance, pending in and pending out of one account.
func (b *ledgerBooks) counters(ref loom.AccountRef) string {
	b.t.Helper()
	a := ref.LoomAccount()
	return strings.Join(b.lines(fmt.Sprintf(
		`SELECT available, balance, pending_in, pending_out FROM loom_ledger_balances WHERE ledger='%s' AND account='%s' AND CAST(account_id AS text)='%s'`,
		a.Ledger, a.Name, a.ID)), "; ")
}

func (b *ledgerBooks) must(cmds ...loom.Command) {
	b.t.Helper()
	if err := b.Dispatch(b.t.Context(), cmds...); err != nil {
		b.t.Fatalf("%s: %v", cmds[0].LoomCommand(), err)
	}
}

// refused dispatches what has to be refused, and finds the store as it was.
func (b *ledgerBooks) refused(want string, cmds ...loom.Command) error {
	b.t.Helper()
	return b.refusedBy(b.Client, want, cmds...)
}

func (b *ledgerBooks) refusedBy(c *loom.Client, want string, cmds ...loom.Command) error {
	b.t.Helper()
	before := b.everything()
	err := c.Dispatch(b.t.Context(), cmds...)
	if err == nil || !strings.Contains(err.Error(), want) {
		b.t.Fatalf("%s: got %v, want an error with %q", cmds[0].LoomCommand(), err, want)
	}
	if after := b.everything(); after != before {
		b.t.Fatalf("%s was refused and left something behind: before\n%s\nafter\n%s", cmds[0].LoomCommand(), before, after)
	}
	return err
}

// sound checks what holds after anything: the balances are the sums of the
// entries, those of a unit add up to zero, every step has its two entries, what is
// pending is what has no step after that one, and SQLite kept whole numbers.
func (b *ledgerBooks) sound() {
	b.t.Helper()
	if off := b.lines(`
		SELECT b.ledger, b.account, CAST(b.account_id AS text), b.unit FROM loom_ledger_balances b
		LEFT JOIN loom_ledger_entries e ON e.service=b.service AND e.namespace=b.namespace AND e.ledger=b.ledger
			AND e.account=b.account AND e.account_id=b.account_id AND e.unit=b.unit
		GROUP BY b.ledger, b.account, b.account_id, b.unit, b.namespace, b.available, b.balance, b.pending_in, b.pending_out, b.moved_in, b.moved_out
		HAVING COALESCE(SUM(e.available),0)<>b.available OR COALESCE(SUM(e.balance),0)<>b.balance
			OR COALESCE(SUM(e.pending_in),0)<>b.pending_in OR COALESCE(SUM(e.pending_out),0)<>b.pending_out
			OR COALESCE(SUM(e.moved_in),0)<>b.moved_in OR COALESCE(SUM(e.moved_out),0)<>b.moved_out
			OR b.moved_in-b.moved_out<>b.balance`); len(off) > 0 {
		b.t.Errorf("balances that are not the sum of their entries: %v", off)
	}
	if off := b.lines(`SELECT ledger, namespace, unit, SUM(balance) FROM loom_ledger_balances GROUP BY ledger, namespace, unit HAVING SUM(balance)<>0`); len(off) > 0 {
		b.t.Errorf("units that do not add up to zero: %v", off)
	}
	if off := b.lines(`
		SELECT e.global_seq, e.type FROM loom_events e WHERE e.aggregate_type IN ('Credits','Payouts','Stock','Wages')
		AND (SELECT COUNT(*) FROM loom_ledger_entries n WHERE n.global_seq=e.global_seq AND n.transfer_id=e.aggregate_id AND n.version=e.version)<>2`); len(off) > 0 {
		b.t.Errorf("steps without two entries: %v", off)
	}
	if off := b.lines(`SELECT n.global_seq, n.account FROM loom_ledger_entries n
		WHERE NOT EXISTS (SELECT 1 FROM loom_events e WHERE e.global_seq=n.global_seq AND e.aggregate_id=n.transfer_id)`); len(off) > 0 {
		b.t.Errorf("entries whose event is gone: %v", off)
	}
	waits := b.lines(`
		SELECT DISTINCT e.ledger, e.transfer, CAST(e.transfer_id AS text), e.global_seq, e.recorded_at FROM loom_ledger_entries e
		WHERE e.step='pending' AND NOT EXISTS (SELECT 1 FROM loom_ledger_entries n WHERE n.ledger=e.ledger AND n.namespace=e.namespace
			AND n.transfer_id=e.transfer_id AND n.version=2) ORDER BY e.global_seq`)
	if got := b.lines(`SELECT ledger, transfer, CAST(transfer_id AS text), global_seq, recorded_at FROM loom_ledger_pending ORDER BY global_seq`); !slices.Equal(got, waits) {
		b.t.Errorf("pending are %q\nwant %q", got, waits)
	}
	b.whole()
}

func (b *ledgerBooks) whole() {
	b.t.Helper()
	if b.lite == nil {
		return // bigint is nothing else
	}
	for _, table := range []string{"loom_ledger_balances", "loom_ledger_entries"} {
		if off := b.lines(`SELECT * FROM ` + table + ` WHERE typeof(available)<>'integer' OR typeof(balance)<>'integer'
			OR typeof(pending_in)<>'integer' OR typeof(pending_out)<>'integer'
			OR typeof(moved_in)<>'integer' OR typeof(moved_out)<>'integer'`); len(off) > 0 {
			b.t.Errorf("%s has numbers that are not whole: %v", table, off)
		}
	}
}

func purchase(customer uuid.UUID, amount int64) *booksgen.PostPurchase {
	return &booksgen.PostPurchase{Namespace: "eu", TransferID: uuid.New(), Customer: booksgen.CreditsCustomer(customer), Amount: amount}
}

func unlock(customer uuid.UUID, amount int64) *booksgen.PostUnlock {
	return &booksgen.PostUnlock{Namespace: "eu", TransferID: uuid.New(), Customer: booksgen.CreditsCustomer(customer), Amount: amount}
}

func pay(org, payee uuid.UUID, amount int64) *booksgen.PostPay {
	return &booksgen.PostPay{Namespace: "eu", TransferID: uuid.New(), Org: booksgen.PayoutsOrg(org), Payee: booksgen.PayoutsPayee(payee), Amount: amount, Unit: "USD", PaymentID: uuid.New()}
}

func payOut(payee, provider uuid.UUID, amount int64) *booksgen.PostPayOut {
	return &booksgen.PostPayOut{Namespace: "eu", TransferID: uuid.New(), Payee: booksgen.PayoutsPayee(payee), Provider: booksgen.PayoutsProvider(provider), Amount: amount, Unit: "USD"}
}

func wantInsufficient(t *testing.T, err error, account loom.AccountRef, available, asked int64) {
	t.Helper()
	var short *loom.InsufficientError
	if !errors.As(err, &short) || short.Account != account.LoomAccount() || short.Available != available || short.Asked != asked {
		t.Fatalf("got %v, want an InsufficientError for %v with %d available and %d asked", err, account.LoomAccount(), available, asked)
	}
}

func wantOutOfRange(t *testing.T, err error, account loom.AccountRef) {
	t.Helper()
	var out *loom.LedgerRangeError
	if !errors.As(err, &out) || out.Account != account.LoomAccount() {
		t.Fatalf("got %v, want a LedgerRangeError for %v", err, account.LoomAccount())
	}
}

// TestLedgerPost: what one transfer writes, and what is refused.
func TestLedgerPost(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		run := func(name string, test func(t *testing.T, b *ledgerBooks)) {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				test(t, openBooks(t, store.Own(t)))
			})
		}
		run("pending", testPostPending)
		run("instant", testPostInstant)
		run("refused", testPostRefused)
		run("minimum", testPostMinimum)
		run("again", testPostAgain)
		run("date given", testPostDate)
		for _, way := range []string{"timer", "plan", "batch"} {
			run("content as a "+way, testPostContent(way))
		}
		run("text", testPostText)
		run("dates past JSON", testPostFarDates)
		run("text over HTTP", testPostRawText)
		run("older build", testPostOlderBuild)
		run("fields of another build", testPostFieldsOfAnother)
		run("units of work", testPostUnits)
		run("half the range", testPostHalf)
		run("64 bits", testPostRange)
		run("room for returns", testPostRoomForReturns)
		run("delete", testPostDelete)
		run("declaration", testPostDeclaration)
		run("two builds", testPostTwoBuilds)
		run("plan", testPostPlan)
		run("reset", testPostReset)
		if store.Postgres() {
			run("order of statements", testPostOrder)
		}
	})
}

func testPostPending(t *testing.T, b *ledgerBooks) {
	org, payee := uuid.New(), uuid.New()
	cmd := pay(org, payee, 125)
	cmd.At = time.Date(2026, 3, 2, 9, 30, 0, 123456789, time.FixedZone("", 3600))
	b.must(cmd)
	if got := b.counters(cmd.Org); got != "-125 -125 0 125" {
		t.Errorf("the payer has %s", got)
	}
	if got := b.counters(cmd.Payee); got != "0 125 125 0" {
		t.Errorf("the receiver has %s", got)
	}
	want := fmt.Sprintf("org %s -125 -125 0 125 pending 1\npayee %s 0 125 125 0 pending 1", org, payee)
	if got := strings.Join(b.lines(`SELECT account, CAST(account_id AS text), available, balance, pending_in, pending_out, step, version FROM loom_ledger_entries ORDER BY account`), "\n"); got != want {
		t.Errorf("the entries are\n%s\nwant\n%s", got, want)
	}
	at := time.Date(2026, 3, 2, 8, 30, 0, 123456000, time.UTC)
	if got, want := b.lines(`SELECT aggregate_type, CAST(aggregate_id AS text), version, type, command FROM loom_events`),
		"Payouts "+cmd.TransferID.String()+" 1 PayoutsPending PostPay"; len(got) != 1 || got[0] != want {
		t.Fatalf("the log has %v, want %s", got, want)
	}
	var got booksgen.PayoutsPending
	if err := json.Unmarshal([]byte(b.lines(`SELECT CAST(data AS text) FROM loom_events`)[0]), &got); err != nil {
		t.Fatal(err)
	}
	if got.Transfer != "Pay" || got.From != "org" || got.FromId != org || got.To != "payee" || got.ToId != payee || got.Amount != 125 || got.Unit != "USD" ||
		got.PaymentId == nil || *got.PaymentId != cmd.PaymentID || got.Replaces != nil || !got.At.Equal(at) || !got.CountsFrom.Equal(at) {
		t.Errorf("the event says %+v", got)
	}

	// each unit has its own balance, and so has each namespace
	other := *cmd
	other.TransferID, other.Unit = uuid.New(), "EUR"
	b.must(&other)
	other.TransferID, other.Namespace = uuid.New(), "us"
	b.must(&other)
	if got := b.lines(`SELECT namespace, unit, available FROM loom_ledger_balances WHERE account='org' ORDER BY namespace, unit`); !slices.Equal(got, []string{"eu EUR -125", "eu USD -125", "us EUR -125"}) {
		t.Errorf("the payer has %v", got)
	}
	b.sound()
}

func testPostInstant(t *testing.T, b *ledgerBooks) {
	customer := uuid.New()
	// more digits than a float has
	b.must(purchase(customer, 9007199254740993))
	b.must(unlock(customer, 2))
	if got := b.counters(booksgen.CreditsCustomer(customer)); got != "9007199254740991 9007199254740991 0 0" {
		t.Errorf("the customer has %s", got)
	}
	if got := b.counters(booksgen.CreditsSales{}); got != "-9007199254740991 -9007199254740991 0 0" {
		t.Errorf("sales has %s", got)
	}
	if got := b.lines(`SELECT type FROM loom_events ORDER BY global_seq`); !slices.Equal(got, []string{"CreditsSettled", "CreditsSettled"}) {
		t.Errorf("the log has %v", got)
	}
	if got := b.lines(`SELECT DISTINCT unit, step FROM loom_ledger_entries`); !slices.Equal(got, []string{"credit settled"}) {
		t.Errorf("the entries are of %v", got)
	}
	b.sound()
}

func testPostRefused(t *testing.T, b *ledgerBooks) {
	org, payee := uuid.New(), uuid.New()
	for want, change := range map[string]func(*booksgen.PostPay){
		"above zero, not 0":        func(c *booksgen.PostPay) { c.Amount = 0 },
		"above zero, not -5":       func(c *booksgen.PostPay) { c.Amount = -5 },
		"above zero, not -9223372": func(c *booksgen.PostPay) { c.Amount = math.MinInt64 },
		"unit is missing":          func(c *booksgen.PostPay) { c.Unit = "" },
		"unit is missing: each":    func(c *booksgen.PostPay) { c.Unit = " " },
		"has a space around it":    func(c *booksgen.PostPay) { c.Unit = "USD " },
		"no namespace":             func(c *booksgen.PostPay) { c.Namespace = "" },
		"transfer_id is missing":   func(c *booksgen.PostPay) { c.TransferID = uuid.Nil },
		"org is missing":           func(c *booksgen.PostPay) { c.Org = booksgen.PayoutsOrg{} },
		"payee is missing":         func(c *booksgen.PostPay) { c.Payee = booksgen.PayoutsPayee{} },
		"replaces must name":       func(c *booksgen.PostPay) { c.Replaces = uuid.New() },
	} {
		cmd := pay(org, payee, 5)
		change(cmd)
		b.refused(want, cmd)
	}
	// a policy's command is not validated by Dispatch, and is refused all the same
	b.refused("above zero", &booksgen.Approve{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: uuid.New()}, Org: org, Payee: payee})
	if got := b.everything(); got != "" {
		t.Errorf("the store has %s", got)
	}

	// from and to one account
	id := uuid.New()
	same := ledgerClient(t, b.store, 0, func(_, payouts *loom.LedgerDef) {
		for i := range payouts.Transfers {
			if payouts.Transfers[i].Name == "PayOut" {
				payouts.Transfers[i].To = "payee"
				payouts.Transfers[i].New = func() loom.Command { return &payBetween{} }
				payouts.Transfers[i].Command = "PostPayBetween"
			}
		}
	})
	b.refusedBy(same, "nothing would move", &payBetween{Namespace: "eu", TransferID: uuid.New(), From: id, To: id, Amount: 1, Unit: "USD"})
	if err := same.Dispatch(t.Context(), &payBetween{Namespace: "eu", TransferID: uuid.New(), From: id, To: uuid.New(), Amount: 1, Unit: "USD"}); err != nil {
		t.Fatal(err)
	}
	b.sound()
}

// payBetween is what loom generate writes for a transfer between two accounts of
// one kind.
type payBetween struct {
	Namespace  string    `json:"namespace"`
	TransferID uuid.UUID `json:"transfer_id"`
	From       uuid.UUID `json:"from_payee"`
	To         uuid.UUID `json:"to_payee"`
	Amount     int64     `json:"amount"`
	Unit       string    `json:"unit"`
}

func (*payBetween) LoomCommand() string                 { return "PostPayBetween" }
func (c payBetween) CommandTarget() (string, uuid.UUID) { return c.Namespace, c.TransferID }

func testPostMinimum(t *testing.T, b *ledgerBooks) {
	customer := uuid.New()
	ref := booksgen.CreditsCustomer(customer)
	// the first debit of an account that has no row
	wantInsufficient(t, b.refused("PostUnlock: ", unlock(customer, 1)), ref, 0, 1)
	b.must(purchase(customer, 10))
	wantInsufficient(t, b.refused("is too much", unlock(customer, 11)), ref, 10, 11)
	b.must(unlock(customer, 10))
	wantInsufficient(t, b.refused("is too much", unlock(customer, 1)), ref, 0, 1)
	// sales has no minimum, and went below zero for the purchase
	if got := b.counters(booksgen.CreditsSales{}); got != "0 0 0 0" {
		t.Errorf("sales has %s", got)
	}
	b.must(purchase(customer, 4))
	if got := b.counters(booksgen.CreditsSales{}); got != "-4 -4 0 0" {
		t.Errorf("sales has %s", got)
	}

	// what is on its way in cannot be spent
	payee := uuid.New()
	strict := ledgerClient(t, b.store, 0, func(_, payouts *loom.LedgerDef) { minimum(payouts, "payee", 3) })
	if err := strict.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.sound()
	// a minimum that no amount can leave, with as much there as fits
	highest := func(min int64) {
		t.Helper()
		c := ledgerClient(t, b.store, 0, func(credits, _ *loom.LedgerDef) { minimum(credits, "customer", min) })
		if err := c.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	b.exec(fmt.Sprintf(`UPDATE loom_ledger_balances SET available=%d WHERE account='customer'`, int64(math.MaxInt64)))
	highest(math.MaxInt64)
	wantInsufficient(t, b.refused("is too much", unlock(customer, 1)), ref, math.MaxInt64, 1)
	wantInsufficient(t, b.refused("is too much", unlock(customer, half)), ref, math.MaxInt64, half)
	highest(math.MaxInt64 - 1)
	wantInsufficient(t, b.refused("is too much", unlock(customer, 2)), ref, math.MaxInt64, 2)
	b.must(unlock(customer, 1))
	wantInsufficient(t, b.refused("is too much", unlock(customer, 1)), ref, math.MaxInt64-1, 1)
	b.exec(`UPDATE loom_ledger_balances SET available=balance WHERE account='customer'`)
	if err := strict.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}

	b.must(pay(uuid.New(), payee, 100))
	wantInsufficient(t, b.refused("must keep 3", payOut(payee, uuid.New(), 1)), booksgen.PayoutsPayee(payee), 0, 1)
	b.sound()
}

func minimum(l *loom.LedgerDef, account string, min int64) {
	for i := range l.Accounts {
		if l.Accounts[i].Name == account {
			l.Accounts[i].Min = &min
		}
	}
}

func testPostAgain(t *testing.T, b *ledgerBooks) {
	cmd := pay(uuid.New(), uuid.New(), 125)
	b.must(cmd)
	after := b.everything()
	same := func(what string, again booksgen.PostPay) {
		t.Helper()
		b.must(&again)
		if got := b.everything(); got != after {
			t.Fatalf("%s wrote something: before\n%s\nafter\n%s", what, after, got)
		}
	}
	same("the same transfer again", *cmd)
	same("the same transfer twice in one dispatch", *cmd)
	b.must(cmd, cmd)

	differs := func(field string, change func(*booksgen.PostPay)) {
		t.Helper()
		other := *cmd
		change(&other)
		var mismatch *loom.TransferMismatchError
		err := b.refused("another transfer", &other)
		if !errors.As(err, &mismatch) || mismatch.Ledger != "Payouts" || mismatch.TransferID != cmd.TransferID || !slices.Equal(mismatch.Fields, []string{field}) {
			t.Errorf("another %s: got %v", field, err)
		}
	}
	differs("amount", func(c *booksgen.PostPay) { c.Amount++ })
	differs("unit", func(c *booksgen.PostPay) { c.Unit = "EUR" })
	differs("from_id", func(c *booksgen.PostPay) { c.Org = booksgen.PayoutsOrg(uuid.New()) })
	differs("to_id", func(c *booksgen.PostPay) { c.Payee = booksgen.PayoutsPayee(uuid.New()) })
	differs("payment_id", func(c *booksgen.PostPay) { c.PaymentID = uuid.New() })
	// Loom filled in the date of the first, so a date is something else
	differs("at", func(c *booksgen.PostPay) { c.At = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) })
	// also what no new transfer could say: the id is looked up first
	differs("amount", func(c *booksgen.PostPay) { c.Amount = half + 1 })
	differs("amount", func(c *booksgen.PostPay) { c.Amount = math.MaxInt64 })
	differs("amount", func(c *booksgen.PostPay) { c.Amount = 0 })
	differs("amount", func(c *booksgen.PostPay) { c.Amount = -125 })
	differs("unit", func(c *booksgen.PostPay) { c.Unit = "" })
	differs("unit", func(c *booksgen.PostPay) { c.Unit = "USD " })
	differs("from_id", func(c *booksgen.PostPay) { c.Org = booksgen.PayoutsOrg{} })
	differs("to_id", func(c *booksgen.PostPay) { c.Payee = booksgen.PayoutsPayee{} })
	differs("replaces", func(c *booksgen.PostPay) { c.Replaces = uuid.New() })
	differs("method", func(c *booksgen.PostPay) { c.Method = booksgen.PayMethodWire })
	differs("method", func(c *booksgen.PostPay) { c.Method = "cash" })
	// nor what its command refuses by itself, first in a plan as well
	var mismatch *loom.TransferMismatchError
	cash := *cmd
	cash.Method = "cash"
	if _, err := b.Plan(t.Context(), &cash, 0); !errors.As(err, &mismatch) || !slices.Equal(mismatch.Fields, []string{"method"}) {
		t.Errorf("a plan of another method: got %v", err)
	}
	cash.TransferID = uuid.New()
	b.refused("method must be one of the PayMethod values", &cash)
	b.refused("method must be one of the PayMethod values", pay(uuid.New(), uuid.New(), 1), &cash)
	if _, err := b.Plan(t.Context(), &cash, 0); err == nil || !strings.Contains(err.Error(), "method must be one of the PayMethod values") {
		t.Errorf("a plan of a new transfer by no known method: got %v", err)
	}
	// a null in a list of an enum is no value to check, and the others are checked
	receive := &booksgen.PostReceive{Namespace: "eu", TransferID: uuid.New(), Shelf: booksgen.StockShelf(uuid.New()), Amount: 1}
	receive.Tried = []*booksgen.PayMethod{nil, new(booksgen.PayMethod("cash"))}
	b.refused("tried must hold PayMethod values", receive)
	// another transfer of the ledger under its id
	fee := &booksgen.PostFee{Namespace: "eu", TransferID: cmd.TransferID, Org: cmd.Org, Amount: cmd.Amount, Unit: "USD"}
	if err := b.refused("another transfer", fee); !errors.As(err, &mismatch) || !slices.Contains(mismatch.Fields, "transfer") {
		t.Errorf("a fee under the id of a payment: got %v", err)
	}

	// a date that the caller gave is compared as the same moment
	dated := pay(uuid.New(), uuid.New(), 7)
	dated.At = time.Date(2026, 3, 2, 9, 30, 0, 123456789, time.UTC)
	b.must(dated)
	after = b.everything()
	again := *dated
	again.At = dated.At.In(time.FixedZone("", -7200))
	same("the same date in another zone", again)
	again.At = dated.At.Truncate(time.Microsecond)
	same("the date as a database gives it back", again)
	cmd = dated
	differs("at", func(c *booksgen.PostPay) { c.At = time.Time{} })
	differs("at", func(c *booksgen.PostPay) { c.At = c.At.Add(time.Microsecond) })

	// a repeat gets its first answer before a limit is looked at
	customer := uuid.New()
	b.must(purchase(customer, 5))
	spend := unlock(customer, 5)
	b.must(spend)
	b.must(spend)
	// and a declaration that made it instant since changes nothing of it
	instant := ledgerClient(t, b.store, 0, func(_, payouts *loom.LedgerDef) { instantly(payouts, "Pay") })
	after = b.everything()
	if err := instant.Dispatch(t.Context(), cmd); err != nil {
		t.Fatal(err)
	}
	if got := b.everything(); got != after {
		t.Errorf("a repeat after the declaration changed wrote\n%s", got)
	}
	// one id in another namespace is another transfer
	us := *cmd
	us.Namespace = "us"
	b.must(&us)
	b.sound()
}

// testPostDate: a date that the caller gave is told from one that Loom filled in,
// also if both are the very moment of recording.
func testPostDate(t *testing.T, b *ledgerBooks) {
	now := time.Date(2026, 3, 2, 9, 30, 0, 123456000, time.UTC)
	c, err := faultschedule.OpenController[loom.Config, loom.Client](loom.Config{
		DB: b.store.DB, SQLitePath: b.store.SQLitePath, Registry: books.NewRegistry(), Logger: slog.New(slog.DiscardHandler),
	}, faultschedule.NewClock(now))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	without, given := pay(uuid.New(), uuid.New(), 7), pay(uuid.New(), uuid.New(), 7)
	given.At = now
	if err := c.Dispatch(t.Context(), without, given); err != nil {
		t.Fatal(err)
	}
	for i, cmd := range []*booksgen.PostPay{without, given} {
		var first booksgen.PayoutsPending
		if err := json.Unmarshal([]byte(b.lines(`SELECT CAST(data AS text) FROM loom_events ORDER BY global_seq`)[i]), &first); err != nil {
			t.Fatal(err)
		}
		if !first.At.Equal(now) {
			t.Errorf("it is dated %s, want %s", first.At, now)
		}
		after := b.everything()
		if err := c.Dispatch(t.Context(), cmd); err != nil {
			t.Errorf("the same again: %v", err)
		}
		other := *cmd
		if other.At = now; cmd == given {
			other.At = time.Time{}
		}
		var mismatch *loom.TransferMismatchError
		if err := c.Dispatch(t.Context(), &other); !errors.As(err, &mismatch) || !slices.Equal(mismatch.Fields, []string{"at"}) {
			t.Errorf("asked with the date %v, then with %v: got %v", cmd.At, other.At, err)
		}
		if got := b.everything(); got != after {
			t.Errorf("a repeat wrote\n%s", got)
		}
	}
	b.sound()
}

func instantly(l *loom.LedgerDef, transfer string) {
	for i := range l.Transfers {
		if l.Transfers[i].Name == transfer {
			l.Transfers[i].Instant = true
		}
	}
}

func testPostUnits(t *testing.T, b *ledgerBooks) {
	// a policy's transfer commits with the event that it answers
	org, payment := uuid.New(), uuid.New()
	b.must(&booksgen.Approve{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: payment}, Org: org, Payee: uuid.New(), Amount: 30})
	if got := b.lines(`SELECT type FROM loom_events ORDER BY global_seq`); !slices.Equal(got, []string{"PaymentApproved", "PayoutsPending"}) {
		t.Fatalf("the log has %v", got)
	}
	if got := b.counters(booksgen.PayoutsOrg(org)); got != "-30 -30 0 30" {
		t.Errorf("the payer has %s", got)
	}
	// and a refused one takes it back
	strict := ledgerClient(t, b.store, 0, func(_, payouts *loom.LedgerDef) { minimum(payouts, "org", 0) })
	if err := strict.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	err := b.refused("too much", &booksgen.Approve{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: uuid.New()}, Org: org, Payee: uuid.New(), Amount: 1})
	wantInsufficient(t, err, booksgen.PayoutsOrg(org), -30, 1)

	// several transfers: all or none, wherever the bad one is
	one, two := uuid.New(), uuid.New()
	b.refused("too much", purchase(one, 10), purchase(two, 10), unlock(one, 11))
	b.refused("too much", unlock(one, 11), purchase(one, 10), purchase(two, 10))
	b.refused("above zero", purchase(one, 10), purchase(two, 0))
	first := purchase(one, 10)
	other := *first
	other.Amount = 11
	b.refused("another transfer", first, &other)
	// each sees those before it
	b.must(purchase(one, 10), unlock(one, 4), unlock(one, 6), purchase(two, 3))
	if got := b.counters(booksgen.CreditsCustomer(one)) + ", " + b.counters(booksgen.CreditsCustomer(two)); got != "0 0 0 0, 3 3 0 0" {
		t.Errorf("the customers have %s", got)
	}
	b.sound()
}

func testPostHalf(t *testing.T, b *ledgerBooks) {
	// builds whose transfers settle at once bring accounts where they have to be
	in := ledgerClient(t, b.store, 0, func(_, payouts *loom.LedgerDef) { instantly(payouts, "Pay") })
	out := ledgerClient(t, b.store, 0, func(_, payouts *loom.LedgerDef) { instantly(payouts, "PayOut") })
	by := func(c *loom.Client, cmd loom.Command) {
		t.Helper()
		if err := c.Dispatch(t.Context(), cmd); err != nil {
			t.Fatal(err)
		}
	}
	org, payee := uuid.New(), uuid.New()
	wantOutOfRange(t, b.refused("does not fit", pay(org, payee, half+1)), booksgen.PayoutsOrg(org))
	wantOutOfRange(t, b.refused("does not fit", pay(org, payee, math.MaxInt64)), booksgen.PayoutsOrg(org))
	b.must(pay(org, payee, half))
	wantOutOfRange(t, b.refused("does not fit", pay(org, uuid.New(), 1)), booksgen.PayoutsOrg(org))             // available of the payer
	wantOutOfRange(t, b.refused("does not fit", pay(uuid.New(), payee, 1)), booksgen.PayoutsPayee(payee))       // balance of the receiver
	wantOutOfRange(t, b.refusedBy(in, "does not fit", pay(uuid.New(), payee, 1)), booksgen.PayoutsPayee(payee)) // settled at once

	// what is on its way out, with the other counters far from their ends
	rich := uuid.New()
	by(in, pay(uuid.New(), rich, half))
	b.must(payOut(rich, uuid.New(), half))
	by(in, pay(uuid.New(), rich, half))
	if got, want := b.counters(booksgen.PayoutsPayee(rich)), fmt.Sprintf("%d %d 0 %d", half, half, half); got != want {
		t.Fatalf("the payee has %s, want %s", got, want)
	}
	wantOutOfRange(t, b.refused("does not fit", payOut(rich, uuid.New(), 1)), booksgen.PayoutsPayee(rich))

	// what is on its way in, likewise
	poor := uuid.New()
	by(out, payOut(poor, uuid.New(), half))
	b.must(pay(uuid.New(), poor, half))
	if got, want := b.counters(booksgen.PayoutsPayee(poor)), fmt.Sprintf("%d 0 %d 0", -half, half); got != want {
		t.Fatalf("the payee has %s, want %s", got, want)
	}
	wantOutOfRange(t, b.refused("does not fit", pay(uuid.New(), poor, 1)), booksgen.PayoutsPayee(poor))
	b.whole()
}

func testPostRange(t *testing.T, b *ledgerBooks) {
	// Steps that report what has happened may take an account past half of the
	// range. From there a new transfer goes back, and never over the end.
	org, payee := uuid.New(), uuid.New()
	b.must(pay(org, payee, 1))
	for _, counter := range []string{"available", "balance", "pending_out", "moved_out"} {
		end := int64(math.MinInt64 + 5)
		if counter == "pending_out" || counter == "moved_out" {
			end = math.MaxInt64 - 5
		}
		b.exec(fmt.Sprintf(`UPDATE loom_ledger_balances SET %s=%d WHERE account='org'`, counter, end))
		wantOutOfRange(t, b.refused("does not fit", pay(org, uuid.New(), 10)), booksgen.PayoutsOrg(org))
		wantOutOfRange(t, b.refused("does not fit", pay(org, uuid.New(), half)), booksgen.PayoutsOrg(org))
		b.exec(fmt.Sprintf(`UPDATE loom_ledger_balances SET %s=0 WHERE account='org'`, counter))
	}
	for _, counter := range []string{"balance", "pending_in", "moved_in"} {
		b.exec(fmt.Sprintf(`UPDATE loom_ledger_balances SET %s=%d WHERE account='payee'`, counter, int64(math.MaxInt64-5)))
		wantOutOfRange(t, b.refused("does not fit", pay(uuid.New(), payee, 10)), booksgen.PayoutsPayee(payee))
		wantOutOfRange(t, b.refused("does not fit", pay(uuid.New(), payee, half)), booksgen.PayoutsPayee(payee))
		b.exec(fmt.Sprintf(`UPDATE loom_ledger_balances SET %s=0 WHERE account='payee'`, counter))
	}
	b.exec(fmt.Sprintf(`UPDATE loom_ledger_balances SET available=%d, balance=%d WHERE account='payee'`, int64(math.MaxInt64), int64(math.MaxInt64)))
	b.must(payOut(payee, uuid.New(), 7))
	if got, want := b.counters(booksgen.PayoutsPayee(payee)), fmt.Sprintf("%d %d 0 7", int64(math.MaxInt64-7), int64(math.MaxInt64-7)); got != want {
		t.Errorf("the payee has %s, want %s", got, want)
	}
	b.whole()
}

// testPostRoomForReturns: an account that is filled again after each payment never
// has so much out that all of it could not come back, however little it holds.
func testPostRoomForReturns(t *testing.T, b *ledgerBooks) {
	c := ledgerClient(t, b.store, 0, func(_, payouts *loom.LedgerDef) { instantly(payouts, "Pay"); instantly(payouts, "PayOut") })
	by := func(cmd loom.Command) {
		t.Helper()
		if err := c.Dispatch(t.Context(), cmd); err != nil {
			t.Fatal(err)
		}
	}
	payee := uuid.New()
	ref := booksgen.PayoutsPayee(payee)
	for range 2 {
		by(pay(uuid.New(), payee, half))
		by(payOut(payee, uuid.New(), half))
	}
	if got := b.counters(ref); got != "0 0 0 0" {
		t.Fatalf("the payee has %s", got)
	}
	// 2 x half is one below the most that 64 bits hold. A third payment would
	// have brought the returns to the payee past that
	wantOutOfRange(t, b.refusedBy(c, "does not fit", pay(uuid.New(), payee, half)), ref)
	wantOutOfRange(t, b.refusedBy(c, "does not fit", pay(uuid.New(), payee, 2)), ref)
	wantOutOfRange(t, b.refused("does not fit", pay(uuid.New(), payee, 2)), ref)
	by(pay(uuid.New(), payee, 1))
	by(payOut(payee, uuid.New(), 1))
	wantOutOfRange(t, b.refusedBy(c, "does not fit", payOut(payee, uuid.New(), 1)), ref)
	wantOutOfRange(t, b.refusedBy(c, "does not fit", pay(uuid.New(), payee, 1)), ref)
	b.sound()
	// all that it paid comes back, and then all that it got goes back; or the
	// other way round
	for _, column := range []string{"available", "balance"} {
		b.exec(fmt.Sprintf(`UPDATE loom_ledger_balances SET %[1]s=%[1]s+moved_out WHERE account='payee'`, column))
		b.whole()
		b.exec(fmt.Sprintf(`UPDATE loom_ledger_balances SET %[1]s=%[1]s-moved_in WHERE account='payee'`, column))
		b.exec(fmt.Sprintf(`UPDATE loom_ledger_balances SET %[1]s=%[1]s-moved_in WHERE account='payee'`, column))
		b.whole()
		b.exec(fmt.Sprintf(`UPDATE loom_ledger_balances SET %[1]s=%[1]s+moved_out WHERE account='payee'`, column))
	}
	b.sound()
}

// noLedgers is a build of the same service that declares nothing.
func noLedgers(t *testing.T, store e2e.ResourceStore) *loom.Client {
	t.Helper()
	c, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: &loom.Registry{Service: "books"}, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return c
}

func testPostDelete(t *testing.T, b *ledgerBooks) {
	customer := uuid.New()
	cmd := purchase(customer, 5)
	b.must(cmd)
	// a payment whose transfer has its id: a delete goes by id, whatever the type
	payment := uuid.New()
	b.must(&booksgen.Approve{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: payment}, Org: uuid.New(), Payee: uuid.New(), Amount: 30})
	before := b.everything()
	// a build from before the ledgers, or that has none, knows of no transfer
	for build, c := range map[string]*loom.Client{"this build": b.Client, "one without ledgers": noLedgers(t, b.store)} {
		for _, id := range []uuid.UUID{cmd.TransferID, payment} {
			for what, remove := range map[string]func(context.Context, string, uuid.UUID) (*loom.StreamDeletion, error){"DeleteStream": c.DeleteStream, "PreviewDeleteStream": c.PreviewDeleteStream} {
				if _, err := remove(t.Context(), "eu", id); !errors.Is(err, loom.ErrTransferStays) || !strings.Contains(err.Error(), id.String()) {
					t.Errorf("%s of %s: got %v, want ErrTransferStays", what, build, err)
				}
			}
		}
	}
	rec := httptest.NewRecorder()
	b.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/streams/delete",
		strings.NewReader(fmt.Sprintf(`{"namespace":"eu","ids":["%s"]}`, cmd.TransferID))))
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "never deleted") {
		t.Errorf("the API answers a delete with %d %s", rec.Code, rec.Body)
	}
	b.must(cmd) // still the same transfer
	if got := b.everything(); got != before {
		t.Errorf("before\n%s\nafter\n%s", before, got)
	}
	testPostDeleteDamaged(t, b)
	// what is no transfer can go, also under the id that one has elsewhere
	b.must(&booksgen.MarkPaid{CommandBase: loom.CommandBase{Namespace: "us", AggregateID: payment}})
	if res, err := b.DeleteStream(t.Context(), "us", payment); err != nil || res.Events != 1 {
		t.Errorf("deleting a payment without a transfer: %+v, %v", res, err)
	}
	b.sound()

	// amounts without their events, however that came to be, are still amounts
	b.exec(`DELETE FROM loom_events`)
	b.refused("not posted a second time", cmd)
	more := *cmd
	more.Amount, more.Customer = 6, booksgen.CreditsCustomer(uuid.New())
	b.refused("not posted a second time", &more)
	b.must(purchase(customer, 1)) // any other goes on
	other := ledgerClient(t, b.store, 0, func(credits, _ *loom.LedgerDef) { credits.Scale = 2 })
	for what, err := range map[string]error{"Migrate": other.Migrate(t.Context()), "Start": other.Start(t.Context(), time.Second)} {
		if err == nil || !strings.Contains(err.Error(), "declare another ledger") {
			t.Errorf("%s of a build with another scale: got %v", what, err)
		}
	}
}

// testPostDeleteDamaged: a transfer stays also if the content of its event is damaged, gone or in the archive.
func testPostDeleteDamaged(t *testing.T, b *ledgerBooks) {
	t.Helper()
	damages := map[string]string{
		"without its fields":            `data='{}'`,
		"without content":               `data='null'`,
		"of another shape":              `data='[1]'`,
		"archived":                      `data='null', archive_state=1`,
		"archived, and of another type": `data='null', archive_state=1, type='Unknown'`,
	}
	if b.lite != nil { // PostgreSQL keeps no such content
		damages["that is no JSON"] = `data='{"transfer":'`
	}
	bare := noLedgers(t, b.store)
	for damage, set := range damages {
		cmd := purchase(uuid.New(), 5)
		b.must(cmd)
		b.exec(fmt.Sprintf(`UPDATE loom_events SET %s WHERE CAST(aggregate_id AS text)='%s'`, set, cmd.TransferID))
		before := b.everything()
		for build, c := range map[string]*loom.Client{"this build": b.Client, "one without ledgers": bare} {
			for what, remove := range map[string]func(context.Context, string, uuid.UUID) (*loom.StreamDeletion, error){"PreviewDeleteStream": c.PreviewDeleteStream, "DeleteStream": c.DeleteStream} {
				if _, err := remove(t.Context(), "eu", cmd.TransferID); !errors.Is(err, loom.ErrTransferStays) {
					t.Errorf("%s of %s, of an event %s: got %v, want ErrTransferStays", what, build, damage, err)
				}
			}
		}
		if got := b.everything(); got != before {
			t.Errorf("an event %s: before\n%s\nafter\n%s", damage, before, got)
		}
	}
}

func testPostDeclaration(t *testing.T, b *ledgerBooks) {
	kept := func() string {
		return strings.Join(append(b.lines(`SELECT name, unit, scale FROM loom_ledgers ORDER BY name`),
			b.lines(`SELECT ledger, account, COALESCE(minimum, -1) FROM loom_ledger_accounts ORDER BY ledger, account`)...), "; ")
	}
	const declared = "Credits credit 0; Payouts currency 8; Stock piece 0; Wages currency 2; Credits customer 0; Credits sales -1; Payouts fees -1; Payouts org -1; Payouts payee -1; Payouts provider -1; Stock shelf -1; Stock supplier -1; Wages employer -1; Wages fund -1; Wages worker -1"
	if got := kept(); got != declared {
		t.Fatalf("the store keeps %s", got)
	}
	scale := ledgerClient(t, b.store, 0, func(_, payouts *loom.LedgerDef) { payouts.Scale = 2 })
	unit := ledgerClient(t, b.store, 0, func(credits, _ *loom.LedgerDef) { credits.Unit = "point" })
	// Migrate has not run for this build: its amounts mean something else
	b.refusedBy(scale, "with 8 decimals, and this build declares currency with 2", pay(uuid.New(), uuid.New(), 1))
	// before the first transfer both may change
	if err := scale.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.refused("with 2 decimals, and this build declares currency with 8", pay(uuid.New(), uuid.New(), 1))
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.must(pay(uuid.New(), uuid.New(), 1), purchase(uuid.New(), 1))
	for want, c := range map[string]*loom.Client{"loom: ledger Payouts: ": scale, "loom: ledger Credits: ": unit} {
		for what, err := range map[string]error{"Migrate": c.Migrate(t.Context()), "Start": c.Start(t.Context(), time.Second)} {
			if err == nil || !strings.HasPrefix(err.Error(), want) || !strings.Contains(err.Error(), "declare another ledger") {
				t.Errorf("%s of a build with another unit or scale: got %v, want %s…", what, err, want)
			}
		}
	}
	if got := kept(); got != declared {
		t.Errorf("the refused builds changed what the store keeps to %s", got)
	}
	b.refusedBy(scale, "this build declares", pay(uuid.New(), uuid.New(), 1))
	if err := b.Start(t.Context(), time.Second); err != nil {
		t.Errorf("the build that declares what is stored: %v", err)
	}

	// an account that Migrate has not written may have a minimum
	b.exec(`DELETE FROM loom_ledger_accounts WHERE account='sales'`)
	b.refused("run Migrate", purchase(uuid.New(), 1))
	b.exec(`DELETE FROM loom_ledgers`)
	b.refused("run Migrate", purchase(uuid.New(), 1))
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.must(purchase(uuid.New(), 1))

	// a store from before there were ledgers: the build starts, so that it can
	// serve Migrate, and posts nothing until then
	bare := b.store.Another(t)
	early := ledgerClient(t, bare, 0, nil)
	if err := noLedgers(t, bare).Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := early.Start(t.Context(), time.Second); err != nil {
		t.Fatal(err)
	}
	if err := early.Dispatch(t.Context(), purchase(uuid.New(), 1)); err == nil || !strings.Contains(err.Error(), "run Migrate") {
		t.Errorf("a transfer before Migrate: got %v", err)
	}
	if err := early.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := early.Dispatch(t.Context(), purchase(uuid.New(), 1)); err != nil {
		t.Error(err)
	}
	plan, err := early.MigrationPlan(t.Context())
	if err != nil || plan.Status != "current" {
		t.Errorf("the migration plan is %+v, %v", plan, err)
	}
}

func testPostTwoBuilds(t *testing.T, b *ledgerBooks) {
	without := func(credits, _ *loom.LedgerDef) {
		for i := range credits.Accounts {
			credits.Accounts[i].Min = nil
		}
	}
	before := ledgerClient(t, b.store, 1, without)
	after := ledgerClient(t, b.store, 2, nil)
	customer := uuid.New()
	ref := booksgen.CreditsCustomer(customer)
	migrate := func(c *loom.Client) {
		t.Helper()
		if err := c.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	post := func(c *loom.Client, cmd loom.Command) {
		t.Helper()
		if err := c.Dispatch(t.Context(), cmd); err != nil {
			t.Fatal(err)
		}
	}
	// none is stored: both may take the account below zero, also the one that
	// declares a minimum
	migrate(before)
	post(before, unlock(customer, 1))
	post(after, unlock(customer, 1))
	// it is stored: neither may, also the one that does not declare it
	migrate(after)
	wantInsufficient(t, b.refusedBy(before, "too much", unlock(customer, 1)), ref, -2, 1)
	wantInsufficient(t, b.refusedBy(after, "too much", unlock(customer, 1)), ref, -2, 1)
	// a rollback, whose Migrate runs with it, does not take the minimum away
	migrate(before)
	wantInsufficient(t, b.refusedBy(before, "too much", unlock(customer, 1)), ref, -2, 1)
	// a later release does
	later := ledgerClient(t, b.store, 3, without)
	migrate(later)
	post(before, unlock(customer, 1))
	post(after, unlock(customer, 1))
	b.sound()
}

func testPostPlan(t *testing.T, b *ledgerBooks) {
	customer := uuid.New()
	cmd := purchase(customer, 5)
	before := b.everything()
	plan, err := b.Plan(t.Context(), cmd, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Events) != 1 || plan.Events[0].Type != "CreditsSettled" || plan.Version != 0 {
		t.Errorf("the plan is %+v", plan)
	}
	if got := b.everything(); got != before {
		t.Fatalf("a plan wrote\n%s", got)
	}
	if err := b.RunPlan(t.Context(), "eu", plan.ID); err != nil {
		t.Fatal(err)
	}
	if got := b.counters(booksgen.CreditsCustomer(customer)); got != "5 5 0 0" {
		t.Errorf("the customer has %s", got)
	}
	if _, err := b.Plan(t.Context(), unlock(customer, 6), 0); err == nil {
		t.Error("a plan of more than there is was made")
	}
	b.sound()
}

func testPostReset(t *testing.T, b *ledgerBooks) {
	customer := uuid.New()
	b.must(purchase(customer, 5))
	if _, err := b.Reset(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := b.everything(); got != "" {
		t.Errorf("after the reset the store has\n%s", got)
	}
	// the store needs no Migrate, and still knows the minimum
	wantInsufficient(t, b.refused("too much", unlock(customer, 1)), booksgen.CreditsCustomer(customer), 0, 1)
	b.must(purchase(customer, 5))
}

// statements records what a pool sends.
type statements struct {
	mu   sync.Mutex
	sent []string
}

func (s *statements) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	line := strings.Join(strings.Fields(q.SQL), " ")
	if strings.Contains(line, "loom_ledger_balances") {
		line += fmt.Sprintf(" [%v]", q.Args[3])
	}
	s.sent = append(s.sent, line)
	return ctx
}

// take is what was sent since the last take.
func (s *statements) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	sent := s.sent
	s.sent = nil
	return sent
}

func (*statements) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// tracedPool is a pool on the store that records what it sends.
func tracedPool(t *testing.T, store e2e.ResourceStore) (*pgxpool.Pool, *statements) {
	t.Helper()
	cfg, sent := store.DB.Config(), &statements{}
	cfg.ConnConfig.Tracer = sent
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool, sent
}

// kindsOf says what each statement is for, and leaves out those that are none of a
// ledger's.
func kindsOf(sent []string) []string {
	var got []string
	for _, line := range sent {
		if strings.HasPrefix(line, "INSERT INTO loom_event_floors ") {
			continue // once for each type of event, and it reads the other floors in the same statement
		}
		for _, kind := range [][2]string{
			{"pg_advisory_xact_lock", "lock"}, {"INSERT INTO loom_events", "append"},
			{"INSERT INTO loom_ledger_balances", "zero"}, {"UPDATE loom_ledger_balances", "add"}, {"INSERT INTO loom_ledger_entries", "entry"},
			{"INSERT INTO loom_ledger_pending", "waits"}, {"DELETE FROM loom_ledger_pending", "waits no more"}, {"INSERT INTO loom_timers", "timer"}, {"DELETE FROM loom_timers", "no timer"},
			{"FROM loom_events", "read the transfer"}, {"FROM loom_ledger_entries", "read its entries"}, {"FROM loom_ledger", "read the declaration"}, {" FROM ", "read something else"},
		} {
			if !strings.Contains(line, kind[0]) {
				continue
			}
			if i := strings.LastIndex(line, "["); i >= 0 {
				kind[1] += " " + line[i:]
			}
			got = append(got, kind[1])
			break
		}
	}
	return got
}

// testPostOrder: the log lock, then what is read, then the event, then the
// balances in the order of their keys, whichever way the money goes.
func testPostOrder(t *testing.T, b *ledgerBooks) {
	pool, sent := tracedPool(t, b.store)
	c, err := loom.New(loom.Config{DB: pool, Registry: books.NewRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	customer := uuid.New()
	for _, cmd := range []loom.Command{purchase(customer, 5), unlock(customer, 5)} {
		sent.take()
		if err := c.Dispatch(t.Context(), cmd); err != nil {
			t.Fatal(err)
		}
		all := sent.take()
		got := kindsOf(all)
		// the append takes the lock again, which the transaction holds
		want := []string{"lock", "read the declaration", "read the transfer", "read its entries", "read the declaration", "read the declaration", "lock", "append",
			"zero [customer]", "add [customer]", "entry", "zero [sales]", "add [sales]", "entry"}
		if !slices.Equal(got, want) {
			t.Errorf("%s sent %q\nwant %q\nin full:\n%s", cmd.LoomCommand(), got, want, strings.Join(all, "\n"))
		}
	}
}

// TestLedgerPostTogether: many callers at once, through two clients.
func TestLedgerPostTogether(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		run := func(name string, test func(t *testing.T, b *ledgerBooks, together func(...loom.Command) []error)) {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				b := openBooks(t, store.Own(t))
				clients := []*loom.Client{b.Client, ledgerClient(t, b.store, 0, nil)}
				test(t, b, func(cmds ...loom.Command) []error {
					errs := make([]error, len(cmds))
					var wg sync.WaitGroup
					start := make(chan struct{})
					for i, cmd := range cmds {
						wg.Go(func() {
							<-start
							errs[i] = clients[i%2].Dispatch(t.Context(), cmd)
						})
					}
					close(start)
					wg.Wait()
					return errs
				})
				b.sound()
			})
		}
		all := func(t *testing.T, errs []error) {
			t.Helper()
			if err := errors.Join(errs...); err != nil {
				t.Fatal(err)
			}
		}
		run("accounts without a row", func(t *testing.T, b *ledgerBooks, together func(...loom.Command) []error) {
			customer := uuid.New()
			var cmds []loom.Command
			sum := int64(0)
			for i := range int64(40) {
				cmds = append(cmds, purchase(customer, i+1))
				sum += i + 1
			}
			all(t, together(cmds...))
			if got, want := b.counters(booksgen.CreditsCustomer(customer)), fmt.Sprintf("%d %d 0 0", sum, sum); got != want {
				t.Errorf("the customer has %s, want %s", got, want)
			}
			if got, want := b.counters(booksgen.CreditsSales{}), fmt.Sprintf("%d %d 0 0", -sum, -sum); got != want {
				t.Errorf("sales has %s, want %s", got, want)
			}
		})
		run("crossing pairs", func(t *testing.T, b *ledgerBooks, together func(...loom.Command) []error) {
			one, two := uuid.New(), uuid.New()
			b.must(purchase(one, 100), purchase(two, 100))
			var cmds []loom.Command
			for range 10 {
				cmds = append(cmds, purchase(one, 3), unlock(one, 2), unlock(two, 2), purchase(two, 3))
			}
			all(t, together(cmds...))
			for _, id := range []uuid.UUID{one, two} {
				if got := b.counters(booksgen.CreditsCustomer(id)); got != "110 110 0 0" {
					t.Errorf("a customer has %s", got)
				}
			}
		})
		run("crossing dispatches", func(t *testing.T, b *ledgerBooks, together func(...loom.Command) []error) {
			one, two := uuid.New(), uuid.New()
			b.must(purchase(one, 100), purchase(two, 100))
			errs := make([]error, 20)
			var wg sync.WaitGroup
			for i := range errs {
				first, second := one, two
				if i%2 == 1 {
					first, second = two, one
				}
				wg.Go(func() { errs[i] = b.Dispatch(t.Context(), unlock(first, 1), unlock(second, 1)) })
			}
			wg.Wait()
			all(t, errs)
			if got := b.counters(booksgen.CreditsCustomer(one)) + ", " + b.counters(booksgen.CreditsCustomer(two)); got != "80 80 0 0, 80 80 0 0" {
				t.Errorf("the customers have %s", got)
			}
		})
		run("more than there is", func(t *testing.T, b *ledgerBooks, together func(...loom.Command) []error) {
			for _, there := range []int64{100, 0} { // 0: an account that has no row
				customer := uuid.New()
				if there > 0 {
					b.must(purchase(customer, there))
				}
				cmds := make([]loom.Command, 30)
				for i := range cmds {
					cmds[i] = unlock(customer, 7)
				}
				fit := 0
				for i, err := range together(cmds...) {
					_, id := cmds[i].CommandTarget()
					left := b.lines(fmt.Sprintf(`SELECT 1 FROM loom_events WHERE CAST(aggregate_id AS text)='%[1]s' UNION ALL SELECT 1 FROM loom_ledger_entries WHERE CAST(transfer_id AS text)='%[1]s'`, id))
					var short *loom.InsufficientError
					switch {
					case err == nil && len(left) == 3:
						fit++
					case !errors.As(err, &short) || short.Asked != 7 || short.Available >= 7:
						t.Errorf("caller %d: got %v, with %d rows", i, err, len(left))
					case len(left) > 0:
						t.Errorf("caller %d was refused and left %d rows", i, len(left))
					}
				}
				if want := int(there / 7); fit != want {
					t.Errorf("%d callers got 7 of %d, want %d", fit, there, want)
				}
				want := ""
				if there > 0 {
					want = fmt.Sprintf("%d %d 0 0", there%7, there%7)
				}
				if got := b.counters(booksgen.CreditsCustomer(customer)); got != want {
					t.Errorf("the customer has %q, want %q", got, want)
				}
			}
		})
		run("a delete", func(t *testing.T, b *ledgerBooks, _ func(...loom.Command) []error) {
			// each payment is deleted while a transfer with its id is posted, also by
			// a build that knows of no ledger
			var wg sync.WaitGroup
			deleters := []*loom.Client{b.Client, noLedgers(t, b.store)}
			for i := range 16 {
				cmd := pay(uuid.New(), uuid.New(), 5)
				b.must(&booksgen.MarkPaid{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: cmd.TransferID}})
				wg.Go(func() {
					if err := b.Dispatch(t.Context(), cmd); err != nil {
						t.Error(err)
					}
				})
				wg.Go(func() {
					if _, err := deleters[i%2].DeleteStream(t.Context(), "eu", cmd.TransferID); err != nil && !errors.Is(err, loom.ErrTransferStays) {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			if got := b.lines(`SELECT COUNT(*) FROM loom_events WHERE type='PayoutsPending'`); got[0] != "16" {
				t.Errorf("%s of 16 transfers are in the log", got[0])
			}
		})
		run("one transfer", func(t *testing.T, b *ledgerBooks, together func(...loom.Command) []error) {
			cmd := pay(uuid.New(), uuid.New(), 5)
			cmds := make([]loom.Command, 20)
			for i := range cmds {
				again := *cmd
				cmds[i] = &again
			}
			all(t, together(cmds...))
			if got := b.counters(cmd.Payee); got != "0 5 5 0" {
				t.Errorf("the payee has %s", got)
			}

			// one id for transfers that differ: one of them is posted
			other := pay(uuid.New(), uuid.New(), 1)
			for i := range cmds {
				one := *other
				one.Amount = int64(i + 1)
				cmds[i] = &one
			}
			posted := int64(0)
			for i, err := range together(cmds...) {
				var mismatch *loom.TransferMismatchError
				if err == nil && posted == 0 {
					posted = int64(i + 1)
				} else if !errors.As(err, &mismatch) {
					t.Errorf("caller %d: got %v, and %d is posted", i, err, posted)
				}
			}
			if got, want := b.counters(other.Payee), fmt.Sprintf("0 %d %d 0", posted, posted); got != want {
				t.Errorf("the payee has %s, want %s", got, want)
			}
		})
	})
}
