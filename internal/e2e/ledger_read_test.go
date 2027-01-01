package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
	"github.com/go-apis/loom/loomtest"
)

// TestLedgerRead: balances, statements and transfers, from outside and in a handler.
func TestLedgerRead(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		run := func(name string, test func(t *testing.T, b *ledgerBooks)) {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				test(t, openBooks(t, store.Own(t)))
			})
		}
		run("balance", testReadBalance)
		run("refused", testReadRefused)
		run("transfer", testReadTransfer)
		run("statement", testReadStatement)
		run("statement while transfers are posted", testReadStatementTogether)
		run("in a unit of work", testReadInUnit)
		run("smallest pool that starts", testReadSmallestPool)
	})
}

// balance is Client.Balance as one line.
func (b *ledgerBooks) balance(ref loom.AccountRef, unit string) string {
	b.t.Helper()
	got, err := b.Balance(b.t.Context(), "eu", ref, unit)
	if err != nil {
		b.t.Fatal(err)
	}
	return balanceLine(got)
}

func balanceLine(b loom.LedgerBalance) string {
	return fmt.Sprintf("%d %d %d %d", b.Available, b.Balance, b.PendingIn, b.PendingOut)
}

func testReadBalance(t *testing.T, b *ledgerBooks) {
	org, payee, customer := uuid.New(), uuid.New(), uuid.New()
	want := func(step, payer, receiver string) {
		t.Helper()
		if got := b.balance(booksgen.PayoutsOrg(org), "USD"); got != payer {
			t.Errorf("%s: the payer has %s, want %s", step, got, payer)
		}
		if got := b.balance(booksgen.PayoutsPayee(payee), "USD"); got != receiver {
			t.Errorf("%s: the receiver has %s, want %s", step, got, receiver)
		}
	}
	want("before any transfer", "0 0 0 0", "0 0 0 0")
	const amount = 9007199254740993 // more digits than a float has
	one, two := pay(org, payee, amount), pay(org, payee, 7)
	b.must(one, two)
	want("pending", "-9007199254741000 -9007199254741000 0 9007199254741000", "0 9007199254741000 9007199254741000 0")
	b.must(settle(one.TransferID), fail(two.TransferID))
	want("settled", "-9007199254740993 -9007199254740993 0 0", "9007199254740993 9007199254740993 0 0")
	b.must(giveBack(one.TransferID, amount-1))
	want("returned in part", "-1 -1 0 0", "1 1 0 0")

	// each unit and each namespace has its own
	euro := pay(org, payee, 5)
	euro.Unit = "EUR"
	other := pay(org, payee, 3)
	other.Namespace = "us"
	b.must(euro, other)
	want("beside others", "-1 -1 0 0", "1 1 0 0")
	if got := b.balance(booksgen.PayoutsPayee(payee), "EUR"); got != "0 5 5 0" {
		t.Errorf("the receiver has %s in EUR", got)
	}

	// a ledger with one unit needs not be told, and an account without an id has none
	b.must(purchase(customer, 40), unlock(customer, 15))
	for _, unit := range []string{"", "credit"} {
		if got := b.balance(booksgen.CreditsCustomer(customer), unit) + ", " + b.balance(booksgen.CreditsSales{}, unit); got != "25 25 0 0, -25 -25 0 0" {
			t.Errorf("with unit %q the customer and sales have %s", unit, got)
		}
	}
	// what Loom answers with is a reference too
	var short *loom.InsufficientError
	if err := b.Dispatch(t.Context(), unlock(customer, 26)); !errors.As(err, &short) {
		t.Fatal(err)
	}
	if got := b.balance(short.Account, ""); got != "25 25 0 0" {
		t.Errorf("the account of the error has %s", got)
	}
}

// testReadRefused: what cannot be answered is an error, never an account with nothing.
func testReadRefused(t *testing.T, b *ledgerBooks) {
	id, now := uuid.New(), time.Now()
	all := func(c *loom.Client, ns string, ref loom.AccountRef, unit string) map[string]error {
		_, balance := c.Balance(t.Context(), ns, ref, unit)
		_, at := c.BalanceAt(t.Context(), loom.BalanceQuery{Namespace: ns, Account: ref, Unit: unit, At: now})
		_, statement := c.Statement(t.Context(), loom.StatementQuery{Namespace: ns, Account: ref, Unit: unit, Limit: 10})
		return map[string]error{"Balance": balance, "BalanceAt": at, "Statement": statement}
	}
	refused := func(want string, errs map[string]error) {
		t.Helper()
		for what, err := range errs {
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s: got %v, want an error with %q", what, err, want)
			}
		}
	}
	refused("the account is missing", all(b.Client, "eu", nil, "USD"))
	refused("the namespace is missing", all(b.Client, "", booksgen.PayoutsOrg(id), "USD"))
	refused("the id of Payouts org is missing", all(b.Client, "eu", booksgen.PayoutsOrg{}, "USD"))
	refused("one account of that name", all(b.Client, "eu", loom.LedgerAccount{Ledger: "Payouts", Name: "fees", ID: id}, "USD"))
	refused(`has no account "nobody"`, all(b.Client, "eu", loom.LedgerAccount{Ledger: "Payouts", Name: "nobody", ID: id}, "USD"))
	refused(`has no ledger "Payments"`, all(b.Client, "eu", loom.LedgerAccount{Ledger: "Payments", Name: "org", ID: id}, "USD"))
	refused(`counts in credit, not in "USD"`, all(b.Client, "eu", booksgen.CreditsCustomer(id), "USD"))
	refused("has a space around it", all(b.Client, "eu", booksgen.PayoutsOrg(id), "USD "))
	unitless := all(b.Client, "eu", booksgen.PayoutsOrg(id), "")
	if unitless["Statement"] != nil {
		t.Errorf("a statement of all units: %v", unitless["Statement"])
	}
	delete(unitless, "Statement")
	refused("the unit is missing", unitless)

	_, noDate := b.BalanceAt(t.Context(), loom.BalanceQuery{Namespace: "eu", Account: booksgen.PayoutsFees{}, Unit: "USD"})
	refused("the date is missing", map[string]error{"BalanceAt": noDate})
	_, far := b.BalanceAt(t.Context(), loom.BalanceQuery{Namespace: "eu", Account: booksgen.PayoutsFees{}, Unit: "USD", At: time.Date(300000, 1, 1, 0, 0, 0, 0, time.UTC)})
	refused("the years 0 to 9999", map[string]error{"BalanceAt": far})
	for _, limit := range []int{-1, 0, 1001} {
		_, err := b.Statement(t.Context(), loom.StatementQuery{Namespace: "eu", Account: booksgen.PayoutsFees{}, Unit: "USD", Limit: limit})
		refused("from 1 to 1000", map[string]error{"Statement": err})
	}

	// a build that counts otherwise would give the numbers another meaning
	b.must(pay(id, uuid.New(), 5))
	finer := ledgerClient(t, b.store, 0, func(_, payouts *loom.LedgerDef) { payouts.Scale = 2 })
	errs := all(finer, "eu", booksgen.PayoutsOrg(id), "USD")
	_, errs["Transfer"] = finer.Transfer(t.Context(), "Payouts", "eu", id)
	refused("with 8 decimals, and this build declares", errs)

	// outside a handler there is nothing to read with, and a fake may not know ledgers
	_, none := loom.Balance(t.Context(), "eu", booksgen.PayoutsOrg(id), "USD")
	_, noneToo := loom.Transfer(t.Context(), "Payouts", "eu", id)
	refused("no runtime in context", map[string]error{"Balance": none, "Transfer": noneToo})
	fake := loom.WithStateReader(t.Context(), &loomtest.Reader{})
	_, none = loom.Balance(fake, "eu", booksgen.PayoutsOrg(id), "USD")
	_, noneToo = loom.Transfer(fake, "Payouts", "eu", id)
	refused("reads no ledgers", map[string]error{"Balance": none, "Transfer": noneToo})

	// a store that Migrate has not run for was not looked at
	for _, table := range []string{"loom_ledger_entries", "loom_ledger_balances", "loom_ledger_accounts", "loom_ledgers"} {
		b.exec(`DROP TABLE ` + table)
	}
	errs = all(b.Client, "eu", booksgen.PayoutsOrg(id), "USD")
	_, errs["Transfer"] = b.Transfer(t.Context(), "Payouts", "eu", id)
	refused("run Migrate", errs)
}

func testReadTransfer(t *testing.T, b *ledgerBooks) {
	day := func(d int) time.Time { return time.Date(2026, 3, d, 12, 0, 0, 0, time.UTC) }
	c, clock := b.ledgerClock(day(10))
	must := func(cmds ...loom.Command) {
		t.Helper()
		if err := c.Dispatch(t.Context(), cmds...); err != nil {
			t.Fatal(err)
		}
	}
	org, payee := uuid.New(), uuid.New()
	gone, cmd := pay(org, payee, 9), pay(org, payee, 100)
	cmd.At, cmd.Replaces, cmd.Method = day(5), gone.TransferID, booksgen.PayMethodWire
	read := func(id uuid.UUID, state loom.TransferState, returned, left int64, steps ...string) *loom.LedgerTransfer {
		t.Helper()
		got, err := c.Transfer(t.Context(), "Payouts", "eu", id)
		if err != nil || got == nil {
			t.Fatalf("got %v, %v", got, err)
		}
		if got.State != state || got.Returned != returned || got.Left != left {
			t.Errorf("it is %s with %d returned and %d left, want %s, %d and %d", got.State, got.Returned, got.Left, state, returned, left)
		}
		var lines []string
		for _, s := range got.Steps {
			lines = append(lines, fmt.Sprintf("%s %d %q at %d counts %d recorded %d", s.Step, s.Amount, s.Reason, s.At.Day(), s.CountsFrom.Day(), s.RecordedAt.Day()))
		}
		if !slices.Equal(lines, steps) {
			t.Errorf("the steps are %q\nwant %q", lines, steps)
		}
		return got
	}
	must(gone, fail(gone.TransferID), cmd)
	read(gone.TransferID, loom.TransferFailed, 0, 0, `pending 9 "" at 10 counts 10 recorded 10`, `failed 9 "R03" at 10 counts 10 recorded 10`)
	pending := `pending 100 "" at 5 counts 5 recorded 10`
	got := read(cmd.TransferID, loom.TransferPending, 0, 0, pending)
	if got.Ledger != "Payouts" || got.Namespace != "eu" || got.ID != cmd.TransferID || got.Name != "Pay" || got.Amount != 100 || got.Unit != "USD" ||
		got.From != cmd.Org.LoomAccount() || got.To != cmd.Payee.LoomAccount() || got.Replaces != gone.TransferID {
		t.Errorf("the transfer is %+v", got)
	}
	if posted, ok := got.Posted.Data.(*booksgen.PayoutsPending); !ok || *posted.PaymentId != cmd.PaymentID || *posted.Method != cmd.Method {
		t.Errorf("its first event says %+v", got.Posted.Data)
	}
	clock.Jump(24 * time.Hour)
	paid := settle(cmd.TransferID)
	paid.At = day(3)
	must(paid)
	settled := `settled 100 "" at 3 counts 5 recorded 11`
	read(cmd.TransferID, loom.TransferSettled, 0, 100, pending, settled)
	part, rest := giveBack(cmd.TransferID, 40), giveBack(cmd.TransferID, 60)
	must(part)
	back := `returned 40 "R10" at 11 counts 11 recorded 11`
	got = read(cmd.TransferID, loom.TransferSettled, 40, 60, pending, settled, back)
	if got.Steps[2].ReturnID != part.ReturnID || got.Steps[0].GlobalSeq != got.Posted.GlobalSeq || got.Steps[2].GlobalSeq <= got.Steps[1].GlobalSeq {
		t.Errorf("the steps are %+v", got.Steps)
	}
	must(rest)
	read(cmd.TransferID, loom.TransferReturned, 100, 0, pending, settled, back, `returned 60 "R10" at 11 counts 11 recorded 11`)

	// an id is of one ledger, and of one namespace
	for _, where := range [][2]string{{"Payouts", "us"}, {"Credits", "eu"}} {
		if got, err := c.Transfer(t.Context(), where[0], where[1], cmd.TransferID); got != nil || err != nil {
			t.Errorf("%v has the transfer: %v, %v", where, got, err)
		}
	}
	if _, err := c.Transfer(t.Context(), "Payments", "eu", cmd.TransferID); err == nil || !strings.Contains(err.Error(), `has no ledger "Payments"`) {
		t.Errorf("got %v for a ledger that is not declared", err)
	}
}

// statement reads the pages of an account from after on, until one is empty.
func (b *ledgerBooks) statement(ref loom.AccountRef, unit string, after int64, limit int) (out []loom.StatementEntry) {
	b.t.Helper()
	for {
		page, err := b.Statement(b.t.Context(), loom.StatementQuery{Namespace: "eu", Account: ref, Unit: unit, After: after, Limit: limit})
		if err != nil || len(page) > limit {
			b.t.Fatalf("a page of %d has %d entries: %v", limit, len(page), err)
		}
		if len(page) == 0 {
			return out
		}
		if page[0].GlobalSeq <= after {
			b.t.Fatalf("the page after %d starts at %d", after, page[0].GlobalSeq)
		}
		out = append(out, page...)
		after = page[len(page)-1].GlobalSeq
	}
}

func testReadStatement(t *testing.T, b *ledgerBooks) {
	day := func(d int) time.Time { return time.Date(2026, 3, d, 12, 0, 0, 0, time.UTC) }
	c, clock := b.ledgerClock(day(10))
	must := func(cmds ...loom.Command) {
		t.Helper()
		if err := c.Dispatch(t.Context(), cmds...); err != nil {
			t.Fatal(err)
		}
	}
	line := func(e loom.StatementEntry) string {
		return fmt.Sprintf("%d %s %s: %s at %d counts %d recorded %d", e.Version, e.Step, e.Unit, balanceLine(e.Change), e.At.Day(), e.CountsFrom.Day(), e.RecordedAt.Day())
	}
	check := func(got []loom.StatementEntry, want ...string) {
		t.Helper()
		var lines []string
		for i, e := range got {
			lines = append(lines, line(e))
			if i > 0 && e.GlobalSeq <= got[i-1].GlobalSeq {
				t.Errorf("entry %d is at %d, after %d", i, e.GlobalSeq, got[i-1].GlobalSeq)
			}
		}
		if !slices.Equal(lines, want) {
			t.Errorf("the statement is\n%s\nwant\n%s", strings.Join(lines, "\n"), strings.Join(want, "\n"))
		}
	}
	org, payee := uuid.New(), uuid.New()
	account := booksgen.PayoutsPayee(payee)
	check(b.statement(account, "USD", 0, 10))
	one, euro := pay(org, payee, 100), pay(org, payee, 5)
	one.At, euro.At, euro.Unit = day(8), day(7), "EUR"
	must(one, pay(org, uuid.New(), 1), euro) // the second is of another payee
	clock.Jump(24 * time.Hour)
	must(settle(one.TransferID))
	want := []string{
		"1 pending USD: 0 100 100 0 at 8 counts 8 recorded 10",
		"1 pending EUR: 0 5 5 0 at 7 counts 7 recorded 10",
		"2 settled USD: 100 0 -100 0 at 11 counts 11 recorded 11",
	}
	first, err := c.Statement(t.Context(), loom.StatementQuery{Namespace: "eu", Account: account, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	check(first, want[:2]...)

	// steps with old dates arrive between two pages: they are neither missed nor do
	// they move what was read
	clock.Jump(24 * time.Hour)
	old, back := pay(org, payee, 30), giveBack(one.TransferID, 40)
	old.At, back.At = day(1), day(2)
	must(old, back)
	want = append(want,
		"1 pending USD: 0 30 30 0 at 1 counts 1 recorded 12",
		"3 returned USD: -40 -40 0 0 at 2 counts 11 recorded 12",
	)
	check(append(first, b.statement(account, "", first[1].GlobalSeq, 2)...), want...)
	for limit := 1; limit <= 6; limit++ {
		check(b.statement(account, "", 0, limit), want...)
		check(b.statement(account, "EUR", 0, limit), want[1])
		check(b.statement(account, "USD", 0, limit), want[0], want[2], want[3], want[4])
	}
	entries := b.statement(account, "", 0, 10)
	if entries[0].TransferID != one.TransferID || entries[1].TransferID != euro.TransferID || entries[3].TransferID != old.TransferID {
		t.Errorf("the entries are of the transfers %+v", entries)
	}
	// the payer has the other side of each, and of the transfer to the other payee
	check(b.statement(booksgen.PayoutsOrg(org), "USD", 0, 2),
		"1 pending USD: -100 -100 0 100 at 8 counts 8 recorded 10",
		"1 pending USD: -1 -1 0 1 at 10 counts 10 recorded 10",
		"2 settled USD: 0 0 0 -100 at 11 counts 11 recorded 11",
		"1 pending USD: -30 -30 0 30 at 1 counts 1 recorded 12",
		"3 returned USD: 40 40 0 0 at 2 counts 11 recorded 12",
	)
	if page, err := c.Statement(t.Context(), loom.StatementQuery{Namespace: "us", Account: account, Limit: 9}); err != nil || len(page) > 0 {
		t.Errorf("another namespace has %v, %v", page, err)
	}
}

// testReadStatementTogether reads the end of a statement again and again while two clients
// post, with dates in no order.
func testReadStatementTogether(t *testing.T, b *ledgerBooks) {
	customer := uuid.New()
	clients := []*loom.Client{b.Client, ledgerClient(t, b.store, 0, nil)}
	const posts = 32
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := range posts / 4 {
				cmd := purchase(customer, 1)
				cmd.At = time.Date(2026, 1, 28-i, 0, 0, 0, 0, time.UTC)
				if err := clients[w%2].Dispatch(t.Context(), cmd); err != nil {
					t.Error(err)
				}
			}
		})
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	seen, after, pages := map[uuid.UUID]int{}, int64(0), 0
	for over := false; ; {
		page := b.statement(booksgen.CreditsCustomer(customer), "", after, 3)
		for _, e := range page {
			seen[e.TransferID]++
			after = e.GlobalSeq
		}
		if len(page) > 0 {
			pages++
		}
		if over {
			break
		}
		select {
		case <-done:
			over = true // once more, for what came last
		default:
		}
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("step %s was shown %d times", id, n)
		}
	}
	if len(seen) != posts {
		t.Errorf("%d of %d steps were shown, in %d reads", len(seen), posts, pages)
	}
}

// readingPayment is the aggregate's handlers, and reads the ledger before it answers.
type readingPayment struct {
	books.Payment
	read func(ctx context.Context, where string, id uuid.UUID) error
}

func (h *readingPayment) Approve(ctx context.Context, state *booksgen.Payment, cmd *booksgen.Approve) (loom.Events, error) {
	if err := h.read(ctx, "handler", cmd.AggregateID); err != nil {
		return nil, err
	}
	return h.Payment.Approve(ctx, state, cmd)
}

// readingBooks is a books service whose handler, policies and process read the ledger. The
// policy that posts a payment is followed by one that reads what was posted.
func readingBooks(t *testing.T, store e2e.ResourceStore, conns int32, read func(ctx context.Context, where string, id uuid.UUID) error) *loom.Client {
	t.Helper()
	impl := booksgen.Impl{}
	impl.PayApproved(&books.PayApproved{})
	impl.ClosePayment(&books.ClosePayment{})
	impl.Payment(&readingPayment{read: read})
	reg := booksgen.NewRegistry(impl)
	looks := func(where, event string) *loom.ReactorDef {
		return &loom.ReactorDef{Name: "look" + event + where, Events: []string{event}, React: func(ctx context.Context, evt *loom.Event) ([]loom.Command, error) {
			return nil, read(ctx, where, evt.AggregateID)
		}}
	}
	reg.Policies = append(reg.Policies, looks("policy", "PaymentApproved"), looks("policy", "PayoutsPending"))
	reg.Processes = append(reg.Processes, looks("process", "PayoutsPending"))
	cfg := loom.Config{SQLitePath: store.SQLitePath, Registry: reg, Logger: slog.New(slog.DiscardHandler)}
	if store.DB != nil {
		pool := store.DB.Config().Copy()
		pool.MaxConns, pool.MinConns = conns, 0
		db, err := pgxpool.NewWithConfig(t.Context(), pool)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(db.Close)
		cfg.DB = db
	}
	c, err := loom.New(cfg)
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

func approve(id, org, payee uuid.UUID, amount int64) *booksgen.Approve {
	return &booksgen.Approve{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: id}, Org: org, Payee: payee, Amount: amount}
}

// testReadInUnit: a handler and a policy see what their unit of work has posted before it
// commits, and with one connection, which that unit of work holds.
func testReadInUnit(t *testing.T, b *ledgerBooks) {
	org, payee := uuid.New(), uuid.New()
	var saw []string
	c := readingBooks(t, b.store, 1, func(ctx context.Context, where string, id uuid.UUID) error {
		got, err := loom.Balance(ctx, "eu", booksgen.PayoutsPayee(payee), "USD")
		if err != nil {
			return err
		}
		state := "no transfer"
		transfer, err := loom.Transfer(ctx, "Payouts", "eu", id)
		if err != nil {
			return err
		}
		if transfer != nil {
			state = fmt.Sprintf("%s %d", transfer.State, transfer.Amount)
		}
		saw = append(saw, where+": "+balanceLine(got)+", "+state)
		return nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second) // a read on another connection would wait for ever
	defer cancel()
	want := func(lines ...string) {
		t.Helper()
		if !slices.Equal(saw, lines) {
			t.Errorf("they saw\n%s\nwant\n%s", strings.Join(saw, "\n"), strings.Join(lines, "\n"))
		}
		saw = nil
	}
	first := pay(org, payee, 100)
	if err := c.Dispatch(ctx, first, settle(first.TransferID), approve(uuid.New(), org, payee, 7)); err != nil {
		t.Fatal(err)
	}
	want("policy: 0 100 100 0, pending 100", // of the first transfer, before the next command settles it
		"handler: 100 100 0 0, no transfer", // what the same dispatch did before
		"policy: 100 100 0 0, no transfer",  // of the approval, before its transfer is posted
		"policy: 100 107 7 0, pending 7")
	b.sound()

	// what a refused unit of work read is gone with it
	third := pay(org, payee, 1)
	if err := c.Dispatch(ctx, third, approve(third.TransferID, org, payee, 1), settle(uuid.New())); err == nil {
		t.Fatal("a step of no transfer was taken")
	}
	if got := b.balance(booksgen.PayoutsPayee(payee), "USD"); got != "100 107 7 0" {
		t.Errorf("the payee has %s", got)
	}
	saw = nil

	// a plan works out the same, and leaves nothing
	planned := uuid.New()
	if _, err := c.Plan(ctx, approve(planned, org, payee, 3), time.Hour); err != nil {
		t.Fatal(err)
	}
	want("handler: 100 107 7 0, no transfer", "policy: 100 107 7 0, no transfer", "policy: 100 110 10 0, pending 3",
		"process: 100 110 10 0, pending 3")
	if got := b.balance(booksgen.PayoutsPayee(payee), "USD"); got != "100 107 7 0" {
		t.Errorf("after a plan the payee has %s", got)
	}
}

// testReadSmallestPool runs a whole service with as few connections as Start accepts: many
// units of work at once, whose handlers and policies read, and a process that reads too.
func testReadSmallestPool(t *testing.T, b *ledgerBooks) {
	org, payee := uuid.New(), uuid.New()
	var mu sync.Mutex
	seen := map[string]int{}
	read := func(ctx context.Context, where string, id uuid.UUID) error {
		if _, err := loom.Balance(ctx, "eu", booksgen.PayoutsPayee(payee), "USD"); err != nil {
			return err
		}
		transfer, err := loom.Transfer(ctx, "Payouts", "eu", id)
		if err == nil && transfer != nil {
			mu.Lock()
			seen[where+" "+transfer.ID.String()]++
			mu.Unlock()
		}
		return err
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var c *loom.Client
	for conns := int32(1); ; conns++ {
		c = readingBooks(t, b.store, conns, read)
		err := c.Start(ctx, 10*time.Millisecond)
		if err == nil {
			break
		}
		if conns == 6 || !strings.Contains(err.Error(), "MaxConns") {
			t.Fatalf("with %d connections: %v", conns, err)
		}
	}
	const payments = 12
	var wg sync.WaitGroup
	ids := make([]uuid.UUID, payments)
	for i := range ids {
		ids[i] = uuid.New()
		wg.Go(func() {
			if err := c.Dispatch(ctx, approve(ids[i], org, payee, 2)); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	count := func(where string) (n int) {
		mu.Lock()
		defer mu.Unlock()
		for _, id := range ids {
			n += min(1, seen[where+" "+id.String()])
		}
		return n
	}
	if got := count("policy"); got != payments {
		t.Errorf("the policy saw %d of %d transfers before they were committed", got, payments)
	}
	for count("process") < payments {
		select {
		case <-ctx.Done():
			t.Fatalf("the process saw %d of %d transfers", count("process"), payments)
		case <-time.After(5 * time.Millisecond):
		}
	}
	if got := b.balance(booksgen.PayoutsPayee(payee), "USD"); got != "0 24 24 0" {
		t.Errorf("the payee has %s", got)
	}
}

// TestLedgerLateFacts: balances at a date, when steps are recorded late and out of order.
func TestLedgerLateFacts(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		run := func(name string, test func(t *testing.T, b *ledgerBooks)) {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				test(t, openBooks(t, store.Own(t)))
			})
		}
		run("a late step", testLateStep)
		run("any order", testLateAnyOrder)
		run("past 64 bits", testLateRange)
	})
}

// balanceAt is Client.BalanceAt as one line. known is a position, or -1 for all.
func (b *ledgerBooks) balanceAt(ref loom.AccountRef, at time.Time, known int64) string {
	b.t.Helper()
	query := loom.BalanceQuery{Namespace: "eu", Account: ref, Unit: "USD", At: at}
	if known >= 0 {
		query.RecordedBy = &known
	}
	got, err := b.BalanceAt(b.t.Context(), query)
	if err != nil {
		b.t.Fatal(err)
	}
	return balanceLine(got)
}

func testLateStep(t *testing.T, b *ledgerBooks) {
	day := func(d int) time.Time { return time.Date(2026, 3, d, 12, 0, 0, 0, time.UTC) }
	head := func() int64 {
		t.Helper()
		seq, err := b.Head(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return seq
	}
	payee := uuid.New()
	account := booksgen.PayoutsPayee(payee)
	cmd := pay(uuid.New(), payee, 100)
	cmd.At = day(5)
	b.must(cmd)
	posted := head()
	at := func(what string, known int64, days map[int]string) {
		t.Helper()
		for d, want := range days {
			if got := b.balanceAt(account, day(d), known); got != want {
				t.Errorf("%s: on day %d it has %s, want %s", what, d, got, want)
			}
		}
	}
	const nothing, waits = "0 0 0 0", "0 100 100 0"
	before := map[int]string{4: nothing, 5: waits, 7: waits, 9: waits, 12: waits}
	at("pending", -1, before)
	// a step counts from its own moment on
	if got := b.balanceAt(account, day(5).Add(-time.Microsecond), -1); got != nothing {
		t.Errorf("a microsecond before it has %s", got)
	}
	if got := b.balanceAt(account, day(5).In(time.FixedZone("", -5*3600)), -1); got != waits {
		t.Errorf("in another zone it has %s", got)
	}

	// the bank reports on some later day that it arrived on day 7
	paid := settle(cmd.TransferID)
	paid.At = day(7)
	b.must(paid)
	settled := head()
	after := map[int]string{4: nothing, 5: waits, 6: waits, 7: "100 100 0 0", 9: "100 100 0 0"}
	at("settled late", -1, after)
	at("as known before", posted, before)

	// it came back on day 9, and the bank says that a part did so on day 3
	back, odd := giveBack(cmd.TransferID, 30), giveBack(cmd.TransferID, 10)
	back.At, odd.At = day(9), day(3)
	b.must(back, odd)
	at("returned late", -1, map[int]string{3: nothing, 4: nothing, 5: waits, 7: "100 100 0 0", 8: "100 100 0 0", 9: "60 60 0 0", 12: "60 60 0 0"})
	at("as known at the settle", settled, after)
	at("as known before the settle", posted, before)
	at("before anything was recorded", 0, map[int]string{5: nothing, 12: nothing})

	// an earlier transfer that is only now recorded is in all dates after it
	old := pay(uuid.New(), payee, 5)
	old.At = day(2)
	b.must(old)
	at("an old transfer", -1, map[int]string{1: nothing, 2: "0 5 5 0", 5: "0 105 105 0", 7: "100 105 5 0", 9: "60 65 5 0"})
	at("as known at the settle, again", settled, after)

	// a date to come has what is recorded for it, and Balance has it already
	ahead := pay(uuid.New(), payee, 1)
	ahead.At = time.Date(2999, 1, 1, 0, 0, 0, 0, time.UTC)
	b.must(ahead)
	if got := b.balanceAt(account, day(12), -1); got != "60 65 5 0" {
		t.Errorf("a transfer to come is in a date before it: %s", got)
	}
	if got, now := b.balanceAt(account, ahead.At, -1), b.balance(account, "USD"); got != "60 66 6 0" || got != now {
		t.Errorf("on its date the account has %s, and now %s", got, now)
	}
	b.sound()
}

// testLateAnyOrder takes transfers through steps whose dates are in any order. It
// compares each date, as it was known at each position, with the sum of the rows of
// section 1 of the spec, worked out here from what was dispatched.
func testLateAnyOrder(t *testing.T, b *ledgerBooks) {
	seed := uint64(time.Now().UnixNano())
	defer func() {
		if t.Failed() {
			t.Logf("seed %d", seed)
		}
	}()
	rnd := rand.New(rand.NewPCG(seed, 0))
	day := func(d int) time.Time { return time.Date(2026, 3, d, 0, 0, 0, 0, time.UTC) }
	const days, transfers = 12, 5
	org, payee := uuid.New(), uuid.New()
	accounts := [2]loom.AccountRef{booksgen.PayoutsOrg(org), booksgen.PayoutsPayee(payee)}
	type fact struct {
		seq    int64
		counts int
		by     [2]loom.LedgerBalance
	}
	var facts []fact
	type open struct {
		id           uuid.UUID
		amount, left int64
		counts       int
		state        loom.TransferState
	}
	var going []*open
	record := func(o *open, cmd loom.Command, d int, payer, receiver loom.LedgerBalance) {
		t.Helper()
		b.must(cmd)
		seq, err := b.Head(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		o.counts = max(o.counts, d)
		facts = append(facts, fact{seq, o.counts, [2]loom.LedgerBalance{payer, receiver}})
	}
	started := 0
	for started < transfers || len(going) > 0 {
		d := 1 + rnd.IntN(days)
		if started < transfers && (len(going) == 0 || rnd.IntN(2) == 0) {
			o := &open{id: uuid.New(), amount: 2 + rnd.Int64N(98), state: loom.TransferPending}
			started++
			going = append(going, o)
			cmd := pay(org, payee, o.amount)
			cmd.TransferID, cmd.At = o.id, day(d)
			record(o, cmd, d, loom.LedgerBalance{Available: -o.amount, Balance: -o.amount, PendingOut: o.amount}, loom.LedgerBalance{Balance: o.amount, PendingIn: o.amount})
			continue
		}
		i := rnd.IntN(len(going))
		o := going[i]
		switch {
		case o.state == loom.TransferPending && rnd.IntN(4) == 0:
			cmd := fail(o.id)
			cmd.At = day(d)
			record(o, cmd, d, loom.LedgerBalance{Available: o.amount, Balance: o.amount, PendingOut: -o.amount}, loom.LedgerBalance{Balance: -o.amount, PendingIn: -o.amount})
			going = slices.Delete(going, i, i+1)
		case o.state == loom.TransferPending:
			cmd := settle(o.id)
			cmd.At = day(d)
			o.state, o.left = loom.TransferSettled, o.amount
			record(o, cmd, d, loom.LedgerBalance{PendingOut: -o.amount}, loom.LedgerBalance{Available: o.amount, PendingIn: -o.amount})
		default:
			part := max(1, o.left/2)
			cmd := giveBack(o.id, part)
			cmd.At = day(d)
			record(o, cmd, d, loom.LedgerBalance{Available: part, Balance: part}, loom.LedgerBalance{Available: -part, Balance: -part})
			if o.left -= part; o.left < o.amount/3 || o.left == 0 {
				going = slices.Delete(going, i, i+1)
			}
		}
	}
	for side, account := range accounts {
		for d := 0; d <= days+1; d++ {
			for known := -1; known < len(facts); known++ {
				upTo := int64(-1)
				if known >= 0 {
					upTo = facts[known].seq
				}
				var want loom.LedgerBalance
				for i, f := range facts {
					if f.counts > d || known >= 0 && i > known {
						continue
					}
					want.Available += f.by[side].Available
					want.Balance += f.by[side].Balance
					want.PendingIn += f.by[side].PendingIn
					want.PendingOut += f.by[side].PendingOut
				}
				if want.PendingIn < 0 || want.PendingOut < 0 {
					t.Fatalf("day %d, %d steps known: the test expects %+v", d, known+1, want)
				}
				if got := b.balanceAt(account, day(d), upTo); got != balanceLine(want) {
					t.Fatalf("%v on day %d, with %d steps known (0 is all): got %s, want %s", account.LoomAccount(), d, known+1, got, balanceLine(want))
				}
			}
		}
		if at, now := b.balanceAt(account, day(days), -1), b.balance(account, "USD"); at != now {
			t.Errorf("%v has %s on the last day, and %s now", account.LoomAccount(), at, now)
		}
	}
	b.sound()
}

// testLateRange: at a date in between, an account may have had more than fits, though it
// never did in the order of recording. That is no number that is wrong, and no error for
// the dates at which it fits.
func testLateRange(t *testing.T, b *ledgerBooks) {
	org, payee := uuid.New(), uuid.New()
	day := func(d int) time.Time { return time.Date(2026, 3, d, 0, 0, 0, 0, time.UTC) }
	const amount = int64(1<<62 - 1) // the most that a balance takes
	var last int64
	for range 3 {
		cmd := pay(org, payee, amount)
		paid, back := settle(cmd.TransferID), giveBack(cmd.TransferID, amount)
		cmd.At, paid.At, back.At = day(1), day(3), day(5)
		b.must(cmd, paid)
		var err error
		if last, err = b.Head(t.Context()); err != nil {
			t.Fatal(err)
		}
		b.must(back)
	}
	for _, account := range []loom.AccountRef{booksgen.PayoutsOrg(org), booksgen.PayoutsPayee(payee)} {
		for _, d := range []int{1, 3} {
			_, err := b.BalanceAt(t.Context(), loom.BalanceQuery{Namespace: "eu", Account: account, Unit: "USD", At: day(d)})
			if err == nil || !strings.Contains(err.Error(), "13835058055282163709 USD then, which does not fit 64 bits") {
				t.Errorf("%v on day %d: got %v", account.LoomAccount(), d, err)
			}
		}
		if got := b.balanceAt(account, day(5), -1); got != "0 0 0 0" {
			t.Errorf("%v has %s after all came back", account.LoomAccount(), got)
		}
	}
	// all but the last return: the sum goes past 64 bits on the way, and ends in them
	if got := b.balanceAt(booksgen.PayoutsPayee(payee), day(5), last); got != "4611686018427387903 4611686018427387903 0 0" {
		t.Errorf("before the last return it has %s", got)
	}
	b.sound()
}
