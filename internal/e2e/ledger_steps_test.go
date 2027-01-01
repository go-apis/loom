package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
	"github.com/go-apis/loom/internal/faultschedule"
)

func settle(id uuid.UUID) *booksgen.SettlePayouts {
	return &booksgen.SettlePayouts{Namespace: "eu", TransferID: id}
}

func fail(id uuid.UUID) *booksgen.FailPayouts {
	return &booksgen.FailPayouts{Namespace: "eu", TransferID: id, Reason: "R03"}
}

func giveBack(id uuid.UUID, amount int64) *booksgen.ReturnPayouts {
	return &booksgen.ReturnPayouts{Namespace: "eu", TransferID: id, ReturnID: uuid.New(), Amount: amount, Reason: "R10"}
}

// wantState checks that the step was refused for where the transfer is.
func wantState(t *testing.T, err error, id uuid.UUID, state loom.TransferState, asked string, amount, left int64) {
	t.Helper()
	want := loom.TransferStateError{Ledger: "Payouts", TransferID: id, State: state, Asked: asked, Amount: amount, Left: left}
	var got *loom.TransferStateError
	if !errors.As(err, &got) || *got != want {
		t.Fatalf("got %v, want %v", err, &want)
	}
}

func wantMismatch(t *testing.T, err error, id uuid.UUID, step loom.TransferState, returnID uuid.UUID, fields ...string) {
	t.Helper()
	var got *loom.TransferMismatchError
	if !errors.As(err, &got) || got.Ledger != "Payouts" || got.TransferID != id || got.Step != step || got.ReturnID != returnID || !slices.Equal(got.Fields, fields) {
		t.Fatalf("got %v, want a TransferMismatchError of %s for %v", err, step, fields)
	}
}

// same dispatches what was done already, and finds the store as it was.
func (b *ledgerBooks) same(cmds ...loom.Command) {
	b.t.Helper()
	before := b.everything()
	b.must(cmds...)
	if after := b.everything(); after != before {
		b.t.Fatalf("%s again wrote something: before\n%s\nafter\n%s", cmds[0].LoomCommand(), before, after)
	}
}

// allCounters is counters, and what moved in and moved out.
func (b *ledgerBooks) allCounters(ref loom.AccountRef) string {
	b.t.Helper()
	a := ref.LoomAccount()
	return strings.Join(b.lines(fmt.Sprintf(
		`SELECT available, balance, pending_in, pending_out, moved_in, moved_out FROM loom_ledger_balances WHERE ledger='%s' AND account='%s' AND CAST(account_id AS text)='%s'`,
		a.Ledger, a.Name, a.ID)), "; ")
}

// lastEvent reads the newest event of the log into payload.
func (b *ledgerBooks) lastEvent(payload any) {
	b.t.Helper()
	got := b.lines(`SELECT CAST(data AS text) FROM loom_events ORDER BY global_seq DESC LIMIT 1`)
	if err := json.Unmarshal([]byte(got[0]), payload); err != nil {
		b.t.Fatal(err)
	}
}

// ledgerClock is a client whose clock the test moves.
func (b *ledgerBooks) ledgerClock(now time.Time) (*loom.Client, *faultschedule.Clock) {
	b.t.Helper()
	clock := faultschedule.NewClock(now)
	return b.onClock(clock, books.NewRegistry()), clock
}

// onClock is a client of that build on a clock that the test moves.
func (b *ledgerBooks) onClock(clock *faultschedule.Clock, reg *loom.Registry) *loom.Client {
	b.t.Helper()
	c, err := faultschedule.OpenController[loom.Config, loom.Client](loom.Config{
		DB: b.store.DB, SQLitePath: b.store.SQLitePath, Registry: reg, Logger: slog.New(slog.DiscardHandler),
	}, clock)
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := c.Close(ctx); err != nil {
			b.t.Error(err)
		}
	})
	return c
}

// TestLedgerSteps: how a transfer goes on after it was posted, and what is refused.
func TestLedgerSteps(t *testing.T) {
	if ledgerProcessChild(t) {
		return
	}
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		run := func(name string, test func(t *testing.T, b *ledgerBooks)) {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				test(t, openBooks(t, store.Own(t)))
			})
		}
		run("table", testStepTable)
		run("events", testStepEvents)
		run("every order", testStepOrders)
		run("again", testStepAgain)
		run("stored", testStepStored)
		run("units of work", testStepUnits)
		run("dates", testStepDates)
		run("no limit", testStepNoLimit)
		run("overdrawn pages", testStepOverdrawnPages)
		run("ends of the range", testStepRange)
		run("replaces", testStepReplaces)
		run("a text with U+0000", testStepNUL)
		run("other builds", testStepOtherBuilds)
		run("together", testStepTogether)
		if store.Postgres() {
			run("two processes", testStepProcesses)
			run("order of statements", testStepStatements)
		} else {
			run("two clients and a restart", testStepRestart)
		}
	})
}

// testStepTable follows the table of section 1 of the spec, a row at a time.
func testStepTable(t *testing.T, b *ledgerBooks) {
	org, payee := uuid.New(), uuid.New()
	want := func(step, payer, receiver string) {
		t.Helper()
		if got := b.allCounters(booksgen.PayoutsOrg(org)); got != payer {
			t.Errorf("%s: the payer has %s, want %s", step, got, payer)
		}
		if got := b.allCounters(booksgen.PayoutsPayee(payee)); got != receiver {
			t.Errorf("%s: the receiver has %s, want %s", step, got, receiver)
		}
		b.sound()
	}
	one, two := pay(org, payee, 100), pay(org, payee, 7)
	b.must(one, two)
	want("pending", "-107 -107 0 107 0 107", "0 107 107 0 107 0")
	b.must(settle(one.TransferID))
	want("settled", "-107 -107 0 7 0 107", "100 107 7 0 107 0")
	b.must(fail(two.TransferID))
	want("failed", "-100 -100 0 0 0 100", "100 100 0 0 100 0")
	b.must(giveBack(one.TransferID, 30))
	want("returned in part", "-70 -70 0 0 0 70", "70 70 0 0 70 0")
	b.must(giveBack(one.TransferID, 70))
	want("returned", "0 0 0 0 0 0", "0 0 0 0 0 0")
}

// testStepEvents: each event says the whole transfer, and each step has its entries.
func testStepEvents(t *testing.T, b *ledgerBooks) {
	org, payee := uuid.New(), uuid.New()
	gone := pay(org, payee, 1)
	b.must(gone, fail(gone.TransferID))
	cmd := pay(org, payee, 9007199254740993) // more digits than a float has
	cmd.Method, cmd.Replaces = booksgen.PayMethodWire, gone.TransferID
	b.must(cmd, settle(cmd.TransferID))
	whole := func(step, transfer, from, to, unit string, fromID, toID uuid.UUID, payment, replaces *uuid.UUID, method *booksgen.PayMethod) {
		t.Helper()
		if transfer != "Pay" || from != "org" || to != "payee" || unit != "USD" || fromID != org || toID != payee ||
			payment == nil || *payment != cmd.PaymentID || replaces == nil || *replaces != gone.TransferID || method == nil || *method != booksgen.PayMethodWire {
			t.Errorf("%s: the event does not say the whole transfer: %s", step, b.lines(`SELECT CAST(data AS text) FROM loom_events ORDER BY global_seq DESC LIMIT 1`))
		}
	}
	var settled booksgen.PayoutsSettled
	b.lastEvent(&settled)
	whole("settled", settled.Transfer, settled.From, settled.To, settled.Unit, settled.FromId, settled.ToId, settled.PaymentId, settled.Replaces, settled.Method)
	if settled.Amount != cmd.Amount {
		t.Errorf("%d settled, want %d", settled.Amount, cmd.Amount)
	}
	back := giveBack(cmd.TransferID, 9007199254740992)
	b.must(back)
	var returned booksgen.PayoutsReturned
	b.lastEvent(&returned)
	whole("returned", returned.Transfer, returned.From, returned.To, returned.Unit, returned.FromId, returned.ToId, returned.PaymentId, returned.Replaces, returned.Method)
	if returned.Amount != back.Amount || returned.Returned != back.Amount || returned.Left != 1 || returned.ReturnId != back.ReturnID || returned.Reason != "R10" {
		t.Errorf("the return says %+v", returned)
	}
	rest := giveBack(cmd.TransferID, 1)
	rest.Reason = "" // the bank gave none, and it came back all the same
	b.must(rest)
	b.same(rest)
	b.lastEvent(&returned)
	if returned.Amount != 1 || returned.Returned != cmd.Amount || returned.Left != 0 || returned.ReturnId != rest.ReturnID || returned.Reason != "" {
		t.Errorf("the last return says %+v", returned)
	}
	another := pay(org, payee, 5)
	another.Method, another.Replaces = booksgen.PayMethodWire, gone.TransferID
	cmd = another
	b.must(another, fail(another.TransferID))
	var failed booksgen.PayoutsFailed
	b.lastEvent(&failed)
	whole("failed", failed.Transfer, failed.From, failed.To, failed.Unit, failed.FromId, failed.ToId, failed.PaymentId, failed.Replaces, failed.Method)
	if failed.Amount != 5 || failed.Reason != "R03" {
		t.Errorf("the failure says %+v", failed)
	}
	if got, want := b.lines(`SELECT version, type, command FROM loom_events ORDER BY global_seq`), []string{
		"1 PayoutsPending PostPay", "2 PayoutsFailed FailPayouts",
		"1 PayoutsPending PostPay", "2 PayoutsSettled SettlePayouts", "3 PayoutsReturned ReturnPayouts", "4 PayoutsReturned ReturnPayouts",
		"1 PayoutsPending PostPay", "2 PayoutsFailed FailPayouts",
	}; !slices.Equal(got, want) {
		t.Errorf("the log has %q\nwant %q", got, want)
	}
	if got, want := b.lines(`SELECT version, step, account, available, balance, pending_in, pending_out FROM loom_ledger_entries WHERE transfer_id=(
			SELECT transfer_id FROM loom_ledger_entries WHERE version=4 LIMIT 1) ORDER BY version, account`), []string{
		"1 pending org -9007199254740993 -9007199254740993 0 9007199254740993", "1 pending payee 0 9007199254740993 9007199254740993 0",
		"2 settled org 0 0 0 -9007199254740993", "2 settled payee 9007199254740993 0 -9007199254740993 0",
		"3 returned org 9007199254740992 9007199254740992 0 0", "3 returned payee -9007199254740992 -9007199254740992 0 0",
		"4 returned org 1 1 0 0", "4 returned payee -1 -1 0 0",
	}; !slices.Equal(got, want) {
		t.Errorf("the entries are %q\nwant %q", got, want)
	}
	b.sound()
}

// testStepOrders asks for each step from each place that a transfer can be in.
func testStepOrders(t *testing.T, b *ledgerBooks) {
	for _, from := range []struct {
		name                string
		steps               func(id uuid.UUID) []loom.Command // after it was posted
		state               loom.TransferState
		left                int64
		settle, fail, again string // "goes on", "same" or "refused"; again is a return of 100
	}{
		{"none", nil, "", 0, "refused", "refused", "refused"},
		{"instant", func(uuid.UUID) []loom.Command { return nil }, loom.TransferSettled, 100, "refused", "refused", "goes on"},
		{"pending", func(uuid.UUID) []loom.Command { return nil }, loom.TransferPending, 0, "goes on", "goes on", "refused"},
		{"settled", func(id uuid.UUID) []loom.Command { return []loom.Command{settle(id)} }, loom.TransferSettled, 100, "same", "refused", "goes on"},
		{"failed", func(id uuid.UUID) []loom.Command { return []loom.Command{fail(id)} }, loom.TransferFailed, 0, "refused", "same", "refused"},
		{"returned in part", func(id uuid.UUID) []loom.Command { return []loom.Command{settle(id), giveBack(id, 40)} }, loom.TransferSettled, 60, "same", "refused", "refused"},
		{"returned", func(id uuid.UUID) []loom.Command {
			return []loom.Command{settle(id), giveBack(id, 40), giveBack(id, 60)}
		}, loom.TransferReturned, 0, "same", "refused", "refused"},
	} {
		for _, ask := range []struct {
			step, want string
			amount     int64
			cmd        func(id uuid.UUID) loom.Command
		}{
			{"settled", from.settle, 0, func(id uuid.UUID) loom.Command { return settle(id) }},
			{"failed", from.fail, 0, func(id uuid.UUID) loom.Command { return fail(id) }},
			{"returned", from.again, 100, func(id uuid.UUID) loom.Command { return giveBack(id, 100) }},
		} {
			what := from.name + ", then " + ask.step
			org := uuid.New()
			var post loom.Command = pay(org, uuid.New(), 100)
			if from.name == "instant" {
				post = &booksgen.PostFee{Namespace: "eu", TransferID: uuid.New(), Org: booksgen.PayoutsOrg(org), Amount: 100, Unit: "USD"}
			}
			_, id := post.CommandTarget()
			if from.steps != nil {
				b.must(append([]loom.Command{post}, from.steps(id)...)...)
			}
			cmd := ask.cmd(id)
			before := b.everything()
			switch ask.want {
			case "refused":
				left := from.left
				if ask.step != "returned" {
					left = 0
				}
				wantState(t, b.refused(cmd.LoomCommand()+": ", cmd), id, from.state, ask.step, ask.amount, left)
			case "same":
				b.same(cmd)
			case "goes on":
				b.must(cmd)
				if after := b.everything(); after == before {
					t.Errorf("%s: nothing was written", what)
				}
				b.same(cmd)
			}
		}
	}
	b.sound()

	// an id is of one ledger, and of one namespace
	cmd := pay(uuid.New(), uuid.New(), 5)
	b.must(cmd)
	wrong := settle(cmd.TransferID)
	wrong.Namespace = "us"
	wantState(t, b.refused("has no transfer", wrong), cmd.TransferID, "", "settled", 0, 0)
	b.refused("ledger Credits has no transfer", &booksgen.SettleCredits{Namespace: "eu", TransferID: cmd.TransferID})
	b.refused("no namespace", &booksgen.SettlePayouts{TransferID: cmd.TransferID})
	b.refused("transfer_id is missing", &booksgen.SettlePayouts{Namespace: "eu"})
	b.refused("transfer_id is missing", &booksgen.FailPayouts{Namespace: "eu"})
	b.refused("at has a date that JSON cannot carry", &booksgen.SettlePayouts{Namespace: "eu", TransferID: cmd.TransferID, At: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)})
	b.refused("reason has text that is not UTF-8", &booksgen.FailPayouts{Namespace: "eu", TransferID: cmd.TransferID, Reason: "\xff"})
}

// testStepAgain: a repeat gets its first answer, whatever has happened since, and a
// step that was reported in another way is no repeat.
func testStepAgain(t *testing.T, b *ledgerBooks) {
	paid := time.Date(2026, 3, 2, 9, 30, 0, 123456789, time.UTC)
	cmd := pay(uuid.New(), uuid.New(), 100)
	id := cmd.TransferID
	first := settle(id)
	first.At = paid
	b.must(cmd, first)
	dated := func(at time.Time) *booksgen.SettlePayouts { s := *first; s.At = at; return &s }
	check := func() {
		t.Helper()
		b.same(cmd)
		b.same(first, first)
		b.same(dated(paid.In(time.FixedZone("", 7200))))
		b.same(dated(paid.Truncate(time.Microsecond)))
		wantMismatch(t, b.refused("has settled already", dated(paid.Add(time.Microsecond))), id, loom.TransferSettled, uuid.Nil, "at")
		wantMismatch(t, b.refused("has settled already", dated(time.Time{})), id, loom.TransferSettled, uuid.Nil, "at")
	}
	check()
	b.must(giveBack(id, 40))
	check()
	b.must(giveBack(id, 60))
	check()

	// a date that Loom filled in is not what was asked
	cmd = pay(uuid.New(), uuid.New(), 100)
	id = cmd.TransferID
	b.must(cmd, fail(id))
	b.same(cmd)
	b.same(fail(id), fail(id))
	later := fail(id)
	later.At = paid
	wantMismatch(t, b.refused("has failed already", later), id, loom.TransferFailed, uuid.Nil, "at")
	later.Reason = "R04"
	wantMismatch(t, b.refused("has failed already", later), id, loom.TransferFailed, uuid.Nil, "at", "reason")
	other := fail(id)
	other.Reason = ""
	wantMismatch(t, b.refused("has failed already", other), id, loom.TransferFailed, uuid.Nil, "reason")
	b.sound()
}

// testStepStored: a step that waits in the store as a timer, a plan or an item of a batch.
func testStepStored(t *testing.T, b *ledgerBooks) {
	org, payee := uuid.New(), uuid.New()
	one, two, three := pay(org, payee, 1), pay(org, payee, 2), pay(org, payee, 4)
	b.must(one, two, three)
	before := b.everything()
	stale, err := b.Plan(t.Context(), fail(one.TransferID), 0)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := b.Plan(t.Context(), settle(one.TransferID), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Events) == 0 || plan.Events[0].Type != "PayoutsSettled" || plan.Version != 1 {
		t.Errorf("the plan is %+v", plan)
	}
	if _, err := b.Plan(t.Context(), giveBack(one.TransferID, 1), 0); err == nil {
		t.Error("the return of a pending transfer was planned")
	}
	if after := b.everything(); after != before {
		t.Fatalf("a plan wrote\n%s", after)
	}
	if err := b.RunPlan(t.Context(), "eu", plan.ID); err != nil {
		t.Fatal(err)
	}
	b.same(settle(one.TransferID))
	var old *loom.StalePlanError
	if err := b.RunPlan(t.Context(), "eu", stale.ID); !errors.As(err, &old) || old.Planned != 1 || old.Current != 2 {
		t.Errorf("a plan from before the transfer settled: got %v", err)
	}

	if err := b.Start(t.Context(), 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	back := giveBack(one.TransferID, 1)
	back.At = time.Date(2026, 3, 2, 9, 30, 0, 123456789, time.FixedZone("", 19*60+32))
	noReason := fail(three.TransferID)
	noReason.Reason = ""
	if failed := b.runStored("batch", []loom.Command{back, back, settle(two.TransferID), noReason, noReason}); len(failed) > 0 {
		t.Errorf("of the batch failed %q", failed)
	}
	if failed := b.runStored("batch", []loom.Command{fail(two.TransferID)}); len(failed) != 1 || !strings.Contains(failed[0], "is settled, so it cannot be failed") {
		t.Errorf("of a settled transfer to fail came %q", failed)
	}
	if err := b.Schedule(t.Context(), loom.After(giveBack(two.TransferID, 2), 0)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, t.Context(), "the return that a timer reports", func() bool {
		return b.lines(`SELECT COUNT(*) FROM loom_events WHERE type='PayoutsReturned'`)[0] == "2"
	})
	// the policy of the service writes this beside the test, so not between the two looks of b.same. The first
	// transfer settled before Start, which a new policy does not go back to.
	waitFor(t, t.Context(), "the payment of the settled transfer to be marked as paid", func() bool {
		return len(b.lines(`SELECT 1 FROM loom_events WHERE type='PaymentPaid' AND CAST(aggregate_id AS text)='`+two.PaymentID.String()+`'`)) == 1
	})
	b.same(back, noReason)
	if got := b.allCounters(booksgen.PayoutsPayee(payee)); got != "0 0 0 0 0 0" {
		t.Errorf("the receiver has %s", got)
	}
	b.sound()
}

// testStepUnits: steps and transfers that belong together are all done, or none.
func testStepUnits(t *testing.T, b *ledgerBooks) {
	org, payee, provider := uuid.New(), uuid.New(), uuid.New()
	due, sent := pay(org, payee, 50), payOut(payee, provider, 50)
	b.must(due, settle(due.TransferID), sent)
	// refused after it was sent, as section 8 of the spec has it
	again := pay(org, payee, 50)
	again.Replaces = due.TransferID
	b.refused("replaces must name", again, fail(sent.TransferID), giveBack(due.TransferID, 50))
	b.refused("is too much", fail(sent.TransferID), giveBack(due.TransferID, 51), again)
	b.refused("is pending, so it cannot be returned", giveBack(due.TransferID, 50), again, giveBack(sent.TransferID, 50))
	b.must(fail(sent.TransferID), giveBack(due.TransferID, 50), again)
	if got := b.counters(booksgen.PayoutsPayee(payee)); got != "0 50 50 0" {
		t.Errorf("the payee has %s", got)
	}

	// a policy reports a step in the transaction of the event that it answers
	reg := books.NewRegistry()
	reg.Policies = []*loom.ReactorDef{{Name: "settle", Events: []string{"PaymentPaid"}, React: func(_ context.Context, evt *loom.Event) ([]loom.Command, error) {
		return loom.Issue(settle(evt.AggregateID))
	}}}
	c, err := loom.New(loom.Config{DB: b.store.DB, SQLitePath: b.store.SQLitePath, Registry: reg, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(context.Background()) })
	paid := func(id uuid.UUID) loom.Command {
		return &booksgen.MarkPaid{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: id}}
	}
	if err := c.Dispatch(t.Context(), paid(again.TransferID)); err != nil {
		t.Fatal(err)
	}
	if got := b.counters(booksgen.PayoutsPayee(payee)); got != "50 50 0 0" {
		t.Errorf("the payee has %s", got)
	}
	wantState(t, b.refusedBy(c, "is failed", paid(sent.TransferID)), sent.TransferID, loom.TransferFailed, "settled", 0, 0)
	b.sound()
}

// dates writes the dates in lines as PostgreSQL has them: SQLite keeps microseconds.
func dates(lines []string) []string {
	for i, line := range lines {
		words := strings.Fields(line)
		for j, word := range words {
			if micros, err := strconv.ParseInt(word, 10, 64); err == nil {
				words[j] = time.UnixMicro(micros).UTC().Format(time.RFC3339Nano)
			}
		}
		lines[i] = strings.Join(words, " ")
	}
	return lines
}

// testStepDates: a step counts from the date that was reported, or from that of the
// step before it if that is later. Both are kept, and so is the date of recording.
func testStepDates(t *testing.T, b *ledgerBooks) {
	day := func(d int) time.Time { return time.Date(2026, 3, d, 12, 0, 0, 0, time.UTC) }
	c, clock := b.ledgerClock(day(10))
	must := func(cmd loom.Command) {
		t.Helper()
		if err := c.Dispatch(t.Context(), cmd); err != nil {
			t.Fatal(err)
		}
	}
	cmd := pay(uuid.New(), uuid.New(), 100)
	cmd.At = day(5)
	must(cmd)
	clock.Jump(24 * time.Hour)
	paid := settle(cmd.TransferID)
	paid.At = day(3) // before the step that came earlier
	must(paid)
	back := func(at time.Time) {
		t.Helper()
		cmd := giveBack(cmd.TransferID, 10)
		cmd.At = at
		must(cmd)
		must(cmd)
	}
	back(day(4))      // before the pending step, and after the settled one as reported
	back(day(8))      // late, and in order
	back(day(6))      // before the return that came earlier
	back(time.Time{}) // now
	clock.Jump(24 * time.Hour)
	back(day(9))  // before a date that Loom filled in
	back(day(12)) // the very moment of recording, and said so
	back(day(20)) // a date that is still to come
	back(time.Time{})

	stamp := func(at time.Time) string { return at.Format(time.RFC3339Nano) }
	want := []string{
		"pending " + stamp(day(5)) + " " + stamp(day(5)) + " " + stamp(day(10)),
		"settled " + stamp(day(3)) + " " + stamp(day(5)) + " " + stamp(day(11)),
		"returned " + stamp(day(4)) + " " + stamp(day(5)) + " " + stamp(day(11)),
		"returned " + stamp(day(8)) + " " + stamp(day(8)) + " " + stamp(day(11)),
		"returned " + stamp(day(6)) + " " + stamp(day(8)) + " " + stamp(day(11)),
		"returned " + stamp(day(11)) + " " + stamp(day(11)) + " " + stamp(day(11)),
		"returned " + stamp(day(9)) + " " + stamp(day(11)) + " " + stamp(day(12)),
		"returned " + stamp(day(12)) + " " + stamp(day(12)) + " " + stamp(day(12).Add(time.Microsecond)),
		"returned " + stamp(day(20)) + " " + stamp(day(20)) + " " + stamp(day(12)),
		"returned " + stamp(day(12)) + " " + stamp(day(20)) + " " + stamp(day(12)),
	}
	for _, account := range []string{"org", "payee"} {
		if got := dates(b.lines(`SELECT step, at, counts_from, recorded_at FROM loom_ledger_entries WHERE account='` + account + `' ORDER BY version`)); !slices.Equal(got, want) {
			t.Errorf("the entries of %s are\n%s\nwant\n%s", account, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}
	// the log says the same
	recorded := dates(b.lines(`SELECT at FROM loom_events ORDER BY version`))
	for i, raw := range b.lines(`SELECT CAST(data AS text) FROM loom_events ORDER BY version`) {
		var said struct {
			At         time.Time `json:"at"`
			CountsFrom time.Time `json:"counts_from"`
		}
		if err := json.Unmarshal([]byte(raw), &said); err != nil {
			t.Fatal(err)
		}
		if got := stamp(said.At) + " " + stamp(said.CountsFrom) + " " + recorded[i]; !strings.HasSuffix(want[i], " "+got) {
			t.Errorf("event %d says %s, want %s", i+1, got, want[i])
		}
	}
	b.sound()
}

// testStepNoLimit: what has happened outside is recorded, also if an account then has
// less than its minimum. It is listed until it has that again.
func testStepNoLimit(t *testing.T, b *ledgerBooks) {
	customer := uuid.New()
	ref := booksgen.CreditsCustomer(customer)
	overdrawn := func(want ...loom.OverdrawnAccount) {
		t.Helper()
		got, err := b.OverdrawnAccounts(t.Context(), loom.OverdrawnAccount{}, 10)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("overdrawn are %+v, %v, want %+v", got, err, want)
		}
	}
	short := func(ref loom.AccountRef, unit string, available, balance, min int64) loom.OverdrawnAccount {
		scale := map[string]string{"credit": "0", "USD": "8"}[unit]
		return loom.OverdrawnAccount{Namespace: "eu", Account: ref.LoomAccount(), Unit: unit, Scale: scale, Available: available, Balance: balance, Min: min}
	}
	bought := purchase(customer, 10)
	b.must(bought, unlock(customer, 8))
	overdrawn()
	b.must(&booksgen.ReturnCredits{Namespace: "eu", TransferID: bought.TransferID, ReturnID: uuid.New(), Amount: 3, Reason: "refund"})
	overdrawn(short(ref, "credit", -1, -1, 0))
	b.must(&booksgen.ReturnCredits{Namespace: "eu", TransferID: bought.TransferID, ReturnID: uuid.New(), Amount: 7, Reason: "refund"})
	overdrawn(short(ref, "credit", -8, -8, 0))
	wantInsufficient(t, b.refused("too much", unlock(customer, 1)), ref, -8, 1)
	b.must(purchase(customer, 7))
	overdrawn(short(ref, "credit", -1, -1, 0))
	b.must(purchase(customer, 1))
	overdrawn()

	// each step, with a minimum on both accounts that neither has
	org, payee := uuid.New(), uuid.New()
	one, two := pay(org, payee, 100), pay(org, payee, 100)
	b.must(one, two)
	strict := ledgerClient(t, b.store, 0, func(_, payouts *loom.LedgerDef) { minimum(payouts, "org", 1000); minimum(payouts, "payee", 150) })
	if err := strict.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	payer, receiver := booksgen.PayoutsOrg(org), booksgen.PayoutsPayee(payee)
	overdrawn(short(payer, "USD", -200, -200, 1000), short(receiver, "USD", 0, 200, 150))
	b.must(settle(one.TransferID))
	overdrawn(short(payer, "USD", -200, -200, 1000), short(receiver, "USD", 100, 200, 150))
	b.must(settle(two.TransferID))
	overdrawn(short(payer, "USD", -200, -200, 1000)) // it has 200, and must keep 150
	b.must(giveBack(one.TransferID, 60))
	overdrawn(short(payer, "USD", -140, -140, 1000), short(receiver, "USD", 140, 140, 150))
	b.sound()

	// so is one that a new transfer may no longer take from, when it fails
	if err := b.Migrate(t.Context()); err != nil { // without the two minimums
		t.Fatal(err)
	}
	overdrawn()
	three := pay(org, payee, 100)
	b.must(three)
	if err := strict.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	b.must(fail(three.TransferID))
	overdrawn(short(payer, "USD", -140, -140, 1000), short(receiver, "USD", 140, 140, 150))
	b.sound()
}

// testStepOverdrawnPages reads the list in pages of each size.
func testStepOverdrawnPages(t *testing.T, b *ledgerBooks) {
	var want []loom.OverdrawnAccount
	for i := range 7 {
		namespace := []string{"eu", "us"}[i%2]
		in, out := purchase(uuid.New(), 5), unlock(uuid.Nil, 5)
		in.Namespace, out.Namespace, out.Customer = namespace, namespace, in.Customer
		b.must(in, out, &booksgen.ReturnCredits{Namespace: namespace, TransferID: in.TransferID, ReturnID: uuid.New(), Amount: 5})
		want = append(want, loom.OverdrawnAccount{Namespace: namespace, Account: in.Customer.LoomAccount(), Unit: "credit", Scale: "0", Available: -5, Balance: -5})
	}
	slices.SortFunc(want, func(a, b loom.OverdrawnAccount) int {
		return strings.Compare(a.Namespace+a.Account.ID.String(), b.Namespace+b.Account.ID.String())
	})
	for size := 1; size <= 8; size++ {
		var got []loom.OverdrawnAccount
		var after loom.OverdrawnAccount
		for range 9 {
			page, err := b.OverdrawnAccounts(t.Context(), after, size)
			if err != nil {
				t.Fatal(err)
			}
			if len(page) == 0 {
				break
			}
			got, after = append(got, page...), page[len(page)-1]
		}
		if !slices.Equal(got, want) {
			t.Errorf("in pages of %d: %+v\nwant %+v", size, got, want)
		}
	}
	for _, limit := range []int{-1, 0, 1001} {
		if _, err := b.OverdrawnAccounts(t.Context(), loom.OverdrawnAccount{}, limit); err == nil {
			t.Errorf("a page of %d accounts was read", limit)
		}
	}
	if _, err := noLedgers(t, b.store.Another(t)).OverdrawnAccounts(t.Context(), loom.OverdrawnAccount{}, 1); err == nil || !strings.Contains(err.Error(), "run Migrate") {
		t.Errorf("a store without ledgers: got %v", err)
	}
}

// testStepRange: whatever may be posted can settle, fail and come back, in any order,
// at the very ends of 64 bits.
func testStepRange(t *testing.T, b *ledgerBooks) {
	for _, paysFirst := range []bool{true, false} {
		payee := uuid.New()
		var in, out []uuid.UUID
		for _, amount := range []int64{half, half, 1} {
			income, spent := pay(uuid.New(), payee, amount), payOut(payee, uuid.New(), amount)
			b.must(income, settle(income.TransferID), spent, settle(spent.TransferID))
			in, out = append(in, income.TransferID), append(out, spent.TransferID)
		}
		amounts := []int64{half, half, 1}
		order, end := [][]uuid.UUID{out, in}, int64(math.MaxInt64)
		if paysFirst {
			order, end = [][]uuid.UUID{in, out}, -math.MaxInt64
		}
		for i, ids := range order {
			for j, id := range ids {
				b.must(giveBack(id, amounts[j]))
				b.whole()
			}
			want := fmt.Sprintf("%d %d 0 0", end, end)
			if i == 1 {
				want = "0 0 0 0"
			}
			if got := b.counters(booksgen.PayoutsPayee(payee)); got != want {
				t.Errorf("the payee has %s, want %s", got, want)
			}
		}
	}
	// the most that can wait, one way and the other
	org, payee := uuid.New(), uuid.New()
	for _, last := range []func(uuid.UUID) loom.Command{
		func(id uuid.UUID) loom.Command { return fail(id) }, func(id uuid.UUID) loom.Command { return settle(id) },
	} {
		cmd := pay(org, payee, half)
		b.must(cmd, last(cmd.TransferID))
	}
	if got, want := b.counters(booksgen.PayoutsPayee(payee)), fmt.Sprintf("%d %d 0 0", half, half); got != want {
		t.Errorf("the payee has %s, want %s", got, want)
	}
	b.whole()

	// a balance that somebody else has changed is no reason to write a wrong one
	cmd := pay(uuid.New(), uuid.New(), 10)
	b.must(cmd, settle(cmd.TransferID))
	b.exec(fmt.Sprintf(`UPDATE loom_ledger_balances SET available=%d WHERE CAST(account_id AS text)='%s'`, int64(math.MaxInt64-5), uuid.UUID(cmd.Org)))
	err := b.refused("is not the sum of its entries", giveBack(cmd.TransferID, 10))
	var out *loom.LedgerRangeError
	if errors.As(err, &out) {
		t.Errorf("got %v, which is for a new transfer", err)
	}
	b.whole()
}

// testStepReplaces: a transfer may be posted in place of one that is over, and of no other.
func testStepReplaces(t *testing.T, b *ledgerBooks) {
	org, payee := uuid.New(), uuid.New()
	instead := func(id uuid.UUID) *booksgen.PostPay {
		cmd := pay(org, payee, 5)
		cmd.Replaces = id
		return cmd
	}
	old := pay(org, payee, 5)
	next := instead(old.TransferID)
	replaces := func(state loom.TransferState) {
		t.Helper()
		wantState(t, b.refused("replaces must name a transfer that failed or came back in full", next), old.TransferID, state, "replaced", 0, 0)
	}
	replaces("")
	b.must(old)
	replaces(loom.TransferPending)
	b.must(settle(old.TransferID))
	replaces(loom.TransferSettled)
	b.must(giveBack(old.TransferID, 4))
	replaces(loom.TransferSettled)
	b.must(giveBack(old.TransferID, 1))
	b.must(next)
	b.same(next)
	var posted booksgen.PayoutsPending
	b.lastEvent(&posted)
	if posted.Replaces == nil || *posted.Replaces != old.TransferID {
		t.Errorf("the transfer says that it replaces %v", posted.Replaces)
	}
	other := *next
	other.Replaces = uuid.Nil
	wantMismatch(t, b.refused("another transfer", &other), next.TransferID, "", uuid.Nil, "replaces")

	// one that failed, by one of another kind that settles at once
	b.must(fail(next.TransferID))
	b.must(&booksgen.PostFee{Namespace: "eu", TransferID: uuid.New(), Org: booksgen.PayoutsOrg(org), Amount: 1, Unit: "USD", Replaces: next.TransferID})
	var fee booksgen.PayoutsSettled
	b.lastEvent(&fee)
	if fee.Replaces == nil || *fee.Replaces != next.TransferID {
		t.Errorf("the fee says that it replaces %v", fee.Replaces)
	}

	// not itself, nor one of another ledger or namespace
	self := instead(uuid.Nil)
	self.Replaces = self.TransferID
	wantState(t, b.refused("replaces must name", self), self.TransferID, "", "replaced", 0, 0)
	credit := purchase(uuid.New(), 5)
	b.must(credit, &booksgen.ReturnCredits{Namespace: "eu", TransferID: credit.TransferID, ReturnID: uuid.New(), Amount: 5})
	b.refused("ledger Payouts has no transfer", instead(credit.TransferID))
	abroad := instead(old.TransferID)
	abroad.Namespace = "us"
	b.refused("ledger Payouts has no transfer", abroad)
	b.sound()
}

type olderSettled struct{ olderPending }

func (*olderSettled) LoomEvent() string { return "PayoutsSettled" }

// testStepOtherBuilds: what a step does follows from the transfer in the log, and not
// from what its build declares of it.
func testStepOtherBuilds(t *testing.T, b *ledgerBooks) {
	// a build that no longer has the transfer, or has it between other accounts
	for name, change := range map[string]func(_, payouts *loom.LedgerDef){
		"without it": func(_, payouts *loom.LedgerDef) { payouts.Transfers = payouts.Transfers[:1] },
		"other accounts": func(_, payouts *loom.LedgerDef) {
			for i := range payouts.Transfers {
				payouts.Transfers[i].From, payouts.Transfers[i].To = "provider", "fees"
			}
		},
		"instant since": func(_, payouts *loom.LedgerDef) { instantly(payouts, "Pay") },
	} {
		cmd := pay(uuid.New(), uuid.New(), 5)
		b.must(cmd)
		if err := ledgerClient(t, b.store, 0, change).Dispatch(t.Context(), settle(cmd.TransferID)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := b.counters(cmd.Payee); got != "5 5 0 0" {
			t.Errorf("%s: the payee has %s", name, got)
		}
	}

	// a build from before a field records the step, and loses nothing of the transfer
	reg := books.NewRegistry()
	reg.Projections, reg.Processes = nil, nil
	for _, e := range reg.Events {
		if e.Name == "PayoutsSettled" {
			e.New = func() any { return &olderSettled{} }
		}
	}
	older, err := loom.New(loom.Config{DB: b.store.DB, SQLitePath: b.store.SQLitePath, Registry: reg, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { older.Close(context.Background()) })
	cmd := pay(uuid.New(), uuid.New(), 5)
	cmd.Method = booksgen.PayMethodWire
	b.must(cmd)
	if err := older.Dispatch(t.Context(), settle(cmd.TransferID)); err != nil {
		t.Fatal(err)
	}
	var settled booksgen.PayoutsSettled
	b.lastEvent(&settled)
	if settled.Method == nil || *settled.Method != booksgen.PayMethodWire || settled.PaymentId == nil || *settled.PaymentId != cmd.PaymentID {
		t.Errorf("the event that the older build wrote says %+v", settled)
	}

	// one that counts in other amounts records nothing, and one that Migrate has not run for neither
	scale := ledgerClient(t, b.store, 0, func(_, payouts *loom.LedgerDef) { payouts.Scale = 2 })
	b.refusedBy(scale, "this build declares", giveBack(cmd.TransferID, 5))
	b.exec(`DELETE FROM loom_ledgers`)
	b.refused("run Migrate", giveBack(cmd.TransferID, 5))
	b.sound()
}

// atOnce dispatches the commands through two clients in turn, all at the same moment.
func atOnce(t *testing.T, clients [2]*loom.Client, cmds ...loom.Command) []error {
	t.Helper()
	errs := make([]error, len(cmds))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, cmd := range cmds {
		wg.Go(func() {
			<-start
			errs[i] = clients[i%2].Dispatch(t.Context(), cmd)
		})
	}
	close(start)
	wg.Wait()
	return errs
}

// oneWins checks the answers to a settle and a fail of one transfer, says which won, and
// finds both accounts as that one leaves them.
func (b *ledgerBooks) oneWins(cmd *booksgen.PostPay, settled, failed error) loom.TransferState {
	b.t.Helper()
	won, told, asked, payee := loom.TransferSettled, failed, "failed", fmt.Sprintf("%[1]d %[1]d 0 0 %[1]d 0", cmd.Amount)
	if settled != nil {
		won, told, asked, payee = loom.TransferFailed, settled, "settled", "0 0 0 0 0 0"
		if failed != nil {
			b.t.Fatalf("neither won: %v; %v", settled, failed)
		}
	}
	wantState(b.t, told, cmd.TransferID, won, asked, 0, 0)
	if got := b.allCounters(cmd.Payee); got != payee {
		b.t.Fatalf("it %s, and the payee has %s, want %s", won, got, payee)
	}
	return won
}

// testStepTogether: a settle and a fail at the same moment, and one step many times.
func testStepTogether(t *testing.T, b *ledgerBooks) {
	clients := [2]*loom.Client{b.Client, ledgerClient(t, b.store, 0, nil)}
	for i := range 12 {
		cmd := pay(uuid.New(), uuid.New(), 5)
		b.must(cmd)
		ask := []loom.Command{settle(cmd.TransferID), fail(cmd.TransferID)}
		if i%2 == 1 {
			slices.Reverse(ask)
		}
		errs := atOnce(t, clients, ask...)
		b.oneWins(cmd, errs[i%2], errs[1-i%2])
	}
	for _, step := range []func(uuid.UUID) loom.Command{
		func(id uuid.UUID) loom.Command { return settle(id) }, func(id uuid.UUID) loom.Command { return fail(id) },
	} {
		cmd := pay(uuid.New(), uuid.New(), 5)
		b.must(cmd)
		asks := make([]loom.Command, 16)
		for i := range asks {
			asks[i] = step(cmd.TransferID)
		}
		if err := errors.Join(atOnce(t, clients, asks...)...); err != nil {
			t.Fatal(err)
		}
		if got := b.lines(fmt.Sprintf(`SELECT COUNT(*) FROM loom_events WHERE CAST(aggregate_id AS text)='%s'`, cmd.TransferID)); got[0] != "2" {
			t.Errorf("%s steps are in the log, want 2", got[0])
		}
	}
	b.sound()
}

// testStepRestart: two clients on one file, and then one that is started anew. It
// gives every caller the answer that they had.
func testStepRestart(t *testing.T, b *ledgerBooks) {
	clients := [2]*loom.Client{b.Client, ledgerClient(t, b.store, 0, nil)}
	var cmds []*booksgen.PostPay
	var won []loom.TransferState
	for range 7 {
		cmd := pay(uuid.New(), uuid.New(), 5)
		b.must(cmd)
		errs := atOnce(t, clients, settle(cmd.TransferID), fail(cmd.TransferID))
		cmds, won = append(cmds, cmd), append(won, b.oneWins(cmd, errs[0], errs[1]))
	}
	// one that nobody has reported before the restart
	waiting := pay(uuid.New(), uuid.New(), 5)
	b.must(waiting)
	for _, c := range clients {
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	}

	b.Client = ledgerClient(t, b.store, 0, nil)
	if err := b.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := b.everything()
	for i, cmd := range cmds {
		if got := b.oneWins(cmd, b.Dispatch(t.Context(), settle(cmd.TransferID)), b.Dispatch(t.Context(), fail(cmd.TransferID))); got != won[i] {
			t.Errorf("after the restart it %s, and before it %s", got, won[i])
		}
	}
	if after := b.everything(); after != before {
		t.Errorf("the repeats wrote something: before\n%s\nafter\n%s", before, after)
	}
	b.must(settle(waiting.TransferID))
	b.sound()
}

// testStepProcesses: this process settles what another one fails. Both wait for the
// log lock when it is given up, so neither has read the transfer before the other.
func testStepProcesses(t *testing.T, b *ledgerBooks) {
	other := startLedgerProcess(t, b.store)
	for range 6 {
		cmd := pay(uuid.New(), uuid.New(), 5)
		b.must(cmd)
		settled, failed := b.withOther(other, settle(cmd.TransferID), fail(cmd.TransferID))
		won := b.oneWins(cmd, settled, failed)
		// each process gets the same answer again
		before := b.everything()
		if got := b.oneWins(cmd, b.Dispatch(t.Context(), settle(cmd.TransferID)), other.ask(fail(cmd.TransferID))); got != won {
			t.Errorf("it %s, and asked again it %s", won, got)
		}
		if after := b.everything(); after != before {
			t.Errorf("the repeats wrote something: before\n%s\nafter\n%s", before, after)
		}
		// the same step from both
		both := pay(uuid.New(), uuid.New(), 5)
		b.must(both)
		if err := errors.Join(b.withOther(other, fail(both.TransferID), fail(both.TransferID))); err != nil {
			t.Fatal(err)
		}
	}
	b.sound()
}

// testStepStatements: a step takes the log lock, reads, appends, and then changes the
// balances in the order of their keys.
func testStepStatements(t *testing.T, b *ledgerBooks) {
	pool, sent := tracedPool(t, b.store)
	c, err := loom.New(loom.Config{DB: pool, Registry: books.NewRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	customer := uuid.New()
	bought, spent := purchase(customer, 5), unlock(customer, 5)
	paid, gone := pay(uuid.New(), uuid.New(), 5), pay(uuid.New(), uuid.New(), 5)
	b.must(bought, spent, paid, gone)
	for _, tc := range []struct {
		cmd           loom.Command
		first, second string
	}{
		{settle(paid.TransferID), "org", "payee"}, {fail(gone.TransferID), "org", "payee"},
		{&booksgen.ReturnCredits{Namespace: "eu", TransferID: bought.TransferID, ReturnID: uuid.New(), Amount: 5}, "customer", "sales"},
		{&booksgen.ReturnCredits{Namespace: "eu", TransferID: spent.TransferID, ReturnID: uuid.New(), Amount: 5}, "customer", "sales"},
	} {
		sent.take()
		if err := c.Dispatch(t.Context(), tc.cmd); err != nil {
			t.Fatal(err)
		}
		all := sent.take()
		want := []string{"lock", "read the declaration", "read the transfer", "lock", "append"}
		for _, account := range []string{tc.first, tc.second} {
			want = append(want, "zero ["+account+"]", "add ["+account+"]", "entry")
		}
		if tc.first == "org" { // these two were pending
			want = append(want, "waits no more")
		}
		if got := kindsOf(all); !slices.Equal(got, want) {
			t.Errorf("%s sent %q\nwant %q\nin full:\n%s", tc.cmd.LoomCommand(), got, want, strings.Join(all, "\n"))
		}
	}
}

// testStepNUL: PostgreSQL has no U+0000 in a text, of a ledger or of anything else, though it is valid UTF-8. So a step that says one is
// refused there, and leaves nothing. SQLite keeps it.
func testStepNUL(t *testing.T, b *ledgerBooks) {
	cmd := pay(uuid.New(), uuid.New(), 5)
	b.must(cmd)
	failed := fail(cmd.TransferID)
	failed.Reason = "R\x0003"
	if b.lite == nil {
		b.refused("22P05", failed)
		failed.Reason = "R03"
	}
	b.must(failed, failed)
	b.wantStates("said without it, or on SQLite", "failed 2 "+failed.Reason, cmd)
	b.sound()
}
