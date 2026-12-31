package e2e_test

import (
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// TestLedgerReturns: a settled transfer comes back, once or in parts, and never more
// of it than there was.
func TestLedgerReturns(t *testing.T) {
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
		run("in parts", testReturnParts)
		run("again", testReturnAgain)
		run("together", testReturnsTogether)
		if store.Postgres() {
			run("two processes", testReturnProcesses)
		} else {
			run("two clients and a restart", testReturnRestart)
		}
	})
}

// settled is a payment of 100 that arrived.
func (b *ledgerBooks) settled() *booksgen.PostPay {
	b.t.Helper()
	cmd := pay(uuid.New(), uuid.New(), 100)
	b.must(cmd, settle(cmd.TransferID))
	return cmd
}

func testReturnParts(t *testing.T, b *ledgerBooks) {
	cmd := b.settled()
	id := cmd.TransferID
	left := int64(100)
	more := func(asked int64) {
		t.Helper()
		state := loom.TransferSettled
		if left == 0 {
			state = loom.TransferReturned
		}
		wantState(t, b.refused("ReturnPayouts: ", giveBack(id, asked)), id, state, "returned", asked, left)
	}
	more(101)
	more(math.MaxInt64)
	for _, part := range []int64{40, 1, 59} {
		b.must(giveBack(id, part))
		left -= part
		var said booksgen.PayoutsReturned
		b.lastEvent(&said)
		if said.Amount != part || said.Returned != 100-left || said.Left != left {
			t.Errorf("after %d came back the event says %+v", 100-left, said)
		}
		more(left + 1)
		more(math.MaxInt64) // no sum of what came back goes over the end
	}
	// a return says what and which
	cmd = b.settled()
	for _, amount := range []int64{0, -1, math.MinInt64} {
		b.refused(fmt.Sprintf("what comes back is above zero, not %d", amount), giveBack(cmd.TransferID, amount))
	}
	unnamed := giveBack(cmd.TransferID, 1)
	unnamed.ReturnID = uuid.Nil
	b.refused("return_id is missing", unnamed)
	b.sound()
}

func testReturnAgain(t *testing.T, b *ledgerBooks) {
	cmd := b.settled()
	id := cmd.TransferID
	came := time.Date(2026, 3, 2, 9, 30, 0, 123456789, time.UTC)
	first, second := giveBack(id, 40), giveBack(id, 40) // as much, and another return
	first.At = came
	check := func() {
		t.Helper()
		b.same(first, first)
		zone := *first
		zone.At = came.In(time.FixedZone("", -3600))
		b.same(&zone)
		differs := func(change func(*booksgen.ReturnPayouts), fields ...string) {
			t.Helper()
			other := *first
			change(&other)
			wantMismatch(t, b.refused("has another return "+first.ReturnID.String(), &other), id, loom.TransferReturned, first.ReturnID, fields...)
		}
		differs(func(c *booksgen.ReturnPayouts) { c.Amount = 41 }, "amount")
		// also what no return could say: the id is looked up first
		differs(func(c *booksgen.ReturnPayouts) { c.Amount = 0 }, "amount")
		differs(func(c *booksgen.ReturnPayouts) { c.Amount = 1000 }, "amount")
		differs(func(c *booksgen.ReturnPayouts) { c.Reason = "R11" }, "reason")
		differs(func(c *booksgen.ReturnPayouts) { c.At = time.Time{} }, "at")
		differs(func(c *booksgen.ReturnPayouts) { c.At, c.Amount, c.Reason = came.Add(time.Hour), 1, "" }, "amount", "at", "reason")
	}
	b.must(first)
	check()
	b.must(second)
	b.same(second)
	check()
	b.must(giveBack(id, 20))
	check()
	b.same(second)
	b.same(settle(id))
	b.same(cmd)

	// the id of a return is of its transfer: another one may have it as well
	other := b.settled()
	too := *first
	too.TransferID = other.TransferID
	b.must(&too)
	if got := b.counters(other.Payee); got != "60 60 0 0" {
		t.Errorf("the other payee has %s", got)
	}
	b.sound()
}

// noMoreThanSettled checks the answers to several returns of one payment of 100.
func (b *ledgerBooks) noMoreThanSettled(cmd *booksgen.PostPay, asked []int64, errs []error) {
	b.t.Helper()
	left := int64(100)
	for i, err := range errs {
		if err == nil {
			left -= asked[i]
		}
	}
	if left < 0 {
		b.t.Fatalf("%d more came back than there was", -left)
	}
	for i, err := range errs {
		if err == nil {
			continue
		}
		var state *loom.TransferStateError
		if !errors.As(err, &state) || state.Asked != "returned" || state.Amount != asked[i] || state.Left >= asked[i] || state.Left < left {
			b.t.Fatalf("a return of %d with %d left at the end: got %v", asked[i], left, err)
		}
	}
	if got, want := b.allCounters(cmd.Payee), fmt.Sprintf("%[1]d %[1]d 0 0 %[1]d 0", left); got != want {
		b.t.Fatalf("the payee has %s, want %s", got, want)
	}
}

func testReturnsTogether(t *testing.T, b *ledgerBooks) {
	clients := [2]*loom.Client{b.Client, ledgerClient(t, b.store, 0, nil)}
	for range 4 {
		cmd := b.settled()
		asked := make([]int64, 14)
		cmds := make([]loom.Command, len(asked))
		for i := range asked {
			asked[i] = 9 // 11 of them fit
			cmds[i] = giveBack(cmd.TransferID, 9)
		}
		errs := atOnce(t, clients, cmds...)
		b.noMoreThanSettled(cmd, asked, errs)
		if got := b.counters(cmd.Payee); got != "1 1 0 0" {
			t.Errorf("the payee has %s, want what eleven returns leave", got)
		}

		// one return, reported many times
		cmd = b.settled()
		one := giveBack(cmd.TransferID, 60)
		for i := range cmds {
			again := *one
			cmds[i] = &again
		}
		if err := errors.Join(atOnce(t, clients, cmds...)...); err != nil {
			t.Fatal(err)
		}
		if got := b.counters(cmd.Payee); got != "40 40 0 0" {
			t.Errorf("the payee has %s after one return of 60", got)
		}
	}
	b.sound()
}

func testReturnRestart(t *testing.T, b *ledgerBooks) {
	clients := [2]*loom.Client{b.Client, ledgerClient(t, b.store, 0, nil)}
	cmd := b.settled()
	asks := []loom.Command{giveBack(cmd.TransferID, 60), giveBack(cmd.TransferID, 60)}
	errs := atOnce(t, clients, asks...)
	b.noMoreThanSettled(cmd, []int64{60, 60}, errs)
	for _, c := range clients {
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	b.Client = ledgerClient(t, b.store, 0, nil)
	before := b.everything()
	for i, ask := range asks {
		if again := b.Dispatch(t.Context(), ask); (again == nil) != (errs[i] == nil) {
			t.Errorf("after the restart: got %v, and before it %v", again, errs[i])
		}
	}
	if after := b.everything(); after != before {
		t.Errorf("the repeats wrote something: before\n%s\nafter\n%s", before, after)
	}
	b.must(giveBack(cmd.TransferID, 40))
	b.sound()
}

func testReturnProcesses(t *testing.T, b *ledgerBooks) {
	other := startLedgerProcess(t, b.store)
	for range 5 {
		cmd := b.settled()
		mine, theirs := b.withOther(other, giveBack(cmd.TransferID, 60), giveBack(cmd.TransferID, 60))
		if (mine == nil) == (theirs == nil) {
			t.Fatalf("of two returns of 60 from 100: %v; %v", mine, theirs)
		}
		b.noMoreThanSettled(cmd, []int64{60, 60}, []error{mine, theirs})
		// one return that both report
		cmd = b.settled()
		back := giveBack(cmd.TransferID, 60)
		if err := errors.Join(b.withOther(other, back, back)); err != nil {
			t.Fatal(err)
		}
		if got := b.counters(cmd.Payee); got != "40 40 0 0" {
			t.Errorf("the payee has %s after one return of 60", got)
		}
	}
	b.sound()
}
