package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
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

const (
	payTimeout  = 10 * time.Minute
	timeoutPoll = time.Minute // on the clock of the test
)

// timedBooks is the build in which a Pay fails after payTimeout.
func timedBooks() *loom.Registry {
	reg := books.NewRegistry()
	for i, tr := range reg.Ledgers[1].Transfers {
		if tr.Name == "Pay" {
			reg.Ledgers[1].Transfers[i].Timeout = payTimeout
		}
	}
	return reg
}

// runTimers starts c, and returns once its timers are looked at on the clock.
func (b *ledgerBooks) runTimers(c *loom.Client, clock *faultschedule.Clock) {
	b.t.Helper()
	if err := c.Start(b.t.Context(), timeoutPoll); err != nil {
		b.t.Fatal(err)
	}
	waitFor(b.t, b.t.Context(), "the timers to be looked at", func() bool {
		b.pass(clock, time.Millisecond)
		return clock.Ticking(timeoutPoll)
	})
}

func (b *ledgerBooks) pass(clock *faultschedule.Clock, d time.Duration) {
	b.t.Helper()
	if err := clock.Advance(d); err != nil {
		b.t.Fatal(err)
	}
}

// stateOf is where the transfer is, with the reason and the number of its steps.
func (b *ledgerBooks) stateOf(id uuid.UUID) string {
	b.t.Helper()
	tr, err := b.Transfer(b.t.Context(), "Payouts", "eu", id)
	if err != nil {
		b.t.Fatal(err)
	}
	if tr == nil {
		return "none"
	}
	return strings.TrimSpace(fmt.Sprintf("%s %d %s", tr.State, len(tr.Steps), tr.Steps[len(tr.Steps)-1].Reason))
}

// timesOut passes the time that is left until these have failed. The clock does not wait for each of
// many timers, so that may be a few polls later.
func (b *ledgerBooks) timesOut(clock *faultschedule.Clock, left time.Duration, cmds ...*booksgen.PostPay) {
	b.t.Helper()
	b.pass(clock, left)
	end := clock.Now().Add(20 * timeoutPoll)
	waitFor(b.t, b.t.Context(), "the transfers to time out", func() bool {
		if clock.Now().Before(end) {
			b.pass(clock, timeoutPoll)
		}
		return !slices.ContainsFunc(cmds, func(cmd *booksgen.PostPay) bool { return b.stateOf(cmd.TransferID) != hasTimedOut })
	})
	if err := clock.Settle(); err != nil {
		b.t.Fatal(err)
	}
}

func (b *ledgerBooks) wantStates(when, want string, cmds ...*booksgen.PostPay) {
	b.t.Helper()
	for i, cmd := range cmds {
		if got := b.stateOf(cmd.TransferID); got != want {
			b.t.Errorf("%s: transfer %d is %s, want %s", when, i, got, want)
		}
	}
}

// quiet checks that nothing waits to be fired, and that nothing failed to.
func (b *ledgerBooks) quiet(when string) {
	b.t.Helper()
	if left := b.lines(`SELECT key FROM loom_timers`); len(left) > 0 {
		b.t.Errorf("%s: timers are left: %q", when, left)
	}
	if left := b.lines(`SELECT error FROM loom_dead_letters`); len(left) > 0 {
		b.t.Errorf("%s: dead letters are left: %q", when, left)
	}
}

const (
	stillPending = "pending 1"
	hasTimedOut  = "failed 2 timed_out"
	hasSettled   = "settled 2"
)

// TestLedgerTimeout: a transfer with a timeout fails once, that long after it was
// recorded, unless something else ends it first.
func TestLedgerTimeout(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		run := func(name string, test func(t *testing.T, b *ledgerBooks)) {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				test(t, openBooks(t, store.Own(t)))
			})
		}
		run("from its recording", testTimeoutRecorded)
		run("settled first", testTimeoutSettled)
		run("restart", testTimeoutRestart)
		run("another client", testTimeoutLeader)
		run("together", testTimeoutTogether)
		run("a refusing policy", testTimeoutRefused)
		run("rolled back", testTimeoutRolledBack)
		run("over HTTP", testTimeoutHTTP)
	})
}

// testTimeoutRecorded: the time runs from when Loom recorded the transfer, whatever its At.
func testTimeoutRecorded(t *testing.T, b *ledgerBooks) {
	start := time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)
	clock := faultschedule.NewClock(start)
	c := b.onClock(clock, timedBooks())
	b.Client = c
	b.runTimers(c, clock)
	org, payee := uuid.New(), uuid.New()
	now, old, ahead := pay(org, payee, 5), pay(org, payee, 6), pay(org, payee, 7)
	old.At, ahead.At = start.Add(-30*24*time.Hour), start.Add(30*24*time.Hour)
	out := payOut(payee, uuid.New(), 1) // it has no timeout
	recorded := clock.Now()
	b.must(now, old, ahead, out)
	b.same(now, old)

	b.pass(clock, payTimeout-time.Millisecond)
	b.wantStates("just before", stillPending, now, old, ahead)
	b.timesOut(clock, time.Millisecond, now, old, ahead)
	if got := b.allCounters(booksgen.PayoutsOrg(org)); got != "0 0 0 0 0 0" {
		t.Errorf("the payer has %s", got)
	}
	if got := b.allCounters(booksgen.PayoutsPayee(payee)); got != "-1 -1 0 1 0 1" {
		t.Errorf("the receiver has %s", got)
	}
	tr, err := b.Transfer(t.Context(), "Payouts", "eu", ahead.TransferID)
	if err != nil || len(tr.Steps) != 2 {
		t.Fatalf("the transfer is %+v, %v", tr, err)
	}
	failed := tr.Steps[1]
	if failed.At != failed.RecordedAt || failed.At.Before(recorded.Add(payTimeout)) || failed.At.After(recorded.Add(payTimeout+20*timeoutPoll)) || failed.CountsFrom != ahead.At {
		t.Errorf("the timeout has the dates %+v", failed)
	}
	if got := b.lines(`SELECT DISTINCT command, type FROM loom_events WHERE version=2`); !slices.Equal(got, []string{"FailPayouts PayoutsFailed"}) {
		t.Errorf("the timeout is %q", got)
	}
	b.quiet("after it")

	b.pass(clock, payTimeout)
	b.wantStates("long after", hasTimedOut, now, old, ahead)
	if got := b.stateOf(out.TransferID); got != stillPending {
		t.Errorf("without a timeout it is %s", got)
	}
	// it is a failure like any other: what comes later is told so, and it can be replaced
	wantState(t, b.refused("is failed", settle(now.TransferID)), now.TransferID, loom.TransferFailed, "settled", 0, 0)
	again := pay(org, payee, 5)
	again.Replaces = now.TransferID
	b.must(again)
	b.sound()
}

// testTimeoutSettled: whatever ends the transfer first wins, also after the time is up.
func testTimeoutSettled(t *testing.T, b *ledgerBooks) {
	clock := faultschedule.NewClock(time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC))
	c := b.onClock(clock, timedBooks())
	plain := b.onClock(clock, books.NewRegistry()) // a build whose Pay has no timeout
	b.Client = c
	in, late, failed, other := pay(uuid.New(), uuid.New(), 5), pay(uuid.New(), uuid.New(), 5), pay(uuid.New(), uuid.New(), 5), pay(uuid.New(), uuid.New(), 5)
	b.must(in, late, failed, other)
	b.must(settle(in.TransferID), fail(failed.TransferID))
	clock.Jump(2 * payTimeout) // nobody was there to fail them
	b.must(settle(late.TransferID), giveBack(late.TransferID, 5))
	if got := b.lines(`SELECT COUNT(*) FROM loom_timers`)[0]; got != "1" {
		t.Errorf("%s timers wait, want that of the one transfer that is pending", got)
	}
	if err := plain.Dispatch(t.Context(), settle(other.TransferID)); err != nil {
		t.Fatal(err)
	}
	before := b.everything()
	b.runTimers(c, clock)
	waitFor(t, t.Context(), "the timer of the other build to fire", func() bool {
		b.pass(clock, timeoutPoll)
		return b.lines(`SELECT COUNT(*) FROM loom_timers`)[0] == "0"
	})
	b.quiet("after the time")
	if after := b.everything(); after != before {
		t.Errorf("a timeout changed what had ended: before\n%s\nafter\n%s", before, after)
	}
	b.wantStates("after the time", hasSettled, in, other)
	b.sound()
}

// testTimeoutRestart: nobody runs when the time is up. The next client fails the transfer,
// and does so once, also if it is asked again since a crash left the timer.
func testTimeoutRestart(t *testing.T, b *ledgerBooks) {
	clock := faultschedule.NewClock(time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC))
	first := b.onClock(clock, timedBooks())
	b.runTimers(first, clock)
	cmd, young := pay(uuid.New(), uuid.New(), 5), pay(uuid.New(), uuid.New(), 5)
	if err := first.Dispatch(t.Context(), cmd); err != nil {
		t.Fatal(err)
	}
	b.exec(`CREATE TABLE kept AS SELECT * FROM loom_timers`)
	if err := first.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	clock.Jump(payTimeout + time.Second)
	b.wantStates("while nobody runs", stillPending, cmd)

	b.Client = b.onClock(clock, timedBooks())
	b.must(young)
	b.runTimers(b.Client, clock)
	b.timesOut(clock, 0, cmd)
	b.wantStates("after the restart, the young one", stillPending, young)

	before := b.everything()
	b.exec(`INSERT INTO loom_timers SELECT * FROM kept WHERE key LIKE 'loom:timeout:%'`)
	waitFor(t, t.Context(), "the same timer to fire again", func() bool {
		b.pass(clock, timeoutPoll)
		return b.lines(fmt.Sprintf(`SELECT COUNT(*) FROM loom_timers WHERE key LIKE '%%%s'`, cmd.TransferID))[0] == "0"
	})
	if after := b.everything(); after != before {
		t.Errorf("the same timeout again wrote something: before\n%s\nafter\n%s", before, after)
	}
	b.timesOut(clock, payTimeout, young)
	b.wantStates("at last", hasTimedOut, cmd)
	b.quiet("at last")
	b.sound()
}

// testTimeoutLeader: a client is stopped while it fails a transfer, before that is
// committed. Another one that runs beside it does it.
func testTimeoutLeader(t *testing.T, b *ledgerBooks) {
	clock := faultschedule.NewClock(time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC))
	stuck := make(chan struct{})
	reg := timedBooks()
	reg.Policies = append(reg.Policies, &loom.ReactorDef{Name: "stuck", Events: []string{"PayoutsFailed"}, React: func(ctx context.Context, _ *loom.Event) ([]loom.Command, error) {
		close(stuck)
		<-ctx.Done()
		return nil, ctx.Err()
	}})
	first := b.onClock(clock, reg)
	b.runTimers(first, clock)
	cmd := pay(uuid.New(), uuid.New(), 5)
	b.Client = first
	b.must(cmd)
	passed := make(chan error, 1)
	go func() { passed <- clock.Advance(payTimeout + timeoutPoll) }()
	select {
	case <-stuck:
	case <-time.After(30 * time.Second):
		t.Fatal("the first client does not fail the transfer")
	}
	if err := first.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-passed; err != nil {
		t.Fatal(err)
	}
	b.Client = b.onClock(clock, timedBooks())
	b.wantStates("after the first was stopped", stillPending, cmd)

	third := b.onClock(clock, timedBooks())
	b.runTimers(b.Client, clock)
	b.runTimers(third, clock)
	many := make([]*booksgen.PostPay, 12)
	for i := range many {
		many[i] = pay(uuid.New(), uuid.New(), 5)
		b.must(many[i])
	}
	b.timesOut(clock, payTimeout, append(many, cmd)...)
	b.quiet("by the others")
	b.sound()
}

// testTimeoutTogether: a bank reports at the moment in which the time is up. One of the two wins,
// and the caller is told which.
func testTimeoutTogether(t *testing.T, b *ledgerBooks) {
	clock := faultschedule.NewClock(time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC))
	c := b.onClock(clock, timedBooks())
	b.runTimers(c, clock)
	bank := b.Client
	b.Client = c
	cmds := make([]*booksgen.PostPay, 16)
	for i := range cmds {
		cmds[i] = pay(uuid.New(), uuid.New(), 5)
		b.must(cmds[i])
	}
	b.pass(clock, payTimeout-timeoutPoll)
	errs := make([]error, len(cmds))
	var wg sync.WaitGroup
	for i, cmd := range cmds {
		wg.Go(func() { errs[i] = bank.Dispatch(t.Context(), settle(cmd.TransferID)) })
	}
	b.pass(clock, 3*timeoutPoll)
	wg.Wait()
	// The bank's build knows no timeout, so what it settles leaves a timer, which ends when it is due and finds nothing to do.
	waitFor(t, t.Context(), "all to end, and the timers to be gone", func() bool {
		b.pass(clock, timeoutPoll)
		return b.lines(`SELECT (SELECT COUNT(*) FROM loom_ledger_pending)+(SELECT COUNT(*) FROM loom_timers)`)[0] == "0"
	})
	if err := clock.Settle(); err != nil {
		t.Fatal(err)
	}
	for i, cmd := range cmds {
		want, payee := hasSettled, "5 5 0 0 5 0"
		if errs[i] != nil {
			want, payee = hasTimedOut, "0 0 0 0 0 0"
			wantState(t, errs[i], cmd.TransferID, loom.TransferFailed, "settled", 0, 0)
		}
		b.wantStates("after both", want, cmd)
		if got := b.allCounters(cmd.Payee); got != payee {
			t.Errorf("it is %s, and the payee has %s", want, got)
		}
	}
	b.quiet("after both")
	b.sound()
}

// testTimeoutRefused: a policy that refuses the failure keeps the transfer pending. That is a dead
// letter, not silence, and a redrive goes on.
func testTimeoutRefused(t *testing.T, b *ledgerBooks) {
	clock := faultschedule.NewClock(time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC))
	reg, down := timedBooks(), true
	reg.Policies = append(reg.Policies, &loom.ReactorDef{Name: "down", Events: []string{"PayoutsFailed"}, React: func(context.Context, *loom.Event) ([]loom.Command, error) {
		if down {
			return nil, errors.New("the policy is down")
		}
		return nil, nil
	}})
	b.Client = b.onClock(clock, reg)
	cmd := pay(uuid.New(), uuid.New(), 5)
	b.must(cmd)
	clock.Jump(payTimeout)
	b.runTimers(b.Client, clock)
	var letters []loom.DeadLetter
	waitFor(t, t.Context(), "the dead letter", func() bool {
		b.pass(clock, time.Second)
		var err error
		if letters, err = b.DeadLetters(t.Context(), 0); err != nil {
			t.Fatal(err)
		}
		return len(letters) == 1
	})
	if !strings.Contains(letters[0].Error, "the policy is down") {
		t.Errorf("the dead letter says %q", letters[0].Error)
	}
	b.wantStates("refused", stillPending, cmd)
	if err := clock.Settle(); err != nil {
		t.Fatal(err)
	}
	down = false
	if err := b.RedriveDeadLetter(t.Context(), letters[0].ID); err != nil {
		t.Fatal(err)
	}
	b.wantStates("redriven", hasTimedOut, cmd)
	b.sound()
}

// testTimeoutRolledBack: what is not posted has no timeout either.
func testTimeoutRolledBack(t *testing.T, b *ledgerBooks) {
	b.Client = booksClient(t, b.store, 0, timedBooks())
	b.refused("too much", pay(uuid.New(), uuid.New(), 5), unlock(uuid.New(), 1))
	cmd := pay(uuid.New(), uuid.New(), 5)
	if _, err := b.Plan(t.Context(), cmd, 0); err != nil {
		t.Fatal(err)
	}
	b.quiet("after a refusal and a plan")
	b.must(cmd)
	if _, err := b.Plan(t.Context(), settle(cmd.TransferID), 0); err != nil {
		t.Fatal(err)
	}
	if got := b.lines(`SELECT COUNT(*) FROM loom_timers`)[0]; got != "1" {
		t.Errorf("%s timers after a plan to settle, want 1", got)
	}
}

// testTimeoutHTTP: only Loom says that the time is up.
func testTimeoutHTTP(t *testing.T, b *ledgerBooks) {
	b.Client = booksClient(t, b.store, 0, timedBooks())
	cmd := pay(uuid.New(), uuid.New(), 5)
	b.must(cmd)
	stored := b.lines(`SELECT command_type, CAST(command AS text) FROM loom_timers`)
	if len(stored) != 1 {
		t.Fatalf("the timers are %q", stored)
	}
	name, body, _ := strings.Cut(stored[0], " ")
	w := httptest.NewRecorder()
	b.HTTPHandler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/batches",
		strings.NewReader(`{"namespace":"eu","commands":[{"command":"`+name+`","body":`+body+`}]}`)))
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "unknown command") {
		t.Errorf("a timeout over HTTP: %d %s", w.Code, w.Body)
	}
	b.wantStates("after that", stillPending, cmd)
}
