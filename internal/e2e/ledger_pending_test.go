package e2e_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
	"github.com/go-apis/loom/internal/faultschedule"
)

// TestLedgerPending: what waits is listed by its age and counted. It does not run beside other
// tests, since the gauge is that of the process.
func TestLedgerPending(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, test := range map[string]func(t *testing.T, b *ledgerBooks){
			"listed": testPendingListed, "pages": testPendingPages, "refused": testPendingRefused, "gauge": testPendingGauge,
		} {
			t.Run(name, func(t *testing.T) { test(t, openBooks(t, store.Another(t))) })
		}
		if store.Postgres() {
			t.Run("statements", func(t *testing.T) { testPendingStatements(t, openBooks(t, store.Another(t))) })
		}
	})
}

// waiting is the ids of the transfers that were pending for that long.
func (b *ledgerBooks) waiting(olderThan time.Duration) (ids []uuid.UUID) {
	b.t.Helper()
	page, err := b.PendingTransfers(b.t.Context(), olderThan, 0, 1000)
	if err != nil {
		b.t.Fatal(err)
	}
	for _, p := range page {
		ids = append(ids, p.ID)
	}
	return ids
}

// testPendingListed: a transfer without a timeout waits for ever, and is in the list from the age that
// is asked for until it settles or fails. Its age is that of its recording, whatever its At.
func testPendingListed(t *testing.T, b *ledgerBooks) {
	start := time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)
	clock := faultschedule.NewClock(start)
	b.Client = b.onClock(clock, timedBooks())
	b.runTimers(b.Client, clock)
	want := func(when string, olderThan time.Duration, ids ...uuid.UUID) {
		t.Helper()
		if got := b.waiting(olderThan); !slices.Equal(got, ids) {
			t.Errorf("%s: %v are older than %s, want %v", when, got, olderThan, ids)
		}
	}
	want("at first", 0)

	payee, provider := uuid.New(), uuid.New()
	out := payOut(payee, provider, 9007199254740993) // more digits than a float has
	out.At = start.Add(-30 * 24 * time.Hour)
	recorded := clock.Now()
	b.must(out)
	from, to := uuid.New(), uuid.New()
	lend := &booksgen.PostLend{Namespace: "us", TransferID: uuid.New(), FromWorker: booksgen.WagesWorker(from), ToWorker: booksgen.WagesWorker(to), Amount: 3, Unit: "EUR"}
	b.must(lend, &booksgen.PostFee{Namespace: "eu", TransferID: uuid.New(), Org: booksgen.PayoutsOrg(uuid.New()), Amount: 1, Unit: "USD"}) // an instant one never waits
	want("new", 0, out.TransferID, lend.TransferID)
	want("new", time.Hour)

	b.pass(clock, 10*time.Minute)
	timed := pay(uuid.New(), payee, 5)
	b.must(timed)
	want("after ten minutes", 0, out.TransferID, lend.TransferID, timed.TransferID)
	want("after ten minutes", 10*time.Minute, out.TransferID, lend.TransferID)
	want("after ten minutes", 11*time.Minute)

	b.timesOut(clock, payTimeout, timed)
	want("after the timeout of one", 0, out.TransferID, lend.TransferID)
	if err := b.Close(t.Context()); err != nil { // or its tickers would tick through all of it
		t.Fatal(err)
	}
	clock.Jump(3 * 365 * 24 * time.Hour)
	b.Client = b.onClock(clock, timedBooks())
	b.runTimers(b.Client, clock)
	b.pass(clock, 2*timeoutPoll)
	want("after three years", 3*365*24*time.Hour, out.TransferID, lend.TransferID)
	page, err := b.PendingTransfers(t.Context(), time.Hour, 0, 10)
	if err != nil || len(page) != 2 {
		t.Fatalf("after three years %+v, %v", page, err)
	}
	seqs := b.lines(`SELECT global_seq FROM loom_events WHERE type IN ('PayoutsPending','WagesPending') ORDER BY global_seq LIMIT 2`)
	for i, w := range []loom.PendingTransfer{
		{Namespace: "eu", Ledger: "Payouts", ID: out.TransferID, Name: "PayOut", From: booksgen.PayoutsPayee(payee).LoomAccount(), To: booksgen.PayoutsProvider(provider).LoomAccount(),
			Amount: out.Amount, Unit: "USD", Scale: "8", At: out.At, RecordedAt: recorded},
		{Namespace: "us", Ledger: "Wages", ID: lend.TransferID, Name: "Lend", From: booksgen.WagesWorker(from).LoomAccount(), To: booksgen.WagesWorker(to).LoomAccount(),
			Amount: 3, Unit: "EUR", Scale: "2", At: page[1].RecordedAt, RecordedAt: page[1].RecordedAt},
	} {
		if fmt.Sprint(page[i].GlobalSeq) != seqs[i] {
			t.Errorf("%s is at %d, want %s", w.Name, page[i].GlobalSeq, seqs[i])
		}
		if w.GlobalSeq = page[i].GlobalSeq; page[i] != w {
			t.Errorf("listed as %+v\nwant %+v", page[i], w)
		}
	}

	b.must(settle(out.TransferID))
	want("one settled", 0, lend.TransferID)
	b.must(&booksgen.FailWages{Namespace: "us", TransferID: lend.TransferID})
	want("the other failed", 0)
	b.must(giveBack(out.TransferID, 1)) // what settled does not wait again
	want("one came back", 0)
	b.sound()
}

// testPendingPages: each transfer that waits is on one page, also if others settle or are posted
// between two pages.
func testPendingPages(t *testing.T, b *ledgerBooks) {
	var cmds []*booksgen.PostPay
	post := func(n int) {
		for range n {
			cmds = append(cmds, pay(uuid.New(), uuid.New(), 5))
			b.must(cmds[len(cmds)-1])
		}
	}
	post(7)
	b.must(settle(cmds[2].TransferID))
	var got []uuid.UUID
	var after int64
	for pages := 0; ; pages++ {
		page, err := b.PendingTransfers(t.Context(), 0, after, 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		if len(page) > 2 || pages > 5 {
			t.Fatalf("page %d has %d transfers", pages, len(page))
		}
		for _, p := range page {
			got = append(got, p.ID)
		}
		after = page[len(page)-1].GlobalSeq
		if pages == 0 { // one that was read, one that was not, and two new ones
			b.must(settle(cmds[0].TransferID), fail(cmds[4].TransferID))
			post(2)
		}
	}
	var want []uuid.UUID
	for _, i := range []int{0, 1, 3, 5, 6, 7, 8} {
		want = append(want, cmds[i].TransferID)
	}
	if !slices.Equal(got, want) {
		t.Errorf("the pages have %v\nwant %v", got, want)
	}
	b.sound()
}

func testPendingRefused(t *testing.T, b *ledgerBooks) {
	refused := func(want string, olderThan time.Duration, limit int) {
		t.Helper()
		if got, err := b.PendingTransfers(t.Context(), olderThan, 0, limit); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("got %v, %v, want an error with %q", got, err, want)
		}
	}
	refused("a limit from 1 to 1000", 0, 0)
	refused("a limit from 1 to 1000", 0, 1001)
	refused("zero or more", -1, 10)
	b.exec(`DROP TABLE loom_ledger_pending`)
	refused("run Migrate", 0, 10)
}

// testPendingGauge: the gauge counts what waits by ledger and transfer, and goes back to zero.
func testPendingGauge(t *testing.T, b *ledgerBooks) {
	reader := sdkmetric.NewManualReader()
	old := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(old) })
	b.Client = booksClient(t, b.store, 0, books.NewRegistry())
	noLedgers(t, b.store) // it has nothing to count
	want := func(when string, some map[string]int64) {
		t.Helper()
		all := map[string]int64{"Payouts Pay": 0, "Payouts PayOut": 0, "Stock Receive": 0, "Wages Salary": 0, "Wages Lend": 0} // and none that is instant
		maps.Copy(all, some)
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &rm); err != nil {
			t.Fatal(err)
		}
		got := map[string]int64{}
		for _, scope := range rm.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name != "loom.ledger.pending" {
					continue
				}
				for _, p := range m.Data.(metricdata.Gauge[int64]).DataPoints {
					service, _ := p.Attributes.Value("loom.service")
					ledger, _ := p.Attributes.Value("loom.ledger")
					transfer, _ := p.Attributes.Value("loom.transfer")
					if service.AsString() != "books" {
						t.Errorf("a number of service %q", service.AsString())
					}
					got[ledger.AsString()+" "+transfer.AsString()] = p.Value
				}
			}
		}
		if !maps.Equal(got, all) {
			t.Errorf("%s: the gauge has %v, want %v", when, got, all)
		}
	}
	want("at first", nil)
	one, two, out := pay(uuid.New(), uuid.New(), 5), pay(uuid.New(), uuid.New(), 5), payOut(uuid.New(), uuid.New(), 5)
	b.must(one, two, out, salary(uuid.New(), 5), bonus(uuid.New(), 5))
	want("posted", map[string]int64{"Payouts Pay": 2, "Payouts PayOut": 1, "Wages Salary": 1})
	b.must(settle(one.TransferID), fail(out.TransferID))
	want("one settled, one failed", map[string]int64{"Payouts Pay": 1, "Wages Salary": 1})
	b.must(settle(two.TransferID))
	want("the last settled", map[string]int64{"Wages Salary": 1})
}

// testPendingStatements: a transfer that waits, and its end, need one statement more each. Only a declared
// timeout needs another, for its timer.
func testPendingStatements(t *testing.T, b *ledgerBooks) {
	for name, reg := range map[string]*loom.Registry{"without a timeout": books.NewRegistry(), "with one": timedBooks()} {
		pool, sent := tracedPool(t, b.store)
		c, err := loom.New(loom.Config{DB: pool, Registry: reg})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close(context.Background()) })
		cmd := pay(uuid.New(), uuid.New(), 5)
		for _, ask := range []struct {
			cmd         loom.Command
			waits, time string
		}{{cmd, "waits", "timer"}, {settle(cmd.TransferID), "waits no more", "no timer"}} {
			sent.take()
			if err := c.Dispatch(t.Context(), ask.cmd); err != nil {
				t.Fatal(err)
			}
			want := []string{"entry", ask.waits}
			if name == "with one" {
				want = append(want, ask.time)
			}
			got := kindsOf(sent.take())
			if i := len(got) - len(want); i < 0 || !slices.Equal(got[i:], want) {
				t.Errorf("%s: %s sent %q, want it to end with %q", name, ask.cmd.LoomCommand(), got, want)
			}
		}
	}
}
