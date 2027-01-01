package e2e_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/loomtest"
)

// TestLedgerLifecycle: what the rest of Loom does with a store that has a ledger. The table in
// ADR 0023, "The rest of Loom", names the subtest of each answer.
func TestLedgerLifecycle(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		run := func(name string, test func(t *testing.T, b *ledgerBooks)) {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				test(t, openBooks(t, store.Own(t)))
			})
		}
		run("delete at the same moment", testLifeDelete)
		run("reset at each step", testLifeReset)
		run("reset while transfers are posted", testLifeResetBusy)
		run("projections", testLifeProjections)
		run("retention", testLifeRetention)
		run("snapshots", testLifeSnapshots)
		run("shred", testLifeShred)
		run("export", testLifeExport)
		run("replay of a process", testLifeReplayProcess)
		run("history", testLifeHistory)
		run("fork", testLifeFork)
		run("capture", testLifeCapture)
		run("replay of an instance", testLifeReplayInstance)
		run("plan", testLifePlan)
		run("loomtest", testLifeLoomtest)
		run("record in both directions", testLocksBothWays)
		run("record that is new", testLocksNewRecord)
		run("record and many callers", testLocksTogether)
		if store.Postgres() {
			run("reset gives up", testLifeResetGivesUp)
			run("reset beside a record", testLifeResetRecord)
			run("reset and a first ledger", testLifeResetFirstLedger)
			for _, last := range ledgerTables() {
				t.Run("reset and a first ledger made up to "+last, func(t *testing.T) { t.Parallel(); testLifeResetHalfLedger(t, store.Own(t), last) })
			}
			for name, asks := range map[string]struct {
				access loomgql.Access
				want   int
			}{
				"who may not read it": {loomgql.Access{All: true, Roles: map[string]string{"*": "finance"}}, http.StatusForbidden},
				"who may":             {loomgql.Access{All: true}, http.StatusConflict},
			} {
				t.Run("reset behind Protect and a first ledger, "+name, func(t *testing.T) { t.Parallel(); testLifeResetProtectedHalf(t, store.Own(t), asks.access, asks.want) })
			}
			run("record in crossing order", testLocksCrossing)
			run("plan without the log lock", testLifePlanLock)
			t.Run("reset without a ledger", func(t *testing.T) { t.Parallel(); testLifeResetNoLedger(t, store.Own(t)) })
		}
	})
}

const waitLimit = 20 * time.Second

// arrives waits for ch, which something else closes or sends to.
func arrives[T any](t *testing.T, what string, ch <-chan T) (got T) {
	t.Helper()
	select {
	case got = <-ch:
	case <-time.After(waitLimit):
		t.Fatalf("still waiting for %s after %s", what, waitLimit)
	}
	return got
}

// untilBlocked waits until n sessions of the test's database wait for a lock. SQLite does not
// say who waits: there the two run as they come, one after the other.
func (b *ledgerBooks) untilBlocked(what string, n int) {
	b.t.Helper()
	if b.lite != nil {
		return
	}
	// real time: only PostgreSQL knows who waits for a lock, so it is asked until it says so
	for deadline := time.Now().Add(waitLimit); ; time.Sleep(5 * time.Millisecond) {
		if len(b.lines(`SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'`)) >= n {
			return
		}
		if time.Now().After(deadline) {
			b.t.Fatalf("still waiting for %s to wait for a lock after %s", what, waitLimit)
		}
	}
}

// inBackground runs f and gives its error once it is done.
func inBackground(f func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- f() }()
	return done
}

// pausing is one more client. Its first unit of work with an event of that type stops there, with
// all that it has written and locked, until goOn is called.
func (b *ledgerBooks) pausing(event string) (c *loom.Client, reached chan struct{}, goOn func()) {
	b.t.Helper()
	reached = make(chan struct{})
	release := make(chan struct{})
	var first atomic.Bool
	reg := books.NewRegistry()
	reg.Policies = append(reg.Policies, &loom.ReactorDef{Name: "pause", Events: []string{event}, React: func(ctx context.Context, _ *loom.Event) ([]loom.Command, error) {
		if !first.CompareAndSwap(false, true) {
			return nil, nil
		}
		close(reached)
		select {
		case <-release:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}})
	goOn = sync.OnceFunc(func() { close(release) })
	b.t.Cleanup(goOn)
	return booksClient(b.t, b.store, 0, reg), reached, goOn
}

// testLifeDelete: a stream is deleted while a unit of work that posts a transfer with its id
// has not committed yet.
func testLifeDelete(t *testing.T, b *ledgerBooks) {
	type remove = func(context.Context, string, uuid.UUID) (*loom.StreamDeletion, error)
	for _, c := range []*loom.Client{b.Client, noLedgers(t, b.store)} {
		for what, remove := range map[string]remove{"DeleteStream": c.DeleteStream, "PreviewDeleteStream": c.PreviewDeleteStream} {
			cmd := pay(uuid.New(), uuid.New(), 5)
			b.must(&booksgen.MarkPaid{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: cmd.TransferID}})
			slow, reached, goOn := b.pausing("PayoutsPending")
			posted := inBackground(func() error { return slow.Dispatch(t.Context(), cmd) })
			arrives(t, "the transfer", reached)
			removed := inBackground(func() error { _, err := remove(t.Context(), "eu", cmd.TransferID); return err })
			b.untilBlocked(what, 1)
			goOn()
			if err := arrives(t, "the transfer's commit", posted); err != nil {
				t.Fatal(err)
			}
			if err := arrives(t, what, removed); !errors.Is(err, loom.ErrTransferStays) {
				t.Errorf("%s of an id that is posted at the same moment: got %v, want ErrTransferStays", what, err)
			}
			if got := b.lines(fmt.Sprintf(`SELECT type FROM loom_events WHERE CAST(aggregate_id AS text)='%s' ORDER BY global_seq`, cmd.TransferID)); !slices.Equal(got, []string{"PaymentPaid", "PayoutsPending"}) {
				t.Errorf("after %s the id has %q", what, got)
			}
		}
	}
	b.proven()
}

// testLifeReset: the store is reset while a unit of work has written a step and not committed it.
func testLifeReset(t *testing.T, b *ledgerBooks) {
	for event, last := range map[string]int{"PayoutsPending": 0, "PayoutsSettled": 1, "PayoutsReturned": 2, "PayoutsFailed": -1} {
		cmd := pay(uuid.New(), uuid.New(), 5)
		steps := []loom.Command{cmd, settle(cmd.TransferID), giveBack(cmd.TransferID, 2)}
		if last < 0 {
			steps, last = []loom.Command{cmd, fail(cmd.TransferID)}, 1
		}
		b.must(pay(uuid.New(), uuid.New(), 1), purchase(uuid.New(), 3))
		for _, before := range steps[:last] {
			b.must(before)
		}
		slow, reached, goOn := b.pausing(event)
		stepped := inBackground(func() error { return slow.Dispatch(t.Context(), steps[last]) })
		arrives(t, event, reached)
		reset := inBackground(func() error { _, err := b.Reset(t.Context()); return err })
		b.untilBlocked("the reset", 1)
		goOn()
		if err := arrives(t, "the commit of "+event, stepped); err != nil {
			t.Errorf("%s beside a reset: %v", event, err)
		}
		if err := arrives(t, "the reset", reset); err != nil {
			t.Fatalf("a reset beside %s: %v", event, err)
		}
		if left := b.everything(); left != "" {
			t.Errorf("a reset beside %s left\n%s", event, left)
		}
		b.proven()
	}
}

// testLifeResetBusy: resets while callers post, and take each transfer to its end if its first
// step is still there. Some of them lock a record too, before the ledger or after it.
func testLifeResetBusy(t *testing.T, b *ledgerBooks) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	clients := []*loom.Client{booksClient(t, b.store, 0, walletBooks(nil))}
	resets := 3
	turns := make(chan struct{}, 2) // SQLite has no queue: a caller that never pauses would keep the reset out
	if b.lite == nil {
		clients = append(clients, booksClient(t, b.store, 0, walletBooks(nil)), booksClient(t, b.store, 0, walletBooks(nil)))
		resets = 8
		close(turns)
	}
	var done atomic.Int64
	var callers sync.WaitGroup
	for _, c := range clients {
		callers.Go(func() {
			wallet := uuid.New() // of its own, so that callers cannot end one another: only a reset could
			for {
				select {
				case <-turns:
				case <-ctx.Done():
				}
				if ctx.Err() != nil {
					return
				}
				cmd := pay(uuid.New(), uuid.New(), 5)
				for _, step := range []loom.Command{cmd, topUp(wallet, 4), settle(cmd.TransferID), giveBack(cmd.TransferID, 2), unlock(wallet, 1)} {
					err := c.Dispatch(t.Context(), step)
					var gone *loom.TransferStateError
					var short *loom.InsufficientError
					switch {
					case errors.As(err, &gone) && gone.State == "", errors.As(err, &short):
						// a reset took what it goes on from
					case err != nil:
						t.Errorf("%s: %v", step.LoomCommand(), err)
						return
					default:
						done.Add(1)
					}
				}
			}
		})
	}
	for range resets {
		from := done.Load()
		if b.lite != nil {
			turns <- struct{}{}
			turns <- struct{}{}
		}
		// real time: the callers write to a real database, and this looks until they have gone on
		for deadline := time.Now().Add(waitLimit); done.Load() < from+3; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) || t.Failed() {
				t.Fatalf("the callers took %d steps", done.Load())
			}
		}
		if _, err := b.Reset(t.Context()); err != nil {
			t.Fatal(err)
		}
		if found, _ := verify(t, b.Client); len(found) > 0 {
			t.Fatalf("after a reset verify found %+v", found)
		}
	}
	cancel()
	callers.Wait()
	b.sound()
	b.proven()
}

// testLifeResetGivesUp: somebody has the log lock and does not let it go.
func testLifeResetGivesUp(t *testing.T, b *ledgerBooks) {
	b.must(purchase(uuid.New(), 5))
	before := b.everything()
	c, err := loom.New(loom.Config{DB: b.store.DB, Registry: books.NewRegistry(), LogLockWait: 200 * time.Millisecond, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	tx, err := b.store.DB.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(t.Context(), `SELECT pg_advisory_xact_lock(hashtext('loom_log_books'))`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Reset(t.Context()); !errors.Is(err, loom.ErrResetBusy) {
		t.Errorf("a reset beside a transaction that does not end: %v", err)
	}
	if got := b.everything(); got != before {
		t.Errorf("a reset that gave up left\n%s\nof\n%s", got, before)
	}
}

// testLifeResetNoLedger: a service without a ledger sends what it sent before.
func testLifeResetNoLedger(t *testing.T, store e2e.ResourceStore) {
	pool, sent := tracedPool(t, store)
	c, err := loom.New(loom.Config{DB: pool, Registry: &loom.Registry{Service: "books"}, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	sent.take()
	tables, err := c.Reset(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	more := 0
	for _, line := range sent.take() {
		if strings.Contains(line, "DELETE FROM ") && !strings.Contains(line, "loom_resource") {
			more++
		} else if !slices.ContainsFunc([]string{"begin", "commit", "to_regclass('loom_entities')", "LOCK TABLE loom_entities", "FROM pg_tables", "loom_resource", "loom_page_scopes", "loom_page_keys"},
			func(known string) bool { return strings.Contains(line, known) }) {
			t.Errorf("a reset without a ledger also sent %s", line)
		}
	}
	if more == 0 || more > len(tables) {
		t.Errorf("it sent %d deletes for %d tables", more, len(tables))
	}
}

func testLifeProjections(t *testing.T, b *ledgerBooks) {
	b.history()
	run, stop := context.WithCancel(t.Context())
	defer stop()
	if err := b.Start(run, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	movements := func() []string {
		return b.lines(`SELECT namespace, CAST(id AS text) FROM loom_entities WHERE entity_type='Movement' ORDER BY namespace, id`)
	}
	want := len(b.lines(`SELECT DISTINCT namespace, aggregate_id FROM loom_events WHERE type IN ('PayoutsPending','PayoutsSettled','PayoutsReturned')`))
	folded := func() bool { return len(movements()) == want }
	waitFor(t, t.Context(), "the movements", folded)
	rows, before := movements(), b.kept()
	if err := b.Rebuild(t.Context(), "movements"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, t.Context(), "the rebuilt movements", folded)
	if b.lite == nil {
		if err := b.RebuildOnline(t.Context(), "movements", nil); err != nil {
			t.Fatal(err)
		}
	}
	if got := movements(); !slices.Equal(got, rows) {
		t.Errorf("the projection had %q, and has %q", rows, got)
	}
	if got := b.kept(); !slices.Equal(got, before) {
		t.Error("a rebuild of a projection changed the ledger")
	}
	for _, ledger := range []string{"Payouts", "Credits"} {
		if err := b.Rebuild(t.Context(), ledger); err == nil || !strings.Contains(err.Error(), "loom ledger rebuild") {
			t.Errorf("a projection rebuild of ledger %s: %v", ledger, err)
		}
	}
	b.proven()
}

// later is a client on whose clock years have passed, with an aggregate that is archived and has snapshots.
func (b *ledgerBooks) later() *loom.Client {
	b.t.Helper()
	reg := books.NewRegistry()
	for _, a := range reg.Aggregates {
		a.ArchiveDays, a.SnapshotEvery = 1, 1
	}
	return b.onClock(faultschedule.NewClock(time.Now().Add(3*365*24*time.Hour)), reg)
}

// wantLedgerRefusal checks that something which works on aggregates says plainly that it does not do ledgers.
func wantLedgerRefusal(t *testing.T, what string, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "Payouts is a ledger") {
		t.Errorf("%s of a ledger: got %v, want that Payouts is a ledger", what, err)
	}
}

func testLifeRetention(t *testing.T, b *ledgerBooks) {
	h := b.history()
	paid := uuid.New()
	b.must(approve(paid, h.org, h.payee, 9))
	before, log := b.kept(), b.lines(`SELECT global_seq, type, data, archive_state FROM loom_events WHERE aggregate_type<>'Payment' ORDER BY global_seq`)
	c := b.later()
	if n, err := c.ArchiveEvents(t.Context(), "Payment"); err != nil || n != 1 {
		t.Fatalf("archived %d payments, %v", n, err)
	}
	_, err := c.ArchiveEvents(t.Context(), "Payouts")
	wantLedgerRefusal(t, "archiving", err)
	_, err = c.PreviewArchive(t.Context(), "Payouts", "eu", loom.ArchivePolicy{Age: time.Hour})
	wantLedgerRefusal(t, "the preview", err)
	_, err = c.RestoreStream(t.Context(), "Payouts", "eu", h.waits)
	wantLedgerRefusal(t, "restoring", err)
	shown, err := c.PreviewRetention(t.Context())
	if err != nil || slices.ContainsFunc(shown, func(p loom.RetentionPreview) bool { return p.Aggregate != "Payment" }) {
		t.Errorf("retention shows %+v, %v", shown, err)
	}
	if n, err := c.RestoreStream(t.Context(), "Payment", "eu", paid); err != nil || n != 1 {
		t.Errorf("restored %d, %v", n, err)
	}
	if got := b.lines(`SELECT global_seq, type, data, archive_state FROM loom_events WHERE aggregate_type<>'Payment' ORDER BY global_seq`); !slices.Equal(got, log) {
		t.Errorf("retention changed the steps to %q", got)
	}
	if got := b.kept(); !slices.Equal(got, before) {
		t.Error("retention changed the ledger")
	}
	// a transfer goes on however old it is
	if err := c.Dispatch(t.Context(), settle(h.waits)); err != nil {
		t.Error(err)
	}
	b.proven()
}

func testLifeSnapshots(t *testing.T, b *ledgerBooks) {
	h := b.history()
	b.must(approve(uuid.New(), h.org, h.payee, 9))
	before := b.kept()
	c := b.later()
	_, err := c.BackfillSnapshots(t.Context(), loom.SnapshotBackfillOptions{Aggregate: "Payouts", Apply: true})
	wantLedgerRefusal(t, "a snapshot", err)
	report, err := c.BackfillSnapshots(t.Context(), loom.SnapshotBackfillOptions{Apply: true})
	if err != nil || len(report.Aggregates) != 1 || report.Aggregates[0].Aggregate != "Payment" || report.Aggregates[0].Saved != 1 {
		t.Errorf("the backfill of all: %+v, %v", report, err)
	}
	// a transfer is read from its steps, and no step of it leaves a snapshot
	if err := c.Dispatch(t.Context(), settle(h.waits)); err != nil {
		t.Fatal(err)
	}
	if got := b.lines(`SELECT DISTINCT aggregate_type FROM loom_snapshots`); !slices.Equal(got, []string{"Payment"}) {
		t.Errorf("there are snapshots of %q", got)
	}
	if got := b.kept(); len(got) != len(before)+2-1 { // two entries, and no longer pending
		t.Errorf("a settle left %d rows of %d", len(got), len(before))
	}
	b.proven()
}

func testLifeShred(t *testing.T, b *ledgerBooks) {
	h := b.history()
	before := b.kept()
	log := b.lines(`SELECT global_seq, type, data FROM loom_events ORDER BY global_seq`)
	// a transfer, and the ids of accounts: a step holds ids and never what a key has sealed
	for _, id := range []uuid.UUID{h.waits, h.came, h.org, h.payee, h.worker} {
		if err := b.Shred(t.Context(), "eu", id); err != nil {
			t.Fatal(err)
		}
	}
	if got := b.lines(`SELECT global_seq, type, data FROM loom_events ORDER BY global_seq`); !slices.Equal(got, log) {
		t.Error("a shred changed the steps")
	}
	if got := b.kept(); !slices.Equal(got, before) {
		t.Error("a shred changed the ledger")
	}
	if transfer, err := b.Transfer(t.Context(), "Payouts", "eu", h.waits); err != nil || transfer == nil || transfer.Amount != 100 || transfer.From.ID != h.org {
		t.Errorf("after a shred the transfer is %+v, %v", transfer, err)
	}
	b.must(settle(h.waits))
	b.proven()
}

func testLifeExport(t *testing.T, b *ledgerBooks) {
	h := b.history()
	const large = 9007199254740993 // the first whole number that a float does not have
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	before := b.kept()
	var file bytes.Buffer
	if _, err := b.ExportEvents(t.Context(), &file, loom.ExportOptions{Signer: loom.Ed25519Signer("k", private)}); err != nil {
		t.Fatal(err)
	}
	// the balances follow from the export alone
	balances := map[string]int64{}
	steps := 0
	_, err = loom.VerifyExport(&file, loom.Ed25519Verifier(public), func(e loom.ExportedEvent) error {
		var step struct {
			From, To string
			FromID   uuid.UUID `json:"from_id"`
			ToID     uuid.UUID `json:"to_id"`
			Unit     string
			Amount   int64
		}
		if err := json.Unmarshal(e.Data, &step); err != nil {
			return err
		}
		steps++
		by := step.Amount
		switch {
		case e.Version == 1:
		case strings.HasSuffix(e.Type, "Settled"):
			by = 0
		default:
			by = -by
		}
		balances[fmt.Sprint(e.Namespace, " ", e.AggregateType, " ", step.From, " ", step.FromID, " ", step.Unit)] -= by
		balances[fmt.Sprint(e.Namespace, " ", e.AggregateType, " ", step.To, " ", step.ToID, " ", step.Unit)] += by
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for account, balance := range balances {
		got = append(got, fmt.Sprint(account, " ", balance))
	}
	want := b.lines(`SELECT namespace, ledger, account, CAST(account_id AS text), unit, balance FROM loom_ledger_balances`)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) || steps < 15 {
		t.Errorf("by the %d exported steps the balances are\n%s\nand the store has\n%s", steps, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if customer := balances[fmt.Sprint("eu Credits customer ", h.customer, " credit")]; customer != large-30 {
		t.Errorf("the export gives the customer %d", customer)
	}
	if after := b.kept(); !slices.Equal(before, after) {
		t.Error("an export changed the ledger")
	}
}

// testLifeReplayProcess: a process gets the events again. What it posts has the same id, so it is
// posted once.
func testLifeReplayProcess(t *testing.T, b *ledgerBooks) {
	reg := books.NewRegistry()
	customer := uuid.New()
	reg.Processes = append(reg.Processes, &loom.ReactorDef{Name: "reward", Events: []string{"PaymentPaid", "PayoutsSettled"}, React: func(_ context.Context, evt *loom.Event) ([]loom.Command, error) {
		cmd := purchase(customer, 5)
		cmd.TransferID = uuid.NewSHA1(evt.AggregateID, []byte(evt.Type))
		return []loom.Command{cmd}, nil
	}})
	c := booksClient(t, b.store, 0, reg)
	first := pay(uuid.New(), uuid.New(), 7)
	b.must(&booksgen.MarkPaid{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: uuid.New()}}, first, settle(first.TransferID))
	var before []string
	for pass := range 3 {
		res, err := c.ReplayProcess(t.Context(), "reward", loom.ReplayOptions{})
		if err != nil || res.Events != 2 || res.Reacted != 2 || res.Parked != 0 {
			t.Fatalf("replay %d: %+v, %v", pass, res, err)
		}
		if got := b.counters(booksgen.CreditsCustomer(customer)); got != "10 10 0 0" {
			t.Errorf("after replay %d the customer has %s", pass, got)
		}
		if after := b.kept(); pass > 0 && !slices.Equal(before, after) {
			t.Errorf("replay %d changed the ledger", pass)
		} else {
			before = after
		}
	}
	b.proven()
}

func testLifeHistory(t *testing.T, b *ledgerBooks) {
	h := b.history()
	head, err := b.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_, err = b.InspectHistory(t.Context(), loom.HistoryRequest{Namespace: "eu", Aggregate: "Payouts", ID: h.waits, Sequence: head})
	wantLedgerRefusal(t, "history", err)
	b.must(settle(h.waits))
	then, err := b.BalanceAt(t.Context(), loom.BalanceQuery{Namespace: "eu", Account: booksgen.PayoutsPayee(h.payee), Unit: "USD", At: time.Now().Add(time.Hour), RecordedBy: &head})
	if err != nil || then.PendingIn != 100 {
		t.Errorf("as known before the settle: %+v, %v", then, err)
	}
	// A projection may read the steps of a ledger. Each step has the next version, so one that is not in the log is missed.
	of := loom.HistoryRequest{Namespace: "eu", Projection: "movements", ID: h.waits, Sequence: head + 1}
	if row, err := b.InspectHistory(t.Context(), of); err != nil || len(row.State) == 0 {
		t.Fatalf("the history of a projection of transfers: %+v, %v", row, err)
	}
	b.exec(`DELETE FROM loom_events WHERE type='PayoutsPending' AND aggregate_id='` + h.waits.String() + `'`)
	if row, err := b.InspectHistory(t.Context(), of); err == nil || !strings.Contains(err.Error(), "incomplete projection input history") {
		t.Errorf("with a step missing the history is %+v, %v", row, err)
	}
}

func testLifeFork(t *testing.T, b *ledgerBooks) {
	h := b.history()
	payment := uuid.New()
	b.must(approve(payment, h.org, h.payee, 9))
	before := b.kept()
	_, err := b.ForkStream(t.Context(), loom.ForkOptions{Aggregate: "Payouts", Namespace: "eu", ID: h.waits, ToNamespace: "trial"})
	wantLedgerRefusal(t, "a fork", err)
	// a fork of a payment copies its events, and runs no policy: no money moves in the copy
	res, err := b.ForkStream(t.Context(), loom.ForkOptions{Aggregate: "Payment", Namespace: "eu", ID: payment, ToNamespace: "trial"})
	if err != nil || res.Events != 1 {
		t.Fatalf("the fork: %+v, %v", res, err)
	}
	if got := b.kept(); !slices.Equal(got, before) {
		t.Error("a fork changed the ledger")
	}
	// what the fork does from there on it posts in its own namespace, where nobody has anything
	b.must(&booksgen.PostPay{Namespace: "trial", TransferID: payment, Org: booksgen.PayoutsOrg(h.org), Payee: booksgen.PayoutsPayee(h.payee), Amount: 9, Unit: "USD", PaymentID: payment})
	if got, err := b.Balance(t.Context(), "trial", booksgen.PayoutsPayee(h.payee), "USD"); err != nil || got.Balance != 9 {
		t.Errorf("in the fork's namespace the payee has %+v, %v", got, err)
	}
	b.proven()
}

func testLifeCapture(t *testing.T, b *ledgerBooks) {
	h := b.history()
	payment := uuid.New()
	b.must(approve(payment, h.org, h.payee, 9))
	if _, err := b.Plan(t.Context(), settle(h.waits), time.Hour); err != nil {
		t.Fatal(err)
	}
	before := b.kept()
	_, err := b.CaptureFixture(t.Context(), loom.CaptureOptions{Aggregate: "Payouts", Namespace: "eu", ID: h.waits})
	wantLedgerRefusal(t, "a capture", err)
	f, err := b.CaptureFixture(t.Context(), loom.CaptureOptions{Aggregate: "Payment", Namespace: "eu", ID: payment})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(f.Tables["loom_events"]); n != 1 {
		t.Errorf("the fixture has %d events, also of the ledger", n)
	}
	if n := len(f.Tables["loom_plans"]); n != 0 {
		t.Errorf("the fixture has %d plans of the ledger", n)
	}
	named := map[string]bool{}
	for _, o := range loom.FixtureOmissions() {
		named[o.Table] = o.Column == ""
	}
	catalog := `SELECT tablename::text FROM pg_tables WHERE schemaname=current_schema() AND tablename LIKE 'loom_ledger%'`
	if b.lite != nil {
		catalog = `SELECT name FROM sqlite_schema WHERE type='table' AND name LIKE 'loom_ledger%'`
	}
	tables := b.lines(catalog)
	for _, table := range tables {
		if _, held := f.Tables[table]; held || !named[table] {
			t.Errorf("%s is in the fixture (%t), or FixtureOmissions does not name it", table, held)
		}
	}
	if len(tables) != 10 {
		t.Errorf("a ledger has the tables %q", tables)
	}
	if got := b.kept(); !slices.Equal(got, before) {
		t.Error("a capture changed the ledger")
	}
}

// testLifeReplayInstance: a replay begins with a ledger that has nothing, also in a store that is migrated already.
func testLifeReplayInstance(t *testing.T, b *ledgerBooks) {
	org, payee, payment := uuid.New(), uuid.New(), uuid.New()
	b.must(approve(payment, org, payee, 9))
	f, err := b.CaptureFixture(t.Context(), loom.CaptureOptions{Aggregate: "Payment", Namespace: "eu", ID: payment})
	if err != nil {
		t.Fatal(err)
	}
	empty := b.store.Another(t)
	fresh := openBooksWith(t, empty, ledgerClient(t, empty, 0, nil))
	r, err := loomtest.OpenReplay(t.Context(), loom.Config{DB: empty.DB, SQLitePath: empty.SQLitePath, Registry: books.NewRegistry(), Logger: slog.New(slog.DiscardHandler)}, f)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	if err := r.Run(t.Context(), time.Minute); err != nil {
		t.Fatal(err)
	}
	if rec, err := r.Record(t.Context()); err != nil || len(rec.Failures) > 0 {
		t.Errorf("the replay: %+v, %v", rec, err)
	}
	if got := fresh.kept(); len(got) > 0 {
		t.Errorf("the replay begins with %q", got)
	}
	if err := r.Client.Dispatch(t.Context(), pay(org, payee, 9)); err != nil {
		t.Error(err)
	}
	fresh.proven()
	if _, err := loomtest.OpenReplay(t.Context(), loom.Config{DB: empty.DB, SQLitePath: empty.SQLitePath, Registry: books.NewRegistry(), Logger: slog.New(slog.DiscardHandler)}, f); err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Errorf("a replay into a store with transfers: %v", err)
	}
}

// lookingBooks is a build whose policies read the balance of an account at each step, and note it.
func (b *ledgerBooks) lookingBooks(account loom.AccountRef, unit string) (*loom.Client, func() []string) {
	b.t.Helper()
	reg := timedBooks()
	var saw []string
	reg.Policies = append(reg.Policies, &loom.ReactorDef{Name: "look", Events: []string{"PayoutsPending", "PayoutsSettled", "PayoutsReturned", "PayoutsFailed"}, React: func(ctx context.Context, evt *loom.Event) ([]loom.Command, error) {
		got, err := loom.Balance(ctx, evt.Namespace, account, unit)
		if err != nil {
			return nil, err
		}
		transfer, err := loom.Transfer(ctx, "Payouts", evt.Namespace, evt.AggregateID)
		if err != nil {
			return nil, err
		}
		saw = append(saw, fmt.Sprint(evt.Type, " ", transfer.State, ": ", balanceLine(got)))
		return nil, nil
	}})
	return booksClient(b.t, b.store, 0, reg), func() []string { was := saw; saw = nil; return was }
}

// testLifePlan: a plan of each command of a ledger shows its policies the balances that it worked out, and
// leaves nothing: no step, entry, balance, total, timer or waiting transfer.
func testLifePlan(t *testing.T, b *ledgerBooks) {
	org, payee := uuid.New(), uuid.New()
	c, saw := b.lookingBooks(booksgen.PayoutsPayee(payee), "USD")
	all := func() []string {
		return append(append(b.kept(), b.everything()), b.lines(`SELECT key, command_type FROM loom_timers ORDER BY key`)...)
	}
	cmd := pay(org, payee, 100)
	for _, step := range []struct {
		cmd  loom.Command
		want string
	}{
		{cmd, "PayoutsPending pending: 0 100 100 0"},
		{settle(cmd.TransferID), "PayoutsSettled settled: 100 100 0 0"},
		{giveBack(cmd.TransferID, 40), "PayoutsReturned settled: 60 60 0 0"},
	} {
		before := all()
		plan, err := c.Plan(t.Context(), step.cmd, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if got := saw(); !slices.Equal(got, []string{step.want}) {
			t.Errorf("a policy of the planned %s saw %q, want %q", step.cmd.LoomCommand(), got, step.want)
		}
		if after := all(); !slices.Equal(before, after) {
			t.Errorf("a plan of %s left\n%s\nand there was\n%s", step.cmd.LoomCommand(), strings.Join(after, "\n"), strings.Join(before, "\n"))
		}
		if err := c.RunPlan(t.Context(), "eu", plan.ID); err != nil {
			t.Fatal(err)
		}
		if got := saw(); !slices.Equal(got, []string{step.want}) {
			t.Errorf("a policy of %s saw %q, want %q", step.cmd.LoomCommand(), got, step.want)
		}
	}
	before := all()
	bonus := &booksgen.PostBonus{Namespace: "eu", TransferID: uuid.New(), Employer: booksgen.WagesEmployer(org), Worker: booksgen.WagesWorker(payee), Amount: 5, Unit: "USD"}
	if _, err := c.Plan(t.Context(), bonus, time.Hour); err != nil {
		t.Fatal(err)
	}
	if after := all(); !slices.Equal(before, after) {
		t.Errorf("a plan of a transfer with totals left\n%s\nand there was\n%s", strings.Join(after, "\n"), strings.Join(before, "\n"))
	}
	b.proven()
}

// testLifePlanLock: a plan is made while another transaction has the log lock, and asks for none.
func testLifePlanLock(t *testing.T, b *ledgerBooks) {
	waits := pay(uuid.New(), uuid.New(), 5)
	b.must(waits)
	tx, err := b.store.DB.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(t.Context(), `SELECT pg_advisory_xact_lock(hashtext('loom_log_books'))`); err != nil {
		t.Fatal(err)
	}
	pool, sent := tracedPool(t, b.store)
	c, err := loom.New(loom.Config{DB: pool, Registry: books.NewRegistry(), Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	ctx, cancel := context.WithTimeout(t.Context(), waitLimit)
	defer cancel()
	for _, cmd := range []loom.Command{pay(uuid.New(), uuid.New(), 5), purchase(uuid.New(), 5), settle(waits.TransferID), fail(waits.TransferID)} {
		if _, err := c.Plan(ctx, cmd, time.Hour); err != nil {
			t.Errorf("a plan of %s beside the log lock: %v", cmd.LoomCommand(), err)
		}
	}
	if locks := slices.DeleteFunc(sent.take(), func(line string) bool { return !strings.Contains(line, "advisory") }); len(locks) > 0 {
		t.Errorf("the plans asked for %q", locks)
	}
	b.proven()
}
