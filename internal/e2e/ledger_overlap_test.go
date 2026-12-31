package e2e_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// The releases of the books service: before it had ledgers, with them, and a later one with the same ledgers.
const (
	beforeLedgers = 7
	withLedgers   = 8
	afterThat     = 9
)

// bareBooks is the release of the books service from before it had ledgers.
func bareBooks(t *testing.T, store e2e.ResourceStore) *loom.Client {
	t.Helper()
	return bareBooksAs(t, store, beforeLedgers)
}

func bareBooksAs(t *testing.T, store e2e.ResourceStore, release int64) *loom.Client {
	t.Helper()
	reg := books.NewRegistry()
	reg.Events = slices.DeleteFunc(reg.Events, func(e *loom.EventDef) bool { return !strings.HasPrefix(e.Name, "Payment") })
	reg.Ledgers, reg.Policies, reg.Processes, reg.Projections = nil, nil, nil, nil
	return booksClient(t, store, release, reg)
}

// startsOn starts a build, which goes on until the test ends or it is closed.
func startsOn(t *testing.T, c *loom.Client) error {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(stop)
	return c.Start(ctx, 20*time.Millisecond)
}

func closes(t *testing.T, c *loom.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := c.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestLedgerOverlap: ledgers are added while the release without them is at work, it can come back until the first transfer, and after that the
// numbers of the releases decide which build starts. The older release is this Loom with a schema that has no ledger, and the statement with which
// v0.223.0 looks at the floors. docs/measurements/ledger.md has the same with v0.223.0 itself.
func TestLedgerOverlap(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		run := func(name string, test func(*testing.T, e2e.ResourceStore)) {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				test(t, store.Own(t))
			})
		}
		run("migrate beside the release before", testOverlapMigrate)
		run("the floor", testOverlapFloor)
		run("back to a release with the ledger", testOverlapBack)
	})
}

// TestLedgerBuildsThatStart: which builds start after the first transfer, by who has a release number.
func TestLedgerBuildsThatStart(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// Who posts the first transfer, who then writes the first settlement, and the oldest numbered release that starts after both. This is the table in ADR 0013.
		for name, tc := range map[string]struct{ posts, settles, oldest int64 }{
			"8 posts and settles":                      {8, 8, 8},
			"8 posts and a later one settles":          {8, 9, 8},
			"8 posts and one without a number settles": {8, 0, 8},
			"9 posts and 8, still at work, settles":    {9, 8, 9},
			"nobody has a number":                      {0, 0, 0},
			"8 settles after one without a number":     {0, 8, 8},
			"9 settles after one without a number":     {0, 9, 9},
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				testBuildsThatStart(t, store.Own(t), tc.posts, tc.settles, tc.oldest)
			})
		}
	})
}

// testBuildsThatStart: a build starts if it states no release, or one that is not lower than the oldest. Whether it has the ledger does not count.
func testBuildsThatStart(t *testing.T, store e2e.ResourceStore, posts, settles, oldest int64) {
	writers := map[int64]*ledgerBooks{posts: openBooksWith(t, store, ledgerClient(t, store, posts, nil))}
	if posts != settles { // it is there before the first transfer, as in a rollout
		writers[settles] = openBooksWith(t, store, ledgerClient(t, store, settles, nil))
	}
	starts := func(when string, oldest int64) {
		t.Helper()
		for _, release := range []int64{beforeLedgers, withLedgers, afterThat, 0} {
			for ledger, c := range map[string]*loom.Client{"with": ledgerClient(t, store, release, nil), "without": bareBooksAs(t, store, release)} {
				err := startsOn(t, c)
				var floor *loom.FloorError
				if want := release == 0 || release >= oldest; want && err != nil || !want && (!errors.As(err, &floor) || floor.Floor != oldest) {
					t.Errorf("%s, release %d %s the ledger: %v, want that it starts: %t, from %d on", when, release, ledger, err, want, oldest)
				}
				closes(t, c)
			}
		}
	}
	cmd := pay(uuid.New(), uuid.New(), 5)
	writers[posts].must(cmd)
	starts("after the first transfer", posts)
	writers[settles].must(settle(cmd.TransferID))
	starts("after the first settlement", oldest)
}

func testOverlapMigrate(t *testing.T, store e2e.ResourceStore) {
	ctx := t.Context()
	old := bareBooks(t, store)
	if err := old.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := startsOn(t, old); err != nil {
		t.Fatal(err)
	}
	var did atomic.Int64
	var wg sync.WaitGroup
	done := make(chan struct{})
	for range 3 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				payment := uuid.New()
				err := old.Dispatch(ctx, approve(payment, uuid.New(), uuid.New(), 30))
				for deadlocked(err) { // as for any migration (TestMigrateBesideABusyService)
					err = old.Dispatch(ctx, approve(payment, uuid.New(), uuid.New(), 30))
				}
				if err != nil {
					t.Errorf("the release before, beside the migration: %v", err)
					return
				}
				did.Add(1)
			}
		})
	}
	next := ledgerClient(t, store, withLedgers, nil)
	for i := range 3 {
		before := did.Load()
		waitFor(t, ctx, "the release before to be at work", func() bool { return t.Failed() || did.Load() > before })
		if err := next.Migrate(ctx); err != nil {
			t.Errorf("Migrate %d beside the release before: %v", i+1, err)
		}
	}
	before := did.Load()
	waitFor(t, ctx, "the release before to go on after the migration", func() bool { return t.Failed() || did.Load() > before })
	close(done)
	wg.Wait()

	// Both are at work, and the new one leaves again without a transfer.
	if err := startsOn(t, next); err != nil {
		t.Fatal(err)
	}
	paid := uuid.New()
	mark := &booksgen.MarkPaid{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: paid}}
	if err := errors.Join(old.Dispatch(ctx, mark), next.Dispatch(ctx, mark), old.Dispatch(ctx, mark)); err != nil {
		t.Errorf("the two beside each other: %v", err)
	}
	closes(t, old)
	closes(t, next)
	back := bareBooks(t, store)
	if err := errors.Join(back.Migrate(ctx), startsOn(t, back), back.Dispatch(ctx, mark)); err != nil {
		t.Errorf("back before the first transfer: %v", err)
	}
	if _, version, err := back.Load(ctx, "Payment", "eu", paid); err != nil || version != 4 {
		t.Errorf("the payment that both wrote is at %d, %v, want 4", version, err)
	}
	if n, err := back.EventFloors(ctx); err != nil || len(n) != 2 {
		t.Errorf("the floors are %+v, %v, want those of the two events of a payment", n, err)
	}
}

// v0223Floor is what checkFloor of v0.223.0 asks: the event that stops the release, or nothing.
func (b *ledgerBooks) v0223Floor(release string) string {
	b.t.Helper()
	return strings.Join(b.lines(`SELECT event_type, release FROM loom_event_floors
		WHERE service='books' AND release > `+release+` ORDER BY release DESC, event_type LIMIT 1`), "")
}

func testOverlapFloor(t *testing.T, store e2e.ResourceStore) {
	ctx := t.Context()
	old := bareBooks(t, store)
	if err := old.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	b := openBooksWith(t, store, ledgerClient(t, store, withLedgers, nil))
	starts := func(what string) {
		t.Helper()
		before := bareBooks(t, store)
		if err := startsOn(t, before); err != nil {
			t.Errorf("%s: the release before does not start: %v", what, err)
		}
		closes(t, before) // it has connections of the pool that the others need
		if got := b.v0223Floor("7"); got != "" {
			t.Errorf("%s: v0.223.0 is stopped by %q", what, got)
		}
	}
	starts("after the migration")
	first := pay(uuid.New(), uuid.New(), 5)
	first.Amount = 0
	b.refused("above zero", first)
	starts("after a transfer that was refused")
	first.Amount = 5
	if _, err := b.Plan(ctx, first, 0); err != nil {
		t.Fatal(err)
	}
	starts("after a transfer that was only planned")
	b.must(first)

	err := startsOn(t, bareBooks(t, store))
	var floor *loom.FloorError
	if !errors.As(err, &floor) || floor.Release != beforeLedgers || floor.Floor != withLedgers || floor.EventType != "PayoutsPending" {
		t.Fatalf("after the first transfer the release before starts with %v, want a FloorError for PayoutsPending", err)
	}
	for _, says := range []string{"PayoutsPending", "release 7 cannot start", "Start release 8 or newer"} {
		if !strings.Contains(err.Error(), says) {
			t.Errorf("the error does not say %q: %v", says, err)
		}
	}
	if got := b.v0223Floor("7"); got != "PayoutsPending 8" {
		t.Errorf("v0.223.0 is stopped by %q", got)
	}

	// Only the numbers are compared (CHANGELOG.md, "Which build starts after the first transfer").
	for _, release := range []int64{afterThat, 0} {
		without := bareBooksAs(t, store, release)
		if err := startsOn(t, without); err != nil {
			t.Errorf("release %d without the ledger does not start: %v", release, err)
		}
		closes(t, without)
		// Migrate does look at what is in the log.
		if err := bareBooksAs(t, store, release).Migrate(ctx); err == nil || !strings.Contains(err.Error(), "does not declare: PayoutsPending") {
			t.Errorf("Migrate of release %d without the ledger says %v", release, err)
		}
	}
}

// testOverlapBack: a later release may take the first step of a kind, such as the first return. The release before it has the same ledger and knows that step.
func testOverlapBack(t *testing.T, store e2e.ResourceStore) {
	ctx := t.Context()
	old := bareBooks(t, store) // which has written both events of a payment
	mark := &booksgen.MarkPaid{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: uuid.New()}}
	if err := errors.Join(old.Migrate(ctx), old.Dispatch(ctx, approve(mark.AggregateID, uuid.New(), uuid.New(), 30), mark)); err != nil {
		t.Fatal(err)
	}
	b := openBooksWith(t, store, ledgerClient(t, store, withLedgers, nil))
	cmds := []*booksgen.PostPay{pay(uuid.New(), uuid.New(), 5), pay(uuid.New(), uuid.New(), 5), pay(uuid.New(), uuid.New(), 5)}
	b.must(cmds[0], cmds[1], cmds[2])

	later := ledgerClient(t, store, afterThat, nil)
	if err := errors.Join(later.Migrate(ctx), startsOn(t, later)); err != nil {
		t.Fatal(err)
	}
	if err := later.Dispatch(ctx, settle(cmds[0].TransferID), fail(cmds[1].TransferID), giveBack(cmds[0].TransferID, 2)); err != nil {
		t.Fatal(err)
	}
	closes(t, later)

	again := ledgerClient(t, store, withLedgers, nil)
	if err := errors.Join(again.Migrate(ctx), startsOn(t, again)); err != nil {
		t.Fatalf("the release before it has the ledger, and does not start: %v", err)
	}
	if err := again.Dispatch(ctx, settle(cmds[2].TransferID), giveBack(cmds[0].TransferID, 3)); err != nil {
		t.Errorf("the release before goes on with the transfers of the later one: %v", err)
	}
	if _, err := again.VerifyLedgers(ctx, nil); err != nil {
		t.Error(err)
	}
	b.sound()

	var floor *loom.FloorError
	if err := startsOn(t, bareBooks(t, store)); !errors.As(err, &floor) || floor.Floor != withLedgers || !strings.HasPrefix(floor.EventType, "Payouts") {
		t.Errorf("the release without a ledger starts with %v", err)
	}

	// Another ledger that the later release is the first to post to. The release before has it too, but nothing in the store says so.
	if err := ledgerClient(t, store, afterThat, nil).Dispatch(ctx, purchase(uuid.New(), 5)); err != nil {
		t.Fatal(err)
	}
	if err := startsOn(t, ledgerClient(t, store, withLedgers, nil)); !errors.As(err, &floor) || floor.Floor != afterThat || floor.EventType != "CreditsSettled" {
		t.Errorf("with the first transfer of a ledger by the later release, the one before starts with %v", err)
	}
	b.exec(`UPDATE loom_event_floors SET release=8 WHERE service='books' AND event_type LIKE 'Credits%'`)
	if err := startsOn(t, ledgerClient(t, store, withLedgers, nil)); err != nil {
		t.Errorf("with the number of the release before in the floors of the ledger, that one does not start: %v", err)
	}
}
