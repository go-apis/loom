package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/credits"
	creditsgen "github.com/go-apis/loom/internal/e2e/credits/loomgen"
	"github.com/go-apis/loom/internal/faultschedule"
)

// creditsBefore is the service from before it declared a ledger.
func creditsBefore() *loom.Registry {
	reg := credits.NewRegistry()
	l := reg.Ledgers[0]
	steps := []string{l.Pending, l.Settle.Event, l.Fail.Event, l.Return.Event}
	reg.Events = slices.DeleteFunc(reg.Events, func(e *loom.EventDef) bool { return slices.Contains(steps, e.Name) })
	reg.Ledgers, reg.Policies = nil, nil
	return reg
}

// creditsBeside is its first release with the ledger, which has no minimum yet.
func creditsBeside() *loom.Registry {
	reg := credits.NewRegistry()
	for i := range reg.Ledgers[0].Accounts {
		reg.Ledgers[0].Accounts[i].Min = nil
	}
	return reg
}

// creditBooks is the credits service on a clock on which each dispatch is a day later.
type creditBooks struct {
	*ledgerBooks
	clock *faultschedule.Clock
}

func openCredits(t *testing.T, store e2e.ResourceStore, reg *loom.Registry) *creditBooks {
	t.Helper()
	b := &creditBooks{clock: faultschedule.NewClock(time.Date(2025, 11, 3, 9, 0, 0, 0, time.UTC))}
	b.ledgerBooks = openBooksWith(t, store, (&ledgerBooks{t: t, store: store}).onClock(b.clock, reg))
	return b
}

// release is the next build, whose Migrate has run.
func (b *creditBooks) release(reg *loom.Registry) {
	b.t.Helper()
	b.Client = b.onClock(b.clock, reg)
	if err := b.Migrate(b.t.Context()); err != nil {
		b.t.Fatal(err)
	}
}

func (b *creditBooks) day(cmds ...loom.Command) {
	b.t.Helper()
	b.pass(b.clock, 24*time.Hour)
	b.must(cmds...)
}

func (b *creditBooks) differ(when string, want ...credits.Difference) {
	b.t.Helper()
	got, err := credits.Differences(b.t.Context(), b.Client, "eu")
	if err != nil {
		b.t.Fatal(err)
	}
	order := func(x, y credits.Difference) int { return slices.Compare(x.Customer[:], y.Customer[:]) }
	slices.SortFunc(got, order)
	slices.SortFunc(want, order)
	if !slices.Equal(got, want) {
		b.t.Errorf("%s: %+v differ, want %+v", when, got, want)
	}
}

// posted counts the transfers.
func (b *creditBooks) posted() string {
	b.t.Helper()
	return b.lines(`SELECT COUNT(*) FROM loom_events WHERE type='CreditsSettled'`)[0]
}

// told checks that every event which moved credits has its transfer, with its date and amount, and that
// the ledger says of each day what the account said then.
func (b *creditBooks) told() {
	b.t.Helper()
	ctx := b.t.Context()
	log, err := b.QueryLog(ctx, loom.LogQuery{AggregateType: "Customer", Ascending: true, Limit: 1000})
	if err != nil {
		b.t.Fatal(err)
	}
	type day struct {
		customer string
		at       time.Time
	}
	then := map[day]int64{} // after the last event of a moment
	moving := 0
	for _, e := range log {
		var said struct{ Moved, Balance int64 }
		if err := json.Unmarshal(e.Data, &said); err != nil {
			b.t.Fatal(err)
		}
		if said.Moved != 0 {
			moving++
		}
		then[day{e.AggregateID, e.At.UTC()}] = said.Balance
	}
	for d, want := range then {
		got, err := b.BalanceAt(ctx, loom.BalanceQuery{Namespace: "eu", Account: creditsgen.CreditsCustomer(uuid.MustParse(d.customer)), At: d.at})
		if err != nil {
			b.t.Fatal(err)
		}
		if got.Balance != want {
			b.t.Errorf("on %s the ledger has %d for %s, and the account had %d", d.at, got.Balance, d.customer, want)
		}
	}
	if got := b.lines(`SELECT COUNT(*) FROM loom_events WHERE type='CreditsSettled'`); len(got) != 1 || got[0] != jsonText(moving) {
		b.t.Errorf("%v transfers for %d events that moved credits", got, moving)
	}
}

func jsonText(v any) string { raw, _ := json.Marshal(v); return string(raw) }

func grant(to uuid.UUID, amount int64) *creditsgen.Grant {
	return &creditsgen.Grant{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: to}, EntryId: uuid.New(), Amount: amount}
}

func spend(from uuid.UUID, price int64) *creditsgen.Spend {
	return &creditsgen.Spend{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: from}, EntryId: uuid.New(), Price: price}
}

func correct(of uuid.UUID, amount int64) *creditsgen.Correct {
	return &creditsgen.Correct{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: of}, EntryId: uuid.New(), Amount: amount}
}

func clawBack(g *creditsgen.Grant, amount int64) *creditsgen.ClawBack {
	return &creditsgen.ClawBack{CommandBase: g.CommandBase, EntryId: uuid.New(), GrantId: g.EntryId, Amount: amount}
}

// testExampleCredits: a service that keeps balances in an aggregate gets a ledger beside it, in the
// order of docs/notes/ledgers.md: post what happens now, bring in the history, compare, declare the minimum.
func testExampleCredits(t *testing.T, store e2e.ResourceStore) {
	b := openCredits(t, store, creditsBefore())
	ctx := t.Context()
	ann, bob, carl := uuid.New(), uuid.New(), uuid.New()
	annHas, bobHas := creditsgen.CreditsCustomer(ann), creditsgen.CreditsCustomer(bob)

	// the history, by a build without a ledger
	first, second := grant(ann, 100), grant(bob, 50)
	b.day(first)
	b.day(spend(ann, 30))
	b.day(spend(ann, 0)) // free: an event that moves nothing
	b.day(second)
	b.day(clawBack(second, 80)) // 50 are left, and 50 are taken
	b.day(clawBack(second, 80)) // nothing is left
	b.day(correct(ann, -5))
	b.day(grant(ann, 20))
	b.day(grant(carl, 40))
	b.pass(b.clock, time.Hour)

	// the ledger comes beside the old balance. Without a minimum it refuses nothing, also
	// while it knows of less than was spent
	b.release(creditsBeside())
	if n := b.posted(); n != "0" {
		t.Fatalf("%s transfers after the migration alone", n)
	}
	b.day(spend(ann, 60))
	b.has("beside the old balance", annHas, "", -60, -60)
	b.day(spend(ann, 0))
	if n := b.posted(); n != "1" {
		t.Fatalf("%s transfers, want one: a free one posts nothing", n)
	}

	// two clawbacks in one dispatch: the account has 65, and the second one gets what the first
	// has left. The ledger has what was really taken, and which grant it is from
	third := grant(ann, 40)
	b.day(third)
	b.day(clawBack(third, 40), clawBack(first, 40))
	taken := b.lines(`SELECT amount FROM (SELECT global_seq, -balance AS amount FROM loom_ledger_entries WHERE transfer='Clawback' AND account='customer') c ORDER BY global_seq`)
	if !slices.Equal(taken, []string{"40", "25"}) {
		t.Errorf("the clawbacks took %v, want 40 and 25", taken)
	}
	st, err := b.Statement(ctx, loom.StatementQuery{Namespace: "eu", Account: annHas, Limit: 100})
	if err != nil || len(st) != 4 {
		t.Fatalf("the statement is %+v, %v, want the spending, the grant and two clawbacks", st, err)
	}
	for i, from := range []*creditsgen.Grant{third, first} {
		tr, err := b.Transfer(ctx, "Credits", "eu", st[2+i].TransferID)
		if err != nil || tr == nil {
			t.Fatalf("clawback %d: %+v, %v", i, tr, err)
		}
		if g := tr.Posted.Data.(*creditsgen.CreditsSettled).GrantId; g == nil || *g != from.EntryId {
			t.Errorf("clawback %d names the grant %v, want %s", i, g, from.EntryId)
		}
	}
	b.differ("before the import", credits.Difference{Customer: ann, Account: 0, Ledger: -85}, credits.Difference{Customer: carl, Account: 40})

	// the import: one page, then somebody spends, then it is stopped
	after, err := credits.ImportHistory(ctx, b.Client, 0, 4)
	if err != nil || after == 0 {
		t.Fatalf("the first page goes to %d, %v", after, err)
	}
	b.day(spend(carl, 15))
	stopped, stop := context.WithCancel(ctx)
	stop()
	before := b.everything()
	if at, err := credits.ImportHistory(stopped, b.Client, after, 4); err == nil || at != after {
		t.Fatalf("a stopped import goes to %d, %v", at, err)
	}
	if got := b.everything(); got != before {
		t.Fatalf("a stopped import left\n%s\nwant\n%s", got, before)
	}

	// another process begins again at 0, twice at the same moment, while new customers come. All of it
	// overlaps: with the first page, with each other, and with what the policy posts
	b.release(creditsBeside())
	var all sync.WaitGroup
	for range 2 {
		all.Go(func() {
			for at := int64(0); ; {
				next, err := credits.ImportHistory(ctx, b.Client, at, 3)
				if err != nil {
					t.Errorf("the import at %d: %v", at, err)
					return
				}
				if next == at {
					return
				}
				at = next
			}
		})
	}
	for range 4 {
		all.Go(func() {
			dora := grant(uuid.New(), 30)
			for _, cmd := range []loom.Command{dora, spend(dora.AggregateID, 12), clawBack(dora, 30)} {
				if err := b.Dispatch(ctx, cmd); err != nil {
					t.Errorf("%s beside the import: %v", cmd.LoomCommand(), err)
				}
			}
		})
	}
	all.Wait()
	b.differ("after the import")
	b.told()
	b.has("after the import", annHas, "", 0, 0)
	b.has("after the import", bobHas, "", 0, 0)

	// once more finds nothing to do
	before = b.everything()
	if _, err := credits.ImportHistory(ctx, b.Client, 0, 1000); err != nil {
		t.Fatal(err)
	}
	if got := b.everything(); got != before {
		t.Errorf("another import wrote\n%s\nwant\n%s", got, before)
	}

	// the minimum is the second guard. Every account has it
	beside := b.Client
	b.release(credits.NewRegistry())
	if low, err := b.OverdrawnAccounts(ctx, loom.OverdrawnAccount{}, 10); err != nil || len(low) != 0 {
		t.Fatalf("below the minimum are %+v, %v", low, err)
	}
	fourth := grant(bob, 30)
	b.day(fourth)
	b.day(clawBack(fourth, 20), clawBack(fourth, 20)) // it takes 20 and 10, and is refused nothing
	b.has("two clawbacks with a minimum", bobHas, "", 0, 0)

	// carl has 25 in both. Then the ledger alone is changed, and a command that the account allows is
	// stopped, by the build from before the minimum too
	wrong := &creditsgen.PostCreditOut{Namespace: "eu", TransferID: uuid.New(), Customer: creditsgen.CreditsCustomer(carl), Amount: 5}
	b.day(wrong)
	b.differ("after a transfer of the ledger alone", credits.Difference{Customer: carl, Account: 25, Ledger: 20})
	all25 := spend(carl, 25)
	for name, c := range map[string]*loom.Client{"this build": b.Client, "the build before": beside} {
		var short *loom.InsufficientError
		if err := b.refusedBy(c, "is too much", all25); !errors.As(err, &short) || short.Available != 20 || short.Asked != 25 {
			t.Errorf("%s: %v, want an InsufficientError", name, err)
		}
	}
	if had, version, err := b.Load(ctx, "Customer", "eu", carl); err != nil || version != 2 || had.(*creditsgen.Customer).Balance != 25 {
		t.Errorf("after the refusal carl has %+v at version %d, %v", had, version, err)
	}

	// once the two agree again, the same command goes through
	b.day(&creditsgen.ReturnCredits{Namespace: "eu", TransferID: wrong.TransferID, ReturnID: uuid.New(), Amount: 5, Reason: "posted by mistake"})
	b.differ("after the mistake came back")
	b.day(all25)
	b.differ("at the end")
	b.verified()
}

// testExampleOpening: balances whose history is gone come in as one transfer each, with the date
// on which they were right.
func testExampleOpening(t *testing.T, store e2e.ResourceStore) {
	b := openCredits(t, store, creditsBeside())
	ctx := t.Context()
	closed := time.Date(2025, 6, 30, 22, 0, 0, 0, time.UTC)
	ann, bob := creditsgen.CreditsCustomer(uuid.New()), creditsgen.CreditsCustomer(uuid.New())
	open := func(customer creditsgen.CreditsCustomer, amount int64) loom.Command {
		id := uuid.NewSHA1(uuid.UUID(customer), []byte("opening balance"))
		if amount < 0 {
			return &creditsgen.PostCreditOut{Namespace: "eu", TransferID: id, Customer: customer, Amount: -amount, At: closed}
		}
		return &creditsgen.PostCreditIn{Namespace: "eu", TransferID: id, Customer: customer, Amount: amount, At: closed}
	}
	b.must(open(ann, 70), open(bob, -20))
	b.same(open(ann, 70), open(bob, -20))
	var other *loom.TransferMismatchError
	if err := b.refused("it differs in amount", open(ann, 71)); !errors.As(err, &other) {
		t.Errorf("another opening balance: %v", err)
	}
	for at, want := range map[time.Time]int64{closed.Add(-time.Second): 0, closed: 70} {
		if got, err := b.BalanceAt(ctx, loom.BalanceQuery{Namespace: "eu", Account: ann, At: at}); err != nil || got.Balance != want {
			t.Errorf("on %s ann has %+v, %v, want %d", at, got, err, want)
		}
	}

	// a minimum that is declared later finds who is below it, until enough is paid in
	b.release(credits.NewRegistry())
	low, err := b.OverdrawnAccounts(ctx, loom.OverdrawnAccount{}, 10)
	if err != nil || len(low) != 1 || low[0].Account != bob.LoomAccount() || low[0].Available != -20 {
		t.Fatalf("overdrawn are %+v, %v, want bob with -20", low, err)
	}
	var short *loom.InsufficientError
	if err := b.refused("is too much", &creditsgen.PostCreditOut{Namespace: "eu", TransferID: uuid.New(), Customer: bob, Amount: 1}); !errors.As(err, &short) {
		t.Errorf("an overdrawn account pays: %v", err)
	}
	b.day(&creditsgen.PostCreditIn{Namespace: "eu", TransferID: uuid.New(), Customer: bob, Amount: 20})
	if low, err = b.OverdrawnAccounts(ctx, loom.OverdrawnAccount{}, 10); err != nil || len(low) != 0 {
		t.Errorf("overdrawn are %+v, %v, want nobody", low, err)
	}
	b.verified()
}
