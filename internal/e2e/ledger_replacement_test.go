package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
	"github.com/go-apis/loom/loomtest"
)

// TestLedgerOneReplacement: a transfer has one live replacement at most (law 9).
func TestLedgerOneReplacement(t *testing.T) {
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
		run("while the first one lives", testReplacementLives)
		run("the first one again", testReplacementAgain)
		run("in one dispatch", testReplacementDispatch)
		run("at the same moment", testReplacementTogether)
		run("in memory", testReplacementMemory)
		run("verify", testReplacementVerify)
		for what, damage := range map[string]string{
			"have no replaces":              `UPDATE loom_ledger_entries SET replaces=NULL WHERE transfer_id='{id}'`,
			"differ in one":                 `UPDATE loom_ledger_entries SET replaces='` + uuid.NewString() + `' WHERE transfer_id='{id}' AND version=1 AND account='org'`,
			"are gone":                      `DELETE FROM loom_ledger_entries WHERE transfer_id='{id}'`,
			"have it in capitals on SQLite": `UPDATE loom_ledger_entries SET replaces=upper(CAST(replaces AS text)) WHERE transfer_id='{id}'`,
		} {
			if store.Postgres() && strings.Contains(damage, "upper") {
				continue
			}
			run("the entries "+what, func(t *testing.T, b *ledgerBooks) { testReplacementRebuild(t, b, damage) })
		}
		outside := func(name string, test func(t *testing.T, o *outside)) {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				test(t, openOutside(t, store.Own(t)))
			})
		}
		outside("the code", testReplacementCode)
		outside("a first one that the caller may not read", testReplacementHidden)
		outside("a policy replaces", testReplacementPolicy)
		if store.Postgres() {
			run("in two processes", testReplacementProcesses)
			run("statements", testReplacementStatements)
		}
	})
}

// replaced is a transfer that is over, so that another one may be posted in its place.
func (b *ledgerBooks) replaced() *booksgen.PostPay {
	b.t.Helper()
	old := pay(uuid.New(), uuid.New(), 5)
	b.must(old)
	b.must(fail(old.TransferID))
	return old
}

// inPlaceOf is another transfer of the same payment.
func inPlaceOf(old *booksgen.PostPay) *booksgen.PostPay {
	cmd := *old
	cmd.TransferID, cmd.Replaces = uuid.New(), old.TransferID
	return &cmd
}

// wantReplaced checks that err names the transfer that is replaced and its live replacement.
func wantReplaced(t *testing.T, err error, old, by uuid.UUID) {
	t.Helper()
	var got *loom.TransferReplacedError
	if !errors.As(err, &got) || *got != (loom.TransferReplacedError{Ledger: "Payouts", TransferID: old, ReplacedBy: by}) {
		t.Fatalf("got %v, want a TransferReplacedError of %s by %s", err, old, by)
	}
	for _, id := range []uuid.UUID{old, by} {
		if !strings.Contains(err.Error(), id.String()) {
			t.Errorf("%q does not name %s", err, id)
		}
	}
}

const isReplaced = "already, which has not failed or come back in full"

func testReplacementLives(t *testing.T, b *ledgerBooks) {
	old := b.replaced()
	first, second := inPlaceOf(old), inPlaceOf(old)
	b.must(first)
	refused := func(state string) {
		t.Helper()
		wantReplaced(t, b.refused(isReplaced, second), old.TransferID, first.TransferID)
		if t.Failed() {
			t.Fatalf("the first one is %s", state)
		}
	}
	refused("pending")
	// a transfer of another kind and size is a replacement as well
	fee := &booksgen.PostFee{Namespace: "eu", TransferID: uuid.New(), Org: old.Org, Amount: 1, Unit: "EUR", Replaces: old.TransferID}
	wantReplaced(t, b.refused(isReplaced, fee), old.TransferID, first.TransferID)
	b.must(settle(first.TransferID))
	refused("settled")
	b.must(giveBack(first.TransferID, 4))
	refused("settled, and came back in part")
	b.must(giveBack(first.TransferID, 1))
	b.must(second) // it has come back in full
	third := inPlaceOf(old)
	wantReplaced(t, b.refused(isReplaced, third), old.TransferID, second.TransferID)
	b.must(fail(second.TransferID))
	b.must(third)

	// the replacement may be replaced itself, and then the old one still may too, since none of its own lives
	b.must(fail(third.TransferID))
	b.must(inPlaceOf(third), fee)
	wantReplaced(t, b.refused(isReplaced, inPlaceOf(old)), old.TransferID, fee.TransferID)

	// the same ids in another namespace and in another ledger are other transfers
	for _, cmds := range [][]loom.Command{
		{&booksgen.PostPay{Namespace: "us", TransferID: old.TransferID, Org: old.Org, Payee: old.Payee, Amount: 5, Unit: "USD", PaymentID: old.PaymentID}},
		{&booksgen.FailPayouts{Namespace: "us", TransferID: old.TransferID}},
		{&booksgen.PostFee{Namespace: "us", TransferID: uuid.New(), Org: old.Org, Amount: 1, Unit: "USD", Replaces: old.TransferID}},
		{&booksgen.PostPurchase{Namespace: "eu", TransferID: old.TransferID, Customer: booksgen.CreditsCustomer(uuid.New()), Amount: 5}},
		{&booksgen.ReturnCredits{Namespace: "eu", TransferID: old.TransferID, ReturnID: uuid.New(), Amount: 5}},
		{&booksgen.PostPurchase{Namespace: "eu", TransferID: uuid.New(), Customer: booksgen.CreditsCustomer(uuid.New()), Amount: 5, Replaces: old.TransferID}},
	} {
		b.must(cmds...)
	}
	b.sound()
	b.proven()
}

// testReplacementAgain: a repeat gets the answer that the transfer got, whatever became of it and of the others.
func testReplacementAgain(t *testing.T, b *ledgerBooks) {
	old := b.replaced()
	first, second := inPlaceOf(old), inPlaceOf(old)
	b.must(first)
	b.same(first)
	b.refused(isReplaced, second)
	b.same(first)
	other := *first
	other.Amount++
	wantMismatch(t, b.refused("another transfer", &other), first.TransferID, "", uuid.Nil, "amount")
	b.must(fail(first.TransferID))
	b.same(first)
	b.must(second)
	b.same(first, second) // the first one is over, and the second one lives
	b.same(first)
	b.proven()
}

func testReplacementDispatch(t *testing.T, b *ledgerBooks) {
	old := b.replaced()
	first, second := inPlaceOf(old), inPlaceOf(old)
	wantReplaced(t, b.refused(isReplaced, first, second), old.TransferID, first.TransferID)
	b.must(first, fail(first.TransferID), second) // one after the other
	wantReplaced(t, b.refused(isReplaced, inPlaceOf(old)), old.TransferID, second.TransferID)
	// the step that ends the live one, and the next one
	third := inPlaceOf(old)
	b.must(fail(second.TransferID), third)
	// one that is posted, ends and is replaced twice at once
	fresh := pay(uuid.New(), uuid.New(), 5)
	one, two := inPlaceOf(fresh), inPlaceOf(fresh)
	wantReplaced(t, b.refused(isReplaced, fresh, fail(fresh.TransferID), one, two), fresh.TransferID, one.TransferID)
	b.sound()
	b.proven()
}

// oneReplaces checks that one of the commands was taken and that the others name it.
func (b *ledgerBooks) oneReplaces(old uuid.UUID, cmds []loom.Command, errs []error) (won *booksgen.PostPay) {
	b.t.Helper()
	i := slices.Index(errs, nil)
	if i < 0 {
		b.t.Fatalf("none replaces %s: %v", old, errs)
	}
	won = cmds[i].(*booksgen.PostPay)
	for j, err := range errs {
		if j != i {
			wantReplaced(b.t, err, old, won.TransferID)
		}
	}
	if got := b.allCounters(won.Payee); got != "0 5 5 0 5 0" {
		b.t.Fatalf("the payee has %s", got)
	}
	return won
}

func testReplacementTogether(t *testing.T, b *ledgerBooks) {
	clients := [2]*loom.Client{b.Client, ledgerClient(t, b.store, 0, nil)}
	old := b.replaced()
	for range 6 {
		cmds := make([]loom.Command, 8)
		for i := range cmds {
			cmds[i] = inPlaceOf(old)
		}
		won := b.oneReplaces(old.TransferID, cmds, atOnce(t, clients, cmds...))
		b.must(fail(won.TransferID)) // so that the next ones may
	}
	b.sound()
	b.proven()
}

func testReplacementProcesses(t *testing.T, b *ledgerBooks) {
	other := startLedgerProcess(t, b.store)
	for range 6 {
		old := b.replaced()
		mine, theirs := inPlaceOf(old), inPlaceOf(old)
		here, there := b.withOther(other, mine, theirs)
		cmds := []loom.Command{mine, theirs}
		won := b.oneReplaces(old.TransferID, cmds, []error{here, there})
		// each process gives the same answer again
		before := b.everything()
		if again := b.oneReplaces(old.TransferID, cmds, []error{b.Dispatch(t.Context(), mine), other.ask(theirs)}); again != won {
			t.Errorf("%s replaces it, and asked again %s does", won.TransferID, again.TransferID)
		}
		if after := b.everything(); after != before {
			t.Errorf("the repeats wrote something: before\n%s\nafter\n%s", before, after)
		}
	}
	b.sound()
	b.proven()
}

// testReplacementStatements: only a transfer that replaces one asks for its replacements.
func testReplacementStatements(t *testing.T, b *ledgerBooks) {
	pool, sent := tracedPool(t, b.store)
	c, err := loom.New(loom.Config{DB: pool, Registry: books.NewRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	old := b.replaced()
	plain := pay(uuid.New(), uuid.New(), 5)
	posts := []string{"lock", "read the declaration", "read the transfer", "read its entries"}
	writes := []string{"read the declaration", "read the declaration", "lock", "append", "zero [org]", "add [org]", "entry", "zero [payee]", "add [payee]", "entry", "waits"}
	for _, tc := range []struct {
		what string
		cmd  loom.Command
		want []string
	}{
		{"without Replaces", plain, slices.Concat(posts, writes)},
		{"with Replaces", inPlaceOf(old), slices.Concat(posts, []string{"read the transfer", "read its entries"}, writes)},
	} {
		sent.take()
		if err := c.Dispatch(t.Context(), tc.cmd); err != nil {
			t.Fatal(err)
		}
		all := sent.take()
		if got := kindsOf(all); !slices.Equal(got, tc.want) {
			t.Errorf("%s it sent %q\nwant %q\nin full:\n%s", tc.what, got, tc.want, strings.Join(all, "\n"))
		}
	}
	// however large the ledger is, the replacements are found in the index
	b.exec(`SET enable_seqscan=off`)
	plan := strings.Join(b.lines(`EXPLAIN SELECT transfer_id FROM loom_ledger_entries WHERE service='books' AND namespace='eu' AND ledger='Payouts' AND replaces='`+old.TransferID.String()+`'`), "\n")
	if !strings.Contains(plan, "loom_ledger_entries_replaces") {
		t.Errorf("the replacements are not looked up in their index:\n%s", plan)
	}
}

// testReplacementMemory: the ledgers of loomtest give the same answers to the same commands.
func testReplacementMemory(t *testing.T, b *ledgerBooks) {
	memory := loomtest.Ledgers(t, books.NewRegistry())
	r := rand.New(rand.NewPCG(9, 13))
	org, payee := uuid.New(), uuid.New()
	var posted []*booksgen.PostPay
	kinds := map[string]int{}
	for n := range 200 {
		var cmds []loom.Command
		for range 1 + r.IntN(2) {
			var cmd loom.Command
			some := func() *booksgen.PostPay { return posted[max(0, len(posted)-1-r.IntN(6))] }
			switch kind := r.IntN(8); {
			case len(posted) == 0 || kind == 0:
				cmd = pay(org, payee, 5)
			case kind < 5:
				next := pay(org, payee, 5)
				if next.Replaces = some().TransferID; r.IntN(3) == 0 && some().Replaces != uuid.Nil {
					next.Replaces = some().Replaces
				}
				cmd = next
			case kind == 5:
				cmd = some() // again
			case kind == 6:
				cmd = fail(some().TransferID)
			default:
				id := some().TransferID
				cmds = append(cmds, settle(id))
				cmd = giveBack(id, 2+int64(r.IntN(4)))
			}
			cmds = append(cmds, cmd)
		}
		stored, kept := b.Dispatch(t.Context(), cmds...), memory.When(cmds...).Err()
		if fmt.Sprint(stored) != fmt.Sprint(kept) || reflect.TypeOf(root(stored)) != reflect.TypeOf(root(kept)) {
			t.Fatalf("commands %d, the last %+v:\n  the store says %v\n loomtest says %v", n, cmds[len(cmds)-1], stored, kept)
		}
		kinds[fmt.Sprintf("%T", root(stored))]++
		for _, cmd := range cmds {
			if post, is := cmd.(*booksgen.PostPay); is && stored == nil && !slices.Contains(posted, post) {
				posted = append(posted, post)
			}
		}
	}
	if kinds["*loom.TransferReplacedError"] < 5 || kinds["<nil>"] < 20 {
		t.Errorf("the commands gave %v, too few to compare", kinds)
	}
	b.proven()
}

// alsoReplaces makes a transfer say that it replaces another one than it does, in the log and in its entries.
func (b *ledgerBooks) alsoReplaces(by, old uuid.UUID, entries bool) {
	b.t.Helper()
	set := `jsonb_set(data, '{replaces}', '"` + old.String() + `"')`
	if b.lite != nil {
		set = `json_set(data, '$.replaces', '` + old.String() + `')`
	}
	b.exec(`UPDATE loom_events SET data=` + set + ` WHERE aggregate_id='` + by.String() + `'`)
	if entries {
		b.exec(`UPDATE loom_ledger_entries SET replaces='` + old.String() + `' WHERE transfer_id='` + by.String() + `'`)
	}
}

func testReplacementVerify(t *testing.T, b *ledgerBooks) {
	old, elsewhere := b.replaced(), b.replaced()
	gone, first, second := inPlaceOf(old), inPlaceOf(old), inPlaceOf(elsewhere)
	b.must(gone)
	b.must(fail(gone.TransferID), first, second)
	b.must(settle(first.TransferID), giveBack(first.TransferID, 2))
	b.proven() // one that is over and one that lives are no difference
	alone := booksClient(t, b.store, 0, &loom.Registry{Service: b.Registry().Service})
	reported := func(what string, clients ...*loom.Client) {
		t.Helper()
		for _, c := range clients {
			found, _ := verify(t, c)
			var said []loom.LedgerDifference
			for _, d := range found {
				if d.Kind == loom.DiffersReplaced {
					said = append(said, d)
				}
			}
			if len(said) != 1 {
				t.Fatalf("%s: verify found %+v", what, found)
			}
			d := said[0]
			if d.Namespace != "eu" || d.Ledger != "Payouts" || d.TransferID != second.TransferID || d.Version != 1 || d.GlobalSeq == 0 ||
				!strings.Contains(d.Has, old.TransferID.String()) || !strings.Contains(d.Has, first.TransferID.String()) {
				t.Errorf("%s: verify says %+v", what, d)
			}
		}
	}
	b.alsoReplaces(second.TransferID, old.TransferID, false)
	reported("in the log alone", b.Client, alone)
	b.alsoReplaces(second.TransferID, old.TransferID, true)
	reported("in the log and the entries", b.Client, alone)
	if found, _ := verify(t, b.Client); len(found) != 1 {
		t.Errorf("verify found %+v", found)
	}
	// the balances are right, so a rebuild has nothing to do
	before := b.everything()
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Error(err)
	}
	if after := b.everything(); after != before {
		t.Errorf("the rebuild wrote something: before\n%s\nafter\n%s", before, after)
	}
	// both live, so a third one is refused, and once one of them has ended nothing is wrong any more
	b.refused(isReplaced, inPlaceOf(old))
	b.must(fail(second.TransferID))
	b.proven()
	b.refused(isReplaced, inPlaceOf(old))
	b.must(giveBack(first.TransferID, 3))
	b.must(inPlaceOf(old))
	b.proven()
}

// testReplacementRebuild: what an entry says of a replacement is compared with the log and written again from it, or a second
// one would be taken after a rebuild.
func testReplacementRebuild(t *testing.T, b *ledgerBooks, damage string) {
	old := b.replaced()
	first := inPlaceOf(old)
	b.must(first)
	b.must(settle(first.TransferID))
	b.exec(strings.ReplaceAll(damage, "{id}", first.TransferID.String()))
	if found, _ := verify(t, b.Client); !strings.Contains(kinds(found), "entry") || strings.Contains(kinds(found), "log") || strings.Contains(kinds(found), "replaced") {
		t.Errorf("verify found %+v", found)
	}
	if _, err := b.RebuildLedgers(t.Context(), loom.LedgerRebuildOptions{}); err != nil {
		t.Fatal(err)
	}
	b.proven()
	wantReplaced(t, b.refused(isReplaced, inPlaceOf(old)), old.TransferID, first.TransferID)
}

func testReplacementCode(t *testing.T, o *outside) {
	old := pay(o.org, o.payee, 5)
	o.must(old)
	o.must(fail(old.TransferID))
	first := inPlaceOf(old)
	o.must(first)
	body := map[string]string{"namespace": "eu", "transfer_id": uuid.NewString(), "org": o.org.String(), "payee": o.payee.String(), "unit": "USD",
		"payment_id": old.PaymentID.String(), "amount": "5", "replaces": old.TransferID.String()}
	before := o.everything()
	answers := o.asks("finance", "PostPay", body)
	for surface, answer := range answers {
		o.says(surface, answer, "TRANSFER_REPLACED", old.TransferID.String(), first.TransferID.String())
	}
	o.says("REST", answers["REST"], "409 ", `"code":"TRANSFER_REPLACED"`, `"transfer_id":"`+old.TransferID.String()+`"`, `"replaced_by":"`+first.TransferID.String()+`"`)
	o.says("GraphQL", answers["GraphQL"], `"extensions":{"code":"TRANSFER_REPLACED"`, `"replaced_by":"`+first.TransferID.String()+`"`)
	o.says("MCP", answers["MCP"], "refused: TRANSFER_REPLACED: ")
	if after := o.everything(); after != before {
		t.Errorf("a refused transfer left something behind: before\n%s\nafter\n%s", before, after)
	}
	// the first one again
	body["transfer_id"] = first.TransferID.String()
	for surface, answer := range o.asks("finance", "PostPay", body) {
		if strings.Contains(answer, "TRANSFER_") || strings.Contains(answer, "error") {
			t.Errorf("the first one again over %s: %s", surface, answer)
		}
	}
	if after := o.everything(); after != before {
		t.Errorf("a repeat wrote something: before\n%s\nafter\n%s", before, after)
	}
}

// testReplacementHidden: a caller may read the transfer that is replaced and not its replacement. They get what they would get
// for an id that a transfer has which they may not read.
func testReplacementHidden(t *testing.T, o *outside) {
	theirs := func(amount int64) *booksgen.PostUnlock { return unlock(o.buyer, amount) }
	over := func() *booksgen.PostUnlock { // a transfer of the buyer that came back in full
		cmd := theirs(1)
		o.must(cmd)
		o.must(&booksgen.ReturnCredits{Namespace: "eu", TransferID: cmd.TransferID, ReturnID: uuid.New(), Amount: 1})
		return cmd
	}
	stranger := uuid.New()
	o.must(purchase(o.buyer, 5), purchase(stranger, 5))
	free, taken := over(), over()
	hidden := unlock(stranger, 1)
	hidden.Replaces = taken.TransferID
	o.must(hidden)
	before := o.everything()
	ask := func(id uuid.UUID, old *booksgen.PostUnlock, amount string) map[string]string {
		return o.asks("customer", "PostUnlock", map[string]string{"namespace": "eu", "transfer_id": id.String(), "customer": o.buyer.String(), "amount": amount, "replaces": old.TransferID.String()},
			id.String(), old.TransferID.String())
	}
	for _, c := range []struct{ amount, code string }{{"8", "INSUFFICIENT"}, {"4611686018427387904", "LEDGER_RANGE"}} {
		o.sameAnswers("more than there is", map[string]map[string]string{
			"fine":             ask(uuid.New(), free, c.amount),
			"replaced":         ask(uuid.New(), taken, c.amount),
			"a taken id":       ask(hidden.TransferID, free, c.amount),
			"a taken id, both": ask(hidden.TransferID, taken, c.amount),
		}, c.code, "!TRANSFER_REPLACED", "!"+hidden.TransferID.String())
	}
	// one that the balance allows is refused, in the words for an id that is taken
	o.sameAnswers("what there is", map[string]map[string]string{
		"fine":             ask(hidden.TransferID, free, "1"),
		"replaced":         ask(uuid.New(), taken, "1"),
		"a taken id, both": ask(hidden.TransferID, taken, "1"),
	}, "TRANSFER_REFUSED", "!TRANSFER_REPLACED", "!MISMATCH", "!"+hidden.TransferID.String(), "!"+stranger.String())
	// staff reads both
	staff := loom.WithLedgerGate(t.Context(), func(context.Context, loom.LedgerAsk) error { return nil })
	second := theirs(1)
	second.Replaces = taken.TransferID
	var said *loom.LedgerRefusal
	if err := loom.LedgerOutside(staff, o.Dispatch(staff, second)); !errors.As(err, &said) || said.Code != loom.CodeTransferReplaced ||
		said.Details["transfer_id"] != taken.TransferID.String() || said.Details["replaced_by"] != hidden.TransferID.String() {
		t.Errorf("staff gets %v", err)
	}
	// a handler of the service's own that dispatches, and answers with LedgerOutside
	buyer := loom.WithLedgerGate(t.Context(), func(_ context.Context, ask loom.LedgerAsk) error {
		if strings.Contains(fmt.Sprint(ask.Target, ask.Args), stranger.String()) {
			return errors.New("forbidden")
		}
		return nil
	})
	second.TransferID = hidden.TransferID
	if err := loom.LedgerOutside(buyer, o.Dispatch(buyer, second)); err == nil || strings.Contains(err.Error(), hidden.TransferID.String()) ||
		errors.As(err, &said) && said.Code != "TRANSFER_REFUSED" {
		t.Errorf("the buyer gets %v", err)
	}
	if after := o.everything(); after != before {
		t.Errorf("something was left behind: before\n%s\nafter\n%s", before, after)
	}
	o.says("a free one", ask(uuid.New(), free, "1")["REST"], "202 ")
}

// testReplacementPolicy: a policy replaces for a command of the service, and the caller may not read all that is in it.
func testReplacementPolicy(t *testing.T, o *outside) {
	o, approve := openFollowing(t, o.store)
	over := func() uuid.UUID { // of a stranger
		cmd := purchase(uuid.New(), 5)
		o.must(cmd)
		o.must(&booksgen.ReturnCredits{Namespace: "eu", TransferID: cmd.TransferID, ReturnID: uuid.New(), Amount: 5})
		return cmd.TransferID
	}
	instead := func(old uuid.UUID, amount int64) *booksgen.PostUnlock {
		cmd := unlock(o.buyer, amount)
		cmd.Replaces = old
		return cmd
	}
	o.must(purchase(o.buyer, 5))
	free, taken := over(), over()
	first := instead(taken, 1) // which the buyer may read, and not the one that it replaces
	o.must(first)
	before := o.everything()
	o.sameAnswers("in the place of a hidden transfer", map[string]map[string]string{
		"fine": approve("customer", instead(free, 8)), "replaced": approve("customer", instead(taken, 8)), "replaced, and there is enough": approve("customer", instead(taken, 1)),
	}, "TRANSFER_NOT_FOUND", "!REPLACED", "!"+free.String(), "!"+taken.String(), "!"+first.TransferID.String())
	// the unit of work has posted the first one itself, and keeps neither
	made := instead(free, 1)
	for surface, answer := range approve("finance", made, instead(free, 1)) {
		o.says("staff over "+surface, answer, "TRANSFER_REPLACED", free.String(), made.TransferID.String())
	}
	if after := o.everything(); after != before {
		t.Errorf("a refused command left something behind: before\n%s\nafter\n%s", before, after)
	}
}
