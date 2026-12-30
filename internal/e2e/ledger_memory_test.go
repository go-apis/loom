package e2e_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
	"github.com/go-apis/loom/loomtest"
)

// testLifeLoomtest: the ledgers that loomtest holds in memory give each answer that a store gives, to the same commands: the
// same errors, balances, statements, transfers and totals.
func testLifeLoomtest(t *testing.T, b *ledgerBooks) {
	memory := loomtest.Ledgers(t, books.NewRegistry())
	r := rand.New(rand.NewPCG(23, 8))
	pick := func(n int) uuid.UUID { return uuid.NewSHA1(uuid.NameSpaceOID, fmt.Append(nil, "id ", r.IntN(n))) }
	ids := []uuid.UUID{pick(1)}
	date := func() time.Time { // around two new years, in New York as well
		return time.Date(2025+r.IntN(2), 12, 31, 20+r.IntN(12), 0, 0, 0, time.UTC)
	}
	command := func() loom.Command {
		id, amount, unit, at := pick(150), int64(r.IntN(12)), []string{"USD", "USD", "EUR"}[r.IntN(3)], date()
		if r.IntN(12) == 0 {
			amount = 1 << (61 + r.IntN(2))
		}
		var replaces uuid.UUID
		if r.IntN(8) == 0 {
			replaces = ids[r.IntN(len(ids))]
		}
		if kind := r.IntN(16); kind < 8 {
			ids = append(ids, id)
			worker := booksgen.WagesWorker(pick(2))
			return []loom.Command{
				&booksgen.PostPurchase{Namespace: "eu", TransferID: id, Customer: booksgen.CreditsCustomer(pick(2)), Amount: amount, At: at, Replaces: replaces},
				&booksgen.PostUnlock{Namespace: "eu", TransferID: id, Customer: booksgen.CreditsCustomer(pick(2)), Amount: amount, At: at},
				&booksgen.PostUnlock{Namespace: "eu", TransferID: id, Customer: booksgen.CreditsCustomer(pick(2)), Amount: 2 * amount, At: at},
				&booksgen.PostSalary{Namespace: "eu", TransferID: id, Employer: booksgen.WagesEmployer(pick(1)), Worker: worker, Amount: amount, Unit: unit, At: at, Replaces: replaces},
				&booksgen.PostSalary{Namespace: "us", TransferID: id, Employer: booksgen.WagesEmployer(pick(1)), Worker: worker, Amount: amount, Unit: unit, At: at},
				&booksgen.PostBonus{Namespace: "eu", TransferID: id, Employer: booksgen.WagesEmployer(pick(1)), Worker: worker, Amount: amount, Unit: unit, At: at},
				&booksgen.PostLend{Namespace: "eu", TransferID: id, FromWorker: worker, ToWorker: booksgen.WagesWorker(pick(2)), Amount: amount, Unit: unit, At: at},
				&booksgen.PostLevy{Namespace: "eu", TransferID: id, Worker: worker, Amount: amount, Unit: unit, At: at},
			}[kind]
		}
		id = ids[max(0, len(ids)-1-r.IntN(5))]
		reason, back := []string{"R01", "R02"}[r.IntN(2)], pick(3)
		return []loom.Command{
			&booksgen.SettleWages{Namespace: "eu", TransferID: id, At: at},
			&booksgen.SettleWages{Namespace: "eu", TransferID: id, At: at},
			&booksgen.FailWages{Namespace: "eu", TransferID: id, Reason: reason, At: at},
			&booksgen.ReturnWages{Namespace: "eu", TransferID: id, ReturnID: back, Amount: 1 + amount/3, Reason: reason, At: at},
			&booksgen.ReturnCredits{Namespace: "eu", TransferID: id, ReturnID: back, Amount: amount, Reason: reason, At: at},
		}[r.IntN(5)]
	}

	kinds := map[string]int{}
	var last []loom.Command
	for n := range 160 {
		cmds := []loom.Command{command()}
		if r.IntN(5) == 0 {
			cmds = append(cmds, command())
		}
		if last != nil && r.IntN(6) == 0 {
			cmds = last // again
		}
		stored := b.Dispatch(t.Context(), cmds...)
		kept := memory.When(cmds...).Err()
		if fmt.Sprint(stored) != fmt.Sprint(kept) || reflect.TypeOf(root(stored)) != reflect.TypeOf(root(kept)) {
			t.Fatalf("command %d, %+v:\n  the store says %v\n loomtest says %v", n, cmds[len(cmds)-1], stored, kept)
		}
		kinds[fmt.Sprintf("%T", root(stored))]++
		last = cmds
	}
	for _, kind := range []string{"<nil>", "*loom.InsufficientError", "*loom.LedgerRangeError", "*loom.TransferMismatchError", "*loom.TransferStateError"} {
		if kinds[kind] < 3 {
			t.Errorf("the commands gave %d times %s, too few to compare: %v", kinds[kind], kind, kinds)
		}
	}

	same := func(what string, stored any, storedErr error, kept any, keptErr error) {
		t.Helper()
		if fmt.Sprint(storedErr) != fmt.Sprint(keptErr) || !reflect.DeepEqual(stored, kept) {
			t.Errorf("%s:\n  the store has %+v, %v\n loomtest has %+v, %v", what, stored, storedErr, kept, keptErr)
		}
	}
	// a refused unit of work may use up positions of the store's log, so the steps are counted
	order := []int64{0}
	for _, line := range b.lines(`SELECT DISTINCT global_seq FROM loom_ledger_entries ORDER BY global_seq`) {
		var seq int64
		if _, err := fmt.Sscan(line, &seq); err != nil {
			t.Fatal(err)
		}
		order = append(order, seq)
	}
	place := func(seq int64) int64 { return int64(slices.Index(order, seq)) }
	accounts := []loom.AccountRef{booksgen.CreditsSales{}, booksgen.WagesFund{}, booksgen.CreditsCustomer{}, nil}
	for n := range 2 {
		id := uuid.NewSHA1(uuid.NameSpaceOID, fmt.Append(nil, "id ", n))
		accounts = append(accounts, booksgen.CreditsCustomer(id), booksgen.WagesWorker(id), booksgen.WagesEmployer(id))
	}
	read, takenOff := 0, 0
	for _, account := range accounts {
		for _, unit := range []string{"", "USD", "credit", " USD"} {
			what := fmt.Sprintf("%v in %q", account, unit)
			has, err := b.Balance(t.Context(), "eu", account, unit)
			has2, err2 := memory.Balance(t.Context(), "eu", account, unit)
			same("the balance of "+what, has, err, has2, err2)
			lines, err := b.Statement(t.Context(), loom.StatementQuery{Namespace: "eu", Account: account, Unit: unit, After: order[3], Limit: 40})
			lines2, err2 := memory.Statement(t.Context(), loom.StatementQuery{Namespace: "eu", Account: account, Unit: unit, After: 3, Limit: 40})
			for i := range lines {
				lines[i].GlobalSeq, lines[i].RecordedAt = place(lines[i].GlobalSeq), time.Time{}
			}
			for i := range lines2 {
				lines2[i].RecordedAt = time.Time{}
			}
			read += len(lines)
			same("the statement of "+what, lines, err, lines2, err2)
			if unit == " USD" || unit == "USD" && account != nil && account.LoomAccount().Ledger == "Credits" || unit == "credit" && account != nil && account.LoomAccount().Ledger == "Wages" {
				continue // refused, as the balance is
			}
			for _, by := range []int{0, len(order) / 2} {
				storedBy, keptBy := &order[by], new(int64(by))
				if by == 0 {
					storedBy, keptBy = nil, nil
				}
				for _, at := range []time.Time{{}, time.Date(2025, 12, 31, 23, 0, 0, 0, time.UTC), time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC), time.Date(2028, 1, 1, 0, 0, 0, 0, time.UTC)} {
					query := loom.BalanceQuery{Namespace: "eu", Account: account, Unit: unit, At: at, RecordedBy: storedBy}
					has, err := b.BalanceAt(t.Context(), query)
					query.RecordedBy = keptBy
					has2, err2 := memory.BalanceAt(t.Context(), query)
					same(fmt.Sprintf("the balance at %s by %d of %s", at, by, what), has, err, has2, err2)
				}
				for _, total := range []string{"earned", "paid", "none"} {
					if account != nil && account.LoomAccount().Name != "worker" && total == "paid" {
						continue // refused, as earned is
					}
					for year := 2025; year <= 2027; year++ {
						query := loom.TotalQuery{Namespace: "eu", Account: account, Total: total, Unit: unit, Year: year, RecordedBy: storedBy}
						has, err := b.Total(t.Context(), query)
						query.RecordedBy = keptBy
						has2, err2 := memory.Total(t.Context(), query)
						same(fmt.Sprintf("total %s of %d by %d of %s", total, year, by, what), has, err, has2, err2)
						if has.TakenOff > 0 {
							takenOff++
						}
					}
				}
			}
		}
	}
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	for _, id := range slices.Compact(ids) {
		for _, ledger := range []string{"Credits", "Wages", "None"} {
			has, err := b.Transfer(t.Context(), ledger, "eu", id)
			has2, err2 := memory.Transfer(t.Context(), ledger, "eu", id)
			for _, transfer := range []*loom.LedgerTransfer{has, has2} {
				if transfer == nil {
					continue
				}
				for i := range transfer.Steps {
					if transfer == has {
						transfer.Steps[i].GlobalSeq = place(transfer.Steps[i].GlobalSeq)
					}
					transfer.Steps[i].RecordedAt = time.Time{}
				}
				transfer.Posted = &loom.Event{Type: transfer.Posted.Type, SchemaVersion: transfer.Posted.SchemaVersion, Version: transfer.Posted.Version, Data: transfer.Posted.Data}
				read++
			}
			same("transfer "+ledger+" "+id.String(), has, err, has2, err2)
		}
	}
	t.Logf("%v, %d lines and transfers, %d totals with something taken off", kinds, read, takenOff)
	if read < 100 || takenOff < 5 {
		t.Errorf("only %d lines and transfers and %d totals with something taken off were there to compare", read, takenOff)
	}
}

// root is the refusal that a command got, without what says where it was.
func root(err error) error {
	for err != nil {
		if strings.HasPrefix(reflect.TypeOf(err).String(), "*loom.") && reflect.TypeOf(err).Elem().Name()[0] <= 'Z' {
			return err
		}
		next, ok := err.(interface{ Unwrap() error })
		if !ok {
			return err
		}
		err = next.Unwrap()
	}
	return nil
}
