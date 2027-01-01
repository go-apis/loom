package loomtest_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
	"github.com/go-apis/loom/loomtest"
)

var org, payee, customer = booksgen.PayoutsOrg(uuid.New()), booksgen.PayoutsPayee(uuid.New()), booksgen.CreditsCustomer(uuid.New())

func pay(amount int64) *booksgen.PostPay {
	return &booksgen.PostPay{Namespace: "eu", TransferID: uuid.New(), Org: org, Payee: payee, Amount: amount, Unit: "USD", PaymentID: uuid.New()}
}

func buy(amount int64) *booksgen.PostPurchase {
	return &booksgen.PostPurchase{Namespace: "eu", TransferID: uuid.New(), Customer: customer, Amount: amount}
}

func spend(amount int64) *booksgen.PostUnlock {
	return &booksgen.PostUnlock{Namespace: "eu", TransferID: uuid.New(), Customer: customer, Amount: amount}
}

func wantBalance(t *testing.T, ledgers loom.LedgerReader, account loom.AccountRef, unit string, want loom.LedgerBalance) {
	t.Helper()
	if got, err := ledgers.Balance(t.Context(), "eu", account, unit); err != nil || got != want {
		t.Errorf("%s has %+v, %v, want %+v", account.LoomAccount(), got, err, want)
	}
}

// TestLedgerScenarioSteps: a transfer is posted, settles and comes back in part, and each read says so.
func TestLedgerScenarioSteps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		posted := pay(500)
		ledgers := loomtest.Ledgers(t, books.NewRegistry()).When(posted)
		now := time.Now().UTC()
		ledgers.Then(&booksgen.PayoutsPending{
			Transfer: "Pay", From: "org", FromId: uuid.UUID(org), To: "payee", ToId: uuid.UUID(payee), Amount: 500, Unit: "USD",
			PaymentId: &posted.PaymentID, At: now, CountsFrom: now,
		})
		wantBalance(t, ledgers, org, "USD", loom.LedgerBalance{Available: -500, Balance: -500, PendingOut: 500})
		wantBalance(t, ledgers, payee, "USD", loom.LedgerBalance{Balance: 500, PendingIn: 500})

		time.Sleep(24 * time.Hour)
		settled := time.Now().UTC()
		back := &booksgen.ReturnPayouts{Namespace: "eu", TransferID: posted.TransferID, ReturnID: uuid.New(), Amount: 200, Reason: "R10"}
		ledgers.Given(&booksgen.SettlePayouts{Namespace: "eu", TransferID: posted.TransferID}, back)
		wantBalance(t, ledgers, payee, "USD", loom.LedgerBalance{Available: 300, Balance: 300})
		ledgers.When(posted, back).ThenNothing() // a repeat

		before, err := ledgers.BalanceAt(t.Context(), loom.BalanceQuery{Namespace: "eu", Account: payee, Unit: "USD", At: settled.Add(-time.Second)})
		if err != nil || before != (loom.LedgerBalance{Balance: 500, PendingIn: 500}) {
			t.Errorf("a day before it had %+v, %v", before, err)
		}
		lines, err := ledgers.Statement(t.Context(), loom.StatementQuery{Namespace: "eu", Account: payee, After: 1, Limit: 1})
		if err != nil || len(lines) != 1 || lines[0].Step != loom.TransferSettled || lines[0].Change != (loom.LedgerBalance{Available: 500, PendingIn: -500}) || lines[0].At != settled {
			t.Errorf("the second line of the statement is %+v, %v", lines, err)
		}
		transfer, err := ledgers.Transfer(t.Context(), "Payouts", "eu", posted.TransferID)
		if err != nil || transfer == nil || transfer.State != loom.TransferSettled || transfer.Returned != 200 || transfer.Left != 300 || len(transfer.Steps) != 3 {
			t.Errorf("the transfer is %+v, %v", transfer, err)
		}
		if data, ok := transfer.Posted.Data.(*booksgen.PayoutsPending); !ok || *data.PaymentId != posted.PaymentID {
			t.Errorf("its first event is %+v", transfer.Posted)
		}
	})
}

// TestLedgerScenarioRefusals: the ledger refuses as the runtime does, and what is refused leaves nothing of its unit of work.
func TestLedgerScenarioRefusals(t *testing.T) {
	ledgers := loomtest.Ledgers(t, books.NewRegistry()).Given(buy(10))
	ledgers.When(spend(4), spend(7)).ThenError("7 is too much")
	var short *loom.InsufficientError
	if !errors.As(ledgers.Err(), &short) || short.Available != 6 || short.Asked != 7 || short.Account != customer.LoomAccount() {
		t.Errorf("got %+v", ledgers.Err())
	}
	wantBalance(t, ledgers, customer, "", loom.LedgerBalance{Available: 10, Balance: 10})

	posted := pay(5)
	ledgers.Given(posted)
	other := *posted
	other.Amount = 6
	ledgers.When(&other).ThenError("it differs in amount")
	ledgers.When(&booksgen.ReturnPayouts{Namespace: "eu", TransferID: posted.TransferID, ReturnID: uuid.New(), Amount: 1}).ThenError("is pending, so it cannot be returned")
	ledgers.When(pay(0)).ThenError("above zero")
	ledgers.When(&booksgen.MarkPaid{}).ThenError("no ledger has the command MarkPaid")
	if _, err := ledgers.Balance(t.Context(), "eu", payee, ""); err == nil {
		t.Error("a balance without its unit was read")
	}
}

// TestLedgerScenarioTimeout: a transfer that nobody settles has failed when its time is up, at that moment.
func TestLedgerScenarioTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := books.NewRegistry()
		for _, l := range reg.Ledgers {
			for i := range l.Transfers {
				if l.Transfers[i].Command == "PostPay" {
					l.Transfers[i].Timeout = 72 * time.Hour
				}
			}
		}
		waits, settles := pay(5), pay(7)
		ledgers := loomtest.Ledgers(t, reg).Given(waits, settles)
		due := time.Now().Add(72 * time.Hour).UTC()
		time.Sleep(72*time.Hour - time.Nanosecond)
		ledgers.Given(&booksgen.SettlePayouts{Namespace: "eu", TransferID: settles.TransferID})
		wantBalance(t, ledgers, org, "USD", loom.LedgerBalance{Available: -12, Balance: -12, PendingOut: 5})
		time.Sleep(time.Hour)
		wantBalance(t, ledgers, org, "USD", loom.LedgerBalance{Available: -7, Balance: -7})
		transfer, err := ledgers.Transfer(t.Context(), "Payouts", "eu", waits.TransferID)
		if err != nil || transfer.State != loom.TransferFailed || transfer.Steps[1].Reason != loom.ReasonTimedOut || transfer.Steps[1].At != due {
			t.Errorf("the transfer is %+v, %v", transfer, err)
		}
		ledgers.When(&booksgen.SettlePayouts{Namespace: "eu", TransferID: waits.TransferID}).ThenError("is failed, so it cannot be settled")
	})
}

// TestLedgerScenarioReader: a handler reads the ledgers through the reader, and what a timer holds is posted to them.
func TestLedgerScenarioReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := books.NewRegistry()
		ledgers := loomtest.Ledgers(t, reg).Given(buy(10))
		reader := &loomtest.Reader{Ledgers: ledgers}
		ctx := loom.WithStateReader(context.Background(), reader)
		has, err := loom.Balance(ctx, "eu", customer, "")
		if err != nil || has.Available != 10 {
			t.Errorf("the handler sees %+v, %v", has, err)
		}
		timers := loomtest.Timers(t, reg).Reading(reader)
		first, second := spend(6), spend(5)
		timers.Take(loom.After(first, time.Hour), loom.After(second, 2*time.Hour))
		timers.RunFor(3 * time.Hour)
		fired := timers.Fired()
		var short *loom.InsufficientError
		if len(fired) != 2 || fired[0].Err != nil || len(fired[0].Events) != 1 || !errors.As(fired[1].Err, &short) {
			t.Errorf("the timers did %+v", fired)
		}
		if posted, err := loom.Transfer(ctx, "Credits", "eu", first.TransferID); err != nil || posted == nil {
			t.Errorf("the transfer of the timer is %+v, %v", posted, err)
		}
		if _, err := loom.Total(ctx, loom.TotalQuery{Namespace: "eu", Account: customer, Total: "none"}); err == nil {
			t.Error("a total that is not declared was read")
		}
	})
	for want, reader := range map[string]loom.StateReader{
		"set Reader.Ledgers":          &loomtest.Reader{},
		"it has to be a LedgerReader": struct{ loom.StateReader }{&loomtest.Reader{}},
	} {
		if _, err := loom.Balance(loom.WithStateReader(t.Context(), reader), "eu", customer, ""); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("a reader without ledgers: got %v, want %q", err, want)
		}
	}
}
