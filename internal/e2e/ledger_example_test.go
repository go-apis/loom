package e2e_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/billing"
	billinggen "github.com/go-apis/loom/internal/e2e/billing/loomgen"
)

// TestLedgerExample: ledgers as three services use them. docs/notes/ledgers.md explains
// what is done here.
func TestLedgerExample(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, test := range map[string]func(*testing.T, e2e.ResourceStore){
			"billing":          testExampleBilling,
			"credits":          testExampleCredits,
			"opening balances": testExampleOpening,
			"payouts":          testExamplePayouts,
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				test(t, store.Own(t))
			})
		}
	})
}

// has checks what is available and the balance of an account.
func (b *ledgerBooks) has(when string, account loom.AccountRef, unit string, available, balance int64) {
	b.t.Helper()
	got, err := b.Balance(b.t.Context(), "eu", account, unit)
	if err != nil {
		b.t.Fatal(err)
	}
	if got.Available != available || got.Balance != balance {
		b.t.Errorf("%s: %s has %d available and a balance of %d, want %d and %d", when, account.LoomAccount(), got.Available, got.Balance, available, balance)
	}
}

// verified checks the ledgers of any service, by verify and by the rules of the other tests.
func (b *ledgerBooks) verified() {
	b.t.Helper()
	if found, _ := verify(b.t, b.Client); len(found) > 0 {
		b.t.Errorf("verify found %+v", found)
	}
	b.sound()
}

// testExampleBilling: the payment of an invoice waits for the bank, settles, and comes back.
func testExampleBilling(t *testing.T, store e2e.ResourceStore) {
	cli, err := loom.New(loom.Config{
		DB: store.DB, SQLitePath: store.SQLitePath, Registry: billing.NewRegistry(), Keys: testKeys(t), Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := cli.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	b := openBooksWith(t, store, cli)
	ctx := t.Context()
	customer := billinggen.PaymentsCustomer(uuid.New())
	invoice := func(currency string) loom.CommandBase {
		t.Helper()
		base := loom.CommandBase{Namespace: "eu", AggregateID: uuid.New()}
		b.must(&billinggen.RaiseInvoice{CommandBase: base, CustomerId: uuid.UUID(customer), AmountCents: 4200, Currency: currency})
		return base
	}
	state := func(id uuid.UUID, want loom.TransferState) {
		t.Helper()
		p, err := cli.Transfer(ctx, "Payments", "eu", id)
		if err != nil || p == nil || p.State != want {
			t.Fatalf("the payment is %+v, %v, want it %s", p, err, want)
		}
	}
	const usd = "USD"

	paid := invoice(usd)
	b.has("an invoice that is not paid", customer, usd, 0, 0)
	b.must(&billinggen.MarkInvoicePaid{CommandBase: paid})

	// it waits: the revenue is on its way and cannot be spent
	state(paid.AggregateID, loom.TransferPending)
	b.has("paid", customer, usd, -4200, -4200)
	b.has("paid", billinggen.PaymentsRevenue{}, usd, 0, 4200)
	waiting, err := cli.PendingTransfers(ctx, 0, 0, 10)
	if err != nil || len(waiting) != 1 || waiting[0].ID != paid.AggregateID {
		t.Fatalf("pending are %+v, %v, want the payment", waiting, err)
	}

	// it cannot come back before it has arrived
	back := &billinggen.ReturnPayments{Namespace: "eu", TransferID: paid.AggregateID, ReturnID: uuid.New(), Amount: 4200, Reason: "chargeback"}
	var early *loom.TransferStateError
	if err := b.refused("pending", back); !errors.As(err, &early) {
		t.Fatalf("a return of a pending payment: %v", err)
	}

	// it settles: the bank reports the day on which the money arrived
	arrived := &billinggen.SettlePayments{Namespace: "eu", TransferID: paid.AggregateID, At: time.Now().Add(-24 * time.Hour)}
	b.must(arrived)
	state(paid.AggregateID, loom.TransferSettled)
	b.has("settled", billinggen.PaymentsRevenue{}, usd, 4200, 4200)

	// it comes back, in two parts
	part := *back
	part.ReturnID, part.Amount = uuid.New(), 1200
	b.must(&part)
	b.has("a part is back", customer, usd, -3000, -3000)
	back.Amount = 3000
	b.must(back)
	state(paid.AggregateID, loom.TransferReturned)
	b.has("all is back", customer, usd, 0, 0)
	b.has("all is back", billinggen.PaymentsRevenue{}, usd, 0, 0)

	// the bank says it all again
	b.same(arrived, &part, back)

	// another payment never arrives
	refused := invoice(usd)
	b.must(&billinggen.MarkInvoicePaid{CommandBase: refused}) // its policy posts the transfer after all commands of the dispatch
	b.must(&billinggen.FailPayments{Namespace: "eu", TransferID: refused.AggregateID, Reason: "no funds"})
	state(refused.AggregateID, loom.TransferFailed)
	b.has("failed", customer, usd, 0, 0)

	// what the ledger refuses is not paid either
	noUnit := invoice("")
	b.refused("unit is missing", &billinggen.MarkInvoicePaid{CommandBase: noUnit})
	if inv, version, err := cli.Load(ctx, "Invoice", "eu", noUnit.AggregateID); err != nil || version != 1 || inv.(*billinggen.Invoice).Status != "raised" {
		t.Errorf("the refused invoice is %+v at version %d, %v", inv, version, err)
	}
	if left := b.lines(`SELECT CAST(aggregate_id AS text) FROM loom_events WHERE type='PaymentsPending'`); strings.Contains(strings.Join(left, " "), noUnit.AggregateID.String()) {
		t.Error("the refused payment is in the log")
	}
	b.verified()
}
