package e2e_test

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// TestLedgerSchema: a service that declares ledgers has their typed commands,
// events and definitions, and runs on both stores.
func TestLedgerSchema(t *testing.T) {
	id, org, payee, p, r := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	paidAt := time.Date(2026, 3, 2, 9, 30, 0, 0, time.UTC)
	// the literals of section 3 of the spec, with a namespace and typed accounts
	commands := []loom.Command{
		&booksgen.PostPay{Namespace: "eu", TransferID: id, Org: booksgen.PayoutsOrg(org), Payee: booksgen.PayoutsPayee(payee), Amount: 125_00000000, Unit: "USD", PaymentID: p},
		&booksgen.SettlePayouts{Namespace: "eu", TransferID: id, At: paidAt},
		&booksgen.FailPayouts{Namespace: "eu", TransferID: id, Reason: "R03"},
		&booksgen.ReturnPayouts{Namespace: "eu", TransferID: id, ReturnID: r, Amount: 125_00000000, Reason: "R10"},
		&booksgen.PostFee{Namespace: "eu", TransferID: id, Org: booksgen.PayoutsOrg(org), Amount: 1, Unit: "USD", Replaces: r},
		// one fixed unit: there is none to give
		&booksgen.PostPurchase{Namespace: "eu", TransferID: id, Customer: booksgen.CreditsCustomer(org), Amount: 10},
	}

	t.Run("commands", func(t *testing.T) {
		wantJSON := map[string]string{
			"PostPay":       `{"namespace":"eu","transfer_id":"` + id.String() + `","org":"` + org.String() + `","payee":"` + payee.String() + `","amount":12500000000,"unit":"USD","payment_id":"` + p.String() + `"}`,
			"SettlePayouts": `{"namespace":"eu","transfer_id":"` + id.String() + `","at":"2026-03-02T09:30:00Z"}`,
			"PostPurchase":  `{"namespace":"eu","transfer_id":"` + id.String() + `","customer":"` + org.String() + `","amount":10}`,
		}
		for _, cmd := range commands {
			if ns, target := cmd.CommandTarget(); ns != "eu" || target != id {
				t.Errorf("%s goes to %s %s, not to its transfer", cmd.LoomCommand(), ns, target)
			}
			raw, err := json.Marshal(cmd)
			if err != nil {
				t.Fatal(err)
			}
			if want := wantJSON[cmd.LoomCommand()]; want != "" && string(raw) != want {
				t.Errorf("%s is\n%s\nwant\n%s", cmd.LoomCommand(), raw, want)
			}
			back := reflect.New(reflect.TypeOf(cmd).Elem()).Interface()
			if err := json.Unmarshal(raw, back); err != nil || !reflect.DeepEqual(back, any(cmd)) {
				t.Errorf("%s read back is %+v, %v", cmd.LoomCommand(), back, err)
			}
		}
	})

	t.Run("accounts", func(t *testing.T) {
		for want, ref := range map[loom.LedgerAccount]loom.AccountRef{
			{Ledger: "Payouts", Name: "org", ID: org}:      booksgen.PayoutsOrg(org),
			{Ledger: "Payouts", Name: "fees"}:              booksgen.PayoutsFees{},
			{Ledger: "Credits", Name: "customer", ID: org}: booksgen.CreditsCustomer(org),
		} {
			if got := ref.LoomAccount(); got != want {
				t.Errorf("%T refers to %+v, want %+v", ref, got, want)
			}
		}
	})

	t.Run("registry", func(t *testing.T) {
		reg := books.NewRegistry()
		if len(reg.Ledgers) != 2 || reg.Ledgers[0].Name != "Credits" || reg.Ledgers[1].Name != "Payouts" {
			t.Fatalf("the ledgers are %+v", reg.Ledgers)
		}
		credits, payouts := reg.Ledgers[0], reg.Ledgers[1]
		if payouts.Unit != "currency" || !payouts.UnitPerTransfer || payouts.Scale != 8 {
			t.Errorf("the unit of Payouts is %+v", payouts)
		}
		if credits.Unit != "credit" || credits.UnitPerTransfer || credits.Scale != 0 {
			t.Errorf("the unit of Credits is %+v", credits)
		}
		customer, sales := credits.Accounts[0], credits.Accounts[1]
		if !customer.HasID || customer.Min == nil || *customer.Min != 0 || sales.HasID || sales.Min != nil {
			t.Errorf("the accounts of Credits are %+v", credits.Accounts)
		}
		events := map[string]bool{}
		for _, e := range reg.Events {
			events[e.Name] = true
		}
		made := 0
		for _, l := range reg.Ledgers {
			for _, tr := range l.Transfers {
				if tr.New().LoomCommand() != tr.Command {
					t.Errorf("transfer %s makes a %s", tr.Name, tr.New().LoomCommand())
				}
				made++
			}
			for _, step := range []loom.LedgerStepDef{l.Settle, l.Fail, l.Return} {
				if step.New().LoomCommand() != step.Command || !events[step.Event] {
					t.Errorf("ledger %s has the step %+v", l.Name, step)
				}
			}
			if !events[l.Pending] {
				t.Errorf("ledger %s: no event %s", l.Name, l.Pending)
			}
		}
		if made != 5 {
			t.Errorf("%d transfers, want 5", made)
		}
	})

	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: books.NewRegistry()})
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
		if err := cli.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := cli.Start(t.Context(), 20*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		logged := func() map[string]int64 {
			t.Helper()
			stats, err := cli.LogStats(t.Context(), time.Time{})
			if err != nil {
				t.Fatal(err)
			}
			return stats
		}

		// posting is not built yet: a ledger's command is refused by name, and
		// nothing is written that no balance knows of
		for _, cmd := range commands {
			ledger := "Payouts"
			if cmd.LoomCommand() == "PostPurchase" {
				ledger = "Credits"
			}
			err := cli.Dispatch(t.Context(), cmd)
			if err == nil || !strings.Contains(err.Error(), cmd.LoomCommand()+": ledger "+ledger+" is declared") {
				t.Fatalf("%s: got %v", cmd.LoomCommand(), err)
			}
		}
		// and it takes the event with it that a policy answered
		err = cli.Dispatch(t.Context(), &booksgen.Approve{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: p}, Org: org, Payee: payee, Amount: 5})
		if err == nil || !strings.Contains(err.Error(), "PostPay: ledger Payouts is declared") {
			t.Fatalf("an approval whose transfer is refused: got %v", err)
		}
		if now := logged(); len(now) != 0 {
			t.Fatalf("the refused commands left in the log: %v", now)
		}
		// what has no ledger works as in any service, and shows in the log
		if err := cli.Dispatch(t.Context(), &booksgen.MarkPaid{CommandBase: loom.CommandBase{Namespace: "eu", AggregateID: p}}); err != nil {
			t.Fatal(err)
		}
		if now := logged(); len(now) != 1 || now["PaymentPaid"] != 1 {
			t.Fatalf("the log holds %v, want one PaymentPaid", now)
		}
	})
}
