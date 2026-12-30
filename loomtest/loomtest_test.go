package loomtest_test

import (
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/billing"
	billinggen "github.com/go-apis/loom/internal/e2e/billing/loomgen"
	"github.com/go-apis/loom/loomtest"
)

func TestAggregateScenarios(t *testing.T) {
	reg := billing.NewRegistry()
	customer := uuid.New()
	base := loom.CommandBase{AggregateID: uuid.New(), Namespace: "t"}

	// happy path: fresh invoice raises
	loomtest.Aggregate(t, reg, "Invoice").
		When(&billinggen.RaiseInvoice{CommandBase: base, CustomerId: customer, AmountCents: 4000, Currency: "USD"}).
		Then(&billinggen.InvoiceRaised{Status: "raised", CustomerId: customer, AmountCents: 4000, Currency: "USD"})

	// convergence: raising an existing invoice is a clean no-op
	loomtest.Aggregate(t, reg, "Invoice").
		Given(&billinggen.InvoiceRaised{Status: "raised", CustomerId: customer, AmountCents: 4000, Currency: "USD"}).
		When(&billinggen.RaiseInvoice{CommandBase: base, CustomerId: customer, AmountCents: 4000, Currency: "USD"}).
		ThenNothing()

	// guard: paying an unraised invoice rejects
	loomtest.Aggregate(t, reg, "Invoice").
		When(&billinggen.MarkInvoicePaid{CommandBase: base}).
		ThenError("cannot pay invoice")
}

func TestReactionScenario(t *testing.T) {
	reg := billing.NewRegistry()
	orderID, customer := uuid.New(), uuid.New()

	// billing raises an invoice for every placed order, reusing its id
	loomtest.Reaction(t, reg, "raiseOnOrder").
		When("t", orderID, &billinggen.OrderPlaced{CustomerId: customer, TotalCents: 4000, Currency: "USD"}).
		Then(&billinggen.RaiseInvoice{
			CommandBase: loom.CommandBase{AggregateID: orderID, Namespace: "t"},
			CustomerId:  customer, AmountCents: 4000, Currency: "USD",
		})
}

// A reaction under test lists through the reader's Query.
func TestReaderQuery(t *testing.T) {
	list := func(r *loomtest.Reader) []loom.Row {
		t.Helper()
		ctx := loom.WithStateReader(t.Context(), r)
		notes, err := loom.QueryRecords(ctx, "Note", loom.Query{Namespace: "t"})
		if err != nil {
			t.Fatal(err)
		}
		things, err := loom.QueryEntities(ctx, "Thing", loom.Query{Namespace: "t"})
		if err != nil {
			t.Fatal(err)
		}
		return append(notes, things...)
	}
	if rows := list(&loomtest.Reader{}); len(rows) != 0 {
		t.Fatalf("an empty reader lists %+v", rows)
	}
	rows := list(&loomtest.Reader{Query: func(name string, q loom.Query) ([]loom.Row, error) {
		return []loom.Row{{ID: name, Namespace: q.Namespace}}, nil
	}})
	if len(rows) != 2 || rows[0].ID != "Note" || rows[1].ID != "Thing" || rows[0].Namespace != "t" {
		t.Fatalf("listed %+v", rows)
	}
}
