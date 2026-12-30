package billing

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/billing/loomgen"
)

// PostLedger implements loomgen.PostLedgerReactions. Yours to edit.
type PostLedger struct{}

func (h *PostLedger) OnInvoicePaid(ctx context.Context, evt *loom.Event, data *loomgen.InvoicePaid) (loom.Commands, error) {
	// in the transaction of InvoicePaid: both are recorded, or neither is.
	// An invoice is paid once, so its id names the transfer
	return loom.Issue(&loomgen.PostPayment{
		Namespace:  evt.Namespace,
		TransferID: evt.AggregateID,
		Customer:   loomgen.PaymentsCustomer(data.CustomerId),
		Amount:     data.AmountCents,
		Unit:       data.Currency,
		At:         data.PaidAt,
		InvoiceID:  evt.AggregateID,
	})
}
