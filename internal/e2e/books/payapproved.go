package books

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// PayApproved implements loomgen.PayApprovedReactions. Yours to edit.
type PayApproved struct{}

func (h *PayApproved) OnPaymentApproved(ctx context.Context, evt *loom.Event, data *loomgen.PaymentApproved) (loom.Commands, error) {
	return loom.Issue(&loomgen.PostPay{
		Namespace: evt.Namespace, TransferID: evt.AggregateID,
		Org: loomgen.PayoutsOrg(data.Org), Payee: loomgen.PayoutsPayee(data.Payee),
		Amount: data.Amount, Unit: "USD", PaymentID: evt.AggregateID,
	})
}
