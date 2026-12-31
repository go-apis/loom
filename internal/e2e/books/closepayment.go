package books

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// ClosePayment implements loomgen.ClosePaymentReactions. Yours to edit.
type ClosePayment struct{}

func (h *ClosePayment) OnPayoutsSettled(ctx context.Context, evt *loom.Event, data *loomgen.PayoutsSettled) (loom.Commands, error) {
	if data.PaymentId == nil {
		return nil, nil // a transfer without a payment
	}
	return loom.Issue(&loomgen.MarkPaid{CommandBase: loom.CommandBase{Namespace: evt.Namespace, AggregateID: *data.PaymentId}})
}
