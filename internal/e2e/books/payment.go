package books

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// Payment implements loomgen.PaymentHandlers. Yours to edit — loom generate never
// rewrites this file.
type Payment struct{}

func (h *Payment) Approve(ctx context.Context, state *loomgen.Payment, cmd *loomgen.Approve) (loom.Events, error) {
	return loom.Emit(&loomgen.PaymentApproved{Org: cmd.Org, Payee: cmd.Payee, Amount: cmd.Amount})
}

func (h *Payment) MarkPaid(ctx context.Context, state *loomgen.Payment, cmd *loomgen.MarkPaid) (loom.Events, error) {
	return loom.Emit(&loomgen.PaymentPaid{Paid: true})
}
