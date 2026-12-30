package billing

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/billing/loomgen"
)

// PaymentTerms implements loomgen.PaymentTermsHandlers (a record: mutate
// state, optionally announce events). Yours to edit.
type PaymentTerms struct{}

func (h *PaymentTerms) SetPaymentTerms(ctx context.Context, state *loomgen.PaymentTerms, cmd *loomgen.SetPaymentTerms) (loom.Events, error) {
	if state.Days == cmd.Days {
		return loom.NoChange()
	}
	state.Days = cmd.Days
	return loom.Emit(&loomgen.PaymentTermsSet{Days: cmd.Days})
}
