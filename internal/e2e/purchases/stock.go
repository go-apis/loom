package purchases

import (
	"context"
	"fmt"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/purchases/loomgen"
)

// Stock implements loomgen.StockHandlers (a record: mutate state, optionally
// announce events). Yours to edit.
type Stock struct{ Hooks Hooks }

func (h *Stock) ReserveStock(ctx context.Context, state *loomgen.Stock, cmd *loomgen.ReserveStock) (loom.Events, error) {
	if h.Hooks.Reserving != nil {
		if err := h.Hooks.Reserving(cmd); err != nil {
			return nil, err
		}
	}
	if state.OnHand < cmd.Quantity {
		return nil, fmt.Errorf("reserving %d: %w", cmd.Quantity, &Refusal{Code: "OUT_OF_STOCK", Reason: fmt.Sprintf("only %d on hand", state.OnHand)})
	}
	state.OnHand -= cmd.Quantity
	return nil, nil
}

func (h *Stock) SetStock(ctx context.Context, state *loomgen.Stock, cmd *loomgen.SetStock) (loom.Events, error) {
	state.Sku, state.OnHand, state.Ledger = cmd.Sku, cmd.OnHand, cmd.Ledger
	return nil, nil
}
