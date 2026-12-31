package purchases

import (
	"context"
	"fmt"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/purchases/loomgen"
)

// Hooks are what a test does from inside the handlers. A nil one does
// nothing.
type Hooks struct {
	Placing   func(*loomgen.PlacePurchase) error
	Reserving func(*loomgen.ReserveStock) error
}

// Refusal is an application's own error, with a code for the client.
type Refusal struct{ Code, Reason string }

func (r *Refusal) Error() string { return r.Reason }

// Extensions is what the client is told beside the message.
func (r *Refusal) Extensions() map[string]any { return map[string]any{"code": r.Code} }

// Purchase implements loomgen.PurchaseHandlers. Yours to edit — loom generate never
// rewrites this file.
type Purchase struct{ Hooks Hooks }

// PlacePurchase places a purchase once: placing it again changes nothing.
func (h *Purchase) PlacePurchase(ctx context.Context, state *loomgen.Purchase, cmd *loomgen.PlacePurchase) (loom.Events, error) {
	if h.Hooks.Placing != nil {
		if err := h.Hooks.Placing(cmd); err != nil {
			return nil, fmt.Errorf("placing %s: %w", cmd.Title, err)
		}
	}
	if state.Title != "" {
		return nil, nil
	}
	return loom.Events{&loomgen.PurchasePlaced{Title: cmd.Title, Priority: cmd.Priority, Lines: cmd.Lines, Attrs: cmd.Attrs, Document: cmd.Document, PriceCents: cmd.PriceCents, Buyer: cmd.Buyer}}, nil
}

func (h *Purchase) RenamePurchase(ctx context.Context, state *loomgen.Purchase, cmd *loomgen.RenamePurchase) (loom.Events, error) {
	return loom.Events{&loomgen.PurchaseRenamed{Title: cmd.Title}}, nil
}

func (h *Purchase) ReassignPurchase(ctx context.Context, state *loomgen.Purchase, cmd *loomgen.ReassignPurchase) (loom.Events, error) {
	return loom.Events{&loomgen.PurchaseReassigned{Buyer: cmd.Buyer}}, nil
}
