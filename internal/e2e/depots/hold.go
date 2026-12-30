package depots

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/depots/loomgen"
)

// Hold implements loomgen.HoldHandlers. Yours to edit — loom generate never
// rewrites this file.
type Hold struct{}

func (h *Hold) PlaceHold(ctx context.Context, state *loomgen.Hold, cmd *loomgen.PlaceHold) (loom.Events, error) {
	return loom.Events{&loomgen.HoldPlaced{ShipmentId: cmd.ShipmentId}}, nil
}
