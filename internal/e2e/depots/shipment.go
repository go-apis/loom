package depots

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/depots/loomgen"
)

// Shipment implements loomgen.ShipmentHandlers. Yours to edit — loom generate never
// rewrites this file.
type Shipment struct{}

func (h *Shipment) MoveShipment(ctx context.Context, state *loomgen.Shipment, cmd *loomgen.MoveShipment) (loom.Events, error) {
	return loom.Events{&loomgen.ShipmentMoved{Region: cmd.Region}}, nil
}

func (h *Shipment) SaveShipment(ctx context.Context, state *loomgen.Shipment, cmd *loomgen.SaveShipment) (loom.Events, error) {
	return loom.Events{&loomgen.ShipmentSaved{
		Ref: cmd.Ref, DepotId: cmd.DepotId, Region: cmd.Region, Status: cmd.Status,
		Tags: cmd.Tags, ClosedAt: cmd.ClosedAt, ValueCents: cmd.ValueCents,
	}}, nil
}
