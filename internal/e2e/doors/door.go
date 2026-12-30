package doors

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/doors/loomgen"
)

// Door implements loomgen.DoorHandlers. Yours to edit — loom generate never
// rewrites this file.
type Door struct{}

func (h *Door) HangDoor(ctx context.Context, state *loomgen.Door, cmd *loomgen.HangDoor) (loom.Events, error) {
	return loom.Events{&loomgen.DoorHung{Site: cmd.Site, DoorNumber: cmd.DoorNumber, Keeper: cmd.Keeper, Label: cmd.Label}}, nil
}

func (h *Door) LabelDoor(ctx context.Context, state *loomgen.Door, cmd *loomgen.LabelDoor) (loom.Events, error) {
	return loom.Events{&loomgen.DoorLabelled{Label: cmd.Label}}, nil
}

func (h *Door) RemoveLabel(ctx context.Context, state *loomgen.Door, cmd *loomgen.RemoveLabel) (loom.Events, error) {
	return loom.Events{&loomgen.DoorLabelled{}}, nil
}
