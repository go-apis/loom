package passes

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/passes/loomgen"
)

// Permit implements loomgen.PermitHandlers (a record: mutate state, optionally
// announce events). Yours to edit.
type Permit struct{}

func (h *Permit) SavePermit(ctx context.Context, state *loomgen.Permit, cmd *loomgen.SavePermit) (loom.Events, error) {
	state.Code, state.Keeper, state.HolderId, state.Zones, state.Layout = cmd.Code, cmd.Keeper, cmd.HolderId, cmd.Zones, cmd.Layout
	state.Pin, state.Seal = cmd.Pin, cmd.Seal
	return nil, nil
}
