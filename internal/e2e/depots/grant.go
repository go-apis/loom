package depots

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/depots/loomgen"
)

// Grant implements loomgen.GrantHandlers (a record: mutate state, optionally
// announce events). Yours to edit.
type Grant struct{}

func (h *Grant) SaveGrant(ctx context.Context, state *loomgen.Grant, cmd *loomgen.SaveGrant) (loom.Events, error) {
	state.DepotId, state.Status, state.Members = cmd.DepotId, cmd.Status, cmd.Members
	return nil, nil
}
