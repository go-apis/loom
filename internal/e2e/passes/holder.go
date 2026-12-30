package passes

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/passes/loomgen"
)

// Holder implements loomgen.HolderHandlers (a record: mutate state, optionally
// announce events). Yours to edit.
type Holder struct{}

func (h *Holder) SaveHolder(ctx context.Context, state *loomgen.Holder, cmd *loomgen.SaveHolder) (loom.Events, error) {
	state.Name, state.Desk = cmd.Name, cmd.Desk
	return nil, nil
}
