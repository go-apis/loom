package depots

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/depots/loomgen"
)

// Permit implements loomgen.PermitHandlers (a record: mutate state, optionally
// announce events). Yours to edit.
type Permit struct{}

func (h *Permit) SavePermit(ctx context.Context, state *loomgen.Permit, cmd *loomgen.SavePermit) (loom.Events, error) {
	state.Serial = cmd.Serial
	return nil, nil
}
