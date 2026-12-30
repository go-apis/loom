package depots

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/depots/loomgen"
)

// Crate implements loomgen.CrateHandlers. Yours to edit — loom generate never
// rewrites this file.
type Crate struct{}

func (h *Crate) SaveCrate(ctx context.Context, state *loomgen.Crate, cmd *loomgen.SaveCrate) (loom.Events, error) {
	return loom.Events{&loomgen.CrateSaved{Ref: cmd.Ref, Serial: cmd.Serial, Batches: cmd.Batches, Seal: cmd.Seal}}, nil
}

func (h *Crate) SealCrate(ctx context.Context, state *loomgen.Crate, cmd *loomgen.SealCrate) (loom.Events, error) {
	return loom.Events{&loomgen.CrateSealed{Seal: cmd.Seal}}, nil
}
