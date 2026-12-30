package passes

import (
	"context"

	"github.com/google/uuid"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/passes/loomgen"
)

// Gate implements loomgen.GateHandlers. Yours to edit — loom generate never
// rewrites this file.
type Gate struct{}

func (h *Gate) Pass(ctx context.Context, state *loomgen.Gate, cmd *loomgen.Pass) (loom.Events, error) {
	return loom.Events{&loomgen.Passed{PassageId: uuid.New(), At: cmd.At, Gate: cmd.Gate, Keeper: cmd.Keeper, Relief: cmd.Relief, Zone: cmd.Zone, Tags: cmd.Tags, Note: cmd.Note, Tip: cmd.Tip, HolderId: cmd.HolderId}}, nil
}
