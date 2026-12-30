package depots

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/depots/loomgen"
)

// Label implements loomgen.LabelHandlers. Yours to edit — loom generate never
// rewrites this file.
type Label struct{}

func (h *Label) SaveLabel(ctx context.Context, state *loomgen.Label, cmd *loomgen.SaveLabel) (loom.Events, error) {
	return loom.Events{&loomgen.LabelSaved{Ref: cmd.Ref, Marker: cmd.Marker, DueAt: cmd.DueAt, Count: cmd.Count, Done: cmd.Done, Note: cmd.Note}}, nil
}
