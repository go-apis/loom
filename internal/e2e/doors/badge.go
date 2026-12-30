package doors

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/doors/loomgen"
)

// Badge implements loomgen.BadgeHandlers (a record: mutate state, optionally
// announce events). Yours to edit.
type Badge struct{}

func (h *Badge) NoteBadge(ctx context.Context, state *loomgen.Badge, cmd *loomgen.NoteBadge) (loom.Events, error) {
	state.Note = cmd.Note
	return nil, nil
}

func (h *Badge) SaveBadge(ctx context.Context, state *loomgen.Badge, cmd *loomgen.SaveBadge) (loom.Events, error) {
	state.Code, state.Keeper, state.Note = cmd.Code, cmd.Keeper, cmd.Note
	return nil, nil
}
