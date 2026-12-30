package doors

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/doors/loomgen"
)

// Permit implements loomgen.PermitHandlers (a record: mutate state, optionally
// announce events). Yours to edit.
type Permit struct{}

func (h *Permit) NotePermit(ctx context.Context, state *loomgen.Permit, cmd *loomgen.NotePermit) (loom.Events, error) {
	state.Note = cmd.Note
	return nil, nil
}

func (h *Permit) SavePermit(ctx context.Context, state *loomgen.Permit, cmd *loomgen.SavePermit) (loom.Events, error) {
	state.DoorId, state.Zone, state.Night, state.Keeper, state.Note = cmd.DoorId, cmd.Zone, cmd.Night, cmd.Keeper, cmd.Note
	return nil, nil
}
