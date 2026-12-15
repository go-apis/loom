package solo

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/solo/loomgen"
)

// Lamp implements loomgen.LampHandlers. Yours to edit — loom generate never
// rewrites this file.
type Lamp struct{}

func (h *Lamp) CheckLamp(ctx context.Context, state *loomgen.Lamp, cmd *loomgen.CheckLamp) ([]loom.DomainEvent, error) {
	return []loom.DomainEvent{&loomgen.LampChecked{Checks: state.Checks + 1}}, nil
}

func (h *Lamp) LightLamp(ctx context.Context, state *loomgen.Lamp, cmd *loomgen.LightLamp) ([]loom.DomainEvent, error) {
	if state.Lit {
		return nil, nil
	}
	return []loom.DomainEvent{&loomgen.LampLit{Lit: true}}, nil
}
