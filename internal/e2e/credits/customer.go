package credits

import (
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/credits/loomgen"
)

// Customer implements loomgen.CustomerHandlers. Yours to edit — loom generate never
// rewrites this file.
type Customer struct{}

// apply is the balance and the entries after one more entry, and false if it was
// applied before.
func apply(state *loomgen.Customer, entry uuid.UUID, moved int64) (balance int64, applied []uuid.UUID, isNew bool) {
	if slices.Contains(state.Applied, entry) {
		return 0, nil, false
	}
	return state.Balance + moved, append(slices.Clone(state.Applied), entry), true
}

func (h *Customer) Grant(ctx context.Context, state *loomgen.Customer, cmd *loomgen.Grant) (loom.Events, error) {
	if cmd.Amount <= 0 {
		return nil, fmt.Errorf("a grant is above zero, not %d", cmd.Amount)
	}
	balance, applied, isNew := apply(state, cmd.EntryId, cmd.Amount)
	if !isNew {
		return loom.NoChange()
	}
	return loom.Emit(&loomgen.CreditsGranted{EntryId: cmd.EntryId, Moved: cmd.Amount, Balance: balance, Applied: applied})
}

func (h *Customer) Spend(ctx context.Context, state *loomgen.Customer, cmd *loomgen.Spend) (loom.Events, error) {
	balance, applied, isNew := apply(state, cmd.EntryId, -cmd.Price)
	switch {
	case !isNew:
		return loom.NoChange()
	case cmd.Price < 0:
		return nil, fmt.Errorf("a price is not below zero: %d", cmd.Price)
	case balance < 0:
		return nil, fmt.Errorf("the customer has %d credits, and %d are asked", state.Balance, cmd.Price)
	}
	return loom.Emit(&loomgen.CreditsSpent{EntryId: cmd.EntryId, Moved: -cmd.Price, Balance: balance, Applied: applied})
}

func (h *Customer) Correct(ctx context.Context, state *loomgen.Customer, cmd *loomgen.Correct) (loom.Events, error) {
	balance, applied, isNew := apply(state, cmd.EntryId, cmd.Amount)
	switch {
	case !isNew:
		return loom.NoChange()
	case balance < 0:
		return nil, fmt.Errorf("the customer has %d credits, and a correction takes %d", state.Balance, -cmd.Amount)
	}
	return loom.Emit(&loomgen.CreditsCorrected{EntryId: cmd.EntryId, Moved: cmd.Amount, Balance: balance, Applied: applied})
}

func (h *Customer) ClawBack(ctx context.Context, state *loomgen.Customer, cmd *loomgen.ClawBack) (loom.Events, error) {
	if cmd.Amount <= 0 {
		return nil, fmt.Errorf("what is taken back is above zero, not %d", cmd.Amount)
	}
	// state has what the commands before this one in the dispatch did
	taken := min(cmd.Amount, state.Balance)
	balance, applied, isNew := apply(state, cmd.EntryId, -taken)
	if !isNew {
		return loom.NoChange()
	}
	return loom.Emit(&loomgen.CreditsClawedBack{
		EntryId: cmd.EntryId, GrantId: cmd.GrantId, Asked: cmd.Amount, Moved: -taken, Balance: balance, Applied: applied,
	})
}
