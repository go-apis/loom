package passes

import (
	"context"
	"slices"

	"github.com/google/uuid"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/passes/loomgen"
)

// PermitCardRead implements loomgen.PermitCardRead: the output of the one row the caller named, nil when there is none.
// Read what else it needs with loom.GetRecord, loom.GetEntity, loom.Load
// and the Query reads, on ctx. Yours to edit.
type PermitCardRead struct{}

func (h *PermitCardRead) PermitCard(ctx context.Context, row loom.ReadRow[loomgen.Permit], args *loomgen.PermitCardArgs) (*loomgen.PermitCard, error) {
	if args.Zone != "" && !slices.Contains(row.State.Zones, args.Zone) {
		return nil, nil
	}
	return card(ctx, row, args.Locale)
}

// card is a permit with the holder read beside it.
func card(ctx context.Context, row loom.ReadRow[loomgen.Permit], locale string) (*loomgen.PermitCard, error) {
	out := &loomgen.PermitCard{Code: row.State.Code, Greeting: "Hello", Zones: row.State.Zones, Layout: row.State.Layout, Withheld: row.Hidden}
	if locale == "nl" {
		out.Greeting = "Hallo"
	}
	if row.State.Pin != "" {
		out.Pin = &row.State.Pin
	}
	if row.State.Seal != "" {
		out.Withheld = append(out.Withheld, "a seal that should not be here")
	}
	holder, err := holderCard(ctx, row.Namespace, row.State.HolderId)
	if err != nil {
		return nil, err
	}
	if out.Holder = holder; holder != nil {
		out.Greeting += ", " + holder.Name
	}
	return out, nil
}

// holderCard is nil for a row nobody holds.
func holderCard(ctx context.Context, namespace string, id uuid.UUID) (*loomgen.HolderCard, error) {
	if id == uuid.Nil {
		return nil, nil
	}
	found, err := loom.GetRecord(ctx, "Holder", namespace, id)
	if err != nil {
		return nil, err
	}
	holder, ok := found.(*loomgen.Holder)
	if !ok {
		return nil, nil
	}
	out := &loomgen.HolderCard{Name: holder.Name}
	if holder.Desk != "" {
		out.Desk = &holder.Desk
	}
	return out, nil
}
