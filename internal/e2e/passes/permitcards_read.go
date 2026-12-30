package passes

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/passes/loomgen"
)

// PermitCardsRead implements loomgen.PermitCardsRead: one output for each row, in their order.
// Read what else it needs with loom.GetRecord, loom.GetEntity, loom.Load
// and the Query reads, on ctx. Yours to edit.
type PermitCardsRead struct{}

func (h *PermitCardsRead) PermitCards(ctx context.Context, rows []loom.ReadRow[loomgen.Permit], args *loomgen.PermitCardsArgs) ([]*loomgen.PermitCard, error) {
	out := make([]*loomgen.PermitCard, len(rows))
	for i, row := range rows {
		var err error
		if out[i], err = card(ctx, row, ""); err != nil {
			return nil, err
		}
	}
	return out, nil
}
