package passes

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/passes/loomgen"
)

// RecentPassagesRead implements loomgen.RecentPassagesRead: one output for each row, in their order.
// Read what else it needs with loom.GetRecord, loom.GetEntity, loom.Load
// and the Query reads, on ctx. Yours to edit.
type RecentPassagesRead struct{}

func (h *RecentPassagesRead) RecentPassages(ctx context.Context, rows []loom.ReadRow[loomgen.Passage], args *loomgen.RecentPassagesArgs) ([]*loomgen.PassageLine, error) {
	out := make([]*loomgen.PassageLine, len(rows))
	for i, row := range rows {
		holder, err := holderCard(ctx, row.Namespace, row.State.HolderId)
		if err != nil {
			return nil, err
		}
		s := row.State
		out[i] = &loomgen.PassageLine{At: s.At, Gate: s.Gate, Zone: s.Zone, Label: args.Prefix + s.Gate + "/" + string(s.Zone), Holder: holder, Tags: s.Tags}
		if s.Note != "" {
			out[i].Note = &s.Note
		}
		if s.Tip != "" {
			out[i].Tip = &s.Tip
		}
	}
	return out, nil
}
