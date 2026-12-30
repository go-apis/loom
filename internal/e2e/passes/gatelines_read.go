package passes

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/passes/loomgen"
)

// GateLinesRead implements loomgen.GateLinesRead: one output for each row, in their order.
// Read what else it needs with loom.GetRecord, loom.GetEntity, loom.Load
// and the Query reads, on ctx. Yours to edit.
type GateLinesRead struct{}

func (h *GateLinesRead) GateLines(ctx context.Context, rows []loom.ReadRow[loomgen.Gate], args *loomgen.GateLinesArgs) ([]*loomgen.GateLine, error) {
	out := make([]*loomgen.GateLine, len(rows))
	for i, row := range rows {
		out[i] = &loomgen.GateLine{Gate: row.State.Gate, Version: int64(row.Version)}
	}
	return out, nil
}
