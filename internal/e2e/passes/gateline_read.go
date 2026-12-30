package passes

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/passes/loomgen"
)

// GateLineRead implements loomgen.GateLineRead: the output of the one row the caller named, nil when there is none.
// Read what else it needs with loom.GetRecord, loom.GetEntity, loom.Load
// and the Query reads, on ctx. Yours to edit.
type GateLineRead struct{}

func (h *GateLineRead) GateLine(ctx context.Context, row loom.ReadRow[loomgen.Gate], args *loomgen.GateLineArgs) (*loomgen.GateLine, error) {
	return &loomgen.GateLine{Gate: row.State.Gate, Version: int64(row.Version)}, nil
}
