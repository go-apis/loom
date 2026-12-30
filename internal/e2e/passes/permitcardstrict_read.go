package passes

import (
	"context"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/passes/loomgen"
)

// PermitCardStrictRead implements loomgen.PermitCardStrictRead: the output of the one row the caller named, nil when there is none.
// Read what else it needs with loom.GetRecord, loom.GetEntity, loom.Load
// and the Query reads, on ctx. Yours to edit.
type PermitCardStrictRead struct{}

func (h *PermitCardStrictRead) PermitCardStrict(ctx context.Context, row loom.ReadRow[loomgen.Permit], args *loomgen.PermitCardStrictArgs) (*loomgen.PermitCard, error) {
	return card(ctx, row, "")
}
