package purchases

import (
	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/purchases/loomgen"
)

// NewRegistry wires implementations into the generated registry. Yours
// to edit.
func NewRegistry(hooks Hooks) *loom.Registry {
	impl := loomgen.Impl{}
	impl.Purchase(&Purchase{Hooks: hooks})
	impl.Stock(&Stock{Hooks: hooks})
	return loomgen.NewRegistry(impl)
}
