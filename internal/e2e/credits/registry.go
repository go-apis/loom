package credits

import (
	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/credits/loomgen"
)

// NewRegistry wires implementations into the generated registry. Yours
// to edit.
func NewRegistry() *loom.Registry {
	impl := loomgen.Impl{}
	impl.PostCredits(&PostCredits{})
	impl.Customer(&Customer{})
	return loomgen.NewRegistry(impl)
}
