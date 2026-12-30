package doors

import (
	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/doors/loomgen"
)

// NewRegistry wires implementations into the generated registry. Yours
// to edit.
func NewRegistry() *loom.Registry {
	impl := loomgen.Impl{}
	impl.Door(&Door{})
	impl.Site(&Site{})
	impl.Badge(&Badge{})
	impl.Permit(&Permit{})
	return loomgen.NewRegistry(impl)
}
