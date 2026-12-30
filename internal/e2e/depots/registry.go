package depots

import (
	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/depots/loomgen"
)

// NewRegistry wires implementations into the generated registry. Yours
// to edit.
func NewRegistry() *loom.Registry {
	impl := loomgen.Impl{}
	impl.Hold(&Hold{})
	impl.Shipment(&Shipment{})
	impl.Crate(&Crate{})
	impl.Grant(&Grant{})
	impl.Label(&Label{})
	impl.Permit(&Permit{})
	return loomgen.NewRegistry(impl)
}
