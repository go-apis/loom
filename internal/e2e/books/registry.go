package books

import (
	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/books/loomgen"
)

// NewRegistry wires implementations into the generated registry. Yours
// to edit.
func NewRegistry() *loom.Registry {
	impl := loomgen.Impl{}
	impl.PayApproved(&PayApproved{})
	impl.ClosePayment(&ClosePayment{})
	impl.Payment(&Payment{})
	return loomgen.NewRegistry(impl)
}
