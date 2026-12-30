package passes

import (
	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/passes/loomgen"
)

// NewRegistry wires implementations into the generated registry. Yours
// to edit.
func NewRegistry() *loom.Registry {
	impl := loomgen.Impl{}
	impl.Gate(&Gate{})
	impl.GateLineRead(&GateLineRead{})
	impl.GateLinesRead(&GateLinesRead{})
	impl.Holder(&Holder{})
	impl.Permit(&Permit{})
	impl.PermitCardRead(&PermitCardRead{})
	impl.PermitCardStrictRead(&PermitCardStrictRead{})
	impl.PermitCardsRead(&PermitCardsRead{})
	impl.RecentPassagesRead(&RecentPassagesRead{})
	return loomgen.NewRegistry(impl)
}
