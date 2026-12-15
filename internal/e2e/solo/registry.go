package solo

import (
	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/solo/loomgen"
)

// NewRegistry wires implementations into the generated registry. Yours
// to edit.
func NewRegistry() *loom.Registry {
	impl := loomgen.Impl{Look: &Look{}}
	impl.ScheduleFinish(&ScheduleFinish{})
	impl.RecordOnFinish(&RecordOnFinish{})
	impl.Job(&Job{})
	impl.Lamp(&Lamp{})
	return loomgen.NewRegistry(impl)
}
