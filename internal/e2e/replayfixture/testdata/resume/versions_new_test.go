package loom_test

import (
	"context"
	"errors"
	"os"

	"github.com/go-apis/loom"
)

// declareVersions makes the scenario version 1 of a build whose loops are at 2.
// All that the store holds began at 1, so what version 2 does would show in the
// comparison. New deliveries begin at the current version, so the processes stay
// at 1 and carry 2. (TestWorkflowVersionUpgrade has them at 2. Here Loom
// would write under a mutex that others wait for, and that stops a bubble's clock.)
// LOOM_RESUME_VERSIONS=none leaves the scenario as it is.
func declareVersions(reg *loom.Registry) {
	if os.Getenv("LOOM_RESUME_VERSIONS") == "none" {
		return
	}
	wrong := errors.New("version 2 was given work of version 1")
	for _, a := range reg.Aggregates {
		newer := func(context.Context) ([]loom.Command, error) { return nil, wrong }
		a.Version, a.Looks, a.Look = 2, map[int]loom.LookFunc{1: a.Look, 2: newer}, newer
	}
	for _, p := range reg.Processes {
		p.Version, p.Carried = 1, []loom.ReactionDef{{Version: 2, Events: p.Events, Effects: []string{"renamed"},
			React: func(context.Context, *loom.Event) ([]loom.Command, error) { return nil, wrong }}}
	}
}
