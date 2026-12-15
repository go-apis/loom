package solo

import (
	"context"
	"sync"

	"github.com/go-apis/loom"

	"github.com/go-apis/loom/internal/e2e/solo/loomgen"
)

// Look implements loomgen.Look — each @loop aggregate's recurring look.
// loom calls the aggregate's method on an interval and waits between
// calls (the wait is built in); return commands to dispatch, or none
// while there is nothing to do yet. Yours to edit.
type Look struct{}

var (
	lookMu sync.Mutex
	looks  = map[string]int{}
)

// LampLooks is how many times the loop has looked at the lamp.
func LampLooks(id string) int {
	lookMu.Lock()
	defer lookMu.Unlock()
	return looks[id]
}

// a lit lamp is checked on every look, forever: there is always more
// for the loop to do, proving it carries on after a restart.
func (l *Look) LookLamp(ctx context.Context) ([]loom.Command, error) {
	told := loom.LookingAt(ctx)
	lookMu.Lock()
	looks[told.ID.String()]++
	lookMu.Unlock()
	state, version, err := loom.Load(ctx, "Lamp", told.Namespace, told.ID)
	if err != nil {
		return nil, err
	}
	if version == 0 || !state.(*loomgen.Lamp).Lit {
		return nil, nil
	}
	return []loom.Command{&loomgen.CheckLamp{CommandBase: loom.CommandBase{Namespace: told.Namespace, AggregateID: told.ID}}}, nil
}
