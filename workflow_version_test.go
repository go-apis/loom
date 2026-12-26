package loom

import (
	"context"
	"path/filepath"
	"testing"
)

// A loop and a process may begin at any version, and carry a later one.
func TestWorkflowVersionsMayBeginAnywhere(t *testing.T) {
	look := func(context.Context) ([]Command, error) { return nil, nil }
	carries := map[int]LookFunc{1: look, 2: look}
	for _, tc := range []struct {
		name string
		reg  Registry
	}{
		{"undeclared", Registry{Aggregates: []*AggregateDef{{Name: "Item", Look: look, Deadlines: []DeadlineDef{{Name: "stale"}}}}, Processes: []*ReactorDef{{Name: "notify"}}}},
		{"at 1, carrying 2", Registry{
			Aggregates: []*AggregateDef{{Name: "Item", Look: look, Version: 1, Looks: carries, Deadlines: []DeadlineDef{{Name: "stale", Versions: []int{1}}}}},
			Processes:  []*ReactorDef{{Name: "notify", Version: 1, Carried: []ReactionDef{{Version: 2}}}},
		}},
		{"a loop at 2", Registry{Aggregates: []*AggregateDef{{Name: "Item", Look: look, Version: 2, Looks: carries}}}},
		{"a deadline of 2", Registry{Aggregates: []*AggregateDef{{Name: "Item", Look: look, Version: 1, Looks: carries, Deadlines: []DeadlineDef{{Name: "stale", Versions: []int{2}}}}}}},
		{"a process at 2", Registry{Processes: []*ReactorDef{{Name: "notify", Version: 2}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.reg.Service = "shop"
			c, err := New(Config{SQLitePath: filepath.Join(t.TempDir(), "shop.db"), Registry: &tc.reg})
			if err == nil {
				defer c.Close(context.Background())
			}
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}
