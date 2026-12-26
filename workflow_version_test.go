package loom

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

// Until the version of an instance and of a delivery is recorded, a client
// refuses to run a later version's code on what began at 1.
func TestWorkflowVersionsNotKeptApartAreRefused(t *testing.T) {
	look := func(context.Context) ([]Command, error) { return nil, nil }
	carries := map[int]LookFunc{1: look, 2: look}
	for _, tc := range []struct {
		name string
		reg  Registry
		want string
	}{
		{"undeclared", Registry{Aggregates: []*AggregateDef{{Name: "Item", Look: look, Deadlines: []DeadlineDef{{Name: "stale"}}}}, Processes: []*ReactorDef{{Name: "notify"}}}, ""},
		{"at 1, carrying 2", Registry{
			Aggregates: []*AggregateDef{{Name: "Item", Look: look, Version: 1, Looks: carries, Deadlines: []DeadlineDef{{Name: "stale", Versions: []int{1}}}}},
			Processes:  []*ReactorDef{{Name: "notify", Version: 1, Carried: []ReactionDef{{Version: 2}}}},
		}, ""},
		{"a loop at 2", Registry{Aggregates: []*AggregateDef{{Name: "Item", Look: look, Version: 2, Looks: carries}}}, "aggregate Item begins at @v(2)"},
		{"a deadline of 2", Registry{Aggregates: []*AggregateDef{{Name: "Item", Look: look, Version: 1, Looks: carries, Deadlines: []DeadlineDef{{Name: "stale", Versions: []int{2}}}}}}, "deadline stale is not for version 1"},
		{"a process at 2", Registry{Processes: []*ReactorDef{{Name: "notify", Version: 2}}}, "process notify begins at @v(2)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.reg.Service = "shop"
			c, err := New(Config{SQLitePath: filepath.Join(t.TempDir(), "shop.db"), Registry: &tc.reg})
			if err == nil {
				defer c.Close(context.Background())
			}
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}
