package migratecli

import (
	"bytes"
	"testing"

	"github.com/go-apis/loom"
)

// Malformed or newer catalog results must never authorize a write.
func TestRoadmapMigratecliIncompleteChecks(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  string
		changes []loom.MigrationChange
	}{
		{"absent changes", "current", nil},
		{"unknown status", "unknown", []loom.MigrationChange{}},
		{"pending without findings", "pending", []loom.MigrationChange{}},
		{"unknown action", "pending", []loom.MigrationChange{{Object: "customer", Action: "replace_table"}}},
		{"missing object", "pending", []loom.MigrationChange{{Action: "create_table"}}},
		{"contradictory status", "current", []loom.MigrationChange{{Object: "customer", Action: "review"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := loom.MigrationPlan{Service: "orders", Engine: "sqlite", Status: tc.status, Changes: tc.changes}
			if canApply(p) {
				t.Fatal("incomplete catalog authorized apply")
			}
			var out bytes.Buffer
			if err := writeReport(&out, "verify", p); err == nil || out.Len() == 0 {
				t.Fatal("verify must emit the findings and fail")
			}
		})
	}
}
