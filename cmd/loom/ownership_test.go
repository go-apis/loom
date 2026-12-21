package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRoadmapOwnershipReports(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "reader.loom")
	const src = `service reader
consume a.Created { count: int }
consume b.Created { count: int }
entity Counts { count: int }
projection tally -> Counts { on b.Created }
`
	if err := os.WriteFile(path, []byte(src), 0600); err != nil {
		t.Fatal(err)
	}
	check := func(t *testing.T, diagnostic string, out *bytes.Buffer) {
		t.Helper()
		for _, part := range []string{"reader.loom:3:", "a.Created", "b.Created"} {
			if !strings.Contains(diagnostic, part) {
				t.Errorf("diagnostic %q missing %q", diagnostic, part)
			}
		}
		if out.Len() != 0 {
			t.Errorf("unexpected report: %s", out)
		}
	}
	t.Run("graph", func(t *testing.T) {
		var out bytes.Buffer
		err := runGraph([]string{"--format", "json", dir}, &out)
		if err == nil {
			t.Fatalf("expected ambiguous input error, got %s", &out)
		}
		check(t, err.Error(), &out)
	})
	for _, side := range []string{"old", "new"} {
		t.Run(side, func(t *testing.T) {
			old, next := salesFixture, salesFixture
			if side == "old" {
				old = dir
			} else {
				next = dir
			}
			var out, diag bytes.Buffer
			status := runCompat([]string{"--old", old, "--new", next, "--format", "json"}, &out, &diag)
			if status != 2 || !strings.Contains(diag.String(), side+" input") {
				t.Errorf("status %d, stderr %q", status, &diag)
			}
			check(t, diag.String(), &out)
		})
	}
}
