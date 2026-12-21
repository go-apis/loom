package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/diagnosticscli"
	"github.com/go-apis/loom/internal/e2e/orders"
	"github.com/go-apis/loom/loomtest"
)

func TestRoadmapDiagnosticsCLI(t *testing.T) {
	file := loomtest.SQLitePath(t)
	args := []string{"--dir", "../../internal/e2e/orders"}
	run := func(args []string, success bool) loom.DiagnosticReport {
		t.Helper()
		var out bytes.Buffer
		err := diagnosticscli.Run(t.Context(), nil, args, &out)
		if (err == nil) != success {
			t.Fatal(err, out.String())
		}
		var d loom.DiagnosticReport
		if err := json.Unmarshal(out.Bytes(), &d); err != nil {
			t.Fatal(err)
		}
		return d
	}
	d := run(args, true)
	if d.Source != "project" || d.Version != 1 || d.Schema != "valid" || d.Readiness != "unknown" || d.Migration != "unknown" ||
		d.Caches != nil || d.Performance != nil || d.Lag != nil || d.Archives.Present != nil {
		t.Fatal(d)
	}
	args = append(args, "--sqlite", file)
	if run(args, false).Migration != "unknown" {
		t.Fatal("missing database should be unknown")
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatal("inspection created missing database")
	}
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE sentinel (i integer)"); err != nil {
		t.Fatal(err)
	}
	d = run(args, true)
	var version int
	if err := db.QueryRow("PRAGMA schema_version").Scan(&version); err != nil || version != 1 || d.Migration != "pending" || d.Readiness != "attention" {
		t.Fatal(err, version, d)
	}
	c, err := loom.New(loom.Config{SQLitePath: file, Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if d := run(append(append([]string(nil), args...), "--require-ready"), false); d.Migration != "current" || d.Readiness != "unknown" {
		t.Fatal(d)
	}
	var bound bytes.Buffer
	// Orders consumes foreign events. SQL cannot establish the bus lag.
	if err := diagnosticscli.Run(t.Context(), c, []string{"--require-ready"}, &bound); err == nil {
		t.Fatal(err, bound.String())
	}
	var live loom.DiagnosticReport
	if err := json.Unmarshal(bound.Bytes(), &live); err != nil || live.Source != "client" || live.Readiness != "unknown" || live.Caches == nil || live.Lag == nil || live.Lag.Unknown != 1 {
		t.Fatal(err, live)
	}
	if err := diagnosticscli.Run(t.Context(), c, args, &bound); err == nil {
		t.Fatal("bound client accepted project or database override")
	}
	if d := run(args, true); d.Migration != "current" || d.Readiness != "unknown" {
		t.Fatal(d)
	}
}

func TestRoadmapDiagnosticsProjectInputs(t *testing.T) {
	dir := t.TempDir()
	write := func(file, data string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, file), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("domain.loom", "service fixture\n")
	write("unused.go", "private-marker: invalid Go source")
	outside := filepath.Join(t.TempDir(), "private-marker.loom")
	if err := os.WriteFile(outside, []byte("service outside"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "escape.loom")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "schema"), 0700); err != nil {
		t.Fatal(err)
	}
	write("schema/00.loom", "service fixture\n")
	write("schema/01.loom", "enum Color { red blue }\n")
	write("broken.loom", "service fixture\nprivate-marker")
	for _, tc := range []struct {
		cfg   string
		valid bool
	}{
		{"schema: domain.loom\ntarget: sqlite", true},
		{"schema: ./schema/", true},
		{"schema: 'dom*.loom'", true},
		{"schema: private-marker.loom", false},
		{"schema: escape.loom", false},
		{"schema: ../private-marker.loom", false},
		{"schema: unused.go", false},
		{"schema: broken.loom", false},
		{"schema: domain.loom\nlayout: private-marker", false},
		{"schema: domain.loom\ntarget: private-marker", false},
		{"schema: domain.loom\n---\nschema: other", false},
		{"schema: domain.loom\nexecute: private-marker", false},
		{"schema: [", false},
	} {
		write("loom.yml", tc.cfg)
		var out bytes.Buffer
		err := diagnosticscli.Run(t.Context(), nil, []string{"--dir", dir}, &out)
		var d loom.DiagnosticReport
		if json.Unmarshal(out.Bytes(), &d) != nil || (err == nil) != tc.valid ||
			(d.Schema == "valid") != tc.valid || strings.Contains(out.String(), "private-marker") || err != nil && strings.Contains(err.Error(), "private-marker") {
			t.Fatalf("config %q: %v, %s", tc.cfg, err, out.String())
		}
	}
	for _, args := range [][]string{{"extra"}, {"--url=private-marker"}, {"--sqlite-list-indexes"}, {"--dir", ""}, {"--sqlite="}, {"--dir", dir, "--dir", dir}} {
		var out bytes.Buffer
		if err := diagnosticscli.Run(t.Context(), nil, args, &out); err == nil || out.Len() != 0 || strings.Contains(err.Error(), "private-marker") {
			t.Fatal("unsafe or accepted arguments", args)
		}
	}
}

// Check the public wire keys independently of the Go report type. A missing
// key and an explicit null have different meanings to consumers.
func TestRoadmapDiagnosticsOfflineJSON(t *testing.T) {
	var out bytes.Buffer
	err := diagnosticscli.Run(t.Context(), nil, []string{"--dir", "../../internal/e2e/orders"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(out.Bytes(), &fields); err != nil {
		t.Fatal(err)
	}
	for key, expected := range map[string]string{
		"version": "1", "source": `"project"`, "readiness": `"unknown"`, "schema": `"valid"`,
		"migration": `"unknown"`, "lag": "null", "performance": "null", "caches": "null",
	} {
		if string(fields[key]) != expected {
			t.Errorf("%s: got %s, want %s", key, fields[key], expected)
		}
	}
	var a map[string]json.RawMessage
	if err := json.Unmarshal(fields["archives"], &a); err != nil || string(a["present"]) != "null" || string(a["last_page"]) != "null" {
		t.Fatal(err, a)
	}
	var steps []string
	if err := json.Unmarshal(fields["next_steps"], &steps); err != nil || len(steps) == 0 {
		t.Fatal(err, steps)
	}
}
