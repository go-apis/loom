package project

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestProjectLoad(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0644); err != nil {
			t.Fatal(err)
		}
	}
	write("loom.yml", "schema: '*.loom'\ntarget: sqlite\nsplit_generated: true\n")
	stop := errors.New("not staged")
	if _, err := ForGeneration(dir, func(root string, c Config) error {
		if root != dir || c.Module != "" || c.Schema != "*.loom" {
			t.Fatalf("unexpected preflight: %s %+v", root, c)
		}
		return stop
	}); !errors.Is(err, stop) {
		t.Fatalf("read before preflight: %v", err)
	}
	write("b.loom", "enum Status += { done }")
	write("a.loom", "service shop\nenum Status { pending }")
	p, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	if p.Root != dir || p.Schema.Service != "shop" || p.Schema.Enums[0].Values[1] != "done" {
		t.Fatal(p)
	}
	write("go.mod", "module example.org/shop\n")
	p, err = ForGeneration(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if p.Config.Module != "example.org/shop" || p.Config.Target != "sqlite" || !p.Config.SplitGenerated {
		t.Fatal(p.Config)
	}
	for _, extra := range []string{"target: unknown", "layout: invalid"} {
		write("loom.yml", "schema: '*.loom'\n"+extra)
		if _, err := ForGeneration(dir, nil); err == nil {
			t.Errorf("accepted %s", extra)
		}
	}
}
func TestProjectLoadDiagnosticPolicy(t *testing.T) {
	for _, raw := range []string{"schema: a\nfuture: ok", "schema: a\n---\nschema: b", "schema: a\nwire: impl"} {
		if _, err := decode([]byte(raw), false); err != nil {
			t.Fatal(err)
		}
		if _, err := DiagnosticConfig([]byte(raw)); err == nil {
			t.Errorf("diagnostics accepted %q", raw)
		}
	}
}

func TestProjectLoadLiteralRoot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "shop[1]")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.loom"), []byte("service shop"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadSchema(dir, "*.loom"); err != nil {
		t.Fatal(err)
	}
}
