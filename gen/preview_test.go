package gen

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-apis/loom/sdl"
)

func TestGenerationPreviewOwnership(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Dir: dir, Module: "example.com/shop", Package: "shop"}
	s, err := sdl.Parse("service shop\nenum Status { open closed }")
	if err != nil {
		t.Fatal(err)
	}
	p, err := Plan(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	changes, err := p.Preview()
	if err != nil || len(changes) == 0 {
		t.Fatal(len(changes), err)
	}
	for _, c := range changes {
		c.After[0] = '!'
	}
	if _, err := p.Apply(); err != nil {
		t.Fatal(err)
	}
	for _, c := range changes {
		body, err := os.ReadFile(c.Path)
		if err != nil || body[0] == '!' || !bytes.Equal(body[1:], c.After[1:]) {
			t.Fatal(c.Path, err)
		}
	}
	// Moving an implementation must not cause a duplicate stub. Neither
	// preview nor apply should read or prune a symlink as an owned orphan.
	registry := filepath.Join(dir, "registry.go")
	if err := os.Rename(registry, filepath.Join(dir, "custom.go")); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "loomgen", "old_gen.go")
	if err := os.Symlink("loom_gen.go", link); err != nil {
		t.Fatal(err)
	}
	if changes, err := p.Preview(); err != nil || len(changes) != 0 {
		t.Fatal(len(changes), err)
	}
	if _, err := p.Apply(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Readlink(link); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(registry); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if err := os.Symlink("missing.go", registry); err != nil {
		t.Fatal(err)
	}
	if changes, err := p.Preview(); err != nil || len(changes) != 0 {
		t.Fatal(len(changes), err)
	}
	if _, err := p.Apply(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "missing.go")); !os.IsNotExist(err) {
		t.Fatal(err)
	}
}
