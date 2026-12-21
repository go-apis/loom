package gen

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-apis/loom/sdl"
)

func TestGenerationPlan(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{Dir: dir, Module: "example.com/shop", Package: "shop", SplitGenerated: true}
	s, err := sdl.Parse("service shop\nenum Status { open closed }")
	if err != nil {
		t.Fatal(err)
	}
	plan, err := Plan(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	files, err := Render(s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if stale, missing, err := plan.Check(); err != nil || len(stale) != 0 || len(missing) != len(files) {
		t.Fatal(stale, missing, err)
	}
	for path, body := range files {
		got, ok := plan.File(path)
		if !ok || !bytes.Equal(body, got) {
			t.Fatal(path)
		}
		got[0] = '!'
	}
	stub := filepath.Join(dir, "registry.go")
	if _, ok := plan.File(stub); ok {
		t.Fatal("stub is not owned")
	}
	if _, err := plan.Apply(); err != nil {
		t.Fatal(err)
	}
	for path, body := range files {
		got, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(body, got) {
			t.Fatal(path, err)
		}
	}
	path := filepath.Join(dir, "loomgen", "loom_gen.go")
	if err := os.WriteFile(path, []byte("handwritten"), 0644); err != nil {
		t.Fatal(err)
	}
	if stale, missing, err := plan.Check(); err != nil || !slices.Equal(stale, []string{path}) || len(missing) > 0 {
		t.Fatal(stale, missing, err)
	}
	if _, err := plan.Apply(); err == nil {
		t.Fatal("overwrote a later handwritten edit")
	}
}

func BenchmarkGenerationPlan(b *testing.B) {
	var src strings.Builder
	src.WriteString("service shop\n")
	for i := 0; i < 100; i++ {
		fmt.Fprintf(&src, "enum State%d { open closed }\n", i)
	}
	s, err := sdl.Parse(src.String())
	if err != nil {
		b.Fatal(err)
	}
	cfg := Config{Dir: b.TempDir(), Package: "shop", Module: "example.com/shop", SplitGenerated: true}
	if _, err := Generate(s, cfg); err != nil {
		b.Fatal(err)
	}
	for _, mode := range []string{"render-and-check", "plan-and-check"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var stale, missing []string
				if mode == "render-and-check" {
					if _, err := Render(s, cfg); err != nil {
						b.Fatal(err)
					}
					stale, missing, err = Check(s, cfg)
				} else {
					p, e := Plan(s, cfg)
					if e != nil {
						b.Fatal(e)
					}
					stale, missing, err = p.Check()
				}
				if err != nil || len(stale)+len(missing) > 0 {
					b.Fatal(stale, missing, err)
				}
			}
		})
	}
}
