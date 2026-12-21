package main

import (
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestSplitGenerated(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0644); err != nil {
			t.Fatal(err)
		}
	}
	write("loom.yml", "schema: shop.loom\nmodule: example.com/shop\npackage: shop\nsplit_generated: true\n")
	generate := func(src string) map[string]string {
		t.Helper()
		write("shop.loom", "service shop\n"+src)
		for _, args := range [][]string{{"--dir", dir}, {"--dir", dir, "--check"}} {
			if err := runGenerate(args, io.Discard); err != nil {
				t.Fatal(err)
			}
		}
		files := map[string]string{}
		paths, err := filepath.Glob(filepath.Join(dir, "loomgen", "*_gen.*"))
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range paths {
			b, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			files[filepath.Base(p)] = string(b)
		}
		return files
	}
	const base = `entity User @table { name: string }`
	const cart = `entity Cart @table { items: int }`
	const order = `entity Order @table { total: int }`
	before := generate(base)
	left := generate(cart + "\n" + base)
	right := generate(base + "\n" + order)
	merged := generate(cart + "\n" + base + "\n" + order)
	for file, body := range before {
		if left[file] != body || right[file] != body || merged[file] != body {
			t.Errorf("independent branches should not rewrite %s", file)
		}
	}
	for file, body := range merged {
		if left[file] != body && right[file] != body {
			t.Errorf("merge needs regeneration of %s", file)
		}
	}
	if len(merged) != len(before)+4 {
		t.Errorf("expected a separate Go and SQL file per addition, got %d new files", len(merged)-len(before))
	}
}
