package main

import (
	"github.com/go-apis/loom/gen"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProjectLoadExport(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0644); err != nil {
			t.Fatal(err)
		}
	}
	write("shop.loom", "service shop\nenum Status { pending approved }")
	if s, err := graphSchema(dir); err != nil || s.Service != "shop" {
		t.Fatalf("graph fallback: %v %v", s, err)
	}
	write("loom.yml", "schema: shop.loom")
	args := []string{"--dir", dir}
	if err := runEmit(args, "", gen.GraphQL); err != nil {
		t.Fatal(err)
	}
	if err := runEmit(append(args, "--check"), "", gen.GraphQL); err != nil {
		t.Fatal(err)
	}
	write("loom.yml", "module: example.org/shop")
	if err := runEmit(args, "", gen.GraphQL); err == nil || !strings.Contains(err.Error(), "schema is required") {
		t.Fatal(err)
	}
}
