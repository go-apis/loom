package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestStableSharedEnum(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	for path, text := range map[string]string{
		"service/loom.yml":    "module: example.com/app\nschema: ../shared\nsplit_generated: true\n",
		"shared/00-shop.loom": "service shop\nenum Status { pending approved }",
		"shared/archive.loom": "enum Status += { archived }",
	} {
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0644); err != nil {
			t.Fatal(err)
		}
	}
	run := func(args ...string) {
		t.Helper()
		var out bytes.Buffer
		if err := runGenerate(args, &out); err != nil {
			t.Errorf("generate %v: %v\n%s", args, err, &out)
		}
	}
	run("--dir", "service")
	run("--dir", filepath.Join(root, "service"), "--check")
	t.Chdir("service")
	run("--check")
}
