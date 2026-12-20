package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRoadmapCompatCLI(t *testing.T) {
	root := filepath.Join("..", "..", "compat", "testdata")
	before, after, consumer := filepath.Join(root, "before", "sales"), filepath.Join(root, "after", "sales"), filepath.Join(root, "shipping")
	for _, tc := range []struct {
		name   string
		args   []string
		status int
		want   string
	}{
		{"breaking", []string{"--old", before, "--old", consumer, "--new", after, "--new", consumer}, 1, "entity shipping.Shipment"},
		{"unchanged", []string{"--format", "json", "--old", before, "--new", before}, 0, `"changes": []`},
		{"missing new", []string{"--old", before}, 2, "--new"},
		{"bad format", []string{"--format", "xml", "--old", before, "--new", after}, 2, "format"},
		{"duplicate", []string{"--old", before, "--old", before, "--new", after}, 2, "duplicate service"},
		{"missing input", []string{"--old", before, "--new", filepath.Join(root, "absent")}, 2, "absent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, diag bytes.Buffer
			status := runCompat(tc.args, &out, &diag)
			got := out.String()
			if tc.status == 2 {
				if out.Len() != 0 {
					t.Fatalf("partial report %q", out.String())
				}
				got = diag.String()
			}
			if status != tc.status || !strings.Contains(got, tc.want) {
				t.Fatalf("status %d, stdout %q, stderr %q", status, out.String(), diag.String())
			}
		})
	}
}

func TestRoadmapCompatProject(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{
		"loom.yml":       "schema: '*.schema.loom'\n",
		"01.schema.loom": "service cart\nevent Opened",
		"02.schema.loom": "event Closed",
		"ignore.loom":    "invalid and outside the configured glob",
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var out, diag bytes.Buffer
	args := []string{"--old", dir, "--new", dir}
	if status := runCompat(args, &out, &diag); status != 0 || out.String() != "compatible (0 changes)\n" {
		t.Fatalf("status %d, output %q, error %q", status, &out, &diag)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(files) {
		t.Fatalf("unexpected project files: %v", entries)
	}
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil || string(data) != files[entry.Name()] {
			t.Fatalf("input %s changed", entry.Name())
		}
	}
	reader, writer := io.Pipe()
	reader.Close()
	defer writer.Close()
	if status := runCompat(args, writer, &diag); status != 2 || !strings.Contains(diag.String(), io.ErrClosedPipe.Error()) {
		t.Fatalf("write failure status %d, stderr %q", status, &diag)
	}
	out.Reset()
	diag.Reset()
	status := runCompat([]string{"--old", dir, "--new", filepath.Join(dir, "ignore.loom")}, &out, &diag)
	if status != 2 || out.Len() != 0 || !strings.Contains(diag.String(), "ignore.loom") {
		t.Fatalf("parse failure status %d, stdout %q, stderr %q", status, &out, &diag)
	}
}
