package main

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Make the same content conflict that occurs when two branches independently
// add a value. Run inside a nested service so index paths aren't repo-relative.
func TestMergeGenerated(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "shop service")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	git := func(wantOK bool, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.org", "GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.org")
		data, err := cmd.CombinedOutput()
		if (err == nil) != wantOK {
			t.Fatalf("git %v: %s %v", args, data, err)
		}
		return string(data)
	}
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0644); err != nil {
			t.Fatal(err)
		}
	}
	read := func(name string) string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	git(true, "init", "-q", "-b", "base", root)
	write("loom.yml", "schema: shop.loom\npackage: shop\nmodule: example.com/shop\ngenerated: models\nsplit_generated: true\n")
	const file = "models/enum_status_types_gen.go"
	schema := func(values string) {
		fields := strings.ReplaceAll(values, " ", ": string\n") + ": string"
		write("shop.loom", "service shop\nenum Status { pending "+values+" }\nentity Order @table {\n"+fields+"\n}\n")
	}
	branch := func(name string) {
		schema(name)
		if err := runGenerate([]string{"--dir", dir}, io.Discard); err != nil {
			t.Fatal(err)
		}
		git(true, "add", ".")
		git(true, "commit", "-qm", name)
	}
	branch("initial")
	git(true, "switch", "-qc", "left")
	branch("archived")
	git(true, "switch", "-qc", "right", "base")
	branch("rejected")
	git(false, "merge", "--no-edit", "left")
	var report bytes.Buffer
	run := func(flag string, success bool) {
		t.Helper()
		report.Reset()
		err := runMerge([]string{flag, "--dir", dir}, &report)
		if (err == nil) != success {
			t.Fatalf("%s: %v %s", flag, err, &report)
		}
	}
	const sql = "models/table_order_gen.sql"
	sqlConflict := read(sql)
	if !strings.Contains(sqlConflict, "<<<<<<<") {
		t.Fatal("expected SQL conflict")
	}
	original := read(file)
	index := git(true, "ls-files", "-u")
	if !strings.Contains(original, "<<<<<<<") {
		t.Fatal("expected generated conflict")
	}
	run("--check", false)
	run("--resolve-generated", false)
	schema("archived rejected")
	run("--resolve-generated", false)
	if git(true, "ls-files", "-u") != index || read(file) != original {
		t.Fatal("changed conflicts before source resolution")
	}
	git(true, "add", "shop.loom")
	schema("archived archived")
	git(true, "add", "shop.loom")
	run("--resolve-generated", false)
	schema("archived rejected")
	git(true, "add", "shop.loom")
	schema("archived rejected local")
	run("--resolve-generated", false)
	schema("archived rejected")
	git(true, "add", "shop.loom")
	write("registry.go", "package shop\n// mine\n")
	write("private.txt", "untouched")
	git(true, "add", "private.txt")
	write("private.txt", "local edits")
	run("--check", false)
	if !strings.Contains(report.String(), file) || read(file) != original {
		t.Fatal("check did not report conflict read-only")
	}
	write(file, "package models\n")
	run("--resolve-generated", false)
	if read(file) != "package models\n" {
		t.Fatal("overwrote handwritten content")
	}
	write(file, original)
	write(sql, "-- handwritten\n")
	run("--resolve-generated", false)
	if read(file) != original {
		t.Fatal("partial repair before SQL ownership check")
	}
	if err := os.Remove(filepath.Join(dir, sql)); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "private.txt"), filepath.Join(dir, sql)); err != nil {
		t.Fatal(err)
	}
	run("--resolve-generated", false)
	if err := os.Remove(filepath.Join(dir, sql)); err != nil {
		t.Fatal(err)
	}
	write(sql, sqlConflict)
	clean := read("models/loom_gen.go")
	write("models/loom_gen.go", clean+"// local edit\n")
	run("--resolve-generated", false)
	write("models/loom_gen.go", clean)
	run("--resolve-generated", true)
	if got := git(true, "show", ":./"+sql); got != read(sql) || !strings.Contains(got, "archived") || !strings.Contains(got, "rejected") {
		t.Fatal("unresolved SQL")
	}
	run("--resolve-generated", true)
	run("--check", true)
	if git(true, "ls-files", "-u") != "" || git(true, "show", ":./private.txt") != "untouched" || read("private.txt") != "local edits" || read("registry.go") != "package shop\n// mine\n" {
		t.Fatal("incorrect staging or user file change")
	}
	if got := git(true, "show", ":./"+file); got != read(file) || !strings.Contains(got, "StatusArchived") || !strings.Contains(got, "StatusRejected") {
		t.Fatalf("incorrect resolution: %s", got)
	}
}
