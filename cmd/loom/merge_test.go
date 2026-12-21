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
	for _, scenario := range []string{"repair", "late config", "late staged", "late unstaged", "literal root", "handwritten stage", "executable stage", "modify delete", "handwritten source", "shared schema", "untracked constructor", "modified constructor", "ignored schema", "symlinked parent"} {
		t.Run(scenario, func(t *testing.T) { testMergeGenerated(t, scenario) })
	}
}
func testMergeGenerated(t *testing.T, scenario string) {
	root := t.TempDir()
	dir := filepath.Join(root, "shop service")
	if scenario == "literal root" {
		dir = filepath.Join(root, "shop[1]")
	}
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
	if scenario == "literal root" {
		write("loom.yml", "schema: '*.loom'\nmodule: example.com/shop\n")
		write("shop.loom", "service shop")
		git(true, "add", ".")
		cfg := config{Schema: "*.loom", Module: "example.com/shop"}
		if err := checkMergeInputs(dir, cfg); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("shop.loom", filepath.Join(dir, "link.loom")); err != nil {
			t.Fatal(err)
		}
		git(true, "add", "link.loom")
		if err := checkMergeInputs(dir, cfg); err == nil || !strings.Contains(err.Error(), "symlinked generation input") {
			t.Fatalf("expected preflight to reject staged symlink, got %v", err)
		}
		return
	}
	const config = "schema: shop.loom\npackage: shop\nmodule: example.com/shop\ngenerated: models\nsplit_generated: true\nlayout: folders\nwire: wire\n"
	write("loom.yml", config)
	write(".gitignore", "ignored.loom\n")
	if err := os.Mkdir(filepath.Join(dir, "aggregates"), 0755); err != nil {
		t.Fatal(err)
	}
	write("aggregates/impl.go", "package aggregates\n")
	const wire = "wire/wire_gen.go"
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
		// Conflicting generated wire files must be regenerated, not line-merged.
		if name != "initial" {
			write(wire, read(wire)+"// "+name+"\n")
		}
		if scenario == "handwritten source" {
			write("manual.go", "package shop\n// "+name+"\n")
		}
		if name == "archived" {
			switch scenario {
			case "handwritten stage":
				write(file, "package models\n// handwritten\n")
			case "executable stage":
				if err := os.Chmod(filepath.Join(dir, file), 0755); err != nil {
					t.Fatal(err)
				}
			case "modify delete":
				git(true, "rm", "-f", file)
			}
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
	if scenario == "repair" && !strings.Contains(original, "<<<<<<<") {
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
	if strings.HasPrefix(scenario, "late ") {
		// Interpose on the first ownership read after rendering. Record the
		// complete index after our edit, before the command can stage outputs.
		bin := t.TempDir()
		real, err := exec.LookPath("git")
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv("REAL_GIT", real)
		t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
		want := `stage generation input "shop.loom" first`
		edit := `printf '\nenum Extra { late }\n' >> shop.loom`
		switch scenario {
		case "late staged":
			edit += `
"$REAL_GIT" add shop.loom`
			want = "generated output changed during repair; not staging"
		case "late config":
			edit = `printf 'schema: shop.loom\nmodule: example.com/changed\n' > loom.yml
"$REAL_GIT" add loom.yml`
			want = "generation configuration changed during repair; not staging"
		}
		script := `#!/bin/sh
set -e
if [ "$2" = cat-file ] && [ ! -e ../index.before ]; then
` + edit + `
"$REAL_GIT" ls-files -s > ../index.before
fi
exec "$REAL_GIT" "$@"
`
		if err := os.WriteFile(filepath.Join(bin, "git"), []byte(script), 0755); err != nil {
			t.Fatal(err)
		}
		unmerged := git(true, "ls-files", "-u")
		err = runMerge([]string{"--resolve-generated", "--dir", dir}, &report)
		if err == nil || err.Error() != want {
			t.Fatalf("expected %q, got %v", want, err)
		}
		if read(file) == original || unmerged == "" || git(true, "ls-files", "-u") != unmerged || git(true, "ls-files", "-s") != read("../index.before") {
			t.Fatal("expected rewritten output and no index changes by repair")
		}
		return
	}
	if scenario != "repair" {
		switch scenario {
		case "handwritten stage", "executable stage":
			write(file, git(true, "show", ":2:./"+file))
		case "shared schema":
			write("../shared.loom", read("shop.loom"))
			write("loom.yml", strings.Replace(config, "shop.loom", "../shared.loom", 1))
			git(true, "add", "loom.yml", "../shared.loom")
		case "untracked constructor":
			write("aggregates/extra.go", "package aggregates\nfunc NewExample() *Example { return nil }\n")
		case "modified constructor":
			write("aggregates/impl.go", "package aggregates\nfunc NewExample() *Example { return nil }\n")
		case "ignored schema":
			write("ignored.loom", "service shop\n")
		case "symlinked parent":
			if err := os.Rename(filepath.Join(dir, "models"), filepath.Join(dir, "backup")); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("backup", filepath.Join(dir, "models")); err != nil {
				t.Fatal(err)
			}
		case "modify delete":
			run("--resolve-generated", true)
			if got := git(true, "show", ":./"+file); !strings.Contains(got, "StatusRejected") || !strings.Contains(got, "StatusArchived") {
				t.Fatal("did not restore required file")
			}
			return
		}
		before := git(true, "ls-files", "-s")
		body := read(file)
		run("--resolve-generated", false)
		if git(true, "ls-files", "-s") != before || read(file) != body {
			t.Fatal("unsafe input changed index or destination")
		}
		return
	}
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
	if !strings.Contains(read(wire), "<<<<<<<") {
		t.Fatal("expected wire conflict")
	}
	run("--resolve-generated", true)
	if got := git(true, "show", ":./"+wire); got != read(wire) || strings.Contains(got, "<<<<<<<") {
		t.Fatal("wire not resolved")
	}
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
