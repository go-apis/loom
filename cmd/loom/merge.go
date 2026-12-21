package main

import (
	"bytes"
	"flag"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/go-apis/loom/gen"
)

// Run Git from the service, not the caller's working directory. Never pass a
// schema name or index path to a shell or let Git interpret it as a pattern.
func mergeGit(dir string, args ...string) ([]byte, error) {
	cmd := exec.Command("git", append([]string{"--literal-pathspecs"}, args...)...)
	cmd.Dir = dir
	b, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("git %s failed in %s: %w", args[0], dir, err)
	}
	return b, nil
}

// Each stage is a mode and object ID from the index, including the common
// ancestor when present. Markers alone are not proof that Git needs a repair.
type mergeStage struct{ mode, oid string }

func mergeConflicts(dir string) (map[string][]mergeStage, error) {
	data, err := mergeGit(dir, "ls-files", "--unmerged", "-z", "--", ".")
	if err != nil {
		return nil, err
	}
	paths := map[string][]mergeStage{}
	for _, row := range bytes.Split(data, []byte{0}) {
		if len(row) == 0 {
			continue
		}
		meta, name, ok := strings.Cut(string(row), "\t")
		fields := strings.Fields(meta)
		if !ok || len(fields) != 3 || !filepath.IsLocal(filepath.FromSlash(name)) {
			return nil, fmt.Errorf("unexpected git ls-files record")
		}
		paths[name] = append(paths[name], mergeStage{fields[0], fields[1]})
	}
	return paths, nil
}

func runMerge(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("merge", flag.ContinueOnError)
	fs.SetOutput(out)
	dirFlag := fs.String("dir", ".", "service directory")
	check := fs.Bool("check", false, "inspect conflicts and generated drift without writing")
	resolve := fs.Bool("resolve-generated", false, "regenerate and stage only conflicted Loom outputs")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *check == *resolve || fs.NArg() != 0 {
		return fmt.Errorf("usage: loom merge (--check | --resolve-generated) [--dir PROJECT]")
	}
	dir, err := filepath.Abs(*dirFlag)
	if err != nil {
		return err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return err
	}
	conflicts, err := mergeConflicts(dir)
	if err != nil {
		return err
	}
	names := slices.Sorted(maps.Keys(conflicts))
	for _, name := range names {
		fmt.Fprintln(out, "conflict", name)
	}
	if *check && len(names) > 0 {
		return fmt.Errorf("%d unmerged path(s); resolve and stage sources before --resolve-generated", len(names))
	}
	for _, name := range names {
		if !strings.HasSuffix(name, "_gen.go") && !strings.HasSuffix(name, "_gen.sql") {
			return fmt.Errorf("resolve and stage %q first", name)
		}
	}
	if len(names) > 0 {
		// A resolved index entry can still have different unstaged content.
		// Do not stage output derived from a local-only schema edit.
		dirty, err := mergeGit(dir, "ls-files", "--modified", "--others", "--exclude-standard", "-z", "--", ".")
		if err != nil {
			return err
		}
		for _, name := range strings.Split(string(dirty), "\x00") {
			if name == "loom.yml" || name == "go.mod" || strings.HasSuffix(name, ".loom") {
				return fmt.Errorf("stage generation input %q first", name)
			}
		}
	}
	s, cfg, err := generationInputs(dir)
	if err != nil {
		return err
	}
	for _, sub := range []string{cfg.GenDir, cfg.Wire} {
		if sub != "" && !filepath.IsLocal(sub) {
			return fmt.Errorf("generated directory must be local: %q", sub)
		}
	}
	files, err := gen.Render(s, cfg)
	if err != nil {
		return err
	}
	// Preflight every conflict before changing any path. Render never includes
	// stubs. Reject even a generated-looking path if one side is handwritten.
	for _, name := range names {
		path := filepath.Join(dir, filepath.FromSlash(name))
		body, ok := files[path]
		if !ok {
			return fmt.Errorf("%q is not a current generated output; resolve it manually", name)
		}
		if err := checkMergePath(dir, name, conflicts[name]); err != nil {
			return err
		}
		if strings.HasSuffix(name, ".go") {
			if _, err := parser.ParseFile(token.NewFileSet(), name, body, parser.AllErrors); err != nil {
				return fmt.Errorf("invalid generated Go: %w", err)
			}
		}
	}
	// Don't silently overwrite local edits to non-conflicting generated files.
	stale, missing, err := gen.Check(s, cfg)
	if err != nil {
		return err
	}
	drift := 0
	for _, path := range append(stale, missing...) {
		name := filepath.ToSlash(rel(dir, path))
		if _, ok := conflicts[name]; !ok {
			fmt.Fprintln(out, "out of date", name)
			drift++
		}
	}
	if drift > 0 {
		return fmt.Errorf("%d non-conflicting generated path(s) out of date; review and regenerate separately", drift)
	}
	if len(names) == 0 {
		return nil
	}
	for _, name := range names {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := replaceGenerated(path, files[path]); err != nil {
			return err
		}
	}
	stale, missing, err = gen.Check(s, cfg)
	if err != nil {
		return err
	}
	if len(stale)+len(missing) > 0 {
		return fmt.Errorf("generated output changed during repair; not staging")
	}
	if _, err := mergeGit(dir, append([]string{"add", "--"}, names...)...); err != nil {
		return err
	}
	for _, name := range names {
		fmt.Fprintln(out, "resolved and staged", name)
	}
	return nil
}

func checkMergePath(dir, name string, stages []mergeStage) error {
	path := filepath.Join(dir, filepath.FromSlash(name))
	parent := filepath.Dir(path)
	real, err := filepath.EvalSymlinks(parent)
	if err != nil {
		return err
	}
	if real != parent {
		return fmt.Errorf("refusing symlinked directory for %q", name)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("refusing nonregular file %q", name)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !gen.HasGeneratedHeader(path, body) {
		return fmt.Errorf("%q lacks Loom's generated header", name)
	}
	for _, stage := range stages {
		if stage.mode != "100644" {
			return fmt.Errorf("unexpected index mode for %q", name)
		}
		blob, err := mergeGit(dir, "cat-file", "blob", stage.oid)
		if err != nil {
			return err
		}
		if !gen.HasGeneratedHeader(path, blob) {
			return fmt.Errorf("%q has a non-Loom conflict stage", name)
		}
	}
	return nil
}

// Rename a fresh inode so even a hard link cannot redirect a write.
func replaceGenerated(path string, body []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".loom-merge-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(body); err == nil {
		err = f.Chmod(0644)
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), path)
}
