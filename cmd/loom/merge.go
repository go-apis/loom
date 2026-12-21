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
	"github.com/go-apis/loom/internal/project"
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
	var preflight func(string, config) error
	if len(names) > 0 {
		preflight = checkMergeInputs
	}
	s, cfg, err := generationInputs(dir, preflight)
	if err != nil {
		return err
	}
	for _, sub := range []string{cfg.GenDir, cfg.Wire} {
		if sub != "" && !filepath.IsLocal(sub) {
			return fmt.Errorf("generated directory must be local: %q", sub)
		}
	}
	plan, err := gen.Plan(s, cfg)
	if err != nil {
		return err
	}
	// Preflight every conflict before changing any path. Render never includes
	// stubs. Reject even a generated-looking path if one side is handwritten.
	for _, name := range names {
		path := filepath.Join(dir, filepath.FromSlash(name))
		body, ok := plan.File(path)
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
	stale, missing, err := plan.Check()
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
		body, _ := plan.File(path) // checked above
		if err := replaceGenerated(path, body); err != nil {
			return err
		}
	}
	if err := verifyRepair(dir, cfg); err != nil {
		return err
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

// Repair stages generated files, so inputs affecting them must already be
// staged. Include ignored files: the schema loader and wire scan read them.
func checkMergeInputs(dir string, cfg config) error {
	if !filepath.IsLocal(cfg.Schema) {
		return fmt.Errorf("merge requires a service-local schema, got %q", cfg.Schema)
	}
	files, err := mergeGit(dir, "ls-files", "--modified", "--others", "-z", "--", ".")
	if err != nil {
		return err
	}
	spec := filepath.Clean(cfg.Schema)
	wireDirs := []string{"aggregates", "records", "policies", "processes", "projections"}
	for _, name := range strings.Split(string(files), "\x00") {
		if name == "" {
			continue
		}
		path := filepath.FromSlash(name)
		matches, _ := filepath.Match(spec, path)
		wireInput := cfg.Wire != "" && slices.Contains(wireDirs, filepath.Dir(path)) && strings.HasSuffix(name, ".go") && !strings.HasSuffix(name, "_test.go")
		if name == "loom.yml" || name == "go.mod" || strings.HasSuffix(name, ".loom") || matches || wireInput {
			return fmt.Errorf("stage generation input %q first", name)
		}
	}
	// A tracked symlink can make a clean service depend on untracked data
	// elsewhere. Check the concrete files and directories before rendering.
	check := func(path string) error {
		real, err := filepath.EvalSymlinks(path)
		if err != nil {
			return err
		}
		if real != path {
			return fmt.Errorf("refusing symlinked generation input %q", path)
		}
		return nil
	}
	if err := check(filepath.Join(dir, "loom.yml")); err != nil {
		return err
	}
	if cfg.Module == "" {
		if err := check(filepath.Join(dir, "go.mod")); err != nil {
			return err
		}
	}
	root := filepath.Join(dir, spec)
	if info, err := os.Stat(root); err == nil {
		if err := check(root); err != nil {
			return err
		}
		if info.IsDir() {
			if err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
				if err == nil && entry.Type()&os.ModeSymlink != 0 && strings.HasSuffix(path, ".loom") {
					return fmt.Errorf("refusing symlinked schema %q", path)
				}
				return err
			}); err != nil {
				return err
			}
		}
	} else {
		matches, err := project.GlobSchema(dir, spec)
		if err != nil {
			return err
		}
		for _, name := range matches {
			if err := check(name); err != nil {
				return err
			}
		}
	}
	if cfg.Wire != "" {
		for _, kind := range wireDirs {
			folder := filepath.Join(dir, kind)
			items, err := os.ReadDir(folder)
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				return err
			}
			if err := check(folder); err != nil {
				return err
			}
			for _, item := range items {
				if item.Type()&os.ModeSymlink != 0 && strings.HasSuffix(item.Name(), ".go") {
					return fmt.Errorf("refusing symlinked wire input %q", item.Name())
				}
			}
		}
	}
	return nil
}

// Re-read inputs and render independently: a successful write of the
// original plan is not proof it is still what staged inputs describe.
func verifyRepair(dir string, before gen.Config) error {
	s, cfg, err := generationInputs(dir, checkMergeInputs)
	if err != nil {
		return err
	}
	if cfg != before {
		return fmt.Errorf("generation configuration changed during repair; not staging")
	}
	stale, missing, err := gen.Check(s, cfg)
	if err != nil {
		return err
	}
	if len(stale)+len(missing) > 0 {
		return fmt.Errorf("generated output changed during repair; not staging")
	}
	return nil
}
