package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/internal/project"
	"github.com/go-apis/loom/schema"
	"github.com/rogpeppe/go-internal/diff"
)

const loomTool = "github.com/go-apis/loom/cmd/loom"

// pinGenerator makes sure the go.mod at path carries a tool directive for the
// generator, so the version a loom bump moves is the generator's version too.
// A missing go.mod is not an error; a go.mod below go 1.24 is left alone.
func pinGenerator(path string, out io.Writer) error {
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var inTool bool
	var goVer string
	for _, line := range strings.Split(string(raw), "\n") {
		f := strings.Fields(strings.SplitN(line, "//", 2)[0])
		switch {
		case len(f) == 0:
		case inTool:
			if f[0] == ")" {
				inTool = false
			} else if f[0] == loomTool {
				fmt.Fprintf(out, "go.mod: tool %s already pinned\n", loomTool)
				return nil
			}
		case f[0] == "tool" && len(f) == 2 && f[1] == "(":
			inTool = true
		case f[0] == "tool" && len(f) == 2 && f[1] == loomTool:
			fmt.Fprintf(out, "go.mod: tool %s already pinned\n", loomTool)
			return nil
		case f[0] == "go" && len(f) == 2:
			goVer = f[1]
		}
	}
	var major, minor int
	if _, err := fmt.Sscanf(goVer, "%d.%d", &major, &minor); err != nil || major < 1 || (major == 1 && minor < 24) {
		fmt.Fprintf(out, "go.mod: not pinning %s: tool directives need go 1.24 or newer (go.mod says %q); raise the go line, then add: tool %s\n", loomTool, goVer, loomTool)
		return nil
	}
	text := string(raw)
	if !strings.HasSuffix(text, "\n") {
		text += "\n"
	}
	text += "\ntool " + loomTool + "\n"
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(out, "go.mod: added tool %s\n", loomTool)
	fmt.Fprintf(out, "run `go get -tool %s@<version>` or `go mod tidy` so go.mod has a require line for it\n", loomTool)
	return nil
}

func runGenerate(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("generate", flag.ExitOnError)
	dir := fs.String("dir", ".", "service directory (where loom.yml lives)")
	check := fs.Bool("check", false, "write nothing; name generated files that are stale or missing and fail if any")
	dry := fs.Bool("dry-run", false, "list changes without writing")
	patch := fs.Bool("diff", false, "show unified diffs without writing")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if fs.NArg() != 0 || (*check && (*dry || *patch)) || (*dry && *patch) {
		return fmt.Errorf("usage: loom generate [--dir <service dir>] [--check | --dry-run | --diff]")
	}
	s, gcfg, err := generationInputs(*dir, nil)
	if err != nil {
		return err
	}
	if *dry || *patch {
		plan, err := gen.Plan(s, gcfg)
		if err != nil {
			return err
		}
		changes, err := plan.Preview()
		if err != nil {
			return err
		}
		for _, c := range changes {
			name := filepath.ToSlash(rel(*dir, c.Path))
			op, before, after := "update", "a/"+name, "b/"+name
			if c.Before == nil {
				op, before = "create", "/dev/null"
			}
			if c.After == nil {
				op, after = "remove", "/dev/null"
			}
			if *patch {
				_, err = out.Write(diff.Diff(before, c.Before, after, c.After))
			} else {
				_, err = fmt.Fprintln(out, op, name)
			}
			if err != nil {
				return err
			}
		}
		return nil
	}
	if *check {
		stale, missing, err := gen.Check(s, gcfg)
		if err != nil {
			return err
		}
		unindexed, err := gen.UnindexedReads(s, *dir)
		if err != nil {
			return err
		}
		for _, f := range stale {
			fmt.Fprintln(out, "stale  ", rel(*dir, f))
		}
		for _, f := range missing {
			fmt.Fprintln(out, "missing", rel(*dir, f))
		}
		for _, u := range unindexed {
			u.File = rel(*dir, u.File)
			fmt.Fprintln(out, "unindexed", u.String())
		}
		if n := len(stale) + len(missing) + len(unindexed); n > 0 {
			return fmt.Errorf("%d generated file(s) out of date or list read(s) with no covering index; run loom generate, or declare the suggested index", n)
		}
		return nil
	}
	res, err := gen.Generate(s, gcfg)
	if err != nil {
		return err
	}
	for _, f := range res.Written {
		fmt.Fprintln(out, "wrote", rel(*dir, f))
	}
	for _, f := range res.Skipped {
		fmt.Fprintln(out, "kept ", rel(*dir, f), "(implemented)")
	}
	for _, f := range res.Removed {
		fmt.Fprintln(out, "removed", rel(*dir, f))
	}
	return nil
}

// generationInputs is shared by generate, drift checks and conflict repair.
func generationInputs(dir string, preflight func(string, config) error) (*schema.Schema, gen.Config, error) {
	p, err := project.ForGeneration(dir, preflight)
	if err != nil {
		return nil, gen.Config{}, err
	}
	cfg, s := p.Config, p.Schema
	gcfg := gen.Config{
		Dir:            dir,
		Package:        cfg.Package,
		GenDir:         cfg.Generated,
		Module:         cfg.Module,
		Layout:         cfg.Layout,
		Wire:           cfg.Wire,
		Target:         cfg.Target,
		SplitGenerated: cfg.SplitGenerated,
	}
	return s, gcfg, nil
}
