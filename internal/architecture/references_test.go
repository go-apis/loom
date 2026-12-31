package architecture_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Check the source map's relative links and its three-column symbol rows.
// Only top-level declarations and methods count, not mentions in comments,
// calls, imports or local variables.
func declares(path, name string) (bool, error) {
	f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
	if err != nil {
		return false, err
	}
	for _, decl := range f.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Name.Name == name {
				return true, nil
			}
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				switch s := spec.(type) {
				case *ast.TypeSpec:
					if s.Name.Name == name {
						return true, nil
					}
				case *ast.ValueSpec:
					for _, n := range s.Names {
						if n.Name == name {
							return true, nil
						}
					}
				}
			}
		}
	}
	return false, nil
}

func checkMap(dir, doc string) error {
	links := regexp.MustCompile(`\[[^\]]*\]\(([^)]+)\)`)
	rows := 0
	for i, line := range strings.Split(doc, "\n") {
		line = strings.TrimSpace(line)
		matches := links.FindAllStringSubmatch(line, -1)
		for _, m := range matches {
			target, _, _ := strings.Cut(m[1], "#")
			if target == "" || strings.Contains(target, "://") {
				continue
			}
			if _, err := os.Stat(filepath.Join(dir, target)); err != nil {
				return fmt.Errorf("line %d: %w", i+1, err)
			}
		}
		if !strings.HasPrefix(line, "|") || line == "| Change | Source | Symbol |" || line == "| --- | --- | --- |" {
			continue
		}
		cols := strings.Split(line, "|")
		if len(cols) != 5 || len(matches) != 1 || !strings.Contains(cols[2], matches[0][0]) || !strings.HasSuffix(matches[0][1], ".go") {
			return fmt.Errorf("line %d: expected a Go source row", i+1)
		}
		name := strings.Trim(strings.TrimSpace(cols[3]), "`")
		path := matches[0][1]
		ok, err := declares(filepath.Join(dir, path), name)
		if err != nil {
			return fmt.Errorf("line %d: %w", i+1, err)
		}
		if !ok {
			return fmt.Errorf("line %d: %s does not declare %s", i+1, path, name)
		}
		rows++
	}
	if rows == 0 {
		return fmt.Errorf("no source rows found")
	}
	return nil
}

func TestArchitectureMap(t *testing.T) {
	dir := "../../docs/architecture"
	content, err := os.ReadFile(filepath.Join(dir, "overview.md"))
	if err != nil {
		t.Fatal(err)
	}
	if err := checkMap(dir, string(content)); err != nil {
		t.Fatal(err)
	}
}

// The guides to held resources and ledgers, the feature list and the driver READMEs send readers to files and
// sections. Check that each link's file and heading exist.
func TestHeldResourceLinks(t *testing.T) {
	heading := regexp.MustCompile("(?m)^#+ (.+)$")
	dropped := regexp.MustCompile(`[^a-z0-9 _-]`)
	link := regexp.MustCompile(`\]\(([^)\s]+)\)`)
	for _, doc := range []string{"docs/notes/held-resources.md", "docs/notes/ledgers.md", "docs/features.md", "providers/proc/README.md", "providers/podman/README.md"} {
		path := filepath.Join("../..", doc)
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range link.FindAllStringSubmatch(string(content), -1) {
			if strings.Contains(m[1], "://") {
				continue
			}
			file, anchor, _ := strings.Cut(m[1], "#")
			target := path
			if file != "" {
				target = filepath.Join(filepath.Dir(path), file)
			}
			if _, err := os.Stat(target); err != nil {
				t.Errorf("%s: %v", doc, err)
				continue
			}
			if anchor == "" {
				continue
			}
			text, err := os.ReadFile(target)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, h := range heading.FindAllStringSubmatch(string(text), -1) {
				slug := strings.ReplaceAll(dropped.ReplaceAllString(strings.ToLower(h[1]), ""), " ", "-")
				found = found || slug == anchor
			}
			if !found {
				t.Errorf("%s: %s has no section %q", doc, target, anchor)
			}
		}
	}
}

func TestArchitectureMapErrors(t *testing.T) {
	dir := t.TempDir()
	src := `package sample
 type T struct{}
 const A, B = 1, 2
 func (T) Start() { local := 1; _ = local } // Removed
 `
	if err := os.WriteFile(filepath.Join(dir, "sample.go"), []byte(src), 0600); err != nil {
		t.Fatal(err)
	}
	row := "| Startup | [runner](sample.go) | `Start` |\n"
	for _, name := range []string{"Start", "T", "B"} {
		if err := checkMap(dir, strings.Replace(row, "Start`", name+"`", 1)); err != nil {
			t.Fatal(err)
		}
	}
	for _, bad := range []string{
		"",
		row + "[old guide](gone.md)",
		row + strings.Replace(row, "sample.go", "missing.go", 1),
		row + strings.Replace(row, "Start`", "Removed`", 1),
		row + strings.Replace(row, "Start`", "local`", 1),
		row + "| missing link | file.go | `Start` |",
		row + "  | [wrong column](sample.go) | file.go | `Start` |",
	} {
		if err := checkMap(dir, bad); err == nil {
			t.Errorf("accepted broken map %q", bad)
		}
	}
}
