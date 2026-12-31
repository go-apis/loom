package gen

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"slices"
	"strings"
)

func resourceConstant(aggregate, resource string) string {
	return aggregate + "Resource" + exported(resource)
}

// Check resource constants against the package's actual generated declarations
// before adding them, so new kinds of generated declarations are covered too.
func addResourceConstants(genDir string, files map[string]string, owners []owner) error {
	names := map[string]string{}
	blocks := map[string]string{}
	for _, o := range owners {
		if o.agg == nil || len(o.agg.Resources) == 0 {
			continue
		}
		var b strings.Builder
		b.WriteString("const (\n")
		for _, r := range o.agg.Resources {
			name := resourceConstant(o.name, r.Name)
			source := fmt.Sprintf("aggregate %s resource %s", o.name, r.Name)
			if prev, ok := names[name]; ok {
				return fmt.Errorf("%s conflicts with %s at generated Go identifier %s", source, prev, name)
			}
			names[name] = source
			fmt.Fprintf(&b, "\t%s = %q\n", name, r.Name)
		}
		b.WriteString(")\n")
		blocks[filepath.Join(genDir, o.file)] = b.String()
	}
	if len(names) == 0 {
		return nil
	}
	for _, path := range slices.Sorted(maps.Keys(files)) {
		if filepath.Dir(path) != genDir || filepath.Ext(path) != ".go" {
			continue
		}
		var conflict error
		err := eachGeneratedName(path, files[path], func(id *ast.Ident) {
			if source, ok := names[id.Name]; ok && conflict == nil {
				conflict = fmt.Errorf("%s conflicts with a declaration in %s at generated Go identifier %s", source, filepath.Base(path), id.Name)
			}
		})
		if err != nil {
			return err
		}
		if conflict != nil {
			return conflict
		}
	}
	for path, block := range blocks {
		files[path] += "\n" + block
	}
	return nil
}

// eachGeneratedName calls each for every package-level name that a generated file
// declares, methods aside.
func eachGeneratedName(path, src string, each func(*ast.Ident)) error {
	f, err := parser.ParseFile(token.NewFileSet(), path, src, parser.SkipObjectResolution)
	if err != nil {
		return err
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch d := n.(type) {
		case *ast.File, *ast.GenDecl:
			return true
		case *ast.FuncDecl:
			if d.Recv == nil {
				each(d.Name)
			}
		case *ast.TypeSpec:
			each(d.Name)
		case *ast.ValueSpec:
			for _, id := range d.Names {
				each(id)
			}
		}
		return false
	})
	return nil
}
