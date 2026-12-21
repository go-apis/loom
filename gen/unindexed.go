package gen

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/go-apis/loom/schema"
)

// UnindexedRead is a hand-written list read — a literal loom.Query{...}
// passed straight to QueryEntities — naming a filter/order combination
// no index declared on the entity it reads (ADR 0011) covers.
type UnindexedRead struct {
	File    string
	Line    int
	Entity  string
	Filters []string
	// OrderBy is exactly as written: "" (table.go's own default, newest
	// first by updated_at), a plain field (ascending), or "-field"
	// (descending).
	OrderBy string
}

// Suggestion is the `query (...)` line that, added to Entity's @table
// block, would cover this read.
func (u UnindexedRead) Suggestion() string {
	col, desc := orderColumn(u.OrderBy)
	if desc {
		col += " desc nulls last"
	}
	cols := append(append([]string{}, u.Filters...), col)
	return "query (" + strings.Join(cols, ", ") + ")"
}

func (u UnindexedRead) String() string {
	order := u.OrderBy
	if order == "" {
		order = "updated_at (default)"
	}
	return fmt.Sprintf("%s:%d: %s reads filters %v order %s with no covering index; add `%s`",
		u.File, u.Line, u.Entity, u.Filters, order, u.Suggestion())
}

// orderColumn is the column and direction a Query.OrderBy resolves to —
// the same resolution table.go's own compile step makes, repeated here
// so the check judges a read exactly as QueryEntities will run it: ""
// defaults to updated_at, descending (newest first); a leading "-" on a
// named column means descending, its absence ascending.
func orderColumn(orderBy string) (col string, desc bool) {
	if orderBy == "" {
		return "updated_at", true
	}
	return strings.TrimPrefix(orderBy, "-"), strings.HasPrefix(orderBy, "-")
}

// indexCovers reports whether idx serves a read filtering on filters (in
// that order) and ordered by col/desc: idx's own columns, after dropping
// a leading service, namespace pair (present on every @table index this
// package's own generator produces, by hand or by `query`, ADR
// 0009/0011), must start with exactly those filters and then that order
// column in that direction.
func indexCovers(idx *schema.Index, filters []string, col string, desc bool) bool {
	cols := idx.Columns
	if len(cols) >= 2 && cols[0].Name == "service" && cols[1].Name == "namespace" {
		cols = cols[2:]
	}
	if len(cols) < len(filters)+1 {
		return false
	}
	for i, f := range filters {
		if cols[i].Name != f {
			return false
		}
	}
	order := cols[len(filters)]
	return order.Name == col && order.Desc == desc
}

// UnindexedReads scans dir's hand-written Go source — never a _test.go
// or generated _gen.go file — for a literal loom.Query{...} passed
// directly to QueryEntities, naming its entity, Filters and OrderBy as
// literals, and reports each one whose filter/order combination no index
// declared on that entity (schema.Entity.Indexes, already Schema.Sort-ed
// with its default paging index) covers. Only a @table entity carries
// indexes at all (ADR 0011); a read of any other entity is not this
// check's to judge, and neither is a read built from anything but a
// literal — a variable, a helper's return value — since there is
// nothing here to resolve it against. A source file that fails to parse
// is skipped, not an error: go build ./... is where a Go syntax error is
// caught.
func UnindexedReads(s *schema.Schema, dir string) ([]UnindexedRead, error) {
	var out []UnindexedRead
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if path != dir && (strings.HasPrefix(name, ".") || name == "vendor" || name == "node_modules" || name == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") || strings.HasSuffix(name, "_gen.go") {
			return nil
		}
		reads, err := scanUnindexedReads(s, path)
		if err != nil {
			return nil // a file that does not parse is not ours to judge
		}
		out = append(out, reads...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].File != out[j].File {
			return out[i].File < out[j].File
		}
		return out[i].Line < out[j].Line
	})
	return out, nil
}

// scanUnindexedReads parses one Go file and reports its uncovered literal
// Query reads.
func scanUnindexedReads(s *schema.Schema, path string) ([]UnindexedRead, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		return nil, err
	}
	loomPkg, ok := importName(file, "github.com/go-apis/loom")
	if !ok {
		return nil, nil
	}
	var out []UnindexedRead
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "QueryEntities" || len(call.Args) != 3 {
			return true
		}
		entity, ok := stringLit(call.Args[1])
		if !ok {
			return true
		}
		q, ok := queryLit(call.Args[2], loomPkg)
		if !ok {
			return true
		}
		filters, orderBy, ok := readFilters(q, loomPkg)
		if !ok {
			return true
		}
		ent := s.FindEntity(entity)
		if ent == nil || !ent.Table {
			return true
		}
		col, desc := orderColumn(orderBy)
		for _, idx := range ent.Indexes {
			if indexCovers(idx, filters, col, desc) {
				return true
			}
		}
		pos := fset.Position(call.Pos())
		out = append(out, UnindexedRead{File: pos.Filename, Line: pos.Line, Entity: entity, Filters: filters, OrderBy: orderBy})
		return true
	})
	return out, nil
}

// importName is the local name file refers to importPath by — the alias
// it names, or the path's last segment with none, "." for a dot import
// — or false when the file does not import it at all.
func importName(file *ast.File, importPath string) (string, bool) {
	for _, imp := range file.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil || p != importPath {
			continue
		}
		if imp.Name != nil {
			return imp.Name.Name, true
		}
		parts := strings.Split(p, "/")
		return parts[len(parts)-1], true
	}
	return "", false
}

// stringLit is e's value when it is a plain string literal.
func stringLit(e ast.Expr) (string, bool) {
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	v, err := strconv.Unquote(lit.Value)
	return v, err == nil
}

// qualifiedName reports whether e names typ, qualified by pkg ("loom.Query")
// or bare when pkg is "." (a dot import).
func qualifiedName(e ast.Expr, pkg, typ string) bool {
	switch t := e.(type) {
	case *ast.SelectorExpr:
		x, ok := t.X.(*ast.Ident)
		return ok && x.Name == pkg && t.Sel.Name == typ
	case *ast.Ident:
		return pkg == "." && t.Name == typ
	}
	return false
}

// queryLit is e's composite literal when it directly constructs a
// loom.Query.
func queryLit(e ast.Expr, pkg string) (*ast.CompositeLit, bool) {
	lit, ok := e.(*ast.CompositeLit)
	if !ok || !qualifiedName(lit.Type, pkg, "Query") {
		return nil, false
	}
	return lit, true
}

// readFilters reads q's Filters and OrderBy fields when every one named
// is a plain literal — a Filters element's Field that isn't, or an
// OrderBy that isn't a string literal, makes the whole read
// unanalysable, reported as ok=false. A Query naming neither field is
// also not this check's to judge: it is the default list every @table
// entity's default paging index already covers.
func readFilters(q *ast.CompositeLit, pkg string) (filters []string, orderBy string, ok bool) {
	named := false
	for _, elt := range q.Elts {
		kv, isKV := elt.(*ast.KeyValueExpr)
		if !isKV {
			continue
		}
		key, isIdent := kv.Key.(*ast.Ident)
		if !isIdent {
			continue
		}
		switch key.Name {
		case "Filters":
			fl, fok := filterList(kv.Value, pkg)
			if !fok {
				return nil, "", false
			}
			filters, named = fl, true
		case "OrderBy":
			v, vok := stringLit(kv.Value)
			if !vok {
				return nil, "", false
			}
			orderBy, named = v, true
		}
	}
	return filters, orderBy, named
}

// filterList reads a []loom.Filter{...} literal's Field values, in
// order; anything not statically readable makes it unreadable, ok=false.
func filterList(e ast.Expr, pkg string) ([]string, bool) {
	lit, ok := e.(*ast.CompositeLit)
	if !ok {
		return nil, false
	}
	arr, ok := lit.Type.(*ast.ArrayType)
	if !ok || !qualifiedName(arr.Elt, pkg, "Filter") {
		return nil, false
	}
	var fields []string
	for _, el := range lit.Elts {
		fl, ok := el.(*ast.CompositeLit)
		if !ok {
			return nil, false
		}
		field, found := "", false
		for _, fe := range fl.Elts {
			kv, isKV := fe.(*ast.KeyValueExpr)
			if !isKV {
				continue
			}
			key, isIdent := kv.Key.(*ast.Ident)
			if !isIdent || key.Name != "Field" {
				continue
			}
			v, vok := stringLit(kv.Value)
			if !vok {
				return nil, false
			}
			field, found = v, true
		}
		if !found {
			return nil, false
		}
		fields = append(fields, field)
	}
	return fields, true
}
