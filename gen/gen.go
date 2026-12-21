// Package gen turns a compiled schema into the service's Go code: typed
// models with folds, the registry wiring, handler interfaces (always
// regenerated), and implementation stubs (generated once, then owned by the
// developer — the gqlgen resolver rule).
package gen

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/schema"
)

// gofmt formats generated source; on error (a generator bug) the raw text
// is written anyway so the compile error is inspectable.
func gofmt(path, content string) []byte {
	out, err := format.Source([]byte(content))
	if err != nil {
		fmt.Fprintf(os.Stderr, "warn: generated %s does not format: %v\n", path, err)
		return []byte(content)
	}
	return out
}

type Config struct {
	// Dir is the service root (where loom.yml lives). Stubs land here.
	Dir string
	// Package is the service package name (default: base of Dir).
	Package string
	// GenDir is the generated package directory under Dir (default "loomgen").
	GenDir string
	// Module is the service module path, used for the generated import.
	Module string
	// Layout picks where stubs land: "flat" (default) puts them in the
	// service root; "folders" gives each kind its own package —
	// aggregates/, records/, policies/, processes/ — with registry.go at
	// the root wiring them.
	Layout string
	// Wire, when set, is the directory under Dir of a generated package
	// that wires implementations into the registry by convention, one
	// file per declaration (wire.go). It needs Layout "folders".
	Wire string
	// SplitGenerated writes each shared model declaration and each table or
	// series DDL to its own file instead of grouping by source and service.
	SplitGenerated bool
	// Target picks the SQL dialect for generated SQL and the DDL text
	// every @table entity, series, and TableDef/TableIndex carries: ""
	// or "postgres" (default), or "sqlite". A SQLite target drops
	// CREATE INDEX's CONCURRENTLY (SQLite has no concurrent index
	// build to need it) and refuses, at generate time, a declared index
	// naming a jsonb-backed column (an array, map, named type, file, or
	// bytes field) — the GIN/containment index that column would want on
	// Postgres has no SQLite equivalent, and a plain index over the
	// serialized text would not match what the column means.
	Target string
}

type Result struct {
	Written []string
	Skipped []string // stub files that already existed, or the file that already implements one
	Removed []string // orphaned generated files no longer produced
}

// prepare validates the schema, fills the config defaults and returns the
// generator both Generate and Render/Check work from.
func prepare(s *schema.Schema, cfg Config) (*generator, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	if cfg.Package == "" {
		cfg.Package = identLower(filepath.Base(absOr(cfg.Dir)))
	}
	if cfg.GenDir == "" {
		cfg.GenDir = "loomgen"
	}
	if cfg.Module == "" {
		return nil, fmt.Errorf("gen: Config.Module is required (the service module path)")
	}
	if cfg.Target == "" {
		cfg.Target = "postgres"
	}
	if cfg.Target != "postgres" && cfg.Target != "sqlite" {
		return nil, fmt.Errorf("gen: Config.Target must be postgres or sqlite, got %q", cfg.Target)
	}
	return &generator{s: s, cfg: cfg, genPkg: filepath.Base(cfg.GenDir)}, nil
}

// render returns the regenerated loomgen files (path -> final bytes, gofmt
// applied). Stubs are not included: they belong to the user.
func (g *generator) render() (map[string][]byte, error) {
	genDir := filepath.Join(g.cfg.Dir, g.cfg.GenDir)
	files := map[string]string{
		filepath.Join(genDir, "loom_gen.go"): g.scaffold(),
	}
	// the two service-wide interfaces, each written once something
	// declares a method of it
	if len(g.upcastHops()) > 0 || len(g.commandUpcastHops()) > 0 {
		files[filepath.Join(genDir, "upcasts_gen.go")] = g.upcasts()
	}
	if len(g.loopingAggregates()) > 0 {
		files[filepath.Join(genDir, "look_gen.go")] = g.look()
	}
	wired, err := g.wireFiles()
	if err != nil {
		return nil, err
	}
	for path, content := range wired {
		files[path] = content
	}
	for _, o := range g.owners() {
		files[filepath.Join(genDir, o.file)] = g.ownerFile(o)
	}
	for file, group := range g.typesFiles() {
		files[filepath.Join(genDir, file)] = g.types(group)
	}
	for _, r := range g.reactors() {
		files[filepath.Join(genDir, r.file)] = g.reactorFile(r)
	}
	for _, sc := range g.schedules() {
		files[filepath.Join(genDir, sc.file)] = g.scheduleFile(sc)
	}
	sql, err := g.tablesSQL()
	if err != nil {
		return nil, err
	}
	for file, ddl := range sql {
		files[filepath.Join(genDir, file)] = ddl
	}
	out := make(map[string][]byte, len(files))
	for path, content := range files {
		if strings.HasSuffix(path, ".go") {
			out[path] = gofmt(path, content)
		} else {
			out[path] = []byte(content)
		}
	}
	return out, nil
}

// genDirs is the directories loom owns generated files in: the
// generated package, and the wire package when wiring is on.
func (g *generator) genDirs() []string {
	dirs := []string{filepath.Join(g.cfg.Dir, g.cfg.GenDir)}
	if g.cfg.Wire != "" {
		dirs = append(dirs, filepath.Join(g.cfg.Dir, g.cfg.Wire))
	}
	return dirs
}

// Render returns the regenerated loomgen files (path -> final bytes) without
// touching disk. Stubs are never included.
func Render(s *schema.Schema, cfg Config) (map[string][]byte, error) {
	g, err := prepare(s, cfg)
	if err != nil {
		return nil, err
	}
	return g.render()
}

// Check renders the regenerated files in memory and compares them to disk
// byte for byte. It writes nothing. stale files differ from disk, or are a
// generated file render no longer produces (an orphan, e.g. a renamed or
// deleted aggregate's file); missing files are absent. Stubs are the
// user's and are never compared. Both lists are sorted.
func Check(s *schema.Schema, cfg Config) (stale, missing []string, err error) {
	g, err := prepare(s, cfg)
	if err != nil {
		return nil, nil, err
	}
	files, err := g.render()
	if err != nil {
		return nil, nil, err
	}
	for path, want := range files {
		got, err := os.ReadFile(path)
		if os.IsNotExist(err) {
			missing = append(missing, path)
		} else if err != nil {
			return nil, nil, err
		} else if !bytes.Equal(got, want) {
			stale = append(stale, path)
		}
	}
	for _, dir := range g.genDirs() {
		orphans, err := orphanGenFiles(dir, files)
		if err != nil {
			return nil, nil, err
		}
		stale = append(stale, orphans...)
	}
	sort.Strings(stale)
	sort.Strings(missing)
	return stale, missing, nil
}

// orphanGenFiles lists generated files on disk, in dir, that render no
// longer produces: a _gen.go or _gen.sql file carrying the generated
// header, whose path is not a key of files. A file without the header —
// hand-written, or a stub — is never touched. The result is sorted.
func orphanGenFiles(dir string, files map[string][]byte) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !(strings.HasSuffix(name, "_gen.go") || strings.HasSuffix(name, "_gen.sql")) {
			continue
		}
		path := filepath.Join(dir, name)
		if _, ok := files[path]; ok {
			continue
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if !hasGeneratedHeader(path, content) {
			continue
		}
		out = append(out, path)
	}
	sort.Strings(out)
	return out, nil
}

// hasGeneratedHeader reports whether content opens with loom's generated
// header, in the comment style of path's extension.
func hasGeneratedHeader(path string, content []byte) bool {
	prefix := "// Code generated by loom generate. DO NOT EDIT.\n"
	if strings.HasSuffix(path, ".sql") {
		prefix = "-- Code generated by loom generate. DO NOT EDIT.\n"
	}
	return bytes.HasPrefix(content, []byte(prefix))
}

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

func Generate(s *schema.Schema, cfg Config) (*Result, error) {
	g, err := prepare(s, cfg)
	if err != nil {
		return nil, err
	}
	cfg = g.cfg

	res := &Result{}
	genDir := filepath.Join(cfg.Dir, cfg.GenDir)
	if err := os.MkdirAll(genDir, 0o755); err != nil {
		return nil, err
	}
	files, err := g.render()
	if err != nil {
		return nil, err
	}
	// Opting in can introduce many new filenames. Check them all before
	// replacing anything, including when reverting to the grouped layout.
	for path := range files {
		info, err := os.Lstat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("gen: refusing to overwrite nonregular file %s", path)
		}
		existing, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if !hasGeneratedHeader(path, existing) {
			return nil, fmt.Errorf("gen: refusing to overwrite %s without Loom generated header", path)
		}
	}
	for path, out := range files {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, err
		}
		if err := os.WriteFile(path, out, 0o644); err != nil {
			return nil, err
		}
		res.Written = append(res.Written, path)
	}

	for _, dir := range g.genDirs() {
		orphans, err := orphanGenFiles(dir, files)
		if err != nil {
			return nil, err
		}
		for _, path := range orphans {
			if err := os.Remove(path); err != nil {
				return nil, err
			}
			res.Removed = append(res.Removed, path)
		}
	}

	for name, content := range g.stubs() {
		path := filepath.Join(cfg.Dir, name)
		if _, err := os.Stat(path); err == nil {
			res.Skipped = append(res.Skipped, path)
			continue
		}
		if owner := declaredElsewhere(path, content); owner != "" {
			// the implementation lives in a file named otherwise
			res.Skipped = append(res.Skipped, owner)
			continue
		}
		if name == "registry.go" {
			if owner := registryElsewhere(cfg.Dir, filepath.Join(cfg.Dir, cfg.GenDir), g.genPkg, path); owner != "" {
				// the registry is built in another package
				res.Skipped = append(res.Skipped, owner)
				continue
			}
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, err
		}
		if err := os.WriteFile(path, gofmt(path, content), 0o644); err != nil {
			return nil, err
		}
		res.Written = append(res.Written, path)
	}
	sort.Strings(res.Written)
	sort.Strings(res.Skipped)
	sort.Strings(res.Removed)
	return res, nil
}

type generator struct {
	s      *schema.Schema
	cfg    Config
	genPkg string
	// typesOf caches typesFiles
	typesOf map[string]*schema.Schema
}

const header = "// Code generated by loom generate. DO NOT EDIT.\n\n"

// --- models ---

// types renders one output group's declarations and registry entries. Keep
// the complete schema on g for cross-declaration references (e.g. folds).
func (g *generator) types(group *schema.Schema) string {
	var b strings.Builder
	b.WriteString(header)
	fmt.Fprintf(&b, "package %s\n\n", g.genPkg)
	b.WriteString(`import (
	"context"
	"fmt"
	"time"

	"github.com/go-apis/loom"
	"github.com/google/uuid"
)

var (
	_ context.Context
	_ = fmt.Sprintf
	_ = time.Time{}
	_ = uuid.UUID{}
	_ = loom.CommandBase{}
)

`)
	for _, e := range group.Enums {
		g.enumDef(&b, e)
	}
	for _, t := range group.Types {
		g.structDef(&b, t.Name, t.Payload)
	}
	// an event emitted by one aggregate or record lives in its file; the
	// rest (emitted by several, by none, or foreign) are here
	for _, e := range group.Events {
		g.eventDef(&b, e)
	}
	for _, e := range group.Entities {
		g.structDef(&b, e.Name, e.State)
		g.foldDef(&b, e.Name, g.entityEvents(e))
	}
	for _, sr := range group.Series {
		// series rows don't fold: observations are appended, never rebuilt
		g.structDef(&b, sr.Name, sr.State)
		fmt.Fprintf(&b, "func (*%s) LoomSeries() string { return %q }\n\n", sr.Name, sr.Name)
	}
	g.settingDefs(&b, group.Settings)
	g.typesStatics(&b, group)
	return b.String()
}

// settingDefs renders one output file's settings: a typed reader for
// each, and an init that adds their definitions to the registry. No
// file lists the settings of the whole service.
func (g *generator) settingDefs(b *strings.Builder, mine []*schema.Setting) {
	if len(mine) == 0 {
		return
	}
	for _, st := range mine {
		goType, reader := "string", "SettingString"
		switch st.Type {
		case "int":
			goType, reader = "int64", "SettingInt"
		case "bool":
			goType, reader = "bool", "SettingBool"
		case "float":
			goType, reader = "float64", "SettingFloat"
		}
		name := "Setting" + exported(st.Name)
		about := ""
		if st.Doc != "" {
			about = ": " + strings.TrimSuffix(st.Doc, ".")
		}
		fmt.Fprintf(b, "// %sName names the setting %s%s.\nconst %sName = %q\n\n", name, st.Name, about, name, st.Name)
		if enum := g.s.FindEnum(st.Type); enum != nil {
			fmt.Fprintf(b, "// %s reads the setting %s for a namespace.\nfunc %s(ctx context.Context, c *loom.Client, namespace string) (%s, error) {\n\tv, err := c.SettingString(ctx, namespace, %sName)\n\treturn %s(v), err\n}\n\n",
				name, st.Name, name, enum.Name, name, enum.Name)
			continue
		}
		fmt.Fprintf(b, "// %s reads the setting %s for a namespace.\nfunc %s(ctx context.Context, c *loom.Client, namespace string) (%s, error) {\n\treturn c.%s(ctx, namespace, %sName)\n}\n\n",
			name, st.Name, name, goType, reader, name)
	}
	b.WriteString("func init() {\n\tloomStatic(func(impl Impl, r *loom.Registry) {\n\t\tr.Settings = append(r.Settings,\n")
	for _, st := range mine {
		def, _ := st.DefaultValue() // Validate has parsed it
		typ, values := st.Type, ""
		if enum := g.s.FindEnum(st.Type); enum != nil {
			typ, values = "enum", fmt.Sprintf(" Values: %s,", stringSlice(enum.Values))
		}
		literal := fmt.Sprintf("%#v", def)
		if n, ok := def.(int64); ok {
			literal = fmt.Sprintf("int64(%d)", n)
		}
		if f, ok := def.(float64); ok {
			literal = fmt.Sprintf("float64(%v)", f)
		}
		doc := ""
		if st.Doc != "" {
			doc = fmt.Sprintf(" Doc: %q,", st.Doc)
		}
		fmt.Fprintf(b, "\t\t\t&loom.SettingDef{Name: %q, Type: %q, Default: %s,%s%s},\n", st.Name, typ, literal, values, doc)
	}
	b.WriteString("\t\t)\n\t})\n}\n\n")
}

// typesStatics renders the init that adds one output file's part of the
// registry: its enums, its named types, the events it declares that no
// aggregate or record owns, its entities' joins and @table definitions,
// and its series. No file lists these for the whole service.
func (g *generator) typesStatics(b *strings.Builder, group *schema.Schema) {
	var body strings.Builder
	list := func(field, typ string, entries []string) {
		if len(entries) == 0 {
			return
		}
		fmt.Fprintf(&body, "\t\tr.%s = append(r.%s, []*loom.%s{\n", field, field, typ)
		for _, e := range entries {
			body.WriteString(e)
		}
		body.WriteString("\t\t}...)\n")
	}
	var enums, types, events, joins, tables, series []string
	for _, e := range group.Enums {
		enums = append(enums, g.enumEntry(e))
	}
	for _, t := range group.Types {
		types = append(types, g.typeEntry(t))
	}
	for _, e := range group.Events {
		events = append(events, "\t\t\t"+g.eventDefEntry(e)+",\n")
	}
	for _, e := range group.Entities {
		for _, j := range e.Joins {
			joins = append(joins, fmt.Sprintf("\t\t\t{OnEntity: %q, Field: %q, Service: %q, Entity: %q, List: %v, Via: %q},\n",
				e.Name, j.Field, j.Service, j.Entity, j.List, j.Via))
		}
		if e.Table {
			var t strings.Builder
			g.tableDef(&t, "{", e.Name, e.State, e.Indexes)
			tables = append(tables, t.String())
		}
	}
	for _, sr := range group.Series {
		var t strings.Builder
		g.seriesDef(&t, sr)
		series = append(series, t.String())
	}
	list("Enums", "EnumDef", enums)
	list("Types", "TypeDef", types)
	list("Events", "EventDef", events)
	list("Joins", "JoinDef", joins)
	list("Tables", "TableDef", tables)
	list("Series", "SeriesDef", series)
	if body.Len() == 0 {
		return
	}
	b.WriteString("func init() {\n\tloomStatic(func(impl Impl, r *loom.Registry) {\n")
	b.WriteString(body.String())
	b.WriteString("\t})\n}\n")
}

// enumEntry renders an enum's registry entry.
func (g *generator) enumEntry(e *schema.Enum) string {
	if e.Doc != "" {
		return fmt.Sprintf("\t\t\t{Name: %q, Values: %s, Doc: %q},\n", e.Name, stringSlice(e.Values), e.Doc)
	}
	return fmt.Sprintf("\t\t\t{Name: %q, Values: %s},\n", e.Name, stringSlice(e.Values))
}

// typeEntry renders a named type's registry entry: its required fields,
// so the gateway's nested inputs follow the schema's required lists
// (ADR 0004), and its docs.
func (g *generator) typeEntry(t *schema.NamedType) string {
	var b strings.Builder
	if t.Doc != "" || len(fieldDocs(t.Payload)) > 0 {
		fmt.Fprintf(&b, "\t\t\t{\n\t\t\t\tName: %q,\n", t.Name)
		if req := requiredFields(t.Payload); len(req) > 0 {
			fmt.Fprintf(&b, "\t\t\t\tRequired: %s,\n", stringSlice(req))
		}
		writeDocs(&b, "\t\t\t\t", "Doc", t.Doc, "FieldDocs", t.Payload)
		b.WriteString("\t\t\t},\n")
		return b.String()
	}
	if req := requiredFields(t.Payload); len(req) > 0 {
		return fmt.Sprintf("\t\t\t{Name: %q, Required: %s},\n", t.Name, stringSlice(req))
	}
	return fmt.Sprintf("\t\t\t{Name: %q},\n", t.Name)
}

// typesFiles groups the declarations once, not once per output file. These
// are views: never rewrite File on the caller's schema to change the layout.
func (g *generator) typesFiles() map[string]*schema.Schema {
	if g.typesOf != nil {
		return g.typesOf
	}
	groups := map[string]*schema.Schema{"models_gen.go": {}}
	sources := map[string]*schema.Schema{}
	taken := map[string]bool{}
	group := func(src, kind, name string) *schema.Schema {
		if g.cfg.SplitGenerated {
			file := uniqueStem(kind+"_"+safeStem(toSnake(name)), taken) + "_types_gen.go"
			groups[file] = &schema.Schema{}
			return groups[file]
		}
		if src == "" {
			return groups["models_gen.go"]
		}
		if sources[src] == nil {
			sources[src] = &schema.Schema{}
		}
		return sources[src]
	}
	for _, e := range g.s.Enums {
		v := group(e.File, "enum", e.Name)
		v.Enums = append(v.Enums, e)
	}
	for _, t := range g.s.Types {
		v := group(t.File, "type", t.Name)
		v.Types = append(v.Types, t)
	}
	owned := g.eventOwnersOf(g.ownersIn(map[string]bool{}))
	for _, e := range g.s.Events {
		if owned[e.Name] == "" {
			v := group(e.File, "event", e.Name)
			v.Events = append(v.Events, e)
		}
	}
	for _, e := range g.s.Entities {
		v := group(e.File, "entity", e.Name)
		v.Entities = append(v.Entities, e)
	}
	for _, sr := range g.s.Series {
		v := group(sr.File, "series", sr.Name)
		v.Series = append(v.Series, sr)
	}
	for _, st := range g.s.Settings {
		v := group(st.File, "setting", st.Name)
		v.Settings = append(v.Settings, st)
	}
	// Preserve the default layout's path-order collision rule.
	for _, src := range slices.Sorted(maps.Keys(sources)) {
		groups[uniqueStem(typesStem(src), taken)+"_types_gen.go"] = sources[src]
	}
	g.typesOf = groups
	return groups
}

// uniqueStem disambiguates names that normalize alike, including on
// case-insensitive filesystems. Callers visit names in deterministic order.
func uniqueStem(base string, taken map[string]bool) string {
	stem := base
	for n := 2; taken[strings.ToLower(stem)]; n++ {
		stem = fmt.Sprintf("%s_%d", base, n)
	}
	taken[strings.ToLower(stem)] = true
	return stem
}

// typesStem is a schema file's name as a Go file name carries it: its
// base without the extension, every character outside letters, digits
// and underscores replaced by an underscore, and no leading underscore
// or dot, which would have the go tool ignore the file.
func typesStem(src string) string {
	base := filepath.Base(src)
	return safeStem(strings.TrimSuffix(base, filepath.Ext(base)))
}

func safeStem(base string) string {
	var b strings.Builder
	for _, r := range base {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	stem := strings.TrimLeft(b.String(), "_")
	if stem == "" {
		stem = "schema"
	}
	return stem
}

// eventDefEntry renders an event's registry entry, the *loom.EventDef
// literal without its type: "{Name: ...}".
func (g *generator) eventDefEntry(e *schema.Event) string {
	version := e.Version
	if version == 0 {
		version = 1
	}
	pii := ""
	if fields := e.Payload.PIIFields(); len(fields) > 0 {
		pii = fmt.Sprintf(" PII: %s,", stringSlice(fields))
	}
	ups := ""
	if len(e.Upcasts) > 0 {
		var hops []string
		for _, from := range e.Upcasts {
			hops = append(hops, fmt.Sprintf("%d: impl.Upcasts.%s", from, upcastMethod(e, from)))
		}
		ups = fmt.Sprintf(" Upcasts: map[int]loom.UpcastFunc{%s},", strings.Join(hops, ", "))
	}
	ret := ""
	if e.Retired {
		ret = " Retired: true,"
	}
	return fmt.Sprintf("{Name: %q, SchemaVersion: %d, Publish: %v, Service: %q,%s Aliases: %s,%s%s New: func() any { return &%s{} }}",
		e.Name, version, e.Publish, e.Service, ret, stringSlice(e.Aliases), pii, ups, e.Name)
}

func (g *generator) eventDef(b *strings.Builder, e *schema.Event) {
	g.structDef(b, e.Name, e.Payload)
	fmt.Fprintf(b, "func (*%s) LoomEvent() string { return %q }\n\n", e.Name, e.Name)
}

// --- one file per aggregate and record ---

// owner is an aggregate or a record and the loomgen file it is rendered
// into. Exactly one of agg and rec is set.
type owner struct {
	name string
	file string
	agg  *schema.Aggregate
	rec  *schema.Record
}

func (o owner) commands() []*schema.Command {
	if o.agg != nil {
		return o.agg.Commands
	}
	return o.rec.Commands
}

// owners lists the aggregates, then the records, in schema order, each
// with its file: <snake name>_gen.go. A name whose file is already taken —
// by a fixed file (models_gen.go, loom_gen.go, upcasts_gen.go,
// look_gen.go), by a
// schema file's types file, by a reactor's or a schedule's file, or by an
// earlier name that snakes the same way — takes its
// kind appended, then a number. The choice depends on the schema's
// slices only, so it is the same on every run (ADR 0008).
func (g *generator) owners() []owner {
	taken := map[string]bool{}
	for file := range g.typesFiles() {
		taken[strings.TrimSuffix(file, "_gen.go")] = true
	}
	for _, r := range g.reactors() {
		taken[strings.TrimSuffix(r.file, "_gen.go")] = true
	}
	for _, sc := range g.schedules() {
		taken[strings.TrimSuffix(sc.file, "_gen.go")] = true
	}
	return g.ownersIn(taken)
}

// ownersIn is owners with the file names already spoken for.
func (g *generator) ownersIn(taken map[string]bool) []owner {
	// registry is no longer written, and stays spoken for: a product's old
	// registry_gen.go is removed as an orphan, never mistaken for an
	// aggregate's file
	for _, fixed := range []string{"models", "registry", "loom", "upcasts", "look"} {
		taken[fixed] = true
	}
	pick := func(name, kind string) string {
		base := toSnake(name)
		if taken[base] {
			base += "_" + kind
		}
		file := base
		for n := 2; taken[file]; n++ {
			file = fmt.Sprintf("%s_%d", base, n)
		}
		taken[file] = true
		return file + "_gen.go"
	}
	var out []owner
	for _, a := range g.s.Aggregates {
		out = append(out, owner{name: a.Name, file: pick(a.Name, "aggregate"), agg: a})
	}
	for _, r := range g.s.Records {
		out = append(out, owner{name: r.Name, file: pick(r.Name, "record"), rec: r})
	}
	return out
}

// eventOwners maps each event emitted by exactly one aggregate or record
// to that owner's name. An event emitted by several, or by none (a
// @retired or a foreign event), has no owner and is rendered with the
// types of the schema file that declares it.
func (g *generator) eventOwners() map[string]string {
	return g.eventOwnersOf(g.owners())
}

// eventOwnersOf is eventOwners over the owners given: it reads their
// names and commands, never their files.
func (g *generator) eventOwnersOf(owners []owner) map[string]string {
	emitters := map[string]map[string]bool{}
	for _, o := range owners {
		for _, c := range o.commands() {
			for _, e := range c.Emits {
				if emitters[e] == nil {
					emitters[e] = map[string]bool{}
				}
				emitters[e][o.name] = true
			}
		}
	}
	out := map[string]string{}
	for e, by := range emitters {
		if len(by) == 1 {
			out[e] = sortedKeys(by)[0]
		}
	}
	return out
}

// defFunc names the generated function that builds an owner's definition.
func (o owner) defFunc() string {
	if o.agg != nil {
		return "aggregateDef" + o.name
	}
	return "recordDef" + o.name
}

// ownerFile renders one aggregate's or record's file: its commands and
// their Validate, the events only it emits, its state (and fold), its
// Handlers interface, and the function returning its definition with the
// Handle closures over those handlers.
func (g *generator) ownerFile(o owner) string {
	var b strings.Builder
	b.WriteString(header)
	fmt.Fprintf(&b, "package %s\n\n", g.genPkg)
	b.WriteString(`import (
	"context"
	"fmt"
	"time"

	"github.com/go-apis/loom"
	"github.com/google/uuid"
)

var (
	_ context.Context
	_ = fmt.Sprintf
	_ = time.Time{}
	_ = uuid.UUID{}
)

`)
	for _, c := range o.commands() {
		g.commandDef(&b, c)
	}
	owned := g.eventOwners()
	for _, e := range g.s.Events {
		if owned[e.Name] == o.name {
			g.eventDef(&b, e)
		}
	}
	if o.agg != nil {
		g.structDef(&b, o.name, o.agg.State)
		g.foldDef(&b, o.name, g.aggregateEvents(o.agg))
	} else {
		// records don't fold: the state row is the source of truth
		g.structDef(&b, o.name, o.rec.State)
	}

	fmt.Fprintf(&b, "type %sHandlers interface {\n", o.name)
	for _, c := range o.commands() {
		fmt.Fprintf(&b, "\t%s(ctx context.Context, state *%s, cmd *%s) ([]loom.DomainEvent, error)\n", c.Name, o.name, c.Name)
	}
	b.WriteString("}\n\n")

	var state *schema.Payload
	var readRoles []string
	defType, cmdType, stateType := "AggregateDef", "CommandDef", "any"
	if o.agg != nil {
		state, readRoles, stateType = o.agg.State, o.agg.ReadRoles, "loom.AggregateState"
	} else {
		state, readRoles, defType, cmdType = o.rec.State, o.rec.ReadRoles, "RecordDef", "RecordCommandDef"
	}
	fmt.Fprintf(&b, "func %s(h %sHandlers) *loom.%s {\n", o.defFunc(), o.name, defType)
	fmt.Fprintf(&b, "\treturn &loom.%s{\n\t\tName: %q,\n", defType, o.name)
	if o.agg != nil {
		fmt.Fprintf(&b, "\t\tSnapshotEvery: %d,\n", o.agg.Snapshot)
		if o.agg.ArchiveDays > 0 {
			fmt.Fprintf(&b, "\t\tArchiveDays: %d,\n", o.agg.ArchiveDays)
		}
	}
	if pii := state.PIIFields(); len(pii) > 0 {
		fmt.Fprintf(&b, "\t\tStatePII: %s,\n", stringSlice(pii))
	}
	if sec := state.SecretFields(); len(sec) > 0 {
		fmt.Fprintf(&b, "\t\tStateSecret: %s,\n", stringSlice(sec))
	}
	if len(readRoles) > 0 {
		fmt.Fprintf(&b, "\t\tReadRoles: %s,\n", stringSlice(readRoles))
	}
	ownerDoc, readAllow := "", []*schema.Rule(nil)
	if o.agg != nil {
		ownerDoc, readAllow = o.agg.Doc, o.agg.ReadAllow
	} else {
		ownerDoc, readAllow = o.rec.Doc, o.rec.ReadAllow
	}
	writeRules(&b, "\t\t", "ReadAllow", readAllow)
	writeFieldRules(&b, "\t\t", "FieldAllow", state)
	writeDocs(&b, "\t\t", "Doc", ownerDoc, "FieldDocs", state)
	fmt.Fprintf(&b, "\t\tNewState: func() %s { return &%s{} },\n", stateType, o.name)
	if o.agg != nil && len(o.agg.Deadlines) > 0 {
		// each declared deadline: its wait, and the state it holds in
		b.WriteString("\t\tDeadlines: []loom.DeadlineDef{\n")
		for _, d := range o.agg.Deadlines {
			after, _ := d.Duration() // checked when the schema was read
			vals := make([]string, len(d.Values))
			for i, v := range d.Values {
				vals[i] = strconv.Quote(v)
			}
			fmt.Fprintf(&b, "\t\t\t{Name: %q, After: %d, Holds: func(s loom.AggregateState) bool { return loom.ValueIn(s.(*%s).%s, %s) }},\n",
				d.Name, int64(after), o.name, exported(d.Field), strings.Join(vals, ", "))
		}
		b.WriteString("\t\t},\n")
	}
	if o.agg != nil && len(o.agg.Agents) > 0 {
		// each declared agent: the Mesh job kind it is asked as, and how long it is waited on
		b.WriteString("\t\tAgents: []loom.AgentDef{\n")
		for _, a := range o.agg.Agents {
			d, _ := a.Duration() // checked when the schema was read
			fmt.Fprintf(&b, "\t\t\t{Name: %q, Kind: %q, Deadline: %d},\n", a.Name, a.Kind, int64(d))
		}
		b.WriteString("\t\t},\n")
	}
	if o.agg != nil && o.agg.SupervisedBy != nil {
		// the instance's supervisor: its aggregate, and the id the state holds
		fmt.Fprintf(&b, "\t\tParent: &loom.ParentDef{Aggregate: %q, ID: func(s loom.AggregateState) any { return s.(*%s).%s }},\n",
			o.agg.SupervisedBy.Parent, o.name, exported(o.agg.SupervisedBy.Field))
	}
	fmt.Fprintf(&b, "\t\tCommands: []*loom.%s{\n", cmdType)
	for _, c := range o.commands() {
		fmt.Fprintf(&b, "\t\t\t{\n\t\t\t\tName: %q,\n\t\t\t\tNew: func() loom.Command { return &%s{} },\n\t\t\t\tEmits: %s,\n", c.Name, c.Name, stringSlice(c.Emits))
		if pii := c.Payload.PIIFields(); len(pii) > 0 {
			fmt.Fprintf(&b, "\t\t\t\tPII: %s,\n", stringSlice(pii))
		}
		if len(c.Roles) > 0 {
			fmt.Fprintf(&b, "\t\t\t\tRoles: %s,\n", stringSlice(c.Roles))
		}
		writeRules(&b, "\t\t\t\t", "Allow", c.Allow)
		if c.Plan {
			b.WriteString("\t\t\t\tPlan: true,\n")
		}
		if c.Version > 1 {
			fmt.Fprintf(&b, "\t\t\t\tSchemaVersion: %d,\n", c.Version)
		}
		if req := requiredFields(c.Payload); len(req) > 0 {
			fmt.Fprintf(&b, "\t\t\t\tRequired: %s,\n", stringSlice(req))
		}
		writeDocs(&b, "\t\t\t\t", "Doc", c.Doc, "FieldDocs", c.Payload)
		fmt.Fprintf(&b, "\t\t\t\tHandle: func(ctx context.Context, state %s, cmd loom.Command) ([]any, error) {\n", stateType)
		fmt.Fprintf(&b, "\t\t\t\t\tevts, err := h.%s(ctx, state.(*%s), cmd.(*%s))\n", c.Name, o.name, c.Name)
		b.WriteString("\t\t\t\t\treturn asAny(evts), err\n\t\t\t\t},\n\t\t\t},\n")
	}
	b.WriteString("\t\t},\n\t}\n}\n\n")
	g.ownerRegistration(&b, o)
	return b.String()
}

// ownerRegistration renders the owner's binding method on Impl and the
// init that adds it to loomOwners: its def, the events only it emits, its
// uploads and its @table. NewRegistry reads loomOwners, so the fixed
// loom_gen.go never names an aggregate or record (ADR 0008).
//
// bindMethod writes a declaration's two ways into Impl: the binding
// method, which answers impl so bindings chain into one expression, and
// the read of what is bound, on Bound, for a caller that wraps it.
func bindMethod(b *strings.Builder, bind, what, iface, key string) {
	fmt.Fprintf(b, "// %s binds h as %s, and answers impl so that bindings chain.\n// NewRegistry panics if it is never called.\nfunc (impl *Impl) %s(h %s) *Impl {\n\timpl.bind(%q, h)\n\treturn impl\n}\n\n", bind, what, bind, iface, key)
	fmt.Fprintf(b, "// %s is what is bound as %s, nil when nothing is.\nfunc (b Bound) %s() %s {\n\th, _ := b.impl.handlers[%q].(%s)\n\treturn h\n}\n\n", bind, what, bind, iface, key, iface)
}

func (g *generator) ownerRegistration(b *strings.Builder, o owner) {
	kind, field := "aggregate", "Aggregates"
	if o.rec != nil {
		kind, field = "record", "Records"
	}
	bindMethod(b, o.name, fmt.Sprintf("the %s %s's handlers", kind, o.name), o.name+"Handlers", kind+":"+o.name)
	b.WriteString("func init() {\n")
	fmt.Fprintf(b, "\tloomRegister(loomOwner{kind: %q, name: %q, bind: %q, register: func(impl Impl, h any, r *loom.Registry) {\n", kind, o.name, o.name)
	var cmdUps []string // a command's hops are methods of the service-wide CommandUpcasts
	for i, c := range o.commands() {
		if len(c.Upcasts) == 0 {
			continue
		}
		var hops []string
		for _, from := range c.Upcasts {
			hops = append(hops, fmt.Sprintf("%d: impl.CommandUpcasts.%s", from, commandUpcastMethod(c, from)))
		}
		cmdUps = append(cmdUps, fmt.Sprintf("\t\tdef.Commands[%d].Upcasts = map[int]loom.UpcastFunc{%s} // %s\n", i, strings.Join(hops, ", "), c.Name))
	}
	if (o.agg != nil && o.agg.Loop) || len(cmdUps) > 0 {
		fmt.Fprintf(b, "\t\thandlers, _ := h.(%sHandlers) // nil under NewPartialRegistry when nothing is bound\n\t\tdef := %s(handlers)\n", o.name, o.defFunc())
		if o.agg != nil && o.agg.Loop {
			// the loop's look is one method of the service-wide Look
			fmt.Fprintf(b, "\t\tdef.Look = impl.Look.%s\n", lookMethod(o.agg))
		}
		b.WriteString(strings.Join(cmdUps, ""))
		fmt.Fprintf(b, "\t\tr.%s = append(r.%s, def)\n", field, field)
	} else {
		fmt.Fprintf(b, "\t\thandlers, _ := h.(%sHandlers) // nil under NewPartialRegistry when nothing is bound\n\t\tr.%s = append(r.%s, %s(handlers))\n", o.name, field, field, o.defFunc())
	}
	owned := g.eventOwners()
	var events []string
	for _, e := range g.s.Events {
		if owned[e.Name] == o.name {
			events = append(events, g.eventDefEntry(e))
		}
	}
	if len(events) > 0 {
		b.WriteString("\t\tr.Events = append(r.Events,\n")
		for _, e := range events {
			fmt.Fprintf(b, "\t\t\t&loom.EventDef%s,\n", e)
		}
		b.WriteString("\t\t)\n")
	}
	if o.agg != nil {
		if uploads := g.ownerUploads(o.name, o.agg.Commands, o.agg.Uploads); uploads != "" {
			b.WriteString("\t\tr.Uploads = append(r.Uploads,\n" + uploads + "\t\t)\n")
		}
		if o.agg.Table {
			b.WriteString("\t\tr.Tables = append(r.Tables,\n")
			g.tableDef(b, "&loom.TableDef{", o.name, o.agg.State, nil)
			b.WriteString("\t\t)\n")
		}
	} else if uploads := g.ownerUploads(o.name, o.rec.Commands, o.rec.Uploads); uploads != "" {
		b.WriteString("\t\tr.Uploads = append(r.Uploads,\n" + uploads + "\t\t)\n")
	}
	b.WriteString("\t}})\n}\n")
}

// aggregateEvents is what the aggregate's state folds: every event its
// commands emit, and every event declared in its block that is not
// @retired, emitted or not. A command that stops emitting an event, or is
// deleted, leaves the event's fold in place, so its stored rows replay as
// before; only @retired takes a fold away (ADR 0016).
func (g *generator) aggregateEvents(a *schema.Aggregate) []string {
	set := map[string]bool{}
	for _, c := range a.Commands {
		for _, e := range c.Emits {
			set[e] = true
		}
	}
	for _, name := range a.Events {
		if evt := g.s.FindEvent(name); evt != nil && !evt.Retired {
			set[name] = true
		}
	}
	return sortedKeys(set)
}

func (g *generator) entityEvents(e *schema.Entity) []string {
	set := map[string]bool{}
	for _, p := range g.s.Projections {
		if p.Entity != e.Name {
			continue
		}
		for _, sub := range p.Subscriptions {
			set[sub.Event] = true
		}
	}
	return sortedKeys(set)
}

func (g *generator) structDef(b *strings.Builder, name string, pl *schema.Payload) {
	fmt.Fprintf(b, "type %s struct {\n", name)
	if pl != nil {
		for _, field := range sortedKeys(boolKeys(pl.Properties)) {
			fmt.Fprintf(b, "\t%s %s `json:%q`\n", exported(field), g.goType(pl.Properties[field]), field)
		}
	}
	b.WriteString("}\n\n")
}

func (g *generator) commandDef(b *strings.Builder, c *schema.Command) {
	fmt.Fprintf(b, "type %s struct {\n\tloom.CommandBase\n\n", c.Name)
	if c.Payload != nil {
		for _, field := range sortedKeys(boolKeys(c.Payload.Properties)) {
			fmt.Fprintf(b, "\t%s %s `json:%q`\n", exported(field), g.goType(c.Payload.Properties[field]), field)
		}
	}
	b.WriteString("}\n\n")
	fmt.Fprintf(b, "func (*%s) LoomCommand() string { return %q }\n\n", c.Name, c.Name)
	g.commandValidate(b, c)
}

// enumDef generates the named string type, its constants, and Valid().
func (g *generator) enumDef(b *strings.Builder, e *schema.Enum) {
	fmt.Fprintf(b, "type %s string\n\nconst (\n", e.Name)
	for _, v := range e.Values {
		fmt.Fprintf(b, "\t%s%s %s = %q\n", e.Name, exported(v), e.Name, v)
	}
	b.WriteString(")\n\n")
	fmt.Fprintf(b, "func (v %s) Valid() bool {\n\tswitch v {\n\tcase ", e.Name)
	for i, v := range e.Values {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(b, "%s%s", e.Name, exported(v))
	}
	b.WriteString(":\n\t\treturn true\n\t}\n\treturn false\n}\n\n")
}

// commandValidate generates Validate() for commands with enum fields:
// the dispatcher rejects values outside the set before the handler runs.
// Optional (nullable, non-required) fields may be empty.
func (g *generator) commandValidate(b *strings.Builder, c *schema.Command) {
	if c.Payload == nil {
		return
	}
	required := map[string]bool{}
	for _, r := range c.Payload.Required {
		required[r] = true
	}
	var checks []string
	for _, field := range sortedKeys(boolKeys(c.Payload.Properties)) {
		pl := c.Payload.Properties[field]
		switch {
		case pl.Ref != "" && g.s.FindEnum(pl.Ref) != nil:
			cond := fmt.Sprintf("!c.%s.Valid()", exported(field))
			if !required[field] && !pl.Nullable {
				cond = fmt.Sprintf("c.%s != \"\" && ", exported(field)) + cond
			} else if pl.Nullable {
				cond = fmt.Sprintf("c.%s != nil && !c.%s.Valid()", exported(field), exported(field))
			}
			checks = append(checks, fmt.Sprintf("\tif %s {\n\t\treturn fmt.Errorf(\"%s must be one of the %s values\")\n\t}\n", cond, field, pl.Ref))
		case pl.Type == "array" && pl.Items != nil && pl.Items.Ref != "" && g.s.FindEnum(pl.Items.Ref) != nil:
			checks = append(checks, fmt.Sprintf("\tfor _, v := range c.%s {\n\t\tif !v.Valid() {\n\t\t\treturn fmt.Errorf(\"%s must hold %s values\")\n\t\t}\n\t}\n", exported(field), field, pl.Items.Ref))
		}
	}
	if len(checks) == 0 {
		return
	}
	fmt.Fprintf(b, "func (c *%s) Validate() error {\n", c.Name)
	for _, ch := range checks {
		b.WriteString(ch)
	}
	b.WriteString("\treturn nil\n}\n\n")
}

// foldDef generates the state's Fold: per event, assignments for every
// field the state and the event share by json name.
func (g *generator) foldDef(b *strings.Builder, stateName string, events []string) {
	fmt.Fprintf(b, "func (s *%s) Fold(eventType string, data any) error {\n\tswitch e := data.(type) {\n", stateName)
	state := g.stateOf(stateName)
	for _, evtName := range events {
		evt := g.s.FindEvent(evtName)
		if evt == nil || evt.Payload == nil {
			continue
		}
		fmt.Fprintf(b, "\tcase *%s:\n", evtName)
		wrote := false
		for _, field := range sortedKeys(boolKeys(evt.Payload.Properties)) {
			sp, ok := state.Properties[field]
			if !ok {
				continue
			}
			ep := evt.Payload.Properties[field]
			line := g.foldAssign(exported(field), sp, ep)
			if line == "" {
				continue
			}
			fmt.Fprintf(b, "\t\t%s\n", line)
			wrote = true
		}
		if !wrote {
			b.WriteString("\t\t_ = e // no shared fields\n")
		}
	}
	b.WriteString("\tcase nil:\n\t\t_ = e\n\t\treturn loomErrNilEvent(eventType)\n")
	b.WriteString("\t}\n\treturn nil\n}\n\n")
}

func (g *generator) stateOf(name string) *schema.Payload {
	for _, a := range g.s.Aggregates {
		if a.Name == name {
			return a.State
		}
	}
	for _, e := range g.s.Entities {
		if e.Name == name {
			return e.State
		}
	}
	return &schema.Payload{}
}

// foldAssign emits one state-field assignment, bridging optionality between
// the event's and the state's Go types.
func (g *generator) foldAssign(field string, state, evt *schema.Payload) string {
	st, et := g.goType(state), g.goType(evt)
	switch {
	case st == et:
		return fmt.Sprintf("s.%s = e.%s", field, field)
	case st == "*"+et:
		return fmt.Sprintf("v%s := e.%s\n\t\ts.%s = &v%s", field, field, field, field)
	case et == "*"+st:
		return fmt.Sprintf("if e.%s != nil {\n\t\t\ts.%s = *e.%s\n\t\t}", field, field, field)
	default:
		return "" // incompatible shapes: schema author's explicit mismatch, skipped
	}
}

func (g *generator) goType(pl *schema.Payload) string {
	t := g.goTypeCore(pl)
	if pl != nil && pl.Nullable && !strings.HasPrefix(t, "[]") && !strings.HasPrefix(t, "map[") && t != "any" {
		return "*" + t
	}
	return t
}

func (g *generator) goTypeCore(pl *schema.Payload) string {
	if pl == nil {
		return "any"
	}
	if pl.Ref != "" {
		return pl.Ref
	}
	switch pl.Type {
	case "string":
		switch pl.Format {
		case "uuid":
			return "uuid.UUID"
		case "date-time":
			return "time.Time"
		case "byte":
			return "[]byte"
		default:
			return "string"
		}
	case "integer":
		return "int64"
	case "number":
		return "float64"
	case "boolean":
		return "bool"
	case "array":
		return "[]" + g.goType(pl.Items)
	case "object":
		if pl.Format == "file" {
			return "loom.FileRef"
		}
		return "map[string]any"
	default:
		return "any"
	}
}

// --- typed entity tables (@table) ---

// tableColumns derives the column shape of an @table entity: one column
// per state field, in sorted field order. Scalars get real SQL types;
// arrays, maps, named types, files, and bytes ride jsonb. All data columns
// are nullable — upserts always write every column, so NOT NULL would only
// buy ADD COLUMN pain on shape changes.
func (g *generator) tableColumns(pl *schema.Payload) []loom.TableColumn {
	var out []loom.TableColumn
	if pl == nil {
		return out
	}
	// @pii fields never become columns: entities reject the combination
	// outright, and @table aggregates keep sealed state out of the mirror
	pii := map[string]bool{}
	for _, f := range pl.PIIFields() {
		pii[f] = true
	}
	for _, field := range sortedKeys(boolKeys(pl.Properties)) {
		if pii[field] {
			continue
		}
		out = append(out, loom.TableColumn{Name: field, Type: g.sqlType(pl.Properties[field])})
	}
	return out
}

func (g *generator) sqlType(pl *schema.Payload) string {
	if pl != nil && pl.Ref != "" && g.s.FindEnum(pl.Ref) != nil {
		return "text" // an enum is its string value at rest
	}
	if pl == nil || pl.Ref != "" {
		return "jsonb"
	}
	switch pl.Type {
	case "string":
		switch pl.Format {
		case "uuid":
			return "uuid"
		case "date-time":
			return "timestamptz"
		case "byte":
			return "jsonb" // base64 via the json round-trip, like the doc store
		default:
			return "text"
		}
	case "integer":
		return "bigint"
	case "number":
		return "double precision"
	case "boolean":
		return "boolean"
	default:
		return "jsonb"
	}
}

func (g *generator) tableName(name string) string {
	return "loom_t_" + identLower(g.s.Service) + "_" + toSnake(name)
}

func (g *generator) tableDDL(name string, pl *schema.Payload) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (\n", g.tableName(name))
	b.WriteString("\tservice    text NOT NULL,\n\tnamespace  text NOT NULL,\n\tid         uuid NOT NULL,\n")
	for _, col := range g.tableColumns(pl) {
		fmt.Fprintf(&b, "\t%q %s,\n", col.Name, col.Type)
	}
	// Postgres accepts a bare function call as a column DEFAULT; SQLite's
	// grammar does not — it wants a literal, a signed number, or a
	// parenthesized expression — so a SQLite target wraps now() in its
	// own parens. Either way the default is never actually read: every
	// upsert supplies updated_at explicitly (tableUpsert/tableUpsertBatch).
	now := "now()"
	if g.cfg.Target == "sqlite" {
		now = "(now())"
	}
	fmt.Fprintf(&b, "\tupdated_at timestamptz NOT NULL DEFAULT %s,\n\tPRIMARY KEY (service, namespace, id)\n);", now)
	return b.String()
}

// tablePayloads lists every @table shape in declaration order: entities
// first, then aggregates whose state mirrors into a typed table. Only an
// entity may declare indexes (schema.Validate refuses them on an
// aggregate's mirror table).
func (g *generator) tablePayloads() []struct {
	Name    string
	State   *schema.Payload
	Indexes []*schema.Index
} {
	var out []struct {
		Name    string
		State   *schema.Payload
		Indexes []*schema.Index
	}
	for _, e := range g.s.Entities {
		if e.Table {
			out = append(out, struct {
				Name    string
				State   *schema.Payload
				Indexes []*schema.Index
			}{e.Name, e.State, e.Indexes})
		}
	}
	for _, a := range g.s.Aggregates {
		if a.Table {
			out = append(out, struct {
				Name    string
				State   *schema.Payload
				Indexes []*schema.Index
			}{a.Name, a.State, nil})
		}
	}
	return out
}

// indexDDL renders the full CREATE INDEX statement for one declared index.
// On Postgres (the default) it is CREATE INDEX CONCURRENTLY: CONCURRENTLY
// cannot run inside a transaction, so Migrate (item 3) issues it on its own
// connection after the migration commits. SQLite has no concurrent index
// build — nothing else in a single process holds the table open against
// it — so a SQLite target drops CONCURRENTLY, the one piece of this
// statement SQLite's parser rejects outright. SQLite's CREATE INDEX also
// rejects any explicit NULLS FIRST/LAST (its parser calls it "unsupported
// use of NULLS LAST" even when it only restates a column's own default
// null order), so a SQLite target drops that too, keeping ASC/DESC.
func (g *generator) indexDDL(tableName string, idx *schema.Index) string {
	cols := make([]string, len(idx.Columns))
	for i, c := range idx.Columns {
		col := fmt.Sprintf("%q", c.Name)
		if c.Desc {
			col += " DESC"
		}
		if g.cfg.Target != "sqlite" {
			switch c.Nulls {
			case "first":
				col += " NULLS FIRST"
			case "last":
				col += " NULLS LAST"
			}
		}
		cols[i] = col
	}
	concurrently := " CONCURRENTLY"
	if g.cfg.Target == "sqlite" {
		concurrently = ""
	}
	return fmt.Sprintf("CREATE INDEX%s IF NOT EXISTS %s ON %s (%s);", concurrently, idx.Name, tableName, strings.Join(cols, ", "))
}

// sqliteRefusedIndex reports the jsonb-backed column (if any) of idx that
// a SQLite target cannot index: an array, map, named type, file, or bytes
// field, which only means anything to a query as a GIN/containment index
// on Postgres (ADR 0011's declared indexes are otherwise plain btree).
// SQLite has no such index, and a plain one over the serialized text would
// not match what the column means, so generate refuses rather than build
// something that errors — or silently does the wrong thing — at run time.
func sqliteRefusedIndex(colType map[string]string, idx *schema.Index) (col, typ string, bad bool) {
	for _, c := range idx.Columns {
		if t := colType[c.Name]; t == "jsonb" {
			return c.Name, t, true
		}
	}
	return "", "", false
}

// tablesSQL keeps each table together with its indexes and each series
// with its partition and policy notes. The default is one review artifact.
func (g *generator) tablesSQL() (map[string]string, error) {
	builders := map[string]*strings.Builder{}
	taken := map[string]bool{}
	artifact := func(kind, name string) *strings.Builder {
		file := "tables_gen.sql"
		if g.cfg.SplitGenerated {
			file = uniqueStem(kind+"_"+safeStem(toSnake(name)), taken) + "_gen.sql"
		}
		if b := builders[file]; b != nil {
			return b
		}
		b := new(strings.Builder)
		b.WriteString("-- Code generated by loom generate. DO NOT EDIT.\n--\n-- Typed tables for @table entities/aggregates and series. Migrate\n-- executes these and then applies an additive column diff; incompatible\n-- drift is an error. @table remediation is drop table, Migrate, Rebuild;\n-- series data is NOT rebuildable — incompatible series drift is migrated\n-- by hand. On TimescaleDB, Migrate turns each series table into a\n-- hypertable on its time column (with a retention policy for @retain);\n-- on plain Postgres a @retain series is range-partitioned by day.\n\n")
		builders[file] = b
		return b
	}
	for _, t := range g.tablePayloads() {
		b := artifact("table", t.Name)
		b.WriteString(g.tableDDL(t.Name, t.State))
		b.WriteString("\n\n")
		colType := map[string]string{"service": "text", "namespace": "text", "id": "uuid", "updated_at": "timestamptz"}
		for _, col := range g.tableColumns(t.State) {
			colType[col.Name] = col.Type
		}
		for _, idx := range t.Indexes {
			if g.cfg.Target == "sqlite" {
				if col, _, bad := sqliteRefusedIndex(colType, idx); bad {
					return nil, fmt.Errorf("gen: table %s index %s indexes %q, a jsonb column — SQLite has no GIN/jsonb-operator index for it; drop the index or the field from it", g.tableName(t.Name), idx.Name, col)
				}
			}
			if idx.Supersedes != "" {
				fmt.Fprintf(b, "-- %s is superseded by %s: its declared `query` now prepends service, namespace\n-- to its filter columns (ADR 0011, amended 2026-12-01), which changed this index's\n-- default name. Migrate only ever creates what is declared, so a database migrated\n-- before the amendment still carries the old index, unused — drop it by hand once\n-- nothing needs it.\n", idx.Supersedes, idx.Name)
			}
			b.WriteString(g.indexDDL(g.tableName(t.Name), idx))
			b.WriteString("\n\n")
		}
	}
	for _, sr := range g.s.Series {
		b := artifact("series", sr.Name)
		b.WriteString(g.seriesDDL(sr))
		b.WriteString("\n\n")
		if sr.RetainDays > 0 && g.cfg.Target != "sqlite" {
			fmt.Fprintf(b, "-- @retain(%dd): on plain Postgres Migrate creates the partitioned form instead and drops day partitions past retention;\n-- on TimescaleDB it adds a retention policy to the hypertable.\n", sr.RetainDays)
			b.WriteString(g.seriesDDLForm(sr, true))
			b.WriteString("\n\n")
		}
		if sr.CompressDays > 0 {
			fmt.Fprintf(b, "-- @compress(%dd): on TimescaleDB Migrate enables compression segmented by service and namespace and adds a compression policy;\n-- ordinary PostgreSQL and SQLite ignore this policy.\n\n", sr.CompressDays)
		}
		if len(sr.Rollups) > 0 {
			fmt.Fprintf(b, "-- @rollup(%s): on TimescaleDB Migrate keeps one continuous aggregate per unit, grouped by every dim;\n-- on ordinary PostgreSQL and SQLite bucket queries read this table.\n\n", strings.Join(sr.Rollups, ", "))
		}
	}
	out := map[string]string{}
	for name, b := range builders {
		out[name] = b.String()
	}
	return out, nil
}

// --- series tables ---

func (g *generator) seriesTableName(name string) string {
	return "loom_s_" + identLower(g.s.Service) + "_" + toSnake(name)
}

// seriesDDL renders a series' CREATE TABLE: identity columns (dims/keys
// and the time field) NOT NULL, value columns nullable (additive shape
// changes leave older rows NULL), primary key (service, namespace,
// identity..., time) — the time column last, which is also what
// TimescaleDB requires of a hypertable's unique index.
func (g *generator) seriesDDL(sr *schema.Series) string {
	return g.seriesDDLForm(sr, false)
}

// seriesDDLForm renders the plain or the range-partitioned form.
func (g *generator) seriesDDLForm(sr *schema.Series, partitioned bool) string {
	notNull := map[string]bool{sr.Time: true}
	for _, d := range sr.Dims {
		notNull[d] = true
	}
	for _, k := range sr.Keys {
		notNull[k] = true
	}
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE IF NOT EXISTS %s (\n", g.seriesTableName(sr.Name))
	b.WriteString("\tservice    text NOT NULL,\n\tnamespace  text NOT NULL,\n")
	for _, col := range g.tableColumns(sr.State) {
		fmt.Fprintf(&b, "\t%q %s", col.Name, col.Type)
		if notNull[col.Name] {
			b.WriteString(" NOT NULL")
		}
		b.WriteString(",\n")
	}
	pk := []string{"service", "namespace"}
	for _, f := range sr.IdentityFields() {
		pk = append(pk, fmt.Sprintf("%q", f))
	}
	pk = append(pk, fmt.Sprintf("%q", sr.Time))
	fmt.Fprintf(&b, "\tPRIMARY KEY (%s)\n)", strings.Join(pk, ", "))
	if partitioned {
		// The time column closes the primary key, so it is a valid
		// partition key; Migrate picks this form on plain Postgres for a
		// @retain series and drops whole day partitions on expiry.
		fmt.Fprintf(&b, " PARTITION BY RANGE (%q)", sr.Time)
	}
	b.WriteString(";")
	return b.String()
}

// --- the fixed files ---

// scaffold renders loom_gen.go: Impl, NewRegistry and the tables every
// declaration's own file adds itself to. It names nothing the schema
// declares but the service, so a schema change edits it only when the
// first upcast or @loop arrives, or the last one goes: each is one field
// on Impl.
func (g *generator) scaffold() string {
	var b strings.Builder
	b.WriteString(header)
	fmt.Fprintf(&b, "package %s\n\n", g.genPkg)
	b.WriteString(`import (
	"fmt"
	"sort"

	"github.com/go-apis/loom"
)

func loomErrNilEvent(eventType string) error {
	return fmt.Errorf("nil payload for event %s", eventType)
}

// Impl holds the service's implementations. Each aggregate, record,
// policy, process and @fold projection binds through a method its own
// file declares (impl.Order(h), impl.ShipOnPayment(h)), so adding one
// never edits this file.
type Impl struct {
`)
	// the two implementations no declaration's file holds are fields,
	// here once the schema has an upcast or a @loop at all
	if len(g.upcastHops()) > 0 {
		b.WriteString("\t// Upcasts is the hand-written migration hops (upcasts_gen.go).\n\tUpcasts EventUpcasts\n")
	}
	if len(g.commandUpcastHops()) > 0 {
		b.WriteString("\t// CommandUpcasts is the hand-written hops for stored commands\n\t// (upcasts_gen.go).\n\tCommandUpcasts CommandUpcasts\n")
	}
	if len(g.loopingAggregates()) > 0 {
		b.WriteString("\t// Look is the recurring look each @loop aggregate declares (look_gen.go).\n\tLook Look\n")
	}
	b.WriteString(`
	// handlers holds what the binding methods set, by kind and name.
	handlers map[string]any
}

// NewRegistry builds the service's registry from what each generated
// file registered for itself: no file lists the whole of it. It panics,
// naming it, on a declaration impl binds nothing to.
func NewRegistry(impl Impl) *loom.Registry { return loomRegistry(impl, false) }

// NewPartialRegistry is the whole registry, as NewRegistry builds it,
// from an impl that need not bind everything: a declaration impl binds
// nothing to is there with its definition and no implementation, and
// panics only when loom calls it. It is for a test, which binds the one
// handler it tests, or none to read the schema's definitions; a service
// starts on NewRegistry.
func NewPartialRegistry(impl Impl) *loom.Registry { return loomRegistry(impl, true) }

func loomRegistry(impl Impl, partial bool) *loom.Registry {
`)
	// an older hand-owned registry.go compiles with the field unset; fail
	// at boot with a pointed message instead of a nil-deref later
	if len(g.upcastHops()) > 0 {
		b.WriteString("\tif impl.Upcasts == nil {\n\t\tpanic(\"loomgen: the schema declares upcasts — wire Impl.Upcasts (see the Upcasts stub; your registry.go predates it)\")\n\t}\n")
	}
	if len(g.commandUpcastHops()) > 0 {
		b.WriteString("\tif impl.CommandUpcasts == nil {\n\t\tpanic(\"loomgen: the schema declares command upcasts — wire Impl.CommandUpcasts (see the CommandUpcasts stub; your registry.go predates it)\")\n\t}\n")
	}
	if len(g.loopingAggregates()) > 0 {
		b.WriteString("\tif impl.Look == nil {\n\t\tpanic(\"loomgen: the schema declares @loop — wire Impl.Look (see the Look stub; your registry.go predates it)\")\n\t}\n")
	}
	b.WriteString(`	r := &loom.Registry{
`)
	fmt.Fprintf(&b, "\t\tService: %q,\n", g.s.Service)
	b.WriteString(`		Aggregates:  []*loom.AggregateDef{},
		Records:     []*loom.RecordDef{},
		Events:      []*loom.EventDef{},
		Policies:    []*loom.ReactorDef{},
		Processes:   []*loom.ReactorDef{},
		Types:       []*loom.TypeDef{},
		Projections: []*loom.ProjectionDef{},
	}
	loomRegisterAll(impl, r, partial)
	return r
}

// loomOwner is one declaration's part of the registry that needs an
// implementation: an aggregate, a record, a policy, a process or a @fold
// projection. Each adds its own to loomOwners in its file's init.
type loomOwner struct {
	kind string // "aggregate", "record", "policy", "process" or "projection"
	name string
	// bind is the Impl method that hands it its implementation
	bind     string
	register func(impl Impl, h any, r *loom.Registry)
}

var (
	loomOwners []loomOwner
	// loomStatics is the parts of the registry that need no
	// implementation: enums, types, shared events, tables, series,
	// schedules and projections with no hand-written fold, each added by
	// the file that declares it.
	loomStatics []func(impl Impl, r *loom.Registry)
)

func loomRegister(o loomOwner) { loomOwners = append(loomOwners, o) }

func loomStatic(f func(impl Impl, r *loom.Registry)) { loomStatics = append(loomStatics, f) }

func (impl *Impl) bind(key string, h any) {
	if impl.handlers == nil {
		impl.handlers = map[string]any{}
	}
	impl.handlers[key] = h
}

// Bound reads what impl's binding methods bound, each by the method's
// own name: BoundBy(&impl).Order() is the Order aggregate's handlers. It
// is for a caller that wraps one before it becomes a registry —
// impl.Order(logged{BoundBy(&impl).Order()}) — as a test does to stand
// between a handler and loom.
type Bound struct{ impl *Impl }

// BoundBy is the read of what impl has bound.
func BoundBy(impl *Impl) Bound { return Bound{impl} }

var loomKindOrder = map[string]int{"aggregate": 0, "record": 1, "policy": 2, "process": 3, "projection": 4}

// loomRegisterAll adds every declaration to the registry and puts each
// list in name order — never init order — so the registry is the same on
// every boot. A declaration whose implementation was never bound panics
// with its name, or under partial is registered with none.
func loomRegisterAll(impl Impl, r *loom.Registry, partial bool) {
	owners := append([]loomOwner(nil), loomOwners...)
	sort.Slice(owners, func(i, j int) bool {
		if owners[i].kind != owners[j].kind {
			return loomKindOrder[owners[i].kind] < loomKindOrder[owners[j].kind]
		}
		return owners[i].name < owners[j].name
	})
	for _, o := range owners {
		h := impl.handlers[o.kind+":"+o.name]
		if h == nil && !partial {
			panic(fmt.Sprintf("loomgen: %s %s has no implementation — call impl.%s(...) on the Impl you pass to NewRegistry (your registry.go predates it)", o.kind, o.name, o.bind))
		}
		o.register(impl, h, r)
	}
	for _, static := range loomStatics {
		static(impl, r)
	}
	sort.Slice(r.Events, func(i, j int) bool { return r.Events[i].Name < r.Events[j].Name })
	sort.Slice(r.Enums, func(i, j int) bool { return r.Enums[i].Name < r.Enums[j].Name })
	sort.Slice(r.Types, func(i, j int) bool { return r.Types[i].Name < r.Types[j].Name })
	sort.Slice(r.Series, func(i, j int) bool { return r.Series[i].Name < r.Series[j].Name })
	sort.Slice(r.Schedules, func(i, j int) bool { return r.Schedules[i].Name < r.Schedules[j].Name })
	sort.Slice(r.Settings, func(i, j int) bool { return r.Settings[i].Name < r.Settings[j].Name })
	sort.Slice(r.Tables, func(i, j int) bool { return r.Tables[i].Entity < r.Tables[j].Entity })
	sort.Slice(r.Projections, func(i, j int) bool { return r.Projections[i].Name < r.Projections[j].Name })
	sort.Slice(r.Joins, func(i, j int) bool {
		if r.Joins[i].OnEntity != r.Joins[j].OnEntity {
			return r.Joins[i].OnEntity < r.Joins[j].OnEntity
		}
		return r.Joins[i].Field < r.Joins[j].Field
	})
}

func asAny[T any](in []T) []any {
	out := make([]any, len(in))
	for i, v := range in {
		out[i] = v
	}
	return out
}

func checkDispatches(reactor, event string, allowed []string, cmds []loom.Command) error {
	for _, cmd := range cmds {
		ok := false
		for _, a := range allowed {
			if cmd.LoomCommand() == a {
				ok = true
				break
			}
		}
		if !ok {
			return fmt.Errorf("%s on %s dispatched undeclared command %s", reactor, event, cmd.LoomCommand())
		}
	}
	return nil
}
`)
	return b.String()
}

// upcasts renders upcasts_gen.go: the one interface the service's
// hand-written migration hops satisfy. Written once the schema declares
// an upcast.
func (g *generator) upcasts() string {
	var b strings.Builder
	b.WriteString(header)
	fmt.Fprintf(&b, "package %s\n\n", g.genPkg)
	if ups := g.upcastHops(); len(ups) > 0 {
		b.WriteString("// EventUpcasts lifts stored payloads written under older @v versions:\n// raw JSON of version n in, raw JSON of version n+1 out. Hops chain at\n// decode time.\ntype EventUpcasts interface {\n")
		for _, u := range ups {
			fmt.Fprintf(&b, "\t%s(data []byte) ([]byte, error)\n", u.method)
		}
		b.WriteString("}\n")
	}
	if ups := g.commandUpcastHops(); len(ups) > 0 {
		if len(g.upcastHops()) > 0 {
			b.WriteString("\n")
		}
		b.WriteString("// CommandUpcasts lifts stored commands (timers, batch items, plans)\n// written under older @v versions: raw JSON of version n in, raw JSON of\n// version n+1 out. Hops chain when the command is read to run.\ntype CommandUpcasts interface {\n")
		for _, u := range ups {
			fmt.Fprintf(&b, "\t%s(data []byte) ([]byte, error)\n", u.method)
		}
		b.WriteString("}\n")
	}
	return b.String()
}

// look renders look_gen.go: the one interface the service's recurring
// looks satisfy, a method per @loop aggregate — loom calls each on an
// interval and waits between calls, built in, so an implementation never
// hand-rolls the wait a process does with NotYet and @retry (ADR 0012).
// Written once the schema declares a @loop.
func (g *generator) look() string {
	var b strings.Builder
	b.WriteString(header)
	fmt.Fprintf(&b, "package %s\n\n", g.genPkg)
	b.WriteString("import (\n\t\"context\"\n\n\t\"github.com/go-apis/loom\"\n)\n\n")
	b.WriteString("// Look drives the recurring look each @loop aggregate declares: loom\n// calls the aggregate's method on an interval and waits between calls —\n// the wait is built in — until it has commands to dispatch.\ntype Look interface {\n")
	for _, a := range g.loopingAggregates() {
		fmt.Fprintf(&b, "\t%s(ctx context.Context) ([]loom.Command, error)\n", lookMethod(a))
	}
	b.WriteString("}\n")
	for _, a := range g.loopingAggregates() {
		for _, ag := range a.Agents {
			fn := exported(a.Name) + exported(ag.Name)
			fmt.Fprintf(&b, "\n// %sAgent names the %s agent a %s declares, for LookingAt(ctx).Agent.\nconst %sAgent = %q\n", fn, ag.Name, a.Name, fn, ag.Name)
			fmt.Fprintf(&b, "\n// Ask%s asks the %s agent for the %s being looked at: a Mesh job of\n// kind %q, waited on for %s (loom.AskAgent). Asking while it is open\n// does nothing.\nfunc Ask%s(ctx context.Context, ask loom.AgentAsk) error {\n\treturn loom.AskAgent(ctx, %sAgent, ask)\n}\n",
				fn, ag.Name, a.Name, ag.Kind, ag.Deadline, fn, fn)
		}
	}
	return b.String()
}

// --- one file per schedule ---

// scheduled is a schedule and the loomgen file it is rendered into.
type scheduled struct {
	file string
	sc   *schema.Schedule
}

// schedules lists the schedules in schema order, each with its file:
// <snake name>_schedule_gen.go, numbered when two names snake the same
// way.
func (g *generator) schedules() []scheduled {
	taken := map[string]bool{}
	var out []scheduled
	for _, sc := range g.s.Schedules {
		base := toSnake(sc.Name) + "_schedule"
		file := base
		for n := 2; taken[file]; n++ {
			file = fmt.Sprintf("%s_%d", base, n)
		}
		taken[file] = true
		out = append(out, scheduled{file: file + "_gen.go", sc: sc})
	}
	return out
}

// scheduleFile renders one schedule's file: an init that adds its
// definition to the registry.
func (g *generator) scheduleFile(x scheduled) string {
	var b strings.Builder
	b.WriteString(header)
	fmt.Fprintf(&b, "package %s\n\nimport \"github.com/go-apis/loom\"\n\n", g.genPkg)
	sc := x.sc
	every, _ := sc.Interval() // Validate has parsed it
	b.WriteString("func init() {\n\tloomStatic(func(impl Impl, r *loom.Registry) {\n\t\tr.Schedules = append(r.Schedules, &loom.ScheduleDef{\n")
	fmt.Fprintf(&b, "\t\t\tName: %q,\n\t\t\tEvery: %d, // every %s\n\t\t\tCommand: %q,\n", sc.Name, every, sc.Every, sc.Command)
	if sc.Doc != "" {
		fmt.Fprintf(&b, "\t\t\tDoc: %q,\n", sc.Doc)
	}
	fmt.Fprintf(&b, "\t\t\tNew: func() loom.Command {\n\t\t\t\treturn &%s{CommandBase: loom.ScheduleTarget(%q, %q, %q, %q)}\n\t\t\t},\n",
		sc.Command, g.s.Service, sc.Name, sc.Namespace, sc.ID)
	b.WriteString("\t\t})\n\t})\n}\n")
	return b.String()
}

// projectionDef renders one projection's registry entry, opened with
// open ("{" inside a slice literal, "&loom.ProjectionDef{" on its own).
// folds is the expression holding a @fold projection's hand-written
// folds.
func (g *generator) projectionDef(b *strings.Builder, open string, p *schema.Projection, folds string) {
	fmt.Fprintf(b, "\t\t\t%s\n\t\t\t\tName: %q,\n\t\t\t\tEntity: %q,\n\t\t\t\tEvents: %s,\n", open, p.Name, p.Entity, stringSlice(eventNames(p)))
	if ent := g.s.FindEntity(p.Entity); ent != nil {
		if pii := ent.State.PIIFields(); len(pii) > 0 {
			fmt.Fprintf(b, "\t\t\t\tPII: %s,\n", stringSlice(pii))
		}
		if len(ent.ReadRoles) > 0 {
			fmt.Fprintf(b, "\t\t\t\tEntityReadRoles: %s,\n", stringSlice(ent.ReadRoles))
		}
		writeRules(b, "\t\t\t\t", "EntityReadAllow", ent.ReadAllow)
		writeFieldRules(b, "\t\t\t\t", "EntityFieldAllow", ent.State)
		writeDocs(b, "\t\t\t\t", "EntityDoc", ent.Doc, "EntityFieldDocs", ent.State)
	}
	fmt.Fprintf(b, "\t\t\t\tNewState: func() loom.EntityState { return &%s{} },\n", p.Entity)
	keyed := false
	for _, sub := range p.Subscriptions {
		keyed = keyed || sub.Key != ""
	}
	if keyed {
		// key(field): child events land on the parent-keyed row
		b.WriteString("\t\t\t\tEntityID: func(evt *loom.Event) uuid.UUID {\n\t\t\t\t\tswitch e := evt.Data.(type) {\n")
		for _, sub := range p.Subscriptions {
			if sub.Key == "" {
				continue
			}
			fmt.Fprintf(b, "\t\t\t\t\tcase *%s:\n\t\t\t\t\t\treturn e.%s\n", sub.Event, exported(sub.Key))
		}
		b.WriteString("\t\t\t\t\t}\n\t\t\t\t\treturn evt.AggregateID\n\t\t\t\t},\n")
	} else {
		b.WriteString("\t\t\t\tEntityID: func(evt *loom.Event) uuid.UUID { return evt.AggregateID },\n")
	}
	if p.Fold {
		fmt.Fprintf(b, "\t\t\t\tFold: func(state loom.EntityState, evt *loom.Event) error {\n\t\t\t\t\tswitch data := evt.Data.(type) {\n")
		for _, sub := range p.Subscriptions {
			fmt.Fprintf(b, "\t\t\t\t\tcase *%s:\n\t\t\t\t\t\treturn %s.On%s(state.(*%s), evt, data)\n", sub.Event, folds, sub.Event, p.Entity)
		}
		fmt.Fprintf(b, "\t\t\t\t\t}\n\t\t\t\t\treturn fmt.Errorf(\"projection %s: unroutable event %%s\", evt.Type)\n\t\t\t\t},\n", p.Name)
	}
	b.WriteString("\t\t\t},\n")
}

// A @table entity's registry entry is added by the types file of the
// schema file that declares it, a @table aggregate's by its own file: the
// DDL and column shape Migrate applies, and the typed value extractor
// upserts ride on (jsonb columns pre-marshaled via loom.JSONValue so the
// driver never guesses at encoding). Aggregate state structs satisfy
// loom.EntityState (same Fold shape), so both kinds share the extractor
// signature.

// tableDef renders one TableDef entry; open is how it begins: "{" in a
// slice literal, "&loom.TableDef{" in an append. indexes is nil for an
// aggregate's mirror table — only an entity may declare them.
func (g *generator) tableDef(b *strings.Builder, open, name string, state *schema.Payload, indexes []*schema.Index) {
	fmt.Fprintf(b, "\t\t\t%s\n\t\t\t\tEntity: %q,\n\t\t\t\tName: %q,\n\t\t\t\tDDL: `%s`,\n", open, name, g.tableName(name), g.tableDDL(name, state))
	b.WriteString("\t\t\t\tColumns: []loom.TableColumn{\n")
	for _, col := range g.tableColumns(state) {
		fmt.Fprintf(b, "\t\t\t\t\t{Name: %q, Type: %q},\n", col.Name, col.Type)
	}
	b.WriteString("\t\t\t\t},\n")
	fmt.Fprintf(b, "\t\t\t\tValues: func(state loom.EntityState) []any {\n\t\t\t\t\te := state.(*%s)\n\t\t\t\t\treturn []any{\n", name)
	for _, col := range g.tableColumns(state) {
		if col.Type == "jsonb" {
			fmt.Fprintf(b, "\t\t\t\t\t\tloom.JSONValue(e.%s),\n", exported(col.Name))
		} else {
			fmt.Fprintf(b, "\t\t\t\t\t\te.%s,\n", exported(col.Name))
		}
	}
	b.WriteString("\t\t\t\t\t}\n\t\t\t\t},\n")
	if len(indexes) > 0 {
		b.WriteString("\t\t\t\tIndexes: []loom.TableIndex{\n")
		for _, idx := range indexes {
			fmt.Fprintf(b, "\t\t\t\t\t{Name: %q, DDL: `%s`},\n", idx.Name, g.indexDDL(g.tableName(name), idx))
		}
		b.WriteString("\t\t\t\t},\n")
	}
	b.WriteString("\t\t\t},\n")
}

// seriesDefs renders the registry entries for series: the DDL and column
// shape Migrate applies, and the typed value extractor appends ride on
// (jsonb columns pre-marshaled via loom.JSONValue, like tableDefs).
// seriesDef renders one series's registry entry, as an element of a
// slice literal.
func (g *generator) seriesDef(b *strings.Builder, sr *schema.Series) {
	fmt.Fprintf(b, "\t\t\t{\n\t\t\t\tName: %q,\n\t\t\t\tTable: %q,\n\t\t\t\tDDL: `%s`,\n\t\t\t\tTime: %q,\n\t\t\t\tDims: %s,\n",
		sr.Name, g.seriesTableName(sr.Name), g.seriesDDL(sr), sr.Time, stringSlice(sr.Dims))
	if len(sr.Keys) > 0 {
		fmt.Fprintf(b, "\t\t\t\tKeys: %s,\n", stringSlice(sr.Keys))
	}
	if sr.RetainDays > 0 {
		fmt.Fprintf(b, "\t\t\t\tRetainDays: %d,\n\t\t\t\tPartitionDDL: `%s`,\n", sr.RetainDays, g.seriesDDLForm(sr, true))
	}
	if sr.CompressDays > 0 {
		fmt.Fprintf(b, "\t\t\t\tCompressDays: %d,\n", sr.CompressDays)
	}
	if len(sr.Rollups) > 0 {
		fmt.Fprintf(b, "\t\t\t\tRollups: %s,\n", stringSlice(sr.Rollups))
	}
	b.WriteString("\t\t\t\tColumns: []loom.TableColumn{\n")
	for _, col := range g.tableColumns(sr.State) {
		fmt.Fprintf(b, "\t\t\t\t\t{Name: %q, Type: %q},\n", col.Name, col.Type)
	}
	b.WriteString("\t\t\t\t},\n")
	if req := requiredFields(sr.State); len(req) > 0 {
		fmt.Fprintf(b, "\t\t\t\tRequired: %s,\n", stringSlice(req))
	}
	fmt.Fprintf(b, "\t\t\t\tNew: func() loom.SeriesRow { return &%s{} },\n", sr.Name)
	fmt.Fprintf(b, "\t\t\t\tValues: func(row loom.SeriesRow) []any {\n\t\t\t\t\te := row.(*%s)\n\t\t\t\t\treturn []any{\n", sr.Name)
	for _, col := range g.tableColumns(sr.State) {
		if col.Type == "jsonb" {
			fmt.Fprintf(b, "\t\t\t\t\t\tloom.JSONValue(e.%s),\n", exported(col.Name))
		} else {
			fmt.Fprintf(b, "\t\t\t\t\t\te.%s,\n", exported(col.Name))
		}
	}
	b.WriteString("\t\t\t\t\t}\n\t\t\t\t},\n\t\t\t},\n")
}

type upcastHop struct {
	event  *schema.Event
	from   int
	method string
}

func upcastMethod(e *schema.Event, from int) string {
	return fmt.Sprintf("%sFromV%d", exported(e.Name), from)
}

// upcastHops lists every declared migration hop across all events, in
// schema order — the shape behind the EventUpcasts interface and stub.
func commandUpcastMethod(c *schema.Command, from int) string {
	return fmt.Sprintf("%sFromV%d", exported(c.Name), from)
}

type commandUpcastHop struct {
	command *schema.Command
	from    int
	method  string
}

// commandUpcastHops lists every declared hop for stored commands,
// aggregates' then records', in schema order — the shape behind the
// CommandUpcasts interface and stub.
func (g *generator) commandUpcastHops() []commandUpcastHop {
	var out []commandUpcastHop
	add := func(cmds []*schema.Command) {
		for _, c := range cmds {
			for _, from := range c.Upcasts {
				out = append(out, commandUpcastHop{command: c, from: from, method: commandUpcastMethod(c, from)})
			}
		}
	}
	for _, a := range g.s.Aggregates {
		add(a.Commands)
	}
	for _, r := range g.s.Records {
		add(r.Commands)
	}
	return out
}

func (g *generator) upcastHops() []upcastHop {
	var out []upcastHop
	for _, e := range g.s.Events {
		for _, from := range e.Upcasts {
			out = append(out, upcastHop{event: e, from: from, method: upcastMethod(e, from)})
		}
	}
	return out
}

func lookMethod(a *schema.Aggregate) string { return "Look" + exported(a.Name) }

// loopingAggregates lists every aggregate declaring @loop, in schema
// order (schema order is name order — Sort runs before generation) —
// the shape behind the service-wide Look interface and stub.
func (g *generator) loopingAggregates() []*schema.Aggregate {
	var out []*schema.Aggregate
	for _, a := range g.s.Aggregates {
		if a.Loop {
			out = append(out, a)
		}
	}
	return out
}

// ownerUploads renders the registry entries for one owner's `upload`
// blocks; the file-field json names come from the shape Validate enforced.
func (g *generator) ownerUploads(owner string, commands []*schema.Command, uploads []*schema.Upload) string {
	var b strings.Builder
	fileField := func(name string) string {
		for _, c := range commands {
			if c.Name == name {
				return c.FileField()
			}
		}
		return ""
	}
	for _, u := range uploads {
		fmt.Fprintf(&b, "\t\t\t&loom.UploadDef{Name: %q, Owner: %q,", u.Name, owner)
		if u.OnStarted != "" {
			fmt.Fprintf(&b, " OnStarted: %q, StartedField: %q,", u.OnStarted, fileField(u.OnStarted))
		}
		fmt.Fprintf(&b, " OnUploaded: %q, UploadedField: %q},\n", u.OnUploaded, fileField(u.OnUploaded))
	}
	return b.String()
}

// --- one file per policy, process and @fold projection ---

// reactor is a policy, a process or a projection and the loomgen file
// it is rendered into. Exactly one of r and p is set.
type reactor struct {
	kind string // "policy", "process" or "projection"
	name string
	file string
	r    *schema.Reactor
	p    *schema.Projection
}

// reactors lists the policies, then the processes, then the
// projections, in schema order, each with its file:
// <snake name>_<kind>_gen.go. Two names that snake the same way take a
// number. The choice depends on the schema's slices only, so it is the
// same on every run.
func (g *generator) reactors() []reactor {
	taken := map[string]bool{}
	pick := func(name, kind string) string {
		base := toSnake(name) + "_" + kind
		file := base
		for n := 2; taken[file]; n++ {
			file = fmt.Sprintf("%s_%d", base, n)
		}
		taken[file] = true
		return file + "_gen.go"
	}
	var out []reactor
	for _, r := range g.s.Policies {
		out = append(out, reactor{kind: "policy", name: r.Name, file: pick(r.Name, "policy"), r: r})
	}
	for _, r := range g.s.Processes {
		out = append(out, reactor{kind: "process", name: r.Name, file: pick(r.Name, "process"), r: r})
	}
	for _, p := range g.s.Projections {
		out = append(out, reactor{kind: "projection", name: p.Name, file: pick(p.Name, "projection"), p: p})
	}
	return out
}

// reactorFile renders one policy's, process's or @fold projection's
// file: the interface its implementation satisfies, its binding method
// on Impl, and an init that adds its definition to the registry. Nothing
// else names it, so adding one adds this file and edits none.
func (g *generator) reactorFile(x reactor) string {
	var b strings.Builder
	b.WriteString(header)
	fmt.Fprintf(&b, "package %s\n\n", g.genPkg)
	b.WriteString(`import (
	"context"
	"fmt"

	"github.com/go-apis/loom"
	"github.com/google/uuid"
)

var (
	_ context.Context
	_ = fmt.Sprintf
	_ = uuid.UUID{}
)

`)
	bind := g.implField(x.name)
	if x.p != nil && !x.p.Fold {
		// a projection loom folds itself needs no implementation: its
		// definition alone
		b.WriteString("func init() {\n\tloomStatic(func(impl Impl, r *loom.Registry) {\n\t\tr.Projections = append(r.Projections,\n")
		g.projectionDef(&b, "&loom.ProjectionDef{", x.p, "")
		b.WriteString("\t\t)\n\t})\n}\n")
		return b.String()
	}
	if x.p != nil {
		iface := exported(x.name) + "Folds"
		fmt.Fprintf(&b, "type %s interface {\n", iface)
		for _, sub := range x.p.Subscriptions {
			fmt.Fprintf(&b, "\tOn%s(state *%s, evt *loom.Event, data *%s) error\n", sub.Event, x.p.Entity, sub.Event)
		}
		b.WriteString("}\n\n")
		bindMethod(&b, bind, fmt.Sprintf("the projection %s's folds", x.name), iface, "projection:"+x.name)
		b.WriteString("func init() {\n")
		fmt.Fprintf(&b, "\tloomRegister(loomOwner{kind: \"projection\", name: %q, bind: %q, register: func(impl Impl, h any, r *loom.Registry) {\n", x.name, bind)
		fmt.Fprintf(&b, "\t\tfolds, _ := h.(%s) // nil under NewPartialRegistry when nothing is bound\n\t\tr.Projections = append(r.Projections,\n", iface)
		g.projectionDef(&b, "&loom.ProjectionDef{", x.p, "folds")
		b.WriteString("\t\t)\n\t}})\n}\n")
		return b.String()
	}
	iface := exported(x.name) + "Reactions"
	fmt.Fprintf(&b, "type %s interface {\n", iface)
	for _, sub := range x.r.Subscriptions {
		fmt.Fprintf(&b, "\tOn%s(ctx context.Context, evt *loom.Event, data *%s) ([]loom.Command, error)\n", sub.Event, sub.Event)
	}
	b.WriteString("}\n\n")
	field := "Policies"
	if x.kind == "process" {
		field = "Processes"
	}
	bindMethod(&b, bind, fmt.Sprintf("the %s %s's reactions", x.kind, x.name), iface, x.kind+":"+x.name)
	b.WriteString("func init() {\n")
	fmt.Fprintf(&b, "\tloomRegister(loomOwner{kind: %q, name: %q, bind: %q, register: func(impl Impl, h any, r *loom.Registry) {\n", x.kind, x.name, bind)
	fmt.Fprintf(&b, "\t\treactions, _ := h.(%s) // nil under NewPartialRegistry when nothing is bound\n\t\tr.%s = append(r.%s,\n", iface, field, field)
	g.reactorDef(&b, x.r)
	b.WriteString("\t\t)\n\t}})\n}\n")
	return b.String()
}

// reactorDef renders a policy's or process's registry entry, its React
// calling through reactions, the bound implementation.
func (g *generator) reactorDef(b *strings.Builder, r *schema.Reactor) {
	var events []string
	for _, sub := range r.Subscriptions {
		events = append(events, sub.Event)
	}
	fmt.Fprintf(b, "\t\t\t&loom.ReactorDef{\n\t\t\t\tName: %q,\n\t\t\t\tEvents: %s,\n", r.Name, stringSlice(events))
	b.WriteString("\t\t\t\tSubs: []loom.SubscriptionDef{\n")
	for _, sub := range r.Subscriptions {
		fmt.Fprintf(b, "\t\t\t\t\t{Event: %q, Dispatches: %s},\n", sub.Event, stringSlice(sub.Dispatches))
	}
	b.WriteString("\t\t\t\t},\n")
	if len(r.Effects) > 0 {
		fmt.Fprintf(b, "\t\t\t\tEffects: %s,\n", stringSlice(r.Effects))
	}
	if len(r.Idempotent) > 0 {
		fmt.Fprintf(b, "\t\t\t\tIdempotentEffects: %s,\n", stringSlice(r.Idempotent))
	}
	if r.From != "" {
		fmt.Fprintf(b, "\t\t\t\tFrom: %q,\n", r.From)
	}
	if r.Retry != nil {
		// Validate has parsed the bounds; emit them as nanoseconds so
		// the generated file needs no time import
		lo, hi, _ := r.Retry.Durations()
		fmt.Fprintf(b, "\t\t\t\tRetry: &loom.RetryPolicy{Max: %d, Min: %d, MaxBackoff: %d}, // @retry(%d, %s..%s)\n",
			r.Retry.Max, int64(lo), int64(hi), r.Retry.Max, r.Retry.Min, r.Retry.MaxBackoff)
	}
	fmt.Fprintf(b, "\t\t\t\tReact: func(ctx context.Context, evt *loom.Event) ([]loom.Command, error) {\n\t\t\t\t\tswitch data := evt.Data.(type) {\n")
	for _, sub := range r.Subscriptions {
		fmt.Fprintf(b, "\t\t\t\t\tcase *%s:\n", sub.Event)
		fmt.Fprintf(b, "\t\t\t\t\t\tcmds, err := reactions.On%s(ctx, evt, data)\n", sub.Event)
		fmt.Fprintf(b, "\t\t\t\t\t\tif err != nil {\n\t\t\t\t\t\t\treturn nil, err\n\t\t\t\t\t\t}\n")
		fmt.Fprintf(b, "\t\t\t\t\t\treturn cmds, checkDispatches(%q, %q, %s, cmds)\n", r.Name, sub.Event, stringSlice(sub.Dispatches))
	}
	b.WriteString("\t\t\t\t\t}\n\t\t\t\t\treturn nil, fmt.Errorf(\"unroutable event %s\", evt.Type)\n\t\t\t\t},\n\t\t\t},\n")
}

// --- stubs ---

// stubKinds maps schema kinds to their folder/package when Layout is
// "folders". Only @fold projections generate stubs.
const (
	kindAggregates  = "aggregates"
	kindRecords     = "records"
	kindPolicies    = "policies"
	kindProcesses   = "processes"
	kindProjections = "projections"
)

func (g *generator) folders() bool { return g.cfg.Layout == "folders" }

// place returns the stub file path and its package name for a kind.
func (g *generator) place(kind, file string) (path, pkg string) {
	if g.folders() {
		return filepath.Join(kind, file), kind
	}
	return file, g.cfg.Package
}

// qualify renders a stub constructor for registry.go: kind-qualified
// under the folders layout, bare when flat.
func (g *generator) qualify(kind, typeName string) string {
	if g.folders() {
		return "&" + kind + "." + typeName + "{}"
	}
	return "&" + typeName + "{}"
}

func (g *generator) stubs() map[string]string {
	genImport := g.cfg.Module + "/" + filepath.ToSlash(g.cfg.GenDir)
	out := map[string]string{}

	for _, a := range g.s.Aggregates {
		path, pkg := g.place(kindAggregates, strings.ToLower(a.Name)+".go")
		var b strings.Builder
		fmt.Fprintf(&b, "package %s\n\n", pkg)
		fmt.Fprintf(&b, "import (\n\t\"context\"\n\n\t\"github.com/go-apis/loom\"\n\n\t%q\n)\n\n", genImport)
		fmt.Fprintf(&b, "// %s implements %s.%sHandlers. Yours to edit — loom generate never\n// rewrites this file.\n", a.Name, g.genPkg, a.Name)
		fmt.Fprintf(&b, "type %s struct{}\n\n", a.Name)
		for _, c := range a.Commands {
			fmt.Fprintf(&b, "func (h *%s) %s(ctx context.Context, state *%s.%s, cmd *%s.%s) ([]loom.DomainEvent, error) {\n\tpanic(\"not implemented\")\n}\n\n",
				a.Name, c.Name, g.genPkg, a.Name, g.genPkg, c.Name)
		}
		out[path] = b.String()
	}

	for _, r := range g.s.Records {
		path, pkg := g.place(kindRecords, strings.ToLower(r.Name)+".go")
		var b strings.Builder
		fmt.Fprintf(&b, "package %s\n\n", pkg)
		fmt.Fprintf(&b, "import (\n\t\"context\"\n\n\t\"github.com/go-apis/loom\"\n\n\t%q\n)\n\n", genImport)
		fmt.Fprintf(&b, "// %s implements %s.%sHandlers (a record: mutate state, optionally\n// announce events). Yours to edit.\n", r.Name, g.genPkg, r.Name)
		fmt.Fprintf(&b, "type %s struct{}\n\n", r.Name)
		for _, c := range r.Commands {
			fmt.Fprintf(&b, "func (h *%s) %s(ctx context.Context, state *%s.%s, cmd *%s.%s) ([]loom.DomainEvent, error) {\n\tpanic(\"not implemented\")\n}\n\n",
				r.Name, c.Name, g.genPkg, r.Name, g.genPkg, c.Name)
		}
		out[path] = b.String()
	}

	reactorStub := func(kind string, r *schema.Reactor) {
		path, pkg := g.place(kind, strings.ToLower(r.Name)+".go")
		var b strings.Builder
		fmt.Fprintf(&b, "package %s\n\n", pkg)
		fmt.Fprintf(&b, "import (\n\t\"context\"\n\n\t\"github.com/go-apis/loom\"\n\n\t%q\n)\n\n", genImport)
		fmt.Fprintf(&b, "// %s implements %s.%sReactions. Yours to edit.\n", exported(r.Name), g.genPkg, exported(r.Name))
		fmt.Fprintf(&b, "type %s struct{}\n\n", exported(r.Name))
		for _, sub := range r.Subscriptions {
			fmt.Fprintf(&b, "func (h *%s) On%s(ctx context.Context, evt *loom.Event, data *%s.%s) ([]loom.Command, error) {\n\tpanic(\"not implemented\")\n}\n\n",
				exported(r.Name), sub.Event, g.genPkg, sub.Event)
		}
		out[path] = b.String()
	}
	for _, r := range g.s.Policies {
		reactorStub(kindPolicies, r)
	}
	for _, r := range g.s.Processes {
		reactorStub(kindProcesses, r)
	}

	for _, p := range g.s.Projections {
		if !p.Fold {
			continue
		}
		path, pkg := g.place(kindProjections, strings.ToLower(p.Name)+".go")
		var b strings.Builder
		fmt.Fprintf(&b, "package %s\n\n", pkg)
		fmt.Fprintf(&b, "import (\n\t\"github.com/go-apis/loom\"\n\n\t%q\n)\n\n", genImport)
		fmt.Fprintf(&b, "// %s implements %s.%sFolds — the @fold projection's hand-written\n// fold. Runs on the checkpointed projection runner; rebuild refolds the\n// whole log, so keep it deterministic. Yours to edit.\n", exported(p.Name), g.genPkg, exported(p.Name))
		fmt.Fprintf(&b, "type %s struct{}\n\n", exported(p.Name))
		for _, sub := range p.Subscriptions {
			fmt.Fprintf(&b, "func (f *%s) On%s(state *%s.%s, evt *loom.Event, data *%s.%s) error {\n\tpanic(\"not implemented\")\n}\n\n",
				exported(p.Name), sub.Event, g.genPkg, p.Entity, g.genPkg, sub.Event)
		}
		out[path] = b.String()
	}

	// upcasts stub: service-wide, at the root in both layouts (hops cross
	// events, so no kind package fits)
	if ups := g.upcastHops(); len(ups) > 0 {
		var b strings.Builder
		fmt.Fprintf(&b, "package %s\n\n", g.cfg.Package)
		fmt.Fprintf(&b, "// Upcasts implements %s.EventUpcasts — migration for stored events\n// written under older @v versions. Each hop takes the payload JSON of one\n// version and returns the payload JSON of the next; loom chains hops at\n// decode time, so folds and reactions only ever see the current shape.\n// Keep hops deterministic: replays and rebuilds run them again.\n// Yours to edit.\ntype Upcasts struct{}\n\n", g.genPkg)
		for _, u := range ups {
			fmt.Fprintf(&b, "// %s lifts %s v%d → v%d.\nfunc (u *Upcasts) %s(data []byte) ([]byte, error) {\n\tpanic(\"not implemented\")\n}\n\n", u.method, u.event.Name, u.from, u.from+1, u.method)
		}
		out["upcasts.go"] = b.String()
	}
	if ups := g.commandUpcastHops(); len(ups) > 0 {
		var b strings.Builder
		fmt.Fprintf(&b, "package %s\n\n", g.cfg.Package)
		fmt.Fprintf(&b, "// CommandUpcasts implements %s.CommandUpcasts — migration for commands\n// loom stored to run later (timers, batch items, plans) under older @v\n// versions. Each hop takes the command JSON of one version and returns the\n// command JSON of the next; loom chains hops when the command is read to\n// run, so handlers only ever see the current shape. Keep aggregate_id and\n// namespace. Yours to edit.\ntype CommandUpcasts struct{}\n\n", g.genPkg)
		for _, u := range ups {
			fmt.Fprintf(&b, "// %s lifts a stored %s v%d → v%d.\nfunc (u *CommandUpcasts) %s(data []byte) ([]byte, error) {\n\tpanic(\"not implemented\")\n}\n\n", u.method, u.command.Name, u.from, u.from+1, u.method)
		}
		out["command_upcasts.go"] = b.String()
	}

	// look stub: service-wide, at the root in both layouts (one Look
	// implements every @loop aggregate's method, like Upcasts)
	if loopers := g.loopingAggregates(); len(loopers) > 0 {
		var b strings.Builder
		fmt.Fprintf(&b, "package %s\n\n", g.cfg.Package)
		fmt.Fprintf(&b, "import (\n\t\"context\"\n\n\t\"github.com/go-apis/loom\"\n)\n\n")
		fmt.Fprintf(&b, "// Look implements %s.Look — each @loop aggregate's recurring look.\n// loom calls the aggregate's method on an interval and waits between\n// calls (the wait is built in); return commands to dispatch, or none\n// while there is nothing to do yet. Yours to edit.\ntype Look struct{}\n\n", g.genPkg)
		for _, a := range loopers {
			fmt.Fprintf(&b, "func (l *Look) %s(ctx context.Context) ([]loom.Command, error) {\n\tpanic(\"not implemented\")\n}\n\n", lookMethod(a))
		}
		out["look.go"] = b.String()
	}

	// with wire on, the convention does the listing: registry.go only
	// builds the registry from it, and no declaration ever edits it
	if g.cfg.Wire != "" {
		var b strings.Builder
		wirePkg := identLower(filepath.Base(g.cfg.Wire))
		fmt.Fprintf(&b, "package %s\n\nimport (\n\t\"github.com/go-apis/loom\"\n\n\t%q\n\t%q\n)\n\n", g.cfg.Package, genImport, g.cfg.Module+"/"+filepath.ToSlash(g.cfg.Wire))
		fmt.Fprintf(&b, "// NewRegistry builds the registry from the implementations %s/ wires by\n// convention: a new aggregate, policy, process or projection edits\n// nothing here. What a convention cannot say goes in a %s.Configure, or\n// below, on the Impl or the registry it becomes. Yours to edit.\n", g.cfg.Wire, wirePkg)
		fmt.Fprintf(&b, "func NewRegistry(deps %s.Deps) *loom.Registry {\n\timpl := %s.Impl(deps)\n", wirePkg, wirePkg)
		if len(g.upcastHops()) > 0 {
			b.WriteString("\timpl.Upcasts = &Upcasts{}\n")
		}
		if len(g.commandUpcastHops()) > 0 {
			b.WriteString("\timpl.CommandUpcasts = &CommandUpcasts{}\n")
		}
		if len(g.loopingAggregates()) > 0 {
			b.WriteString("\timpl.Look = &Look{}\n")
		}
		fmt.Fprintf(&b, "\treturn %s.NewRegistry(impl)\n}\n", g.genPkg)
		out["registry.go"] = b.String()
		return out
	}

	// wiring, generated once so additions appear as compile errors on Impl
	var b strings.Builder
	fmt.Fprintf(&b, "package %s\n\n", g.cfg.Package)
	b.WriteString("import (\n\t\"github.com/go-apis/loom\"\n\n")
	foldProjections := 0
	for _, p := range g.s.Projections {
		if p.Fold {
			foldProjections++
		}
	}
	if g.folders() {
		for _, kind := range []struct {
			name string
			used bool
		}{
			{kindAggregates, len(g.s.Aggregates) > 0},
			{kindPolicies, len(g.s.Policies) > 0},
			{kindProcesses, len(g.s.Processes) > 0},
			{kindProjections, foldProjections > 0},
			{kindRecords, len(g.s.Records) > 0},
		} {
			if kind.used {
				fmt.Fprintf(&b, "\t%q\n", g.cfg.Module+"/"+kind.name)
			}
		}
		b.WriteString("\n")
	}
	fmt.Fprintf(&b, "\t%q\n)\n\n", genImport)
	fmt.Fprintf(&b, "// NewRegistry wires implementations into the generated registry. Yours\n// to edit.\nfunc NewRegistry() *loom.Registry {\n\timpl := %s.Impl{", g.genPkg)
	// what no kind package holds stays a field
	var fields []string
	if len(g.upcastHops()) > 0 {
		fields = append(fields, "Upcasts: &Upcasts{}")
	}
	if len(g.commandUpcastHops()) > 0 {
		fields = append(fields, "CommandUpcasts: &CommandUpcasts{}")
	}
	if len(g.loopingAggregates()) > 0 {
		fields = append(fields, "Look: &Look{}")
	}
	b.WriteString(strings.Join(fields, ", ") + "}\n")
	// every declaration binds through its method on Impl (ADR 0008)
	for _, r := range g.s.Policies {
		fmt.Fprintf(&b, "\timpl.%s(%s)\n", g.implField(r.Name), g.qualify(kindPolicies, exported(r.Name)))
	}
	for _, r := range g.s.Processes {
		fmt.Fprintf(&b, "\timpl.%s(%s)\n", g.implField(r.Name), g.qualify(kindProcesses, exported(r.Name)))
	}
	for _, p := range g.s.Projections {
		if p.Fold {
			fmt.Fprintf(&b, "\timpl.%s(%s)\n", g.implField(p.Name), g.qualify(kindProjections, exported(p.Name)))
		}
	}
	for _, a := range g.s.Aggregates {
		fmt.Fprintf(&b, "\timpl.%s(%s)\n", a.Name, g.qualify(kindAggregates, a.Name))
	}
	for _, r := range g.s.Records {
		fmt.Fprintf(&b, "\timpl.%s(%s)\n", r.Name, g.qualify(kindRecords, r.Name))
	}
	fmt.Fprintf(&b, "\treturn %s.NewRegistry(impl)\n}\n", g.genPkg)
	out["registry.go"] = b.String()

	return out
}

// --- helpers ---

func eventNames(p *schema.Projection) []string {
	var out []string
	for _, sub := range p.Subscriptions {
		out = append(out, sub.Event)
	}
	return out
}

// fieldDocs is a payload's documented top-level fields: name → the
// comment written above it.
func fieldDocs(pl *schema.Payload) map[string]string {
	if pl == nil {
		return nil
	}
	out := map[string]string{}
	for name, f := range pl.Properties {
		if f.Doc != "" {
			out[name] = f.Doc
		}
	}
	return out
}

// writeDocs writes a definition's doc and its fields' docs, each only
// when the schema carries one: an undocumented schema generates exactly
// what it did before docs existed.
func writeDocs(b *strings.Builder, indent, docKey, doc, fieldsKey string, pl *schema.Payload) {
	if doc != "" {
		fmt.Fprintf(b, "%s%s: %q,\n", indent, docKey, doc)
	}
	docs := fieldDocs(pl)
	if len(docs) == 0 {
		return
	}
	names := make([]string, 0, len(docs))
	for name := range docs {
		names = append(names, name)
	}
	sort.Strings(names)
	fmt.Fprintf(b, "%s%s: map[string]string{\n", indent, fieldsKey)
	for _, name := range names {
		fmt.Fprintf(b, "%s\t%q: %q,\n", indent, name, docs[name])
	}
	fmt.Fprintf(b, "%s},\n", indent)
}

// writeFieldRules writes a state's per-field @allow rules, fields in
// name order; nothing when no field declares one.
func writeFieldRules(b *strings.Builder, indent, key string, pl *schema.Payload) {
	if pl == nil {
		return
	}
	var fields []string
	for name, f := range pl.Properties {
		if len(f.Allow) > 0 {
			fields = append(fields, name)
		}
	}
	if len(fields) == 0 {
		return
	}
	sort.Strings(fields)
	fmt.Fprintf(b, "%s%s: map[string][]loom.Rule{\n", indent, key)
	for _, name := range fields {
		var inner strings.Builder
		writeRules(&inner, indent+"\t", "X", pl.Properties[name].Allow)
		body := strings.TrimPrefix(inner.String(), indent+"\tX: []loom.Rule")
		fmt.Fprintf(b, "%s\t%q: %s", indent, name, body)
	}
	fmt.Fprintf(b, "%s},\n", indent)
}

// writeRules writes a definition's @allow rules, in declared order with
// each rule's pairs sorted; nothing when the schema declares none.
func writeRules(b *strings.Builder, indent, key string, rules []*schema.Rule) {
	if len(rules) == 0 {
		return
	}
	pairs := func(m map[string]string) string {
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, len(keys))
		for i, k := range keys {
			parts[i] = fmt.Sprintf("%q: %q", k, m[k])
		}
		return "map[string]string{" + strings.Join(parts, ", ") + "}"
	}
	fmt.Fprintf(b, "%s%s: []loom.Rule{\n", indent, key)
	for _, r := range rules {
		var fields []string
		if len(r.Caller) > 0 {
			fields = append(fields, "Caller: "+pairs(r.Caller))
		}
		if len(r.Own) > 0 {
			fields = append(fields, "Own: "+pairs(r.Own))
		}
		fmt.Fprintf(b, "%s\t{%s},\n", indent, strings.Join(fields, ", "))
	}
	fmt.Fprintf(b, "%s},\n", indent)
}

func stringSlice(list []string) string {
	if len(list) == 0 {
		return "nil"
	}
	var b strings.Builder
	b.WriteString("[]string{")
	for i, s := range list {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%q", s)
	}
	b.WriteString("}")
	return b.String()
}

// toSnake converts CamelCase schema names to snake_case SQL identifiers.
func toSnake(name string) string {
	var b strings.Builder
	for i, r := range name {
		if r >= 'A' && r <= 'Z' {
			if i > 0 && !(name[i-1] >= 'A' && name[i-1] <= 'Z') {
				b.WriteByte('_')
			}
			b.WriteRune(r + ('a' - 'A'))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// exported converts snake_case / lowerCamel schema names to Go exported
// identifiers.
// implField is the Impl field a policy, process or @fold projection is
// wired through: its exported name, unless an aggregate or a record of
// the schema already holds that field — `aggregate FleetStall` beside
// `process fleetStall` — when it is the name with its kind appended
// (FleetStallProcess, FleetStallPolicy, FleetStallProjection), so the
// two compile side by side. Only the Impl field and the generated calls
// through it move: the reactor's Reactions or Folds interface, its stub
// type and its runner name keep the declared name, so a reactor already
// running is not renamed. A schema that avoids the collision never meets
// this (ADR 0006).
func (g *generator) implField(name string) string {
	field := exported(name)
	taken := false
	for _, a := range g.s.Aggregates {
		taken = taken || a.Name == field
	}
	for _, r := range g.s.Records {
		taken = taken || r.Name == field
	}
	if !taken {
		return field
	}
	for _, r := range g.s.Policies {
		if r.Name == name {
			return field + "Policy"
		}
	}
	for _, r := range g.s.Processes {
		if r.Name == name {
			return field + "Process"
		}
	}
	return field + "Projection"
}

func exported(name string) string {
	parts := strings.Split(name, "_")
	var b strings.Builder
	for _, p := range parts {
		if p == "" {
			continue
		}
		if p == "id" {
			b.WriteString("Id")
			continue
		}
		b.WriteString(strings.ToUpper(p[:1]) + p[1:])
	}
	return b.String()
}

func identLower(s string) string {
	return strings.ToLower(strings.ReplaceAll(s, "-", ""))
}

func absOr(dir string) string {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return dir
	}
	return abs
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func boolKeys(m map[string]*schema.Payload) map[string]bool {
	out := make(map[string]bool, len(m))
	for k := range m {
		out[k] = true
	}
	return out
}

// requiredFields is a payload's required list, sorted for deterministic
// emission.
func requiredFields(pl *schema.Payload) []string {
	if pl == nil || len(pl.Required) == 0 {
		return nil
	}
	out := append([]string(nil), pl.Required...)
	sort.Strings(out)
	return out
}
