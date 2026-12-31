// Package gen turns a compiled schema into the service's Go code: typed
// models with folds, the registry wiring, handler interfaces (always
// regenerated), and implementation stubs (generated once, then owned by the
// developer — the gqlgen resolver rule).
package gen

import (
	"bytes"
	"fmt"
	"go/format"
	"os"
	"path/filepath"
	"sort"
	"strings"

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
	g := &generator{s: s, cfg: cfg, genPkg: filepath.Base(cfg.GenDir)}
	return g, g.mistakable()
}

// render returns the regenerated loomgen files (path -> final bytes, gofmt
// applied). Stubs are not included: they belong to the user.
func (g *generator) render() (map[string][]byte, error) {
	genDir := filepath.Join(g.cfg.Dir, g.cfg.GenDir)
	files := map[string]string{
		filepath.Join(genDir, "loom_gen.go"): g.scaffold(),
	}
	extensions := map[string]string{}
	if g.cfg.SplitGenerated {
		if err := g.addEnumExtensions(genDir, extensions); err != nil {
			return nil, err
		}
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
	owners := g.owners()
	for _, o := range owners {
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
	for _, rd := range g.reads() {
		files[filepath.Join(genDir, rd.file)] = g.readFile(rd)
	}
	sql, err := g.tablesSQL()
	if err != nil {
		return nil, err
	}
	for file, ddl := range sql {
		files[filepath.Join(genDir, file)] = ddl
	}
	for path, body := range extensions {
		if _, exists := files[path]; exists {
			return nil, fmt.Errorf("enum extension output conflicts with %s", path)
		}
		files[path] = body
	}
	if err := addResourceConstants(genDir, files, owners); err != nil {
		return nil, err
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
		if wire := filepath.Join(g.cfg.Dir, g.cfg.Wire); wire != dirs[0] {
			dirs = append(dirs, wire)
		}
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
	plan, err := Plan(s, cfg)
	if err != nil {
		return nil, nil, err
	}
	return plan.Check()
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
		info, err := e.Info()
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			continue
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if !HasGeneratedHeader(path, content) {
			continue
		}
		out = append(out, path)
	}
	sort.Strings(out)
	return out, nil
}

// HasGeneratedHeader reports whether content opens with loom's generated
// header, in the comment style of path's extension.
func HasGeneratedHeader(path string, content []byte) bool {
	prefix := "// Code generated by loom generate. DO NOT EDIT.\n"
	if strings.HasSuffix(path, ".sql") {
		prefix = "-- Code generated by loom generate. DO NOT EDIT.\n"
	}
	return bytes.HasPrefix(content, []byte(prefix))
}

func Generate(s *schema.Schema, cfg Config) (*Result, error) {
	plan, err := Plan(s, cfg)
	if err != nil {
		return nil, err
	}
	return plan.Apply()
}

type generator struct {
	s      *schema.Schema
	cfg    Config
	genPkg string
	// typesOf caches typesFiles
	typesOf map[string]*schema.Schema
	// checked caches checkedTypes
	checked map[string]bool
	// reflects is whether the file being written needs reflect (withReflect)
	reflects bool
	// named caches names
	named map[declared]goNames
}

const header = "// Code generated by loom generate. DO NOT EDIT.\n\n"
