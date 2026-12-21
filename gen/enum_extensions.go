package gen

import (
	"crypto/sha256"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/go-apis/loom/schema"
)

// Every split enum, even one without extensions today, has the same home
// representation. The first extension must not edit that file or its users.
func (g *generator) enumValues(e *schema.Enum) string {
	if g.cfg.SplitGenerated {
		return "loomEnum_" + e.Name + ".values()"
	}
	return stringSlice(e.Values)
}

func enumConstants(b *strings.Builder, name string, values []string) {
	b.WriteString("const (\n")
	for _, v := range values {
		fmt.Fprintf(b, "\t%s%s %s = %q\n", name, exported(v), name, v)
	}
	b.WriteString(")\n\n")
}

func enumHomeSize(e *schema.Enum) int {
	if len(e.Extensions) > 0 {
		return e.Extensions[0].Start
	}
	return len(e.Values)
}

// Keep keys relative to the service. Never bake checkout paths into output.
func enumSourceKey(dir, file string) string {
	if file == "" {
		return "schema"
	}
	// ParseFiles may supply logical names rather than disk paths. In
	// particular, don't resolve them against the caller's working directory
	// when the service directory is already absolute.
	if !filepath.IsAbs(dir) || filepath.IsAbs(file) {
		root, rootErr := filepath.Abs(dir)
		source, sourceErr := filepath.Abs(file)
		if rootErr == nil && sourceErr == nil {
			if rel, err := filepath.Rel(root, source); err == nil {
				return filepath.ToSlash(rel)
			}
		}
	}
	if filepath.IsLocal(file) {
		return filepath.ToSlash(filepath.Clean(file))
	}
	return filepath.Base(file)
}

type enumPart struct {
	key    string
	values []string
}

func (g *generator) enumParts(e *schema.Enum) ([]enumPart, error) {
	var parts []enumPart
	ordered := true
	for i, ext := range e.Extensions {
		end := len(e.Values)
		if i+1 < len(e.Extensions) {
			end = e.Extensions[i+1].Start
		}
		if ext.Start <= 0 || ext.Start >= end || end > len(e.Values) {
			return nil, fmt.Errorf("enum %s: invalid extension boundaries", e.Name)
		}
		if i > 0 && ext.File == e.Extensions[i-1].File {
			prev := &parts[len(parts)-1]
			prev.values = append(prev.values, e.Values[ext.Start:end]...)
			continue
		}
		key := enumSourceKey(g.cfg.Dir, ext.File)
		if len(parts) > 0 && key <= parts[len(parts)-1].key {
			ordered = false
		}
		parts = append(parts, enumPart{key, e.Values[ext.Start:end:end]})
	}
	// ParseDir returns path order. ParseFiles callers may supply arbitrary
	// ordering or repeated paths: in that case preserve their explicit order.
	if !ordered {
		for i := range parts {
			parts[i].key = fmt.Sprintf("%016x:%s", i, parts[i].key)
		}
	}
	return parts, nil
}

func (g *generator) addEnumExtensions(dir string, files map[string]string) error {
	constants := map[string]string{}
	for _, e := range g.s.Enums {
		for _, v := range e.Values {
			name := e.Name + exported(v)
			if name == e.Name {
				return fmt.Errorf("enum %s: value %q generates the same name as its type", e.Name, v)
			}
			if prev, ok := constants[name]; ok {
				return fmt.Errorf("enum %s: value %q conflicts with %q at generated Go constant %s", e.Name, v, prev, name)
			}
			constants[name] = e.Name + "." + v
		}
		parts, err := g.enumParts(e)
		if err != nil {
			return err
		}
		for _, part := range parts {
			// A stable suffix distinguishes repeated basenames without renumbering
			// another feature's output when a new source sorts before it.
			id := sha256.Sum256([]byte(e.Name + "\x00" + part.key))
			file := fmt.Sprintf("enum_%s_ext_%s_%x_gen.go", safeStem(toSnake(e.Name)), typesStem(part.key), id[:6])
			path := filepath.Join(dir, file)
			if _, taken := files[path]; taken {
				return fmt.Errorf("enum %s: output collision at %s", e.Name, file)
			}
			var b strings.Builder
			b.WriteString(header)
			fmt.Fprintf(&b, "package %s\n\n", g.genPkg)
			enumConstants(&b, e.Name, part.values)
			fmt.Fprintf(&b, "func init() { loomEnum_%s.add(%q, %s) }\n", e.Name, part.key, stringSlice(part.values))
			files[path] = b.String()
		}
	}
	return nil
}

// Registration happens only during package initialization. Registry and
// setting constructors get independent slices in schema order, not init order.
const splitEnumSupport = `
// loomEnumParts holds a home declaration and its per-source extensions.
type loomEnumParts struct {
	parts map[string][]string
	valid map[string]bool
}

func newLoomEnum(home []string) *loomEnumParts {
	e := &loomEnumParts{parts: make(map[string][]string), valid: make(map[string]bool)}
	e.add("", home)
	return e
}

func (e *loomEnumParts) add(key string, values []string) {
	e.parts[key] = values
	for _, v := range values {
		e.valid[v] = true
	}
}

func (e *loomEnumParts) values() []string {
	keys := make([]string, 0, len(e.parts))
	for key := range e.parts {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var values []string
	for _, key := range keys {
		values = append(values, e.parts[key]...)
	}
	return values
}
`
