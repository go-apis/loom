package gen

import (
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"

	"github.com/go-apis/loom/schema"
)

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
		g.typeCheck(&b, t)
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
	return g.withReflect(b.String())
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
			typ, values = "enum", fmt.Sprintf(" Values: %s,", g.enumValues(enum))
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
		return fmt.Sprintf("\t\t\t{Name: %q, Values: %s, Doc: %q},\n", e.Name, g.enumValues(e), e.Doc)
	}
	return fmt.Sprintf("\t\t\t{Name: %q, Values: %s},\n", e.Name, g.enumValues(e))
}

// typeEntry renders a named type's registry entry: its required fields,
// so the gateway's nested inputs (ADR 0004) and the lists of its nested
// objects follow the schema's required lists, and its docs.
func (g *generator) typeEntry(t *schema.NamedType) string {
	var b strings.Builder
	if t.Doc != "" || len(fieldDocs(t.Payload)) > 0 {
		fmt.Fprintf(&b, "\t\t\t{\n\t\t\t\tName: %q,\n", t.Name)
		if req := nonNullFields(t.Payload); len(req) > 0 {
			fmt.Fprintf(&b, "\t\t\t\tRequired: %s,\n", stringSlice(req))
		}
		writeDocs(&b, "\t\t\t\t", "Doc", t.Doc, "FieldDocs", t.Payload)
		b.WriteString("\t\t\t},\n")
		return b.String()
	}
	if req := nonNullFields(t.Payload); len(req) > 0 {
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
