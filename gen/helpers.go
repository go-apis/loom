package gen

import (
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/go-apis/loom/schema"
)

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
	fmt.Fprintf(b, "%s%s: []loom.Rule{\n", indent, key)
	for _, r := range rules {
		var fields []string
		if len(r.Caller) > 0 {
			fields = append(fields, "Caller: "+pairsLiteral(r.Caller))
		}
		if len(r.Own) > 0 {
			fields = append(fields, "Own: "+pairsLiteral(r.Own))
		}
		if len(r.CallerIn) > 0 {
			fields = append(fields, "CallerIn: "+listLiteral(r.CallerIn))
		}
		if len(r.Where) > 0 {
			fields = append(fields, "Where: "+conditionsLiteral(r.Where))
		}
		fmt.Fprintf(b, "%s\t{%s},\n", indent, strings.Join(fields, ", "))
	}
	fmt.Fprintf(b, "%s},\n", indent)
}

func pairsLiteral(m map[string]string) string {
	parts := make([]string, 0, len(m))
	for _, k := range pairKeys(m) {
		parts = append(parts, fmt.Sprintf("%q: %q", k, m[k]))
	}
	return "map[string]string{" + strings.Join(parts, ", ") + "}"
}

func listLiteral(m map[string][]string) string {
	parts := make([]string, 0, len(m))
	for _, k := range pairKeys(m) {
		parts = append(parts, fmt.Sprintf("%q: %s", k, strings.TrimPrefix(stringSlice(m[k]), "[]string")))
	}
	return "map[string][]string{" + strings.Join(parts, ", ") + "}"
}

// conditionsLiteral writes what a rule asks of the row, in declared order.
func conditionsLiteral(conds []*schema.Condition) string {
	all := make([]string, len(conds))
	for i, c := range conds {
		var parts []string
		if c.Field != "" {
			parts = append(parts, fmt.Sprintf("Field: %q, Op: %q", c.Field, c.Op))
		}
		if c.Not {
			parts = append(parts, "Not: true")
		}
		if len(c.Values) > 0 {
			parts = append(parts, "Values: "+stringSlice(c.Values))
		}
		if c.Attr != "" {
			parts = append(parts, fmt.Sprintf("Attr: %q", c.Attr))
		}
		if c.List != "" {
			parts = append(parts, fmt.Sprintf("List: %q", c.List))
		}
		if rel := c.Related; rel != nil {
			of := []string{fmt.Sprintf("Entity: %q", rel.Entity)}
			if len(rel.On) > 0 {
				of = append(of, "On: "+pairsLiteral(rel.On))
			}
			if len(rel.Where) > 0 {
				of = append(of, "Where: "+conditionsLiteral(rel.Where))
			}
			parts = append(parts, "Related: &loom.Related{"+strings.Join(of, ", ")+"}")
		}
		all[i] = "{" + strings.Join(parts, ", ") + "}"
	}
	return "[]loom.Condition{" + strings.Join(all, ", ") + "}"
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

// nonNullFields is requiredFields without the nullable ones (`?!`): the
// fields gqlFieldType marks NonNull.
func nonNullFields(pl *schema.Payload) []string {
	return slices.DeleteFunc(requiredFields(pl), func(f string) bool {
		p := pl.Properties[f]
		return p != nil && p.Nullable
	})
}
