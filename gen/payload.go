package gen

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/go-apis/loom/schema"
)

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
	fmt.Fprintf(b, "type %s string\n\n", e.Name)
	values := e.Values
	if g.cfg.SplitGenerated {
		values = values[:enumHomeSize(e)]
	}
	enumConstants(b, e.Name, values)
	if g.cfg.SplitGenerated {
		fmt.Fprintf(b, "var loomEnum_%s = newLoomEnum(%s)\n\n", e.Name, stringSlice(values))
		fmt.Fprintf(b, "func (v %s) Valid() bool { return loomEnum_%s.valid[string(v)] }\n\n", e.Name, e.Name)
		return
	}
	fmt.Fprintf(b, "func (v %s) Valid() bool {\n\tswitch v {\n\tcase ", e.Name)
	for i, v := range e.Values {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(b, "%s%s", e.Name, exported(v))
	}
	b.WriteString(":\n\t\treturn true\n\t}\n\treturn false\n}\n\n")
}

// commandValidate generates Validate() for commands that hold enums, in the
// types they take too: the dispatcher rejects values outside the set before
// the handler runs. Optional (nullable, non-required) fields may be empty.
func (g *generator) commandValidate(b *strings.Builder, c *schema.Command) {
	checks := g.enumChecks(c.Payload, "c")
	if checks == "" {
		return
	}
	fmt.Fprintf(b, "func (c *%s) Validate() error {\n%s\treturn nil\n}\n\n", c.Name, checks)
}

// typeCheck generates the function that a command's Validate calls for a
// named type which holds enums. A type no command takes gets none.
func (g *generator) typeCheck(b *strings.Builder, t *schema.NamedType) {
	if !g.checkedTypes()[t.Name] {
		return
	}
	fmt.Fprintf(b, "func loomCheck_%s(v %s) error {\n%s\treturn nil\n}\n\n", t.Name, t.Name, g.enumChecks(t.Payload, "v"))
}

// checkedTypes is the named types that hold an enum, themselves or in a type
// of theirs, and that a command takes.
func (g *generator) checkedTypes() map[string]bool {
	if g.checked != nil {
		return g.checked
	}
	// what each payload names, lists looked into
	refs := func(pl *schema.Payload) []string {
		var out []string
		if pl != nil {
			for _, f := range pl.Properties {
				for f.Items != nil {
					f = f.Items
				}
				if f.Ref != "" {
					out = append(out, f.Ref)
				}
			}
		}
		return out
	}
	holds := map[string]bool{}
	for grew := true; grew; {
		grew = false
		for _, t := range g.s.Types {
			if !holds[t.Name] && slices.ContainsFunc(refs(t.Payload), func(r string) bool { return holds[r] || g.s.FindEnum(r) != nil }) {
				holds[t.Name], grew = true, true
			}
		}
	}
	g.checked = map[string]bool{}
	var take func(pl *schema.Payload)
	take = func(pl *schema.Payload) {
		for _, r := range refs(pl) {
			if holds[r] && !g.checked[r] {
				g.checked[r] = true
				take(g.s.FindType(r).Payload)
			}
		}
	}
	for _, a := range g.s.Aggregates {
		for _, c := range a.Commands {
			take(c.Payload)
		}
	}
	for _, r := range g.s.Records {
		for _, c := range r.Commands {
			take(c.Payload)
		}
	}
	return g.checked
}

// enumChecks is the statements that check every enum a payload's struct holds.
func (g *generator) enumChecks(pl *schema.Payload, recv string) string {
	if pl == nil {
		return ""
	}
	var b strings.Builder
	for _, field := range sortedKeys(boolKeys(pl.Properties)) {
		g.enumCheck(&b, pl.Properties[field], slices.Contains(pl.Required, field), recv+"."+exported(field), field, nil)
	}
	return b.String()
}

// enumCheck checks one value. path is where it stands as a format, whose
// arguments are the indexes of the lists it is in.
func (g *generator) enumCheck(b *strings.Builder, pl *schema.Payload, required bool, expr, path string, indexes []string) {
	fail := func(what string, more ...string) string {
		return "return fmt.Errorf(" + strings.Join(append([]string{strconv.Quote(path + what)}, append(slices.Clone(indexes), more...)...), ", ") + ")"
	}
	isEnum := func(pl *schema.Payload) bool { return pl != nil && pl.Ref != "" && g.s.FindEnum(pl.Ref) != nil }
	switch {
	case pl == nil:
	case isEnum(pl):
		cond := fmt.Sprintf("!%s.Valid()", expr)
		if pl.Nullable {
			cond = expr + " != nil && " + cond
		} else if !required {
			cond = expr + " != \"\" && " + cond
		}
		fmt.Fprintf(b, "\tif %s {\n\t\t%s\n\t}\n", cond, fail(" must be one of the "+pl.Ref+" values"))
	case pl.Type == "array" && isEnum(pl.Items):
		cond := "!v.Valid()"
		if pl.Items.Nullable {
			cond = "v != nil && " + cond
		}
		fmt.Fprintf(b, "\tfor _, v := range %s {\n\t\tif %s {\n\t\t\t%s\n\t\t}\n\t}\n", expr, cond, fail(" must hold "+pl.Items.Ref+" values"))
	case pl.Type == "array":
		index := "i"
		if n := len(indexes); n > 0 {
			index += strconv.Itoa(n)
		}
		var item strings.Builder
		if g.enumCheck(&item, pl.Items, true, "v", path+"[%d]", append(slices.Clone(indexes), index)); item.Len() > 0 {
			fmt.Fprintf(b, "\tfor %s, v := range %s {\n%s\t}\n", index, expr, item.String())
		}
	case g.checkedTypes()[pl.Ref]:
		call := fmt.Sprintf("\tif err := loomCheck_%s(%s); err != nil {\n\t\t%s\n\t}\n", pl.Ref, expr, fail(".%w", "err"))
		if pl.Nullable {
			call = fmt.Sprintf("\tif %s != nil {\n%s\t}\n", expr, strings.Replace(call, "("+expr+")", "(*"+expr+")", 1))
		} else if !required {
			// a struct says it was left out by being empty
			call = fmt.Sprintf("\tif !reflect.ValueOf(%s).IsZero() {\n%s\t}\n", expr, call)
			g.reflects = true
		}
		b.WriteString(call)
	}
}

// withReflect adds the import that an enumCheck written to src needs.
func (g *generator) withReflect(src string) string {
	if !g.reflects {
		return src
	}
	g.reflects = false
	return strings.Replace(src, "\t\"fmt\"\n", "\t\"fmt\"\n\t\"reflect\"\n", 1)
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
	if pl != nil && pl.Nullable && !strings.HasPrefix(t, "[]") && !strings.HasPrefix(t, "map[") && t != "any" && t != "loom.JSON" {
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
		if pl.IsJSON() {
			return "loom.JSON"
		}
		return "any"
	}
}
