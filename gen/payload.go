package gen

import (
	"fmt"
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

// commandValidate generates Validate() for commands with enum fields:
// the dispatcher rejects values outside the set before the handler runs.
// Optional (nullable, non-required) fields may be empty.
func (g *generator) commandValidate(b *strings.Builder, c *schema.Command) {
	g.validateDef(b, c.Name, c.Payload, exported)
}

// validateDef is commandValidate for a type, its payload and how its fields are
// called in Go.
func (g *generator) validateDef(b *strings.Builder, name string, payload *schema.Payload, goName func(string) string) {
	if payload == nil {
		return
	}
	required := map[string]bool{}
	for _, r := range payload.Required {
		required[r] = true
	}
	var checks []string
	for _, field := range sortedKeys(boolKeys(payload.Properties)) {
		pl := payload.Properties[field]
		switch {
		case pl.Ref != "" && g.s.FindEnum(pl.Ref) != nil:
			cond := fmt.Sprintf("!c.%s.Valid()", goName(field))
			if !required[field] && !pl.Nullable {
				cond = fmt.Sprintf("c.%s != \"\" && ", goName(field)) + cond
			} else if pl.Nullable {
				cond = fmt.Sprintf("c.%s != nil && !c.%s.Valid()", goName(field), goName(field))
			}
			checks = append(checks, fmt.Sprintf("\tif %s {\n\t\treturn fmt.Errorf(\"%s must be one of the %s values\")\n\t}\n", cond, field, pl.Ref))
		case pl.Type == "array" && pl.Items != nil && pl.Items.Ref != "" && g.s.FindEnum(pl.Items.Ref) != nil:
			cond := "!v.Valid()"
			if pl.Items.Nullable {
				cond = "v != nil && " + cond
			}
			checks = append(checks, fmt.Sprintf("\tfor _, v := range c.%s {\n\t\tif %s {\n\t\t\treturn fmt.Errorf(\"%s must hold %s values\")\n\t\t}\n\t}\n", goName(field), cond, field, pl.Items.Ref))
		}
	}
	if len(checks) == 0 {
		return
	}
	fmt.Fprintf(b, "func (c *%s) Validate() error {\n", name)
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
