package gen

import (
	"fmt"
	"slices"
	"strings"

	"github.com/go-apis/loom/schema"
)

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
		b.WriteString("\t\t\t\tFold: func(state loom.EntityState, evt *loom.Event) error {\n")
		if len(p.Subscriptions) > 0 {
			b.WriteString("\t\t\t\t\tswitch data := evt.Data.(type) {\n")
		}
		for _, sub := range p.Subscriptions {
			fmt.Fprintf(b, "\t\t\t\t\tcase *%s:\n\t\t\t\t\t\treturn %s.On%s(state.(*%s), evt, data)\n", sub.Event, folds, sub.Event, p.Entity)
		}
		if len(p.Subscriptions) > 0 {
			b.WriteString("\t\t\t\t\t}\n")
		}
		fmt.Fprintf(b, "\t\t\t\t\treturn fmt.Errorf(\"projection %s: unroutable event %%s\", evt.Type)\n\t\t\t\t},\n", p.Name)
	}
	b.WriteString("\t\t\t},\n")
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
	names := g.names()[declared{x.kind, x.name}]
	bind := names.bind
	if x.p != nil && !x.p.Fold {
		// a projection loom folds itself needs no implementation: its
		// definition alone
		b.WriteString("func init() {\n\tloomStatic(func(impl Impl, r *loom.Registry) {\n\t\tr.Projections = append(r.Projections,\n")
		g.projectionDef(&b, "&loom.ProjectionDef{", x.p, "")
		b.WriteString("\t\t)\n\t})\n}\n")
		return b.String()
	}
	if x.p != nil {
		iface := names.iface + "Folds"
		fmt.Fprintf(&b, "type %s interface {\n", iface)
		for _, sub := range x.p.Subscriptions {
			fmt.Fprintf(&b, "\tOn%s(state *%s, evt *loom.Event, data *%s) error\n", sub.Event, x.p.Entity, sub.Event)
		}
		b.WriteString("}\n\n")
		bindMethod(&b, bind, fmt.Sprintf("the projection %s's folds", x.name), iface, "projection:"+x.name)
		b.WriteString("func init() {\n")
		fmt.Fprintf(&b, "\tloomRegister(loomOwner{kind: \"projection\", name: %q, bind: %q, register: func(impl Impl, h any, r *loom.Registry) {\n", x.name, bind)
		if len(x.p.Subscriptions) > 0 {
			fmt.Fprintf(&b, "\t\tfolds, _ := h.(%s) // nil under NewPartialRegistry when nothing is bound\n", iface)
		}
		b.WriteString("\t\tr.Projections = append(r.Projections,\n")
		g.projectionDef(&b, "&loom.ProjectionDef{", x.p, "folds")
		b.WriteString("\t\t)\n\t}})\n}\n")
		return b.String()
	}
	iface := names.iface + "Reactions"
	fmt.Fprintf(&b, "type %s interface {\n", iface)
	for _, v := range reactionsOf(x.r) {
		for _, sub := range v.Subscriptions {
			fmt.Fprintf(&b, "\t%s(ctx context.Context, evt *loom.Event, data *%s) (loom.Commands, error)\n", reactMethod(sub.Event, v.Version), sub.Event)
		}
	}
	b.WriteString("}\n\n")
	field := "Policies"
	if x.kind == "process" {
		field = "Processes"
	}
	bindMethod(&b, bind, fmt.Sprintf("the %s %s's reactions", x.kind, x.name), iface, x.kind+":"+x.name)
	b.WriteString("func init() {\n")
	fmt.Fprintf(&b, "\tloomRegister(loomOwner{kind: %q, name: %q, bind: %q, register: func(impl Impl, h any, r *loom.Registry) {\n", x.kind, x.name, bind)
	if hasMethods(x.r) {
		fmt.Fprintf(&b, "\t\treactions, _ := h.(%s) // nil under NewPartialRegistry when nothing is bound\n", iface)
	}
	fmt.Fprintf(&b, "\t\tr.%s = append(r.%s,\n", field, field)
	g.reactorDef(&b, x.r)
	b.WriteString("\t\t)\n\t}})\n}\n")
	return b.String()
}

// reactorDef renders a policy's or process's registry entry, its React
// calling through reactions, the bound implementation.
func (g *generator) reactorDef(b *strings.Builder, r *schema.Reactor) {
	versions := reactionsOf(r)
	fmt.Fprintf(b, "\t\t\t&loom.ReactorDef{\n\t\t\t\tName: %q,\n", r.Name)
	reactionContract(b, versions[0])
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
	if r.Version > 0 {
		fmt.Fprintf(b, "\t\t\t\tVersion: %d,\n", r.Version)
	}
	if len(versions) > 1 {
		b.WriteString("\t\t\t\tCarried: []loom.ReactionDef{\n")
		for _, v := range versions[1:] {
			fmt.Fprintf(b, "\t\t\t\t{\n\t\t\t\tVersion: %d,\n", v.Version)
			reactionContract(b, v)
			reactFunc(b, r.Name, v)
			b.WriteString("\t\t\t\t},\n")
		}
		b.WriteString("\t\t\t\t},\n")
	}
	reactFunc(b, r.Name, versions[0])
	b.WriteString("\t\t\t},\n")
}

// reactionContract renders what one version of a reactor may do: its events,
// their dispatches and its effects.
func reactionContract(b *strings.Builder, v *schema.Reaction) {
	var events []string
	for _, sub := range v.Subscriptions {
		events = append(events, sub.Event)
	}
	fmt.Fprintf(b, "\t\t\t\tEvents: %s,\n", stringSlice(events))
	b.WriteString("\t\t\t\tSubs: []loom.SubscriptionDef{\n")
	for _, sub := range v.Subscriptions {
		fmt.Fprintf(b, "\t\t\t\t\t{Event: %q, Dispatches: %s},\n", sub.Event, stringSlice(sub.Dispatches))
	}
	b.WriteString("\t\t\t\t},\n")
	if len(v.Effects) > 0 {
		fmt.Fprintf(b, "\t\t\t\tEffects: %s,\n", stringSlice(v.Effects))
	}
	if len(v.Idempotent) > 0 {
		fmt.Fprintf(b, "\t\t\t\tIdempotentEffects: %s,\n", stringSlice(v.Idempotent))
	}
}

// hasMethods reports whether a reactor reacts to an event, at any version.
func hasMethods(r *schema.Reactor) bool {
	return slices.ContainsFunc(reactionsOf(r), func(v *schema.Reaction) bool { return len(v.Subscriptions) > 0 })
}

// reactFunc renders one version's React, which calls the method of each event.
// A version that names none has no switch, whose variable nothing would use.
func reactFunc(b *strings.Builder, name string, v *schema.Reaction) {
	b.WriteString("\t\t\t\tReact: func(ctx context.Context, evt *loom.Event) (loom.Commands, error) {\n")
	if len(v.Subscriptions) > 0 {
		b.WriteString("\t\t\t\t\tswitch data := evt.Data.(type) {\n")
	}
	for _, sub := range v.Subscriptions {
		fmt.Fprintf(b, "\t\t\t\t\tcase *%s:\n", sub.Event)
		fmt.Fprintf(b, "\t\t\t\t\t\tcmds, err := reactions.%s(ctx, evt, data)\n", reactMethod(sub.Event, v.Version))
		fmt.Fprintf(b, "\t\t\t\t\t\tif err != nil {\n\t\t\t\t\t\t\treturn nil, err\n\t\t\t\t\t\t}\n")
		fmt.Fprintf(b, "\t\t\t\t\t\treturn cmds, checkDispatches(%q, %q, %s, cmds)\n", name, sub.Event, stringSlice(sub.Dispatches))
	}
	if len(v.Subscriptions) > 0 {
		b.WriteString("\t\t\t\t\t}\n")
	}
	b.WriteString("\t\t\t\t\treturn nil, fmt.Errorf(\"unroutable event %s\", evt.Type)\n\t\t\t\t},\n")
}
