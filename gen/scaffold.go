package gen

import (
	"fmt"
	"strings"

	"github.com/go-apis/loom/schema"
)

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

`)
	// a schema that declares no read generates what it did before reads
	kinds, sortReads := `"aggregate": 0, "record": 1, "policy": 2, "process": 3, "projection": 4`, ""
	if len(g.s.Reads) > 0 {
		kinds += `, "read": 5`
		sortReads = "\tsort.Slice(r.Reads, func(i, j int) bool { return r.Reads[i].Name < r.Reads[j].Name })\n"
	}
	fmt.Fprintf(&b, "var loomKindOrder = map[string]int{%s}\n\n", kinds)
	b.WriteString(`// loomRegisterAll adds every declaration to the registry and puts each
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
`)
	b.WriteString(sortReads)
	b.WriteString(`	sort.Slice(r.Joins, func(i, j int) bool {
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

func checkDispatches(reactor, event string, allowed []string, cmds loom.Commands) error {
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
	if g.cfg.SplitGenerated {
		b.WriteString(splitEnumSupport)
	}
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
		for _, m := range lookMethods(a) {
			if m.doc != "" {
				fmt.Fprintf(&b, "\t// %s\n", m.doc)
			}
			fmt.Fprintf(&b, "\t%s(ctx context.Context) (loom.Commands, error)\n", m.name)
		}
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
