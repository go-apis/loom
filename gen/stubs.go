package gen

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/go-apis/loom/schema"
)

// --- stubs ---

// stubKinds maps schema kinds to their folder/package when Layout is
// "folders". Only @fold projections generate stubs.
const (
	kindAggregates  = "aggregates"
	kindRecords     = "records"
	kindPolicies    = "policies"
	kindProcesses   = "processes"
	kindProjections = "projections"
	kindReads       = "reads"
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

// stubHead is the package clause of a stub, and the imports that its methods
// use. A stub without methods has none, or it would not compile.
func stubHead(pkg string, methods bool, imports ...string) string {
	head := fmt.Sprintf("package %s\n\n", pkg)
	if !methods {
		return head
	}
	for i, path := range imports {
		imports[i] = fmt.Sprintf("\t%q\n", path)
	}
	return head + "import (\n" + strings.Join(imports, "\n") + ")\n\n"
}

func (g *generator) stubs() map[string]string {
	genImport := g.cfg.Module + "/" + filepath.ToSlash(g.cfg.GenDir)
	out := map[string]string{}

	for _, a := range g.s.Aggregates {
		names := g.names()[declared{"aggregate", a.Name}]
		if names.file == "" {
			continue
		}
		path, pkg := g.place(kindAggregates, names.file+".go")
		var b strings.Builder
		b.WriteString(stubHead(pkg, len(a.Commands) > 0, "context", "github.com/go-apis/loom", genImport))
		fmt.Fprintf(&b, "// %s implements %s.%sHandlers. Yours to edit — loom generate never\n// rewrites this file.\n", names.stub, g.genPkg, a.Name)
		fmt.Fprintf(&b, "type %s struct{}\n\n", names.stub)
		for _, c := range a.Commands {
			fmt.Fprintf(&b, "func (h *%s) %s(ctx context.Context, state *%s.%s, cmd *%s.%s) (loom.Events, error) {\n\tpanic(\"not implemented\")\n}\n\n",
				names.stub, c.Name, g.genPkg, a.Name, g.genPkg, c.Name)
		}
		out[path] = b.String()
	}

	for _, r := range g.s.Records {
		names := g.names()[declared{"record", r.Name}]
		if names.file == "" {
			continue
		}
		path, pkg := g.place(kindRecords, names.file+".go")
		var b strings.Builder
		b.WriteString(stubHead(pkg, len(r.Commands) > 0, "context", "github.com/go-apis/loom", genImport))
		fmt.Fprintf(&b, "// %s implements %s.%sHandlers (a record: mutate state, optionally\n// announce events). Yours to edit.\n", names.stub, g.genPkg, r.Name)
		fmt.Fprintf(&b, "type %s struct{}\n\n", names.stub)
		for _, c := range r.Commands {
			fmt.Fprintf(&b, "func (h *%s) %s(ctx context.Context, state *%s.%s, cmd *%s.%s) (loom.Events, error) {\n\tpanic(\"not implemented\")\n}\n\n",
				names.stub, c.Name, g.genPkg, r.Name, g.genPkg, c.Name)
		}
		out[path] = b.String()
	}

	reactorStub := func(dir, kind string, r *schema.Reactor) {
		names := g.names()[declared{kind, r.Name}]
		path, pkg := g.place(dir, names.file+".go")
		var b strings.Builder
		b.WriteString(stubHead(pkg, hasMethods(r), "context", "github.com/go-apis/loom", genImport))
		fmt.Fprintf(&b, "// %s implements %s.%sReactions. Yours to edit.\n", names.stub, g.genPkg, names.iface)
		fmt.Fprintf(&b, "type %s struct{}\n\n", names.stub)
		for _, v := range reactionsOf(r) {
			for _, sub := range v.Subscriptions {
				fmt.Fprintf(&b, "func (h *%s) %s(ctx context.Context, evt *loom.Event, data *%s.%s) (loom.Commands, error) {\n\tpanic(\"not implemented\")\n}\n\n",
					names.stub, reactMethod(sub.Event, v.Version), g.genPkg, sub.Event)
			}
		}
		out[path] = b.String()
	}
	for _, r := range g.s.Policies {
		reactorStub(kindPolicies, "policy", r)
	}
	for _, r := range g.s.Processes {
		reactorStub(kindProcesses, "process", r)
	}

	for _, p := range g.s.Projections {
		if !p.Fold {
			continue
		}
		names := g.names()[declared{"projection", p.Name}]
		path, pkg := g.place(kindProjections, names.file+".go")
		var b strings.Builder
		b.WriteString(stubHead(pkg, len(p.Subscriptions) > 0, "github.com/go-apis/loom", genImport))
		fmt.Fprintf(&b, "// %s implements %s.%sFolds — the @fold projection's hand-written\n// fold. Runs on the checkpointed projection runner; rebuild refolds the\n// whole log, so keep it deterministic. Yours to edit.\n", names.stub, g.genPkg, names.iface)
		fmt.Fprintf(&b, "type %s struct{}\n\n", names.stub)
		for _, sub := range p.Subscriptions {
			fmt.Fprintf(&b, "func (f *%s) On%s(state *%s.%s, evt *loom.Event, data *%s.%s) error {\n\tpanic(\"not implemented\")\n}\n\n",
				names.stub, sub.Event, g.genPkg, p.Entity, g.genPkg, sub.Event)
		}
		out[path] = b.String()
	}

	for _, r := range g.s.Reads {
		path, pkg := g.place(kindReads, strings.ToLower(r.Name)+"_read.go")
		name := readIface(r)
		var b strings.Builder
		fmt.Fprintf(&b, "package %s\n\n", pkg)
		fmt.Fprintf(&b, "import (\n\t\"context\"\n\n\t\"github.com/go-apis/loom\"\n\n\t%q\n)\n\n", genImport)
		answers := "the output of the one row the caller named, nil when there is none"
		if r.Page {
			answers = "one output for each row, in their order"
		}
		fmt.Fprintf(&b, "// %s implements %s.%s: %s.\n// Read what else it needs with loom.GetRecord, loom.GetEntity, loom.Load\n// and the Query reads, on ctx. Yours to edit.\ntype %s struct{}\n\n", name, g.genPkg, name, answers, name)
		fmt.Fprintf(&b, "func (h *%s) %s {\n\tpanic(\"not implemented\")\n}\n", name, readMethod(r, g.genPkg+"."))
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
		out[stubFiles["Upcasts"]+".go"] = b.String()
	}
	if ups := g.commandUpcastHops(); len(ups) > 0 {
		var b strings.Builder
		fmt.Fprintf(&b, "package %s\n\n", g.cfg.Package)
		fmt.Fprintf(&b, "// CommandUpcasts implements %s.CommandUpcasts — migration for commands\n// loom stored to run later (timers, batch items, plans) under older @v\n// versions. Each hop takes the command JSON of one version and returns the\n// command JSON of the next; loom chains hops when the command is read to\n// run, so handlers only ever see the current shape. Keep aggregate_id and\n// namespace. Yours to edit.\ntype CommandUpcasts struct{}\n\n", g.genPkg)
		for _, u := range ups {
			fmt.Fprintf(&b, "// %s lifts a stored %s v%d → v%d.\nfunc (u *CommandUpcasts) %s(data []byte) ([]byte, error) {\n\tpanic(\"not implemented\")\n}\n\n", u.method, u.command.Name, u.from, u.from+1, u.method)
		}
		out[stubFiles["CommandUpcasts"]+".go"] = b.String()
	}

	// look stub: service-wide, at the root in both layouts (one Look
	// implements every @loop aggregate's method, like Upcasts)
	if loopers := g.loopingAggregates(); len(loopers) > 0 {
		var b strings.Builder
		fmt.Fprintf(&b, "package %s\n\n", g.cfg.Package)
		fmt.Fprintf(&b, "import (\n\t\"context\"\n\n\t\"github.com/go-apis/loom\"\n)\n\n")
		fmt.Fprintf(&b, "// Look implements %s.Look — each @loop aggregate's recurring look.\n// loom calls the aggregate's method on an interval and waits between\n// calls (the wait is built in); return commands to dispatch, or none\n// while there is nothing to do yet. Yours to edit.\ntype Look struct{}\n\n", g.genPkg)
		for _, a := range loopers {
			for _, m := range lookMethods(a) {
				if m.doc != "" {
					fmt.Fprintf(&b, "// %s\n", m.doc)
				}
				fmt.Fprintf(&b, "func (l *Look) %s(ctx context.Context) (loom.Commands, error) {\n\tpanic(\"not implemented\")\n}\n\n", m.name)
			}
		}
		out[stubFiles["Look"]+".go"] = b.String()
	}

	// with wire on, the convention does the listing: registry.go only
	// builds the registry from it, and no declaration ever edits it
	if g.cfg.Wire != "" {
		var b strings.Builder
		wirePkg := identLower(filepath.Base(g.cfg.Wire))
		fmt.Fprintf(&b, "package %s\n\nimport (\n\t\"github.com/go-apis/loom\"\n\n\t%q\n\t%q\n)\n\n", g.cfg.Package, genImport, g.cfg.Module+"/"+filepath.ToSlash(g.cfg.Wire))
		fmt.Fprintf(&b, "// NewRegistry builds the registry from the implementations %s/ wires by\n// convention: a new aggregate, policy, process or projection edits\n// nothing here. What a convention cannot say goes in a %s.Configure, or\n// below, on the Impl or the registry it becomes. Yours to edit.\n", g.cfg.Wire, wirePkg)
		fmt.Fprintf(&b, "func NewRegistry(deps %s.Deps) *loom.Registry {\n\timpl := %s.Impl(deps)\n", wirePkg, wirePkg)
		for _, field := range g.implFields() {
			fmt.Fprintf(&b, "\timpl.%s = &%s{}\n", field, field)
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
			{kindReads, len(g.s.Reads) > 0},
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
	for _, field := range g.implFields() {
		fields = append(fields, fmt.Sprintf("%s: &%s{}", field, field))
	}
	b.WriteString(strings.Join(fields, ", ") + "}\n")
	// every declaration binds through its method on Impl (ADR 0008)
	bind := func(dir, kind, name string) {
		names := g.names()[declared{kind, name}]
		fmt.Fprintf(&b, "\timpl.%s(%s)\n", names.bind, g.qualify(dir, names.stub))
	}
	for _, r := range g.s.Policies {
		bind(kindPolicies, "policy", r.Name)
	}
	for _, r := range g.s.Processes {
		bind(kindProcesses, "process", r.Name)
	}
	for _, p := range g.s.Projections {
		if p.Fold {
			bind(kindProjections, "projection", p.Name)
		}
	}
	for _, a := range g.s.Aggregates {
		bind(kindAggregates, "aggregate", a.Name)
	}
	for _, r := range g.s.Records {
		bind(kindRecords, "record", r.Name)
	}
	for _, r := range g.s.Reads {
		fmt.Fprintf(&b, "\timpl.%s(%s)\n", readIface(r), g.qualify(kindReads, readIface(r)))
	}
	fmt.Fprintf(&b, "\treturn %s.NewRegistry(impl)\n}\n", g.genPkg)
	out["registry.go"] = b.String()

	return out
}
