package gen

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/go-apis/loom/schema"
)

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
// schema file's types file, by a reactor's, schedule's or read's file, or by an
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
	for _, rd := range g.reads() {
		taken[strings.TrimSuffix(rd.file, "_gen.go")] = true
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
		fmt.Fprintf(&b, "\t%s(ctx context.Context, state *%s, cmd *%s) (loom.Events, error)\n", c.Name, o.name, c.Name)
	}
	b.WriteString("}\n\n")

	var state *schema.Payload
	var readRoles, key []string
	defType, cmdType, stateType := "AggregateDef", "CommandDef", "any"
	if o.agg != nil {
		state, readRoles, key, stateType = o.agg.State, o.agg.ReadRoles, o.agg.Key, "loom.AggregateState"
	} else {
		state, readRoles, key, defType, cmdType = o.rec.State, o.rec.ReadRoles, o.rec.Key, "RecordDef", "RecordCommandDef"
	}
	fmt.Fprintf(&b, "func %s(h %sHandlers) *loom.%s {\n", o.defFunc(), o.name, defType)
	fmt.Fprintf(&b, "\treturn &loom.%s{\n\t\tName: %q,\n", defType, o.name)
	if o.agg != nil {
		fmt.Fprintf(&b, "\t\tSnapshotEvery: %d,\n", o.agg.Snapshot)
		if o.agg.Snapshot > 0 {
			fmt.Fprintf(&b, "\t\tStateShape: %q,\n", g.s.StateShape(o.agg))
		}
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
	if len(key) > 0 {
		fmt.Fprintf(&b, "\t\tKey: %s,\n", stringSlice(key))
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
			fmt.Fprintf(&b, "\t\t\t{Name: %q, After: %d, Holds: func(s loom.AggregateState) bool { return loom.ValueIn(s.(*%s).%s, %s) }%s},\n",
				d.Name, int64(after), o.name, exported(d.Field), strings.Join(vals, ", "), inVersions(d.In))
		}
		b.WriteString("\t\t},\n")
	}
	if o.agg != nil && len(o.agg.Agents) > 0 {
		// each declared agent: the Mesh job kind it is asked as, and how long it is waited on
		b.WriteString("\t\tAgents: []loom.AgentDef{\n")
		for _, a := range o.agg.Agents {
			d, _ := a.Duration() // checked when the schema was read
			fmt.Fprintf(&b, "\t\t\t{Name: %q, Kind: %q, Deadline: %d%s},\n", a.Name, a.Kind, int64(d), inVersions(a.In))
		}
		b.WriteString("\t\t},\n")
	}
	if o.agg != nil && len(o.agg.Resources) > 0 {
		b.WriteString("\t\tResources: []loom.ResourceDef{\n")
		for _, r := range o.agg.Resources {
			start, stop, _ := r.Timeouts() // checked by schema validation
			fmt.Fprintf(&b, "\t\t\t{Name: %s, Driver: %q, StartTimeout: %d, StopTimeout: %d%s},\n",
				resourceConstant(o.name, r.Name), r.Driver, start, stop, inVersions(r.In))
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
		if srv := c.Payload.ServerFields(); len(srv) > 0 {
			fmt.Fprintf(&b, "\t\t\t\tServer: %s,\n", stringSlice(srv))
		}
		writeDocs(&b, "\t\t\t\t", "Doc", c.Doc, "FieldDocs", c.Payload)
		fmt.Fprintf(&b, "\t\t\t\tHandle: func(ctx context.Context, state %s, cmd loom.Command) ([]any, error) {\n", stateType)
		fmt.Fprintf(&b, "\t\t\t\t\tevts, err := h.%s(ctx, state.(*%s), cmd.(*%s))\n", c.Name, o.name, c.Name)
		b.WriteString("\t\t\t\t\treturn asAny(evts), err\n\t\t\t\t},\n\t\t\t},\n")
	}
	b.WriteString("\t\t},\n\t}\n}\n\n")
	g.ownerRegistration(&b, o)
	return g.withReflect(b.String())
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
	bind := g.names()[declared{kind, o.name}].bind
	bindMethod(b, bind, fmt.Sprintf("the %s %s's handlers", kind, o.name), o.name+"Handlers", kind+":"+o.name)
	b.WriteString("func init() {\n")
	fmt.Fprintf(b, "\tloomRegister(loomOwner{kind: %q, name: %q, bind: %q, register: func(impl Impl, h any, r *loom.Registry) {\n", kind, o.name, bind)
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
			fmt.Fprintf(b, "\t\tdef.Look = impl.Look.%s\n", lookMethod(o.agg, o.agg.Version))
			loopVersions(b, o.agg)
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
			g.tableDef(b, "&loom.TableDef{", o.name, o.agg.State, mirrorIndexes(o.agg))
			b.WriteString("\t\t)\n")
		}
	} else if uploads := g.ownerUploads(o.name, o.rec.Commands, o.rec.Uploads); uploads != "" {
		b.WriteString("\t\tr.Uploads = append(r.Uploads,\n" + uploads + "\t\t)\n")
	}
	b.WriteString("\t}})\n}\n")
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
		fmt.Fprintf(&b, " OnUploaded: %q, UploadedField: %q", u.OnUploaded, fileField(u.OnUploaded))
		if u.MaxBytes > 0 {
			fmt.Fprintf(&b, ", MaxBytes: %d", u.MaxBytes)
		}
		if len(u.MediaTypes) > 0 {
			fmt.Fprintf(&b, ", MediaTypes: %#v", u.MediaTypes)
		}
		b.WriteString("},\n")
	}
	return b.String()
}
