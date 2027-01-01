package gen

import (
	"fmt"
	"slices"
	"strings"
)

// goNames is what a declaration that the service implements is called in Go.
type goNames struct {
	// bind is the method of Impl that binds it, and of Bound that reads it.
	bind string
	// before are the names that bind would be if they were free, best first.
	before []string
	// iface is the start of the name of a reactor's interface.
	iface string
	// stub is the type that implements it, and file its file without the end.
	// file is empty if the stub of another declaration is that type too.
	stub, file string
}

type declared struct{ kind, name string }

// mistakable refuses two reactors of which one takes a name of the other once that is removed from the schema: the code of
// the removed one, which stays in the service, would then be bound to the one that is left, and compile. That is so for a pair with one exported
// name (shipOrder and ship_order), and for one whose name is that of the other with its kind (`process lookProcess` beside `process look` and a
// @loop). In the flat layout a policy and a process of one name are such a pair beside a record or an aggregate without commands that has it too: the
// one declared first shares the type of the record's stub. Reactions and folds are not taken for each other. v0.223.0 generates no Go that compiles for any such pair, in any layout.
func (g *generator) mistakable() error {
	names := g.names()
	holds := map[declared]declared{} // which reactor has a binding method, by whether it folds and the name
	stubs := map[declared]declared{} // and which one the type of a stub in the flat layout, where all are one package
	folds := func(d declared) string {
		if d.kind == "projection" {
			return "folds"
		}
		return "reacts"
	}
	for d, n := range names {
		if d.kind != "aggregate" && d.kind != "record" {
			holds[declared{folds(d), n.bind}] = d
			if !g.folders() {
				stubs[declared{folds(d), n.stub}] = d
			}
		}
	}
	var pairs []string
	for d, n := range names {
		alike := func(other declared, ok bool) {
			if ok {
				pairs = append(pairs, fmt.Sprintf("%s %s and %s %s", other.kind, other.name, d.kind, d.name))
			}
		}
		for i, wanted := range n.before {
			other, ok := holds[declared{folds(d), wanted}]
			alike(other, ok)
			if i == 0 && n.stub == n.bind && !ok { // the exported name, which its stub would have too
				other, ok = stubs[declared{folds(d), wanted}]
				alike(other, ok)
			}
		}
	}
	if len(pairs) == 0 {
		return nil
	}
	slices.Sort(pairs)
	return fmt.Errorf("gen: the names of %s are too alike: if one of the two is removed from the schema later, its code could run as the other. Rename one", pairs[0])
}

// names gives each aggregate, record, policy, process and @fold projection a
// binding method of its own: its exported name, or, when that is taken, the name
// with its kind appended (`process look` beside a @loop is LookProcess), and a
// number after it if that is taken too. Taken is the name of a field of Impl, of
// an aggregate or record (ADR 0006), or of a reactor before it. The other names
// move only where they would clash as well, and no name of a schema that
// compiled without this moves. Its runner keeps the declared name.
func (g *generator) names() map[declared]goNames {
	if g.named != nil {
		return g.named
	}
	type decl struct {
		declared
		plain    string
		commands int
	}
	var decls []decl
	add := func(kind, name, plain string, commands int) {
		d := declared{kind, name}
		if !slices.ContainsFunc(decls, func(o decl) bool { return o.declared == d }) { // or it is one reactor, declared twice
			decls = append(decls, decl{d, plain, commands})
		}
	}
	for _, a := range g.s.Aggregates {
		add("aggregate", a.Name, a.Name, len(a.Commands))
	}
	for _, r := range g.s.Records {
		add("record", r.Name, r.Name, len(r.Commands))
	}
	for _, r := range g.s.Policies {
		add("policy", r.Name, exported(r.Name), 0)
	}
	for _, r := range g.s.Processes {
		add("process", r.Name, exported(r.Name), 0)
	}
	for _, p := range g.s.Projections {
		if p.Fold {
			add("projection", p.Name, exported(p.Name), 0)
		}
	}

	used := map[string]bool{} // no suffixed name is any of these
	fields := g.implFields()
	for _, f := range fields {
		used[f] = true
	}
	for _, d := range decls {
		used[d.plain] = true
	}
	own := func(d decl) (name string, before []string) {
		base := d.plain + strings.ToUpper(d.kind[:1]) + d.kind[1:]
		name, before = base, []string{d.plain}
		for n := 2; used[name]; n++ {
			before = append(before, name)
			name = fmt.Sprintf("%s%d", base, n)
		}
		used[name] = true
		return name, before
	}

	g.named = map[declared]goNames{}
	type group struct{ of, plain string }
	owners, reactors := map[string]decl{}, map[group]bool{}
	for _, d := range decls {
		n := goNames{bind: d.plain, iface: d.plain, stub: d.plain}
		isOwner := d.kind == "aggregate" || d.kind == "record"
		owner, owned := owners[d.plain]
		field := slices.Contains(fields, d.plain)
		all := group{"reactors", d.plain}
		ifaces := group{"Reactions", d.plain} // the end of the interface's name
		if d.kind == "projection" {
			ifaces.of = "Folds"
		}
		stubs := group{d.kind, d.plain} // in folders each kind has a package
		if field || !isOwner && (owned || reactors[all]) {
			n.bind, n.before = own(d)
		}
		if !isOwner && reactors[ifaces] {
			n.iface = n.bind
		}
		if !g.folders() {
			stubs = all
		}
		if !isOwner && reactors[stubs] || !g.folders() && (field || owned && owner.commands > 0) {
			// in the flat layout all stubs are one package. One type can
			// implement an owner without commands and a reactor, and did.
			n.stub = n.bind
		}
		if isOwner {
			owners[d.plain] = d
		} else {
			reactors[all], reactors[ifaces], reactors[group{d.kind, d.plain}] = true, true, true
		}
		g.named[d.declared] = n
	}
	order := make([]declared, len(decls))
	for i, d := range decls {
		order[i] = d.declared
	}
	g.nameFiles(order)
	return g.named
}

// nameFiles gives each stub a file of its own in its package: the declared name
// in lower case, as that is the file it always had. Only if a file before it has
// that name, it is the name of its type, or the declared name and a number.
func (g *generator) nameFiles(decls []declared) {
	type file struct{ dir, name string }
	place := func(d declared, name string) file {
		if g.folders() {
			return file{d.kind, strings.ToLower(name)}
		}
		return file{"", strings.ToLower(name)}
	}
	taken := map[file]bool{}
	if !g.folders() {
		taken[file{"", "registry"}] = true
		for _, f := range g.implFields() {
			taken[file{"", stubFiles[f]}] = true
		}
	}
	wanted, last := map[file]bool{}, map[string]declared{}
	for _, d := range decls {
		wanted[place(d, d.name)] = true
		last[g.named[d].stub] = d
	}
	for _, d := range decls {
		n := g.named[d]
		if !g.folders() && last[n.stub] != d {
			continue
		}
		at := place(d, d.name)
		if taken[at] {
			at = place(d, n.stub)
			for i := 2; taken[at] || wanted[at]; i++ {
				at = place(d, fmt.Sprintf("%s_%d", d.name, i))
			}
		}
		taken[at] = true
		n.file = at.name
		g.named[d] = n
	}
}

// stubFiles is the file, without the end, of the stub of each field of Impl.
var stubFiles = map[string]string{"Upcasts": "upcasts", "CommandUpcasts": "command_upcasts", "Look": "look"}

// implFields is the fields of Impl: what the service implements that no
// declaration's file holds.
func (g *generator) implFields() (fields []string) {
	if len(g.upcastHops()) > 0 {
		fields = append(fields, "Upcasts")
	}
	if len(g.commandUpcastHops()) > 0 {
		fields = append(fields, "CommandUpcasts")
	}
	if len(g.loopingAggregates()) > 0 {
		fields = append(fields, "Look")
	}
	return fields
}
