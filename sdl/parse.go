package sdl

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/go-apis/loom/schema"
)

// Parse reads .loom source into the compiled schema and validates it.
// It is ParseFiles over one unnamed file, so its errors say "line N:".
func Parse(src string) (*schema.Schema, error) {
	return ParseFiles([]File{{Src: src}})
}

// File is one .loom source: Path names it in errors ("path:line: …").
type File struct {
	Path string
	Src  string
}

// ParseFiles reads several .loom sources as one schema. Each file is lexed
// on its own, so every token keeps its file and line; the token streams are
// then joined in the order given and parsed once, so a declaration in one
// file may refer to anything declared in another. The first file must open
// with "service X"; a later file may repeat the same header or omit it.
// Sort and Validate run once, over the whole schema.
func ParseFiles(files []File) (*schema.Schema, error) {
	if len(files) == 0 {
		return nil, fmt.Errorf("no schema files")
	}
	var toks []token
	starts := map[int]bool{}
	for i, f := range files {
		ft, err := lexFile(f.Path, f.Src)
		if err != nil {
			return nil, err
		}
		if i == 0 && len(ft) == 1 && len(files) > 1 {
			return nil, fmt.Errorf("%s: expected \"service\", got end of file", pos(f.Path, ft[0].line))
		}
		starts[len(toks)] = true
		toks = append(toks, ft...) // each file keeps its EOF: no declaration reads past it
	}
	p := &parser{toks: toks, starts: starts, out: &schema.Schema{Loom: schema.Version}, events: map[string]*schema.Event{}}
	if err := p.schema(); err != nil {
		return nil, err
	}
	if err := p.mergeEnums(); err != nil {
		return nil, err
	}
	if err := p.resolveUpcasts(); err != nil {
		return nil, err
	}
	if err := p.resolveScopes(); err != nil {
		return nil, err
	}
	p.out.Sort()
	if err := p.out.Validate(); err != nil {
		return nil, err
	}
	return p.out, nil
}

type parser struct {
	toks       []token
	pos        int
	service    token        // the service's name, where it is first given
	starts     map[int]bool // token indices where a file begins
	out        *schema.Schema
	events     map[string]*schema.Event
	enumBlocks []*enumBlock // every enum block, home or extension, in source order
	// upcasts is every unqualified `upcast X` in source order: X is a
	// command or an event, which only the whole schema can say
	upcasts []pendingUpcast
	// allows is the @allow rules the last directives() call read, in
	// source order. @allow repeats and takes pairs, which the name →
	// args map directives() returns cannot hold; a site that takes
	// @allow reads them here, and every other site refuses the
	// directive by its name in the map, as it does any unknown one.
	allows []*schema.Rule
	// scopes is every `scope`, by name, and uses every rule that names
	// one, which may be declared further on or in another file (rules.go)
	scopes map[string]*schema.Rule
	uses   []scopeUse
	// repeated is, by name, where the last directives() call read a
	// directive again. The map keeps the last one only, so a site that
	// must not lose the others looks here.
	repeated map[string]token
}

func (p *parser) peek() token { return p.toks[p.pos] }

// peekAt looks n tokens past the cursor, clamping to the trailing EOF.
func (p *parser) peekAt(n int) token {
	if p.pos+n >= len(p.toks) {
		return p.toks[len(p.toks)-1]
	}
	return p.toks[p.pos+n]
}
func (p *parser) next() token { t := p.toks[p.pos]; p.pos++; return t }

func (p *parser) errf(t token, format string, args ...any) error {
	return fmt.Errorf("%s: %s", pos(t.file, t.line), fmt.Sprintf(format, args...))
}

func (p *parser) accept(text string) bool {
	if p.peek().kind != tString && p.peek().text == text {
		p.pos++
		return true
	}
	return false
}

func (p *parser) expect(text string) error {
	t := p.next()
	if t.kind == tEOF {
		return p.errf(t, "expected %q, got end of file", text)
	}
	if t.kind == tString || t.text != text {
		return p.errf(t, "expected %q, got %q", text, t.text)
	}
	return nil
}

func (p *parser) ident() (string, error) {
	t := p.next()
	if t.kind == tEOF {
		return "", p.errf(t, "expected identifier, got end of file")
	}
	if t.kind != tIdent {
		return "", p.errf(t, "expected identifier, got %q", t.text)
	}
	return t.text, nil
}

func (p *parser) schema() error {
	if err := p.expect("service"); err != nil {
		return err
	}
	p.service = p.peek()
	name, err := p.ident()
	if err != nil {
		return err
	}
	p.out.Service = name

	for {
		t := p.peek()
		if t.kind == tEOF {
			if p.pos == len(p.toks)-1 {
				return nil
			}
			p.pos++ // between files
			continue
		}
		var err error
		if p.starts[p.pos] && t.kind == tIdent && t.text == "service" {
			if err := p.laterService(); err != nil {
				return err
			}
			continue
		}
		switch t.text {
		case "aggregate":
			err = p.aggregate()
		case "record":
			err = p.record()
		case "entity":
			err = p.entity()
		case "series":
			err = p.series()
		case "event":
			_, err = p.event()
		case "consume":
			err = p.consume()
		case "upcast":
			err = p.upcast()
		case "policy":
			err = p.reactor(&p.out.Policies, "policy")
		case "process":
			err = p.reactor(&p.out.Processes, "process")
		case "projection":
			err = p.projection()
		case "schedule":
			err = p.schedule()
		case "read":
			err = p.read()
		case "setting":
			err = p.setting()
		case "type":
			err = p.typeDecl()
		case "enum":
			err = p.enumDecl()
		case "scope":
			err = p.scope()
		default:
			return p.errf(t, "unexpected %q at top level", t.text)
		}
		if err != nil {
			return err
		}
	}
}

// laterService reads the optional header of a file after the first: it may
// repeat the schema's service name, and may not name another.
func (p *parser) laterService() error {
	p.next()
	t := p.peek()
	name, err := p.ident()
	if err != nil {
		return err
	}
	if name != p.out.Service {
		return p.errf(t, "service %s, but the schema is service %s", name, p.out.Service)
	}
	return nil
}

func (p *parser) directives() (map[string][]string, error) {
	out := map[string][]string{}
	p.allows, p.repeated = nil, nil
	for p.accept("@") {
		at := p.peek()
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		if _, ok := out[name]; ok {
			if p.repeated == nil {
				p.repeated = map[string]token{}
			}
			p.repeated[name] = at
		}
		if name == "allow" {
			rule, err := p.allowRule()
			if err != nil {
				return nil, err
			}
			p.allows = append(p.allows, rule)
			out[name] = nil
			continue
		}
		var args []string
		if p.accept("(") {
			for {
				t := p.next()
				if t.kind != tIdent && t.kind != tNumber && t.kind != tString {
					return nil, p.errf(t, "bad directive argument %q", t.text)
				}
				arg := t.text
				// a range argument — @retry(20, 5s..5m) — is one arg,
				// "5s..5m": the lexer sees two '.' puncts between them
				if p.peek().text == "." && p.peekAt(1).text == "." && p.peek().kind == tPunct {
					p.pos += 2
					hi := p.next()
					if hi.kind != tIdent && hi.kind != tNumber {
						return nil, p.errf(hi, "bad range end %q", hi.text)
					}
					arg += ".." + hi.text
				}
				args = append(args, arg)
				if p.accept(")") {
					break
				}
				if err := p.expect(","); err != nil {
					return nil, err
				}
			}
		}
		out[name] = args
	}
	return out, nil
}

// schedule parses a command dispatched on an interval, or daily at a UTC
// time of day:
//
//	schedule closeDay every 1d at 06:30 -> CloseDay @in(platform)
//	schedule flowWatch every 5m -> TickFlowWatch @in(platform) @id("818f9260-…")
func (p *parser) schedule() error {
	at := p.next()
	name, err := p.ident()
	if err != nil {
		return err
	}
	if !p.accept("every") {
		return p.errf(p.peek(), "schedule %s: expected `every <interval>`, got %q", name, p.peek().text)
	}
	every := p.next()
	if every.kind != tNumber {
		return p.errf(every, "schedule %s: every wants an interval (30s, 5m, 1h, 1d), got %q", name, every.text)
	}
	timeOfDay, err := p.timeOfDay(name)
	if err != nil {
		return err
	}
	if err := p.expect("->"); err != nil {
		return err
	}
	cmd, err := p.ident()
	if err != nil {
		return err
	}
	dirs, err := p.directives()
	if err != nil {
		return err
	}
	sc := &schema.Schedule{Name: name, Doc: at.doc, Every: every.text, At: timeOfDay, Command: cmd}
	for d, args := range dirs {
		switch {
		case d == "in" && len(args) == 1:
			sc.Namespace = args[0]
		case d == "id" && len(args) == 1:
			sc.ID = args[0]
		default:
			return p.errf(at, "schedule %s: unknown or malformed directive @%s (schedules take @in(namespace), @id(\"uuid\"))", name, d)
		}
	}
	p.out.Schedules = append(p.out.Schedules, sc)
	return nil
}

// timeOfDay parses a schedule's `at 06:30` or `at 06:30:15`, and answers ""
// when it has none.
func (p *parser) timeOfDay(name string) (string, error) {
	if !p.accept("at") {
		return "", nil
	}
	first := p.peek()
	var parts []string
	for {
		t := p.next()
		if t.kind != tNumber {
			return "", p.errf(t, "schedule %s: at wants a UTC time of day (06:30, 23:59:30), got %q", name, t.text)
		}
		if parts = append(parts, t.text); !p.accept(":") {
			break
		}
	}
	at := &schema.Schedule{Name: name, Every: "1d", At: strings.Join(parts, ":")}
	if _, _, err := at.TimeOfDay(); err != nil {
		return "", p.errf(first, "%v", err)
	}
	return at.At, nil
}

// setting parses a value a person may change while the service runs:
//
//	/// How many builds run at once.
//	setting build_cap: int @default(2)
//	setting tier: Tier @default(gold)
func (p *parser) setting() error {
	at := p.next()
	name, err := p.ident()
	if err != nil {
		return err
	}
	if err := p.expect(":"); err != nil {
		return p.errf(at, "setting %s: expected `: <type>` (string, int, bool, float or an enum)", name)
	}
	typ, err := p.ident()
	if err != nil {
		return err
	}
	dirs, err := p.directives()
	if err != nil {
		return err
	}
	st := &schema.Setting{Name: name, File: at.file, Doc: at.doc, Type: typ}
	for d, args := range dirs {
		if d != "default" || len(args) != 1 {
			return p.errf(at, "setting %s: unknown or malformed directive @%s (settings take @default(<value>))", name, d)
		}
		st.Default, st.HasDefault = args[0], true
	}
	p.out.Settings = append(p.out.Settings, st)
	return nil
}

func (p *parser) aggregate() error {
	doc := p.next().doc
	name, err := p.ident()
	if err != nil {
		return err
	}
	at := p.peek()
	dirs, err := p.directives()
	if err != nil {
		return err
	}
	agg := &schema.Aggregate{Name: name, Doc: doc, ReadAllow: p.allows}
	for d := range dirs {
		if d != "snapshot" && d != "table" && d != "role" && d != "allow" && d != "loop" && d != "supervised_by" && d != "archive" && d != "key" && d != "v" {
			return fmt.Errorf("aggregate %s: unknown directive @%s (aggregates take @snapshot, @table, @key, @role, @loop, @v, @supervised_by, @archive)", name, d)
		}
	}
	// @role on the block gates the aggregate's generated READS (get +
	// Changed); commands keep their own per-command @role.
	if args, ok := dirs["role"]; ok {
		if len(args) == 0 {
			return fmt.Errorf("aggregate %s: @role wants at least one role name", name)
		}
		agg.ReadRoles = args
	}
	if args, ok := dirs["snapshot"]; ok && len(args) == 1 {
		every, err := strconv.Atoi(args[0])
		if err != nil || every < 1 {
			return fmt.Errorf("aggregate %s: @snapshot wants a positive count, got %q", name, args[0])
		}
		agg.Snapshot = every
	}
	if _, ok := dirs["table"]; ok {
		agg.Table = true
	}
	if agg.Key, err = keyDirective("aggregate", name, dirs); err != nil {
		return err
	}
	if _, ok := dirs["loop"]; ok {
		agg.Loop = true
	}
	if args, ok := dirs["v"]; ok {
		if !agg.Loop {
			return p.errf(at, "aggregate %s: @v belongs to a @loop aggregate: it is the version of its look", name)
		}
		if agg.Version, err = p.version(at, "aggregate "+name, "v", args); err != nil {
			return err
		}
	}
	if args, ok := dirs["archive"]; ok {
		if len(args) != 1 {
			return fmt.Errorf("aggregate %s: @archive wants one duration in whole days, e.g. @archive(90d)", name)
		}
		days, err := schema.ParseArchive(args[0])
		if err != nil {
			return fmt.Errorf("aggregate %s: %w", name, err)
		}
		agg.ArchiveDays = days
	}
	if args, ok := dirs["supervised_by"]; ok {
		if !agg.Loop {
			return fmt.Errorf("aggregate %s: @supervised_by belongs to a @loop aggregate: its instances are what the parent supervises", name)
		}
		if len(args) != 2 {
			return fmt.Errorf("aggregate %s: @supervised_by wants the parent aggregate and the state field holding its id, e.g. @supervised_by(Goal, goal_id)", name)
		}
		agg.SupervisedBy = &schema.Supervisor{Parent: args[0], Field: args[1]}
	}

	// where each declaration about versions is, by its place in its list:
	// they are checked once the block has said which versions there are
	var checks []func() error
	check := func(t token, f func(i int) error, i int) {
		checks = append(checks, func() error {
			if err := f(i); err != nil {
				return p.errf(t, "aggregate %s: %v", name, err)
			}
			return nil
		})
	}
	versioned := false
	if err := p.expect("{"); err != nil {
		return err
	}
	for !p.accept("}") {
		t := p.peek()
		switch t.text {
		case "state":
			p.next()
			pl, err := p.fieldBlock()
			if err != nil {
				return err
			}
			agg.State = pl
		case "look", "migrate":
			if !agg.Loop {
				return p.errf(t, "aggregate %s: %s belongs to a @loop aggregate", name, t.text)
			}
			p.next()
			versioned = true
			if t.text == "look" {
				vs, err := p.versions(t, "aggregate "+name+": look", "v")
				if err != nil {
					return err
				}
				agg.Looks = append(agg.Looks, vs[0])
				check(t, agg.CheckLook, len(agg.Looks)-1)
				continue
			}
			vs, err := p.versions(t, "aggregate "+name+": migrate", "from", "to")
			if err != nil {
				return err
			}
			agg.Migrations = append(agg.Migrations, schema.Migration{From: vs[0], To: vs[1]})
			check(t, agg.CheckMigration, len(agg.Migrations)-1)
		case "command":
			cmd, err := p.command()
			if err != nil {
				return err
			}
			agg.Commands = append(agg.Commands, cmd)
		case "event":
			evt, err := p.event()
			if err != nil {
				return err
			}
			// declared here, so folded here, emitted or not
			agg.Events = append(agg.Events, evt.Name)
		case "upload":
			up, err := p.upload()
			if err != nil {
				return err
			}
			agg.Uploads = append(agg.Uploads, up)
		case "deadline":
			if !agg.Loop {
				return p.errf(t, "aggregate %s: a deadline belongs to a @loop aggregate: its look is told when it expires", name)
			}
			dl, err := p.deadline(name)
			if err != nil {
				return err
			}
			agg.Deadlines = append(agg.Deadlines, dl)
			versioned = versioned || len(dl.In) > 0
			check(t, agg.CheckDeadline, len(agg.Deadlines)-1)
		case "agent":
			if !agg.Loop {
				return p.errf(t, "aggregate %s: an agent belongs to a @loop aggregate: its look asks it and is told the answer", name)
			}
			ag, err := p.agent(name)
			if err != nil {
				return err
			}
			for _, have := range agg.Agents {
				if have.Name == ag.Name {
					return p.errf(t, "aggregate %s: agent %s is declared twice", name, ag.Name)
				}
			}
			for _, have := range agg.Resources {
				if have.Name == ag.Name {
					return p.errf(t, "aggregate %s: agent %s clashes with resource %s", name, ag.Name, have.Name)
				}
			}
			agg.Agents = append(agg.Agents, ag)
			versioned = versioned || len(ag.In) > 0
			check(t, func(int) error { return agg.CheckIn("agent "+ag.Name, ag.In) }, 0)
		case "resource":
			if !agg.Loop {
				return p.errf(t, "aggregate %s: a resource belongs to a @loop aggregate", name)
			}
			res, err := p.resource(name)
			if err != nil {
				return err
			}
			for _, have := range agg.Resources {
				if have.Name == res.Name {
					return p.errf(t, "aggregate %s: resource %s is declared twice", name, res.Name)
				}
			}
			for _, have := range agg.Agents {
				if have.Name == res.Name {
					return p.errf(t, "aggregate %s: resource %s clashes with agent %s", name, res.Name, have.Name)
				}
			}
			agg.Resources = append(agg.Resources, res)
			versioned = versioned || len(res.In) > 0
			check(t, func(int) error { return agg.CheckIn("resource "+res.Name, res.In) }, 0)
		default:
			return p.errf(t, "unexpected %q in aggregate %s", t.text, name)
		}
	}
	if versioned && agg.Version == 0 {
		agg.Version = 1 // without @v the version is 1
	}
	for _, c := range checks {
		if err := c(); err != nil {
			return err
		}
	}
	if sup := agg.SupervisedBy; sup != nil {
		var field *schema.Payload
		if agg.State != nil {
			field = agg.State.Properties[sup.Field]
		}
		if field == nil {
			return fmt.Errorf("aggregate %s: @supervised_by reads the parent's id from %s, but the state has no field %s", name, sup.Field, sup.Field)
		}
		if field.Type != "string" || field.Format != "uuid" {
			return fmt.Errorf("aggregate %s: @supervised_by: %s is not a uuid; it holds the parent's id", name, sup.Field)
		}
	}
	for _, dl := range agg.Deadlines {
		var field *schema.Payload
		if agg.State != nil {
			field = agg.State.Properties[dl.Field]
		}
		if field == nil {
			return fmt.Errorf("aggregate %s: deadline %s holds while %s is one of its values, but the state has no field %s", name, dl.Name, dl.Field, dl.Field)
		}
		// a string, or a reference to an enum (a named type's values
		// are checked where the schema directory is whole)
		if !(field.Type == "string" && field.Format == "") && field.Ref == "" {
			return fmt.Errorf("aggregate %s: deadline %s: %s is not a string or an enum; a deadline holds on one", name, dl.Name, dl.Field)
		}
	}
	p.out.Aggregates = append(p.out.Aggregates, agg)
	return nil
}

// deadline parses `deadline <name> after <duration> while <field> in
// (<value>, ...)`; values are strings or bare enum values.
func (p *parser) deadline(agg string) (*schema.Deadline, error) {
	p.next() // deadline
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	if !p.accept("after") {
		return nil, p.errf(p.peek(), "aggregate %s: deadline %s: expected `after <duration>`, got %q", agg, name, p.peek().text)
	}
	after := p.next()
	if after.kind != tNumber {
		return nil, p.errf(after, "aggregate %s: deadline %s: after wants a duration (30s, 5m, 1h, 1d), got %q", agg, name, after.text)
	}
	dl := &schema.Deadline{Name: name, After: after.text}
	if _, err := dl.Duration(); err != nil {
		return nil, p.errf(after, "aggregate %s: %v", agg, err)
	}
	if !p.accept("while") {
		return nil, p.errf(p.peek(), "aggregate %s: deadline %s: expected `while <field> in (...)`, got %q", agg, name, p.peek().text)
	}
	if dl.Field, err = p.ident(); err != nil {
		return nil, err
	}
	if !p.accept("in") {
		return nil, p.errf(p.peek(), "aggregate %s: deadline %s: expected `in (...)`, got %q", agg, name, p.peek().text)
	}
	if err := p.expect("("); err != nil {
		return nil, err
	}
	for !p.accept(")") {
		v := p.next()
		if v.kind != tString && v.kind != tIdent {
			return nil, p.errf(v, "aggregate %s: deadline %s: a value is a string or an enum value, got %q", agg, name, v.text)
		}
		dl.Values = append(dl.Values, v.text)
		p.accept(",")
	}
	if len(dl.Values) == 0 {
		return nil, p.errf(p.peek(), "aggregate %s: deadline %s: name at least one value it holds while", agg, name)
	}
	if dl.In, err = p.in("aggregate " + agg + ": deadline " + name); err != nil {
		return nil, err
	}
	return dl, nil
}

// version reads the one version of a directive.
func (p *parser) version(at token, what, dir string, args []string) (int, error) {
	if t, ok := p.repeated[dir]; ok {
		return 0, p.errf(t, "%s: @%s is given twice", what, dir)
	}
	if len(args) != 1 {
		return 0, p.errf(at, "%s: @%s wants one version, e.g. @%s(2)", what, dir, dir)
	}
	v, err := schema.ParseVersion(args[0])
	if err != nil {
		return 0, p.errf(at, "%s: @%s: %v", what, dir, err)
	}
	return v, nil
}

// versions reads directives that must be exactly dirs, one version each, and
// answers the versions in that order: `look @v(1)`, `migrate @from(1) @to(2)`.
func (p *parser) versions(at token, what string, dirs ...string) ([]int, error) {
	have, err := p.directives()
	if err != nil {
		return nil, err
	}
	for d := range have {
		if !slices.Contains(dirs, d) {
			return nil, p.errf(at, "%s: unknown directive @%s (it takes @%s)", what, d, strings.Join(dirs, ", @"))
		}
	}
	out := make([]int, len(dirs))
	for i, d := range dirs {
		if out[i], err = p.version(at, what, d, have[d]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// in reads the optional `@in(1, 2)` after a loop's deadline, agent or
// resource: the versions it belongs to.
func (p *parser) in(what string) ([]int, error) {
	at := p.peek()
	dirs, err := p.directives()
	if err != nil {
		return nil, err
	}
	for d := range dirs {
		if d != "in" {
			return nil, p.errf(at, "%s: unknown directive @%s (it takes @in)", what, d)
		}
	}
	args, ok := dirs["in"]
	if !ok {
		return nil, nil
	}
	if t, twice := p.repeated["in"]; twice {
		return nil, p.errf(t, "%s: @in is given twice; name its versions in one, e.g. @in(1, 2)", what)
	}
	if len(args) == 0 {
		return nil, p.errf(at, "%s: @in wants the versions it belongs to, e.g. @in(2)", what)
	}
	var out []int
	for _, a := range args {
		v, err := schema.ParseVersion(a)
		if err != nil {
			return nil, p.errf(at, "%s: @in: %v", what, err)
		}
		out = append(out, v)
	}
	return out, nil
}

// agent parses `agent <name> { kind: "<kind>", deadline: <duration> }`:
// both are required, the comma optional.
func (p *parser) agent(agg string) (*schema.Agent, error) {
	at := p.next() // agent
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	ag := &schema.Agent{Name: name}
	if err := p.expect("{"); err != nil {
		return nil, err
	}
	for !p.accept("}") {
		t := p.peek()
		key, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.expect(":"); err != nil {
			return nil, err
		}
		v := p.next()
		switch key {
		case "kind":
			if v.kind != tString || v.text == "" {
				return nil, p.errf(v, "aggregate %s: agent %s: kind is the Mesh job kind, a string, got %q", agg, name, v.text)
			}
			ag.Kind = v.text
		case "deadline":
			if v.kind != tNumber {
				return nil, p.errf(v, "aggregate %s: agent %s: deadline wants a duration (30s, 5m, 1h, 1d), got %q", agg, name, v.text)
			}
			ag.Deadline = v.text
			if _, err := ag.Duration(); err != nil {
				return nil, p.errf(v, "aggregate %s: %v", agg, err)
			}
		default:
			return nil, p.errf(t, "aggregate %s: agent %s: unknown %q (an agent takes kind and deadline)", agg, name, key)
		}
		p.accept(",")
	}
	if ag.Kind == "" {
		return nil, p.errf(at, "aggregate %s: agent %s names no kind: say which Mesh job kind runs it", agg, name)
	}
	if ag.Deadline == "" {
		return nil, p.errf(at, "aggregate %s: agent %s has no deadline: say how long the loop waits for it", agg, name)
	}
	if ag.In, err = p.in("aggregate " + agg + ": agent " + name); err != nil {
		return nil, err
	}
	return ag, nil
}

func (p *parser) resource(agg string) (schema.Resource, error) {
	at := p.next() // resource
	if err := schema.CheckResourceService(p.out.Service); err != nil {
		return schema.Resource{}, p.errf(p.service, "%v", err)
	}
	name := p.next()
	r := schema.Resource{
		Name:         name.text,
		StartTimeout: schema.DefaultResourceStartTimeout,
		StopTimeout:  schema.DefaultResourceStopTimeout,
	}
	if name.kind != tIdent {
		return r, p.errf(name, "aggregate %s: resource name %q must match %s", agg, name.text, schema.ResourceNamePattern)
	}
	if err := schema.CheckResourceName(name.text); err != nil {
		return r, p.errf(name, "aggregate %s: %v", agg, err)
	}
	if err := p.expect("{"); err != nil {
		return r, err
	}
	seen := map[string]bool{}
	for !p.accept("}") {
		key := p.peek()
		if _, err := p.ident(); err != nil {
			return r, err
		}
		if seen[key.text] {
			return r, p.errf(key, "aggregate %s: resource %s: repeated key %q", agg, r.Name, key.text)
		}
		seen[key.text] = true
		if err := p.expect(":"); err != nil {
			return r, err
		}
		value := p.next()
		switch key.text {
		case "driver":
			if value.kind != tString || value.text == "" {
				return r, p.errf(value, "aggregate %s: resource %s: driver must be a non-empty string", agg, r.Name)
			}
			if err := schema.CheckResourceDriver(value.text); err != nil {
				return r, p.errf(value, "aggregate %s: resource %s: %v", agg, r.Name, err)
			}
			r.Driver = value.text
		case "start_timeout", "stop_timeout":
			if _, err := schema.ParseResourceTimeout(value.text); value.kind != tNumber || err != nil {
				return r, p.errf(value, "aggregate %s: resource %s: %s wants a positive duration (e.g. 30s, 5m, 1h, 1d), got %q", agg, r.Name, key.text, value.text)
			}
			if key.text == "start_timeout" {
				r.StartTimeout = value.text
			} else {
				r.StopTimeout = value.text
			}
		default:
			return r, p.errf(key, "aggregate %s: resource %s: unknown key %q", agg, r.Name, key.text)
		}
		p.accept(",")
	}
	if r.Driver == "" {
		return r, p.errf(at, "aggregate %s: resource %s requires a driver", agg, r.Name)
	}
	var err error
	if r.In, err = p.in("aggregate " + agg + ": resource " + r.Name); err != nil {
		return r, err
	}
	return r, nil
}

// keyDirective is the state fields an aggregate or record is also addressed
// by: @key(site, number).
func keyDirective(kind, name string, dirs map[string][]string) ([]string, error) {
	fields, ok := dirs["key"]
	if ok && len(fields) == 0 {
		return nil, fmt.Errorf("%s %s: @key wants at least one state field, e.g. @key(code)", kind, name)
	}
	return fields, nil
}

// record parses state-of-record declarations: like an aggregate but with
// no snapshot directive (the row is the source of truth).
func (p *parser) record() error {
	doc := p.next().doc
	name, err := p.ident()
	if err != nil {
		return err
	}
	t := p.peek()
	dirs, err := p.directives()
	if err != nil {
		return err
	}
	rec := &schema.Record{Name: name, Doc: doc, ReadAllow: p.allows}
	for d := range dirs {
		if d != "role" && d != "allow" && d != "key" {
			return p.errf(t, "record %s: unknown directive @%s (records take @key, @role; @loop belongs to aggregates only)", name, d)
		}
	}
	if args, ok := dirs["role"]; ok {
		if len(args) == 0 {
			return fmt.Errorf("record %s: @role wants at least one role name", name)
		}
		rec.ReadRoles = args
	}
	if rec.Key, err = keyDirective("record", name, dirs); err != nil {
		return err
	}
	if err := p.expect("{"); err != nil {
		return err
	}
	for !p.accept("}") {
		t := p.peek()
		switch t.text {
		case "state":
			p.next()
			pl, err := p.fieldBlock()
			if err != nil {
				return err
			}
			rec.State = pl
		case "command":
			cmd, err := p.command()
			if err != nil {
				return err
			}
			rec.Commands = append(rec.Commands, cmd)
		case "event":
			if _, err := p.event(); err != nil {
				return err
			}
		case "upload":
			up, err := p.upload()
			if err != nil {
				return err
			}
			rec.Uploads = append(rec.Uploads, up)
		case "resource":
			return p.errf(t, "record %s: a resource belongs to a @loop aggregate", name)
		default:
			return p.errf(t, "unexpected %q in record %s", t.text, name)
		}
	}
	p.out.Records = append(p.out.Records, rec)
	return nil
}

// upload parses a resumable-upload declaration; the hooks dispatch the
// enclosing aggregate/record's commands:
//
//	upload W9 {
//	  on started -> RequestW9
//	  on uploaded -> AttachW9
//	  max_bytes: 10485760
//	  media_types: ["application/pdf", "image/png"]
//	}
func (p *parser) upload() (*schema.Upload, error) {
	p.next()
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	up := &schema.Upload{Name: name}
	if err := p.expect("{"); err != nil {
		return nil, err
	}
	for !p.accept("}") {
		if at := p.peek(); at.kind == tIdent && (at.text == "max_bytes" || at.text == "media_types") {
			if err := p.uploadLimit(up); err != nil {
				return nil, err
			}
			continue
		}
		if err := p.expect("on"); err != nil {
			return nil, err
		}
		t := p.peek()
		hook, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.expect("->"); err != nil {
			return nil, err
		}
		cmd, err := p.ident()
		if err != nil {
			return nil, err
		}
		switch hook {
		case "started":
			up.OnStarted = cmd
		case "uploaded":
			up.OnUploaded = cmd
		default:
			return nil, p.errf(t, "upload %s: unknown hook %q (started, uploaded)", name, hook)
		}
	}
	return up, nil
}

// uploadLimit parses what an upload block says of the files it takes.
func (p *parser) uploadLimit(up *schema.Upload) error {
	at := p.next()
	if err := p.expect(":"); err != nil {
		return err
	}
	if at.text == "max_bytes" && up.MaxBytes != 0 || at.text == "media_types" && up.MediaTypes != nil {
		return p.errf(at, "upload %s: repeated key %q", up.Name, at.text)
	}
	if at.text == "media_types" {
		var err error
		up.MediaTypes, err = p.literals()
		return err
	}
	value := p.next()
	n, err := strconv.ParseInt(value.text, 10, 64)
	if value.kind != tNumber || err != nil || n < 1 {
		return p.errf(value, "upload %s: max_bytes wants a positive number of bytes, got %q", up.Name, value.text)
	}
	up.MaxBytes = n
	return nil
}

// command parses a command declaration. `@role(owner, ...)` gates the
// command at the GraphQL gateway: only callers holding one of the named
// roles in the target namespace may dispatch it.
func (p *parser) command() (*schema.Command, error) {
	doc := p.next().doc
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	cmd := &schema.Command{Name: name, Doc: doc}
	dirs, err := p.directives()
	if err != nil {
		return nil, err
	}
	for d := range dirs {
		if d != "role" && d != "allow" && d != "plan" && d != "v" {
			return nil, fmt.Errorf("command %s: unknown directive @%s (commands take @role, @allow, @plan, @v)", name, d)
		}
	}
	cmd.Allow = p.allows
	if args, ok := dirs["v"]; ok {
		v := 0
		if len(args) == 1 {
			v, _ = strconv.Atoi(args[0])
		}
		if v < 1 {
			return nil, fmt.Errorf("command %s: @v wants a positive version, got %q", name, strings.Join(args, ", "))
		}
		cmd.Version = v
	}
	if args, ok := dirs["plan"]; ok {
		if len(args) > 0 {
			return nil, fmt.Errorf("command %s: @plan takes no arguments", name)
		}
		cmd.Plan = true
	}
	if args, ok := dirs["role"]; ok {
		if len(args) == 0 {
			return nil, fmt.Errorf("command %s: @role wants at least one role name", name)
		}
		cmd.Roles = args
	}
	if p.peek().text == "{" {
		pl, err := p.fieldBlock()
		if err != nil {
			return nil, err
		}
		cmd.Payload = pl
	}
	if p.accept("->") {
		cmd.Emits, err = p.identList()
		if err != nil {
			return nil, err
		}
	}
	return cmd, nil
}

func (p *parser) event() (*schema.Event, error) {
	at := p.next()
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	dirs, err := p.directives()
	if err != nil {
		return nil, err
	}
	evt, err := p.declareEvent(at, name, "")
	if err != nil {
		return nil, err
	}
	// the declaration is the event's home, wherever it was first named
	evt.File = at.file
	if _, ok := dirs["publish"]; ok {
		evt.Publish = true
	}
	if _, ok := dirs["retired"]; ok {
		evt.Retired = true
	}
	if args, ok := dirs["alias"]; ok {
		evt.Aliases = args
	}
	if args, ok := dirs["v"]; ok && len(args) == 1 {
		v, err := strconv.Atoi(args[0])
		if err != nil || v < 1 {
			return nil, fmt.Errorf("event %s: @v wants a positive version, got %q", name, args[0])
		}
		evt.Version = v
	}
	if p.peek().text == "{" {
		pl, err := p.fieldBlock()
		if err != nil {
			return nil, err
		}
		evt.Payload = pl
	}
	return evt, nil
}

func (p *parser) consume() error {
	at := p.next()
	service, err := p.ident()
	if err != nil {
		return err
	}
	if err := p.expect("."); err != nil {
		return err
	}
	name, err := p.ident()
	if err != nil {
		return err
	}
	evt, err := p.declareEvent(at, name, service)
	if err != nil {
		return err
	}
	evt.Publish = true
	evt.File = at.file
	if p.peek().text == "{" {
		pl, err := p.fieldBlock()
		if err != nil {
			return err
		}
		evt.Payload = pl
	}
	return nil
}

// entity parses a read-model declaration. `@table` stores it in a typed
// per-entity table (real columns, SQL/BI-friendly) instead of the shared
// jsonb doc table.
// upcast declares payload migration for stored events — or stored
// commands (timers, batch items, plans) — written under older schema
// versions; each @from(n) names a hand-written hop n → n+1:
//
//	upcast OrderPlaced @from(1)
//	upcast OrderPlaced @from(2)     // or @from(1, 2)
//	upcast CancelOrder @from(1)     // a command: the same syntax
//
// An unqualified name is resolved once the whole schema is read
// (resolveUpcasts): a declared command takes it, anything else is an event.
func (p *parser) upcast() error {
	t := p.next()
	qualified := p.peekAt(1).text == "."
	name, err := p.eventRef()
	if err != nil {
		return err
	}
	dirs, err := p.directives()
	if err != nil {
		return err
	}
	for d := range dirs {
		if d != "from" {
			return p.errf(t, "upcast %s: unknown directive @%s (upcasts take @from)", name, d)
		}
	}
	args := dirs["from"]
	if len(args) == 0 {
		return p.errf(t, "upcast %s needs @from(version)", name)
	}
	var froms []int
	for _, a := range args {
		v, err := strconv.Atoi(a)
		if err != nil || v < 1 {
			return p.errf(t, "upcast %s: @from wants a positive version, got %q", name, a)
		}
		froms = append(froms, v)
	}
	if qualified {
		evt := p.events[name]
		evt.Upcasts = append(evt.Upcasts, froms...)
		return nil
	}
	p.upcasts = append(p.upcasts, pendingUpcast{tok: t, name: name, from: froms})
	return nil
}

type pendingUpcast struct {
	tok  token
	name string
	from []int
}

// resolveUpcasts gives each unqualified upcast to the command of its name,
// or else to the event (declaring it, as before, when nothing else does).
// A name that is both a command and an event is refused: which hop runs
// would be a guess.
func (p *parser) resolveUpcasts() error {
	commands := map[string]*schema.Command{}
	for _, a := range p.out.Aggregates {
		for _, c := range a.Commands {
			commands[c.Name] = c
		}
	}
	for _, r := range p.out.Records {
		for _, c := range r.Commands {
			commands[c.Name] = c
		}
	}
	for _, u := range p.upcasts {
		cmd := commands[u.name]
		if cmd == nil {
			evt := p.registerEvent(u.name)
			evt.Upcasts = append(evt.Upcasts, u.from...)
			continue
		}
		if _, ok := p.events[u.name]; ok {
			return p.errf(u.tok, "upcast %s: %s is both a command and an event — rename one", u.name, u.name)
		}
		cmd.Upcasts = append(cmd.Upcasts, u.from...)
	}
	return nil
}

func (p *parser) entity() error {
	at := p.next()
	doc := at.doc
	name, err := p.ident()
	if err != nil {
		return err
	}
	dirs, err := p.directives()
	if err != nil {
		return err
	}
	ent := &schema.Entity{Name: name, File: at.file, Doc: doc, ReadAllow: p.allows}
	for d := range dirs {
		if d != "table" && d != "role" && d != "allow" {
			return fmt.Errorf("entity %s: unknown directive @%s (entities take @table, @role)", name, d)
		}
	}
	if _, ok := dirs["table"]; ok {
		ent.Table = true
	}
	if args, ok := dirs["role"]; ok {
		if len(args) == 0 {
			return fmt.Errorf("entity %s: @role wants at least one role name", name)
		}
		ent.ReadRoles = args
	}
	pl, err := p.entityBlock(ent)
	if err != nil {
		return err
	}
	ent.State = pl
	p.out.Entities = append(p.out.Entities, ent)
	return nil
}

// series parses an append-only time-series declaration — observations,
// not decisions. @time names the timestamp field, @dim the dimension
// fields (identity + group axes, in order), @key optionally overrides
// row identity when the dims don't identify a row, @retain bounds how
// long rows live, @compress says when TimescaleDB compresses a chunk and
// @rollup which bucket units it keeps pre-aggregated:
//
//	series PricePoint @time(recorded_at) @dim(product_id, grade) {
//	  product_id:  uuid!
//	  grade:       string!
//	  recorded_at: timestamp!
//	  price_cents: int!
//	}
func (p *parser) series() error {
	at := p.next()
	name, err := p.ident()
	if err != nil {
		return err
	}
	dirs, err := p.directives()
	if err != nil {
		return err
	}
	sr := &schema.Series{Name: name, File: at.file}
	for d := range dirs {
		switch d {
		case "time", "dim", "key", "retain", "compress", "rollup":
		default:
			return fmt.Errorf("series %s: unknown directive @%s (series take @time, @dim, @key, @retain, @compress, @rollup)", name, d)
		}
	}
	if args, ok := dirs["compress"]; ok {
		if len(args) != 1 {
			return fmt.Errorf("series %s: @compress wants one age, e.g. @compress(7d)", name)
		}
		days, err := schema.ParseCompress(args[0])
		if err != nil {
			return fmt.Errorf("series %s: %w", name, err)
		}
		sr.CompressDays = days
	}
	if args, ok := dirs["rollup"]; ok {
		if len(args) == 0 {
			return fmt.Errorf("series %s: @rollup wants at least one unit, e.g. @rollup(day)", name)
		}
		sr.Rollups = args
	}
	if args, ok := dirs["retain"]; ok {
		if len(args) != 1 {
			return fmt.Errorf("series %s: @retain wants one duration, e.g. @retain(90d)", name)
		}
		days, err := schema.ParseRetain(args[0])
		if err != nil {
			return fmt.Errorf("series %s: %w", name, err)
		}
		sr.RetainDays = days
	}
	if args := dirs["time"]; len(args) == 1 {
		sr.Time = args[0]
	} else if len(args) > 1 {
		return fmt.Errorf("series %s: @time wants exactly one field", name)
	}
	sr.Dims = dirs["dim"]
	sr.Keys = dirs["key"]
	pl, err := p.fieldBlock()
	if err != nil {
		return err
	}
	sr.State = pl
	p.out.Series = append(p.out.Series, sr)
	return nil
}

// entityBlock is fieldBlock plus join declarations:
//
//	join recipient -> recipients.RecipientSummary via recipient_id
//	join forms -> [filings.FormList] via recipient_id
//
// `join` followed by `:` still parses as a field named join.
func (p *parser) entityBlock(ent *schema.Entity) (*schema.Payload, error) {
	if err := p.expect("{"); err != nil {
		return nil, err
	}
	out := &schema.Payload{Type: "object", Properties: map[string]*schema.Payload{}}
	for !p.accept("}") {
		if p.peek().text == "join" && p.peekAt(1).text != ":" {
			p.next()
			if err := p.join(ent); err != nil {
				return nil, err
			}
			continue
		}
		if p.peek().text == "index" && p.peekAt(1).text == "(" {
			p.next()
			if err := p.index(ent); err != nil {
				return nil, err
			}
			continue
		}
		if p.peek().text == "query" && p.peekAt(1).text == "(" {
			p.next()
			if err := p.query(ent); err != nil {
				return nil, err
			}
			continue
		}
		doc := p.peek().doc
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.expect(":"); err != nil {
			return nil, err
		}
		ft, err := p.fieldType()
		if err != nil {
			return nil, err
		}
		ft.Doc = doc
		if p.accept("!") {
			out.Required = append(out.Required, name)
		}
		dirs, err := p.directives()
		if err != nil {
			return nil, err
		}
		for d := range dirs {
			if d != "pii" && d != "secret" && d != "allow" && d != "server" {
				return nil, fmt.Errorf("field %s: unknown directive @%s (fields take @pii, @secret, @allow, @server)", name, d)
			}
		}
		ft.Allow = p.allows
		_, ft.Server = dirs["server"]
		if _, ok := dirs["pii"]; ok {
			ft.PII = true
		}
		if _, ok := dirs["secret"]; ok {
			// @secret rides the @pii machinery (sealed at rest, shreddable)
			// and additionally never reads back over the API.
			ft.PII = true
			ft.Secret = true
		}
		out.Properties[name] = ft
	}
	return out, nil
}

func (p *parser) join(ent *schema.Entity) error {
	t := p.peek()
	field, err := p.ident()
	if err != nil {
		return err
	}
	if err := p.expect("->"); err != nil {
		return err
	}
	j := &schema.Join{Field: field}
	j.List = p.accept("[")
	first, err := p.ident()
	if err != nil {
		return err
	}
	if p.accept(".") {
		j.Service = first
		if j.Entity, err = p.ident(); err != nil {
			return err
		}
	} else {
		j.Entity = first
	}
	if j.List {
		if err := p.expect("]"); err != nil {
			return err
		}
	}
	if err := p.expect("via"); err != nil {
		return err
	}
	if j.Via, err = p.ident(); err != nil {
		return err
	}
	for _, prev := range ent.Joins {
		if prev.Field == field {
			return p.errf(t, "entity %s declares join %s twice", ent.Name, field)
		}
	}
	ent.Joins = append(ent.Joins, j)
	return nil
}

// index parses a secondary-index declaration on a @table entity:
//
//	index (service, namespace, org_id, updated_at desc nulls last)
//
// Each column may carry `desc` (default ascending) and `nulls first` or
// `nulls last` (default the engine's). Columns may be the entity's own
// state fields or the meta columns service, namespace, id, updated_at —
// checked against the entity's actual fields in schema.Validate, not
// here, since the state block may be parsed before or after this line.
func (p *parser) index(ent *schema.Entity) error {
	t := p.peek()
	cols, err := p.indexColumns(ent, "index")
	if err != nil {
		return err
	}
	if len(cols) == 0 {
		return p.errf(t, "entity %s: index has no columns", ent.Name)
	}
	ent.Indexes = append(ent.Indexes, &schema.Index{Columns: cols})
	return nil
}

// indexColumns parses the parenthesized column list shared by `index` and
// `query` — the leading "(" is consumed here, each column optionally
// carrying `desc` and `nulls first|last`, exactly as index's doc comment
// describes. kind names the caller in error text ("index" or "query").
func (p *parser) indexColumns(ent *schema.Entity, kind string) ([]schema.IndexColumn, error) {
	p.next() // "("
	var cols []schema.IndexColumn
	for {
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		col := schema.IndexColumn{Name: name}
		if p.accept("desc") {
			col.Desc = true
		}
		if p.accept("nulls") {
			nt := p.peek()
			n, err := p.ident()
			if err != nil {
				return nil, err
			}
			if n != "first" && n != "last" {
				return nil, p.errf(nt, "entity %s: %s nulls wants first or last, got %q", ent.Name, kind, n)
			}
			col.Nulls = n
		}
		cols = append(cols, col)
		if p.accept(",") {
			continue
		}
		break
	}
	if err := p.expect(")"); err != nil {
		return nil, err
	}
	return cols, nil
}

// query parses a declared-query line on a @table entity — the index its
// filtered, ordered read needs, written as the query itself instead of as
// an index:
//
//	query (status, updated_at desc nulls last)
//
// Columns parse exactly like index's (optional desc, nulls first|last).
// All but the last column are the query's equality filters, named plain;
// the last is its order column, carrying whatever desc/nulls it declares.
// Every @table row is already scoped to one service and namespace (the
// table's primary key), so every list read filters on them first — `query`
// prepends `service, namespace` to the filters automatically (amended
// 2026-12-01), ahead of whatever the author names, instead of asking them
// to type it on every line. A trailing id column, in the order column's
// own direction, is appended automatically — the stable tie-breaker a
// hand-written index would also need for keyset pagination — so the
// desugared Index is the same one a hand-written `index (...)` line naming
// `service, namespace`, the declared columns, and `id` would produce.
// Restricted to @table like index; schema.Validate enforces both that and
// that every named column is real.
func (p *parser) query(ent *schema.Entity) error {
	t := p.peek()
	cols, err := p.indexColumns(ent, "query")
	if err != nil {
		return err
	}
	if len(cols) == 0 {
		return p.errf(t, "entity %s: query has no columns", ent.Name)
	}
	all := append([]schema.IndexColumn{{Name: "service"}, {Name: "namespace"}}, cols...)
	all = append(all, schema.IndexColumn{Name: "id", Desc: cols[len(cols)-1].Desc})
	ent.Indexes = append(ent.Indexes, &schema.Index{Columns: all, AutoPrefix: 2})
	return nil
}

// reactor parses a policy or a process. A process may carry a start
// position — `process settleOnPaid @from(origin) { ... }` — which says
// where a process that has never checkpointed begins: at the log's head
// (the default: only what happens after the deploy) or at the origin
// (replay everything, for a backfill). A process may also carry a
// durable retry policy — `process captureOnPaid @retry(20, 5s..5m)` —
// re-arming an exhausted reaction as a timer up to 20 more times,
// backing off between 5s and 5m, before it parks. A policy runs inside
// the producing transaction and has neither.
//
// `process notify @v(2)` gives its version, and `react @v(1) { ... }` inside
// it the reaction to the deliveries that began at another (ADR 0022).
func (p *parser) reactor(into *[]*schema.Reactor, kind string) error {
	p.next()
	name, err := p.ident()
	if err != nil {
		return err
	}
	t := p.peek()
	dirs, err := p.directives()
	if err != nil {
		return err
	}
	r := &schema.Reactor{Name: name}
	for d := range dirs {
		if d != "from" && d != "retry" && d != "v" {
			return p.errf(t, "%s %s: unknown directive @%s (a process takes @from, @retry, @v)", kind, name, d)
		}
	}
	if args, ok := dirs["v"]; ok {
		if kind != "process" {
			return p.errf(t, "%s %s cannot declare @v — a %s runs inside the producing transaction and leaves no unfinished work", kind, name, kind)
		}
		if r.Version, err = p.version(t, "process "+name, "v", args); err != nil {
			return err
		}
	}
	if args, ok := dirs["retry"]; ok {
		if kind != "process" {
			return p.errf(t, "%s %s cannot declare @retry — a %s runs inside the producing transaction and fails with it", kind, name, kind)
		}
		var max int
		var lo, hi string
		ok := len(args) == 2
		if ok {
			var err error
			max, err = strconv.Atoi(args[0])
			lo, hi, ok = strings.Cut(args[1], "..")
			ok = ok && err == nil
		}
		if !ok {
			return p.errf(t, "process %s: @retry wants attempts and a backoff range, e.g. @retry(20, 5s..5m)", name)
		}
		r.Retry = &schema.Retry{Max: max, Min: lo, MaxBackoff: hi}
		if _, _, err := r.Retry.Durations(); err != nil {
			return p.errf(t, "process %s: %v", name, err)
		}
	}
	if args, ok := dirs["from"]; ok {
		if kind != "process" {
			return p.errf(t, "%s %s cannot declare @from — a %s runs inside the producing transaction and has no start position", kind, name, kind)
		}
		if len(args) != 1 {
			return p.errf(t, "process %s: @from wants one start position — head or origin", name)
		}
		r.From = args[0]
	}
	if err := p.expect("{"); err != nil {
		return err
	}
	var reacts []token
	for !p.accept("}") {
		if t := p.peek(); t.text == "react" {
			if kind != "process" {
				return p.errf(t, "%s %s cannot declare react — only a process carries other versions", kind, name)
			}
			c, err := p.react(name)
			if err != nil {
				return err
			}
			r.Carried = append(r.Carried, c)
			reacts = append(reacts, t)
			continue
		}
		if err := p.reaction(kind, name, &r.Subscriptions, &r.Effects, &r.Idempotent); err != nil {
			return err
		}
	}
	if len(reacts) > 0 && r.Version == 0 {
		r.Version = 1 // without @v the version is 1
	}
	for i, t := range reacts {
		if err := r.CheckReact(i); err != nil {
			return p.errf(t, "process %s: %v", name, err)
		}
	}
	*into = append(*into, r)
	return nil
}

// react parses `react @v(1) { ... }`: what a process does with the deliveries
// that began at another version.
func (p *parser) react(process string) (*schema.Reaction, error) {
	t := p.next()
	vs, err := p.versions(t, "process "+process+": react", "v")
	if err != nil {
		return nil, err
	}
	c := &schema.Reaction{Version: vs[0]}
	if err := p.expect("{"); err != nil {
		return nil, err
	}
	for !p.accept("}") {
		if err := p.reaction("process", process, &c.Subscriptions, &c.Effects, &c.Idempotent); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// reaction parses one line of a policy, a process or a react block: an
// `on` or an `effect`.
func (p *parser) reaction(kind, name string, subs *[]*schema.Subscription, effects, idempotent *[]string) error {
	if p.peek().text == "effect" {
		t := p.next()
		if kind != "process" {
			return p.errf(t, "%s %s cannot declare effects — external calls belong in a process", kind, name)
		}
		effect, err := p.ident()
		if err != nil {
			return err
		}
		*effects = append(*effects, effect)
		dirs, err := p.directives()
		if err != nil {
			return err
		}
		for d, args := range dirs {
			if d != "idempotent" || len(args) > 0 {
				return p.errf(t, "effect %s: unknown directive @%s (effects take @idempotent)", effect, d)
			}
			*idempotent = append(*idempotent, effect)
		}
		return nil
	}
	if err := p.expect("on"); err != nil {
		return err
	}
	evt, err := p.eventRef()
	if err != nil {
		return err
	}
	sub := &schema.Subscription{Event: evt}
	if p.accept("->") {
		sub.Dispatches, err = p.identList()
		if err != nil {
			return err
		}
	}
	*subs = append(*subs, sub)
	return nil
}

// projection parses a read-model maintainer. `@fold` hands the fold to
// a stub; `key(field)` routes an event to the row named by that payload
// field instead of the event's aggregate id:
//
//	projection massPayoutProgress -> MassPayoutProgress @fold {
//	  on MassPayoutStarted
//	  on PaymentSettled key(mass_payout_id)
//	}
func (p *parser) projection() error {
	p.next()
	name, err := p.ident()
	if err != nil {
		return err
	}
	if err := p.expect("->"); err != nil {
		return err
	}
	entity, err := p.ident()
	if err != nil {
		return err
	}
	dirs, err := p.directives()
	if err != nil {
		return err
	}
	proj := &schema.Projection{Name: name, Entity: entity}
	for d := range dirs {
		if d != "fold" {
			return fmt.Errorf("projection %s: unknown directive @%s (projections take @fold)", name, d)
		}
	}
	if _, ok := dirs["fold"]; ok {
		proj.Fold = true
	}
	if err := p.expect("{"); err != nil {
		return err
	}
	for !p.accept("}") {
		if err := p.expect("on"); err != nil {
			return err
		}
		evt, err := p.eventRef()
		if err != nil {
			return err
		}
		shot := &schema.ProjectionShot{Event: evt}
		if p.accept("key") {
			if err := p.expect("("); err != nil {
				return err
			}
			if shot.Key, err = p.ident(); err != nil {
				return err
			}
			if err := p.expect(")"); err != nil {
				return err
			}
		}
		proj.Subscriptions = append(proj.Subscriptions, shot)
	}
	p.out.Projections = append(p.out.Projections, proj)
	return nil
}

func (p *parser) typeDecl() error {
	at := p.next()
	doc := at.doc
	name, err := p.ident()
	if err != nil {
		return err
	}
	pl, err := p.fieldBlock()
	if err != nil {
		return err
	}
	p.out.Types = append(p.out.Types, &schema.NamedType{Name: name, File: at.file, Doc: doc, Payload: pl})
	return nil
}

// enumBlock is one parsed `enum X { … }` or `enum X += { … }`, kept with
// its positions until every file is read and the blocks can be merged.
type enumBlock struct {
	name   string
	extend bool
	at     token   // the "enum" keyword
	values []token // one per value, for positions in errors
}

// enumDecl parses a closed value set, or an extension of one declared
// elsewhere:
//
//	enum TinStatus { unknown pending_match matched mismatched }
//	enum TinStatus += { disputed }
func (p *parser) enumDecl() error {
	t := p.next()
	name, err := p.ident()
	if err != nil {
		return err
	}
	b := &enumBlock{name: name, at: t, extend: p.accept("+=")}
	if err := p.expect("{"); err != nil {
		return err
	}
	for !p.accept("}") {
		vt := p.peek()
		if _, err := p.ident(); err != nil {
			return err
		}
		b.values = append(b.values, vt)
	}
	if len(b.values) == 0 {
		if b.extend {
			return p.errf(t, "enum %s += has no values", name)
		}
		return p.errf(t, "enum %s has no values", name)
	}
	p.enumBlocks = append(p.enumBlocks, b)
	return nil
}

// mergeEnums turns the parsed blocks into schema enums: each home block
// takes the values of its extensions after its own, in source order. A
// name clash between two homes, an extension without a home, and a value
// declared in two blocks are refused with the positions of both sides.
func (p *parser) mergeEnums() error {
	homes := map[string]*enumBlock{}
	for _, b := range p.enumBlocks {
		if b.extend {
			continue
		}
		if h, ok := homes[b.name]; ok {
			return p.errf(b.at, "enum %s is already declared at %s; extend it with `enum %s += { … }`",
				b.name, pos(h.at.file, h.at.line), b.name)
		}
		homes[b.name] = b
	}
	type where struct {
		block *enumBlock
		at    token
	}
	enums := map[string]*schema.Enum{}
	seen := map[string]map[string]where{}
	for _, b := range p.enumBlocks {
		if b.extend && homes[b.name] == nil {
			return p.errf(b.at, "enum %s += … extends an undeclared enum", b.name)
		}
	}
	// homes first, then extensions, each in source order
	ordered := make([]*enumBlock, 0, len(p.enumBlocks))
	for _, ext := range []bool{false, true} {
		for _, b := range p.enumBlocks {
			if b.extend == ext {
				ordered = append(ordered, b)
			}
		}
	}
	for _, b := range ordered {
		e := enums[b.name]
		if e == nil {
			e = &schema.Enum{Name: b.name, File: homes[b.name].at.file, Doc: homes[b.name].at.doc}
			enums[b.name] = e
			seen[b.name] = map[string]where{}
			p.out.Enums = append(p.out.Enums, e)
		}
		if b.extend {
			e.Extensions = append(e.Extensions, schema.EnumExtension{File: b.at.file, Start: len(e.Values)})
		}
		for _, vt := range b.values {
			// a repeat inside one block is left to Validate
			if prev, ok := seen[b.name][vt.text]; ok && prev.block != b {
				return p.errf(vt, "enum %s declares value %s twice: also at %s",
					b.name, vt.text, pos(prev.at.file, prev.at.line))
			}
			if _, ok := seen[b.name][vt.text]; !ok {
				seen[b.name][vt.text] = where{b, vt}
			}
			e.Values = append(e.Values, vt.text)
		}
	}
	return nil
}

// declareEvent binds a short name to an explicit owner. Unqualified references
// do not establish ownership. Unqualified upcasts resolve after declarations.
func (p *parser) declareEvent(at token, name, service string) (*schema.Event, error) {
	if evt := p.events[name]; evt != nil {
		previous := cmp.Or(evt.Service, p.out.Service)
		owner := cmp.Or(service, p.out.Service)
		if previous != owner {
			return nil, p.errf(at, "ambiguous event %s: %s.%s conflicts with %s.%s", name, owner, name, previous, name)
		}
	}
	evt := p.registerEvent(name)
	if service != "" {
		evt.Service = service
	}
	return evt, nil
}

func (p *parser) registerEvent(name string) *schema.Event {
	if evt := p.events[name]; evt != nil {
		return evt
	}
	evt := &schema.Event{Name: name, Version: 1}
	p.events[name] = evt
	p.out.Events = append(p.out.Events, evt)
	return evt
}

// eventRef parses Name or service.Name; the qualified form implicitly
// declares the foreign event if no consume block did.
func (p *parser) eventRef() (string, error) {
	at := p.peek()
	first, err := p.ident()
	if err != nil {
		return "", err
	}
	if !p.accept(".") {
		return first, nil
	}
	name, err := p.ident()
	if err != nil {
		return "", err
	}
	evt, err := p.declareEvent(at, name, first)
	if err != nil {
		return "", err
	}
	evt.Publish = true
	if evt.File == "" {
		evt.File = at.file
	}
	return name, nil
}

func (p *parser) identList() ([]string, error) {
	var out []string
	for {
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		out = append(out, name)
		if !p.accept(",") {
			return out, nil
		}
	}
}

func (p *parser) fieldBlock() (*schema.Payload, error) {
	if err := p.expect("{"); err != nil {
		return nil, err
	}
	out := &schema.Payload{Type: "object", Properties: map[string]*schema.Payload{}}
	for !p.accept("}") {
		doc := p.peek().doc
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.expect(":"); err != nil {
			return nil, err
		}
		ft, err := p.fieldType()
		if err != nil {
			return nil, err
		}
		ft.Doc = doc
		if p.accept("!") {
			out.Required = append(out.Required, name)
		}
		dirs, err := p.directives()
		if err != nil {
			return nil, err
		}
		for d := range dirs {
			if d != "pii" && d != "secret" && d != "allow" && d != "server" {
				return nil, fmt.Errorf("field %s: unknown directive @%s (fields take @pii, @secret, @allow, @server)", name, d)
			}
		}
		ft.Allow = p.allows
		_, ft.Server = dirs["server"]
		if _, ok := dirs["pii"]; ok {
			ft.PII = true
		}
		if _, ok := dirs["secret"]; ok {
			// @secret rides the @pii machinery (sealed at rest, shreddable)
			// and additionally never reads back over the API.
			ft.PII = true
			ft.Secret = true
		}
		out.Properties[name] = ft
	}
	return out, nil
}

func (p *parser) fieldType() (*schema.Payload, error) {
	var pl *schema.Payload
	t := p.peek()
	switch {
	case p.accept("["):
		items, err := p.fieldType()
		if err != nil {
			return nil, err
		}
		if err := p.expect("]"); err != nil {
			return nil, err
		}
		pl = &schema.Payload{Type: "array", Items: items}
	case t.text == "{":
		var err error
		pl, err = p.fieldBlock()
		if err != nil {
			return nil, err
		}
	case t.kind == tIdent:
		p.next()
		format := ""
		if p.accept("(") {
			f, err := p.ident()
			if err != nil {
				return nil, err
			}
			format = f
			if err := p.expect(")"); err != nil {
				return nil, err
			}
		}
		pl = fieldTypeNamed(t.text, format)
		if pl == nil {
			return nil, p.errf(t, "type %s takes no format argument", t.text)
		}
	default:
		return nil, p.errf(t, "expected a type, got %q", t.text)
	}
	if p.accept("?") {
		pl.Nullable = true
	}
	return pl, nil
}

func fieldTypeNamed(name, format string) *schema.Payload {
	switch name {
	case "string":
		return &schema.Payload{Type: "string", Format: format}
	case "int":
		return &schema.Payload{Type: "integer", Format: format}
	case "float":
		return &schema.Payload{Type: "number", Format: format}
	case "bool":
		return &schema.Payload{Type: "boolean", Format: format}
	case "uuid":
		return &schema.Payload{Type: "string", Format: "uuid"}
	case "timestamp":
		return &schema.Payload{Type: "string", Format: "date-time"}
	case "bytes":
		return &schema.Payload{Type: "string", Format: "byte"}
	case "file":
		return &schema.Payload{Type: "object", Format: "file"}
	case "any":
		return &schema.Payload{}
	case "json":
		return &schema.Payload{Format: "json"}
	case "map":
		return &schema.Payload{Type: "object"}
	default:
		if format != "" {
			return nil
		}
		return &schema.Payload{Ref: name}
	}
}
