package graphql

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/jsondoc"
)

// Declared reads (`read` in the DSL, loom.ReadDef). The gateway does all that
// decides which rows a caller gets: the gate, rules and field rules of what
// the read starts at, then the read's own gate, the filters, the order and
// the page. The service's code is handed those rows with what is hidden from
// the caller taken out, and makes the outputs. What it reads besides is its
// own to answer for.

// readTypes is every type a declared read answers with, by Go type name: its
// optional fields are null when unset, and a page's rows carry a cursor.
type readTypes struct{ all, pages map[string]bool }

// readTypesOf walks the outputs before any type is built: one may also be
// part of a state, and is built once.
func readTypesOf(services []*loom.Client) (readTypes, error) {
	out := readTypes{all: map[string]bool{}, pages: map[string]bool{}}
	var walk func(t reflect.Type)
	walk = func(t reflect.Type) {
		for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice {
			t = t.Elem()
		}
		if t.Kind() != reflect.Struct || t == timeType || t == fileRefType || out.all[t.Name()] {
			return
		}
		out.all[t.Name()] = true
		for i := range t.NumField() {
			walk(t.Field(i).Type)
		}
	}
	for _, cli := range services {
		for _, def := range cli.Registry().Reads {
			if def.NewOutput == nil {
				return out, fmt.Errorf("graphql: read %s has no NewOutput", def.Name)
			}
			t := reflect.TypeOf(def.NewOutput()).Elem()
			walk(t)
			if def.Page {
				out.pages[t.Name()] = true
			}
		}
	}
	return out, nil
}

// optional reports a field of a nested type that is served nullable. Go's
// pointers say it, but not of a list: `[T]?` and `[T]!` are the same slice,
// and a nil one is stored as null, so there the schema's required list
// decides, as in nestedInput. In a type a read answers it decides for every
// field. A type without a TypeDef has only its pointers: its slices are
// required.
func (b *builder) optional(typ string, f fieldInfo) bool {
	required, fromSchema := b.typeRequired[typ]
	isList := f.t.Kind() == reflect.Slice && f.t.Elem().Kind() != reflect.Uint8
	return f.nullable || (isList || b.reads.all[typ]) && fromSchema && !required[f.snake]
}

// complete gives the lists and maps a read left nil, and its type requires,
// their empty value: Go makes no difference and GraphQL does.
func (b *builder) complete(t reflect.Type, v any) any {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Slice:
		list, _ := v.([]any)
		for i := range list {
			list[i] = b.complete(t.Elem(), list[i])
		}
	case reflect.Struct:
		doc, _ := v.(map[string]any)
		fields, err := structFields(t)
		if doc == nil || err != nil || t == timeType || t == fileRefType {
			return v
		}
		for _, f := range fields {
			switch {
			case doc[f.snake] != nil:
				doc[f.snake] = b.complete(f.t, doc[f.snake])
			case b.optional(t.Name(), f):
			case f.t.Kind() == reflect.Slice && f.t.Elem().Kind() == reflect.Uint8:
				doc[f.snake] = ""
			case f.t.Kind() == reflect.Slice:
				doc[f.snake] = []any{}
			case f.t.Kind() == reflect.Map:
				doc[f.snake] = map[string]any{}
			}
		}
	}
	return v
}

// --- where a read starts ---

// readStart is what a declared read starts at: the gate and the reader the
// generated reads of it have.
type readStart struct {
	gate gate
	from rowReader
	list func(ctx context.Context, q loom.Query) ([]loom.Row, error)
	// sealed is the state fields no read gives out, unread those a list
	// does not decrypt.
	sealed, unread []string
}

func (b *builder) readStart(cli *loom.Client, of string) (*readStart, error) {
	reg := cli.Registry()
	entities := func(ctx context.Context, q loom.Query) ([]loom.Row, error) { return cli.QueryEntities(ctx, of, q) }
	for _, a := range reg.Aggregates {
		if a.Name != of {
			continue
		}
		key, err := b.naturalKeyOf(of, a.Key, a.NewState())
		return &readStart{
			gate: gate{key: key, roles: a.ReadRoles, rules: a.ReadAllow, fields: a.FieldAllow, cli: cli, typ: of},
			from: aggregateReader(cli, a), list: entities, sealed: a.StateSecret, unread: a.StatePII,
		}, err
	}
	for _, r := range reg.Records {
		if r.Name != of {
			continue
		}
		key, err := b.naturalKeyOf(of, r.Key, r.NewState())
		return &readStart{
			gate: gate{key: key, roles: r.ReadRoles, rules: r.ReadAllow, fields: r.FieldAllow, cli: cli, typ: of},
			from: rowReader{secrets: r.StateSecret, load: func(ctx context.Context, ns string, id uuid.UUID) (any, error) {
				return cli.Record(ctx, of, ns, id)
			}},
			list:   func(ctx context.Context, q loom.Query) ([]loom.Row, error) { return cli.QueryRecords(ctx, of, q) },
			sealed: r.StateSecret, unread: r.StatePII,
		}, err
	}
	for _, p := range reg.Projections {
		if p.Entity != of {
			continue
		}
		return &readStart{
			gate: gate{roles: p.EntityReadRoles, rules: p.EntityReadAllow, fields: p.EntityFieldAllow, cli: cli, typ: of},
			from: rowReader{load: func(ctx context.Context, ns string, id uuid.UUID) (any, error) { return cli.Entity(ctx, of, ns, id) }},
			list: entities, unread: p.PII,
		}, nil
	}
	return nil, fmt.Errorf("%s is no aggregate, record or entity of the service", of)
}

// --- the root fields ---

// declaredRead is one read as the gateway serves it.
type declaredRead struct {
	b     *builder
	cli   *loom.Client
	def   *loom.ReadDef
	start *readStart
	// own is the read's own gate, which a caller passes besides its start's.
	own  gate
	args converter
}

// declaredReads mounts a service's reads, each under its name and aliases.
func (b *builder) declaredReads(cli *loom.Client) error {
	for _, def := range cli.Registry().Reads {
		if err := b.declaredRead(cli, def); err != nil {
			return fmt.Errorf("graphql: read %s: %w", def.Name, err)
		}
	}
	return nil
}

func (b *builder) declaredRead(cli *loom.Client, def *loom.ReadDef) error {
	start, err := b.readStart(cli, def.Of)
	if err != nil {
		return err
	}
	if start.gate, err = start.gate.checked(); err != nil {
		return err
	}
	r := &declaredRead{b: b, cli: cli, def: def, start: start}
	if r.own, err = (gate{roles: def.Roles, rules: def.Allow, cli: cli, typ: def.Of}).checked(); err != nil {
		return err
	}
	obj, err := b.nestedObject(reflect.TypeOf(def.NewOutput()).Elem())
	if err != nil {
		return err
	}
	field := gql.Field{Type: obj, Args: start.gate.identityArgs(), Resolve: r.one}
	if def.Page {
		field = gql.Field{Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(obj))), Args: r.pageArgs(), Resolve: r.page}
	}
	if err := r.addArgs(field.Args); err != nil {
		return err
	}
	for i, name := range append([]string{def.Name}, def.Aliases...) {
		f := field
		f.Description = def.Doc
		if i > 0 {
			f.Description = strings.TrimSpace("Another name of " + def.Name + ". " + def.Doc)
		}
		b.gated("query", start.gate, true, name)
		g := b.gates[name]
		g.expires = def.Retain > 0
		if r.gated() {
			g.also = []gate{r.own}
		}
		b.gates[name] = g
		if err := b.addQuery(name, &f); err != nil {
			return err
		}
	}
	return nil
}

func (r *declaredRead) gated() bool { return len(r.own.roles)+len(r.own.rules) > 0 }

// addArgs adds the arguments the schema declares to those loom gives a read.
func (r *declaredRead) addArgs(args gql.FieldConfigArgument) error {
	r.args = identity
	if r.def.NewArgs == nil {
		return nil
	}
	fields, err := structFields(reflect.TypeOf(r.def.NewArgs()))
	if err != nil {
		return err
	}
	convs := map[string]fieldConv{}
	for _, f := range fields {
		in, conv, err := r.b.inputType(f.t)
		if err != nil {
			return fmt.Errorf("%s: %w", f.snake, err)
		}
		if args[f.camel] != nil {
			return fmt.Errorf("argument %s is one loom gives it", f.snake)
		}
		if slices.Contains(r.def.Required, f.snake) {
			in = gql.NewNonNull(in)
		}
		args[f.camel] = &gql.ArgumentConfig{Type: in, Description: r.def.ArgDocs[f.snake]}
		convs[f.camel] = fieldConv{snake: f.snake, conv: conv}
	}
	r.args = func(v any) any {
		own := map[string]any{}
		for name, given := range v.(map[string]any) {
			if c, ok := convs[name]; ok {
				own[c.snake] = c.conv(given)
			}
		}
		return own
	}
	return nil
}

// typedArgs is the arguments the schema declares, as the read takes them.
func (r *declaredRead) typedArgs(given map[string]any) (any, error) {
	if r.def.NewArgs == nil {
		return nil, nil
	}
	raw, err := json.Marshal(r.args(given))
	if err != nil {
		return nil, err
	}
	out := r.def.NewArgs()
	if err := json.Unmarshal(raw, out); err != nil {
		return nil, fmt.Errorf("%s: bad arguments: %w", r.def.Name, err)
	}
	return out, nil
}

// decideOwn is the read's own gate, where it has one. Its rules, like the
// start's, are about the rows it starts at.
func (r *declaredRead) decideOwn(p gql.ResolveParams, target func() (map[string]any, error)) (*rowDecision, error) {
	if !r.gated() {
		return &rowDecision{}, nil
	}
	ns, _ := p.Args["namespace"].(string)
	return decideRows(p.Context, Decision{Kind: opKind(p), Field: p.Info.FieldName, Namespace: ns, Args: p.Args, Fields: selectedFields(p),
		Roles: r.own.roles, Rules: r.own.rules, List: r.def.Page, Target: target}, r.own)
}

// one answers a read of one row.
func (r *declaredRead) one(p gql.ResolveParams) (any, error) {
	// what is answered is what was decided on, read once
	var doc map[string]any
	done := false
	load := func(ctx context.Context, ns string, id uuid.UUID) (map[string]any, error) {
		if done || id == uuid.Nil {
			return doc, nil
		}
		var err error
		doc, err = r.start.from.target(ctx, ns, id)
		done = err == nil
		return doc, err
	}
	_, ns, id, err := parseNsID(p, r.start.gate, load)
	if err != nil {
		return nil, err
	}
	target := func() (map[string]any, error) { return load(p.Context, ns, id) }
	if _, err := r.decideOwn(p, target); err != nil {
		return nil, err
	}
	args, err := r.typedArgs(p.Args)
	if err != nil {
		return nil, err
	}
	if _, err := target(); err != nil {
		return nil, err
	}
	if doc == nil {
		return nil, r.missing()
	}
	row := loom.Row{ID: id.String(), Namespace: ns}
	row.Version, _ = doc[versionKey].(int)
	rows := []loom.Row{row}
	if err := r.blank(p.Context, rows, []map[string]any{doc}, r.start.sealed); err != nil {
		return nil, err
	}
	outs, err := r.cli.RunRead(p.Context, r.def, rows, args)
	if err != nil {
		return nil, err
	}
	if outs[0] == nil {
		return nil, r.missing()
	}
	return r.output(outs[0], row)
}

// missing is the answer for a row that is not there: null, or the error the
// schema asked for.
func (r *declaredRead) missing() error {
	if !r.def.MissingError {
		return nil
	}
	return &codedError{NotFound, fmt.Sprintf("%s: there is no such %s", r.def.Name, r.def.Of)}
}

// blank makes each row's Data of its stored doc, without what the caller is
// not to see.
func (r *declaredRead) blank(ctx context.Context, rows []loom.Row, docs []map[string]any, sealed []string) error {
	g := r.start.gate
	ruled := sortedNames(g.fields)
	if err := g.rowFields(ctx, ruled).mark(ctx, docs); err != nil {
		return err
	}
	var some []string // the fields not shown on every row
	for _, f := range ruled {
		if _, every := fieldRows(ctx, g.fields[f]); !every {
			some = append(some, f)
		}
	}
	for i, doc := range docs {
		doc = maps.Clone(doc)
		marks, _ := doc[shownKey].(map[string]bool)
		for _, f := range some {
			if !marks[f] {
				delete(doc, f)
				rows[i].Hidden = append(rows[i].Hidden, f)
			}
		}
		for _, f := range sealed {
			delete(doc, f)
		}
		delete(doc, shownKey)
		delete(doc, versionKey)
		var err error
		if rows[i].Data, err = json.Marshal(doc); err != nil {
			return err
		}
	}
	return nil
}

// output is an output as its type's fields resolve it. Joins on the type find
// the row it was made of by namespace and id, unless it has its own.
func (r *declaredRead) output(out any, row loom.Row) (map[string]any, error) {
	doc, err := toDoc(out, "", "")
	if err != nil {
		return nil, err
	}
	r.b.complete(reflect.TypeOf(out), doc)
	for k, v := range map[string]string{"namespace": row.Namespace, "id": row.ID} {
		if _, own := doc[k]; !own {
			doc[k] = v
		}
	}
	return doc, nil
}

// --- pages ---

func (r *declaredRead) pageArgs() gql.FieldConfigArgument {
	args := listArgs()
	args["anyOf"] = &gql.ArgumentConfig{Type: gql.NewList(gql.NewNonNull(readGroup)),
		Description: "Groups of conditions, of which a row must pass one whole, besides everything in `where`."}
	if r.def.MaxLimit > 0 {
		args["limit"].Description = fmt.Sprintf("The most rows in one page: %d when left out. More than %d is refused with %s.", r.pageSize(), r.def.MaxLimit, LimitExceeded)
	}
	if r.def.Retain > 0 {
		delete(args, "order")
		args["after"].Description = fmt.Sprintf("Page past a row: the `cursor` of the last row of the previous page of this same list (same filters). Rows older than %s are gone from it, and a cursor as old is refused with %s: its `restart` is the cursor to go on from.", sayWindow(r.def.Retain), CursorExpired)
	}
	return args
}

func sayWindow(d time.Duration) string {
	if days := d / (24 * time.Hour); d%(24*time.Hour) == 0 {
		if days == 1 {
			return "1 day"
		}
		return fmt.Sprintf("%d days", days)
	}
	return d.String()
}

// pageSize is a page's size when the caller names none.
func (r *declaredRead) pageSize() int { return min(100, r.def.MaxLimit) }

// page answers a read of many rows.
func (r *declaredRead) page(p gql.ResolveParams) (any, error) {
	// the start's gate, what it narrows to, and where, order and limit
	q, err := queryFromArgs(p, r.start.gate)
	if err != nil {
		return nil, err
	}
	own, err := r.decideOwn(p, nil)
	if err != nil {
		return nil, err
	}
	q.Where = append(append(q.Where, own.where...), listRules(p.Context, r.own.rules)...)
	if r.def.MaxLimit > 0 {
		if q.Limit > r.def.MaxLimit {
			return nil, &detailedError{codedError{LimitExceeded, fmt.Sprintf("%s: limit %d is over the most a page has, %d", r.def.Name, q.Limit, r.def.MaxLimit)},
				map[string]any{"max": r.def.MaxLimit}}
		}
		if q.Limit <= 0 {
			q.Limit = r.pageSize()
		}
	}
	if raw, given := p.Args["anyOf"].([]any); given {
		groups, err := r.groups(p.Context, raw)
		if err != nil {
			return nil, err
		}
		q.Where = append(q.Where, groups)
	}
	if after, _ := p.Args["after"].(string); after != "" {
		if q.After, err = decodeCursor(after); err != nil {
			return nil, err
		}
	}
	if r.def.Retain > 0 {
		if err := r.retained(&q, time.Now()); err != nil {
			return nil, err
		}
	}
	args, err := r.typedArgs(p.Args)
	if err != nil {
		return nil, err
	}
	rows, err := r.start.list(p.Context, q)
	if err != nil {
		return nil, err
	}
	docs, cursors := make([]map[string]any, len(rows)), make([]any, len(rows))
	for i, row := range rows {
		if c, err := row.Cursor(q.OrderBy); err == nil {
			cursors[i] = encodeCursor(c)
		}
		if docs[i], err = jsondoc.DecodeExact(row.Data); err != nil {
			return nil, err
		}
		docs[i]["id"], docs[i]["namespace"] = row.ID, row.Namespace
	}
	if err := r.blank(p.Context, rows, docs, slices.Concat(r.start.sealed, r.start.unread)); err != nil {
		return nil, err
	}
	outs, err := r.cli.RunRead(p.Context, r.def, rows, args)
	if err != nil {
		return nil, err
	}
	answer := make([]map[string]any, len(outs))
	for i, out := range outs {
		if answer[i], err = r.output(out, rows[i]); err != nil {
			return nil, err
		}
		answer[i]["cursor"] = cursors[i]
	}
	return answer, nil
}

// restartCursor is the place before the oldest row a retained page still has,
// whenever it is used.
var restartCursor = loom.Cursor{ID: uuid.Nil.String()}

// retained keeps a page to the rows of its window, oldest first. The window
// is a place to page from, so the page has its one keyset to go by.
func (r *declaredRead) retained(q *loom.Query, now time.Time) error {
	q.OrderBy, q.OrderNotNull = r.def.RetainField, true
	from := now.Add(-r.def.Retain).UTC()
	if q.After != nil && *q.After != restartCursor {
		at, err := time.Parse(time.RFC3339Nano, q.After.Value)
		if err != nil || q.After.Null {
			return fmt.Errorf("after: not a cursor of %s — pass a row's `cursor` as it was returned", r.def.Name)
		}
		if !at.Before(from) {
			return nil
		}
		return &detailedError{codedError{CursorExpired, fmt.Sprintf("after: this cursor is older than the %s %s keeps, and rows past it may be gone: go on from `restart`", sayWindow(r.def.Retain), r.def.Name)},
			map[string]any{"restart": encodeCursor(restartCursor), "retainedFrom": from.Format(time.RFC3339Nano)}}
	}
	q.After = &loom.Cursor{Value: from.Format(time.RFC3339Nano), ID: uuid.Nil.String()}
	return nil
}

// What an anyOf may come to: it is one statement's predicate.
const (
	maxReadGroups = 100
	maxReadValues = 1000
)

// groups is an anyOf as a predicate. A field shown on some rows only is
// compared on those alone, within its own group: another group may still let
// a row in that hides it.
func (r *declaredRead) groups(ctx context.Context, raw []any) (loom.Where, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("anyOf: no groups: leave it out to ask for every row")
	}
	var out loom.Where
	values := 0
	for i, g := range raw {
		group, _ := g.(map[string]any)
		all, _ := group["all"].([]any)
		if len(all) == 0 {
			return nil, fmt.Errorf("anyOf: group %d has no conditions", i+1)
		}
		ways := loom.Where{nil}
		var ruled []string
		for _, c := range all {
			given, _ := c.(map[string]any)
			cond := loom.Condition{Field: fmt.Sprint(given["field"]), Op: fmt.Sprint(given["op"])}
			cond.Not, _ = given["not"].(bool)
			list, _ := given["values"].([]any)
			for _, v := range list {
				cond.Values = append(cond.Values, fmt.Sprint(v))
			}
			if values += len(list); values > maxReadValues {
				return nil, fmt.Errorf("anyOf: more than %d values", maxReadValues)
			}
			// hidden is said before what kind of field it is
			shown, err := filterShown(ctx, cond.Field, r.start.gate.fields)
			if err != nil {
				return nil, err
			}
			if len(cond.Values) == 0 {
				return nil, fmt.Errorf("anyOf: %s is compared with no values", cond.Field)
			}
			if err := r.cli.CheckConditions(r.def.Of, []loom.Condition{cond}); err != nil {
				return nil, fmt.Errorf("anyOf: %s", strings.TrimPrefix(err.Error(), "loom: a rule compares "))
			}
			for w := range ways {
				ways[w] = append(ways[w], cond)
			}
			if len(shown) == 0 || slices.Contains(ruled, cond.Field) {
				continue
			}
			ruled = append(ruled, cond.Field)
			if ways = crossed(ways, shown[0]); len(ways) > maxReadGroups {
				break
			}
		}
		if out = append(out, ways...); len(out) > maxReadGroups {
			return nil, fmt.Errorf("anyOf: more than %d groups, a field's own rules counted", maxReadGroups)
		}
	}
	return out, nil
}

// crossed is the rows that satisfy both predicates.
func crossed(a, b loom.Where) loom.Where {
	out := make(loom.Where, 0, len(a)*len(b))
	for _, x := range a {
		for _, y := range b {
			out = append(out, slices.Concat(x, y))
		}
	}
	return out
}

var (
	readOp = gql.NewEnum(gql.EnumConfig{Name: "ReadOp", Description: "How a condition of `anyOf` compares.", Values: gql.EnumValueConfigMap{
		"EQ":  {Value: loom.OpEq, Description: "The field is the one value."},
		"IN":  {Value: loom.OpIn, Description: "The field is one of the values."},
		"HAS": {Value: loom.OpContains, Description: "The field is a list with one of the values in it, or text that contains one."},
	}})
	readCondition = gql.NewInputObject(gql.InputObjectConfig{Name: "ReadCondition", Description: "One comparison of a row.", Fields: gql.InputObjectConfigFieldMap{
		"field":  {Type: gql.NewNonNull(gql.String), Description: "The column, in snake case."},
		"op":     {Type: gql.NewNonNull(readOp)},
		"values": {Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(gql.String))), Description: "What it is compared with, as text."},
		"not":    {Type: gql.Boolean, Description: "The row must fail the comparison."},
	}})
	readGroup = gql.NewInputObject(gql.InputObjectConfig{Name: "ReadGroup", Description: "Conditions a row must all pass.", Fields: gql.InputObjectConfigFieldMap{
		"all": {Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(readCondition)))},
	}})
)
