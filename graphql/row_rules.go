package graphql

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/go-apis/loom"
)

// Rules that depend on the row. An operation's @allow rules, a Policy's
// Narrow and a field's @allow all come down to a loom.Where, resolved for
// the caller: a list has it in its statement, ahead of its filters, its
// order and its page; a read of one thing tests it on what was read; and a
// field that is shown on some rows only is marked on each.

// rowDecision is what deciding an operation left to hold its rows to.
type rowDecision struct {
	ctx context.Context
	src gate // whose rows: cli and typ
	d   Decision
	// where is what every row must satisfy: what the policy narrowed to,
	// and for a read of one thing the rules it was let in by.
	where []loom.Where
	// err is a Narrow that could not be done. It refuses the operation, so
	// a policy that ignores the error widens nothing.
	err error
}

// Narrow holds the operation to the rows that satisfy every condition, on
// top of the schema's rules and of any earlier Narrow: a policy can only
// take rows away with it. A list returns those rows alone, page by page; for
// one thing, or a command on it, the answer is known at once and is the
// error returned. A condition may ask for a related row (loom.Related), and
// compare with the caller's Attrs and Lists by name.
//
//	Policy: func(ctx context.Context, d loomgraphql.Decision) error {
//	    if d.Field == "orders" || d.Field == "order" {
//	        if err := d.Narrow(loom.Condition{Field: "region", Op: loom.OpIn, List: "regions"}); err != nil {
//	            return err
//	        }
//	    }
//	    return loomgraphql.DefaultPolicy(d)
//	}
//
// The conditions are tested on what is stored, or for a command on a thing
// that does not exist yet on its payload. An operation with no rows of an
// entity, record or aggregate behind it cannot be narrowed, and is refused.
func (d Decision) Narrow(conds ...loom.Condition) error { return d.NarrowAny(conds) }

// NarrowAny is Narrow to the rows that satisfy one of several lists of
// conditions. With no list at all, no row does.
func (d Decision) NarrowAny(ways ...[]loom.Condition) error {
	if d.rows == nil {
		return fmt.Errorf("graphql: %s %q was not decided by the gateway: there are no rows to narrow", d.Kind, d.Field)
	}
	err := d.narrow(ways)
	if err != nil && d.rows.err == nil {
		d.rows.err = err
	}
	return err
}

func (d Decision) narrow(ways [][]loom.Condition) error {
	src := d.rows.src
	if src.cli == nil {
		return fmt.Errorf("access denied: %s %q has no rows a policy can narrow", d.Kind, d.Field)
	}
	held := make(loom.Where, len(ways))
	for i, conds := range ways {
		if err := src.cli.CheckConditions(src.typ, conds); err != nil {
			return err
		}
		held[i] = d.Access.grants().Resolve(conds)
	}
	if !held.Possible(listNamespace(d.Namespace)) {
		return refusedRow(d)
	}
	if d.Probe {
		return nil
	}
	if !d.List {
		if ok, err := d.holds(held); err != nil {
			return err
		} else if !ok {
			return refusedRow(d)
		}
	}
	d.rows.where = append(d.rows.where, held)
	return nil
}

// refusedRow is what a caller is told of a thing that is not its to touch,
// and of one that is not there.
func refusedRow(d Decision) error {
	return fmt.Errorf("access denied: %s %q is not allowed for this caller", d.Kind, d.Field)
}

// holds tests the operation's one thing, as it is stored.
func (d Decision) holds(w loom.Where) (bool, error) {
	read := d.stored
	if read == nil {
		read = d.Target
	}
	if read == nil {
		return false, nil
	}
	doc, err := read()
	if doc == nil || err != nil {
		return false, err
	}
	if d.rows == nil || d.rows.src.cli == nil {
		return w.Match(doc)
	}
	ok, err := d.rows.src.cli.MatchRows(d.rows.ctx, d.rows.src.typ, []map[string]any{doc}, w)
	return err == nil && ok[0], err
}

// still tests a later read of the thing that was decided on. One that is
// gone is nobody's: the caller is told so, and nothing else.
func (r *rowDecision) still(ctx context.Context, doc map[string]any) error {
	if doc == nil || len(r.where) == 0 {
		return nil
	}
	ok, err := r.src.cli.MatchRows(ctx, r.src.typ, []map[string]any{doc}, r.where...)
	if err == nil && !ok[0] {
		err = denied(refusedRow(r.d))
	}
	return err
}

// listNamespace is a Decision's namespace as a Query has it: empty for all.
func listNamespace(ns string) string {
	if ns == AllNamespaces {
		return ""
	}
	return ns
}

// grants is what rules compare a caller by.
func (a Access) grants() loom.Grants { return loom.Grants{Attrs: a.Attrs, Lists: a.Lists} }

// unruled reports every-namespace access with no attribute model, which no
// @allow rule restricts.
func (a Access) unruled() bool { return a.All && a.Attrs == nil && a.Lists == nil }

// ways is what each rule that is for this caller asks of a row.
func (a Access) ways(rules []loom.Rule) loom.Where {
	var out loom.Where
	for _, r := range rules {
		if g := a.grants(); r.Holds(g) {
			out = append(out, r.Conditions(g))
		}
	}
	return out
}

// listRules is what a list's @allow rules narrow it to for this caller: the
// rows one of the rules that are for it holds on, just as a read of each by
// id would answer. Nothing when the operation has no rules, when a rule that
// asks nothing of the row lets the caller in, or when no rule is for the
// caller — then a Policy allowed the list on grounds of its own and answers
// for it.
func listRules(ctx context.Context, rules []loom.Rule) []loom.Where {
	a, has := AccessFrom(ctx)
	if len(rules) == 0 || !has || a.unruled() {
		return nil
	}
	ways := a.ways(rules)
	if len(ways) == 0 || ways.Always() {
		return nil
	}
	return []loom.Where{ways}
}

// --- fields shown on some rows ---

// shownKey is where a document keeps which of its row-ruled fields the
// caller is shown: no state field can be named this.
const shownKey = "@shown"

// fieldRows is the rows a field with these rules is shown on, for the
// caller on ctx; every is true when that is all of them.
func fieldRows(ctx context.Context, rules []loom.Rule) (rows loom.Where, every bool) {
	a, has := AccessFrom(ctx)
	if len(rules) == 0 || !has || a.unruled() {
		return nil, true
	}
	rows = a.ways(rules)
	return rows, rows.Always()
}

// rowFields is the fields a read was asked for that are shown on some of its
// rows, and what the read must fetch besides to know which.
type rowFields struct {
	src   gate
	rows  map[string]loom.Where
	needs []string
	extra []string
}

func (g gate) rowFields(ctx context.Context, asked []string) *rowFields {
	out := &rowFields{src: g, rows: map[string]loom.Where{}}
	for _, f := range asked {
		w, every := fieldRows(ctx, g.fields[f])
		if every || !w.Possible("") {
			continue
		}
		out.rows[f] = w
		for _, r := range g.fields[f] {
			for _, need := range r.Fields() {
				if need != "id" && need != "namespace" && !slices.Contains(out.needs, need) {
					out.needs = append(out.needs, need)
				}
			}
		}
	}
	return out
}

// fetch adds what is needed to a narrowed read's fields.
func (r *rowFields) fetch(fields []string) []string {
	if fields == nil {
		return nil
	}
	for _, f := range r.needs {
		if !slices.Contains(fields, f) {
			r.extra = append(r.extra, f)
		}
	}
	return append(slices.Clip(fields), r.extra...)
}

// mark says on each document which of the fields it shows, and takes back
// what was fetched only to know.
func (r *rowFields) mark(ctx context.Context, docs []map[string]any) error {
	if len(r.rows) == 0 || len(docs) == 0 {
		return nil
	}
	marks := make([]map[string]bool, len(docs))
	for i := range marks {
		marks[i] = map[string]bool{}
	}
	for f, w := range r.rows {
		shown, err := r.src.cli.MatchRows(ctx, r.src.typ, docs, w)
		if err != nil {
			return err
		}
		for i := range docs {
			marks[i][f] = shown[i]
		}
	}
	for i, doc := range docs {
		r.shown(doc, marks[i])
	}
	return nil
}

// shown is mark for one document whose fields have been tested.
func (r *rowFields) shown(doc map[string]any, marks map[string]bool) {
	doc[shownKey] = marks
	for _, f := range r.extra {
		delete(doc, f)
	}
}

// rowShown reports whether doc is one of the rows a field is shown on. A
// read that marked its documents has said; one that did not — a get, a join,
// a hand-written field — is asked here, with its siblings where there is a
// loader to gather them. Such a document must be the whole state, with its
// namespace and id.
func rowShown(ctx context.Context, field ruledField, w loom.Where, doc map[string]any) func() (bool, error) {
	if marks, ok := doc[shownKey].(map[string]bool); ok {
		if shown, ok := marks[field.name]; ok {
			return func() (bool, error) { return shown, nil }
		}
	}
	if blank(doc["namespace"]) || blank(doc["id"]) {
		return func() (bool, error) { return false, nil }
	}
	if l := loaderFrom(ctx); l != nil {
		return l.enqueueShown(ctx, field, w, doc)
	}
	return new(shownBatch).add(ctx, field, w, doc)
}

// ruledField is a state field of a service's type, in snake case.
type ruledField struct {
	cli       *loom.Client
	typ, name string
}

// shownBatch is documents to be asked together whether they show a field.
type shownBatch struct {
	once  sync.Once
	docs  []map[string]any
	shown []bool
	err   error
}

func (b *shownBatch) add(ctx context.Context, field ruledField, w loom.Where, doc map[string]any) func() (bool, error) {
	i := len(b.docs)
	b.docs = append(b.docs, doc)
	return func() (bool, error) {
		b.once.Do(func() { b.shown, b.err = field.cli.MatchRows(ctx, field.typ, b.docs, w) })
		if b.err != nil {
			return false, b.err
		}
		return b.shown[i], nil
	}
}

// enqueueShown is add on the open batch for the field. The caller is the
// same all through a loader's life, and so are the rows it is shown.
func (l *loader) enqueueShown(ctx context.Context, field ruledField, w loom.Where, doc map[string]any) func() (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.shown == nil {
		l.shown = map[ruledField]*shownBatch{}
	}
	b := l.shown[field]
	if b == nil {
		b = &shownBatch{}
		l.shown[field] = b
	}
	ask := b.add(ctx, field, w, doc)
	return func() (bool, error) {
		l.mu.Lock()
		if l.shown[field] == b {
			delete(l.shown, field)
		}
		l.mu.Unlock()
		return ask()
	}
}

// --- rules in words ---

// sayRule reads one rule aloud: "kind is admin and its status is open".
// It says what the schema says, by the names of the caller's attributes and
// lists and never by what they hold.
func sayRule(r loom.Rule) string {
	var parts []string
	for _, attr := range sortedNames(r.Caller) {
		parts = append(parts, attr+" is "+r.Caller[attr])
	}
	for _, attr := range sortedNames(r.CallerIn) {
		parts = append(parts, attr+" is one of "+strings.Join(r.CallerIn[attr], ", "))
	}
	for _, field := range sortedNames(r.Own) {
		parts = append(parts, "its "+field+" is the caller's "+r.Own[field])
	}
	for _, c := range r.Where {
		parts = append(parts, sayCondition(c))
	}
	return strings.Join(parts, " and ")
}

func sayCondition(c loom.Condition) string {
	if c.Related != nil {
		if c.Not {
			return "no " + c.Related.Entity + " is related to it"
		}
		return "a " + c.Related.Entity + " is related to it"
	}
	is, has := "is", "contains"
	if c.Not {
		is, has = "is not", "does not contain"
	}
	what := strings.Join(c.Values, " or ")
	switch {
	case c.Attr != "":
		what = "the caller's " + c.Attr
	case c.List != "":
		what = "one of the caller's " + c.List
	}
	switch c.Op {
	case loom.OpBlank:
		return "its " + c.Field + " " + is + " blank"
	case loom.OpContains:
		return "its " + c.Field + " " + has + " " + what
	}
	return "its " + c.Field + " " + is + " " + what
}

func sortedNames[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
