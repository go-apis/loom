package graphql

import (
	"context"
	"fmt"
	"strings"

	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/gateway"
)

// A field's @allow says which callers are shown it. A caller no rule
// holds for still reads the record: the field resolves to null, and the
// response says so in its errors, at the field's path and under the code
// FieldHidden — so a client can tell "hidden from you" from "not set",
// which a bare null cannot say.
//
// This is the one place the gateway answers in part. A Policy that
// forbids a field still denies the whole operation (Decision.Fields);
// a declared field rule is the schema saying this field is routinely
// not everyone's, and a page written once for every caller should still
// load for the ones it is not for.
//
// A rule may depend on the row (row_rules.go): the field is then shown on
// some rows of a page and hidden on the others.
//
// Hiding the value is not enough: a caller that may filter or order a
// list by a hidden field can read it back one comparison at a time. So
// a list is refused when it filters or orders by a field hidden from
// its caller. By one shown on some rows, it is filtered among those rows
// alone, and not ordered (queryFromArgs).

// FieldHidden is the `extensions.code` of the error a hidden field
// resolves with.
const FieldHidden = gateway.FieldHidden

// hiddenError is what a field hidden from its caller resolves with.
type hiddenError struct {
	typ, field string
	rules      []loom.Rule
}

func (e *hiddenError) Error() string {
	return fmt.Sprintf("hidden: %s.%s is shown when %s", e.typ, e.field, shownWhen(e.rules))
}

// Extensions puts the code on the GraphQL error (gqlerrors.ExtendedError).
func (e *hiddenError) Extensions() map[string]any {
	return map[string]any{"code": FieldHidden}
}

// shownWhen reads field rules aloud: "kind is admin, or kind is staff".
func shownWhen(rules []loom.Rule) string {
	said := make([]string, len(rules))
	for i, r := range rules {
		said[i] = sayRule(r)
	}
	return strings.Join(said, ", or ")
}

// fieldShown reports whether the caller on ctx is shown a field with
// these rules on any row. As with an operation's rules: an open mount shows
// everything, All access with no attribute model shows everything, and
// otherwise one rule must hold — so a scoped caller with no attributes
// is shown no ruled field.
func fieldShown(ctx context.Context, rules []loom.Rule) bool {
	rows, every := fieldRows(ctx, rules)
	return every || rows.Possible("")
}

// guarded is a field's resolver with its rules in front.
func guarded(f ruledField, field string, rules []loom.Rule, resolve gql.FieldResolveFn) gql.FieldResolveFn {
	if len(rules) == 0 {
		return resolve
	}
	hidden := &hiddenError{typ: f.typ, field: field, rules: rules}
	return func(p gql.ResolveParams) (any, error) {
		rows, every := fieldRows(p.Context, rules)
		if every {
			return resolve(p)
		}
		doc, _ := p.Source.(map[string]any)
		if doc == nil || !rows.Possible("") {
			return nil, hidden
		}
		shown := rowShown(p.Context, f, rows, doc)
		return func() (any, error) {
			if ok, err := shown(); err != nil {
				return nil, err
			} else if !ok {
				return nil, hidden
			}
			return resolve(p)
		}, nil
	}
}

// registerFieldRules gathers the registry's per-field rules by type.
func (b *builder) registerFieldRules(cli *loom.Client) {
	if b.fieldRules == nil {
		b.fieldRules = map[string]map[string][]loom.Rule{}
		b.fieldRows = map[string]*loom.Client{}
	}
	reg := cli.Registry()
	add := func(typ string, rules map[string][]loom.Rule) {
		if len(rules) > 0 {
			b.fieldRules[typ], b.fieldRows[typ] = rules, cli
		}
	}
	for _, a := range reg.Aggregates {
		add(a.Name, a.FieldAllow)
	}
	for _, r := range reg.Records {
		add(r.Name, r.FieldAllow)
	}
	for _, p := range reg.Projections {
		add(p.Entity, p.EntityFieldAllow)
	}
}

// orderShown is the error for a list that orders by a field hidden from its
// caller on any row, or nil: where a row is in the order tells what it has.
func orderShown(ctx context.Context, field string, fields map[string][]loom.Rule) error {
	if _, every := fieldRows(ctx, fields[field]); !every {
		return hiddenListField(field, fields, "order")
	}
	return nil
}

// filterShown is the rows a list may be filtered on by a field: none is an
// error, and nil is all. A row that hides the field is left out before the
// filter is tested, so whether it would match is not told either.
func filterShown(ctx context.Context, field string, fields map[string][]loom.Rule) ([]loom.Where, error) {
	rows, every := fieldRows(ctx, fields[field])
	switch {
	case every:
		return nil, nil
	case !rows.Possible(""):
		return nil, hiddenListField(field, fields, "filter")
	}
	return []loom.Where{rows}, nil
}

func hiddenListField(field string, fields map[string][]loom.Rule, doing string) error {
	return denied(fmt.Errorf("access denied: cannot %s by %s, which is hidden from this caller (it is shown when %s)", doing, field, shownWhen(fields[field])))
}

func (h *handler) Hidden(ctx context.Context, typ string) map[string]string {
	out := map[string]string{}
	for snake, rules := range h.fieldRules[typ] {
		if !fieldShown(ctx, rules) {
			out[camel(snake)] = shownWhen(rules)
		}
	}
	return out
}
