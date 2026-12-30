package graphql

import (
	"context"
	"fmt"
	"maps"
	"sync"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
)

// gate is what the schema declares about who may run one generated
// operation: its @role names and its @allow rules.
type gate struct {
	roles []string
	rules []loom.Rule
	// fields is the per-field @allow rules of what a read returns, by
	// snake-case field: a list may not filter or order by a field
	// hidden from its caller (fields.go).
	fields map[string][]loom.Rule
	// cli and typ are whose rows the operation reads or writes: the rules
	// that depend on the row, and a Policy's Narrow, are about these. Nil
	// for an operation with none.
	cli *loom.Client
	typ string
	// key is the natural key the operation takes in place of an id, nil
	// when the type declares none (keys.go).
	key *naturalKey
}

// rootGate is a root field as a probe needs it: whether it is a query
// or a mutation, what the schema declares about who may run it, and
// whether it takes a namespace (a hand-written Field may not).
type rootGate struct {
	gate
	kind       string
	namespaced bool
	// also is the gates a caller passes besides this one: those of the
	// other commands an upload runs, or a declared read's own.
	also []gate
	// expires is a read whose cursors do (loom.ReadDef.Retain).
	expires bool
}

// stateLoader reads the stored state of the thing an operation touches
// as a doc map (json field names), or nil when there is none yet.
type stateLoader func(ctx context.Context, ns string, id uuid.UUID) (map[string]any, error)

// checkRules is DefaultPolicy's @allow step. An operation with rules is
// allowed when one of them holds: everything it asks of the caller, and
// everything it asks of the target. A list has no one target, so a rule
// holds for it when it could hold on some row of the namespace, and what it
// asks of the row narrows the rows instead (listRules); a probe has no
// target either, and is answered the same way.
//
// An open mount is not gated, as with roles. God access (All) with no
// attribute model keeps its meaning — everything; any Attrs or Lists map
// switches to strict rule checks. A scoped caller with no attributes meets no
// rule, so adding @allow to a schema fails closed until the Auth hook
// grants attributes.
func checkRules(d Decision) error {
	if len(d.Rules) == 0 || !d.HasAccess || d.Access.unruled() {
		return nil
	}
	held := d.Access.grants()
	var ways, asked loom.Where
	for _, r := range d.Rules {
		if !r.Holds(held) {
			continue
		}
		conds := r.Conditions(held)
		if !(loom.Where{conds}).Possible(listNamespace(d.Namespace)) {
			continue
		}
		if len(conds) == 0 || d.List || d.Probe {
			return nil
		}
		ways = append(ways, conds)
		if len(r.Own) > 0 {
			ok, err := d.owns(r)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
		}
		asked = append(asked, held.Resolve(r.Where))
	}
	if len(asked) == 0 {
		return refusedRow(d)
	}
	if !asked.Always() {
		ok, err := d.holds(asked)
		if err != nil {
			return err
		}
		if !ok {
			return refusedRow(d)
		}
	}
	if d.rows != nil {
		d.rows.where = append(d.rows.where, ways)
	}
	return nil
}

// owns reports whether the caller owns the target by the rule's Own pairs.
func (d Decision) owns(r loom.Rule) (bool, error) {
	if d.Target == nil {
		return false, nil
	}
	target, err := d.Target()
	if err != nil {
		return false, err
	}
	return loom.Where{loom.Rule{Own: r.Own}.Conditions(d.Access.grants())}.Match(target)
}

// commandTarget is what a command's rules compare (Decision.Target, and
// stored). The stored state is the authority — a payload cannot claim
// another's thing, or say of a thing what is not so — and the payload speaks
// only for a thing that does not exist yet. Own alone goes further: an Own
// field the state never set is as the payload gives it, and one the two
// disagree on is left out, so no rule owns it.
//
// given is the payload by snake names, as the schema and the rules
// write them.
func commandTarget(ctx context.Context, rules []loom.Rule, ns string, id uuid.UUID, given map[string]any, load stateLoader) (target, stored func() (map[string]any, error)) {
	stored = sync.OnceValues(func() (map[string]any, error) {
		state, err := load(ctx, ns, id)
		if err != nil || state != nil {
			return state, err
		}
		if given == nil {
			given = map[string]any{}
		}
		return toDoc(given, ns, id.String())
	})
	return func() (map[string]any, error) {
		state, err := stored()
		if err != nil {
			return nil, err
		}
		out := maps.Clone(state)
		for _, r := range rules {
			for field := range r.Own {
				stored, sent := state[field], given[field]
				switch {
				case blank(stored):
					out[field] = sent
				case !blank(sent) && fmt.Sprint(sent) != fmt.Sprint(stored):
					delete(out, field)
				}
			}
		}
		return out, nil
	}, stored
}

// docTarget is a read's target: the stored doc itself.
func docTarget(ctx context.Context, ns string, id uuid.UUID, load stateLoader) func() (map[string]any, error) {
	return func() (map[string]any, error) { return load(ctx, ns, id) }
}

// checked is a gate whose rules its rows can answer. A schema's rules were
// checked when it was compiled, but a related entity may be another
// service's, and a registry may be written by hand.
func (g gate) checked() (gate, error) {
	if err := g.cli.CheckRules(g.typ, g.rules); err != nil {
		return g, err
	}
	for _, f := range sortedNames(g.fields) {
		if err := g.cli.CheckRules(g.typ, g.fields[f]); err != nil {
			return g, fmt.Errorf("%s: %w", f, err)
		}
	}
	return g, nil
}

// blank reports a value no rule can own: absent, empty, or the zero id.
func blank(v any) bool {
	if v == nil {
		return true
	}
	s := fmt.Sprint(v)
	return s == "" || s == uuid.Nil.String()
}
