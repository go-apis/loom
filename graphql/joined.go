package graphql

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"

	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
)

// Joined fields in a subscription. What a join returns is no part of the row
// it hangs off, so a stream that compared its rows alone would not see it
// change. A subscription that selects one resolves it on every look, keeps
// what was selected of it with the row, where the comparison of payloads finds
// it, and answers with what it compared: a join resolved again for the payload
// could show a value that the next look takes for sent, or for new.

// joinedKey is where a document keeps its resolved joins: no state field can
// be named this.
const joinedKey = "@joined"

// joinedFields is the resolved joins of one document.
type joinedFields struct {
	values map[string]joinedValue
	// seen is what the selection takes from them, all that tells one read of
	// the row's joins from the next.
	seen any
}

type joinedValue struct {
	v   any
	err error
}

func (j *joinedFields) MarshalJSON() ([]byte, error) { return json.Marshal(j.seen) }

// joinPlan is the part of a selection that leads to joins, and all that is
// selected of what they return.
type joinPlan struct{ fields []joinStep }

type joinStep struct {
	name    string
	join    bool
	resolve gql.FieldResolveFn
	sub     *joinPlan // nil for a field without a selection of its own
}

// joins is the plan for a selection of obj's fields, nil when it has no join.
func (b *builder) joins(p gql.ResolveParams, obj *gql.Object) *joinPlan {
	sets := make([]*ast.SelectionSet, len(p.Info.FieldASTs))
	for i, f := range p.Info.FieldASTs {
		sets[i] = f.SelectionSet
	}
	return b.joinPlan(p, obj, sets, false)
}

func (b *builder) joinPlan(p gql.ResolveParams, obj *gql.Object, sets []*ast.SelectionSet, joined bool) *joinPlan {
	var names []string
	under := map[string][]*ast.SelectionSet{} // a field can be selected twice, under aliases
	var walk func(ss *ast.SelectionSet)
	walk = func(ss *ast.SelectionSet) {
		if ss == nil {
			return
		}
		for _, sel := range ss.Selections {
			switch f := sel.(type) {
			case *ast.Field:
				if f.Name == nil || !included(p, f.Directives) {
					continue
				}
				if !slices.Contains(names, f.Name.Value) {
					names = append(names, f.Name.Value)
				}
				under[f.Name.Value] = append(under[f.Name.Value], f.SelectionSet)
			case *ast.InlineFragment:
				if included(p, f.Directives) {
					walk(f.SelectionSet)
				}
			case *ast.FragmentSpread:
				if f.Name == nil || !included(p, f.Directives) {
					continue
				}
				if frag, ok := p.Info.Fragments[f.Name.Value]; ok {
					walk(frag.GetSelectionSet())
				}
			}
		}
	}
	for _, ss := range sets {
		walk(ss)
	}
	out := &joinPlan{}
	for _, name := range names {
		def := obj.Fields()[name]
		if def == nil || def.Resolve == nil { // __typename
			continue
		}
		step := joinStep{name: name, join: b.joinFields[[2]string{obj.Name(), name}], resolve: def.Resolve}
		if of, ok := gql.GetNamed(def.Type).(*gql.Object); ok {
			step.sub = b.joinPlan(p, of, under[name], joined || step.join)
		}
		// the row's own fields are compared with the row
		if joined || step.join || step.sub != nil {
			out.fields = append(out.fields, step)
		}
	}
	if len(out.fields) == 0 && !joined {
		return nil
	}
	return out
}

// included is what @skip and @include say of a selection.
func included(p gql.ResolveParams, directives []*ast.Directive) bool {
	for _, d := range directives {
		if d.Name == nil || (d.Name.Value != "skip" && d.Name.Value != "include") {
			continue
		}
		for _, arg := range d.Arguments {
			if arg.Name == nil || arg.Name.Value != "if" {
				continue
			}
			var is bool
			switch v := arg.Value.(type) {
			case *ast.BooleanValue:
				is = v.Value
			case *ast.Variable:
				is, _ = p.Info.VariableValues[v.Name.Value].(bool)
			}
			if is == (d.Name.Value == "skip") {
				return false
			}
		}
	}
	return true
}

// joinNode is one document on the way through a plan.
type joinNode struct {
	plan *joinPlan
	doc  map[string]any
	seen map[string]any
}

// read resolves the plan's joins afresh on each of docs, which are the
// caller's to write to. It goes level by level, so all rows share the reads
// of a declared join (loader). A join that fails is that field's error, as it
// is in a query.
func (pl *joinPlan) read(ctx context.Context, docs []map[string]any) error {
	if pl == nil || len(docs) == 0 {
		return nil
	}
	ctx = withLoader(ctx)
	level := make([]joinNode, len(docs))
	for i, doc := range docs {
		level[i] = joinNode{pl, doc, map[string]any{}}
	}
	for len(level) > 0 {
		var values []joinedValue
		for _, n := range level {
			delete(n.doc, joinedKey)
			for _, f := range n.plan.fields {
				values = append(values, called(func() (any, error) {
					return f.resolve(gql.ResolveParams{Source: n.doc, Context: ctx, Args: map[string]any{}})
				}))
			}
		}
		var next []joinNode
		for _, n := range level {
			kept := &joinedFields{values: map[string]joinedValue{}, seen: n.seen}
			for _, f := range n.plan.fields {
				got := values[0]
				values = values[1:]
				for {
					later, ok := got.v.(func() (any, error))
					if !ok || got.err != nil {
						break
					}
					got = called(later)
				}
				if f.join {
					got.v = ownDocs(got.v)
					kept.values[f.name] = got
				}
				switch {
				case got.err != nil:
					n.seen[f.name] = map[string]any{"@error": got.err.Error()}
				case f.sub != nil:
					n.seen[f.name] = f.sub.under(got.v, &next)
				default:
					raw, err := json.Marshal(got.v)
					if err != nil { // nor can the payload have it
						raw, _ = json.Marshal(map[string]any{"@error": err.Error()})
					}
					n.seen[f.name] = json.RawMessage(raw)
				}
			}
			n.doc[joinedKey] = kept
		}
		level = next
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return nil
}

// under adds the documents of a field's value to the next level, and answers
// the shape that what is seen of them is written into.
func (pl *joinPlan) under(v any, next *[]joinNode) any {
	switch v := v.(type) {
	case map[string]any:
		if v == nil {
			return nil
		}
		n := joinNode{pl, v, map[string]any{}}
		*next = append(*next, n)
		return n.seen
	case []any:
		if v == nil {
			return nil
		}
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = pl.under(item, next)
		}
		return out
	}
	return v != nil // no field of anything else resolves
}

func called(resolve func() (any, error)) (out joinedValue) {
	out.err = unpanicked(func() (err error) {
		out.v, err = resolve()
		return err
	})
	return out
}

// ownDocs is v with its documents and lists copied: a hand-written join may
// return what others read, and read writes to it.
func ownDocs(v any) any {
	switch v := v.(type) {
	case map[string]any:
		if v == nil {
			return v
		}
		out := make(map[string]any, len(v))
		for k, item := range v {
			out[k] = ownDocs(item)
		}
		return out
	case nil, json.RawMessage, []byte:
		return v
	}
	list := reflect.ValueOf(v)
	if list.Kind() != reflect.Slice || list.IsNil() {
		return v
	}
	if kind := list.Type().Elem().Kind(); kind != reflect.Map && kind != reflect.Interface {
		return v
	}
	out := make([]any, list.Len())
	for i := range out {
		out[i] = ownDocs(list.Index(i).Interface())
	}
	return out
}
