package graphql

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"

	"github.com/go-apis/loom"
)

// --- resolvers ---

// versioned is an aggregate's state with the stream version it was folded
// to, as one load returned them.
type versioned struct {
	state   any
	version int
}

// toDoc renders any state as the resolver source: a map keyed by the json
// (snake) field names, with row identity injected.
func toDoc(state any, ns string, id string) (map[string]any, error) {
	v, hasVersion := state.(versioned)
	if hasVersion {
		state = v.state
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	doc := map[string]any{}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	if ns != "" {
		doc["namespace"] = ns
	}
	if id != "" {
		doc["id"] = id
	}
	if hasVersion {
		doc[versionKey] = v.version
	}
	return doc, nil
}

func nsIDArgs() gql.FieldConfigArgument {
	return gql.FieldConfigArgument{
		"namespace": {Type: gql.NewNonNull(scalarNamespace)},
		"id":        {Type: gql.NewNonNull(scalarUUID)},
	}
}

// opKind names the operation a resolver runs under: query,
// mutation, or subscription.
func opKind(p gql.ResolveParams) string {
	if od, ok := p.Info.Operation.(*ast.OperationDefinition); ok && od.Operation != "" {
		return od.Operation
	}
	return "query"
}

// selectedFields flattens the resolver's requested selection set into
// dotted paths ("id", "orders.status"), fragments resolved — the
// Decision's view of everything the operation can reach. Depth is
// bounded by the handler's MaxDepth long before this walk runs.
func selectedFields(p gql.ResolveParams) []string {
	var out []string
	var walk func(ss *ast.SelectionSet, prefix string)
	walk = func(ss *ast.SelectionSet, prefix string) {
		if ss == nil {
			return
		}
		for _, sel := range ss.Selections {
			switch f := sel.(type) {
			case *ast.Field:
				if f.Name == nil {
					continue
				}
				path := f.Name.Value
				if prefix != "" {
					path = prefix + "." + path
				}
				out = append(out, path)
				walk(f.SelectionSet, path)
			case *ast.InlineFragment:
				walk(f.SelectionSet, prefix)
			case *ast.FragmentSpread:
				if f.Name == nil {
					continue
				}
				if frag, ok := p.Info.Fragments[f.Name.Value]; ok {
					walk(frag.GetSelectionSet(), prefix)
				}
			}
		}
	}
	for _, fa := range p.Info.FieldASTs {
		walk(fa.SelectionSet, "")
	}
	return out
}

// narrower turns listFields' asked names into the Query.Fields a list
// read of typeName can serve. A name that is not one of the type's own
// state fields is a join (declared or hand-written), whose resolver reads
// the source row as it likes — a declared join its Via field, a
// hand-written one anything — so the read keeps the whole row (nil). On a
// @table read, state fields with no column (@pii, @secret) are dropped:
// the row never carries them and they resolve null, as before the read
// was narrowed.
func (b *builder) narrower(typeName string, table *loom.TableDef) func([]string) []string {
	own := map[string]bool{}
	e, ok := b.types[typeName]
	if ok {
		for _, f := range e.fields {
			own[f] = true
		}
	}
	var columns map[string]bool
	if table != nil {
		columns = map[string]bool{}
		for _, c := range table.Columns {
			columns[c.Name] = true
		}
	}
	return func(asked []string) []string {
		var out []string
		for _, f := range asked {
			if !own[f] {
				if e != nil && e.version != "" && f == camelToSnake(e.version) {
					continue // rides every Row, like the meta fields
				}
				return nil
			}
			if columns != nil && !columns[f] {
				continue
			}
			out = append(out, f)
		}
		return out
	}
}

// metaFields are the row identity fields rowDocs fills outside Data —
// not state, so a selection naming only these asks for nothing listFields
// can narrow a read to.
var metaFields = map[string]bool{
	"id":         true,
	"namespace":  true,
	"updatedAt":  true,
	"cursor":     true,
	"__typename": true,
}

// listFields derives the asked state fields from a list field's own
// top-level selection — fragments resolved like selectedFields, but
// unlike selectedFields it does not descend into a nested object's
// selection: that field is asked for whole, so only its own name
// (converted to the snake field loom stores) is kept. Returns nil when
// nothing but meta fields were asked, so a caller keeps the whole-row
// default.
func listFields(p gql.ResolveParams) []string {
	var out []string
	seen := map[string]bool{}
	var walk func(ss *ast.SelectionSet)
	walk = func(ss *ast.SelectionSet) {
		if ss == nil {
			return
		}
		for _, sel := range ss.Selections {
			switch f := sel.(type) {
			case *ast.Field:
				if f.Name == nil || metaFields[f.Name.Value] {
					continue
				}
				snake := camelToSnake(f.Name.Value)
				if !seen[snake] {
					seen[snake] = true
					out = append(out, snake)
				}
			case *ast.InlineFragment:
				walk(f.SelectionSet)
			case *ast.FragmentSpread:
				if f.Name == nil {
					continue
				}
				if frag, ok := p.Info.Fragments[f.Name.Value]; ok {
					walk(frag.GetSelectionSet())
				}
			}
		}
	}
	for _, fa := range p.Info.FieldASTs {
		walk(fa.SelectionSet)
	}
	return out
}

// parseNsID authorizes a read of one doc and returns where it lives.
// load reads that doc for the gate's @allow rules, and only when one of
// them compares a field of it.
func parseNsID(p gql.ResolveParams, g gate, load stateLoader) (string, uuid.UUID, error) {
	ns, _ := p.Args["namespace"].(string)
	if ns == AllNamespaces {
		return "", uuid.Nil, fmt.Errorf(`"*" is for lists — fetching one doc needs its namespace`)
	}
	raw := fmt.Sprint(p.Args["id"])
	id, idErr := uuid.Parse(raw)
	d := Decision{Kind: opKind(p), Field: p.Info.FieldName, Namespace: ns, Args: p.Args, Fields: selectedFields(p), Roles: g.roles, Rules: g.rules}
	if len(g.rules) > 0 {
		d.Target = func() (map[string]any, error) {
			if idErr != nil {
				return nil, fmt.Errorf("bad id %q", raw)
			}
			return load(p.Context, ns, id)
		}
	}
	if err := decide(p.Context, d); err != nil {
		return "", uuid.Nil, err
	}
	if idErr != nil {
		return "", uuid.Nil, fmt.Errorf("bad id %q", raw)
	}
	return ns, id, nil
}

func aggregateGet(cli *loom.Client, agg *loom.AggregateDef, g gate, obj *gql.Object) *gql.Field {
	// Keep the unredacted rule target separate from the public read.
	return rootGet(obj, g, len(agg.StatePII)+len(agg.StateSecret) == 0, aggregateState(cli, agg.Name), func(ctx context.Context, ns string, id uuid.UUID) (any, error) {
		state, version, err := cli.Load(ctx, agg.Name, ns, id)
		if err != nil || version == 0 {
			return nil, err
		}
		return versioned{loom.RedactSecrets(state, agg.StateSecret), version}, nil
	})
}

type rootRead func(context.Context, string, uuid.UUID) (any, error)

func docGet(obj *gql.Object, g gate, plain bool, load rootRead) *gql.Field {
	stored := func(ctx context.Context, ns string, id uuid.UUID) (map[string]any, error) {
		state, err := load(ctx, ns, id)
		if err != nil || state == nil || reflect.ValueOf(state).IsNil() {
			return nil, err
		}
		return toDoc(state, ns, id.String())
	}
	return rootGet(obj, g, plain, stored, load)
}

func rootGet(obj *gql.Object, g gate, plain bool, stored stateLoader, load rootRead) *gql.Field {
	field := &gql.Field{Type: obj, Args: nsIDArgs()}
	eligible := plain && len(g.rules) == 0 && len(g.fields) == 0
	field.Resolve = func(p gql.ResolveParams) (any, error) {
		ns, id, err := parseNsID(p, g, stored)
		if err != nil {
			return nil, err
		}
		// Gate every alias separately, even on a hit. Hand custom joins a
		// fresh document, never a mutable map shared by sibling resolvers.
		var state any
		if l := loaderFrom(p.Context); l != nil && eligible && opKind(p) == "query" {
			state, err = l.readRoot(p.Context, rootKey{field, ns, id}, load)
		} else {
			state, err = load(p.Context, ns, id)
		}
		if err != nil || state == nil {
			return nil, err
		}
		if v := reflect.ValueOf(state); v.Kind() == reflect.Pointer && v.IsNil() {
			return nil, nil
		}
		return toDoc(state, ns, id.String())
	}
	return field
}

// aggregateState and recordState read what is stored for an @allow
// rule to compare: the doc of an aggregate that has events, or of a
// record that has a row, and nil for one that does not exist yet.
func aggregateState(cli *loom.Client, name string) stateLoader {
	return func(ctx context.Context, ns string, id uuid.UUID) (map[string]any, error) {
		state, version, err := cli.Load(ctx, name, ns, id)
		if err != nil || version == 0 {
			return nil, err
		}
		return toDoc(state, ns, id.String())
	}
}

func recordState(cli *loom.Client, name string) stateLoader {
	return func(ctx context.Context, ns string, id uuid.UUID) (map[string]any, error) {
		state, err := cli.Record(ctx, name, ns, id)
		if err != nil || state == nil || reflect.ValueOf(state).IsNil() {
			return nil, err
		}
		return toDoc(state, ns, id.String())
	}
}
