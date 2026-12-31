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
	"github.com/go-apis/loom/internal/jsondoc"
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
	doc, err := jsondoc.DecodeExact(raw)
	if err != nil {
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
// was narrowed. What is left can be nothing, which is empty and not nil.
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
		out := []string{}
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

// childFields is the selections of one field under p's own, fragments
// included.
func childFields(p gql.ResolveParams, name string) []*ast.Field {
	var out []*ast.Field
	var walk func(ss *ast.SelectionSet)
	walk = func(ss *ast.SelectionSet) {
		if ss == nil {
			return
		}
		for _, sel := range ss.Selections {
			switch f := sel.(type) {
			case *ast.Field:
				if f.Name != nil && f.Name.Value == name {
					out = append(out, f)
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

// parseNsID authorizes a read of one doc and returns where it lives, and
// what a later read of it is held to: uuid.Nil when it was asked for by a key
// nothing has. load reads that doc for the rules and
// the policy, and only when one of them compares a field of it.
func parseNsID(p gql.ResolveParams, g gate, load stateLoader) (*rowDecision, string, uuid.UUID, error) {
	ns, _ := p.Args["namespace"].(string)
	if ns == AllNamespaces {
		return nil, "", uuid.Nil, fmt.Errorf(`"*" is for lists — fetching one doc needs its namespace`)
	}
	at := g.addressed(p.Context, ns, p.Args, "id")
	d := Decision{Kind: opKind(p), Field: p.Info.FieldName, Namespace: ns, Args: p.Args, Fields: selectedFields(p), Roles: g.roles, Rules: g.rules}
	d.Target = func() (map[string]any, error) { return at.target(load) }
	held, err := decideRows(p.Context, d, g)
	if err != nil {
		return nil, "", uuid.Nil, err
	}
	id, err := at.settle()
	if err != nil {
		return nil, "", uuid.Nil, err
	}
	return held, ns, id, nil
}

// rowReader reads one thing: its state, and which fields of it the gateway
// never gives out (@secret reads back as a fingerprint).
type rowReader struct {
	load    rootRead
	secrets []string
}

type rootRead func(context.Context, string, uuid.UUID) (any, error)

// read is the state, or nil for a thing that is not there.
func (r rowReader) read(ctx context.Context, ns string, id uuid.UUID) (any, error) {
	state, err := r.load(ctx, ns, id)
	if err != nil || state == nil {
		return nil, err
	}
	if v := reflect.ValueOf(state); v.Kind() == reflect.Pointer && v.IsNil() {
		return nil, nil
	}
	return state, nil
}

// public is what a caller is given of a state.
func (r rowReader) public(state any, ns string, id uuid.UUID) (map[string]any, error) {
	if state == nil {
		return nil, nil
	}
	if v, ok := state.(versioned); ok {
		return toDoc(versioned{loom.RedactSecrets(v.state, r.secrets), v.version}, ns, id.String())
	}
	return toDoc(loom.RedactSecrets(state, r.secrets), ns, id.String())
}

// stored is the state as rules compare it, secrets and all.
func (r rowReader) stored(state any, ns string, id uuid.UUID) (map[string]any, error) {
	if state == nil {
		return nil, nil
	}
	return toDoc(state, ns, id.String())
}

func (r rowReader) target(ctx context.Context, ns string, id uuid.UUID) (map[string]any, error) {
	state, err := r.read(ctx, ns, id)
	if err != nil {
		return nil, err
	}
	return r.stored(state, ns, id)
}

func aggregateReader(cli *loom.Client, agg *loom.AggregateDef) rowReader {
	return rowReader{secrets: agg.StateSecret, load: func(ctx context.Context, ns string, id uuid.UUID) (any, error) {
		state, version, err := cli.Load(ctx, agg.Name, ns, id)
		if err != nil || version == 0 {
			return nil, err
		}
		return versioned{state, version}, nil
	}}
}

// docGet is rootGet of a doc with nothing in it to redact.
func docGet(obj *gql.Object, g gate, plain bool, load rootRead) *gql.Field {
	return rootGet(obj, g, plain, rowReader{load: load})
}

// rootGet is the get of one thing. plain says none of its state is sealed:
// only that is kept for a request's other reads of it.
func rootGet(obj *gql.Object, g gate, plain bool, from rowReader) *gql.Field {
	field := &gql.Field{Type: obj, Args: g.identityArgs()}
	eligible := plain && len(g.rules) == 0 && len(g.fields) == 0
	field.Resolve = func(p gql.ResolveParams) (any, error) {
		// what is answered is what was decided on, read once
		var state any
		done := false
		read := func(ctx context.Context, ns string, id uuid.UUID) (err error) {
			if done {
				return nil
			}
			if l := loaderFrom(ctx); l != nil && eligible && opKind(p) == "query" {
				state, err = l.readRoot(ctx, rootKey{field, ns, id}, from.read)
			} else {
				state, err = from.read(ctx, ns, id)
			}
			done = err == nil
			return err
		}
		// Gate every alias separately, even on a hit. Hand custom joins a
		// fresh document, never a mutable map shared by sibling resolvers.
		_, ns, id, err := parseNsID(p, g, func(ctx context.Context, ns string, id uuid.UUID) (map[string]any, error) {
			if err := read(ctx, ns, id); err != nil {
				return nil, err
			}
			return from.stored(state, ns, id)
		})
		if err != nil {
			return nil, err
		}
		if id == uuid.Nil && p.Args["key"] != nil {
			return nil, nil
		}
		if err := read(p.Context, ns, id); err != nil || state == nil {
			return nil, err
		}
		return from.public(state, ns, id)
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
