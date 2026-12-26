package graphql

import (
	"context"
	"strings"

	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/lexer"
	"github.com/graphql-go/graphql/language/source"
)

// Inspect names, not strings or comments. Ordinary queries (including
// __typename) use the original schema and do not probe the catalogue.
func asksForSchema(query string) bool {
	if !strings.Contains(query, "__schema") && !strings.Contains(query, "__type") {
		return false
	}
	next := lexer.Lex(source.NewSource(&source.Source{Body: []byte(query)}))
	for {
		token, err := next(0)
		if err != nil || token.Kind == lexer.EOF {
			return false // syntax errors go to the executor
		}
		if token.Kind == lexer.NAME && (token.Value == "__schema" || token.Value == "__type") {
			return true
		}
	}
}

// requestSchema builds a request-local view, never editing graphql-go's
// shared objects or caching one caller's decisions for another. NewSchema
// follows only the retained edges, so __schema.types and __type(name: ...)
// agree, including input types, aliases, fragments and recursive joins.
func (h *handler) requestSchema(ctx context.Context, query string) (gql.Schema, error) {
	if !h.filterIntrospection || !asksForSchema(query) {
		return h.schema, nil
	}
	v := schemaView{ctx: ctx, h: h, objects: make(map[*gql.Object]*gql.Object)}
	return gql.NewSchema(gql.SchemaConfig{
		Query:        v.root(h.schema.QueryType(), "query"),
		Mutation:     v.root(h.schema.MutationType(), "mutation"),
		Subscription: v.root(h.schema.SubscriptionType(), "subscription"),
	})
}

type schemaView struct {
	ctx     context.Context
	h       *handler
	objects map[*gql.Object]*gql.Object
}

func (v *schemaView) root(obj *gql.Object, kind string) *gql.Object {
	if obj == nil {
		return nil
	}
	fs := v.fields(obj, kind)
	if len(fs) == 0 {
		return nil
	}
	return gql.NewObject(gql.ObjectConfig{Name: obj.Name(), Description: obj.Description(), Fields: fs})
}

func (v *schemaView) output(t gql.Output) gql.Output {
	switch orig := t.(type) {
	case *gql.NonNull:
		return gql.NewNonNull(v.output(orig.OfType))
	case *gql.List:
		return gql.NewList(v.output(orig.OfType))
	case *gql.Object:
		if v.objects[orig] == nil {
			// Register the object before following a join back to itself.
			v.objects[orig] = gql.NewObject(gql.ObjectConfig{
				Name: orig.Name(), Description: orig.Description(), IsTypeOf: orig.IsTypeOf,
				Fields: gql.FieldsThunk(func() gql.Fields { return v.fields(orig, "") }),
			})
		}
		return v.objects[orig]
	default:
		return t // Loom's remaining outputs are immutable scalars and enums.
	}
}

func (v *schemaView) fields(orig *gql.Object, kind string) gql.Fields {
	visible := gql.Fields{}
	hidden := v.h.Hidden(v.ctx, orig.Name())
	for name, f := range orig.Fields() {
		if kind != "" {
			gate, ok := v.h.gates[kind+":"+name]
			if !ok || !gate.visible(v.ctx, name) {
				continue
			}
		} else if _, denied := hidden[name]; denied {
			continue
		}
		args := gql.FieldConfigArgument{}
		for _, arg := range f.Args {
			args[arg.Name()] = &gql.ArgumentConfig{Type: arg.Type, DefaultValue: arg.DefaultValue, Description: arg.Description()}
		}
		visible[name] = &gql.Field{
			Type: v.output(f.Type), Args: args, Resolve: f.Resolve, Subscribe: f.Subscribe,
			Description: f.Description, DeprecationReason: f.DeprecationReason,
		}
	}
	// graphql-go requires a nonempty configuration map but ignores nil
	// entries. Keep an empty Query (or fully hidden nested object) without
	// advertising a synthetic field or restoring a forbidden one.
	if len(visible) == 0 && (kind == "query" || kind == "") {
		visible["__typename"] = nil
	}
	return visible
}
