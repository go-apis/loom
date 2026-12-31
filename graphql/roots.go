package graphql

import (
	"fmt"
	"slices"

	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
)

func (b *builder) addQuery(name string, f *gql.Field) error {
	if _, dup := b.queries[name]; dup {
		return fmt.Errorf("graphql: query %q defined by two services — rename one side", name)
	}
	b.queries[name] = f
	return nil
}

// scalarByName resolves a Field arg/return type name to its scalar.
func scalarByName(name string) (*gql.Scalar, bool) {
	switch name {
	case "String":
		return gql.String, true
	case "UUID":
		return scalarUUID, true
	case "Time":
		return scalarTime, true
	case "Long":
		return scalarLong, true
	case "Int":
		return gql.Int, true
	case "Float":
		return gql.Float, true
	case "Boolean":
		return gql.Boolean, true
	case "Map":
		return scalarMap, true
	case "JSON":
		return scalarJSON, true
	case "Namespace":
		return scalarNamespace, true
	}
	return nil, false
}

// typeRef reads a type as GraphQL writes it: "String!", "[Priority!]!".
func typeRef(text string) (ast.Type, error) {
	doc := parseQuery("query($a: " + text + ") { a }")
	if doc != nil && len(doc.Definitions) == 1 {
		if op, ok := doc.Definitions[0].(*ast.OperationDefinition); ok && len(op.VariableDefinitions) == 1 && op.VariableDefinitions[0].DefaultValue == nil {
			return op.VariableDefinitions[0].Type, nil
		}
	}
	return nil, fmt.Errorf("%q is not a type", text)
}

// argType is the input type a Field's argument is declared as, and what makes
// of a value of it the one Resolve is given.
func (b *builder) argType(text string) (gql.Input, converter, error) {
	ref, err := typeRef(text)
	if err != nil {
		return nil, nil, err
	}
	var typeOf func(ast.Type) (gql.Input, converter, error)
	typeOf = func(ref ast.Type) (gql.Input, converter, error) {
		switch ref := ref.(type) {
		case *ast.NonNull:
			of, conv, err := typeOf(ref.Type)
			if err != nil {
				return nil, nil, err
			}
			return gql.NewNonNull(of), conv, nil
		case *ast.List:
			of, conv, err := typeOf(ref.Type)
			if err != nil {
				return nil, nil, err
			}
			return gql.NewList(of), listConv(conv), nil
		case *ast.Named:
			name := ref.Name.Value
			if s, ok := scalarByName(name); ok {
				return s, identity, nil
			}
			if e, ok := b.enums[name]; ok {
				return e, identity, nil
			}
			if in, ok := b.inputConvs[name]; ok {
				return in.input, in.conv, nil
			}
			return nil, nil, fmt.Errorf("unknown type %s: it takes a scalar, an enum of a composed schema, or an input object of one (see Config.Inputs)", name)
		}
		return nil, nil, fmt.Errorf("%q is not a type", text)
	}
	return typeOf(ref)
}

// validInput refuses what the types of the arguments let through, in a list or
// an input object too: what is given for a Map and is no object, and an input
// object without an enum the schema requires. A field of schema type `any` is a
// Map that takes any value.
func (b *builder) validInput(t gql.Type, v any) error {
	switch t := t.(type) {
	case *gql.NonNull:
		return b.validInput(t.OfType, v)
	case *gql.List:
		items, _ := v.([]any)
		for _, item := range items {
			if err := b.validInput(t.OfType, item); err != nil {
				return err
			}
		}
	case *gql.InputObject:
		given, ok := v.(map[string]any)
		if !ok {
			return nil // left out
		}
		for _, name := range b.requiredEnums[t.Name()] {
			if given[name] == nil {
				return fmt.Errorf("in field %q: a %s is required", name, t.Fields()[name].Type)
			}
		}
		for name, f := range t.Fields() {
			if gql.GetNamed(f.Type) == gql.Named(scalarMap) && !slices.Contains(b.mapFields[t.Name()], name) {
				continue
			}
			if err := b.validInput(f.Type, given[name]); err != nil {
				return fmt.Errorf("in field %q: %w", name, err)
			}
		}
	case *gql.Scalar:
		if _, ok := v.(map[string]any); t == scalarMap && v != nil && !ok {
			return fmt.Errorf("a Map is an object, not %v", v)
		}
	}
	return nil
}

// rootField mounts one hand-written root field, wrapped in
// the same decide() gate as every generated field.
func (b *builder) rootField(f Field) error {
	var out gql.Output
	if t, ok := b.types[f.Returns]; ok {
		out = t.obj
	} else if s, ok := scalarByName(f.Returns); ok {
		out = s
	} else {
		return fmt.Errorf("graphql: field %s returns unknown type %s", f.Name, f.Returns)
	}
	if f.List {
		out = gql.NewList(gql.NewNonNull(out))
	}
	args, convs := gql.FieldConfigArgument{}, map[string]fieldConv{}
	for name, t := range f.Args {
		in, conv, err := b.argType(t)
		if err != nil {
			return fmt.Errorf("graphql: field %s: arg %s: %w", f.Name, name, err)
		}
		args[name] = &gql.ArgumentConfig{Type: in, Description: f.ArgDocs[name]}
		convs[name] = fieldConv{snake: name, conv: conv}
	}
	// the arguments as Resolve has them: an input object by the names the
	// schema writes
	conv := structConv(convs)
	given := func(p gql.ResolveParams) (map[string]any, error) {
		for name, v := range p.Args {
			if err := b.validInput(args[name].Type, v); err != nil {
				return nil, fmt.Errorf("argument %q has invalid value: %w", name, err)
			}
		}
		return conv(p.Args).(map[string]any), nil
	}
	for name := range f.ArgDocs {
		if _, ok := f.Args[name]; !ok {
			return fmt.Errorf("graphql: field %s: ArgDocs describes %s, which is no argument of it", f.Name, name)
		}
	}
	kind := "query"
	switch f.On {
	case "Query":
	case "Mutation":
		kind = "mutation"
	case "Subscription":
		return b.subscriptionField(f, out, args, given)
	default:
		return fmt.Errorf("graphql: field %s: On must be Query, Mutation or Subscription, got %q", f.Name, f.On)
	}
	if f.Subscribe != nil {
		return fmt.Errorf("graphql: field %s: Subscribe is for a Subscription, not a %s", f.Name, f.On)
	}
	name, resolve, roles := f.Name, f.Resolve, f.Roles
	if resolve == nil {
		return fmt.Errorf("graphql: field %s has no Resolve", name)
	}
	_, namespaced := f.Args["namespace"]
	b.gated(kind, gate{roles: roles}, namespaced, name)
	field := &gql.Field{
		Type:        out,
		Description: f.Doc,
		Args:        args,
		Resolve: func(p gql.ResolveParams) (any, error) {
			ns, _ := p.Args["namespace"].(string)
			if err := decide(p.Context, Decision{Kind: kind, Field: name, Namespace: ns, Args: p.Args, Fields: selectedFields(p), Roles: roles}); err != nil {
				return nil, err
			}
			in, err := given(p)
			if err != nil {
				return nil, err
			}
			return resolve(p.Context, in)
		},
	}
	if kind == "mutation" {
		if _, dup := b.muts[name]; dup {
			return fmt.Errorf("graphql: mutation %q already defined", name)
		}
		b.muts[name] = field
		return nil
	}
	return b.addQuery(name, field)
}

// subscriptionField mounts one hand-written subscription.
func (b *builder) subscriptionField(f Field, out gql.Output, args gql.FieldConfigArgument, given func(gql.ResolveParams) (map[string]any, error)) error {
	if f.Subscribe == nil || f.Resolve != nil {
		return fmt.Errorf("graphql: field %s: a Subscription needs Subscribe, and takes no Resolve", f.Name)
	}
	name, subscribe, roles := f.Name, f.Subscribe, f.Roles
	return b.addSub(name, gate{roles: roles}, &gql.Field{
		Type:        out,
		Description: f.Doc,
		Args:        args,
		Resolve:     payloadSource,
		Subscribe: func(p gql.ResolveParams) (any, error) {
			ns, _ := p.Args["namespace"].(string)
			if err := decide(p.Context, Decision{Kind: "subscription", Field: name, Namespace: ns, Args: p.Args, Fields: selectedFields(p), Roles: roles}); err != nil {
				return nil, err
			}
			in, err := given(p)
			if err != nil {
				return nil, err
			}
			return streamed(p.Context, func(emit func(any) error) error {
				return subscribe(p.Context, in, emit)
			}), nil
		},
	})
}
