package graphql

import (
	"fmt"
	"strings"

	gql "github.com/graphql-go/graphql"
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
	case "Namespace":
		return scalarNamespace, true
	}
	return nil, false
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
	args := gql.FieldConfigArgument{}
	for name, t := range f.Args {
		sc, ok := scalarByName(strings.TrimSuffix(t, "!"))
		if !ok {
			return fmt.Errorf("graphql: field %s: arg %s has unknown type %s", f.Name, name, t)
		}
		var at gql.Input = sc
		if strings.HasSuffix(t, "!") {
			at = gql.NewNonNull(sc)
		}
		args[name] = &gql.ArgumentConfig{Type: at, Description: f.ArgDocs[name]}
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
		return b.subscriptionField(f, out, args)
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
			return resolve(p.Context, p.Args)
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
func (b *builder) subscriptionField(f Field, out gql.Output, args gql.FieldConfigArgument) error {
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
			return streamed(p.Context, func(emit func(any) error) error {
				return subscribe(p.Context, p.Args, emit)
			}), nil
		},
	})
}
