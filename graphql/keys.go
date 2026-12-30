package graphql

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/gateway"
)

// naturalKey is what a type declared with @key is addressed by besides its
// id: the input its reads and commands take as `key`.
type naturalKey struct {
	input *gql.InputObject
	// parts is each part's state field, by its name in the input
	parts map[string]string
}

// keyInputName is the input a type's natural key is given as.
func keyInputName(typ string) string { return typ + "NaturalKey" }

// takesKey reports a read whose `key` is a natural key: of what it answers,
// or for a declared read of what it starts at.
func takesKey(op *gateway.Operation) bool {
	key := argOf(op, "key")
	return key != nil && argOf(op, "id") != nil && strings.HasSuffix(key.Type.Name, keyInputName(""))
}

// naturalKeyOf builds a type's key input, nil for a type with no @key.
func (b *builder) naturalKeyOf(typ string, key []string, state any) (*naturalKey, error) {
	if len(key) == 0 {
		return nil, nil
	}
	if b.keys == nil {
		b.keys = map[string]*naturalKey{}
	}
	fields, err := structFields(reflect.TypeOf(state))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", typ, err)
	}
	cfg, parts := gql.InputObjectConfigFieldMap{}, map[string]string{}
	for _, part := range key {
		i := slices.IndexFunc(fields, func(f fieldInfo) bool { return f.snake == part })
		if i < 0 {
			return nil, fmt.Errorf("graphql: %s: @key(%s) is not a state field", typ, part)
		}
		in, _, err := b.inputType(fields[i].t)
		if err != nil {
			return nil, fmt.Errorf("%s.%s: %w", typ, part, err)
		}
		cfg[fields[i].camel] = &gql.InputObjectFieldConfig{Type: gql.NewNonNull(in), Description: b.docs[typ+"."+part]}
		parts[fields[i].camel] = part
	}
	if made := b.keys[typ]; made != nil {
		if !maps.Equal(made.parts, parts) {
			return nil, fmt.Errorf("graphql: two services declare type %s with different keys — rename one side", typ)
		}
		return made, nil
	}
	k := &naturalKey{parts: parts, input: gql.NewInputObject(gql.InputObjectConfig{Name: keyInputName(typ), Fields: cfg,
		Description: "The key a " + typ + " is addressed by in place of its id: every part, exactly as it is stored."})}
	b.keys[typ] = k
	return k, nil
}

// identityArgs is nsIDArgs for what a gate reads: with a key declared, one
// of id and key does.
func (g gate) identityArgs() gql.FieldConfigArgument {
	args := nsIDArgs()
	if g.key != nil {
		args["id"] = &gql.ArgumentConfig{Type: scalarUUID, Description: "The id. Give this, or key."}
		args["key"] = &gql.ArgumentConfig{Type: g.key.input, Description: "The key, in place of the id. Given both, they must name the same " + g.typ + "."}
	}
	return args
}

// byIdentity ends a description: what one thing of the gate is found by.
func (g gate) byIdentity() string {
	if g.key != nil {
		return "by id or key."
	}
	return "by id."
}

// address is which one thing a call names. What its key resolves to is not
// said before the call is authorized: until settle, a key that names nothing
// is a thing that is not there, which the row rules refuse as they refuse a
// row that is not the caller's.
type address struct {
	ctx context.Context
	g   gate
	ns  string
	// problem is a call that names nothing, whoever asks
	problem error
	id      uuid.UUID
	hasID   bool
	// key is the parts by state field, nil when the call gave none
	key  map[string]any
	find func() (uuid.UUID, error)
}

// addressed reads the identity out of a call's arguments, whose id is
// called idArg.
func (g gate) addressed(ctx context.Context, ns string, args map[string]any, idArg string) *address {
	a := &address{ctx: ctx, g: g, ns: ns}
	raw := args[idArg]
	if a.hasID = raw != nil || g.key == nil; a.hasID {
		var err error
		if a.id, err = uuid.Parse(fmt.Sprint(raw)); err != nil {
			a.problem = fmt.Errorf("bad id %q", fmt.Sprint(raw))
		}
	}
	if g.key == nil {
		return a
	}
	if given, ok := args["key"].(map[string]any); ok {
		a.key = map[string]any{}
		for name, v := range given {
			a.key[g.key.parts[name]] = v
		}
	}
	if !a.hasID && a.key == nil {
		a.problem = fmt.Errorf("which %s? give %s or key", g.typ, idArg)
	}
	a.find = sync.OnceValues(func() (uuid.UUID, error) { return g.cli.ResolveKey(ctx, g.typ, ns, a.key) })
	return a
}

// target is the stored doc of the thing named, for the rules and the policy:
// nil when there is none, or no telling which.
func (a *address) target(load stateLoader) (map[string]any, error) {
	if a.problem != nil {
		return nil, a.problem
	}
	id := a.id
	if !a.hasID {
		var err error
		var several *loom.AmbiguousKeyError
		if id, err = a.find(); errors.As(err, &several) {
			return nil, nil
		}
		if err != nil || id == uuid.Nil {
			return nil, err
		}
	}
	return load(a.ctx, a.ns, id)
}

// settle is the id the call is about, once it is authorized: uuid.Nil when
// nothing has the key. An id and a key that disagree are refused in the same
// words whether or not the key is another's.
func (a *address) settle() (uuid.UUID, error) {
	switch {
	case a.problem != nil:
		return uuid.Nil, a.problem
	case a.key == nil:
		return a.id, nil
	case !a.hasID:
		return a.find()
	}
	same, err := a.g.cli.HasKey(a.ctx, a.g.typ, a.ns, a.id, a.key)
	if err != nil {
		return uuid.Nil, err
	}
	if !same {
		return uuid.Nil, fmt.Errorf("the id and the key do not name the same %s", a.g.typ)
	}
	return a.id, nil
}

// payload is a command's input with the id its key stands for.
func (a *address) payload(args map[string]any) (map[string]any, error) {
	if a.g.key == nil {
		return args, nil
	}
	id, err := a.settle()
	if err != nil {
		return nil, err
	}
	if a.key != nil && id == uuid.Nil {
		return nil, fmt.Errorf("no %s has this key", a.g.typ)
	}
	out := withoutKey(a.g, args)
	out["aggregateId"] = id.String()
	return out, nil
}

// withoutKey is a command's input as the command itself has it.
func withoutKey(g gate, args map[string]any) map[string]any {
	if g.key == nil {
		return args
	}
	out := maps.Clone(args)
	delete(out, "key")
	return out
}

// commandTarget is commandTarget for the thing a command names. A payload
// speaks for a thing that does not exist yet, and a key only ever names one
// that does: given a key, nothing stands in for a row that is not there.
func (a *address) commandTarget(given map[string]any, load stateLoader) (target, stored func() (map[string]any, error)) {
	if a.key == nil && (a.problem == nil || a.g.key == nil) {
		return commandTarget(a.ctx, a.g.rules, a.ns, a.id, given, load)
	}
	stored = sync.OnceValues(func() (map[string]any, error) { return a.target(load) })
	return func() (map[string]any, error) {
		state, err := stored()
		if err != nil || state == nil {
			return nil, err
		}
		target, _ := commandTarget(a.ctx, a.g.rules, a.ns, a.id, given,
			func(context.Context, string, uuid.UUID) (map[string]any, error) { return state, nil })
		return target()
	}, stored
}

// namesOne reports whether a read's arguments name one thing, by id or key.
func namesOne(op *gateway.Operation, args map[string]any) bool {
	if _, byID := args["id"]; byID {
		return true
	}
	_, byKey := args["key"]
	return byKey && takesKey(op)
}
