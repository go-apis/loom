package graphql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/gateway"
	"github.com/go-apis/loom/internal/jsondoc"
)

// Mutation is what a deployment adds to one command's generated mutation:
// the trusted half of the write, and a typed result in the place of
// DispatchResult. The input, the authorization and the refusals stay the
// generated ones.
//
// The result is {Command}Result: `status`, `id`, `version` and `state` of the
// aggregate or record as this write left it, and what Returns names. `state`
// is a read: it answers to the type's own @role and @allow, and to the Policy
// as the query of one ("order", Kind "query"). A caller that may run the
// command and not read is answered null there, with an error coded
// FieldHidden beside it, and the write stands.
//
// status is "ok", "unchanged" when the handlers found nothing to do, and
// "duplicate" for a repeat under an idempotency key. The last two answer the
// state as it is.
type Mutation struct {
	// Command is the schema's name for it: "CreateOrder".
	Command string
	// Doc replaces the command's own as the field's description.
	Doc string
	// Prepare supplies what the caller may not: it fills in the command's
	// @server fields, and adds the commands that commit with it. It runs once
	// a request, after the caller is authorized and before any transaction,
	// so it may call out, and a conflict runs the handlers again but not
	// Prepare. A repeat of the request runs it again. An error refuses the
	// request, and nothing is written. The caller is AccessFrom(ctx).
	//
	// New requires it of a command with a required @server field.
	Prepare func(ctx context.Context, w *Write) error
	// Returns names the values Prepare may answer beside the state (see
	// Write.Return): name → type, a scalar, an enum or a composed type, or a
	// list of one. They are nullable, so a type here takes no "!" at its end.
	// A @plan command, which answers a plan, takes none.
	Returns map[string]string
}

// Write is one mutation as Prepare completes it.
type Write struct {
	// Command is the caller's input, a pointer to the generated command. What
	// it addresses is settled: the caller was authorized for that.
	Command loom.Command
	// IdempotencyKey is the caller's (Idempotency-Key, or an agent's `key`),
	// "" when there is none. Prepare may set one of its own, so that a create
	// the caller repeats without a key runs once.
	IdempotencyKey string

	also     []loom.Command
	returns  map[string]any
	declared map[string]string
	unknown  []string
}

// Also adds commands of the same service to the write. They run after the
// caller's command, in this order, and all of them commit or none does: a
// conflict in any runs every handler again. They are the server's own, and
// answer to no @role or @allow.
func (w *Write) Also(cmds ...loom.Command) { w.also = append(w.also, cmds...) }

// Return answers a value under a name of Mutation.Returns, in the shape
// Field.Resolve has it. It is told to this caller, once: it is not part of
// the command, so nothing stores it, and a write that changed nothing (a
// repeat above all) answers null in its place.
func (w *Write) Return(name string, v any) {
	if _, ok := w.declared[name]; !ok {
		w.unknown = append(w.unknown, name)
		return
	}
	w.returns[name] = v
}

// commandDef is what a command's mutation needs of its definition.
type commandDef struct {
	name     string
	newCmd   func() loom.Command
	required []string
	server   []string
	plan     bool
}

// stateSource is how the type a command writes to is read.
type stateSource struct {
	typ       string
	obj       *gql.Object
	gate      gate
	from      rowReader
	versioned bool // the reader takes the state with its version
}

func (b *builder) declareMutations(ms []Mutation) error {
	b.mutations = map[string]*Mutation{}
	for i := range ms {
		m := &ms[i]
		if b.mutations[m.Command] != nil {
			return fmt.Errorf("graphql: Mutations names %s twice", m.Command)
		}
		b.mutations[m.Command] = m
	}
	return nil
}

func (b *builder) mutation(cli *loom.Client, def commandDef, g gate, stored stateLoader, read stateSource) error {
	name, plan := def.name, def.plan
	field := lowerFirst(name)
	if _, dup := b.muts[field]; dup {
		return fmt.Errorf("graphql: mutation %q defined by two services — rename one side", field)
	}
	own := b.mutations[name]
	delete(b.mutations, name)
	if own == nil || own.Prepare == nil {
		for _, f := range def.server {
			if slices.Contains(def.required, f) {
				return fmt.Errorf("graphql: %s.%s is @server and required, and nothing supplies it: name %s in Config.Mutations with a Prepare", name, f, name)
			}
		}
	}
	input, conv, err := b.commandInput(name, def.newCmd(), def.required, g, def.server...)
	if err != nil {
		return err
	}
	b.gated("mutation", g, true, field)
	result, description := dispatchResult, b.docs[name]
	if own != nil && own.Doc != "" {
		description = own.Doc
	}
	if own != nil && !plan {
		if result, err = b.commandResult(own, read); err != nil {
			return err
		}
	}
	if plan {
		if own != nil && len(own.Returns) > 0 {
			return fmt.Errorf("graphql: %s is a @plan command: it answers a plan, and has no Returns", name)
		}
		if b.planned == nil {
			b.planned = map[string]plannedOp{}
		}
		b.planned[name] = plannedOp{cli: cli, field: field, gate: g, stored: stored}
		result = planObject
		description = strings.TrimSpace(description + "\n\nThis does not run: it answers a plan of what the command would do. Run it with runPlan and the plan's id.")
	}
	b.muts[field] = &gql.Field{
		Description: description,
		Type:        gql.NewNonNull(result),
		Args:        gql.FieldConfigArgument{"input": {Type: gql.NewNonNull(input)}},
		Resolve: func(p gql.ResolveParams) (any, error) {
			args, _ := p.Args["input"].(map[string]any)
			ns, _ := args["namespace"].(string)
			d := Decision{Kind: "mutation", Field: field, Namespace: ns, Args: args, Roles: g.roles, Rules: g.rules}
			if plan {
				d.Stage = StagePlan
			}
			// the payload by snake names, as the rules write them
			given := map[string]any{}
			if raw, err := json.Marshal(conv(withoutKey(g, args))); err == nil {
				given, _ = jsondoc.DecodeExact(raw)
			}
			at := g.addressed(p.Context, ns, args, "aggregateId")
			d.Target, d.stored = at.commandTarget(given, stored)
			if _, err := decideRows(p.Context, d, g); err != nil {
				return nil, err
			}
			if err := b.validInput(input, args); err != nil {
				return nil, fmt.Errorf("argument \"input\" has invalid value: %w", err)
			}
			payload, err := at.payload(args)
			if err != nil {
				return nil, err
			}
			raw, err := json.Marshal(conv(payload))
			if err != nil {
				return nil, err
			}
			cmd := def.newCmd()
			if err := json.Unmarshal(raw, cmd); err != nil {
				return nil, err
			}
			w := &Write{Command: cmd, IdempotencyKey: gateway.IdempotencyKey(p.Context)}
			if own != nil {
				if err := own.prepare(p.Context, def, w); err != nil {
					return nil, err
				}
			}
			if plan {
				if len(w.also) > 0 {
					return nil, fmt.Errorf("%s answers a plan of one command: Prepare may not add others", name)
				}
				held, err := cli.Plan(p.Context, cmd, 0)
				if err != nil {
					return nil, err
				}
				return planDoc(held, b.consumedBy(cli))
			}
			if own == nil {
				ctx, replayed := keyed(p.Context)
				if err := cli.Dispatch(ctx, cmd); err != nil {
					return nil, err
				}
				return dispatched(replayed), nil
			}
			ctx, replayed := loom.WithIdempotencyKey(p.Context, w.IdempotencyKey)
			left, err := cli.DispatchResults(ctx, append([]loom.Command{cmd}, w.also...)...)
			if err != nil {
				return nil, err
			}
			answer := &commandAnswer{status: "unchanged", left: left[0]}
			if replayed() {
				answer.status = "duplicate"
			} else if slices.ContainsFunc(left, func(r loom.CommandResult) bool { return r.Changed }) {
				answer.status, answer.returns = "ok", w.returns
			}
			return answer, nil
		},
	}
	return nil
}

// prepare completes w, and refuses one that is not what the caller was
// authorized for or not whole.
func (m *Mutation) prepare(ctx context.Context, def commandDef, w *Write) error {
	if m.Prepare == nil {
		return nil
	}
	cmd := w.Command
	ns, id := cmd.CommandTarget()
	w.declared, w.returns = m.Returns, map[string]any{}
	if err := m.Prepare(ctx, w); err != nil {
		return err
	}
	if w.Command != cmd {
		return fmt.Errorf("%s: Prepare put another command in its place: change the one it is given", def.name)
	}
	if toNS, to := cmd.CommandTarget(); toNS != ns || to != id {
		return fmt.Errorf("%s: Prepare changed what the command addresses, which the caller was authorized for", def.name)
	}
	if len(w.unknown) > 0 {
		return fmt.Errorf("%s: Prepare returns %s, which Returns does not name", def.name, strings.Join(w.unknown, ", "))
	}
	if slices.Contains(w.also, nil) {
		return fmt.Errorf("%s: Prepare added a nil command", def.name)
	}
	for _, f := range def.server {
		if slices.Contains(def.required, f) && unset(cmd, f) {
			return fmt.Errorf("%s.%s is @server and required, and Prepare left it empty", def.name, f)
		}
	}
	return nil
}

// unset reports whether a command's field, by its json name, was never given.
// A number or a boolean cannot say: its zero is a value.
func unset(cmd loom.Command, name string) bool {
	v := reflect.ValueOf(cmd).Elem()
	for i := 0; i < v.NumField(); i++ {
		if tag, _, _ := strings.Cut(v.Type().Field(i).Tag.Get("json"), ","); tag != name {
			continue
		}
		switch f := v.Field(i); f.Kind() {
		case reflect.Bool, reflect.Int, reflect.Int32, reflect.Int64, reflect.Float32, reflect.Float64:
			return false
		default:
			return f.IsZero()
		}
	}
	return false
}

// commandAnswer is the source of a {Command}Result.
type commandAnswer struct {
	status  string
	left    loom.CommandResult
	returns map[string]any
}

// withheldState is the state left out of a command's answer: the command ran,
// and its caller may not read what it wrote.
type withheldState struct{ err error }

func (e *withheldState) Error() string { return "hidden: state: " + e.err.Error() }
func (e *withheldState) Unwrap() error { return e.err }
func (e *withheldState) Extensions() map[string]any {
	return map[string]any{"code": FieldHidden}
}

func (b *builder) commandResult(m *Mutation, read stateSource) (*gql.Object, error) {
	name := m.Command + "Result"
	if b.types[name] != nil {
		return nil, fmt.Errorf("graphql: %s answers type %s, which a composed service declares — rename one side", m.Command, name)
	}
	of := func(get func(*commandAnswer) any) gql.FieldResolveFn {
		return func(p gql.ResolveParams) (any, error) { return get(p.Source.(*commandAnswer)), nil }
	}
	fields := gql.Fields{
		"status": {Type: gql.NewNonNull(gql.String), Resolve: of(func(a *commandAnswer) any { return a.status }),
			Description: "ok, unchanged when there was nothing to do, or duplicate for a repeat that did not run."},
		"id": {Type: gql.NewNonNull(scalarUUID), Resolve: of(func(a *commandAnswer) any { return a.left.ID.String() })},
		"version": {Type: scalarLong, Description: "The version the write left the " + read.typ + " at.", Resolve: of(func(a *commandAnswer) any {
			if a.left.Version == 0 {
				return nil
			}
			return a.left.Version
		})},
		"state": {Type: read.obj, Description: "The " + read.typ + " as the write left it, to a caller that may read it.",
			Resolve: func(p gql.ResolveParams) (any, error) { return read.answer(p, p.Source.(*commandAnswer).left) }},
	}
	for _, as := range slices.Sorted(maps.Keys(m.Returns)) {
		if fields[as] != nil {
			return nil, fmt.Errorf("graphql: %s: Returns names %s, which every result has", m.Command, as)
		}
		out, err := b.returnType(m.Returns[as])
		if err != nil {
			return nil, fmt.Errorf("graphql: %s: Returns: %s: %w", m.Command, as, err)
		}
		fields[as] = &gql.Field{Type: out, Description: "Answered once, by the write itself, and kept nowhere.",
			Resolve: of(func(a *commandAnswer) any { return a.returns[as] })}
	}
	return gql.NewObject(gql.ObjectConfig{Name: name, Fields: fields, Description: "What " + m.Command + " did."}), nil
}

// answer is the state in a command's answer. It is the read of that one
// thing, but for reading it: the write already has.
func (s stateSource) answer(p gql.ResolveParams, left loom.CommandResult) (any, error) {
	if left.State == nil {
		return nil, nil
	}
	state := left.State
	if s.versioned {
		state = versioned{left.State, left.Version}
	}
	d := Decision{Kind: "query", Field: lowerFirst(s.typ), Namespace: left.Namespace, Fields: selectedFields(p), Roles: s.gate.roles, Rules: s.gate.rules,
		Args: map[string]any{"namespace": left.Namespace, "id": left.ID.String()}}
	d.Target = func() (map[string]any, error) { return s.from.stored(state, left.Namespace, left.ID) }
	if _, err := decideRows(p.Context, d, s.gate); err != nil {
		return nil, &withheldState{err}
	}
	return s.from.public(state, left.Namespace, left.ID)
}

// returnType is the output type a Returns entry names.
func (b *builder) returnType(text string) (gql.Output, error) {
	ref, err := typeRef(text)
	if err != nil {
		return nil, err
	}
	if _, always := ref.(*ast.NonNull); always {
		return nil, errors.New("a write that changed nothing answers null here: leave out the ! at the end")
	}
	var typeOf func(ast.Type) (gql.Output, error)
	typeOf = func(ref ast.Type) (gql.Output, error) {
		switch ref := ref.(type) {
		case *ast.NonNull:
			of, err := typeOf(ref.Type)
			if err != nil {
				return nil, err
			}
			return gql.NewNonNull(of), nil
		case *ast.List:
			of, err := typeOf(ref.Type)
			if err != nil {
				return nil, err
			}
			return gql.NewList(of), nil
		case *ast.Named:
			if s, ok := scalarByName(ref.Name.Value); ok {
				return s, nil
			}
			if e, ok := b.enums[ref.Name.Value]; ok {
				return e, nil
			}
			if t, ok := b.types[ref.Name.Value]; ok {
				return t.obj, nil
			}
			return nil, fmt.Errorf("unknown type %s", ref.Name.Value)
		}
		return nil, fmt.Errorf("%q is not a type", text)
	}
	return typeOf(ref)
}
