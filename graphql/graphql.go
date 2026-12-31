// Package graphql serves one GraphQL endpoint over any number of loom
// services — the gateway. The schema is built at boot from the services'
// registries and matches the SDL contract `loom graphql` emits: state
// types (camelCase fields), command inputs → mutations returning
// DispatchResult, entity/record list+get queries with FilterInput,
// {x}Changed subscriptions (served over SSE on the same endpoint), plus
// runtime extras the fragments don't carry (id/namespace/updatedAt on
// rows) and hand-written cross-service Join fields. Together with Files
// and Streams, the gateway is the whole public surface — the services'
// own HTTP handlers can stay on the private network.
package graphql

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"

	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
)

// Join adds a hand-written cross-service field: the one part of a graph
// no generator should guess.
type Join struct {
	OnType  string // GraphQL type name the field hangs off, e.g. "FormList"
	Field   string // e.g. "recipient"
	Returns string // result type name, which must exist in the composed schema, or a scalar as Field.Returns has it
	List    bool
	// Doc is the field's description in the schema, and in the documents
	// written from it.
	Doc     string
	Resolve func(ctx context.Context, source map[string]any) (any, error)
}

// Field adds a hand-written ROOT query, mutation or subscription — the gateway's
// escape hatch for what no generator can guess: derived views ("my
// orgs"), row-scoped lists a policy can't filter, composite operations
// (invite = ensure + grant + email). Resolve runs AFTER the same
// authorization as every generated field: the operation becomes a
// Decision (Namespace from a "namespace" argument when present, else
// "") and the policy answers it. Under DefaultPolicy an empty namespace
// passes only All (god) access, so scoped callers reach a custom field
// only when a Policy explicitly allows it — fail closed by default.
// Resolvers read the caller through AccessFrom(ctx) (Access.Claims for
// identity) and typically do their own scoped queries; note custom
// fields are composed at the deployment, so the `loom graphql` SDL
// artifact does not carry them: SDL writes the schema that does.
type Field struct {
	On   string // "Query", "Mutation" or "Subscription"
	Name string // the root field name, e.g. "myOrgs"
	// Doc is the field's description in the schema: what GraphiQL, an agent
	// over MCP and a reader of the OpenAPI document are told it is.
	Doc string
	// Returns names a composed type (aggregate, record, entity, named
	// payload type) or a scalar — "Map" serves free-form JSON shapes.
	Returns string
	List    bool
	// Args declares the field's arguments: name → type, as GraphQL writes
	// one: "String!", "[Priority!]", "[OrderLineInput!]!". It is made of the
	// scalars String, UUID, Time, Long, Int, Float, Boolean, Map, JSON and
	// Namespace, the enums of the composed schemas, and their input objects:
	// a command's ({Command}Input), those of the types commands take
	// ({Type}Input) and those of Config.Inputs. A value of another type is
	// refused before Resolve or Subscribe runs.
	//
	// Resolve is given an enum as its string, a list as []any and an input
	// object as a map by the schema's own field names (due_date, not
	// dueDate), so that json.Marshal of it reads into the generated struct.
	// A Policy is given the arguments as the caller wrote them.
	Args map[string]string
	// ArgDocs describes the arguments, by name.
	ArgDocs map[string]string
	// Resolve returns doc maps for object types (json field names — the
	// shape Docs produces) or plain values for scalars.
	Resolve func(ctx context.Context, args map[string]any) (any, error)
	// Subscribe is a Subscription's, in the place of Resolve. Each emit
	// delivers one payload, in the shape Resolve would return. It returns an
	// error once the caller has gone or its grant has run out: return then.
	// Returning nil completes the subscription, after everything emitted has
	// been delivered. Returning an error ends it with that error, its
	// extensions kept, and without `complete`. Emit nil to say that there is
	// nothing yet.
	Subscribe func(ctx context.Context, args map[string]any, emit func(payload any) error) error
	// Roles (@role-equivalent for hand-written fields) rides the
	// Decision like a generated read's @role gate: the caller must hold
	// one of these roles in the target namespace, per DefaultPolicy —
	// or whatever the custom Policy decides they mean.
	Roles []string
}

// Docs renders rows the way generated list resolvers do: doc maps keyed
// by json field names with id/namespace/updatedAt injected — the shape
// a custom Field resolver returns for object types. Each row's cursor is
// for the default order, by updatedAt; DocsOrdered gives it for another.
func Docs(rows []loom.Row) []map[string]any { return rowDocs(rows, "") }

// DocsOrdered is Docs for rows read in the order orderBy names
// (loom.Query.OrderBy): each row's cursor pages past it in that order.
func DocsOrdered(rows []loom.Row, orderBy string) []map[string]any { return rowDocs(rows, orderBy) }

type Config struct {
	Services []*loom.Client
	Joins    []Join
	// Auth resolves each request's Access (see auth.go). Nil = open
	// gateway: every namespace, all mutations — mount behind trusted
	// middleware or keep it off the public edge.
	Auth Auth
	// Fields adds hand-written root queries, mutations and subscriptions
	// (see Field).
	Fields []Field
	// Mutations says more of a schema's commands than the schema can: the
	// values the server supplies, the commands that commit with it, what the
	// caller is answered (see Mutation).
	Mutations []Mutation
	// Inputs are values of generated types (or of structs with json tags)
	// that Fields take as arguments and no command does: each adds the input
	// object {Type}Input, and those of the types within it.
	Inputs []any
	// Policy, when set, replaces the built-in authorization: every
	// operation resolves to a Decision and this hook answers it (see
	// auth.go). Delegate to DefaultPolicy for the stock rules.
	Policy Policy
	// ApprovalVisible says which approvals a caller is shown by the
	// `approval` and `approvals` queries, once the namespace is allowed. It
	// replaces the default, by which whoever may read the instance that asks
	// (its aggregate's @role and @allow, under Policy) sees its approvals.
	// The caller is AccessFrom(ctx). It does not decide who may answer.
	ApprovalVisible loom.ApprovalVisibility
	// Status adds the `serviceStatus` query: what each composed
	// service's background work is doing (loom.Client.Status). It names
	// no tenant, so under DefaultPolicy only All access reads it; a
	// Policy lets operators in by its Field name.
	Status bool
	// Operations adds, for every aggregate with a @loop, the query
	// `{x}Operation(namespace, id, operationId)` and the subscription
	// `{x}OperationChanged` of the same arguments: the grouped progress of
	// an operation the aggregate runs (loom.Client.OperationView). They
	// answer to the aggregate's own @role and @allow. The subscription
	// completes once the operation has joined.
	Operations bool
	// Final ends subscriptions that follow something finite (see Final).
	// Nil leaves them open until the caller goes or its grant runs out.
	Final Final
	// Fork adds the `forkStream` mutation and the `compareFork` query
	// (loom.Client.ForkStream, CompareFork): re-run an instance from a
	// step in another namespace, and read the re-run against its source.
	// A fork reads one namespace and writes another, so it names no one
	// tenant: under DefaultPolicy only All access with Mutate forks, and
	// only All access compares. A Policy lets operators in by Field name.
	Fork bool
	// MaxDepth bounds query nesting (fields, through fragments). Zero
	// means DefaultMaxDepth; negative disables the check. Declared joins
	// make the type graph cyclic, so an unbounded public gateway would
	// let one request multiply reads without limit.
	MaxDepth int
	// Limits adds optional per-request work budgets — selected fields,
	// list fan-out cost, open subscriptions — and per-tenant throttling,
	// all enforced before resolvers run (see budget.go).
	Limits Limits
	// Issuer is the authorization server whose tokens Auth accepts:
	// https://auth.example.com. With it, a 401 of the gateway's MCP
	// server or of GraphQL tells a client with no usable token where to
	// sign in (RFC 9728 protected-resource metadata at
	// /.well-known/oauth-protected-resource).
	// It only points: Auth still reads the bearer and decides who it is.
	Issuer string
	// Issuers are the authorization servers, when Auth accepts the tokens
	// of more than one. The sign-in document names them all, in this
	// order, after Issuer if that is set too. A blank one is none, and one
	// named twice is named once.
	Issuers []string
	// MCP is the MCP server the gateway serves at /mcp (see mcp.go).
	MCP MCPOptions
}

// New composes the services into one executable schema and returns the
// /graphql handler (POST {query, variables, operationName}).
func New(cfg Config) (http.Handler, error) {
	if len(cfg.Services) == 0 {
		return nil, fmt.Errorf("graphql: no services")
	}
	b := &builder{
		types:   map[string]*typeEntry{},
		inputs:  map[string]gql.Input{},
		queries: gql.Fields{},
		muts:    gql.Fields{},
		subs:    gql.Fields{},

		joinFields: map[[2]string]bool{},
	}
	b.services, b.final = cfg.Services, cfg.Final
	if err := b.declareMutations(cfg.Mutations); err != nil {
		return nil, err
	}
	for _, cli := range cfg.Services {
		for _, jd := range cli.Registry().Joins {
			b.joinFields[[2]string{jd.OnEntity, jd.Field}] = true
		}
	}
	for _, j := range cfg.Joins {
		b.joinFields[[2]string{j.OnType, j.Field}] = true
	}
	var err error
	if b.reads, err = readTypesOf(cfg.Services); err != nil {
		return nil, err
	}
	for _, cli := range cfg.Services {
		if err := b.service(cli); err != nil {
			return nil, err
		}
	}
	for name := range b.mutations {
		return nil, fmt.Errorf("graphql: Mutations names %s, which is no command of the composed services", name)
	}
	for _, in := range cfg.Inputs {
		if in == nil {
			return nil, errors.New("graphql: Inputs has a nil: give a value of the type")
		}
		if _, _, err := b.inputType(reflect.TypeOf(in)); err != nil {
			return nil, fmt.Errorf("graphql: Inputs: %T: %w", in, err)
		}
	}
	// schema-declared joins (`join` in the DSL) wire first; explicit
	// cfg.Joins land after, so a hand-written resolver can override a
	// declared one field-for-field
	byService := map[string]*loom.Client{}
	for _, cli := range cfg.Services {
		byService[cli.Registry().Service] = cli
	}
	for _, cli := range cfg.Services {
		reg := cli.Registry()
		for _, jd := range reg.Joins {
			target := cli
			if jd.Service != "" && jd.Service != reg.Service {
				if target = byService[jd.Service]; target == nil {
					continue // target service not composed here — the field just doesn't exist on this gateway
				}
			}
			if err := b.join(declaredJoin(jd, target)); err != nil {
				return nil, err
			}
		}
	}
	for _, j := range cfg.Joins {
		if err := b.join(j); err != nil {
			return nil, err
		}
	}
	b.runPlanMutation()
	if err := b.settingsFields(); err != nil {
		return nil, err
	}
	if err := b.approvalFields(cfg.ApprovalVisible); err != nil {
		return nil, err
	}
	if cfg.Status {
		if err := b.statusQuery(cfg.Services); err != nil {
			return nil, err
		}
	}
	if cfg.Operations {
		if err := b.operationFields(cfg.Services); err != nil {
			return nil, err
		}
	}
	if cfg.Fork {
		if err := b.forkFields(cfg.Services); err != nil {
			return nil, err
		}
	}
	for _, f := range cfg.Fields {
		if err := b.rootField(f); err != nil {
			return nil, err
		}
	}
	schemaCfg := gql.SchemaConfig{
		Query: gql.NewObject(gql.ObjectConfig{Name: "Query", Fields: b.queries}),
	}
	if len(b.muts) > 0 {
		schemaCfg.Mutation = gql.NewObject(gql.ObjectConfig{Name: "Mutation", Fields: b.muts})
	}
	if len(b.subs) > 0 {
		schemaCfg.Subscription = gql.NewObject(gql.ObjectConfig{Name: "Subscription", Fields: b.subs})
	}
	schema, err := gql.NewSchema(schemaCfg)
	if err != nil {
		return nil, err
	}
	maxDepth := cfg.MaxDepth
	if maxDepth == 0 {
		maxDepth = DefaultMaxDepth
	}
	// every root field can be probed: one whose builder declared no
	// gate (series reads and writes) is gated by namespace alone
	for name := range b.queries {
		if _, ok := b.gates[name]; !ok {
			b.gated("query", gate{}, true, name)
		}
	}
	for name := range b.muts {
		if _, ok := b.gates[name]; !ok {
			b.gated("mutation", gate{}, true, name)
		}
	}
	h := &handler{schema: schema, auth: cfg.Auth, policy: cfg.Policy, maxDepth: maxDepth, limits: cfg.Limits, gates: b.gates, subGates: b.subGates, pagedSubs: b.pagedSubs, settings: b.settings(), operator: b.operator, fieldRules: b.fieldRules}
	if err := h.mountMCP(cfg); err != nil {
		return nil, err
	}
	return h, nil
}
