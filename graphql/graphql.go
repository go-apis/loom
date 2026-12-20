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
	"bytes"
	"context"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"

	"github.com/go-apis/loom"
)

// Join adds a hand-written cross-service field: the one part of a graph
// no generator should guess.
type Join struct {
	OnType  string // GraphQL type name the field hangs off, e.g. "FormList"
	Field   string // e.g. "recipient"
	Returns string // result type name; must exist in the composed schema
	List    bool
	Resolve func(ctx context.Context, source map[string]any) (any, error)
}

// Field adds a hand-written ROOT query or mutation — the gateway's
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
// artifact does not carry them.
type Field struct {
	On   string // "Query" or "Mutation"
	Name string // the root field name, e.g. "myOrgs"
	// Returns names a composed type (aggregate, record, entity, named
	// payload type) or a scalar — "Map" serves free-form JSON shapes.
	Returns string
	List    bool
	// Args declares the field's arguments: name → type, "!" suffix for
	// required. Types: String, UUID, Time, Long, Int, Float, Boolean,
	// Map, Namespace.
	Args map[string]string
	// Resolve returns doc maps for object types (json field names — the
	// shape Docs produces) or plain values for scalars.
	Resolve func(ctx context.Context, args map[string]any) (any, error)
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
	// Fields adds hand-written root queries and mutations (see Field).
	Fields []Field
	// Policy, when set, replaces the built-in authorization: every
	// operation resolves to a Decision and this hook answers it (see
	// auth.go). Delegate to DefaultPolicy for the stock rules.
	Policy Policy
	// Status adds the `serviceStatus` query: what each composed
	// service's background work is doing (loom.Client.Status). It names
	// no tenant, so under DefaultPolicy only All access reads it; a
	// Policy lets operators in by its Field name.
	Status bool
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
	// https://auth.example.com. With it, the gateway's MCP server tells
	// a client with no usable token where to sign in (RFC 9728
	// protected-resource metadata at /.well-known/oauth-protected-resource).
	// It only points: Auth still reads the bearer and decides who it is.
	Issuer string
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
	}
	b.services = cfg.Services
	for _, cli := range cfg.Services {
		if err := b.service(cli); err != nil {
			return nil, err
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
	if err := b.approvalFields(); err != nil {
		return nil, err
	}
	if cfg.Status {
		if err := b.statusQuery(cfg.Services); err != nil {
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
	h := &handler{schema: schema, auth: cfg.Auth, policy: cfg.Policy, maxDepth: maxDepth, limits: cfg.Limits, gates: b.gates, fieldRules: b.fieldRules}
	if err := h.mountMCP(cfg); err != nil {
		return nil, err
	}
	return h, nil
}

// --- scalars shared with the SDL contract ---

func passthrough(name, desc string) *gql.Scalar {
	return gql.NewScalar(gql.ScalarConfig{
		Name: name, Description: desc,
		Serialize:  func(v any) any { return v },
		ParseValue: func(v any) any { return v },
		ParseLiteral: func(valueAST ast.Value) any {
			return valueAST.GetValue()
		},
	})
}

// coerceLong accepts what JSON transports actually deliver for 64-bit
// ints: numbers (float64 from encoding/json), native ints, or strings.
func coerceLong(v any) any {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	case string:
		if i, err := strconv.ParseInt(n, 10, 64); err == nil {
			return i
		}
	}
	return nil
}

// AllNamespaces is the Namespace scalar's special value: search every
// namespace. Only callers with all-namespace (god) access may use it.
const AllNamespaces = "*"

var (
	scalarUUID = passthrough("UUID", "UUID as a string")
	scalarTime = passthrough("Time", "RFC 3339 timestamp")
	scalarMap  = passthrough("Map", "arbitrary JSON object")
	// Namespace types EVERY namespace argument and field. The "*"
	// convention is a runtime rule, not a type split: list queries and
	// list subscriptions accept it (with all-namespace access); single-doc
	// fields and command inputs refuse it at resolve time (parseNsID).
	scalarNamespace = passthrough("Namespace",
		`a namespace name; list fields also accept "*" for every namespace (needs all-namespace access)`)
	// Long carries schema `int` (int64): GraphQL Int is 32-bit and cent
	// totals are not. Real coercion (not passthrough) so inline literals
	// in queries parse to int64.
	scalarLong = gql.NewScalar(gql.ScalarConfig{
		Name: "Long", Description: "64-bit integer as a JSON number (GraphQL Int is 32-bit)",
		Serialize:  func(v any) any { return v },
		ParseValue: coerceLong,
		ParseLiteral: func(valueAST ast.Value) any {
			if iv, ok := valueAST.(*ast.IntValue); ok {
				if n, err := strconv.ParseInt(iv.Value, 10, 64); err == nil {
					return n
				}
			}
			return nil
		},
	})

	filterOp = gql.NewEnum(gql.EnumConfig{Name: "FilterOp", Values: gql.EnumValueConfigMap{
		"EQ": {Value: ""}, "NE": {Value: "ne"}, "GT": {Value: "gt"}, "GTE": {Value: "gte"},
		"LT": {Value: "lt"}, "LTE": {Value: "lte"}, "LIKE": {Value: "like"},
	}})
	filterInput = gql.NewInputObject(gql.InputObjectConfig{Name: "FilterInput", Fields: gql.InputObjectConfigFieldMap{
		"field": {Type: gql.NewNonNull(gql.String)},
		"op":    {Type: gql.NewNonNull(filterOp)},
		"value": {Type: gql.NewNonNull(gql.String)},
	}})
	dispatchResult = gql.NewObject(gql.ObjectConfig{Name: "DispatchResult", Fields: gql.Fields{
		"status": {Type: gql.NewNonNull(gql.String)},
	}})
)

// --- builder ---

type typeEntry struct {
	obj    *gql.Object
	fields []string // sorted json field names, for collision checks
}

type builder struct {
	types   map[string]*typeEntry
	inputs  map[string]gql.Input
	enums   map[string]*gql.Enum
	enumVal map[string][]string // for cross-service collision checks
	queries gql.Fields
	muts    gql.Fields
	subs    gql.Fields

	// typeRequired is each schema type's required field set (snake
	// case), keyed by type name — the Go type name nestedInput sees.
	typeRequired map[string]map[string]bool
	// docs is what the schema's comments say, by declaration and by
	// field (registerDocs).
	docs map[string]string
	// gates is every root query and mutation's gate, by field name —
	// what a probe decides over (handler.Allowed).
	gates map[string]rootGate
	// fieldRules is each type's per-field @allow rules, by type and then
	// by snake-case field (fields.go).
	fieldRules map[string]map[string][]loom.Rule
	// services is every composed service: a plan asks the others what
	// they do with its events (plan.go).
	services []*loom.Client
	// planned is every @plan command, by command name (plan.go).
	planned map[string]plannedOp
}

// gated records root fields' gates for probes.
func (b *builder) gated(kind string, g gate, namespaced bool, fields ...string) {
	if b.gates == nil {
		b.gates = map[string]rootGate{}
	}
	for _, f := range fields {
		b.gates[f] = rootGate{gate: g, kind: kind, namespaced: namespaced}
	}
}

// registerEnums turns the registry's EnumDefs into shared GraphQL enum
// types; generated named string types resolve to them by Go type name.
func (b *builder) registerEnums(reg *loom.Registry) error {
	if b.enums == nil {
		b.enums = map[string]*gql.Enum{}
		b.enumVal = map[string][]string{}
	}
	for _, e := range reg.Enums {
		if prev, ok := b.enumVal[e.Name]; ok {
			if strings.Join(prev, ",") != strings.Join(e.Values, ",") {
				return fmt.Errorf("graphql: enum %s declared differently by two services", e.Name)
			}
			continue
		}
		values := gql.EnumValueConfigMap{}
		for _, v := range e.Values {
			values[v] = &gql.EnumValueConfig{Value: v}
		}
		b.enums[e.Name] = gql.NewEnum(gql.EnumConfig{Name: e.Name, Values: values, Description: e.Doc})
		b.enumVal[e.Name] = e.Values
	}
	return nil
}

// registerTypes records each schema type's required list, so a nested
// input's NonNull follows the schema as a command's top level does.
// registerDocs gathers what the schema's comments say, keyed the way the
// type builders look it up: "Order" for a declaration, "Order.status"
// for a field (snake case, as the schema writes it). Commands share the
// namespace — a command and a type are both Go types in one package.
func (b *builder) registerDocs(reg *loom.Registry) {
	if b.docs == nil {
		b.docs = map[string]string{}
	}
	add := func(name, doc string, fields map[string]string) {
		if doc != "" {
			b.docs[name] = doc
		}
		for f, d := range fields {
			b.docs[name+"."+f] = d
		}
	}
	for _, a := range reg.Aggregates {
		add(a.Name, a.Doc, a.FieldDocs)
		for _, c := range a.Commands {
			add(c.Name, c.Doc, c.FieldDocs)
		}
	}
	for _, r := range reg.Records {
		add(r.Name, r.Doc, r.FieldDocs)
		for _, c := range r.Commands {
			add(c.Name, c.Doc, c.FieldDocs)
		}
	}
	for _, p := range reg.Projections {
		add(p.Entity, p.EntityDoc, p.EntityFieldDocs)
	}
	for _, t := range reg.Types {
		add(t.Name, t.Doc, t.FieldDocs)
	}
	for _, e := range reg.Enums {
		add(e.Name, e.Doc, nil)
	}
}

// described sets a root read's description: what the read is in the
// gateway's terms, then what the schema says the thing is.
func (b *builder) described(f *gql.Field, lead, name string) *gql.Field {
	f.Description = strings.TrimSpace(lead + " " + b.docs[name])
	return f
}

func (b *builder) registerTypes(reg *loom.Registry) {
	if b.typeRequired == nil {
		b.typeRequired = map[string]map[string]bool{}
	}
	for _, t := range reg.Types {
		set := map[string]bool{}
		for _, r := range t.Required {
			set[r] = true
		}
		b.typeRequired[t.Name] = set
	}
}

func (b *builder) service(cli *loom.Client) error {
	reg := cli.Registry()
	if err := b.registerEnums(reg); err != nil {
		return err
	}
	b.registerTypes(reg)
	b.registerDocs(reg)
	b.registerFieldRules(reg)

	for _, agg := range reg.Aggregates {
		obj, err := b.objectFor(agg.Name, agg.NewState())
		if err != nil {
			return err
		}
		aggGate := gate{roles: agg.ReadRoles, rules: agg.ReadAllow, fields: agg.FieldAllow}
		b.gated("query", aggGate, true, lowerFirst(agg.Name), lowerFirst(agg.Name)+"s")
		if err := b.addQuery(lowerFirst(agg.Name), b.described(aggregateGet(cli, agg, aggGate, obj), "One "+agg.Name+" by id.", agg.Name)); err != nil {
			return err
		}
		name, secrets := agg.Name, agg.StateSecret
		if err := b.addSub(lowerFirst(agg.Name)+"Changed", docChanged(cli, obj, aggGate, func(ctx context.Context, ns string, id uuid.UUID) (map[string]any, error) {
			state, version, err := cli.Load(ctx, name, ns, id)
			if err != nil || version == 0 {
				return nil, err
			}
			return toDoc(loom.RedactSecrets(state, secrets), ns, id.String())
		})); err != nil {
			return err
		}
		for _, def := range agg.Commands {
			if err := b.mutation(cli, def.Name, def.New, gate{roles: def.Roles, rules: def.Allow}, def.Required, aggregateState(cli, agg.Name), def.Plan); err != nil {
				return err
			}
		}
		// @table aggregate: the state mirror serves entity-style list
		// reads (@pii state fields have no column and resolve null)
		for _, td := range reg.Tables {
			if td.Entity != agg.Name {
				continue
			}
			aggQuery := func(ctx context.Context, q loom.Query) ([]loom.Row, error) {
				return cli.QueryEntities(ctx, name, q)
			}
			narrow := b.narrower(name, td)
			if err := b.addQuery(lowerFirst(name)+"s", b.described(docList(obj, aggGate, aggQuery, narrow), "Every "+name+" matching a filter.", name)); err != nil {
				return err
			}
			if err := b.addSub(lowerFirst(name)+"sChanged", listChanged(cli, obj, aggGate, aggQuery, narrow)); err != nil {
				return err
			}
		}
	}
	for _, rec := range reg.Records {
		obj, err := b.objectFor(rec.Name, rec.NewState())
		if err != nil {
			return err
		}
		recSecrets := rec.StateSecret
		recGate := gate{roles: rec.ReadRoles, rules: rec.ReadAllow, fields: rec.FieldAllow}
		b.gated("query", recGate, true, lowerFirst(rec.Name), lowerFirst(rec.Name)+"s")
		if err := b.addQuery(lowerFirst(rec.Name), b.described(docGet(obj, recGate, len(rec.StatePII)+len(recSecrets) == 0, func(ctx context.Context, ns string, id uuid.UUID) (any, error) {
			state, err := cli.Record(ctx, rec.Name, ns, id)
			if err != nil || state == nil {
				return state, err
			}
			// the write-only contract holds on the gateway exactly as it
			// does on the HTTP API: @secret reads back as a fingerprint
			return loom.RedactSecrets(state, recSecrets), nil
		}), "One "+rec.Name+" by id.", rec.Name)); err != nil {
			return err
		}
		recName := rec.Name
		recQuery := func(ctx context.Context, q loom.Query) ([]loom.Row, error) {
			return cli.QueryRecords(ctx, recName, q)
		}
		recNarrow := b.narrower(rec.Name, nil)
		if err := b.addQuery(lowerFirst(rec.Name)+"s", b.described(docList(obj, recGate, recQuery, recNarrow), "Every "+rec.Name+" matching a filter.", rec.Name)); err != nil {
			return err
		}
		if err := b.addSub(lowerFirst(rec.Name)+"sChanged", listChanged(cli, obj, recGate, recQuery, recNarrow)); err != nil {
			return err
		}
		for _, def := range rec.Commands {
			if err := b.mutation(cli, def.Name, def.New, gate{roles: def.Roles, rules: def.Allow}, def.Required, recordState(cli, rec.Name), def.Plan); err != nil {
				return err
			}
		}
	}
	for _, u := range reg.Uploads {
		if err := b.uploadMutation(cli, u); err != nil {
			return err
		}
	}
	seen := map[string]bool{}
	for _, p := range reg.Projections {
		if seen[p.Entity] {
			continue
		}
		seen[p.Entity] = true
		entity := p.Entity
		obj, err := b.objectFor(entity, p.NewState())
		if err != nil {
			return err
		}
		entGate := gate{roles: p.EntityReadRoles, rules: p.EntityReadAllow, fields: p.EntityFieldAllow}
		b.gated("query", entGate, true, lowerFirst(entity), lowerFirst(entity)+"s")
		if err := b.addQuery(lowerFirst(entity), b.described(docGet(obj, entGate, len(p.PII) == 0, func(ctx context.Context, ns string, id uuid.UUID) (any, error) {
			state, err := cli.Entity(ctx, entity, ns, id)
			if state == nil {
				return nil, err
			}
			return state, err
		}), "One "+entity+" by id.", entity)); err != nil {
			return err
		}
		entityQuery := func(ctx context.Context, q loom.Query) ([]loom.Row, error) {
			return cli.QueryEntities(ctx, entity, q)
		}
		var entityTable *loom.TableDef
		for _, td := range reg.Tables {
			if td.Entity == entity {
				entityTable = td
			}
		}
		entityNarrow := b.narrower(entity, entityTable)
		if err := b.addQuery(lowerFirst(entity)+"s", b.described(docList(obj, entGate, entityQuery, entityNarrow), "Every "+entity+" matching a filter.", entity)); err != nil {
			return err
		}
		if err := b.addSub(lowerFirst(entity)+"sChanged", listChanged(cli, obj, entGate, entityQuery, entityNarrow)); err != nil {
			return err
		}
		if err := b.addSub(lowerFirst(entity)+"Changed", docChanged(cli, obj, entGate, func(ctx context.Context, ns string, id uuid.UUID) (map[string]any, error) {
			state, err := cli.Entity(ctx, entity, ns, id)
			if err != nil || state == nil {
				return nil, err
			}
			return toDoc(state, ns, id.String())
		})); err != nil {
			return err
		}
	}
	return b.seriesService(cli)
}

func (b *builder) addSub(name string, f *gql.Field) error {
	if _, dup := b.subs[name]; dup {
		return fmt.Errorf("graphql: subscription %q defined by two services — rename one side", name)
	}
	b.subs[name] = f
	return nil
}

// docChanged is the {x}Changed subscription: the current doc immediately
// (once it exists), then a fresh copy on every change — the same
// semantics as the services' SSE doc streams, driven by the same log
// wake-ups. graphql-go re-executes the selection per emitted payload.
func docChanged(cli *loom.Client, obj *gql.Object, g gate, load func(ctx context.Context, ns string, id uuid.UUID) (map[string]any, error)) *gql.Field {
	return &gql.Field{
		Type: gql.NewNonNull(obj),
		Args: nsIDArgs(),
		Resolve: func(p gql.ResolveParams) (any, error) {
			return p.Source, nil // the payload docSubscribe emitted
		},
		Subscribe: func(p gql.ResolveParams) (any, error) {
			ns, id, err := parseNsID(p, g, load)
			if err != nil {
				return nil, err
			}
			ctx := p.Context
			out := make(chan any)
			go func() {
				defer close(out)
				wake, cancel := cli.Watch()
				defer cancel()
				// poll fallback, mirroring the services' stream loops
				poll := time.NewTicker(2 * time.Second)
				defer poll.Stop()
				var last []byte
				step := func() bool {
					doc, err := load(ctx, ns, id)
					if err != nil || doc == nil {
						return err == nil // absent row: keep waiting; error: end
					}
					raw, err := json.Marshal(doc)
					if err != nil || bytes.Equal(raw, last) {
						return err == nil
					}
					last = raw
					select {
					case out <- any(doc):
						return true
					case <-ctx.Done():
						return false
					}
				}
				if !step() {
					return
				}
				for {
					select {
					case <-ctx.Done():
						return
					case <-wake:
					case <-poll.C:
					}
					if !step() {
						return
					}
				}
			}()
			return out, nil
		},
	}
}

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

// rootField mounts one hand-written root query or mutation, wrapped in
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
		args[name] = &gql.ArgumentConfig{Type: at}
	}
	kind := "query"
	switch f.On {
	case "Query":
	case "Mutation":
		kind = "mutation"
	default:
		return fmt.Errorf("graphql: field %s: On must be Query or Mutation, got %q", f.Name, f.On)
	}
	name, resolve, roles := f.Name, f.Resolve, f.Roles
	if resolve == nil {
		return fmt.Errorf("graphql: field %s has no Resolve", name)
	}
	_, namespaced := f.Args["namespace"]
	b.gated(kind, gate{roles: roles}, namespaced, name)
	field := &gql.Field{
		Type: out,
		Args: args,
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

// declaredJoin turns a schema-declared JoinDef into a Join with the
// generic resolver: single joins follow the local Via field to the
// target's row id (dangling or null FK → null edge); list joins collect
// the target rows whose Via field equals this row's id. Both stay inside
// the source row's namespace — the parent query's Access already vetted
// it.
func declaredJoin(jd *loom.JoinDef, target entityReader) Join {
	j := Join{OnType: jd.OnEntity, Field: jd.Field, Returns: jd.Entity, List: jd.List}
	entity, via := jd.Entity, jd.Via
	if jd.List {
		docs := func(rows []loom.Row, err error) (any, error) {
			if err != nil {
				return nil, err
			}
			out := make([]map[string]any, 0, len(rows))
			for _, r := range rows {
				doc := map[string]any{}
				if err := json.Unmarshal(r.Data, &doc); err != nil {
					return nil, err
				}
				doc["id"], doc["namespace"] = r.ID, r.Namespace
				out = append(out, doc)
			}
			return out, nil
		}
		j.Resolve = func(ctx context.Context, src map[string]any) (any, error) {
			ns, val := fmt.Sprint(src["namespace"]), fmt.Sprint(src["id"])
			l := loaderFrom(ctx)
			if l == nil { // subscriptions: always a fresh direct read
				return docs(target.QueryEntities(ctx, entity, listQuery(ns, via, val)))
			}
			// enqueue now, read later, as for single joins: a page of
			// parents shares one QueryEntityGroups read per namespace
			load := l.enqueueList(ctx, target, entity, ns, via, val)
			return func() (any, error) { return docs(load()) }, nil
		}
		return j
	}
	j.Resolve = func(ctx context.Context, src map[string]any) (any, error) {
		id, err := uuid.Parse(fmt.Sprint(src[via]))
		if err != nil {
			return nil, nil // null or malformed FK → null edge
		}
		ns := fmt.Sprint(src["namespace"])
		doc := func(state loom.EntityState, err error) (any, error) {
			if state == nil || err != nil {
				return nil, err
			}
			return toDoc(state, ns, id.String())
		}
		l := loaderFrom(ctx)
		if l == nil { // subscriptions: always a fresh direct read
			return doc(target.Entity(ctx, entity, ns, id))
		}
		// enqueue now, read later: graphql-go forces thunks only after
		// resolving every sibling, so a page of parents shares one
		// Entities read per (client, entity, namespace)
		load := l.enqueue(ctx, target, entity, ns, id)
		return func() (any, error) { return doc(load()) }, nil
	}
	return j
}

func (b *builder) join(j Join) error {
	on, ok := b.types[j.OnType]
	if !ok {
		return fmt.Errorf("graphql: join on unknown type %s", j.OnType)
	}
	ret, ok := b.types[j.Returns]
	if !ok {
		return fmt.Errorf("graphql: join %s.%s returns unknown type %s", j.OnType, j.Field, j.Returns)
	}
	var out gql.Output = ret.obj
	if j.List {
		out = gql.NewList(gql.NewNonNull(ret.obj))
	}
	resolve := j.Resolve
	on.obj.AddFieldConfig(j.Field, &gql.Field{
		Type: out,
		Resolve: func(p gql.ResolveParams) (any, error) {
			src, _ := p.Source.(map[string]any)
			if src == nil {
				return nil, nil
			}
			return resolve(p.Context, src)
		},
	})
	return nil
}

// --- resolvers ---

// toDoc renders any state as the resolver source: a map keyed by the json
// (snake) field names, with row identity injected.
func toDoc(state any, ns string, id string) (map[string]any, error) {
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
	if e, ok := b.types[typeName]; ok {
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
		return loom.RedactSecrets(state, agg.StateSecret), nil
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

func listArgs() gql.FieldConfigArgument {
	return gql.FieldConfigArgument{
		"namespace": {Type: gql.NewNonNull(scalarNamespace)},
		"where":     {Type: gql.NewList(gql.NewNonNull(filterInput))},
		"order":     {Type: gql.String},
		"limit":     {Type: gql.Int},
		// the page after a row: that row's `cursor`, as an earlier page
		// of the same list (same order and filters) gave it (ADR 0014)
		"after": {Type: gql.String, Description: "Page past a row: the `cursor` of the last row of the previous page of this same list (same order and filters)."},
	}
}

// encodeCursor is a row's page boundary as the gateway hands it out:
// opaque to the caller, and only good for the list and order it came
// from.
func encodeCursor(c loom.Cursor) string {
	raw, _ := json.Marshal([]any{c.Value, c.Null, c.ID})
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeCursor(s string) (*loom.Cursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	var parts []any
	if err == nil {
		err = json.Unmarshal(raw, &parts)
	}
	if err != nil || len(parts) != 3 {
		return nil, fmt.Errorf("after: not a cursor this gateway gave out — pass a row's `cursor` as it was returned")
	}
	value, _ := parts[0].(string)
	null, _ := parts[1].(bool)
	id, _ := parts[2].(string)
	if id == "" {
		return nil, fmt.Errorf("after: not a cursor this gateway gave out — pass a row's `cursor` as it was returned")
	}
	return &loom.Cursor{Value: value, Null: null, ID: id}, nil
}

func queryFromArgs(p gql.ResolveParams, g gate) (loom.Query, error) {
	args := p.Args
	ns := fmt.Sprint(args["namespace"])
	if err := decide(p.Context, Decision{Kind: opKind(p), Field: p.Info.FieldName, Namespace: ns, Args: args, Fields: selectedFields(p), Roles: g.roles, Rules: g.rules, List: true}); err != nil {
		return loom.Query{}, err
	}
	if ns == AllNamespaces {
		ns = ""
	}
	q := loom.Query{Namespace: ns, AllNamespaces: ns == ""}
	if order, ok := args["order"].(string); ok {
		// ordering by a field it is not shown would read the field back
		// through the order of the rows
		if err := hiddenListField(p.Context, strings.TrimPrefix(order, "-"), g.fields, "order"); err != nil {
			return loom.Query{}, err
		}
		q.OrderBy = order
	}
	if limit, ok := args["limit"].(int); ok {
		q.Limit = limit
	}
	if after, ok := args["after"].(string); ok && after != "" {
		c, err := decodeCursor(after)
		if err != nil {
			return loom.Query{}, err
		}
		q.After = c
	}
	if where, ok := args["where"].([]any); ok {
		for _, w := range where {
			f, _ := w.(map[string]any)
			if f == nil {
				continue
			}
			// and filtering by one, a comparison at a time
			if err := hiddenListField(p.Context, fmt.Sprint(f["field"]), g.fields, "filter"); err != nil {
				return loom.Query{}, err
			}
			q.Filters = append(q.Filters, loom.Filter{
				Field: fmt.Sprint(f["field"]),
				Op:    fmt.Sprint(f["op"]),
				Value: fmt.Sprint(f["value"]),
			})
		}
	}
	// the caller's @allow rule narrows the rows: whatever the caller
	// filtered by, it sees only what the rule says it owns
	q.Filters = append(q.Filters, ownFilters(p.Context, g.rules)...)
	return q, nil
}

// rowDocs renders a list's rows. Each carries its cursor for the order
// the list was read in: what `after` takes to read the page past it.
func rowDocs(rows []loom.Row, orderBy string) []map[string]any {
	out := make([]map[string]any, 0, len(rows))
	for _, r := range rows {
		doc := map[string]any{}
		_ = json.Unmarshal(r.Data, &doc)
		doc["id"] = r.ID
		doc["namespace"] = r.Namespace
		doc["updatedAt"] = r.UpdatedAt.Format(time.RFC3339Nano)
		if c, err := r.Cursor(orderBy); err == nil {
			doc["cursor"] = encodeCursor(c)
		}
		out = append(out, doc)
	}
	return out
}

// withOrderField keeps the order column among the fields a narrowed
// read fetches: a row's cursor is built from its value.
func withOrderField(fields []string, orderBy string) []string {
	field := strings.TrimPrefix(orderBy, "-")
	if fields == nil || field == "" || field == "updated_at" {
		return fields
	}
	for _, f := range fields {
		if f == field {
			return fields
		}
	}
	return append(fields, field)
}

func docList(obj *gql.Object, g gate, query func(ctx context.Context, q loom.Query) ([]loom.Row, error), narrow func([]string) []string) *gql.Field {
	return &gql.Field{
		Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(obj))),
		Args: listArgs(),
		Resolve: func(p gql.ResolveParams) (any, error) {
			q, err := queryFromArgs(p, g)
			if err != nil {
				return nil, err
			}
			q.Fields = withOrderField(narrow(listFields(p)), q.OrderBy)
			rows, err := query(p.Context, q)
			if err != nil {
				return nil, err
			}
			return rowDocs(rows, q.OrderBy), nil
		},
	}
}

// listChanged is the {x}sChanged subscription: the filtered list as it
// stands, then the whole fresh list on every change — a live query.
// Requery-and-diff per log wake-up; no delta bookkeeping, so rows
// entering and leaving the filter just work. Sized for UI tables, not
// unbounded feeds — use where/limit.
func listChanged(cli *loom.Client, obj *gql.Object, g gate, query func(ctx context.Context, q loom.Query) ([]loom.Row, error), narrow func([]string) []string) *gql.Field {
	return &gql.Field{
		Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(obj))),
		Args: listArgs(),
		Resolve: func(p gql.ResolveParams) (any, error) {
			return p.Source, nil
		},
		Subscribe: func(p gql.ResolveParams) (any, error) {
			q, err := queryFromArgs(p, g)
			if err != nil {
				return nil, err
			}
			q.Fields = withOrderField(narrow(listFields(p)), q.OrderBy)
			ctx := p.Context
			out := make(chan any)
			go func() {
				defer close(out)
				wake, cancel := cli.Watch()
				defer cancel()
				poll := time.NewTicker(2 * time.Second)
				defer poll.Stop()
				var last []byte
				step := func() bool {
					rows, err := query(ctx, q)
					if err != nil {
						return false
					}
					docs := rowDocs(rows, q.OrderBy)
					raw, err := json.Marshal(docs)
					if err != nil || bytes.Equal(raw, last) {
						return err == nil
					}
					last = raw
					select {
					case out <- any(docs):
						return true
					case <-ctx.Done():
						return false
					}
				}
				if !step() {
					return
				}
				for {
					select {
					case <-ctx.Done():
						return
					case <-wake:
					case <-poll.C:
					}
					if !step() {
						return
					}
				}
			}()
			return out, nil
		},
	}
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

func (b *builder) mutation(cli *loom.Client, name string, newCmd func() loom.Command, g gate, required []string, stored stateLoader, plan bool) error {
	field := lowerFirst(name)
	if _, dup := b.muts[field]; dup {
		return fmt.Errorf("graphql: mutation %q defined by two services — rename one side", field)
	}
	input, conv, err := b.commandInput(name, newCmd(), required)
	if err != nil {
		return err
	}
	b.gated("mutation", g, true, field)
	result, description := dispatchResult, b.docs[name]
	if plan {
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
			if len(g.rules) > 0 {
				// the payload by snake names, as the rules write them
				given := map[string]any{}
				if raw, err := json.Marshal(conv(args)); err == nil {
					_ = json.Unmarshal(raw, &given)
				}
				target, _ := uuid.Parse(fmt.Sprint(args["aggregateId"]))
				d.Target = commandTarget(p.Context, g.rules, ns, target, given, stored)
			}
			if err := decide(p.Context, d); err != nil {
				return nil, err
			}
			raw, err := json.Marshal(conv(args))
			if err != nil {
				return nil, err
			}
			cmd := newCmd()
			if err := json.Unmarshal(raw, cmd); err != nil {
				return nil, err
			}
			if plan {
				held, err := cli.Plan(p.Context, cmd, 0)
				if err != nil {
					return nil, err
				}
				return planDoc(held, b.consumedBy(cli))
			}
			ctx, replayed := keyed(p.Context)
			if err := cli.Dispatch(ctx, cmd); err != nil {
				return nil, err
			}
			return dispatched(replayed), nil
		},
	}
	return nil
}

// uploadMutation serves create{Name}Upload: open a resumable session on
// the owning service (which dispatches the upload's `on started` command)
// and hand the URL back for the browser to PUT chunks directly.
// uploadGates is the gates of the commands an upload dispatches, in the
// order it dispatches them and only those that declare one, and the
// state of the aggregate or record they address.
func uploadGates(cli *loom.Client, u *loom.UploadDef) ([]gate, stateLoader) {
	reg := cli.Registry()
	var gates []gate
	add := func(g gate) {
		if len(g.roles) > 0 || len(g.rules) > 0 {
			gates = append(gates, g)
		}
	}
	for _, agg := range reg.Aggregates {
		if agg.Name != u.Owner {
			continue
		}
		for _, name := range []string{u.OnStarted, u.OnUploaded} {
			for _, def := range agg.Commands {
				if def.Name == name {
					add(gate{roles: def.Roles, rules: def.Allow})
				}
			}
		}
		return gates, aggregateState(cli, agg.Name)
	}
	for _, rec := range reg.Records {
		if rec.Name != u.Owner {
			continue
		}
		for _, name := range []string{u.OnStarted, u.OnUploaded} {
			for _, def := range rec.Commands {
				if def.Name == name {
					add(gate{roles: def.Roles, rules: def.Allow})
				}
			}
		}
		return gates, recordState(cli, rec.Name)
	}
	return nil, nil
}

func (b *builder) uploadMutation(cli *loom.Client, u *loom.UploadDef) error {
	field := "create" + u.Name + "Upload"
	if _, dup := b.muts[field]; dup {
		return fmt.Errorf("graphql: mutation %q defined by two services — rename one side", field)
	}
	input := gql.NewInputObject(gql.InputObjectConfig{Name: "Create" + u.Name + "UploadInput", Fields: gql.InputObjectConfigFieldMap{
		"namespace":   {Type: gql.NewNonNull(scalarNamespace)},
		"id":          {Type: gql.NewNonNull(scalarUUID)},
		"name":        {Type: gql.String},
		"contentType": {Type: gql.String},
		"size":        {Type: gql.NewNonNull(scalarLong)},
	}})
	session, err := b.uploadSession()
	if err != nil {
		return err
	}
	upload := u.Name
	// opening an upload is asking for its commands to be run — the one
	// at the start now, the one at the end when the bytes land, by the
	// store's word and not the caller's. So the caller answers to each
	// command's gate here, where there is still a caller to ask
	gates, stored := uploadGates(cli, u)
	shown := gate{}
	if len(gates) > 0 {
		shown = gates[len(gates)-1]
	}
	b.gated("mutation", shown, true, field)
	b.muts[field] = &gql.Field{
		Type: gql.NewNonNull(session),
		Args: gql.FieldConfigArgument{"input": {Type: gql.NewNonNull(input)}},
		Resolve: func(p gql.ResolveParams) (any, error) {
			args, _ := p.Args["input"].(map[string]any)
			ns, _ := args["namespace"].(string)
			id, idErr := uuid.Parse(fmt.Sprint(args["id"]))
			asked := gates
			if len(asked) == 0 {
				asked = []gate{{}}
			}
			for _, g := range asked {
				d := Decision{Kind: "mutation", Field: field, Namespace: ns, Args: args, Roles: g.roles, Rules: g.rules}
				if len(g.rules) > 0 {
					// an upload's command carries a file and nothing
					// else, so only the stored state says whose it is
					d.Target = commandTarget(p.Context, g.rules, ns, id, nil, stored)
				}
				if err := decide(p.Context, d); err != nil {
					return nil, err
				}
			}
			if idErr != nil {
				return nil, fmt.Errorf("bad id %q", args["id"])
			}
			req := loom.UploadRequest{
				Upload:    upload,
				Namespace: fmt.Sprint(args["namespace"]),
				StreamID:  id,
				Origin:    originFrom(p.Context),
			}
			req.Name, _ = args["name"].(string)
			req.ContentType, _ = args["contentType"].(string)
			req.Size = asInt64(args["size"])
			up, err := cli.CreateUpload(p.Context, req)
			if err != nil {
				return nil, err
			}
			return toDoc(up, "", "")
		},
	}
	return nil
}

// uploadSession lazily builds the shared UploadSession result type.
func (b *builder) uploadSession() (*gql.Object, error) {
	if e, ok := b.types["UploadSession"]; ok {
		return e.obj, nil
	}
	ref, err := b.fileRefObject()
	if err != nil {
		return nil, err
	}
	obj := gql.NewObject(gql.ObjectConfig{Name: "UploadSession", Fields: gql.Fields{
		"file":     {Type: gql.NewNonNull(ref), Resolve: mapField("file")},
		"url":      {Type: gql.NewNonNull(gql.String), Resolve: mapField("url")},
		"protocol": {Type: gql.NewNonNull(gql.String), Resolve: mapField("protocol")},
	}})
	b.types["UploadSession"] = &typeEntry{obj: obj, fields: []string{"file", "protocol", "url"}}
	return obj, nil
}

func asInt64(v any) int64 {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	default:
		return 0
	}
}

type originKey struct{}

func originFrom(ctx context.Context) string {
	s, _ := ctx.Value(originKey{}).(string)
	return s
}

// Streams exposes the services' watch endpoints (entity/aggregate SSE,
// resumable via Last-Event-ID) at the gateway, routed by service — the
// raw-EventSource sibling of the GraphQL subscriptions. Only the
// read-model watch paths pass through; ops surfaces (events log, stats,
// console) stay private.
//
//	mux.Handle("/streams/", http.StripPrefix("/streams", loomgraphql.Streams(recipientsCli, filingsCli)))
//	// → GET /streams/{service}/entities/{Name}/{id}/stream?namespace=…
//	// → GET /streams/{service}/aggregates/{Name}/{id}/stream?namespace=…
func Streams(services ...*loom.Client) http.Handler {
	byName := make(map[string]http.Handler, len(services))
	for _, cli := range services {
		byName[cli.Registry().Service] = cli.HTTPHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		service, rest, ok := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		h := byName[service]
		if !ok || h == nil {
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
			return
		}
		rest = "/" + rest
		watch := (strings.HasPrefix(rest, "/entities/") || strings.HasPrefix(rest, "/aggregates/")) &&
			strings.HasSuffix(rest, "/stream")
		if r.Method != http.MethodGet || !watch {
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
			return
		}
		// under Protect/ProtectWith, the watch's namespace must be readable
		if err := decide(r.Context(), Decision{Kind: "stream", Namespace: r.URL.Query().Get("namespace")}); err != nil {
			http.Error(w, `{"error":"access denied"}`, http.StatusForbidden)
			return
		}
		r2 := r.Clone(r.Context())
		r2.URL.Path = rest
		h.ServeHTTP(w, r2)
	})
}

// Files serves file downloads at the gateway, so the services' own HTTP
// surfaces can stay private: object keys are service-prefixed, and the
// gateway reaches storage through the owning service's client. Mount it
// beside the graph — it is the path FileRef.downloadUrl points at:
//
//	mux.Handle("/graphql", gateway)
//	mux.Handle("/files", loomgraphql.Files(recipientsCli, filingsCli))
func Files(services ...*loom.Client) http.Handler {
	byName := make(map[string]*loom.Client, len(services))
	for _, cli := range services {
		byName[cli.Registry().Service] = cli
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, `{"error":"GET only"}`, http.StatusMethodNotAllowed)
			return
		}
		key := r.URL.Query().Get("key")
		service, _, ok := strings.Cut(key, "/")
		cli := byName[service]
		if !ok || cli == nil {
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
			return
		}
		// under Protect/ProtectWith, the key's namespace segment must be readable
		if err := decide(r.Context(), Decision{Kind: "file", Namespace: namespaceOfKey(key)}); err != nil {
			http.Error(w, `{"error":"access denied"}`, http.StatusForbidden)
			return
		}
		cli.ServeFile(w, r, key)
	})
}

func lowerFirst(s string) string {
	if s == "" {
		return s
	}
	return strings.ToLower(s[:1]) + s[1:]
}

// --- http ---

//go:embed playground.html
var playgroundHTML []byte

type handler struct {
	fieldRules map[string]map[string][]loom.Rule
	gates      map[string]rootGate
	schema     gql.Schema
	auth       Auth
	policy     Policy
	maxDepth   int
	limits     Limits
	// subsOpen counts each tenant's open subscriptions (Limits.MaxSubscriptions)
	subsMu   sync.Mutex
	subsOpen map[string]int
	// agents is the MCP server and its sign-in document (mcp.go); nil
	// when the service opted out
	agents *agents
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.serveMCP(w, r) {
		return
	}
	h.serveGraphQL(w, r)
}

func (h *handler) serveGraphQL(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Query         string         `json:"query"`
		Variables     map[string]any `json:"variables"`
		OperationName string         `json:"operationName"`
	}
	switch r.Method {
	case http.MethodPost:
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, `{"errors":[{"message":"bad request body"}]}`, http.StatusBadRequest)
			return
		}
	case http.MethodGet:
		p := r.URL.Query()
		req.Query = p.Get("query")
		req.OperationName = p.Get("operationName")
		if v := p.Get("variables"); v != "" {
			_ = json.Unmarshal([]byte(v), &req.Variables)
		}
		// a browser landing here gets the playground; ?query= still works
		// for quick curl checks
		if req.Query == "" && strings.Contains(r.Header.Get("Accept"), "text/html") {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			_, _ = w.Write(playgroundHTML)
			return
		}
	default:
		http.Error(w, `{"errors":[{"message":"POST a query"}]}`, http.StatusMethodNotAllowed)
		return
	}
	// resolve access before anything executes (the static playground page
	// above is exempt — its queries land back here and are enforced); a
	// context Access set by the deployment's own middleware wins
	r, err := h.Authenticate(r)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"errors":[{"message":"unauthenticated"}]}`))
		return
	}
	if h.policy != nil {
		r = r.WithContext(withPolicy(r.Context(), h.policy))
	}
	// throttle, depth, field and cost budgets: all before any resolver
	r = r.WithContext(context.WithValue(r.Context(), remoteAddrKey{}, r.RemoteAddr))
	if e := h.admit(r.Context(), req.Query, req.Variables, req.OperationName); e != nil {
		writeBudgetError(w, e)
		return
	}
	params := gql.Params{
		Schema:         h.schema,
		RequestString:  req.Query,
		VariableValues: req.Variables,
		OperationName:  req.OperationName,
		// the browser origin rides the context so upload sessions can be
		// CORS-bound to it
		Context: context.WithValue(r.Context(), originKey{}, r.Header.Get("Origin")),
	}
	// subscriptions ride SSE on this same endpoint (graphql-sse shape:
	// `next` events carrying execution results, `complete` at the end) —
	// browser-native EventSource, no websocket stack
	if strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
		// every open stream holds a tenant's subscription slot until it ends
		release, e := h.openSubscription(r.Context())
		if e != nil {
			writeBudgetError(w, e)
			return
		}
		defer release()
		h.serveSSE(w, r, params)
		return
	}
	// one join loader per execution: dedupes repeated entity lookups
	// (cyclic joins, shared foreign keys) within this request only.
	// Subscriptions skip it — their context outlives one execution and
	// a memo would serve stale rows across ticks.
	params.Context = withLoader(params.Context)
	result := gql.Do(params)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result)
}

func (h *handler) serveSSE(w http.ResponseWriter, r *http.Request, params gql.Params) {
	ctx, cancel := context.WithCancel(params.Context)
	defer cancel()
	params.Context = ctx
	_, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, `{"errors":[{"message":"streaming unsupported"}]}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if err := http.NewResponseController(w).Flush(); err != nil {
		return
	}

	results := gql.Subscribe(params)
	defer func() {
		cancel()
		// graphql-go v0.8.1 forwards results with an unguarded send. Consume
		// a result already pending when an HTTP write failed so its forwarding
		// goroutine can observe cancellation and exit.
		// A user resolver can ignore cancellation. Do not hold the HTTP
		// connection or Server.Shutdown hostage while waiting for it.
		go func() {
			for range results {
			}
		}()
	}()
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			if err := http.NewResponseController(w).Flush(); err != nil {
				return
			}
		case res, more := <-results:
			if !more {
				if _, err := fmt.Fprint(w, "event: complete\ndata:\n\n"); err != nil {
					return
				}
				_ = http.NewResponseController(w).Flush()
				return
			}
			raw, err := json.Marshal(res)
			if err != nil {
				raw = []byte(`{"errors":[{"message":"unencodable result"}]}`)
			}
			if _, err := fmt.Fprintf(w, "event: next\ndata: %s\n\n", raw); err != nil {
				return
			}
			if err := http.NewResponseController(w).Flush(); err != nil {
				return
			}
		}
	}
}
