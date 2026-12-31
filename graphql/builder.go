package graphql

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
)

// --- builder ---

type typeEntry struct {
	obj    *gql.Object
	fields []string // sorted json field names, for collision checks
	// version is the field an aggregate's stream version is served under
	// (versionField); empty on every other type.
	version string
}

type builder struct {
	types  map[string]*typeEntry
	inputs map[string]gql.Input
	// inputConvs is each input object's converter by the input's name, a
	// command's own input included: what a Field's Args may name.
	inputConvs map[string]namedInput
	// mapFields is the fields of each input object that hold a schema `map`,
	// or a list of them, by the input's name: a Map field that is not here is
	// an `any`.
	mapFields map[string][]string
	// requiredEnums is the fields of each input object that the schema
	// requires and the served type has nullable (see validInput).
	requiredEnums map[string][]string
	// mutations is Config.Mutations by command. A command's is taken out as
	// its field is built, so what is left names no command.
	mutations map[string]*Mutation
	enums     map[string]*gql.Enum
	enumVal   map[string][]string // for cross-service collision checks
	queries   gql.Fields
	muts      gql.Fields
	subs      gql.Fields

	// typeRequired is each schema type's required field set (snake
	// case), keyed by type name — the Go type name nestedInput and
	// nestedObject see.
	typeRequired map[string]map[string]bool
	// docs is what the schema's comments say, by declaration and by
	// field (registerDocs).
	docs map[string]string
	// gates is every root query and mutation's gate, by field name —
	// what a probe decides over (handler.Allowed).
	gates map[string]rootGate
	// subGates is every subscription's gate. A subscription may have the
	// name of a query.
	subGates map[string]rootGate
	// pagedSubs is the subscriptions whose rows are one level down, {x}sPaged
	// and {x}sDelta, and what a document that opens one selects.
	pagedSubs map[string][]string
	// operator is the root fields that administer the services and are no
	// part of what they offer callers: a REST handler leaves them out.
	operator map[string]bool
	// fieldRules is each type's per-field @allow rules, by type and then
	// by snake-case field (fields.go).
	fieldRules map[string]map[string][]loom.Rule
	// fieldRows is the service whose rows those rules compare, by type.
	fieldRows map[string]*loom.Client
	// services is every composed service: a plan asks the others what
	// they do with its events (plan.go).
	services []*loom.Client
	// planned is every @plan command, by command name (plan.go).
	planned map[string]plannedOp
	// keys is every @key type's natural key, by type name (keys.go).
	keys map[string]*naturalKey
	// joinFields is every join's {type, field}, known before the types are
	// built: the names versionField leaves to them.
	joinFields map[[2]string]bool
	final      Final // Config.Final
	// reads is the types declared reads answer with (reads.go).
	reads readTypes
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

// administers marks root fields as the operators' (builder.operator).
func (b *builder) administers(fields ...string) {
	if b.operator == nil {
		b.operator = map[string]bool{}
	}
	for _, f := range fields {
		b.operator[f] = true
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
	b.registerFieldRules(cli)

	for _, agg := range reg.Aggregates {
		obj, err := b.objectFor(agg.Name, agg.NewState())
		if err != nil {
			return err
		}
		version := b.versionField(agg.Name)
		key, err := b.naturalKeyOf(agg.Name, agg.Key, agg.NewState())
		if err != nil {
			return err
		}
		aggGate, err := gate{key: key, roles: agg.ReadRoles, rules: agg.ReadAllow, fields: agg.FieldAllow, cli: cli, typ: agg.Name}.checked()
		if err != nil {
			return err
		}
		from := aggregateReader(cli, agg)
		b.gated("query", aggGate, true, lowerFirst(agg.Name), lowerFirst(agg.Name)+"s")
		if err := b.addQuery(lowerFirst(agg.Name), b.described(rootGet(obj, aggGate, len(agg.StatePII)+len(agg.StateSecret) == 0, from), "One "+agg.Name+" "+aggGate.byIdentity(), agg.Name)); err != nil {
			return err
		}
		name := agg.Name
		if err := b.addSub(lowerFirst(agg.Name)+"Changed", aggGate, b.described(b.docChanged(cli, obj, aggGate, version, from), "The "+agg.Name+" as it is now, null while it does not exist, then again on every change.", agg.Name)); err != nil {
			return err
		}
		for _, def := range agg.Commands {
			g, err := gate{key: key, roles: def.Roles, rules: def.Allow, cli: cli, typ: agg.Name}.checked()
			if err != nil {
				return fmt.Errorf("%s: %w", def.Name, err)
			}
			if err := b.mutation(cli, commandDef{def.Name, def.New, def.Required, def.Server, def.Plan}, g, aggregateState(cli, agg.Name), stateSource{agg.Name, obj, aggGate, from, true}); err != nil {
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
			if err := b.addSub(lowerFirst(name)+"sChanged", aggGate, b.described(b.listChanged(cli, obj, aggGate, aggQuery, narrow), "Every "+name+" matching a filter, then the whole list again on every change.", name)); err != nil {
				return err
			}
			if err := b.addPaged(cli, name, obj, aggGate, aggQuery, narrow); err != nil {
				return err
			}
			if err := b.addDelta(cli, name, obj, aggGate, narrow); err != nil {
				return err
			}
			if err := b.addSub(lowerFirst(name)+"sAdded", aggGate, b.listAdded(cli, name, obj, aggGate, narrow)); err != nil {
				return err
			}
		}
	}
	for _, rec := range reg.Records {
		obj, err := b.objectFor(rec.Name, rec.NewState())
		if err != nil {
			return err
		}
		key, err := b.naturalKeyOf(rec.Name, rec.Key, rec.NewState())
		if err != nil {
			return err
		}
		recGate, err := gate{key: key, roles: rec.ReadRoles, rules: rec.ReadAllow, fields: rec.FieldAllow, cli: cli, typ: rec.Name}.checked()
		if err != nil {
			return err
		}
		b.gated("query", recGate, true, lowerFirst(rec.Name), lowerFirst(rec.Name)+"s")
		// the write-only contract holds on the gateway exactly as it
		// does on the HTTP API: @secret reads back as a fingerprint
		recFrom := rowReader{secrets: rec.StateSecret, load: func(ctx context.Context, ns string, id uuid.UUID) (any, error) {
			return cli.Record(ctx, rec.Name, ns, id)
		}}
		if err := b.addQuery(lowerFirst(rec.Name), b.described(rootGet(obj, recGate, len(rec.StatePII)+len(rec.StateSecret) == 0, recFrom), "One "+rec.Name+" "+recGate.byIdentity(), rec.Name)); err != nil {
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
		if err := b.addSub(lowerFirst(rec.Name)+"sChanged", recGate, b.described(b.listChanged(cli, obj, recGate, recQuery, recNarrow), "Every "+rec.Name+" matching a filter, then the whole list again on every change.", rec.Name)); err != nil {
			return err
		}
		if err := b.addPaged(cli, rec.Name, obj, recGate, recQuery, recNarrow); err != nil {
			return err
		}
		if err := b.addDelta(cli, rec.Name, obj, recGate, recNarrow); err != nil {
			return err
		}
		for _, def := range rec.Commands {
			g, err := gate{key: key, roles: def.Roles, rules: def.Allow, cli: cli, typ: rec.Name}.checked()
			if err != nil {
				return fmt.Errorf("%s: %w", def.Name, err)
			}
			if err := b.mutation(cli, commandDef{def.Name, def.New, def.Required, def.Server, def.Plan}, g, recordState(cli, rec.Name), stateSource{rec.Name, obj, recGate, recFrom, false}); err != nil {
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
		entGate, err := gate{roles: p.EntityReadRoles, rules: p.EntityReadAllow, fields: p.EntityFieldAllow, cli: cli, typ: entity}.checked()
		if err != nil {
			return err
		}
		b.gated("query", entGate, true, lowerFirst(entity), lowerFirst(entity)+"s")
		entFrom := rowReader{load: func(ctx context.Context, ns string, id uuid.UUID) (any, error) {
			return cli.Entity(ctx, entity, ns, id)
		}}
		if err := b.addQuery(lowerFirst(entity), b.described(docGet(obj, entGate, len(p.PII) == 0, entFrom.load), "One "+entity+" by id.", entity)); err != nil {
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
		if err := b.addSub(lowerFirst(entity)+"sChanged", entGate, b.described(b.listChanged(cli, obj, entGate, entityQuery, entityNarrow), "Every "+entity+" matching a filter, then the whole list again on every change.", entity)); err != nil {
			return err
		}
		if err := b.addPaged(cli, entity, obj, entGate, entityQuery, entityNarrow); err != nil {
			return err
		}
		if err := b.addDelta(cli, entity, obj, entGate, entityNarrow); err != nil {
			return err
		}
		if err := b.addSub(lowerFirst(entity)+"Changed", entGate, b.described(b.docChanged(cli, obj, entGate, "", entFrom), "The "+entity+" as it is now, null while it does not exist, then again on every change.", entity)); err != nil {
			return err
		}
	}
	if err := b.declaredReads(cli); err != nil {
		return err
	}
	return b.seriesService(cli)
}

func lowerFirst(s string) string {
	if s == "" {
		return s
	}
	return strings.ToLower(s[:1]) + s[1:]
}
