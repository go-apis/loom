// Package loom is a schema-first event-sourcing runtime. Services declare
// their aggregates, commands, events, and reactions in a .loom schema;
// `loom generate` emits the typed code that this runtime executes. Nothing
// here uses reflection to route anything: the generated Registry is the
// single wiring point.
package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Command targets one aggregate instance in one namespace. Generated
// command structs embed CommandBase and implement LoomCommand with their
// schema name — no reflection anywhere on the dispatch path.
type Command interface {
	CommandTarget() (namespace string, aggregateID uuid.UUID)
	LoomCommand() string
}

// DomainEvent is implemented by generated event structs.
type DomainEvent interface {
	LoomEvent() string
}

// Events is the ordered list of event payloads returned by a command handler.
// The alias keeps handlers returning []DomainEvent source-compatible.
type Events = []DomainEvent

// Emit returns events and a nil error. It does not append or publish them.
// For no events use NoChange() or Emit(), not Emit(nil).
func Emit(events ...DomainEvent) (Events, error) { return events, nil }

// NoChange returns no events and a nil error when an aggregate command
// needs no state change. It does not undo mutations made by a record handler.
func NoChange() (Events, error) { return nil, nil }

// Commands is the ordered list of commands returned by a reaction or loop.
// The alias keeps handlers returning []Command source-compatible.
type Commands = []Command

// Issue returns commands and a nil error. It does not dispatch them.
// For no commands use Issue() or return nil, nil, not Issue(nil).
func Issue(commands ...Command) (Commands, error) { return commands, nil }

type CommandBase struct {
	AggregateID uuid.UUID `json:"aggregate_id"`
	Namespace   string    `json:"namespace"`
}

func (c CommandBase) CommandTarget() (string, uuid.UUID) {
	return c.Namespace, c.AggregateID
}

// Metadata travels with every event written in a unit of work.
// CorrelationID groups everything caused by one external trigger;
// CausationID names the immediate cause (a command dispatch or the event a
// policy/process reacted to).
type Metadata struct {
	CorrelationID string `json:"correlation_id,omitempty"`
	CausationID   string `json:"causation_id,omitempty"`
	Actor         string `json:"actor,omitempty"`
}

type metaKey struct{}

// WithMeta attaches metadata to the context for the next Dispatch.
func WithMeta(ctx context.Context, meta Metadata) context.Context {
	return context.WithValue(ctx, metaKey{}, meta)
}

func MetaFrom(ctx context.Context) Metadata {
	if m, ok := ctx.Value(metaKey{}).(Metadata); ok {
		return m
	}
	return Metadata{}
}

// Event is the stored envelope. Data holds the typed payload (a pointer to
// a generated event struct) after decode.
type Event struct {
	GlobalSeq     int64     `json:"global_seq"`
	Service       string    `json:"service"`
	Namespace     string    `json:"namespace"`
	AggregateType string    `json:"aggregate_type"`
	AggregateID   uuid.UUID `json:"aggregate_id"`
	Version       int       `json:"version"`
	Type          string    `json:"type"`
	SchemaVersion int       `json:"schema_version"`
	At            time.Time `json:"at"`
	Meta          Metadata  `json:"meta"`
	Data          any       `json:"data"`
	// Command is the command whose handling wrote the event, empty for
	// one no command wrote. Stored, not read back on the log's hot
	// paths: CompareFork reads it.
	Command string `json:"command,omitempty"`

	// raw is the decrypted-but-undecoded payload carried by the local log
	// read path (readLog). Runners decode lazily, per subscriber, so one
	// row of a type they don't subscribe to — undeclared, @retired, or
	// simply someone else's — cannot fail their batch. Never decode into
	// the shared *Event: the fan-out buffer hands the same pointer to
	// every runner concurrently (see Client.decodeEvent).
	raw []byte
	// key is the one that raw or Data was opened with, if it has @pii fields:
	// they must not be sealed under another one (pii_unit.go).
	key *dataKey
	// unkept is what a dead letter of the event cannot hold, and why (parkUndecoded).
	unkept string
	// is says which event it is (eventID), if its members do not (envelopeID), or not once a dead letter has left some out.
	is string
}

// ConflictError is returned when an append loses an optimistic-concurrency
// race: another unit wrote the aggregate version this unit expected to
// write. Retry the whole command against fresh state.
type ConflictError struct {
	AggregateType string
	AggregateID   uuid.UUID
	Version       int
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("loom: version conflict on %s/%s at version %d", e.AggregateType, e.AggregateID, e.Version)
}

// UnknownEventError is returned when a stored or delivered event has no
// registration. It is never silently skipped: runners count and surface it.
type UnknownEventError struct{ Type string }

func (e *UnknownEventError) Error() string {
	return fmt.Sprintf("loom: unknown event type %q", e.Type)
}

// ContractError is returned when a command handler emits an event its
// schema contract does not declare.
type ContractError struct {
	Command string
	Emitted string
}

func (e *ContractError) Error() string {
	return fmt.Sprintf("loom: command %s emitted undeclared event %s", e.Command, e.Emitted)
}

// AggregateState is implemented by generated aggregate state structs. Fold
// applies a typed event payload; unknown types are a bug in generated code
// and must error.
type AggregateState interface {
	Fold(eventType string, data any) error
}

// EntityState is implemented by generated read-model structs.
type EntityState interface {
	Fold(eventType string, data any) error
}

// --- Registry: the generated wiring ---

type Registry struct {
	Service     string
	Aggregates  []*AggregateDef
	Records     []*RecordDef
	Series      []*SeriesDef
	Events      []*EventDef
	Policies    []*ReactorDef
	Processes   []*ReactorDef
	Projections []*ProjectionDef
	Uploads     []*UploadDef
	Tables      []*TableDef
	Joins       []*JoinDef
	Enums       []*EnumDef
	// Settings is the values a person may change while the service
	// runs (settings.go).
	Settings  []*SettingDef
	Schedules []*ScheduleDef
	Types     []*TypeDef
	// Reads is the queries the schema declares beside the generated ones
	// (read.go).
	Reads []*ReadDef
}

// Rule is one @allow alternative from the schema: who may call an
// operation at the gateway, and on which rows. Caller pairs a caller
// attribute with the value it must have, and CallerIn one with the values
// it may have; Own pairs a field of the thing operated on (snake case)
// with the caller attribute it must equal; Where is what else the thing
// must satisfy (Condition). All of it must hold; an operation with several
// rules is allowed when any one holds. In-process Dispatch is not gated:
// the gateway enforces them (graphql.DefaultPolicy), and the runtime reads
// a command's only for an answer to an approval that names it
// (Approval.Command).
//
// Rules are values: conditions several operations share are a Go variable
// each of their Where lists appends, or a schema `scope`.
type Rule struct {
	Caller   map[string]string
	CallerIn map[string][]string
	Own      map[string]string
	Where    []Condition
}

// ScheduleDef mirrors a schema `schedule`: a command the service
// dispatches every Every, for as long as it runs (schedules.go).
type ScheduleDef struct {
	Name  string
	Every time.Duration
	// Daily has it due once a day at At past midnight UTC, and Every is a
	// day (daily.go).
	Daily   bool
	At      time.Duration
	Command string
	// New builds the command, addressed to the schedule's stream.
	New func() Command
	// Run, set in place of Command and New, is a function to call on
	// the interval: recurring work that is not a command (Client.Every,
	// Client.Daily).
	Run func(ctx context.Context) error
	// Doc — see AggregateDef.Doc.
	Doc string
}

// ScheduleTarget addresses a scheduled command: its namespace, and the
// stream id the schema gave (@id) or, when it gave none, the one derived
// from the service and the schedule's name — the same on every build,
// so a schedule keeps its stream. Generated registries call it.
func ScheduleTarget(service, schedule, namespace, id string) CommandBase {
	if id != "" {
		return CommandBase{Namespace: namespace, AggregateID: uuid.MustParse(id)}
	}
	return CommandBase{Namespace: namespace, AggregateID: uuid.NewSHA1(scheduleSpace, []byte(service+"/"+schedule))}
}

// scheduleSpace is the uuid v5 namespace of derived schedule stream ids.
var scheduleSpace = uuid.MustParse("7d0c9f5e-2b1a-4c3d-9e8f-6a5b4c3d2e1f")

// EnumDef mirrors a schema `enum`: the closed value set behind a
// generated named string type. The gateway serves these as real GraphQL
// enum types; the runtime treats the values as strings.
type EnumDef struct {
	Name   string
	Values []string
	// Doc is the `///` doc comment written above the enum in the schema.
	Doc string
}

// TypeDef mirrors a schema `type`: a named struct reused inside commands,
// events and state. The gateway serves it as a nested object and input.
type TypeDef struct {
	Name string
	// Required names the schema-required fields (snake case) — the
	// gateway serves exactly these as NonNull fields of the nested
	// input, as CommandDef.Required does for a command's top level. Go
	// value-ness can't say it: `[T]?` and `[T]` are both a plain slice.
	// The nested object's lists follow it too: a nil slice is [] for a
	// required list and null for any other. A field that is required and
	// nullable (`?!`) is not named: GraphQL has no such field, and null is
	// a value of it.
	Required []string
	// Doc and FieldDocs — see AggregateDef.Doc.
	Doc       string
	FieldDocs map[string]string
}

// JoinDef is a schema-declared gateway edge between entities (`join` in
// the DSL). The runtime ignores these — the GraphQL gateway wires them
// into resolvers when it composes services, erroring if the target
// entity isn't mounted.
type JoinDef struct {
	OnEntity string // the entity the field hangs off
	Field    string
	Service  string // owning service of the target; "" = same service
	Entity   string // target entity
	List     bool
	// Via: single joins follow this local field to the target's row id;
	// list joins collect target rows whose Via field equals this row's id.
	Via string
}

// TableDef backs an @table entity: the read model lives in its own typed
// table (one real column per state field) instead of the shared jsonb doc
// table. Generated code owns the shape — DDL, columns, and the typed value
// extractor — so the runtime never reflects.
type TableDef struct {
	Entity string
	// Name is the SQL table name (loom_t_<service>_<entity>).
	Name string
	// DDL is the full CREATE TABLE IF NOT EXISTS statement, also written to
	// loomgen/tables_gen.sql for review. Migrate executes it and then diffs
	// live columns against Columns (additive only, never a drop).
	DDL string
	// Columns lists the state columns in order, excluding the meta columns
	// (service, namespace, id, updated_at).
	Columns []TableColumn
	// Values extracts the column values from the entity state, aligned with
	// Columns. JSON-typed columns are pre-marshaled via JSONValue.
	Values func(state EntityState) []any
	// Indexes lists the secondary indexes declared on this table, in
	// declared order. Also written to loomgen/tables_gen.sql for review.
	Indexes []TableIndex
}

type TableColumn struct {
	// Name is both the column name and the state field's json name.
	Name string
	// Type is the Postgres type as written in the DDL (bigint, text, uuid,
	// timestamptz, double precision, boolean, jsonb).
	Type string
}

// TableIndex is a secondary index declared on a @table entity (SDL `index`).
type TableIndex struct {
	Name string
	// DDL is the full CREATE INDEX CONCURRENTLY IF NOT EXISTS statement.
	// CONCURRENTLY cannot run inside a transaction, so Migrate issues it on
	// its own connection after the migration commits.
	DDL string
}

// JSONValue marshals a jsonb-column value explicitly, so strings and byte
// slices are never mistaken for pre-encoded JSON by the driver. A marshal
// error is returned as the value itself: the write then fails loudly and
// the runner retries — never a silent drop.
func JSONValue(v any) any {
	raw, err := json.Marshal(v)
	if err != nil {
		return errorf("loom: JSONValue: %w", err)
	}
	return json.RawMessage(raw)
}

// SeriesRow is implemented by generated series row structs.
type SeriesRow interface {
	LoomSeries() string
}

// SeriesDef backs a `series`: append-only time-series observations in a
// typed per-series table. Rows never touch the log, the outbox, or the
// global sequence — AppendSeries, and SeriesAppend in a Dispatch, write them
// directly with ON CONFLICT DO NOTHING on the identity columns, so
// re-appending a batch converges.
// Unlike @table read models, series data is NOT rebuildable: the table
// is the only copy.
type SeriesDef struct {
	Name string
	// Table is the SQL table name (loom_s_<service>_<series>).
	Table string
	// DDL is the full CREATE TABLE IF NOT EXISTS statement, also written
	// to loomgen/tables_gen.sql for review.
	DDL string
	// Time is the timestamp column rows are ranged, bucketed, and (on
	// TimescaleDB) partitioned on.
	Time string
	// Dims are the dimension columns in declared order — the filter and
	// group axes.
	Dims []string
	// Keys are the identity columns when @key overrides the dims; empty
	// means identity is (Dims, Time).
	Keys []string
	// RetainDays (@retain) is how long rows are kept; 0 is forever.
	RetainDays int
	// CompressDays (@compress) is the chunk age past which TimescaleDB
	// compresses the series. Requires empty Keys. Zero leaves compression unmanaged.
	CompressDays int
	// Rollups (@rollup) are the bucket units ("hour", "day") kept as
	// continuous aggregates on TimescaleDB. Requires empty Keys. Other engines read raw rows.
	Rollups []string
	// PartitionDDL is the CREATE TABLE in its range-partitioned form,
	// the one Migrate uses on plain Postgres when RetainDays > 0.
	PartitionDDL string
	// Columns lists every declared column in order, excluding the meta
	// columns (service, namespace).
	Columns []TableColumn
	// Required names the schema-required fields (snake case) — the
	// gateway serves exactly these as NonNull append inputs.
	Required []string
	New      func() SeriesRow
	// Values extracts the column values from a row, aligned with Columns.
	Values func(row SeriesRow) []any
}

// IdentityColumns returns the columns (before the time column) that
// identify a row: Keys when declared, Dims otherwise.
func (d *SeriesDef) IdentityColumns() []string {
	if len(d.Keys) > 0 {
		return d.Keys
	}
	return d.Dims
}

type AggregateDef struct {
	Name          string
	SnapshotEvery int // 0 = disabled
	// StateShape is the generated fingerprint of the state's fields and
	// their types. A snapshot is loaded only if it was written with the
	// same one; any other is ignored and the stream folded from its
	// events. Empty in code generated before it existed: the Go type of
	// the state is fingerprinted instead.
	StateShape string
	// VerifyReplay opts this aggregate into operator-initiated verification.
	// Its state factory, folds, upcasters and JSON codecs must be pure.
	VerifyReplay bool
	// StatePII names state fields encrypted at rest in snapshots.
	StatePII []string
	// StateSecret names @secret state fields: sealed like StatePII, and
	// additionally redacted to a fingerprint on every HTTP read. Always a
	// subset of StatePII.
	StateSecret []string
	NewState    func() AggregateState
	Commands    []*CommandDef
	// FormerRecord names the record this aggregate was before, whose
	// state its streams take over (record_migration.go). Nil for an
	// aggregate that never was one.
	FormerRecord *FormerRecord
	// Look (@loop) is the aggregate's look: called for each live
	// instance, which it reads with LookingAt(ctx), at least every
	// LoopEvery and sooner when an event arrives for it (loop.go,
	// looprun.go). Nil for an aggregate with no loop.
	Look func(ctx context.Context) ([]Command, error)
	// Version (@v) is the version of Look, at which new instances begin. 0 is a
	// loop that declares none, which is version 1.
	Version int
	// Looks holds the look of every version that this build carries, Look too.
	// Nil for a loop that declares no version.
	Looks map[int]LookFunc
	// Migrations are the registered moves of an instance between versions.
	Migrations []LoopMigrationDef
	// Deadlines are the waits a @loop aggregate declares on its own
	// state, kept by loom (DeadlineDef).
	Deadlines []DeadlineDef
	// Agents are the agent steps a @loop aggregate declares, each asked
	// of Mesh by its look (AgentDef, agent.go).
	Agents []AgentDef
	// Resources are the external resources declared by a @loop aggregate.
	Resources []ResourceDef
	// Parent is the aggregate whose look supervises this one's
	// instances (@supervised_by), nil for none.
	Parent *ParentDef
	// ReadRoles (@role on the aggregate block) gates the generated
	// GraphQL reads — the singular get and its Changed subscription.
	ReadRoles []string
	// Key (@key on the aggregate block) names the state fields that also
	// address it: Client.ResolveKey maps their values to its id, read from
	// its @table mirror.
	Key []string
	// ReadAllow (@allow on the block) gates the same reads by rule.
	ReadAllow []Rule
	// FieldAllow (@allow on a state field) says which callers are shown
	// each field named, by snake-case name, and on which rows; a field
	// not named is shown to whoever reads the record.
	FieldAllow map[string][]Rule
	// Doc is the `///` doc comment written directly above the
	// declaration in the schema, and FieldDocs the doc comments above
	// its state fields (snake case names). The gateway serves them as
	// descriptions, which is what its MCP tools search and show; the
	// runtime never reads them.
	Doc       string
	FieldDocs map[string]string
	// ArchiveDays (@archive) sets a minimum event age in whole days. Zero
	// means no explicit policy. A @loop must have completed and its last
	// event must also be old enough. Archiving never deletes history.
	ArchiveDays int
}

// ResourceDef is the registry definition of a loop resource.
type ResourceDef struct {
	Name         string
	Driver       string
	StartTimeout time.Duration
	StopTimeout  time.Duration
	// Versions (@in) are the loop's versions that it belongs to; nil is all.
	Versions []int
}

// JSON is a schema's `json` field: any JSON value as it was written, so its
// numbers keep every digit. Nil is null. Decode it with a json.Decoder that
// uses UseNumber to read those numbers whole.
type JSON = json.RawMessage

type CommandDef struct {
	Name  string
	New   func() Command
	Emits []string // the contract: the only event types Handle may return
	// PII names payload fields sealed wherever the command rests (timers,
	// batch items).
	PII []string
	// Roles (@role) gates the command at the GraphQL gateway: the caller
	// must hold one of these roles in the target namespace. In-process
	// Dispatch and the service's own HTTP API are not gated. With Allow, it
	// also says who may answer an approval that names the command
	// (Approval.Command), however they answer.
	Roles []string
	// Allow (@allow) gates the command at the gateway by rule; beside
	// Roles, both must pass.
	Allow []Rule
	// Plan (@plan): at the gateway the command is planned, not run —
	// see Client.Plan. In-process Dispatch runs it as any other.
	Plan bool
	// Required names the schema-required payload fields (snake case) —
	// the gateway serves exactly these as NonNull inputs, matching the
	// emitted SDL. Go value-ness can't say it: optional strings and
	// required strings are both plain `string`.
	Required []string
	// Server names the payload fields (@server, snake case) that no client
	// supplies: the gateway leaves them out of the command's input. The
	// deployment fills them in (graphql.Mutation.Prepare); a caller of
	// Dispatch or of the service's own HTTP API is trusted to.
	Server []string
	// Doc and FieldDocs (payload fields) — see AggregateDef.Doc.
	Doc       string
	FieldDocs map[string]string
	// SchemaVersion (@v) is the shape a stored command (timer, batch
	// item, plan) is written with; 0 reads as 1.
	SchemaVersion int
	// Upcasts maps a version to the hop that lifts a stored command of
	// that version one version forward (raw JSON in, raw JSON out). A
	// stored command behind SchemaVersion is lifted before it is decoded;
	// one no hop can lift is a loud UpcastError, and Migrate refuses while
	// any such row is stored.
	Upcasts map[int]UpcastFunc
	Handle  func(ctx context.Context, state AggregateState, cmd Command) ([]any, error)
}

// RecordDef backs state-of-record objects that are NOT event-sourced
// (ledgers, balances, accumulators): commands mutate state directly and the
// state row is the source of truth. Handlers may still emit events — they
// land in the log as announcements (projections, processes, outbox all see
// them) but never rebuild the record.
type RecordDef struct {
	Name string
	// StatePII names state fields encrypted at rest in the record row.
	StatePII []string
	// StateSecret names @secret state fields — see AggregateDef.StateSecret.
	StateSecret []string
	NewState    func() any
	Commands    []*RecordCommandDef
	// ReadRoles — see AggregateDef.ReadRoles; covers get, list, and the
	// list subscription.
	ReadRoles []string
	// Key — see AggregateDef.Key; read from the record rows.
	Key []string
	// ReadAllow — see AggregateDef.ReadAllow.
	ReadAllow []Rule
	// FieldAllow — see AggregateDef.FieldAllow.
	FieldAllow map[string][]Rule
	// Doc and FieldDocs — see AggregateDef.Doc.
	Doc       string
	FieldDocs map[string]string
}

type RecordCommandDef struct {
	Name  string
	New   func() Command
	Emits []string
	PII   []string
	// Roles — see CommandDef.Roles.
	Roles []string
	// Allow — see CommandDef.Allow.
	Allow []Rule
	// Plan — see CommandDef.Plan.
	Plan bool
	// Required — see CommandDef.Required.
	Required []string
	// Server — see CommandDef.Server.
	Server []string
	// Doc and FieldDocs — see CommandDef.Doc.
	Doc       string
	FieldDocs map[string]string
	// SchemaVersion and Upcasts — see CommandDef.SchemaVersion.
	SchemaVersion int
	Upcasts       map[int]UpcastFunc
	Handle        func(ctx context.Context, state any, cmd Command) ([]any, error)
}

type EventDef struct {
	Name          string
	SchemaVersion int
	Publish       bool
	Service       string // owning service; empty = local
	// Retired (@retired) marks an event that still decodes — stored rows
	// replay and decode-skip — but can never be produced or subscribed
	// to again.
	// Validate rejects it in emits, `on` subscriptions, and upcasts; it
	// stays in the registry so Migrate's unknown-type check passes and
	// old rows decode-skip cleanly instead of failing every reader.
	Retired bool
	Aliases []string
	// PII names payload fields encrypted at rest in the log.
	PII []string
	New func() any
	// Upcasts maps a schema version to the hop that lifts a payload of
	// that version one version forward (raw JSON in, raw JSON out). decode
	// chains hops until SchemaVersion. Declaring any upcast makes version
	// handling strict for this event: a stored version with no path to
	// current is a loud UpcastError, never a silent zero-value fold.
	Upcasts map[int]UpcastFunc
}

// UpcastFunc is one hand-written migration hop: the payload JSON of one
// schema version in, the payload JSON of the next version out.
type UpcastFunc func(data []byte) ([]byte, error)

// UpcastError is returned when a stored event cannot be lifted to the
// registry's current schema version — a missing hop, a failing hop, or a
// stored version newer than the registry (deploy skew).
type UpcastError struct {
	Type   string
	Stored int // the stored schema_version
	At     int // the hop that failed or is missing (Stored > current: 0)
	To     int // the registry's current version
	Err    error
}

func (e *UpcastError) Error() string {
	switch {
	case e.Err != nil:
		return fmt.Sprintf("loom: upcast %s v%d→v%d (stored v%d, current v%d): %v", e.Type, e.At, e.At+1, e.Stored, e.To, e.Err)
	case e.Stored > e.To:
		return fmt.Sprintf("loom: stored %s is v%d but this registry only knows v%d — deploy skew?", e.Type, e.Stored, e.To)
	default:
		return fmt.Sprintf("loom: no upcast lifts %s from v%d (stored v%d, current v%d)", e.Type, e.At, e.Stored, e.To)
	}
}

func (e *UpcastError) Unwrap() error { return e.Err }

// ReactorDef backs both policies (in-transaction, local events only) and
// processes (async, checkpointed on the local log or dedup'd off the bus).
type ReactorDef struct {
	Name   string
	Events []string
	// Subs carries the per-subscription dispatch contracts — the same
	// lists the generated React enforces — so the console can draw the
	// full topology at runtime.
	Subs []SubscriptionDef
	// Effects are the declared journaled external calls this process may
	// perform via loom.Once (processes only).
	Effects []string
	// IdempotentEffects are the declared effects marked `@idempotent`: safe
	// to repeat, so a claim a crash left running re-runs instead of
	// parking in doubt.
	IdempotentEffects []string
	// From is where a process with no checkpoint row starts: FromHead
	// (the default, and what "" means) or FromOrigin. Start seeds the
	// checkpoint of a from-head process at the log's head before its
	// runner can step, so a newly deployed process reacts to what
	// happens next and not to the service's whole history. A process
	// that has checkpointed before is never re-seeded.
	From string
	// Retry (@retry) is a process's durable retry policy: nil keeps the
	// fixed in-process attempts and then parks. Set, a reaction that
	// exhausts its in-process attempts is re-armed as a durable timer
	// instead of parking — see RetryPolicy.
	Retry *RetryPolicy
	React func(ctx context.Context, evt *Event) ([]Command, error)
	// Version (@v) is the version of React, at which new deliveries to a process
	// begin. 0 is a process that declares none, which is version 1.
	Version int
	// Carried are the reactions of the other versions that this build carries.
	Carried []ReactionDef
}

// RetryPolicy is a process's `@retry(max, min..max)`: once a reaction
// exhausts its immediate in-process attempts, it is re-fired from a
// durable loom_timers row up to Max more times, each after a backoff
// drawn from [Min, MaxBackoff] (exponential with full jitter, capped at
// MaxBackoff). Only when the Max-th durable attempt fails does the event
// park to dead letters.
type RetryPolicy struct {
	Max        int
	Min        time.Duration
	MaxBackoff time.Duration
}

// Start positions for ReactorDef.From, mirroring the schema's
// @from(head) / @from(origin).
const (
	FromHead   = "head"
	FromOrigin = "origin"
)

type SubscriptionDef struct {
	Event      string
	Dispatches []string
}

type ProjectionDef struct {
	Name   string
	Events []string
	Entity string
	// PII names entity state fields encrypted at rest in the read model.
	PII      []string
	NewState func() EntityState
	// EntityID picks the read-model row an event lands in; generated code
	// defaults to the event's aggregate id, or the `key(field)` payload
	// field for keyed subscriptions.
	EntityID func(evt *Event) uuid.UUID
	// Fold, when set (@fold projections), replaces the state's generated
	// assignment fold with the hand-written one wired through Impl.
	Fold func(state EntityState, evt *Event) error
	// ShadowFold opts this projection into EvaluateShadow. It must be a pure,
	// deterministic alternative operating on fresh NewState instances.
	ShadowFold func(state EntityState, evt *Event) error
	// EntityReadRoles (@role on the entity block, denormalized onto every
	// projection feeding it) gates the entity's generated GraphQL reads —
	// get, list, and both Changed subscriptions.
	EntityReadRoles []string
	// EntityReadAllow (@allow on the entity block) gates the same reads
	// by rule.
	EntityReadAllow []Rule
	// EntityFieldAllow — see AggregateDef.FieldAllow.
	EntityFieldAllow map[string][]Rule
	// EntityDoc and EntityFieldDocs are the entity's doc and its state
	// fields' docs, denormalized like EntityReadRoles — see
	// AggregateDef.Doc.
	EntityDoc       string
	EntityFieldDocs map[string]string
}

func (r *Registry) aggregateDef(name string) *AggregateDef {
	for _, agg := range r.Aggregates {
		if agg.Name == name {
			return agg
		}
	}
	return nil
}

func (r *Registry) recordDef(name string) *RecordDef {
	for _, rec := range r.Records {
		if rec.Name == name {
			return rec
		}
	}
	return nil
}

func (r *Registry) aggregateForCommand(cmdName string) (*AggregateDef, *CommandDef) {
	for _, agg := range r.Aggregates {
		for _, c := range agg.Commands {
			if c.Name == cmdName {
				return agg, c
			}
		}
	}
	return nil, nil
}

func (r *Registry) recordForCommand(cmdName string) (*RecordDef, *RecordCommandDef) {
	for _, rec := range r.Records {
		for _, c := range rec.Commands {
			if c.Name == cmdName {
				return rec, c
			}
		}
	}
	return nil, nil
}

func (r *Registry) tableFor(entity string) *TableDef {
	for _, t := range r.Tables {
		if t.Entity == entity {
			return t
		}
	}
	return nil
}

func (r *Registry) seriesDef(name string) *SeriesDef {
	for _, s := range r.Series {
		if s.Name == name {
			return s
		}
	}
	return nil
}

func (r *Registry) eventDef(name string) *EventDef {
	for _, e := range r.Events {
		if e.Name == name {
			return e
		}
		for _, a := range e.Aliases {
			if a == name {
				return e
			}
		}
	}
	if name == SettingChangedEvent {
		return settingChangedDef
	}
	return nil
}
