// Package schema is the compiled Loom schema: the language-neutral model
// behind the .loom SDL. It is authoring-shaped — hand-written schemas are
// the source of truth and `loom generate` consumes this form.
package schema

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/mediatype"
)

const Version = 2

type Schema struct {
	Loom        int           `yaml:"loom" json:"loom"`
	Service     string        `yaml:"service" json:"service"`
	Aggregates  []*Aggregate  `yaml:"aggregates,omitempty" json:"aggregates,omitempty"`
	Records     []*Record     `yaml:"records,omitempty" json:"records,omitempty"`
	Entities    []*Entity     `yaml:"entities,omitempty" json:"entities,omitempty"`
	Series      []*Series     `yaml:"series,omitempty" json:"series,omitempty"`
	Events      []*Event      `yaml:"events,omitempty" json:"events,omitempty"`
	Policies    []*Reactor    `yaml:"policies,omitempty" json:"policies,omitempty"`
	Processes   []*Reactor    `yaml:"processes,omitempty" json:"processes,omitempty"`
	Projections []*Projection `yaml:"projections,omitempty" json:"projections,omitempty"`
	Schedules   []*Schedule   `yaml:"schedules,omitempty" json:"schedules,omitempty"`
	Types       []*NamedType  `yaml:"types,omitempty" json:"types,omitempty"`
	Enums       []*Enum       `yaml:"enums,omitempty" json:"enums,omitempty"`
	Settings    []*Setting    `yaml:"settings,omitempty" json:"settings,omitempty"`
	Reads       []*Read       `yaml:"reads,omitempty" json:"reads,omitempty"`
}

// Setting is a value the service's behaviour reads and a person may
// change while it runs, per namespace:
//
//	/// How many builds run at once.
//	setting build_cap: int @default(2)
//
// It has a type and a default, and every change to it is kept with who
// made it, when, why and what it was before.
type Setting struct {
	Name string `yaml:"name" json:"name"`
	// File is the path of the .loom source that declares it; empty for a
	// lone unnamed source. Absent from the artifacts.
	File string `yaml:"-" json:"-"`
	// Doc — see Aggregate.Doc.
	Doc string `yaml:"doc,omitempty" json:"-"`
	// Type is string, int, bool, float, or the name of an enum.
	Type string `yaml:"type" json:"type"`
	// Default is the value as written in @default(...); empty with
	// HasDefault false is the type's zero.
	Default    string `yaml:"default,omitempty" json:"default,omitempty"`
	HasDefault bool   `yaml:"has_default,omitempty" json:"has_default,omitempty"`
}

// DefaultValue is the setting's default as a Go value of its type:
// string (an enum's too), int64, bool or float64.
func (st *Setting) DefaultValue() (any, error) {
	if !st.HasDefault {
		switch st.Type {
		case "int":
			return int64(0), nil
		case "bool":
			return false, nil
		case "float":
			return float64(0), nil
		}
		return "", nil
	}
	switch st.Type {
	case "int":
		n, err := strconv.ParseInt(st.Default, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("setting %s: @default(%s) is not an int", st.Name, st.Default)
		}
		return n, nil
	case "bool":
		switch st.Default {
		case "true":
			return true, nil
		case "false":
			return false, nil
		}
		return nil, fmt.Errorf("setting %s: @default(%s) is not true or false", st.Name, st.Default)
	case "float":
		f, err := strconv.ParseFloat(st.Default, 64)
		if err != nil {
			return nil, fmt.Errorf("setting %s: @default(%s) is not a number", st.Name, st.Default)
		}
		return f, nil
	}
	return st.Default, nil
}

type Aggregate struct {
	Name string `yaml:"name" json:"name"`
	// Doc is the `///` doc comment written directly above the
	// declaration in the .loom source: what the gateway and its MCP
	// tools tell a caller it is. Plain `//` comments are notes and never
	// land here. It is prose, not contract — absent from the JSON
	// artifacts.
	Doc      string `yaml:"doc,omitempty" json:"-"`
	Snapshot int    `yaml:"snapshot,omitempty" json:"snapshot,omitempty"` // every N events; 0 = disabled
	// Table (@table) materializes the aggregate's state (minus @pii
	// fields) into a typed per-aggregate table, written in the same
	// transaction as the events — a queryable state mirror with no
	// projection lag and no entity+projection boilerplate.
	Table bool `yaml:"table,omitempty" json:"table,omitempty"`
	// Key (@key(site, number)) names the state fields that also address the
	// aggregate: the gateway maps their values to its id on the server, for
	// the singular get, its Changed subscription and the commands. It needs
	// @table, whose mirror is what the lookup reads.
	Key []string `yaml:"key,omitempty" json:"key,omitempty"`
	// Loop (@loop) gives the aggregate TYPE one recurring look, driven by
	// the service-wide Look interface's method for it: loom calls it on
	// an interval and waits between calls, built in, so an implementation
	// never hand-rolls the wait the way a process does with NotYet and
	// @retry. One loop per aggregate type, not per instance — see
	// ADR 0012.
	Loop bool `yaml:"loop,omitempty" json:"loop,omitempty"`
	// Version (@v on a @loop aggregate) is the version that new instances
	// begin at. 0 is a loop that declares no version, which is version 1 with
	// unversioned generated names (ADR 0022).
	Version int `yaml:"version,omitempty" json:"version,omitempty"`
	// Looks (`look @v(n)`) are the other versions whose look the build carries,
	// for the instances that began at them. One may be above Version.
	Looks []int `yaml:"looks,omitempty" json:"looks,omitempty"`
	// Migrations (`migrate @from(a) @to(b)`) are the registered moves of an
	// instance between versions.
	Migrations []Migration `yaml:"migrations,omitempty" json:"migrations,omitempty"`
	// Deadlines (`deadline <name> after <d> while <field> in (...)`, on a
	// @loop aggregate) are waits loom keeps itself: started when the
	// state enters one of the values, ended when it leaves, told to the
	// look once when it expires.
	Deadlines []*Deadline `yaml:"deadlines,omitempty" json:"deadlines,omitempty"`
	// Agents (`agent <name> { kind: "<kind>", deadline: <d> }`, on a
	// @loop aggregate) are agent steps its look asks of Mesh: a job of
	// the kind, waited on until the deadline.
	Agents []*Agent `yaml:"agents,omitempty" json:"agents,omitempty"`
	// Resources are the external resources declared by a @loop aggregate.
	Resources []Resource `yaml:"resources,omitempty" json:"resources,omitempty"`
	// SupervisedBy (`@supervised_by(Parent, field)` on a @loop aggregate)
	// names the @loop aggregate whose look supervises this one's
	// instances, and the state field holding the parent's id: a child
	// that is parked, finishes or has a wait run out is told to its
	// parent's look.
	SupervisedBy *Supervisor `yaml:"supervised_by,omitempty" json:"supervised_by,omitempty"`
	State        *Payload    `yaml:"state" json:"state"`
	Commands     []*Command  `yaml:"commands,omitempty" json:"commands,omitempty"`
	// Events names the events declared inside the aggregate's block, in
	// the order written. The state folds every one that is not @retired
	// as well as every event a command emits, so an event keeps its fold
	// after the last command that emitted it is gone: its stored rows
	// still replay as they did (ADR 0016).
	Events  []string  `yaml:"events,omitempty" json:"events,omitempty"`
	Uploads []*Upload `yaml:"uploads,omitempty" json:"uploads,omitempty"`
	// ReadRoles (@role) gates the aggregate's generated READS at the
	// GraphQL gateway — the singular get and its Changed subscription:
	// the caller must hold one of these roles in the target namespace.
	// Commands carry their own per-command @role.
	ReadRoles []string `yaml:"read_roles,omitempty" json:"read_roles,omitempty"`
	// ReadAllow (@allow) gates the same generated reads by rule — see
	// Rule. A list read is narrowed to the rows the caller's rule owns.
	ReadAllow []*Rule `yaml:"read_allow,omitempty" json:"read_allow,omitempty"`
	// ArchiveDays (@archive) sets a minimum event age in whole days. Zero
	// means no explicit policy. A @loop must have completed and its last
	// event must also be old enough. Archiving never deletes history: the instance's events stay restorable.
	ArchiveDays int `yaml:"archive_days,omitempty" json:"archive_days,omitempty"`
}

// MaxArchiveDays is the longest @archive duration: the most whole days a
// time.Duration can hold (106751).
const MaxArchiveDays = int(time.Duration(1<<63-1) / (24 * time.Hour))

// ParseArchive reads an @archive duration: a whole, positive number of
// days with a d suffix ("90d"), at most MaxArchiveDays. Unlike
// ParseRetain it takes no weeks, hours or bare counts.
func ParseArchive(s string) (int, error) {
	s = strings.TrimSpace(strings.ToLower(s))
	num, ok := strings.CutSuffix(s, "d")
	if !ok || num == "" || strings.Trim(num, "0123456789") != "" {
		return 0, fmt.Errorf("@archive: bad duration %q (want whole days, e.g. 90d)", s)
	}
	n, err := strconv.Atoi(num)
	if err != nil || n > MaxArchiveDays {
		return 0, fmt.Errorf("@archive: duration %q is too long (at most %dd)", s, MaxArchiveDays)
	}
	if n < 1 {
		return 0, fmt.Errorf("@archive: duration %q must be at least 1d", s)
	}
	return n, nil
}

// Upload declares a resumable file upload whose lifecycle dispatches the
// enclosing aggregate/record's commands: OnStarted (optional) when the
// session is created, OnUploaded (required) when storage reports the
// object finalized. Each referenced command must have exactly one
// payload field, required and typed `file`, which loom fills.
// Rule is one @allow alternative: who may call an operation, in terms
// of the caller's attributes and of what the operation touches.
//
//	command RenameProject @allow(kind: admin) @allow(kind: session, project_id: caller.project)
//
// Caller pairs an attribute of the caller with the value it must have
// (kind: session). Own pairs a field of the thing operated on with the
// caller attribute it must equal (project_id: caller.project) — the
// field read from the stored state, and for a command from its payload
// too. CallerIn is Caller with several values that will do
// (kind in [admin, staff]), and Where is what else the stored state must
// satisfy. Every part of a rule must hold; an operation with several rules
// is allowed when any one holds. Attribute names and values are the
// deployment's: loom compares strings, nothing more.
//
// A `scope` of the .loom source has no trace here: each rule that uses one
// carries its conditions.
type Rule struct {
	Caller   map[string]string   `yaml:"caller,omitempty" json:"caller,omitempty"`
	Own      map[string]string   `yaml:"own,omitempty" json:"own,omitempty"`
	CallerIn map[string][]string `yaml:"caller_in,omitempty" json:"caller_in,omitempty"`
	Where    []*Condition        `yaml:"where,omitempty" json:"where,omitempty"`
}

// The comparisons of a Condition.
const (
	OpEq       = "eq"       // this.status: open
	OpIn       = "in"       // this.status in [open, held], this.region in caller.regions
	OpContains = "contains" // this.tags contains urgent
	OpBlank    = "blank"    // this.closed_at blank
)

// Condition is one thing a rule asks of the row: how a field of it compares
// with literal Values, with one of the caller's attributes (Attr) or with
// the caller's list of that name in the row's namespace (List) — or, with
// Related, that a related row exists. Not turns it round.
type Condition struct {
	Field   string   `yaml:"field,omitempty" json:"field,omitempty"`
	Op      string   `yaml:"op,omitempty" json:"op,omitempty"`
	Not     bool     `yaml:"not,omitempty" json:"not,omitempty"`
	Values  []string `yaml:"values,omitempty" json:"values,omitempty"`
	Attr    string   `yaml:"attr,omitempty" json:"attr,omitempty"`
	List    string   `yaml:"list,omitempty" json:"list,omitempty"`
	Related *Related `yaml:"related,omitempty" json:"related,omitempty"`
}

// Related is a row of another entity, @table aggregate or record of the
// same service and namespace:
//
//	exists Grant(depot_id: this.depot_id, status: active)
//
// On pairs a field of it with the field of the first row it equals; Where is
// what else it must satisfy.
type Related struct {
	Entity string            `yaml:"entity" json:"entity"`
	On     map[string]string `yaml:"on,omitempty" json:"on,omitempty"`
	Where  []*Condition      `yaml:"where,omitempty" json:"where,omitempty"`
}

type Upload struct {
	Name       string `yaml:"name" json:"name"`
	OnStarted  string `yaml:"on_started,omitempty" json:"on_started,omitempty"`
	OnUploaded string `yaml:"on_uploaded" json:"on_uploaded"`
	// MaxBytes is the largest file the upload takes; 0 sets no limit.
	MaxBytes int64 `yaml:"max_bytes,omitempty" json:"max_bytes,omitempty"`
	// MediaTypes are the types of file it takes, told from the stored
	// bytes; empty takes any.
	MediaTypes []string `yaml:"media_types,omitempty" json:"media_types,omitempty"`
}

type Command struct {
	Name string `yaml:"name" json:"name"`
	// Doc is the `///` doc comment written directly above the
	// declaration in the .loom source: what the gateway and its MCP
	// tools tell a caller it is. Plain `//` comments are notes and never
	// land here. It is prose, not contract — absent from the JSON
	// artifacts.
	Doc     string   `yaml:"doc,omitempty" json:"-"`
	Payload *Payload `yaml:"payload,omitempty" json:"payload,omitempty"`
	// Emits is a contract: the only events the handler may return.
	Emits []string `yaml:"emits" json:"emits"`
	// Roles (@role) gates the command at the GraphQL gateway: the caller
	// must hold one of these roles in the target namespace. Role names
	// are deployment-defined — loom compares strings, nothing more.
	// In-process Dispatch and the service's own HTTP API are not gated;
	// they stay behind trusted middleware.
	Roles []string `yaml:"roles,omitempty" json:"roles,omitempty"`
	// Allow (@allow) gates the command at the gateway by rule — see
	// Rule. Beside @role, both must pass.
	Allow []*Rule `yaml:"allow,omitempty" json:"allow,omitempty"`
	// Plan (@plan) marks a command a caller must see the effect of
	// before causing it: at the gateway the mutation runs nothing and
	// answers a plan — what the command would emit — and the plan's id
	// runs it (runPlan), once, while its target is unchanged. In-process
	// Dispatch is not held back.
	Plan bool `yaml:"plan,omitempty" json:"plan,omitempty"`
	// Version (@v) is the command's schema version, default 1. A command
	// loom stores to run later — a timer, a batch item, a plan — is
	// written with it, and read back through Upcasts when it is behind.
	Version int `yaml:"version,omitempty" json:"version,omitempty"`
	// Upcasts lists the versions a stored command can be lifted FROM
	// (`upcast X @from(n)`, the event syntax): each n names a hand-written
	// hop n → n+1, run when a stored command is read to run.
	Upcasts []int `yaml:"upcasts,omitempty" json:"upcasts,omitempty"`
}

type Event struct {
	Name string `yaml:"name" json:"name"`
	// File is the path of the .loom source that declares it (for a foreign
	// event with no consume block, the first that names it), as the
	// parser was given it; empty for a lone unnamed source. loom generate
	// names the generated file after it. It is where, not contract —
	// absent from the artifacts.
	File    string `yaml:"-" json:"-"`
	Service string `yaml:"service,omitempty" json:"service,omitempty"` // set = consumed foreign event
	Publish bool   `yaml:"publish,omitempty" json:"publish,omitempty"`
	Version int    `yaml:"version,omitempty" json:"version,omitempty"` // schema version, default 1
	// Retired (@retired) keeps the declaration alive purely so stored rows
	// still decode: the event can never be emitted, subscribed to, or
	// upcast again (Validate enforces all three). Deleting the
	// declaration instead would leave undecodable rows in the log —
	// which Migrate now refuses outright.
	Retired bool     `yaml:"retired,omitempty" json:"retired,omitempty"`
	Aliases []string `yaml:"aliases,omitempty" json:"aliases,omitempty"`
	// Upcasts lists the versions this event can be lifted FROM (`upcast X
	// @from(n)`): each n names a hand-written hop n → n+1 run at decode
	// time when a stored row's schema_version is behind. Declaring any
	// upcast makes version handling strict for this event — undecodable
	// old versions become loud errors instead of silent zero-value folds.
	Upcasts []int    `yaml:"upcasts,omitempty" json:"upcasts,omitempty"`
	Payload *Payload `yaml:"payload,omitempty" json:"payload,omitempty"`
}

// Record is state-of-record persistence without event sourcing (ledgers,
// balances): commands mutate state directly; emitted events are
// announcements into the log, never a rebuild source.
type Record struct {
	Name string `yaml:"name" json:"name"`
	// Doc is the `///` doc comment written directly above the
	// declaration in the .loom source: what the gateway and its MCP
	// tools tell a caller it is. Plain `//` comments are notes and never
	// land here. It is prose, not contract — absent from the JSON
	// artifacts.
	Doc      string     `yaml:"doc,omitempty" json:"-"`
	State    *Payload   `yaml:"state" json:"state"`
	Commands []*Command `yaml:"commands,omitempty" json:"commands,omitempty"`
	Uploads  []*Upload  `yaml:"uploads,omitempty" json:"uploads,omitempty"`
	// ReadRoles (@role) — see Aggregate.ReadRoles; gates the record's
	// generated get, list, and list subscription.
	ReadRoles []string `yaml:"read_roles,omitempty" json:"read_roles,omitempty"`
	// ReadAllow (@allow) — see Aggregate.ReadAllow.
	ReadAllow []*Rule `yaml:"read_allow,omitempty" json:"read_allow,omitempty"`
	// Key (@key(code)) — see Aggregate.Key; the lookup reads the record rows.
	Key []string `yaml:"key,omitempty" json:"key,omitempty"`
}

// Entity is a read model maintained by a projection.
type Entity struct {
	Name string `yaml:"name" json:"name"`
	// File is the path of the .loom source that declares it, as the
	// parser was given it; empty for a lone unnamed source. loom generate
	// names the generated file after it. It is where, not contract —
	// absent from the artifacts.
	File string `yaml:"-" json:"-"`
	// Doc is the `///` doc comment written directly above the
	// declaration in the .loom source: what the gateway and its MCP
	// tools tell a caller it is. Plain `//` comments are notes and never
	// land here. It is prose, not contract — absent from the JSON
	// artifacts.
	Doc string `yaml:"doc,omitempty" json:"-"`
	// Table (@table) stores the entity in a typed per-entity table with a
	// real column per state field, instead of the shared jsonb doc table —
	// filters and ORDER BY hit real columns, and the table is plain SQL for
	// BI. Opt-in; switching is create table + Rebuild (projections refold).
	Table bool     `yaml:"table,omitempty" json:"table,omitempty"`
	State *Payload `yaml:"state" json:"state"`
	// Joins are gateway-resolved edges to other entities (declared with
	// `join`); the runtime ignores them — only the GraphQL gateway wires
	// them up, erroring at compose time if the target isn't mounted.
	Joins []*Join `yaml:"joins,omitempty" json:"joins,omitempty"`
	// Indexes are secondary indexes on a @table entity's columns: state
	// fields or the meta columns service, namespace, id, updated_at.
	// Declared directly with `index`, or desugared from a `query` line
	// (ADR 0011) — by the time parsing is done, the two are
	// indistinguishable. Schema.Sort appends a default paging index
	// (service, namespace, updated_at desc nulls last, id desc) to every
	// @table entity that has not already declared one naming those same
	// columns (amended 2026-12-01 to ADR 0011), so every such entity
	// supports a newest-first list even with no `index`/`query` line of
	// its own. Only meaningful alongside @table — the doc store has no
	// real columns to index.
	Indexes []*Index `yaml:"indexes,omitempty" json:"indexes,omitempty"`
	// ReadRoles (@role) — see Aggregate.ReadRoles; gates the entity's
	// generated get, list, and both Changed subscriptions.
	ReadRoles []string `yaml:"read_roles,omitempty" json:"read_roles,omitempty"`
	// ReadAllow (@allow) — see Aggregate.ReadAllow.
	ReadAllow []*Rule `yaml:"read_allow,omitempty" json:"read_allow,omitempty"`
}

// Index is a secondary index on a @table entity, declared in the SDL as
// `index (col [desc] [nulls last|first], ...)`. Name is filled in by
// Schema.Sort, deterministically, from the entity and its columns, when
// the SDL gives none.
type Index struct {
	Name    string        `yaml:"name" json:"name"`
	Columns []IndexColumn `yaml:"columns" json:"columns"`
	// AutoPrefix is how many of Columns' leading entries were prepended
	// automatically rather than named by the author — `query` prepends
	// service, namespace (AutoPrefix 2); 0 for a hand-written `index`
	// line. Schema.Sort uses it to work out Supersedes.
	AutoPrefix int `yaml:"-" json:"-"`
	// Supersedes is the default name this index's columns would have
	// produced without its automatic prefix, when that differs from Name
	// — the name a database migrated before the prefix existed still
	// carries, orphaned (Migrate never drops an index it does not
	// declare). Empty when AutoPrefix is 0 or the name did not change.
	Supersedes string `yaml:"supersedes,omitempty" json:"supersedes,omitempty"`
}

// IndexColumn is one column of an Index, in declared order. Nulls is
// "first", "last", or "" (the engine default).
type IndexColumn struct {
	Name  string `yaml:"name" json:"name"`
	Desc  bool   `yaml:"desc,omitempty" json:"desc,omitempty"`
	Nulls string `yaml:"nulls,omitempty" json:"nulls,omitempty"`
}

// Series is the third persistence shape, beside aggregate (decisions,
// event-sourced) and record (state-of-record): append-only time-series
// observations — facts recorded about the outside world (price ticks,
// sensor readings, scraped sales), not domain decisions. Rows are
// appended directly in bulk — never through the log, the outbox, or the
// global sequence — into a typed per-series table, deduplicated on
// (dims-or-keys, time), and queried by time range or bucket. On a
// database with the timescaledb extension the table becomes a
// hypertable; on plain Postgres it falls back to a BRIN time index —
// the declaration is engine-neutral.
type Series struct {
	Name string `yaml:"name" json:"name"`
	// File is the path of the .loom source that declares it, as the
	// parser was given it; empty for a lone unnamed source. loom generate
	// names the generated file after it. It is where, not contract —
	// absent from the artifacts.
	File string `yaml:"-" json:"-"`
	// Time (@time) names the timestamp field rows are ranged, bucketed,
	// and partitioned on.
	Time string `yaml:"time" json:"time"`
	// Dims (@dim) are the dimension fields: the identity axes rows are
	// deduplicated and grouped on, in declared order.
	Dims []string `yaml:"dims" json:"dims"`
	// Keys (@key) overrides row identity when the dims don't identify a
	// row — e.g. an external listing id. Identity is (keys, time) when
	// set, (dims, time) otherwise; the time field is always part of it.
	Keys []string `yaml:"keys,omitempty" json:"keys,omitempty"`
	// RetainDays (@retain) bounds how long rows are kept, in whole days;
	// 0 keeps forever. A retained series is range-partitioned by day on
	// plain Postgres (expired partitions are dropped, never DELETEd) and
	// gets a retention policy on TimescaleDB.
	RetainDays int `yaml:"retain_days,omitempty" json:"retain_days,omitempty"`
	// CompressDays (@compress) is the age, in whole days, past which a
	// TimescaleDB chunk is compressed, segmented by service and namespace.
	// Zero leaves compression unmanaged. A positive age must be under
	// RetainDays when both are set.
	CompressDays int `yaml:"compress_days,omitempty" json:"compress_days,omitempty"`
	// Rollups (@rollup) are the bucket units ("hour", "day") kept
	// pre-aggregated on TimescaleDB as continuous aggregates grouped by
	// every dim; QuerySeriesBuckets reads the coarsest one that can
	// answer a query exactly and the raw table otherwise. Plain Postgres
	// ignores them: every bucket query reads the raw table there.
	Rollups []string `yaml:"rollups,omitempty" json:"rollups,omitempty"`
	State   *Payload `yaml:"state" json:"state"`
}

// SeriesRollupUnits are the units @rollup accepts, finest first: each is
// a fixed width (time_bucket needs one) that nests exactly in every
// coarser date_trunc unit QuerySeriesBuckets serves.
var SeriesRollupUnits = []string{"hour", "day"}

// ParseRetain reads a @retain duration: a whole number of days ("90d"),
// weeks ("2w"), or hours ("36h", rounded up to days — partitions are
// daily), or a bare day count.
func ParseRetain(s string) (int, error) { return parseDays("retain", s) }

// ParseCompress reads a @compress age, in the same forms as @retain.
func ParseCompress(s string) (int, error) { return parseDays("compress", s) }

func parseDays(dir, s string) (int, error) {
	s = strings.TrimSpace(strings.ToLower(s))
	if s == "" {
		return 0, fmt.Errorf("@%s wants a duration like 90d", dir)
	}
	bad := func() (int, error) {
		return 0, fmt.Errorf("@%s: bad duration %q (want e.g. 90d, 2w, 36h)", dir, s)
	}
	unit := s[len(s)-1]
	num := s
	mult := 1
	switch unit {
	case 'd':
		num = s[:len(s)-1]
	case 'w':
		num, mult = s[:len(s)-1], 7
	case 'h':
		n, err := strconv.Atoi(s[:len(s)-1])
		if err != nil || n < 1 {
			return bad()
		}
		return (n-1)/24 + 1, nil
	}
	n, err := strconv.Atoi(num)
	if err != nil || n < 1 {
		return bad()
	}
	if n > math.MaxInt/mult {
		return bad()
	}
	return n * mult, nil
}

// IdentityFields returns the fields (before the time field) that
// identify a row: @key when declared, the dims otherwise.
func (s *Series) IdentityFields() []string {
	if len(s.Keys) > 0 {
		return s.Keys
	}
	return s.Dims
}

// Enum is a closed set of string values, declared top-level and
// referenced by fields like a named type:
//
//	enum TinStatus { unknown pending_match matched mismatched }
//	...
//	tin_status: TinStatus
//
// On the wire and at rest an enum is its string value; generated code
// gets a named string type with constants and validation, the GraphQL
// surfaces get real enum types, OpenAPI gets the value list.
type Enum struct {
	Name string `yaml:"name" json:"name"`
	// File is the path of the .loom source that declares it, as the
	// parser was given it; empty for a lone unnamed source. loom generate
	// names the generated file after it. It is where, not contract —
	// absent from the artifacts.
	File string `yaml:"-" json:"-"`
	// Doc is the `///` doc comment written directly above the
	// declaration in the .loom source: what the gateway and its MCP
	// tools tell a caller it is. Plain `//` comments are notes and never
	// land here. It is prose, not contract — absent from the JSON
	// artifacts.
	Doc    string   `yaml:"doc,omitempty" json:"-"`
	Values []string `yaml:"values" json:"values"`
	// Extensions records source boundaries in Values for split code generation.
	// The merged Values slice is still the complete portable contract.
	Extensions []EnumExtension `yaml:"-" json:"-"`
}

// EnumExtension identifies the first value contributed by an += block.
type EnumExtension struct {
	File  string
	Start int
}

// Join declares a gateway edge from one entity to another, possibly in
// another service:
//
//	join recipient -> recipients.RecipientSummary via recipient_id
//	join forms -> [filings.FormList] via recipient_id
//
// A single join follows a local uuid field (Via) to the target's row id.
// A list join collects the target rows whose Via field equals this row's
// id. Cross-service targets resolve when the gateway composes the
// services; same-service targets are validated here.
type Join struct {
	Field   string `yaml:"field" json:"field"`
	Service string `yaml:"service,omitempty" json:"service,omitempty"` // empty = this service
	Entity  string `yaml:"entity" json:"entity"`
	List    bool   `yaml:"list,omitempty" json:"list,omitempty"`
	Via     string `yaml:"via" json:"via"`
}

// Reactor backs policies (in-transaction, local events only) and processes
// (async: local events from the log, foreign events from the bus).
type Reactor struct {
	Name          string          `yaml:"name" json:"name"`
	Subscriptions []*Subscription `yaml:"on" json:"on"`
	// Effects declares the journaled external calls a process may perform
	// (loom.Once keys). Processes only — policies run in the producing
	// transaction and must not touch the outside world.
	Effects []string `yaml:"effects,omitempty" json:"effects,omitempty"`
	// Idempotent names the declared effects marked `@idempotent`: the
	// external call is safe to repeat, so a claim left running by a crash
	// re-runs instead of parking in doubt. A subset of Effects.
	Idempotent []string `yaml:"idempotent,omitempty" json:"idempotent,omitempty"`
	// From is a process's start position on its first run — `@from(head)`
	// (the default, empty here) or `@from(origin)`. A process that has
	// never checkpointed starts at the log's head: it reacts to what
	// happens after it is deployed, not to the service's whole history.
	// @from(origin) is the explicit opt-in to replay everything (a
	// backfilling process). Processes only: a policy runs inside the
	// producing transaction and has no start position.
	From string `yaml:"from,omitempty" json:"from,omitempty"`
	// Retry is a process's `@retry(max, min..max)`: after the immediate
	// in-process attempts fail, the reaction is re-armed as a durable
	// timer up to Max more times, backing off between Min and MaxBackoff,
	// before the event parks to dead letters. Nil keeps today's fixed
	// attempts-then-park. Processes only.
	Retry *Retry `yaml:"retry,omitempty" json:"retry,omitempty"`
	// Version (@v) is the version that new deliveries of a process begin at.
	// 0 is a process that declares no version — see Aggregate.Version.
	Version int `yaml:"version,omitempty" json:"version,omitempty"`
	// Carried (`react @v(n) { ... }`) are the reactions of the other versions
	// that the build carries, for the deliveries that began at them.
	Carried []*Reaction `yaml:"react,omitempty" json:"react,omitempty"`
}

// Retry is a process's durable retry policy. Min and MaxBackoff are Go
// duration strings ("100ms", "5s", "5m").
// Schedule dispatches a command on a fixed interval, or daily at a UTC
// time of day, for as long as the service runs:
//
//	schedule flowWatch every 5m -> TickFlowWatch @in(platform)
//	schedule closeDay every 1d at 06:30 -> CloseDay @in(platform)
//
// loom owns the clock: the command is not re-armed by anything it
// causes, so a tick whose reaction fails, or is never deployed, does
// not end the series. The command goes to one stream — Namespace (@in)
// and ID (@id, a uuid; when absent, one derived from the service and
// the schedule's name) — and carries no payload, so its command may
// declare no required field.
type Schedule struct {
	Name string `yaml:"name" json:"name"`
	// Doc — see Aggregate.Doc.
	Doc string `yaml:"doc,omitempty" json:"-"`
	// Every is the interval as written: 30s, 5m, 1h, 1d.
	Every string `yaml:"every" json:"every"`
	// At is the UTC time of day as written, 06:30 or 06:30:15, of a
	// schedule whose Every is a day. Empty has it run on the interval,
	// from whenever it was deployed.
	At        string `yaml:"at,omitempty" json:"at,omitempty"`
	Command   string `yaml:"command" json:"command"`
	Namespace string `yaml:"namespace" json:"namespace"`
	ID        string `yaml:"id,omitempty" json:"id,omitempty"`
}

// Interval parses Every. Days are not a time.Duration unit, and a
// schedule in days is the common case, so `d` is read here.
func (s *Schedule) Interval() (time.Duration, error) {
	text := s.Every
	unit := time.Duration(1)
	if days, ok := strings.CutSuffix(text, "d"); ok {
		text, unit = days+"h", 24
	}
	d, err := time.ParseDuration(text)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("schedule %s: every %q is not an interval (30s, 5m, 1h, 1d)", s.Name, s.Every)
	}
	return d * unit, nil
}

// TimeOfDay parses At, as the time past midnight UTC. daily is false when
// there is none.
func (s *Schedule) TimeOfDay() (at time.Duration, daily bool, err error) {
	if s.At == "" {
		return 0, false, nil
	}
	layout := "15:04"
	if len(s.At) > len(layout) {
		layout = "15:04:05"
	}
	t, err := time.Parse(layout, s.At)
	if err != nil || len(s.At) != len(layout) {
		return 0, false, fmt.Errorf("schedule %s: at %q is not a UTC time of day (06:30, 23:59:30)", s.Name, s.At)
	}
	if every, err := s.Interval(); err == nil && every != 24*time.Hour {
		return 0, false, fmt.Errorf("schedule %s: at %s wants every 1d, not every %s", s.Name, s.At, s.Every)
	}
	return t.Sub(t.Truncate(24 * time.Hour)), true, nil
}

// Supervisor is a @loop aggregate's parent: the aggregate that
// supervises it and the child's state field holding the parent's id.
type Supervisor struct {
	Parent string `yaml:"parent" json:"parent"`
	Field  string `yaml:"field" json:"field"`
}

// Deadline is a wait a @loop aggregate declares on its own state: it
// holds while Field is one of Values, and expires After from the look
// that found it holding.
type Deadline struct {
	Name   string   `yaml:"name" json:"name"`
	After  string   `yaml:"after" json:"after"`
	Field  string   `yaml:"field" json:"field"`
	Values []string `yaml:"values" json:"values"`
	// In (@in) names the loop's versions that it belongs to; none is all.
	In []int `yaml:"in,omitempty" json:"in,omitempty"`
}

// Duration parses After, as a schedule's interval is parsed (30s, 5m,
// 1h, 1d).
func (d *Deadline) Duration() (time.Duration, error) {
	iv, err := (&Schedule{Name: d.Name, Every: d.After}).Interval()
	if err != nil {
		return 0, fmt.Errorf("deadline %s: after %q is not a duration (30s, 5m, 1h, 1d)", d.Name, d.After)
	}
	return iv, nil
}

// Agent is an agent step a @loop aggregate declares: its look asks it,
// Mesh runs a job of Kind for it, and the instance waits on the answer
// until Deadline from the ask.
type Agent struct {
	Name     string `yaml:"name" json:"name"`
	Kind     string `yaml:"kind" json:"kind"`
	Deadline string `yaml:"deadline" json:"deadline"`
	// In (@in) names the loop's versions that it belongs to; none is all.
	In []int `yaml:"in,omitempty" json:"in,omitempty"`
}

// Duration parses Deadline (30s, 5m, 1h, 1d).
func (a *Agent) Duration() (time.Duration, error) {
	iv, err := (&Schedule{Name: a.Name, Every: a.Deadline}).Interval()
	if err != nil {
		return 0, fmt.Errorf("agent %s: deadline %q is not a duration (30s, 5m, 1h, 1d)", a.Name, a.Deadline)
	}
	return iv, nil
}

var uuidShape = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

type Retry struct {
	Max        int    `yaml:"max" json:"max"`
	Min        string `yaml:"min" json:"min"`
	MaxBackoff string `yaml:"max_backoff" json:"max_backoff"`
}

// Durations parses the retry's backoff bounds and checks them: both
// positive, Min no greater than MaxBackoff, and at least one attempt.
func (r *Retry) Durations() (min, max time.Duration, err error) {
	if r.Max < 1 {
		return 0, 0, fmt.Errorf("@retry wants at least one attempt, got %d", r.Max)
	}
	if min, err = time.ParseDuration(r.Min); err != nil || min <= 0 {
		return 0, 0, fmt.Errorf("@retry: bad minimum backoff %q (want e.g. 5s)", r.Min)
	}
	if max, err = time.ParseDuration(r.MaxBackoff); err != nil || max <= 0 {
		return 0, 0, fmt.Errorf("@retry: bad maximum backoff %q (want e.g. 5m)", r.MaxBackoff)
	}
	if min > max {
		return 0, 0, fmt.Errorf("@retry: minimum backoff %s exceeds maximum %s", r.Min, r.MaxBackoff)
	}
	return min, max, nil
}

// Start positions for Reactor.From. FromHead is the default and is
// written as the empty string when nobody said otherwise.
const (
	FromHead   = "head"
	FromOrigin = "origin"
)

type Subscription struct {
	Event string `yaml:"event" json:"event"`
	// Dispatches is a contract: the only commands the reaction may return.
	Dispatches []string `yaml:"dispatches,omitempty" json:"dispatches,omitempty"`
}

type Projection struct {
	Name   string `yaml:"name" json:"name"`
	Entity string `yaml:"entity" json:"entity"`
	// Fold marks the projection's fold hand-written (@fold): loom
	// generates a Folds interface and a once-only stub instead of the
	// assignment fold — for shapes assignment can't express (counters,
	// per-child maps). Checkpointing/rebuild stay framework-owned.
	Fold          bool              `yaml:"fold,omitempty" json:"fold,omitempty"`
	Subscriptions []*ProjectionShot `yaml:"on" json:"on"`
}

type ProjectionShot struct {
	Event string `yaml:"event" json:"event"`
	// Key routes the event to the entity row named by this payload field
	// (a uuid) instead of the event's own aggregate id — how child
	// events land on a parent-keyed row (the 1-* read-model answer).
	Key string `yaml:"key,omitempty" json:"key,omitempty"`
}

type NamedType struct {
	Name string `yaml:"name" json:"name"`
	// File is the path of the .loom source that declares it, as the
	// parser was given it; empty for a lone unnamed source. loom generate
	// names the generated file after it. It is where, not contract —
	// absent from the artifacts.
	File string `yaml:"-" json:"-"`
	// Doc is the `///` doc comment written directly above the
	// declaration in the .loom source: what the gateway and its MCP
	// tools tell a caller it is. Plain `//` comments are notes and never
	// land here. It is prose, not contract — absent from the JSON
	// artifacts.
	Doc     string   `yaml:"doc,omitempty" json:"-"`
	Payload *Payload `yaml:"payload" json:"payload"`
}

// Payload is the JSON Schema subset for states and payloads — also the
// integration-contract format a non-Go consumer reads.
type Payload struct {
	Ref        string              `yaml:"ref,omitempty" json:"ref,omitempty"`
	Type       string              `yaml:"type,omitempty" json:"type,omitempty"`
	Format     string              `yaml:"format,omitempty" json:"format,omitempty"`
	Properties map[string]*Payload `yaml:"properties,omitempty" json:"properties,omitempty"`
	Items      *Payload            `yaml:"items,omitempty" json:"items,omitempty"`
	Required   []string            `yaml:"required,omitempty" json:"required,omitempty"`
	Nullable   bool                `yaml:"nullable,omitempty" json:"nullable,omitempty"`
	// PII marks a field encrypted at rest with the stream's data key
	// (crypto-shreddable). Only valid on top-level fields of local
	// unpublished events and aggregate/record/entity states.
	PII bool `yaml:"pii,omitempty" json:"pii,omitempty"`
	// Secret marks a write-only field: everything @pii does, plus the
	// value never reads back over the HTTP API — GET endpoints return a
	// stable fingerprint instead. In-process reads (handlers, processes)
	// see plaintext. For tenant-supplied credentials: SMTP passwords,
	// API keys, webhook signing secrets. @secret implies @pii.
	Secret bool `yaml:"secret,omitempty" json:"secret,omitempty"`
	// Allow (@allow on a field) says which callers are shown the field
	// when they read the aggregate, record or entity it belongs to:
	//
	//	billing_email: string @allow(kind: admin)
	//
	// A caller no rule holds for still reads the record; this field comes
	// back empty, and the gateway says it was hidden rather than unset.
	// A rule that asks something of the record (this.status: open) shows
	// the field on the records it holds on and hides it on the others. One
	// that compares the caller alone is the same on every record, so what is
	// hidden can be told before it asks. Whose record it is stays a rule on
	// the record.
	Allow []*Rule `yaml:"allow,omitempty" json:"allow,omitempty"`
	// Server (@server on a command's field) marks a value the server
	// supplies and no client may: the gateway leaves the field out of the
	// command's input, and refuses a request that gives it. The gateway's
	// deployment fills it in (graphql.Mutation.Prepare).
	Server bool `yaml:"server,omitempty" json:"server,omitempty"`
	// Doc is the `///` doc comment written directly above a field —
	// see Aggregate.Doc.
	Doc string `yaml:"doc,omitempty" json:"-"`
}

// IsFile reports whether the payload is the builtin `file` type
// (loom.FileRef on the wire).
func (pl *Payload) IsFile() bool {
	return pl != nil && pl.Type == "object" && pl.Format == "file"
}

// IsJSON reports whether the payload is the builtin `json` type: any JSON
// value, kept as it was written (loom.JSON).
func (pl *Payload) IsJSON() bool {
	return pl != nil && pl.Type == "" && pl.Ref == "" && pl.Format == "json"
}

// ServerFields lists a payload's @server field names, sorted.
func (pl *Payload) ServerFields() []string {
	if pl == nil {
		return nil
	}
	var out []string
	for name, f := range pl.Properties {
		if f.Server {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// FileField returns the name of a command payload's single required
// `file` field, or "" when the shape doesn't match — the shape upload
// lifecycle commands must have.
func (c *Command) FileField() string {
	if c.Payload == nil || len(c.Payload.Properties) != 1 {
		return ""
	}
	for name, p := range c.Payload.Properties {
		if p.IsFile() && len(c.Payload.Required) == 1 && c.Payload.Required[0] == name {
			return name
		}
	}
	return ""
}

// PIIFields lists a payload's @pii field names, sorted.
func (pl *Payload) PIIFields() []string {
	if pl == nil {
		return nil
	}
	var out []string
	for name, f := range pl.Properties {
		if f.PII {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// SecretFields lists a payload's @secret field names, sorted.
func (pl *Payload) SecretFields() []string {
	if pl == nil {
		return nil
	}
	var out []string
	for name, f := range pl.Properties {
		if f.Secret {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

func (s *Schema) FindEvent(name string) *Event {
	for _, e := range s.Events {
		if e.Name == name {
			return e
		}
		for _, a := range e.Aliases {
			if a == name {
				return e
			}
		}
	}
	return nil
}

func (s *Schema) FindEntity(name string) *Entity {
	for _, e := range s.Entities {
		if e.Name == name {
			return e
		}
	}
	return nil
}

func (s *Schema) FindSeries(name string) *Series {
	for _, sr := range s.Series {
		if sr.Name == name {
			return sr
		}
	}
	return nil
}

func (s *Schema) FindType(name string) *NamedType {
	for _, t := range s.Types {
		if t.Name == name {
			return t
		}
	}
	return nil
}

func (s *Schema) FindEnum(name string) *Enum {
	for _, e := range s.Enums {
		if e.Name == name {
			return e
		}
	}
	return nil
}

func (s *Schema) FindCommand(name string) (*Aggregate, *Command) {
	for _, a := range s.Aggregates {
		for _, c := range a.Commands {
			if c.Name == name {
				return a, c
			}
		}
	}
	return nil, nil
}

func (s *Schema) FindRecordCommand(name string) (*Record, *Command) {
	for _, r := range s.Records {
		for _, c := range r.Commands {
			if c.Name == name {
				return r, c
			}
		}
	}
	return nil, nil
}

// allCommands lists every aggregate's commands, then every record's.
func (s *Schema) allCommands() []*Command {
	var out []*Command
	for _, a := range s.Aggregates {
		out = append(out, a.Commands...)
	}
	for _, r := range s.Records {
		out = append(out, r.Commands...)
	}
	return out
}

func (s *Schema) Sort() {
	sort.Slice(s.Aggregates, func(i, j int) bool { return s.Aggregates[i].Name < s.Aggregates[j].Name })
	for _, a := range s.Aggregates {
		sort.Slice(a.Commands, func(i, j int) bool { return a.Commands[i].Name < a.Commands[j].Name })
		for _, c := range a.Commands {
			sort.Ints(c.Upcasts)
		}
		sort.Slice(a.Uploads, func(i, j int) bool { return a.Uploads[i].Name < a.Uploads[j].Name })
		sort.Slice(a.Resources, func(i, j int) bool { return a.Resources[i].Name < a.Resources[j].Name })
		sort.Ints(a.Looks)
		sort.Slice(a.Migrations, func(i, j int) bool {
			x, y := a.Migrations[i], a.Migrations[j]
			return x.From < y.From || x.From == y.From && x.To < y.To
		})
	}
	sort.Slice(s.Schedules, func(i, j int) bool { return s.Schedules[i].Name < s.Schedules[j].Name })
	sort.Slice(s.Settings, func(i, j int) bool { return s.Settings[i].Name < s.Settings[j].Name })
	sort.Slice(s.Reads, func(i, j int) bool { return s.Reads[i].Name < s.Reads[j].Name })
	sort.Slice(s.Records, func(i, j int) bool { return s.Records[i].Name < s.Records[j].Name })
	for _, r := range s.Records {
		sort.Slice(r.Commands, func(i, j int) bool { return r.Commands[i].Name < r.Commands[j].Name })
		for _, c := range r.Commands {
			sort.Ints(c.Upcasts)
		}
		sort.Slice(r.Uploads, func(i, j int) bool { return r.Uploads[i].Name < r.Uploads[j].Name })
	}
	sort.Slice(s.Entities, func(i, j int) bool { return s.Entities[i].Name < s.Entities[j].Name })
	for _, e := range s.Entities {
		// every @table entity gets a default paging index — the list every
		// such entity supports even with no `index`/`query` line of its own
		// (amended 2026-12-01 to ADR 0011) — unless an identical index is
		// already declared, by hand or desugared from a `query`, in which
		// case the declared one is left as the only one.
		if e.Table {
			def := defaultPagingIndexColumns()
			dup := false
			for _, idx := range e.Indexes {
				if indexColumnsEqual(idx.Columns, def) {
					dup = true
					break
				}
			}
			if !dup {
				e.Indexes = append(e.Indexes, &Index{Columns: def})
			}
		}
		// column order within an index is meaningful (it is the SQL column
		// order), so only a missing name is filled in, never the columns
		for _, idx := range e.Indexes {
			if idx.Name == "" {
				idx.Name = defaultIndexName(e.Name, idx.Columns)
			}
			// an auto-prefixed index (query's service, namespace) whose name
			// would have been different without that prefix supersedes the
			// name it carried before the prefix existed: a database migrated
			// then still has an index by that name, which Migrate never
			// drops (it only ever creates what is declared) — recorded here
			// so the generator can call it out in tables_gen.sql.
			if idx.AutoPrefix > 0 {
				if legacy := defaultIndexName(e.Name, idx.Columns[idx.AutoPrefix:]); legacy != idx.Name {
					idx.Supersedes = legacy
				}
			}
		}
	}
	// a series' dim/key order is meaningful (it is the primary-key column
	// order), so only the declarations themselves sort
	sort.Slice(s.Series, func(i, j int) bool { return s.Series[i].Name < s.Series[j].Name })
	sort.Slice(s.Events, func(i, j int) bool { return s.Events[i].Name < s.Events[j].Name })
	for _, e := range s.Events {
		sort.Ints(e.Upcasts)
	}
	sort.Slice(s.Policies, func(i, j int) bool { return s.Policies[i].Name < s.Policies[j].Name })
	sort.Slice(s.Processes, func(i, j int) bool { return s.Processes[i].Name < s.Processes[j].Name })
	sort.Slice(s.Projections, func(i, j int) bool { return s.Projections[i].Name < s.Projections[j].Name })
	sort.Slice(s.Enums, func(i, j int) bool { return s.Enums[i].Name < s.Enums[j].Name })
	sort.Slice(s.Types, func(i, j int) bool { return s.Types[i].Name < s.Types[j].Name })
	for _, r := range s.Policies {
		sort.Slice(r.Subscriptions, func(i, j int) bool { return r.Subscriptions[i].Event < r.Subscriptions[j].Event })
	}
	for _, r := range s.Processes {
		sort.Slice(r.Subscriptions, func(i, j int) bool { return r.Subscriptions[i].Event < r.Subscriptions[j].Event })
		sort.Strings(r.Effects)
		sort.Strings(r.Idempotent)
		sort.Slice(r.Carried, func(i, j int) bool { return r.Carried[i].Version < r.Carried[j].Version })
		for _, c := range r.Carried {
			sort.Slice(c.Subscriptions, func(i, j int) bool { return c.Subscriptions[i].Event < c.Subscriptions[j].Event })
			sort.Strings(c.Effects)
			sort.Strings(c.Idempotent)
		}
	}
	for _, p := range s.Projections {
		sort.Slice(p.Subscriptions, func(i, j int) bool { return p.Subscriptions[i].Event < p.Subscriptions[j].Event })
	}
}

// Validate enforces the cross-references and the semantic rules the runtime
// depends on. Notably: policies may only subscribe to local events (they
// run inside the producing transaction), and every emit/dispatch contract
// must name declared things.
func (s *Schema) Validate() error {
	if s.Service == "" {
		return fmt.Errorf("schema has no service")
	}
	var errs []string
	fail := func(format string, args ...any) { errs = append(errs, fmt.Sprintf(format, args...)) }

	commandExists := func(name string) bool {
		if _, c := s.FindCommand(name); c != nil {
			return true
		}
		_, c := s.FindRecordCommand(name)
		return c != nil
	}

	checkRoles := func(c *Command) {
		seen := map[string]bool{}
		for _, r := range c.Roles {
			if seen[r] {
				fail("command %s declares @role %s twice", c.Name, r)
			}
			seen[r] = true
		}
	}
	declared := map[string]bool{}
	for _, st := range s.Settings {
		if declared[st.Name] {
			fail("setting %s is declared twice", st.Name)
		}
		declared[st.Name] = true
		switch st.Type {
		case "string", "int", "bool", "float":
		default:
			enum := s.FindEnum(st.Type)
			if enum == nil {
				fail("setting %s: type %s is not string, int, bool, float or an enum", st.Name, st.Type)
				continue
			}
			if st.HasDefault && !containsString(enum.Values, st.Default) {
				fail("setting %s: @default(%s) is not a value of %s", st.Name, st.Default, st.Type)
			}
			if !st.HasDefault {
				fail("setting %s: an enum setting needs a @default(<value of %s>)", st.Name, st.Type)
			}
		}
		if _, err := st.DefaultValue(); err != nil {
			fail("%v", err)
		}
	}
	scheduled := map[string]bool{}
	for _, sc := range s.Schedules {
		if scheduled[sc.Name] {
			fail("schedule %s is declared twice", sc.Name)
		}
		scheduled[sc.Name] = true
		if _, err := sc.Interval(); err != nil {
			fail("%v", err)
		}
		if _, _, err := sc.TimeOfDay(); err != nil {
			fail("%v", err)
		}
		if sc.Namespace == "" {
			fail("schedule %s names no namespace: add @in(<namespace>)", sc.Name)
		}
		if sc.ID != "" && !uuidShape.MatchString(sc.ID) {
			fail("schedule %s: @id(%q) is not a uuid", sc.Name, sc.ID)
		}
		var payload *Payload
		if _, c := s.FindCommand(sc.Command); c != nil {
			payload = c.Payload
		} else if _, c := s.FindRecordCommand(sc.Command); c != nil {
			payload = c.Payload
		} else {
			fail("schedule %s dispatches %s, which no aggregate or record declares", sc.Name, sc.Command)
			continue
		}
		if payload != nil && len(payload.Required) > 0 {
			fail("schedule %s dispatches %s, which requires %s: a scheduled command carries no payload", sc.Name, sc.Command, strings.Join(payload.Required, ", "))
		}
	}

	// an @allow rule's own-fields must be fields the gateway can read:
	// of the state, or for a command of its payload too
	checkAllow := func(kind, name string, rules []*Rule, state, payload *Payload) {
		for _, r := range rules {
			if len(r.Caller)+len(r.CallerIn)+len(r.Own)+len(r.Where) == 0 {
				fail("%s %s declares an empty @allow", kind, name)
			}
			if err := s.checkConditions(state, r.Where); err != nil {
				fail("%s %s: @allow %v", kind, name, err)
			}
			for f := range r.Own {
				_, inState := state.Properties[f]
				inPayload := false
				if payload != nil {
					var pf *Payload
					if pf, inPayload = payload.Properties[f]; inPayload && pf.Server {
						fail("%s %s: @allow names field %s, which is @server: it has no value yet when the rule is asked", kind, name, f)
					}
				}
				if !inState && !inPayload {
					fail("%s %s: @allow names field %s, which is neither in its state nor in its payload", kind, name, f)
				}
			}
		}
	}
	// a field's @allow gates a read of the record the field is on: it
	// belongs on a state or entity field, and leaves ownership to the record
	checkFieldAllow := func(kind, name string, pl *Payload, readable bool) {
		if pl == nil {
			return
		}
		for field, f := range pl.Properties {
			if len(f.Allow) == 0 {
				continue
			}
			if !readable {
				fail("%s %s: field %s takes @allow, which says who is shown a field of an aggregate's or record's state, or of an entity — it does nothing here", kind, name, field)
				continue
			}
			for _, r := range f.Allow {
				if len(r.Own) > 0 {
					fail("%s %s: field %s's @allow compares a field of the record (caller.…): without `this.`, a field's rule compares the caller alone; put ownership on the %s", kind, name, field, kind)
				}
				if len(r.Caller)+len(r.CallerIn)+len(r.Own)+len(r.Where) == 0 {
					fail("%s %s: field %s declares an empty @allow", kind, name, field)
				}
				if err := s.checkConditions(pl, r.Where); err != nil {
					fail("%s %s: field %s's @allow %v", kind, name, field, err)
				}
			}
		}
	}
	// @server says who fills in a command's field, so it stands on a field
	// of the command itself: a value inside another is the caller's whole
	var checkServer func(kind, name string, pl *Payload, command bool)
	checkServer = func(kind, name string, pl *Payload, command bool) {
		if pl == nil {
			return
		}
		for field, f := range pl.Properties {
			if f.Server && !command {
				fail("%s %s: field %s takes @server, which says that no client may supply a command's own field — it does nothing here", kind, name, field)
			}
			checkServer(kind, name+"."+field, f, false)
		}
		checkServer(kind, name, pl.Items, false)
	}
	if slices.ContainsFunc(s.Aggregates, func(a *Aggregate) bool { return len(a.Resources) > 0 }) {
		if err := CheckResourceService(s.Service); err != nil {
			fail("%v", err)
		}
	}
	for _, a := range s.Aggregates {
		if a.ArchiveDays < 0 || a.ArchiveDays > MaxArchiveDays {
			fail("aggregate %s: @archive must be between 1d and %dd, got %dd", a.Name, MaxArchiveDays, a.ArchiveDays)
		}
		if err := a.validateResources(); err != nil {
			fail("aggregate %s: %v", a.Name, err)
		}
		if err := a.validateVersions(); err != nil {
			fail("aggregate %s: %v", a.Name, err)
		}
		checkFieldAllow("aggregate", a.Name, a.State, true)
		checkServer("aggregate", a.Name, a.State, false)
		for _, c := range a.Commands {
			checkFieldAllow("command", c.Name, c.Payload, false)
			checkServer("command", c.Name, c.Payload, true)
		}
	}
	for _, r := range s.Records {
		checkFieldAllow("record", r.Name, r.State, true)
		checkServer("record", r.Name, r.State, false)
		for _, c := range r.Commands {
			checkFieldAllow("command", c.Name, c.Payload, false)
			checkServer("command", c.Name, c.Payload, true)
		}
	}
	for _, e := range s.Entities {
		checkFieldAllow("entity", e.Name, e.State, true)
		checkServer("entity", e.Name, e.State, false)
	}
	for _, e := range s.Events {
		checkFieldAllow("event", e.Name, e.Payload, false)
		checkServer("event", e.Name, e.Payload, false)
	}
	for _, t := range s.Types {
		checkFieldAllow("type", t.Name, t.Payload, false)
		checkServer("type", t.Name, t.Payload, false)
	}
	for _, sr := range s.Series {
		checkServer("series", sr.Name, sr.State, false)
	}
	checkReadRoles := func(kind, name string, roles []string) {
		seen := map[string]bool{}
		for _, r := range roles {
			if seen[r] {
				fail("%s %s declares @role %s twice", kind, name, r)
			}
			seen[r] = true
		}
	}

	// a natural key is matched by equality against stored state, so its
	// parts are plain scalars the row keeps in the clear, and one a caller
	// may not read is not one they may probe
	checkKey := func(kind, name string, key []string, state *Payload, commands []*Command) {
		seen := map[string]bool{}
		for _, part := range key {
			if seen[part] {
				fail("%s %s: @key names %s twice", kind, name, part)
			}
			seen[part] = true
			f := payloadProps(state)[part]
			switch {
			case f == nil:
				fail("%s %s: @key(%s) is not a state field", kind, name, part)
			case f.PII || f.Secret:
				fail("%s %s: @key(%s) cannot be a @pii or @secret field — a lookup would disclose it", kind, name, part)
			case len(f.Allow) > 0:
				fail("%s %s: @key(%s) cannot be a field with its own @allow — a lookup would disclose it", kind, name, part)
			case !keyColumn(s, f):
				fail("%s %s: @key(%s) must be a string, uuid, int, bool, or enum field", kind, name, part)
			}
		}
		if len(key) == 0 {
			return
		}
		for _, c := range commands {
			if payloadProps(c.Payload)["key"] != nil {
				fail("command %s field key: %s %s declares @key, and its commands take the natural key under that name", c.Name, kind, name)
			}
		}
	}

	for _, a := range s.Aggregates {
		if a.State == nil || len(a.State.Properties) == 0 {
			fail("aggregate %s has no state", a.Name)
		}
		checkKey("aggregate", a.Name, a.Key, a.State, a.Commands)
		if len(a.Key) > 0 && !a.Table {
			fail("aggregate %s: @key needs @table — the key is looked up in the table's columns", a.Name)
		}
		checkReadRoles("aggregate", a.Name, a.ReadRoles)
		checkAllow("aggregate", a.Name, a.ReadAllow, a.State, nil)
		for _, c := range a.Commands {
			checkAllow("command", c.Name, c.Allow, a.State, c.Payload)
		}
		for _, c := range a.Commands {
			checkRoles(c)
			if len(c.Emits) == 0 {
				fail("command %s emits nothing (a command with no effect is a schema error)", c.Name)
			}
			for _, e := range c.Emits {
				evt := s.FindEvent(e)
				if evt == nil {
					fail("command %s emits undeclared event %s", c.Name, e)
				} else if evt.Service != "" {
					fail("command %s emits foreign event %s (only %s can emit it)", c.Name, e, evt.Service)
				} else if evt.Retired {
					fail("command %s emits @retired event %s — a retired event is declared so old rows still decode, never to be produced again", c.Name, e)
				}
			}
		}
	}
	for _, r := range s.Records {
		if r.State == nil || len(r.State.Properties) == 0 {
			fail("record %s has no state", r.Name)
		}
		checkKey("record", r.Name, r.Key, r.State, r.Commands)
		checkReadRoles("record", r.Name, r.ReadRoles)
		checkAllow("record", r.Name, r.ReadAllow, r.State, nil)
		for _, c := range r.Commands {
			checkAllow("command", c.Name, c.Allow, r.State, c.Payload)
		}
		for _, c := range r.Commands {
			checkRoles(c)
			// unlike aggregate commands, record commands may emit nothing:
			// the state write is the effect
			for _, e := range c.Emits {
				evt := s.FindEvent(e)
				if evt == nil {
					fail("record command %s emits undeclared event %s", c.Name, e)
				} else if evt.Service != "" {
					fail("record command %s emits foreign event %s", c.Name, e)
				} else if evt.Retired {
					fail("record command %s emits @retired event %s — a retired event is declared so old rows still decode, never to be produced again", c.Name, e)
				}
			}
		}
	}
	// uploads: names are service-unique (they become API surface), and
	// their lifecycle commands must belong to the enclosing owner with
	// exactly one required `file` field for loom to fill.
	uploadNames := map[string]bool{}
	checkUploads := func(owner string, commands []*Command, uploads []*Upload) {
		ownCommand := func(name string) *Command {
			for _, c := range commands {
				if c.Name == name {
					return c
				}
			}
			return nil
		}
		for _, u := range uploads {
			if uploadNames[u.Name] {
				fail("upload %s declared twice — upload names are service-unique", u.Name)
			}
			uploadNames[u.Name] = true
			if u.OnUploaded == "" {
				fail("upload %s has no `on uploaded` command — an upload nobody records is a schema error", u.Name)
			}
			if u.MaxBytes < 0 {
				fail("upload %s: max_bytes wants a positive number of bytes, got %d", u.Name, u.MaxBytes)
			}
			for _, t := range u.MediaTypes {
				if !mediatype.Recognized(t) {
					fail("upload %s: media type %q cannot be told from a file's bytes — declare any of %s", u.Name, t, strings.Join(mediatype.Known(), ", "))
				}
			}
			for hook, cmdName := range map[string]string{"started": u.OnStarted, "uploaded": u.OnUploaded} {
				if cmdName == "" {
					continue
				}
				cmd := ownCommand(cmdName)
				if cmd == nil {
					fail("upload %s: `on %s` dispatches %s, which is not a command of %s", u.Name, hook, cmdName, owner)
					continue
				}
				if cmd.FileField() == "" {
					fail("upload %s: command %s must have exactly one payload field, required and typed file", u.Name, cmdName)
				}
				// the store dispatches it when the bytes land: there is
				// no caller then to show a plan to, or to run one
				if cmd.Plan {
					fail("upload %s: command %s is @plan, and an upload's command cannot be planned", u.Name, cmdName)
				}
			}
		}
	}
	for _, a := range s.Aggregates {
		checkUploads(a.Name, a.Commands, a.Uploads)
	}
	for _, r := range s.Records {
		checkUploads(r.Name, r.Commands, r.Uploads)
	}

	// all looks are methods of one Look: Item at @v(2) and an ItemV2 without a
	// version would both be LookItemV2
	looks := map[string]string{}
	for _, a := range s.Aggregates {
		if !a.Loop {
			continue
		}
		versions := []int{0}
		if a.Version != 0 {
			versions = a.Versions()
		}
		for _, v := range versions {
			name := a.LookMethod(v)
			if other, taken := looks[name]; taken {
				fail("aggregates %s and %s both generate the method %s of Look: rename one, or declare @v on both", other, a.Name, name)
			}
			looks[name] = a.Name
		}
	}

	// a reaction has one method for each event, and a fold or a key one case
	checkOnce := func(name string, events []string) {
		seen := map[string]bool{}
		for _, e := range events {
			if seen[e] {
				fail("%s subscribes to event %s twice", name, e)
			}
			seen[e] = true
		}
	}
	eventsOf := func(subs []*Subscription) (events []string) {
		for _, sub := range subs {
			events = append(events, sub.Event)
		}
		return events
	}
	for _, p := range s.Policies {
		checkOnce("policy "+p.Name, eventsOf(p.Subscriptions))
		if len(p.Effects) > 0 {
			fail("policy %s declares effects — policies run in the producing transaction; external calls belong in a process", p.Name)
		}
		if p.Retry != nil {
			fail("policy %s declares @retry — a policy runs inside the producing transaction and fails with it; only a process retries", p.Name)
		}
		if p.From != "" {
			fail("policy %s declares @from(%s) — a policy runs inside the producing transaction and has no start position; only a process does", p.Name, p.From)
		}
		if p.Version != 0 || len(p.Carried) > 0 {
			fail("policy %s declares a version — a policy runs inside the producing transaction and leaves no unfinished work; only a process has versions", p.Name)
		}
		for _, sub := range p.Subscriptions {
			evt := s.FindEvent(sub.Event)
			if evt == nil {
				fail("policy %s subscribes to undeclared event %s", p.Name, sub.Event)
			} else if evt.Service != "" {
				fail("policy %s subscribes to foreign event %s — policies run in the producing transaction; use a process", p.Name, sub.Event)
			} else if evt.Retired {
				fail("policy %s subscribes to @retired event %s — a retired event is never produced again, so the subscription can never fire", p.Name, sub.Event)
			}
			for _, d := range sub.Dispatches {
				if !commandExists(d) {
					fail("policy %s dispatches undeclared command %s", p.Name, d)
				}
			}
		}
	}
	// what a process does with its events at one version. A carried one gets no
	// new events, only the deliveries it has not finished, so a retired event is
	// no mistake there: dropping it would leave them without a handler.
	checkReaction := func(name string, carried bool, subs []*Subscription, effects, idempotent []string) {
		checkOnce(name, eventsOf(subs))
		seenEffects := map[string]bool{}
		for _, e := range effects {
			if seenEffects[e] {
				fail("%s declares effect %s twice", name, e)
			}
			seenEffects[e] = true
		}
		for _, e := range idempotent {
			if !seenEffects[e] {
				fail("%s marks undeclared effect %s @idempotent", name, e)
			}
		}
		for _, sub := range subs {
			evt := s.FindEvent(sub.Event)
			if evt == nil {
				fail("%s subscribes to undeclared event %s", name, sub.Event)
			} else if evt.Retired && !carried {
				fail("%s subscribes to @retired event %s — a retired event is never produced again, so the subscription can never fire", name, sub.Event)
			} else if evt.Service != "" && !evt.Publish {
				// foreign events are only reachable if the owner publishes;
				// the consuming side records them as published contracts.
				evt.Publish = true
			}
			for _, d := range sub.Dispatches {
				if !commandExists(d) {
					fail("%s dispatches undeclared command %s", name, d)
				}
			}
		}
	}
	for _, p := range s.Processes {
		if p.From != "" && p.From != FromHead && p.From != FromOrigin {
			fail("process %s: @from(%s) is not a start position — use @from(head) (the default: react to what happens after the deploy) or @from(origin) (replay the whole log)", p.Name, p.From)
		}
		if p.Retry != nil {
			if _, _, err := p.Retry.Durations(); err != nil {
				fail("process %s: %v", p.Name, err)
			}
		}
		if err := p.validateVersions(); err != nil {
			fail("process %s: %v", p.Name, err)
		}
		checkReaction("process "+p.Name, false, p.Subscriptions, p.Effects, p.Idempotent)
		for _, c := range p.Carried {
			checkReaction(fmt.Sprintf("process %s react @v(%d)", p.Name, c.Version), true, c.Subscriptions, c.Effects, c.Idempotent)
		}
	}
	// upcast coverage: each hop must sit below the current version, and the
	// declared hops must run contiguously up to it — a gap would strand
	// every version below the gap with no path to current.
	checkUpcasts := func(kind, name string, version int, upcasts []int) {
		if version == 0 {
			version = 1
		}
		seen := map[int]bool{}
		lowest := upcasts[0]
		for _, from := range upcasts {
			if seen[from] {
				fail("%s %s declares upcast @from(%d) twice", kind, name, from)
			}
			seen[from] = true
			if from < 1 || from >= version {
				fail("%s %s: upcast @from(%d) must name a version below the %s's @v(%d)", kind, name, from, kind, version)
			}
			if from < lowest {
				lowest = from
			}
		}
		for v := lowest; v < version; v++ {
			if !seen[v] {
				fail("%s %s: upcast coverage has a gap — @from(%d) is missing, so versions %d and below cannot reach @v(%d)", kind, name, v, lowest, version)
			}
		}
	}
	for _, e := range s.Events {
		if len(e.Upcasts) == 0 {
			continue
		}
		if e.Retired {
			fail("event %s is @retired and declares upcasts — a retired event is read as stored; lifting it forward has no reader to lift it for", e.Name)
			continue
		}
		checkUpcasts("event", e.Name, e.Version, e.Upcasts)
	}
	for _, c := range s.allCommands() {
		if len(c.Upcasts) > 0 {
			checkUpcasts("command", c.Name, c.Version, c.Upcasts)
		}
	}

	// @table entities become real columns: field names must not shadow the
	// meta columns, and @pii is incompatible (sealed ciphertext in a typed
	// column defeats both — keep PII entities in the doc store).
	for _, e := range s.Entities {
		checkReadRoles("entity", e.Name, e.ReadRoles)
		checkAllow("entity", e.Name, e.ReadAllow, e.State, nil)
		if !e.Table {
			continue
		}
		for name := range payloadProps(e.State) {
			switch name {
			case "service", "namespace", "id", "updated_at":
				fail("entity %s: field %s collides with a meta column of its @table — rename the field", e.Name, name)
			}
		}
		if pii := e.State.PIIFields(); len(pii) > 0 {
			fail("entity %s: @table and @pii are incompatible — typed columns cannot hold sealed values; keep this entity in the doc store (filters cannot match sealed fields anyway)", e.Name)
		}
	}

	// indexes: only meaningful on a @table entity (the doc store has no
	// real columns to index), every column must be a state field or a meta
	// column, and no two indexes may name the same columns the same way.
	for _, e := range s.Entities {
		if len(e.Indexes) == 0 {
			continue
		}
		if !e.Table {
			fail("entity %s: index declared without @table — only a @table entity has real columns to index", e.Name)
			continue
		}
		props := payloadProps(e.State)
		for _, idx := range e.Indexes {
			for _, c := range idx.Columns {
				switch c.Name {
				case "service", "namespace", "id", "updated_at":
					continue // meta columns, always present on a @table entity
				default:
					if props[c.Name] == nil {
						fail("entity %s: index names unknown column %s", e.Name, c.Name)
					}
				}
			}
		}
		for i, idx := range e.Indexes {
			for _, other := range e.Indexes[i+1:] {
				if indexColumnsEqual(idx.Columns, other.Columns) {
					fail("entity %s: index %s declared twice", e.Name, idx.Name)
				}
			}
		}
	}

	// @secret never belongs in a read model: entities exist to be queried,
	// and a credential must not be queryable. Track "configured" with an
	// explicit plain field instead.
	for _, e := range s.Entities {
		if sec := e.State.SecretFields(); len(sec) > 0 {
			fail("entity %s: @secret fields cannot be projected into entities — read models are queryable by design; project a plain boolean/fingerprint field instead", e.Name)
		}
	}

	// @table aggregates materialize state into typed columns too: the same
	// meta-column rules apply, @pii state fields are simply excluded from
	// the table (the sealed value stays in events/snapshots; keep a plain
	// derived field like ein_last4 for the queryable fact), and the
	// aggregate's name becomes a query surface — it must not collide with
	// an entity's.
	for _, a := range s.Aggregates {
		if !a.Table {
			continue
		}
		pii := map[string]bool{}
		for _, f := range a.State.PIIFields() {
			pii[f] = true
		}
		hasPlain := false
		for name := range payloadProps(a.State) {
			if pii[name] {
				continue
			}
			hasPlain = true
			switch name {
			case "service", "namespace", "id", "updated_at", "loom_version":
				fail("aggregate %s: state field %s collides with a meta column of its @table — rename the field", a.Name, name)
			}
		}
		if !hasPlain {
			fail("aggregate %s: @table needs at least one non-@pii state field — sealed values never land in typed columns", a.Name)
		}
		for _, e := range s.Entities {
			if e.Name == a.Name {
				fail("aggregate %s: @table shares the entity query surface — entity %s must be renamed or dropped", a.Name, e.Name)
			}
		}
	}

	// series: append-only observations in typed columns. The time field
	// and every dim/key become NOT NULL identity columns, so they must be
	// required scalars; @pii is incompatible for the @table reason (and a
	// bulk-appended observation has no stream to key a DEK on); the name
	// becomes a query surface, so it must be unique across shapes.
	for i, sr := range s.Series {
		for _, other := range s.Series[i+1:] {
			if other.Name == sr.Name {
				fail("series %s declared twice", sr.Name)
			}
		}
		for _, a := range s.Aggregates {
			if a.Name == sr.Name {
				fail("series %s collides with aggregate %s — both become a query surface", sr.Name, a.Name)
			}
		}
		for _, r := range s.Records {
			if r.Name == sr.Name {
				fail("series %s collides with record %s — both become a query surface", sr.Name, r.Name)
			}
		}
		for _, e := range s.Entities {
			if e.Name == sr.Name {
				fail("series %s collides with entity %s — both become a query surface", sr.Name, e.Name)
			}
		}
		if sr.State == nil || len(sr.State.Properties) == 0 {
			fail("series %s has no fields", sr.Name)
			continue
		}
		props := payloadProps(sr.State)
		required := map[string]bool{}
		for _, r := range sr.State.Required {
			required[r] = true
		}
		for name := range props {
			switch name {
			case "service", "namespace":
				fail("series %s: field %s collides with a meta column of its table — rename the field", sr.Name, name)
			}
		}
		if pii := sr.State.PIIFields(); len(pii) > 0 {
			fail("series %s: @pii/@secret fields cannot live in a series — typed columns cannot hold sealed values, and bulk-appended observations have no stream to key on", sr.Name)
		}
		if sr.Time == "" {
			fail("series %s needs @time(field) — the timestamp rows are ranged and bucketed on", sr.Name)
		} else if f := props[sr.Time]; f == nil {
			fail("series %s: @time(%s) is not a field", sr.Name, sr.Time)
		} else if f.Type != "string" || f.Format != "date-time" || f.Nullable || !required[sr.Time] {
			fail("series %s: @time(%s) must be a required timestamp field", sr.Name, sr.Time)
		}
		if len(sr.Dims) == 0 {
			fail("series %s needs @dim(field, ...) — at least one dimension to group and dedup on", sr.Name)
		}
		checkIdent := func(kind string, fields []string) {
			seen := map[string]bool{}
			for _, d := range fields {
				if seen[d] {
					fail("series %s: @%s names %s twice", sr.Name, kind, d)
				}
				seen[d] = true
				if d == sr.Time {
					fail("series %s: @%s(%s) duplicates @time — the time field is always part of row identity", sr.Name, kind, d)
					continue
				}
				f := props[d]
				if f == nil {
					fail("series %s: @%s(%s) is not a field", sr.Name, kind, d)
					continue
				}
				if !scalarColumn(s, f) || f.Nullable || !required[d] {
					fail("series %s: @%s(%s) must be a required scalar field (string, uuid, timestamp, int, float, bool, or an enum)", sr.Name, kind, d)
				}
			}
		}
		checkIdent("dim", sr.Dims)
		checkIdent("key", sr.Keys)
		if len(sr.Keys) > 0 && sr.CompressDays > 0 {
			fail("series %s: @compress cannot be used with @key", sr.Name)
		}
		if len(sr.Keys) > 0 && len(sr.Rollups) > 0 {
			fail("series %s: @rollup cannot be used with @key", sr.Name)
		}
		if sr.CompressDays < 0 {
			fail("series %s: negative @compress age", sr.Name)
		}
		if sr.CompressDays > 0 && sr.RetainDays > 0 && sr.CompressDays >= sr.RetainDays {
			fail("series %s: @compress(%dd) must be under @retain(%dd) — a chunk would be dropped before it is compressed", sr.Name, sr.CompressDays, sr.RetainDays)
		}
		seenUnit := map[string]bool{}
		for _, u := range sr.Rollups {
			if !slices.Contains(SeriesRollupUnits, u) {
				fail("series %s: @rollup(%s) is not a rollup unit (%s)", sr.Name, u, strings.Join(SeriesRollupUnits, ", "))
			}
			if seenUnit[u] {
				fail("series %s: @rollup names %s twice", sr.Name, u)
			}
			seenUnit[u] = true
		}
	}

	for _, e := range s.Entities {
		for _, j := range e.Joins {
			if payloadProps(e.State)[j.Field] != nil {
				fail("entity %s: join %s collides with a state field", e.Name, j.Field)
			}
			if !j.List {
				// a single join follows a local field to the target's id
				f := payloadProps(e.State)[j.Via]
				if f == nil {
					fail("entity %s: join %s via %s — no such field on the entity", e.Name, j.Field, j.Via)
				} else if f.Type != "string" || f.Format != "uuid" {
					fail("entity %s: join %s via %s must follow a uuid field", e.Name, j.Field, j.Via)
				}
			}
			if j.Service != "" && j.Service != s.Service {
				continue // foreign target: the gateway validates at compose time
			}
			target := s.FindEntity(j.Entity)
			if target == nil {
				fail("entity %s: join %s targets undeclared entity %s", e.Name, j.Field, j.Entity)
			} else if j.List && payloadProps(target.State)[j.Via] == nil {
				fail("entity %s: join %s via %s — no such field on %s", e.Name, j.Field, j.Via, j.Entity)
			}
		}
	}

	for _, p := range s.Projections {
		if s.FindEntity(p.Entity) == nil {
			fail("projection %s projects into undeclared entity %s", p.Name, p.Entity)
		}
		var cases []string // of the switch that a fold or a key makes
		for _, sub := range p.Subscriptions {
			if p.Fold || sub.Key != "" {
				cases = append(cases, sub.Event)
			}
		}
		checkOnce("projection "+p.Name, cases)
		for _, sub := range p.Subscriptions {
			evt := s.FindEvent(sub.Event)
			if evt == nil {
				fail("projection %s subscribes to undeclared event %s", p.Name, sub.Event)
			} else if evt.Service != "" && evt.Payload == nil {
				fail("projection %s: declare consume %s.%s { ... } with the fields to store and replay, or use a process to emit a local event", p.Name, evt.Service, evt.Name)
			} else if evt.Retired {
				fail("projection %s subscribes to @retired event %s — a retired event is never produced again; drop the `on` and rebuild if the fold must forget it", p.Name, sub.Event)
			}
			if sub.Key == "" || evt == nil {
				continue
			}
			// key(field) routing needs a required uuid field on the event
			// payload — a missing key would route to the nil row
			field := payloadProps(evt.Payload)[sub.Key]
			required := false
			if evt.Payload != nil {
				for _, r := range evt.Payload.Required {
					required = required || r == sub.Key
				}
			}
			if field == nil {
				fail("projection %s: key(%s) is not a field of event %s", p.Name, sub.Key, sub.Event)
			} else if field.Type != "string" || field.Format != "uuid" || field.Nullable || !required {
				fail("projection %s: key(%s) on %s must be a required uuid field", p.Name, sub.Key, sub.Event)
			}
		}
	}

	// command payload fields must not collide with the dispatch envelope:
	// CommandBase marshals aggregate_id + namespace at the same JSON level,
	// so a payload field with either name is unreachable over HTTP/GraphQL.
	envelope := func(cmds []*Command, owner string) {
		for _, c := range cmds {
			for name := range payloadProps(c.Payload) {
				if name == "aggregate_id" || name == "namespace" {
					fail("%s command %s: field %s collides with the command envelope — rename the field", owner, c.Name, name)
				}
			}
		}
	}
	for _, a := range s.Aggregates {
		envelope(a.Commands, "aggregate "+a.Name)
	}
	for _, r := range s.Records {
		envelope(r.Commands, "record "+r.Name)
	}

	// enums: closed string sets. Names share the type namespace (a ref
	// resolves to exactly one of them); values must be legal GraphQL enum
	// value names so the gateway can serve them as real enum types.
	enumValueRe := regexp.MustCompile(`^[_A-Za-z][_0-9A-Za-z]*$`)
	for _, e := range s.Enums {
		if len(e.Values) == 0 {
			fail("enum %s has no values", e.Name)
		}
		if s.FindType(e.Name) != nil {
			fail("enum %s collides with type %s", e.Name, e.Name)
		}
		seenVals := map[string]bool{}
		for _, v := range e.Values {
			if !enumValueRe.MatchString(v) {
				fail("enum %s: value %q is not a legal enum value name", e.Name, v)
			}
			if seenVals[v] {
				fail("enum %s declares value %s twice", e.Name, v)
			}
			seenVals[v] = true
		}
	}

	// @pii placement: encrypt-at-rest applies to what the runtime persists
	// under a stream's data key — states, local unpublished events, and
	// command payloads (commands rest in timers and batch items).
	// Published events cross the bus in plaintext, foreign events belong
	// to another service's keys, and named types would smuggle PII
	// anywhere.
	noPII := func(pl *Payload, what string) {
		for name, f := range payloadProps(pl) {
			if f.PII {
				fail("%s field %s: %s", what, name, "@pii is only valid on commands, local unpublished events and aggregate/record/entity states")
			}
		}
	}
	for _, t := range s.Types {
		noPII(t.Payload, "type "+t.Name)
	}
	for _, e := range s.Events {
		if e.Service != "" {
			noPII(e.Payload, "consumed event "+e.Name)
			continue
		}
		if e.Publish {
			for name, f := range payloadProps(e.Payload) {
				if f.PII {
					fail("event %s field %s: @publish and @pii are incompatible — published events cross the bus in plaintext; keep PII on a private event", e.Name, name)
				}
			}
		}
	}

	s.validateReads(fail)
	for _, r := range s.Reads {
		checkReadRoles("read", r.Name, r.Roles)
		if state, _, _ := s.readSource(r); state != nil {
			checkAllow("read", r.Name, r.Allow, state, nil)
		}
	}

	var missing []string
	seen := map[string]bool{}
	var walk func(pl *Payload, root bool, at string)
	walk = func(pl *Payload, root bool, at string) {
		if pl == nil {
			return
		}
		if pl.Ref != "" && s.FindType(pl.Ref) == nil && s.FindEnum(pl.Ref) == nil && !seen[pl.Ref] {
			seen[pl.Ref] = true
			missing = append(missing, pl.Ref)
		}
		// nested object literals must be named types: generated code stays
		// flat and cross-language contracts stay referencable.
		if !root && len(pl.Properties) > 0 {
			fail("%s: nested object fields must use a declared type", at)
		}
		walk(pl.Items, false, at)
		for name, sub := range pl.Properties {
			walk(sub, false, at+"."+name)
		}
	}
	for _, a := range s.Aggregates {
		walk(a.State, true, "aggregate "+a.Name)
		for _, c := range a.Commands {
			walk(c.Payload, true, "command "+c.Name)
		}
	}
	for _, r := range s.Records {
		walk(r.State, true, "record "+r.Name)
		for _, c := range r.Commands {
			walk(c.Payload, true, "command "+c.Name)
		}
	}
	for _, e := range s.Entities {
		walk(e.State, true, "entity "+e.Name)
	}
	for _, sr := range s.Series {
		walk(sr.State, true, "series "+sr.Name)
	}
	for _, e := range s.Events {
		walk(e.Payload, true, "event "+e.Name)
	}
	for _, t := range s.Types {
		walk(t.Payload, true, "type "+t.Name)
	}
	for _, r := range s.Reads {
		walk(r.Args, true, "read "+r.Name)
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		fail("undeclared types: %v", missing)
	}

	for _, a := range s.Aggregates {
		sup := a.SupervisedBy
		if sup == nil {
			continue
		}
		var parent *Aggregate
		for _, b := range s.Aggregates {
			if b.Name == sup.Parent {
				parent = b
			}
		}
		switch {
		case parent == nil:
			fail("aggregate %s: @supervised_by names %s, which is not an aggregate of %s", a.Name, sup.Parent, s.Service)
		case !parent.Loop:
			fail("aggregate %s: @supervised_by names %s, which has no @loop: a supervisor is told through its look", a.Name, sup.Parent)
		case parent.Name == a.Name:
			fail("aggregate %s: an aggregate cannot supervise itself", a.Name)
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("schema %s:\n  - %s", s.Service, joinLines(errs))
	}
	return nil
}

// keyColumn reports whether a state field can be a part of a natural key: a
// scalar whose equality is exact, which leaves out floats and timestamps.
func keyColumn(s *Schema, pl *Payload) bool {
	return scalarColumn(s, pl) && pl.Type != "number" && pl.Format != "date-time"
}

// KeyIndex is the index a @key declares over an aggregate's mirror table; nil
// without one. Its name carries the parts, because Migrate creates an index by
// name and never redefines one: a changed key has to be a new index.
func (a *Aggregate) KeyIndex() *Index {
	if len(a.Key) == 0 {
		return nil
	}
	cols := []IndexColumn{{Name: "service"}, {Name: "namespace"}}
	for _, part := range a.Key {
		cols = append(cols, IndexColumn{Name: part})
	}
	name := "loom_key_" + snakeCase(a.Name) + "_" + strings.Join(a.Key, "_")
	if len(name) > maxIndexName {
		sum := sha256.Sum256([]byte(name))
		name = name[:maxIndexName-9] + "_" + hex.EncodeToString(sum[:4])
	}
	return &Index{Name: name, Columns: cols}
}

// maxIndexName is the longest name PostgreSQL keeps whole.
const maxIndexName = 63

// scalarColumn reports whether a field compiles to a real comparable SQL
// column (not jsonb) — the shape series identity fields must have.
func scalarColumn(s *Schema, pl *Payload) bool {
	if pl == nil {
		return false
	}
	if pl.Ref != "" {
		return s.FindEnum(pl.Ref) != nil
	}
	switch pl.Type {
	case "string":
		return pl.Format != "byte" // uuid, date-time, plain strings; bytes ride jsonb
	case "integer", "number", "boolean":
		return true
	}
	return false
}

// defaultPagingIndexColumns is the index every @table entity gets whether
// or not it declares one itself: newest-first paging scoped to one
// service and namespace, with id as the stable tie-breaker — the same
// shape a `query (updated_at desc nulls last)` line would desugar into.
func defaultPagingIndexColumns() []IndexColumn {
	return []IndexColumn{
		{Name: "service"},
		{Name: "namespace"},
		{Name: "updated_at", Desc: true, Nulls: "last"},
		{Name: "id", Desc: true},
	}
}

// defaultIndexName derives a deterministic index name from the entity and
// its columns, for an index whose SDL left the name unstated:
// idx_<entity, snake_case>_<col>_<col>...
func defaultIndexName(entity string, cols []IndexColumn) string {
	var b strings.Builder
	b.WriteString("idx_")
	b.WriteString(snakeCase(entity))
	for _, c := range cols {
		b.WriteByte('_')
		b.WriteString(c.Name)
	}
	return b.String()
}

// snakeCase converts a CamelCase schema name to snake_case.
func snakeCase(name string) string {
	var b strings.Builder
	for i, r := range name {
		if r >= 'A' && r <= 'Z' {
			if i > 0 && !(name[i-1] >= 'A' && name[i-1] <= 'Z') {
				b.WriteByte('_')
			}
			b.WriteRune(r + ('a' - 'A'))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// indexColumnsEqual reports whether two indexes name the same columns, in
// the same order, with the same direction and null placement — the
// "declared twice" case Validate refuses.
func indexColumnsEqual(a, b []IndexColumn) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func payloadProps(pl *Payload) map[string]*Payload {
	if pl == nil {
		return nil
	}
	return pl.Properties
}

func joinLines(lines []string) string {
	out := ""
	for i, l := range lines {
		if i > 0 {
			out += "\n  - "
		}
		out += l
	}
	return out
}

func containsString(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}
