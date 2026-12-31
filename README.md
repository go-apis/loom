# Loom

A schema-first event-sourcing framework for Go. You declare aggregates,
commands, events, and reactions in a `.loom` schema; `loom generate` emits
the typed models, folds, and registry; you implement the handler stubs; the
runtime executes them on Postgres. Change the schema and the compiler walks
you through what's left — the gqlgen loop, for event sourcing.

What each feature does, and the hand-written code it makes unnecessary:
[docs/features.md](docs/features.md). `go tool loom adopt` lists the places
a service still writes that code.
See the [architecture and contributor map](docs/architecture/overview.md) for code paths and tests.
For proposed work, see the [workflow and evidence backlog](docs/notes/workflow-backlog.md).

```
service orders

aggregate Order @snapshot(5) {
  state {
    status: string
    total_cents: int
  }

  command PlaceOrder {
    items: [OrderItem]!
    currency: string!
  } -> OrderPlaced

  event OrderPlaced @publish {
    status: string!
    total_cents: int!
  }
}

process shipOnPayment {
  on billing.InvoicePaid -> ShipOrder
}
```

Inspect a project offline with `loom diagnostics --dir .`. The [diagnostics guide](docs/notes/diagnostics.md) documents the versioned JSON contract, readiness checks and live operator API.

Cloud adapters now live under `providers/`. See the [breaking import changes](docs/migrations/provider-imports.md).

## The loop

```sh
loom init orders        # loom.yml (schema: schema/) + schema/orders.loom
$EDITOR schema/orders.loom
loom generate           # models, folds, registry (regenerated) + stubs (yours)
loom generate --dry-run # list pending creates, updates and removals without writing
loom generate --diff    # show the same changes as unified diffs
loom generate --check   # write nothing; exit non-zero naming stale or missing loomgen files
go build ./...          # compile errors are your to-do list
```

Choose one preview mode or `--check`. Both previews exit successfully on
pending changes, print nothing when clean, and include new implementation
stubs and obsolete Loom outputs. They refuse to replace handwritten files.
Use `--check` for CI: it fails on generated drift and unindexed reads, not
missing stubs. Preview only trusted projects; diffs include source text.

The schema is a directory. `schema: schema/` in loom.yml reads every
`*.loom` file under `schema/`, at any depth, as one schema: the files are
joined in path order and parsed once, so an aggregate in
`schema/billing/invoice.loom` can emit an event declared in
`schema/orders.loom`, and an error names the file and line
(`schema/billing/invoice.loom:12: …`). **A new aggregate is a new file** —
two features adding aggregates never edit the same file, so they never
conflict. `schema:` may also name a single file or a glob, and
`loom check schema/` checks a directory without generating.
Use `loom graph` to trace event dependencies across services offline.
[Examples and report formats](docs/notes/event-dependency-graph.md).
Compare two versions with `loom compat --old PATH --new PATH`.
[Compatibility rules and CI usage](docs/notes/schema-compatibility.md).

Open every file with the service header. The first file *by path* must
start with `service orders` — and that is not necessarily the file you
think of as the home file: `billing/invoice.loom` sorts before
`orders.loom`. Later files may repeat the same header (a different name is
refused) or leave it out, but repeating it in every file means no rename
or new file can ever leave the first file headerless:

```
schema/
  billing/invoice.loom    # service orders; aggregate Invoice { … }
  orders.loom             # service orders; shared enums, types and events
  shipping/shipment.loom  # service orders; aggregate Shipment { … }
```

A declaration must end in the file it starts in.

A feature can add an enum member from its own file with `+=`; the home
file's values come first, then each extension in path order:

```
// schema/orders.loom
enum Priority { low normal }

// schema/expedite/expedite.loom
enum Priority += { high urgent }
```

A second plain `enum Priority { … }` is refused, so an accidental name
clash stays an error.

Stubs are generated once and never rewritten — your business logic lives in
ordinary Go files implementing generated interfaces. Everything else
regenerates on every run.

Handlers read state through their context — `loom.Load`, `loom.GetRecord`,
`loom.GetEntity`, and `loom.QueryRecords` and `loom.QueryEntities` for
lists — so handler structs hold only genuine external dependencies, and
there's no client to plumb into the registry. In a command handler or a
policy they read on the dispatch's own transaction: they need no second
pooled connection, and they see the records and `@table` aggregates its
earlier commands wrote (a projection's entity still lags). Reads are
the only injected capability: dispatching from inside a handler would nest
units of work, so reactions return commands instead.

**A known limit**, as in `v0.223.0`: your code gets the state and the event that
Loom goes on with, not a copy. Code that changes one, rather than recording an
event, changes what Loom goes on with and may save: a snapshot, a `@table` row,
the event for the next policy or attempt. The same holds for what else Loom hands
your code, such as a command, the bytes that an upcast gets (a timer whose upcast
writes to them fires again and again), the answer of `LookingAt` or the handle of
a resource. Only read these. What a migration of an operation and a policy
comparison give your functions are copies, and so is what `Migrating` answers.

Aggregate and record handlers return `(loom.Events, error)`. Return one or
more event payloads in order with `loom.Emit`:

```go
func (h *Cart) AddItem(ctx context.Context, state *loomgen.Cart, cmd *loomgen.AddItem) (loom.Events, error) {
    if cmd.Items == 0 {
        return loom.NoChange()
    }
    return loom.Emit(&loomgen.ItemAdded{Items: state.Items + cmd.Items})
}
```

`loom.NoChange()` is shorthand for `nil, nil`, not a rollback of record
mutations. Policies, processes and loops return `(loom.Commands, error)`;
use `return loom.Issue(first, second)` for follow-up commands. These helpers
only build return values. Loom still checks the schema contracts before
appending events or dispatching commands. `Events` and `Commands` are aliases
for `[]loom.DomainEvent` and `[]loom.Command`, so existing handlers need no
edits. Upgrade the runtime together with the generator before regenerating.

Closed value sets are `enum` declarations, referenced like named types:

```
enum TinStatus { unknown pending_match matched mismatched }
...
tin_status: TinStatus
```

An enum is its string value at rest and on the wire; generated code gets
a named string type with constants (`TinStatusMatched`) and `Valid()`,
commands with enum fields get a generated `Validate()` the dispatcher
runs before any handler (a value outside the set never reaches the
domain, nor does an empty required one, in the types the command takes
too: `lines[1].care.handling must be one of the Handling values`), the
gateway serves real GraphQL enum types (invalid inputs die
at coercion), the SDL/OpenAPI contracts carry the value sets, and
`@table` columns stay `text`. Values must be legal GraphQL enum names —
`1099-NEC` stays a plain string.

An enum is declared once; any file may add members with
`enum TinStatus += { disputed }`. With `split_generated: true`, extensions in
distinct feature files get [separate Go output](docs/notes/split-generated.md#two-features-extending-one-enum).
Values keep declaration order (the home
block's first, then each extension's in file-path order). An extension with
no home, a second home block of the same name, a value declared twice
across blocks, and an empty extension are refused with `path:line`.

Stubs land flat in the service root by default; `layout: folders` in
loom.yml gives each kind its own package instead —

```
myservice/
  loomgen/              # generated, regenerated every run
    loom_gen.go         # fixed: Impl, NewRegistry; names nothing in the schema
    upcasts_gen.go      # EventUpcasts / CommandUpcasts, once an upcast is declared
    look_gen.go         # the Look interface, once an aggregate declares @loop
    <aggregate>_gen.go  # one per aggregate and record: order_gen.go, …
    <name>_<kind>_gen.go  # one per policy, process, projection and
                        # schedule: ship_on_payment_process_gen.go, …
    <schema file>_types_gen.go  # one per .loom file: its enums, types,
                        # shared events, entities and series
    models_gen.go       # only what no schema file declares
    tables_gen.sql      # DDL for @table and series
  aggregates/           # yours, generated once
  records/
  policies/
  processes/
  registry.go           # impl.X(&aggregates.X{}), impl.Y(&processes.Y{}), …
```

**Reducing merge conflicts:** set `split_generated: true` in `loom.yml` to
split shared Go declarations and SQL by name instead of sharing
`<schema file>_types_gen.go` and `tables_gen.sql`. This is independent of
`layout` and `wire`. [Rollout, examples and limits](docs/notes/split-generated.md).
The layout shown above remains the default. Already in a conflict?
[Inspect and resolve generated conflicts](docs/notes/merge-generated.md)
with `loom merge --check` and `loom merge --resolve-generated`.

Each aggregate and record has its own `loomgen/<snake name>_gen.go`
(`LedgerEntry` → `ledger_entry_gen.go`). It holds the aggregate's commands,
the events only it emits, its state and fold, its `Handlers` interface, and
its binding method on `Impl`. It registers itself with `NewRegistry`.
Each policy, process and `@fold` projection has its own file the same way
(`shipOnPayment` → `ship_on_payment_process_gen.go`): its `Reactions` or
`Folds` interface, its binding method and its definition. A projection
loom folds itself and a schedule each have a file with their definition
alone. Enums, types, shared events, `@table` entities and series are
registered by their schema file's `_types_gen.go`. No file lists the
whole registry: `loom_gen.go` holds `Impl` and `NewRegistry`, and reads
what each file registered for itself.
The fixed files name none of them. Adding one adds only its own
file, so two branches that each add an aggregate or a process do not
conflict in
`loomgen/` ([ADR 0008](docs/adr/0008-one-generated-file-per-aggregate.md)).
`registry.go` binds each one by its method:

```go
impl := loomgen.Impl{}
impl.Order(&Order{})                 // one call per aggregate and record
impl.ShipOnPayment(&ShipOnPayment{}) // and per policy, process and @fold projection
return loomgen.NewRegistry(impl)
```

`NewRegistry` adds aggregates, then records, policies, processes and
`@fold` projections, each kind in name order, so policies reacting to one
event run in name order. One whose
implementation was never bound panics at boot, naming the call to add
(`loomgen: aggregate Payee has no handlers — call impl.Payee(...)`).

A binding method answers its `Impl`, so a test builds one in a single
expression, `*new(loomgen.Impl).Order(h).ShipOnPayment(p)`. And
`loomgen.BoundBy(&impl)` reads what is bound, by the same names, nil
when nothing is: `impl.Order(logged{loomgen.BoundBy(&impl).Order()})`
wraps a handler before the `Impl` becomes a registry.
`loomgen.NewPartialRegistry(impl)` is the whole registry from an `impl`
that binds only part of it, for a test of one handler: what nothing is
bound to keeps its definition and panics only when it is called.

## Wiring by convention

Under `layout: folders` every declaration's implementation has an
obvious home — `aggregates.Order`, `processes.ShipOnPayment` — and a
hand-kept `registry.go` adds only a line per declaration saying so: a
list every new declaration edits, and two branches adding one each
collide on. Set `wire:` and loom writes that line itself, in a file of
its own per declaration:

```yaml
schema: schema/*.loom
layout: folders
wire: wire
```

```
wire/order_aggregate_gen.go          impl.Order(&aggregates.Order{})
wire/shiponpayment_process_gen.go    impl.ShipOnPayment(processes.NewShipOnPayment(deps))
wire/wire_gen.go                     Impl(deps), Configure
```

The implementation of a declaration `X` is, in its kind's package, the
constructor `NewX` when there is one — taking nothing, or the one
dependency type every constructor of the service shares, which becomes
`wire.Deps` — and otherwise the type `X`. `registry.go` is written once
and builds the registry from `wire.Impl(deps)`; adding an aggregate or
a process adds a file and edits none. What a convention cannot say is a
`Configure` in a hand-written file of the package, run on the
implementation before it is bound:

```go
// wire/goal.go
func init() {
    Configure(func(g *aggregates.Goal, s *processes.Services) {
        g.InProgress = func(ctx context.Context, ns string, project uuid.UUID) ([]uuid.UUID, error) {
            return processes.GoalsInProgress(ctx, s, ns, project)
        }
    })
}
```

## Keeping loomgen current

A loom bump can change what `loom generate` emits, so the generated files
can go stale without a compile error. Put this in CI, in each directory
with a loom.yml:

```sh
go tool loom generate --check
```

It renders every loomgen file in memory, writes nothing, and exits non-zero
naming each file whose bytes differ from disk or that is missing. Stubs
(the files that are yours) are never compared. To fix a failure, regenerate
and commit:

```sh
go tool loom generate
```

Rendering is deterministic: the same schema gives the same files, byte for
byte. `generate` deletes a generated file that the schema no longer
produces, such as a renamed or removed aggregate's `<name>_gen.go`, and
prints `removed <path>`. `--check` names such a file stale. It recognises
loom's files by their `Code generated by loom generate` header and never
touches a file without it, or a stub.

If a rebase or merge conflicts under `loomgen/`, resolve the `.loom` files,
take either side of each generated file, regenerate, and commit what the
generator wrote. Never hand-merge generated code.

**Upgrading to one file per declaration.** The first regenerate moves each
aggregate's, record's, policy's, process's and `@fold` projection's code
into its own file. `Impl` loses the field it had for each, so a
`registry.go` that sets them no longer compiles. Move each to a binding
call of the same name; only `Upcasts` stays a field:

```go
// before
return loomgen.NewRegistry(loomgen.Impl{Order: &Order{}, ShipOnPayment: &ShipOnPayment{}})

// after
impl := loomgen.Impl{}
impl.Order(&Order{})
impl.ShipOnPayment(&ShipOnPayment{})
return loomgen.NewRegistry(impl)
```

Code that read a reactor back off the `Impl` (`impl.ShipOnPayment.X`) keeps
its own reference to it instead. Policies that react to the same event now
run in name order, where they ran in schema order. The regenerate also
removes `loomgen/registry_gen.go`: `Impl` and `NewRegistry` are in
`loom_gen.go` now, under the same names, and the registry's lists (enums,
types, projections, tables, schedules, series) come out in name order.

Or delete `registry.go` and run `go tool loom generate` to get a fresh stub.
Type names and the `Handlers` interfaces are unchanged.

`loom init` adds `tool github.com/go-apis/loom/cmd/loom` to the go.mod in
the current directory (go 1.24 or newer; run `go get -tool
github.com/go-apis/loom/cmd/loom@<version>` or `go mod tidy` so it has a
require line). The generator is then pinned by the same line a loom bump
moves, so the bump moves the generator's version with it. For an existing
service, add the directive yourself. See
[ADR 0005](docs/adr/0005-generator-is-pinned-and-checked.md).

### The agent skill

```sh
go tool loom skill          # writes .claude/skills/loom/SKILL.md at the repository root
go tool loom skill --check  # in CI, beside generate --check
```

Agents working in a loom service read this skill before they touch a
schema: the loop, the pinned generator, naming, effects. It is stamped
with the loom version that wrote it, so a bump rewrites it; `loom init`
writes it for a new service ([ADR 0007](docs/adr/0007-loom-writes-its-agent-skill.md)).

### Naming a reactor

Name a process or policy for what it does — `shipOnPayment`,
`productManifests` — not for the aggregate it serves. If a reactor does
export to a name that is taken — by an aggregate, a record, a
projection beside a process, or a field of `Impl` (`Look`, `Upcasts`) — the method that
binds it takes its kind (`FleetStallProcess`, `…Policy`,
`…Projection`) so the package compiles; its runner keeps the declared
name
([ADR 0006](docs/adr/0006-a-reactor-named-after-an-aggregate.md)).
`loom generate` refuses two processes or policies, or two `@fold` projections, whose names are too
alike (`shipOrder` and `ship_order`): once one of them is removed, its code
could run as the other ([which pairs](docs/adr/0006-a-reactor-named-after-an-aggregate.md#pairs-that-are-refused)).

The check of the schema does not prove that Go accepts every name and type in it.
Two processes of one name, or a type that holds itself, pass the check, and `go build`
refuses the generated Go. Do not start the name of a declaration with an underscore: Go
ignores its files, and the service can build and run without it. ADR 0006
[describes this limit](docs/adr/0006-a-reactor-named-after-an-aggregate.md#names-and-types-that-go-refuses).

## Execution semantics (there are exactly three)

| declaration | runs | guarantees |
|---|---|---|
| `policy` | inside the producing transaction | atomic with the triggering event; local events only |
| `process` | async | local events: checkpointed off the log (no bus), one instance at a time per runner; foreign events: bus + dedup; retries then loud parking to dead letters (`@retry(max, min..max)` re-arms an exhausted reaction as a durable timer first). A process with no checkpoint row starts at the log's head (`@from(head)`, the default): it reacts to what happens after it is deployed, never to the service's whole history. Declare `@from(origin)` to replay everything (a backfill) |
| `projection` | async | checkpointed catch-up over the global sequence, one instance at a time per runner; entity writes + checkpoint in one tx; `Rebuild()` refolds from history |

`Start` is safe on every instance of a scaled-out service. Each
projection step takes a transaction-scoped advisory lock (its folds and
checkpoint are one transaction anyway), so one instance folds at a time.
The local-event processes are led: one instance per service holds a
session-scoped advisory lock on a dedicated connection and its process
runners react; the rest yield — a reaction is an external call that must
not pin a pool connection, so the lease costs one connection, only while
leading. Postgres drops the lease with the session, so a crashed or
scaled-down leader is replaced at the followers' next poll; across that
hand-over the guarantee is the at-least-once processes carry anyway.
`Client.Leading()` says whether this instance leads. The relay and the
timer/batch runners claim with `SKIP LOCKED` and need no election.

A deploy moves the lease to the new build. The instance's generation
names the leader's lease session: `Config.Generation`, else
`LOOM_GENERATION`, which the deploy sets to its Unix time
(`gcloud run deploy … --update-env-vars LOOM_GENERATION=$(date +%s)`, on
every deploy), else on Cloud Run the revision's `createTime` from the
Cloud Run Admin API (the service account needs `run.revisions.get`). Not
the number in the revision's name: Cloud Run does not number revisions in
deploy order. A follower of a
strictly newer generation asks the leader to yield, the leader finishes
the reaction it is on and lets go, and a leader that does not answer
within two polls (a throttled or wedged instance) has its session ended.
An equal or older generation never takes the lease, and with no
generation the election is as above. See
[ADR 0010](docs/adr/0010-a-newer-generation-takes-the-process-lease.md).

A rollback is checked the other way. The store remembers the release
that first wrote each event type, and a build of an older release refuses
to `Start` against it with a `*loom.FloorError` naming the type and the
release to start instead, since it could not decode what is stored. Tell
loom the build's release with `Config.Release`, else `LOOM_RELEASE`: a
number that belongs to the code, the same every time one build is
deployed and larger for every later build (a build number, a commit
count). Not the generation, which a rollback's deploy raises. A build
that states none is never refused, and the floors it writes are zero,
which hold no build back. `Client.EventFloors` lists them. See
[ADR 0013](docs/adr/0013-an-event-type-has-a-release-floor.md).

The first release that declares a [workflow version](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md)
(`@v` on a loop or a process) leaves a floor too, under the name `workflow
versions (@v)`, when it starts or first creates work. An older Loom does not
read versions, and would run all work with its one handler. **A build with no
release is not protected**: if the build that declares the version states
none, no floor is written, and if the older build states none, it starts.
Such a service must finish its work, or migrate it, before it goes back past
its first `@v`. So state a release in the deploy before that one, at the latest.

The first `Client.MigrateOperation` to another policy revision leaves one as well, under `operation
policy migrations`, also in a service without `@v`. It refuses only a Loom from before such
migrations, which would go on under the frozen policy. [An operator can lift
it](docs/notes/workflow-recovery.md#migrating-the-policy-of-an-operation).

**On Cloud Run:** background runners need instance-based CPU allocation
and a live instance; Pub/Sub push alone does not wake local timers or an
unpublished outbox. See [the deployment and watch checklist](docs/cloud-run.md)
and [the runtime review/benchmarks](docs/measurements/background-runtime-review.md).

Budget the pool for the listener and process lease: a started client
holds one connection per active `LISTEN` session (closed and replaced on
reconnect), plus the lease connection while it leads, plus another while it
leads the work on [held resources](docs/notes/held-resources.md), and
everything else — `Dispatch`, `Load`, the readers, the relay — queues
behind what is left. `pgxpool` defaults to `max(NumCPU, 4)` connections,
so two services sharing one pool on a four-core host park all four and
deadlock. Size `MaxConns` for the services on the pool, not for the host.
`Start` refuses a pool without room for the connections this client may keep (up
to three), one for each timer it fires at once and one more, and names the
smallest that works ([the count](docs/cloud-run.md#postgres-connections)). It
knows of one client only.

A process reacts to what happens after it is deployed. On `Start`, a
process with no checkpoint row is checkpointed at the log's head before
its runner can take a step, so shipping a new process into a service
with years of history does not replay that history through it (and does
not perform its effects for it). Say so explicitly when you want the
opposite — a backfilling process:

```
process backfillTaxIds @from(origin) {   // @from(head) is the default
  on PayeeRegistered
}
```

Only a brand-new process is affected: a process that has checkpointed
before — a redeploy, a rolling restart — keeps the position it had.

A reaction that fails gets up to three in-process attempts (100/200ms
between attempts),
then parked to dead letters. That covers a blip, not a gateway that is
down for minutes. Declare `@retry` to keep trying durably first:

```
process captureOnPaid @retry(20, 5s..5m) {   // 20 more attempts, 5s..5m apart
  on InvoicePaid
  effect gateway_capture
}
```

Once the in-process attempts run out, the reaction becomes a `loom:retry`
row in `loom_timers` — keyed by process and event, so a redelivery joins
it rather than doubling it — and re-fires after an exponential, jittered
backoff between the bounds. `GET /retries` shows it with its last error
[while it waits](#seeing-why-a-reaction-waits). Only
when the 20th durable attempt fails does the event park, exactly as it
would have without `@retry`. Journaled effects make the repeats safe: a
`done` capture replays, a failed one re-runs.
Projections are unaffected either way; folding from the origin is what a
read model is, and `Rebuild()` is how you replay one.

Plus three persistence shapes: `aggregate` (event-sourced: handlers return
events, state folds), `record` (state-of-record: ledgers, balances —
handlers mutate state directly; emitted events are announcements into the
log, never a rebuild source), and `series` (append-only time-series
observations — see below).

To turn a `record` into an `aggregate` without losing what its events left
out, declare its `FormerRecord` and run `client.MigrateRecords`
([guide](docs/notes/migrations.md#turning-a-record-into-an-aggregate)).

Projections handle parent–child (1-\*) shapes without the parent
aggregate folding its children: `key(field)` routes an event onto the
row named by that payload field, and `@fold` hands the fold to a
once-generated stub for what assignment can't express:

```
projection massPayoutProgress -> MassPayoutProgress @fold {
  on MassPayoutStarted
  on PaymentSettled key(mass_payout_id)   // child event → parent's row
}
```

Read models live in a shared jsonb doc table by default. `@table` opts an
entity into its own typed table — one real column per state field, filters
and `ORDER BY` hitting real columns instead of `(data->>'x')::numeric`
casts, and the table is plain SQL for BI:

```
entity OrderSummary @table {
  status: string
  total_cents: int
  items: [OrderItem]     // non-scalars ride a jsonb column
}
```

`loom generate` emits the `CREATE TABLE` DDL (reviewable in
`loomgen/tables_gen.sql`) and a typed upsert; `Migrate` creates the table
and applies a declarative, additive-only diff — missing columns are added,
type drift is a loud error, nothing is ever altered or dropped behind your
back. Projections are rebuildable, so switching storage (or fixing drift)
is: drop table, `Migrate`, `Rebuild`. `@table` and `@pii` are incompatible
by design — sealed ciphertext in a typed column would serve neither.

An aggregate takes `@table` too: its commands write the row in their own
transaction, and it needs no entity or projection. Read many rows by id at
once with the aggregate's name:

```go
parcels, err := cli.Entities(ctx, "Parcel", ns, ids) // map[uuid.UUID]loom.EntityState
```

Each value is the aggregate's generated state, without its `@pii` fields,
which the table does not hold (`Load` has them). An id with no row in the
namespace is absent from the map, as for an entity. `Entity` reads one, and
answers `nil` for it. `LoadMany` folds many aggregates from their events in
the same way, and `Records` reads many records.

#### Many commands in your own transaction

`Begin` opens a transaction that you end. An import can commit its progress
with the commands it covers, so a restart neither repeats nor skips any:

```go
tx, err := cli.Begin(ctx)
if err != nil {
	return err
}
defer tx.Rollback(ctx) // does nothing after a Commit
if err := tx.Dispatch(ctx, cmds...); err != nil {
	return err
}
if _, err := tx.Exec(ctx, `UPDATE import_progress SET done_to=$2 WHERE id=$1`, id, last); err != nil {
	return err
}
return tx.Commit(ctx)
```

`Dispatch` here loads and writes up to 256 aggregate and record commands at a
time, so the number of statements grows with the batches and not with the
streams. Commands take effect in the order given, also several to one stream.
A policy reacts once the batch its event is in has been written. `tx.LoadMany`
and `tx.Records` see what the transaction wrote.

- A failed `Dispatch` undoes that call alone. A `*loom.ConflictError` is
  returned, not retried: call `Dispatch` again, or roll back.
- Log followers, the relay and the batch runner are woken after `Commit`, and
  never after `Rollback`.
- From its first event the transaction holds the service's log lock, and on
  SQLite it is the only writer from `Begin`. Other dispatches wait for it, so
  keep it short and make no outside calls from it.

A list read that always filters and sorts the same way declares its index
in the entity block, columns in the order written:

```
entity OrderSummary @table {
  customer_id: uuid
  total_cents: int
  index (service, namespace, customer_id, updated_at desc nulls last)
}
```

The name defaults to `idx_<entity>_<columns>`. `loom generate` writes it
as `CREATE INDEX CONCURRENTLY IF NOT EXISTS …` into `tables_gen.sql`.
`Migrate` builds it concurrently on its own connection, so writes keep
flowing. It replaces an invalid index left behind by a failed build, and
does nothing when the index is already there and valid. `Rebuild` and
`Reset` empty tables with `DELETE`, so the index survives both
([ADR 0009](docs/adr/0009-a-projection-declares-its-indexes.md)).

Declare the read itself with `query` instead, and skip working out the
index by hand — the trailing tie-breaker column a paginated list needs
is easy to get wrong or leave out:

```
entity OrderSummary @table {
  status: string
  updated_at: time
  query (status, updated_at desc nulls last)
}
```

All columns but the last are equality filters; the last is the order
column. `query` desugars at parse time into the same index
`index (status, updated_at desc nulls last, id desc)` would, with `id`
appended automatically in the order column's direction as the stable
tie-breaker, then rides the same `tables_gen.sql`/`Migrate` pipeline as
`index`
([ADR 0011](docs/adr/0011-a-declared-query-generates-its-index.md)).

Note `Migrate` is per service once `@table` is in play: the shared
`loom_*` DDL is identical from any client, but each service's typed
tables ride its own registry — deployments that share one database must
call `Migrate` on every service's client, not just one. Inspect the catalog
with `Client.MigrationPlan` before the deployment step. See the
[migration guide](docs/notes/migrations.md) for CLI examples and limits.

## Restorable event archives

`aggregate Order @archive(365d)` archives older event payloads without
removing the log or breaking replay. `Config.Retention` now archives
completed loops on SQLite **and** PostgreSQL. Run `Client.Migrate`, upgrade
all readers and preview with `RetentionDryRun: true` before enabling it.
See [rollout, dry runs and restore](docs/notes/retention.md) and the
optional [private GCS archive and read cache](docs/notes/gcs-archive.md). This does
not affect time-series expiration.

## Series: time-series observations

Facts you record about the world — price ticks, readings, scraped sales
— are not domain decisions, and at their volumes they must never ride
the event log. `series` stores them in a typed per-series table, keyed
by dimensions plus time:

```
series PricePoint @time(recorded_at) @dim(product_id, grade) {
  product_id:  uuid!
  grade:       string!
  recorded_at: timestamp!
  price_cents: int!
}
```

No commands, no events, no reactions — appends go straight to the table
with `ON CONFLICT DO NOTHING` on the identity, so re-running a load
converges (`inserted` counts only what was new):

```go
inserted, err := cli.AppendSeries(ctx, "prices", rows...)   // rows: generated *PricePoint
```

To write rows with events, or neither, dispatch a `loom.SeriesAppend`
beside the other commands. Its rows are inserted in the dispatch's own
transaction, so if any command rejects, no row and no event stays:

```go
err := cli.Dispatch(ctx,
	&loomgen.RecordSale{ /* … */ },
	&loom.SeriesAppend{Namespace: "prices", Rows: []loom.SeriesRow{ask, bid}})   // generated *PricePoint
```

Do not call `AppendSeries` in a handler: it commits on its own. A generated
policy or process cannot return a `SeriesAppend`, which the schema does not
list among the commands it dispatches.
A row older than a partitioned series' `@retain` fails the whole dispatch.
A dispatch holds the log lock from its first event to its commit, so keep
bulk loads on `AppendSeries`.

Reads are the raw time-range query (filters compile to real columns)
and `date_trunc` buckets:

```go
points, _ := cli.QuerySeries(ctx, "PricePoint", loom.SeriesQuery{
    Namespace: "prices", Filters: []loom.Filter{{Field: "grade", Value: "psa10"}},
    Since: yearAgo, Ascending: true,
})
buckets, _ := cli.QuerySeriesBuckets(ctx, "PricePoint", loom.SeriesBucketQuery{
    Namespace: "prices", Value: "price_cents", Bucket: "month", By: []string{"grade"},
})
```

On TimescaleDB, `@compress(7d)` compresses older chunks and
`@rollup(hour, day)` supplies continuous aggregates for eligible bucket
queries. The same schema runs on ordinary PostgreSQL and SQLite.
[Series compression and rollups](docs/notes/series-rollups.md)

The declaration is engine-neutral: on a database with the TimescaleDB
extension, `Migrate` makes the table a hypertable; on plain Postgres
(Cloud SQL) it falls back to a BRIN time index. Same schema, same
queries either way. When the dims don't identify a row (an external
listing id does), `@key(external_id)` overrides the identity; the time
field is always part of it. Unlike read models, series data is NOT
rebuildable — the table is the only copy — so the additive migration
diff reports incompatible drift for hand migration instead of
drop-and-rebuild.

Buckets also take percentiles (`Percentiles: []float64{50, 95}` →
`bucket.Percentiles["p95"]`), and `Bucket: "all"` collapses the range
into one bucket per group — the summary-table shape: p50/p95 per dim
over a window in one query.

Observations that lose their value — request samples, error events —
declare how long they live:

```
series ReqSample @time(at) @dim(route) @key(sample_id) @retain(30d) {
  ...
}
```

See [read cache configuration and benchmarks](docs/notes/read-cache.md) for version-checked aggregate loads, request-local GraphQL reads and the optional encrypted disk tier.

On plain Postgres a `@retain` series is range-partitioned by day: the
runner creates the coming days' partitions hourly and drops the ones
past retention (DROP TABLE, never a bloating DELETE), and an append
into a day with no partition yet creates it first. On TimescaleDB it
is a hypertable with a retention policy. Adding `@retain` to a series
whose table already exists unpartitioned is reported as drift for a
hand migration, like any other incompatible series change.

`Config.SeriesPartitionAhead` sets how many days ahead the partitions
are kept (default 7).

`Config.SeriesRetention` overrides how long a series keeps its rows
without changing the schema, by series name and to the second:

```go
cfg.SeriesRetention = map[string]time.Duration{"ReqSample": 90 * time.Minute}
```

A series it does not name keeps its `@retain`, or every row without one;
a series without `@retain` can be named too. Maintenance deletes the rows
older than an override exactly, where `@retain` alone expires whole days.
It runs hourly, so call `MaintainSeries` yourself if that is too seldom.
Migrate brings the retention the database holds in line, also after an
override is removed: the TimescaleDB policy is moved, or removed from a
series that keeps everything, and the functions below are rewritten. So
give Migrate and the serving process the same map, and run Migrate after
a change. Before that, the old policy or function still applies if it is
the shorter one.

A deployment that runs Migrate as the schema
owner and serves as a role with DML rights only works too: Migrate
leaves two `SECURITY DEFINER` functions per service,
`loom_series_partition_<service>(tbl, day)` and
`loom_series_maintain_<service>(ahead)`, with the service's @retain
tables and their retention written into them, and the serving process
creates and expires partitions through those — Postgres refuses even
`CREATE TABLE IF NOT EXISTS` on an existing partition to a role without
CREATE on the schema.

The gateway serves each series as `{name}s` (range query),
`{name}Buckets` (aggregation, with `percentiles` and `ALL`), and an
`append{Name}s` mutation, under the same namespace authorization as
everything else.

## Read your writes

Read models are async. A request that dispatches and then reads the
projection in the same breath — a sign-in that grants and then mints
the token — races the runner, and usually wins by milliseconds. Make
it explicit: take the log head after the dispatch, wait for the
projection to reach it, then read.

```go
head, _ := cli.Head(ctx)                                  // after the Dispatch
settle, cancel := context.WithTimeout(ctx, 2*time.Second) // never block a request forever
defer cancel()
if err := cli.AwaitProjection(settle, "grantIndex", head); err != nil {
    log.Warn("grant index lagging; minting from what is there", "error", err)
}
rows, _ := cli.QueryEntities(ctx, "GrantIndex", ...)
```

The projection may be running on another instance; the checkpoint is
polled with a short back-off. It counts as reached once no event the
projection folds lies between it and `head`. A runner writes the
position it reaches over events it ignores at most every
`Config.CheckpointEvery` (ADR 0019), so the raw checkpoint can trail
the head by up to that interval.

## Timers

Durable scheduled commands, written in the same transaction that decided
them. Reactions return them through the ordinary command channel:

```go
loom.After(&CancelOrder{...}, 5*time.Second)   // schedule (keyed, idempotent)
loom.CancelTimer(&CancelOrder{...})            // delete the pending timer
```

A runner fires due timers; a firing that keeps failing, or panics, parks to dead
letters. Three-year W-8 expiries and 200ms test timers use the same
mechanism.

**Do not wait, inside an open transaction, for something that a timer or a process has to do first.** This holds for a handler, a
reaction and any other code, and for every setting, also for one timer at a time. The store cannot see such a wait, and it can last
for ever. Two examples: the transaction holds the row of a timer that another timer cancels too, and that one then takes the only
slot; or it cancels more than 500 earlier timers of one instance and waits for a later one. `v0.223.0` got through both, so
look for such code before you upgrade. Commit first, then wait
([why, and what to do](docs/cloud-run.md#waits-inside-a-transaction)).

**One client fires one timer at a time**: due commands, schedules, `Client.Every` functions and `@retry` reactions
together, on every pool and on both stores, unless `Config.TimerConcurrency` is set. So a slow one delays all the
rest, and one that hangs holds them up: give every outside call a deadline. The reactions of processes run beside it.

Set `TimerConcurrency` above 1 to fire that many side by side. One that hangs then takes one of those and delays none of the
others, until as many hang as there are. Functions and reactions that run at once must guard what they share. On PostgreSQL
a pool that has no room for that many fires fewer, and `Start` warns
([the rule](docs/cloud-run.md#postgres-connections)).
What waits for a free slot is not claimed, so it spends none of its 5-minute
lease and another instance may take it.

Commands to the same aggregate instance keep their due order and never
overlap, across instances of the service too, and so do the events of one
aggregate instance that one process retries. (Another instance can tell only
while all run this release, and on PostgreSQL only for the 5 minutes of the
lease. It cannot if a timer's key is armed again or cancelled after the timer was claimed: the earlier command still
runs, and may do so beside the next one.) A key never overlaps itself in a process. On PostgreSQL a timer whose row
another transaction holds locked, such as one that cancels it and is not done, cannot fire until that ends. Later commands to
the same instance wait for it for 30 seconds at most. Then the next poll fires them before it, and one warning names its key
([known limits](docs/adr/0002-no-transaction-across-a-dispatch.md)).

Instances take turns, so one with a large backlog delays no other for long. However many
timers are due, the runner reads them 500 at a time, remembers a bounded number, and
goes on firing while it reads. An instance whose first timer is due behind n others
is found after n/500 of those reads, among others. Only a timer that is written late, due
behind more than 500 that cannot start, may wait until the runner has saved up for going through all of them again.

If a process dies, what it was firing is fired again: at least once, so what a
timer does has to bear repeating. The same goes for a timer that has run and whose row the store then
fails to delete, as when SQLite stays locked for more than 5 seconds. On PostgreSQL what a dead process was firing, and later commands to the
same aggregate instance, wait for the lease to end, since another instance may
hold the row. On SQLite the next poll of any client on the file fires them, in
their old order. Loom can tell because every timer that fires there has a locked
file in `<database>-timers`, beside the database, and the kernel lets go of it
when the process ends. A timer that a living client fires is never taken, however
long it runs. Do not delete the files of a running service: without its file, only
the 5 minutes protect a timer. So it is too for a client that has no right to read the
file, as one that another user runs may not; it logs that. A client that cannot write that directory or lock
a file in it fires no timer, and one that cannot read it takes none. Both log
the error and try again at each poll.

Everything else may run at the same time, so functions and reactions
that share memory have to guard it. On SQLite, which has one writer, commands
take turns with each other, but not with functions or reactions.

Commands declare what they emit (`-> OrderPlaced`) and reactions declare
what they dispatch — both are runtime-enforced contracts, so the schema can
never lie about the topology.

### Schedules: a command on an interval

A timer fires once. For work that recurs — a watchdog's look, a sweep,
a reconcile — declare a schedule and loom owns the clock:

```
/// Looks at every project's flow.
schedule flowWatch every 5m -> TickFlowWatch @in(platform)
```

The command is dispatched at the deploy and every interval after (`30s`,
`5m`, `1h`, `1d`), to one stream: `@in` names its namespace, and its id
is `@id("uuid")` or, without one, derived from the service and the
schedule's name — the same on every build. A scheduled command carries
no payload, so it may declare no required field.

The difference from a command that re-arms itself with `loom.After` is
what happens when a tick goes wrong. A self-re-arming chain ends the
first time its reaction fails, is not deployed, or is refused, and then
nothing ticks until someone notices. A schedule's row is moved on after
every tick, whatever came of it: a failed tick is logged and the next
one is the retry. It fires on the newest generation alive, one instance
at a time. Ticks missed while the service was down are not made up —
it fires once when it can and every interval from there. A schedule the
newest build no longer declares stops. `Status` lists each with its
next time.

**At a time of day.** An interval counts from the deploy. To run at a set
UTC time of day, add `at` (`06:30` or `06:30:15`) to a schedule of `every 1d`:

```
/// Closes yesterday's books.
schedule closeDay every 1d at 00:00 -> CloseDay @in(platform)
```

It is first due at the next such time, not at the deploy. A tick that runs
late does not move the ones after it, and a day missed while the service was
down is ticked when it is back, oldest first, one a poll. The command carries
no payload, so its handler asks the context which tick it is:

```go
func (h *Books) CloseDay(ctx context.Context, state *loomgen.Books, cmd *loomgen.CloseDay) ([]loom.DomainEvent, error) {
    due, _ := loom.TickTime(ctx) // 00:00 UTC of the day it was due, however late it is now
    return []loom.DomainEvent{&loomgen.DayClosed{Day: due.AddDate(0, 0, -1)}}, nil
}
```

One instance claims each time due and keeps the claim while the work runs. If
that instance dies, or loses the store before it could record the end, the
tick is run again with the same `TickTime`. Work that must not be repeated can
use that time as its key. `TickTime` is set for interval schedules too.

### A function on an interval

Recurring work that is not a command — a sweep of an outside system, a
report — is the same schedule with a function for a tick:

```go
err := cli.Every("githubBudget", time.Hour, func(ctx context.Context) error {
    return logGitHubBudget(ctx)
})
```

Call it before `Start`. The function is called at the start and every
interval after, on one instance of the newest generation alive, and
again at the next interval whatever came of the last call. Each call has
a `loom.schedule.tick` span, marked failed when the function returns an
error or panics; the commands it dispatches with `ctx`, and the log of the
failure, share its trace. It is for work the service does once, wherever it runs. A cache each instance
keeps in its own memory is not that: every instance refreshes its own,
with a ticker of its own.

`Client.Daily` calls a function at a UTC time of day, given as the time past
midnight, under the same rules as a schedule with `at`:

```go
err := cli.Daily("ledger", 6*time.Hour+30*time.Minute, func(ctx context.Context) error {
    due, _ := loom.TickTime(ctx)
    return exportLedger(ctx, due)
})
```

### Looking again until it is done

Some reactions have nothing to do yet: the deploy is still rolling out,
the channel does not exist, the payment has not settled. Return
`loom.NotYet` and the process's `@retry` looks again later:

```go
func (h *AwaitDeploy) OnDeployRequested(ctx context.Context, evt *loom.Event, d *DeployRequested) (loom.Commands, error) {
    run, err := h.Runs.Get(ctx, d.RunID)   // a read: call it directly
    if err != nil {
        return nil, err                    // a failure: the usual retries
    }
    if !run.Finished {
        return nil, loom.NotYet("the deploy is still rolling out")
    }
    return loom.Issue(&RecordDeployOutcome{...})
}
```

```
process awaitDeploy @retry(40, 5s..5m) {
  on DeployRequested -> RecordDeployOutcome
}
```

`NotYet` is not a failure: the reaction is not tried three times at
once, nothing is logged as failing, and the durable timer starts
straight away, backing off between `@retry`'s bounds. When its attempts
run out the event is parked, saying how many times it looked — a thing
that never became ready is for a person. A process with no `@retry`
that answers `NotYet` is parked at once, saying so. Make the look
itself directly rather than through `loom.Once`: `Once` remembers a
result, and a remembered "not ready" would be the answer every time.

### Seeing why a reaction waits

`Client.Retries` lists the reactions that wait to run again, after `NotYet`,
after an error under `@retry`, or for an effect's submission lease:

```go
page, err := cli.Retries(ctx, loom.RetryFilter{Namespace: ns, Aggregate: "Deploy", ID: id})
for _, r := range page.Items {
    // r.Process, r.Event, r.Position; r.Attempts of r.MaxAttempts;
    // r.Reason and r.NotYet; r.Running, else r.NextAt
}
```

Every field of the filter is optional, `Process` too. A page holds 100 unless
`Limit` says otherwise, at most 1000; `After: page.Next` reads the next one. A
reaction that is being run shows as `Running` and has no next time. One that
succeeds, is parked or is canceled is gone from the list. The console's Issues
tab shows the list, and so do `GET /retries` and `loom workflow retries`.

**A reason is shown to operators, as an error is, so do not write personal data into either.**
Loom replaces the values of the event's `@pii` fields that it recognises in a text by `[protected]` before it
stores the text. It looks for the usual forms. A search cannot recognise every form, so a text can still hold a
value, also after a `Shred`, as every text in `v0.223.0` can. Say what the reaction waits for, and name nobody.
This is about texts only: the reason of a retry, the error of a dead letter, of a failed batch item and of a halted projection,
and the texts of the `WorkflowFailure` of a reaction, but [not of a look](docs/notes/shredded-streams.md#what-a-shred-does-not-reach). What is stored as data is not affected: the `@pii` fields of the event are
sealed, and `Shred` makes them unreadable, [within these limits](docs/notes/shredded-streams.md#what-a-shred-does-not-reach).
The list never holds the event's payload.

[The forms that Loom looks for](docs/notes/shredded-streams.md#which-forms-loom-looks-for), also in a list and as the key of a map, are:
as the event's JSON has it, as `fmt` prints the Go value by default (a `[]byte` as text too), and each of these as it is
within the quotes of `%q` or of `json.Marshal`, in upper or lower case as `strings.ToUpper` and `ToLower` make it. One of fewer than four characters is looked for only as a word of its own. If
one of the values is a boolean, the words `true` and `false` are both looked for. A reason that `v0.223.0`
stored is withheld until the next attempt, unless this build knows the event to have no `@pii` fields. Loom
does not look for any other form that your code makes, nor for a value that comes from elsewhere.
The log, traces and the error that a call returns are not filtered
([what a shred does not reach](docs/notes/shredded-streams.md#what-a-shred-does-not-reach)).

Whoever reaches `/dead_letters` reaches `/retries`: Loom authorizes neither, so
put both behind your operators' access control.

### Dismissing a dead letter

A dead letter that nobody will redrive can be dismissed, with a reason and in
somebody's name:

```go
ctx = loom.WithMeta(ctx, loom.Metadata{Actor: "ada"})
out, err := cli.DismissDeadLetter(ctx, letter.ID, "refunded by hand")
```

It leaves `DeadLetters`, `loom.dead_letters.depth`, the redrive ladder and
`OnDeadLetter`, and cannot be redriven afterwards. `Client.DismissedDeadLetters`
lists the record, the last one first and paged: the letter, who dismissed it,
when and why. The API serves both as `POST /dead_letters/{id}/dismiss` (body
`{"reason": "..."}`) and `GET /dead_letters/dismissed`, and the console's Issues
tab has them. The actor is the `Metadata.Actor` that your middleware put in the
request's context, or else the `X-Actor` header; the console asks for a name only
if there is neither. Access is as for a redrive: whoever reaches one reaches the
other, Loom authorizes neither, and the GraphQL gateway serves neither.

- **A redrive that runs is never dismissed.** It has the letter to itself: a
  dismissal or another redrive is refused with `ErrDeadLetterRedriving` (HTTP 409).
  If its process dies, that lasts for up to 2 minutes more. A redrive that cannot
  renew its claim in the store for that long has its context canceled. If it goes on
  all the same, it cannot make a call or a dispatch, settle the delivery or change the
  letter once that was dismissed or is another redrive's, and it answers an error.
- **Nothing starts the reaction again**: not the process, whichever instance leads, not
  a retry that waits, not another letter of the delivery, and not the bus. The exception
  is an event from the bus with a letter or a retry that says no time or no aggregate ID, as
  letters of `v0.223.0` can, also of an event that a Loom published, and those of a
  publisher that is no Loom. Such a one still runs, and dismissing it ends no other: dismiss or cancel each of them.
  If a dismissed letter of `v0.223.0` says no time or no aggregate ID, the bus also starts the reaction if it brings the event again
  ([why](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits)).
- **A reaction that is running already is not stopped, and cannot finish the delivery.**
  The bus may have brought an event twice, and one of the two parked it. From then on
  each `loom.Once`, `loom.OnceReconciled` and `Dispatch` of the other gets
  `loom.ErrDeliveryLost`, and the commands that it returns do not run. A call that it is
  making is one of the `EffectsInDoubt` of the answer. What it does without Loom is not
  known to Loom. The [few exceptions](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits)
  are listed.
- Dismissing a letter again answers the first record, with `AlreadyDismissed`.
  An unknown ID, or one that was redriven with success, is `ErrNoDeadLetter` (404),
  and redriving a dismissed letter is `ErrDeadLetterDismissed` (409).
- **A delivery from another service is marked as handled**, so the process does not
  run if the bus delivers it again. `Handled` says so. Another event that has its number still runs, if nothing with the number was handled.
  The exception is a letter of `v0.223.0` that says no time or no aggregate ID, or a letter of a retry that could not be read: the event
  runs if the bus delivers it again, since nothing tells it from another one. The letter of such a retry ends no delivery at all. One that cannot be decoded can get
  a dead letter again ([when](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#where-a-delivery-from-the-bus-ends)). `Handled` is false for an event of
  the service's own. Its process is past that already, or passes it by: if it was held
  because the process is gone, a later build that has the process does not run it.
- **An effect in doubt stays in doubt.** The answer names it in `EffectsInDoubt`,
  with a `Note`. Settle it with `ResolveEffect`, as before.
- **The records are kept until `Reset` empties the store.** They do not expire, and
  neither archiving nor `DeleteStreams` removes them.
- `Shred` makes the sealed `@pii` data of dismissed letters unreadable, as of every other
  sealed copy: the record keeps those fields sealed, [within these limits](docs/notes/shredded-streams.md#what-a-shred-does-not-reach). It cannot reach a text. The values that Loom recognises are replaced in the error that the
  record keeps, [as in the reason of a retry](#seeing-why-a-reaction-waits) and with
  the same limits, so the error can still hold one. The same goes for the `Class`, `Code`, `Owner` and `Remedy` of its failure. If they can no longer be read, as after a `Shred`, or the event never could be,
  all of these texts are withheld, but for a class that is one of Loom's. If a `Shred` comes while the letter is being dismissed, the same
  holds for its record. The reason you give is kept as it is: name nobody in it.

A release from before this claims nothing when it redrives, and knows nothing of a
dismissal: it runs a retry that still waits, and an event that its process has not passed.
During a deploy, wait until the last of its instances has gone before you dismiss a letter.

### Reacting again to what is already behind

A process reacts to an event once, as it passes. `ReplayProcess` hands
it events it has been past — for a process added after the things it
is about exist, or whose outside call was down while they went by:

```go
// once for every project that exists, not once per thing that ever happened to it
res, err := cli.ReplayProcess(ctx, "publishSection", loom.ReplayOptions{LatestPerAggregate: true})
```

Narrow it with `Types`, `Namespace` and `AggregateID`; `DryRun` counts
first. The reaction is the same one, with the same retries, its commands
dispatched and a failure parked (under `process:<name> (replay)`). Two
things differ from the process's own pass: its checkpoint does not move,
and its effects run again — they are journaled under the replay's id,
so `loom.Once` does not answer them from the first pass. A reaction
that converges replays safely; one that sends an email will send it
again, so narrow the replay to what needs it. Also on the service's
API: `POST /processes/{name}/replay`.

### Sending a command twice

A caller that does not hear back sends the command again. Most commands
take that well — the handler sees what the first one left — and some do
not: one that appends, one whose second run is a second charge. An
idempotency key says "this is the one I sent before":

```go
ctx, replayed := loom.WithIdempotencyKey(ctx, key)
err := cli.Dispatch(ctx, cmd)   // nil both times; replayed() says which
```

A dispatch under a key that has already committed, for the same command
and stream, does nothing. The key is written in the dispatch's own
transaction, so one that failed left none and runs when it is sent
again, and two sent at once resolve to one. Over the gateway the key is
the `Idempotency-Key` header and a repeat answers `status: duplicate`;
the MCP `dispatch` tool takes it as `key`. Keys are kept seven days.

## Effects: calling the outside world

Everything above is safe to retry — which is exactly what makes an external
call (a tax filing, a payment capture) dangerous inside a process. Declare
the effect on the process and wrap the call in `loom.Once`:

```
process captureOnPaid {
  on InvoicePaid
  effect gateway_capture
  effect receipt_email @idempotent   # safe to repeat: re-runs instead of doubting
}
```

```go
receipt, err := loom.Once(ctx, "gateway_capture", func(ctx context.Context) (string, error) {
    return gateway.Capture(ctx, invoice)
})
```

The claim commits before the call runs; the result is journaled; retries
and redeliveries replay the journaled result instead of calling again. If
the process crashes between call and record, the effect is *in doubt* —
the runtime refuses to guess, parks the reaction to dead letters, and an
operator settles it (`POST /effects/resolve` with what actually happened)
and redrives (`POST /dead_letters/{id}/redrive`) — or both at once, with
`"redrive": true` on the resolve. A redrive that fails keeps the letter,
which then shows the latest error and classification. At-most-once, with loud ambiguity instead
of silent duplicates. Undeclared effect keys are runtime errors — a typo
must not mint a fresh journal identity.

`Client.QueryDeadLetters` lists parked deliveries by ascending ID.
`DeadLetterQuery.Runner` keeps one runner's (`process:Billing`,
`projection:Orders`, `timer`), so another runner's backlog cannot hide them.
To read on, pass the last ID of a page as `AfterID`, until a page is empty:

```go
q := loom.DeadLetterQuery{Runner: "process:Billing", Limit: 100}
for {
	letters, err := client.QueryDeadLetters(ctx, q)
	if err != nil || len(letters) == 0 {
		return err
	}
	// ... look at the letters
	q.AfterID = letters[len(letters)-1].ID
}
```

Two opt-ins resolve the doubt without a person. An effect marked
`@idempotent` declares the call safe to repeat, so an unsettled claim just
re-runs. A `Reconcile` hook asks the other side what happened before doubt
is declared:

```go
loom.Config{
    // ...
    Reconcile: map[string]loom.ReconcileFunc{
        "gateway_capture": func(ctx context.Context, scope, key string) (json.RawMessage, bool, error) {
            cap, found, err := gateway.FindCapture(ctx, scope+"/"+key) // the idempotency key the call sent
            if err != nil || !found {
                return nil, false, err // err: stays in doubt; not found: re-runs
            }
            return json.RawMessage(strconv.Quote(cap.ID)), true, nil // settles done; Once returns it
        },
    },
}
```

```
POST /effects/resolve
{"scope": "process:captureOnPaid/billing:1042", "key": "gateway_capture",
 "result": "cap_123", "redrive": true}
→ {"status": "resolved", "redriven": 7}
```

### Recovering uncertain provider acceptance

Use `Once` or `Do` when a returned error proves the call did not execute,
or when repeating the call is safe. A timeout or dropped reply can mean
the provider accepted the request. For those calls, declare the effect
on the process as usual and use `OnceReconciled`.

```go
receipt, err := loom.OnceReconciled(ctx, "submit_job/build-42", intentJSON,
    func(ctx context.Context, req loom.EffectIntent) (string, error) {
        return jobs.Submit(ctx, req.ProviderKey, req.Payload)
    },
    func(ctx context.Context, req loom.EffectIntent) (string, loom.EffectAcceptance, error) {
        return jobs.LookupAcceptance(ctx, req.ProviderKey)
    },
)
```

Apply `Client.Migrate` before deploying the handler. Supply stable JSON
for the same event and effect key. Loom commits the intent and provider
key before calling the adapter. The key covers the service, process
event, namespace, aggregate type and ID, and full effect key. The
provider must deduplicate by that key for the lifetime of possible
redrives, including delayed requests. Keep secrets and sensitive
payloads out of the journal. Use durable references when necessary.

A nil submit error records the acceptance receipt. Use
`loom.EffectNotExecuted(err)` only for a definite rejection before
acceptance. Other submit errors leave the journal in doubt. On retry or
redrive, return `EffectAccepted` with the receipt, `EffectAbsent` when the
provider can prove non-acceptance, or `EffectUnknown` for inconclusive
lookups. An eventually consistent “missing” result is inconclusive.
Lookup errors also leave the effect in doubt.

| Synthetic build-42 timeline | Journal and provider activity |
| --- | --- |
| First reaction | Loom commits the intent and provider key. The provider accepts the job and the worker stops before recording the receipt. |
| Restart during the submission lease | The journal shows the effect in doubt. Loom schedules a durable reaction retry at lease expiry, then advances the checkpoint. |
| Timer fires at or after lease expiry | The reaction looks up the same key. If the receipt write fails once, the next immediate attempt of a process without `@retry` can look it up again and settle the journal with one submission. |
| A worker stops during the final redrive step | If the next watchdog sweep finds a live submission lease, it moves the letter's `redrive_at` to the lease expiry. The same step can look up acceptance when due. |
| Lookup is inconclusive or fails | The journal stays in doubt. Configured `@retry` or `RedriveLadder` can repeat the lookup. The reaction parks for operator review when there are no retries left. |
| Provider proves non-acceptance | Loom can submit again with the same key. |

Waiting out the 30-second submission lease requires no retry policy.
The lease wait uses no immediate attempts, durable attempts, or redrive
steps. A timer resuming a process without `@retry` gets up to three
immediate reaction attempts. With `@retry` it uses a single durable
attempt per firing. `GET /timers` shows when the reaction timer is due.
`GET /effects?status=running` shows the `provider_key`, `in_doubt_at`, and
last error. `Config.OnEffectInDoubt` can report an unsettled effect.
Redrive a parked reaction to look up the key again. `ResolveEffect` and
`POST /effects/resolve` support resolution after independently verifying
the provider outcome and after the submission lease expires.
`ReplayProcess` uses a separate journal scope for each replay. If a
replay encounters a live submission lease, it parks under
`process:<name> (replay)` for operator inspection. Replay letters have
no automatic retry timer, and dead-letter redrive cannot resume the
original replay scope.
Use a separate reaction and effect key
for notifications that need independent retries. When a notification
depends on acceptance, have the work reaction emit an acceptance event
for the notification reaction to consume.

This API is available inside process reactions. It records acceptance,
while completion and cancellation remain the application's responsibility.
Completed `Once` receipts can replay after an upgrade. Settle pending
legacy effects with their original handler before switching that key
to `OnceReconciled`. Keep old workers away from active keys already
using the new API during a rollout.

## Event versions and upcasts

The log is append-only, so event shapes are forever — unless you migrate
on read. `@v(n)` versions an event's schema (stored per row); `@alias`
handles renames; `upcast` handles shape changes:

```
event OrderCancelled @v(2) {
  status: string!
  reason: string!      // new in v2
}

upcast OrderCancelled @from(1)
```

`loom generate` emits an `EventUpcasts` interface and a once-only stub;
you write the hop — payload JSON of v1 in, payload JSON of v2 out:

```go
func (u *Upcasts) OrderCancelledFromV1(data []byte) ([]byte, error) {
    var old struct{ Status string `json:"status"` }
    if err := json.Unmarshal(data, &old); err != nil { return nil, err }
    return json.Marshal(map[string]any{"status": old.Status, "reason": "unspecified"})
}
```

Hops chain at decode time (v1→v2→v3), so replays, projection catch-up,
bus deliveries, and redrives all see only the current shape; stored rows
are never rewritten. Keep hops deterministic — rebuilds run them again.
Declaring an upcast makes version handling strict for that event: a
stored version with no path to current (or one newer than the registry —
deploy skew) is a loud `UpcastError`, never a silent zero-value fold.
Events without upcasts keep the permissive unmarshal, so purely additive
changes don't need ceremony.

To stop producing an event, delete or change the command that emits it
and keep the declaration in the aggregate's block. The aggregate still
folds every event its block declares, emitted or not, so stored rows of
it replay as they did ([ADR 0016](docs/adr/0016-an-aggregate-folds-every-event-it-declares.md)).

Retiring an event goes further: its rows must still decode, but fold
nothing. Deleting the declaration leaves the log holding rows nothing can
name, so mark it instead:

```
event PromotionExpired @retired {
  code: string!
}
```

The struct stays generated, so replays and rebuilds still decode old rows
and then fold nothing — but emitting it, subscribing to it (policy,
process, or projection), or upcasting it are all validation errors. Runners decode
lazily, only the types they subscribe to, so a retired event costs a
subscriber nothing. `Migrate` enforces the other half: it fails if the
service's log holds any type the registry doesn't declare, so a dropped
declaration is caught at deploy time rather than by whichever runner
happens to read that row.

### Snapshots and a changed state

A snapshot (`@snapshot(100)`) is loaded only if it was saved with the state's
present fields and types. After you add, remove, rename or retype a state field,
or put `@pii` on it, each stream folds from its events again, so the new field is
filled from its whole history, until its next due snapshot. Snapshots saved by
v0.223.0 or earlier are not loaded either, but for [one case](docs/notes/snapshot-shape.md#snapshots-from-before-this-change).

**A fold that changes while the fields stay the same is not detected**, such as a
corrected upcast. The [guide](docs/notes/snapshot-shape.md) says which
changes these are, and what a fold of a long stream costs.

`snapshots.Run` (`cli/snapshots`) and `Client.BackfillSnapshots` save the snapshots
that are missing, too old or of another shape, such as after `@snapshot` was added
to an aggregate with long streams. They only print the plan unless told to apply
it. With `Rebuild` they replace current ones too, for a changed fold. They run beside
dispatches and can be interrupted and repeated
([guide](docs/notes/snapshot-backfill.md)).

### Commands at rest

A command loom keeps to run later — a timer from `loom.After`, a batch
item, a plan — is stored with its version, and can sleep across a deploy
that changes its shape. Version the command and declare the hop the same
way:

```
command CancelOrder @v(2) {
  reason: string        // v1 called it `why`
} -> OrderCancelled

upcast CancelOrder @from(1)
```

`loom generate` adds `CancelOrderFromV1` to a `CommandUpcasts` interface
and stub (command JSON of v1 in, of v2 out). A stored v1 command is lifted
when it is read to run, so the handler sees only v2. `Migrate` refuses
while a stored command holds a version no hop brings forward, naming the
command and how many rows, so the deploy stops rather than the timer
failing days later. Rows stored before versions existed read as v1.

## PII: encrypted at rest, shreddable forever

Mark the fields that identify a person and give the client a key wrapper:

```
aggregate Payee {
  state {
    name: string
    tin: string @pii
    tin_last4: string
  }
  ...
}
```

```go
keys, _ := loom.LocalKeys(masterKey) // 32 bytes from your secret manager
cli, _ := loom.New(loom.Config{DB: db, Registry: reg, Keys: keys})
```

`@pii` fields are sealed with a per-stream data key everywhere they rest —
log, snapshots, read models, records, dead letters — and open on folds and
typed reads. `cli.Shred(ctx, ns, id)` (or `POST /shred`) deletes the key:
what was sealed with it is permanently unreadable, reads and
rebuilds continue with the fields redacted to zero values. That's erasure
for an append-only store, [within these limits](docs/notes/shredded-streams.md#what-a-shred-does-not-reach):
a copy that was never sealed can still be read. The stream can go on: new `@pii` data gets a new
key and opens, and the older data stays erased
([shredded streams](docs/notes/shredded-streams.md)). That is so for data, which is sealed. In
a text, such as a reason or an error, Loom replaces the values that it recognises, and one that it does not
recognise stays there after a `Shred`: do not write personal data into a text
([what a shred does not reach](docs/notes/shredded-streams.md#what-a-shred-does-not-reach)). Published events can't carry `@pii` (the schema
rejects it) — keep PII on private events and publish a scrubbed pair.
Filters can't match sealed fields; keep a plain derived field
(`tin_last4`) for lookups.

`@secret` is `@pii` for credentials — tenant SMTP passwords, API keys,
webhook signing secrets. Everything above applies (sealed at rest,
shreddable, no published events), plus the value is **write-only outside
the process**: `GET /aggregates/...`, `GET /records/...`, their streams,
and the GraphQL gateway's get and changed-subscription fields all return
a stable fingerprint (`secret:sha256:xxxxxxxx`) instead of the plaintext,
so an admin console can show "configured" and detect rotation without ever
seeing the value. In-process reads (`Load`, `Record` in handlers,
processes, effects) see plaintext — that's where the credential gets used.
Entities can't project `@secret` fields at all (read models are queryable
by design); project an explicit boolean or the fingerprint instead.

```loom
record MailConfig {
  state {
    smtp_host: string
    smtp_user: string
    smtp_password: string @secret
  }
}
```

Data keys are wrapped by `Config.Keys`: `loom.LocalKeys` (32-byte master
key from your secret manager) for dev and self-hosting, or
[`gkms`](providers/gkms/gkms.go) for Cloud KMS envelope wrapping — the master key
never leaves KMS, key use is IAM-gated and audit-logged, and loom's DEK
cache keeps it to ~one Decrypt per stream per process on PostgreSQL (on SQLite there is no such cache).

### Move to another master

To switch wrappers or rotate a master key, the data keys are wrapped again in place, with `loom rewrap`, and sealed data stays
untouched. **A rewrap alone is not safe while services run**: an instance that has only the old master cannot open a data key that was moved. Either stop
all that uses the database for it, or go in this order. No instance then meets a data key that it cannot open:

1. **Make the new key**, and give the service the right to encrypt and decrypt with it.
2. **Deploy with the old key first and the new one second.** New data keys still go under the old one, and every instance can now open both:

   ```go
   keys := loom.MultiKeys(oldKeys, newKeys) // wraps with the first, opens keys of both
   ```

3. When no instance of before step 2 is left: **deploy with the new key first and the old one second**, `loom.MultiKeys(newKeys, oldKeys)`.
4. When no instance of before step 3 is left, of any service in this database: **`loom rewrap`**, with `--dry-run` first. Then `--dry-run` once
   more: it must find nothing under the old key. If it does, or if one ends with an error, do this step again.

   ```sh
   loom rewrap --db "$DSN" --from-local $OLD_HEX \
     --to-kms projects/P/locations/L/keyRings/R/cryptoKeys/K --dry-run
   # or --sqlite FILE for --db; without --dry-run it moves them
   ```

5. **Deploy with the new key alone.** It is safe to retire the old master now: since that last dry run no data key in this database needs it.
   After some time disable the old key, and do not destroy it yet: the data keys in a backup from before step 4 need it.

Step 2 is needed. If the new key went first at once, an instance that still has the old one alone could not open what its neighbour just
wrote, nor could any after a rollback.

**To go back**, deploy what the step before had, one step at a time, and wait until no instance of the later one is left:

- From step 1: nothing uses the new key yet.
- From step 2: deploy with the old key alone, if no instance of step 3 has run.
- From step 3: deploy with the old key first and the new one second, and not with the old key alone.
- From step 4: there is nothing to undo, since every instance opens both. If you go on to the deploy of step 2, do steps 3 and 4 again later.
- From step 5: enable the old key, and deploy with both keys again, the new one first.

After step 3, the old key alone is safe again only once a rewrap the other way has moved the data keys back.

**What it costs in calls to KMS**: step 4 with its two dry runs takes 5 for each data key that it moves and 6 for each that is on the new key already, 2 of them for the rewrap itself, and
1 more for a run that moves any. From step 3 until a data key is moved, each instance that opens it
makes 2 calls instead of 1. The [runbook](docs/notes/key-move.md) has the details of each step, of the way back and of the cost.

### What a rewrap does

`loom rewrap` is `loom.RewrapKeys`. It goes once over the data keys of all services in the store, in pages, so its memory does not
grow with their number. It reports how many it has **rewrapped**, how many were **already on the new key**, how many were **gone
meanwhile** (the stream was shredded, or another key or wrapping has replaced the one that it read) and whether one **failed**. With `--dry-run` it changes nothing, and
counts those under the old key.

- **It can run again.** A key that the new master opens is passed over and not written, so a second run changes only what came since.
- **A key that is made behind the page during the run is found by the next run**, as is one that replaces a key there. So a run
  without an error does not say that nothing needs the old master. The last dry run of [step 4](#move-to-another-master) does.
- **It stops at the first failure**, names the service, the namespace and the ID of the stream, and keeps what is done. If a key service cannot answer, that is a
  failure too, and never taken for the wrong key.
- **It never prints a key.** The text of an error of a `KeyWrapper` can have one, and Loom cannot recognise it, so the error of a run leaves that text out. Nor does it have the text of the database driver, which can repeat the connection string. It says the step
  that failed, whether the failure passes, and the code of the store or why it cannot be reached. The command adds the status of Cloud KMS, such as `PermissionDenied`. In a program `errors.Is` and `errors.As` find the
  original error: look at its text before you print it. The error of `loom.Rewrap` still has that text, as in earlier releases.
- **It writes only over the key that it read.** A stream that was shredded meanwhile stays shredded, and a newer key is not overwritten.
- **Give it wrappers that open the keys of one master each**, `LocalKeys` or `gkms.Keys`, and not the `MultiKeys` of the service. A key that both open
  counts as under the old one. With a `MultiKeys` as `From` each run would wrap every key again, and no dry run would get to 0. As `To`
  it does no harm: what only an older key of it opens is not on the target. With `To` as a wrapper of your own that opens keys of several masters, those that `From` refuses count as moved.
- **Calls for each data key**: a rewrap makes 2, one to the old key and then one to the new. A dry run makes 1 for one under the old key, and 2 for one that is on the new key already.
  A rewrap that wraps any makes 1 more: before it stores the first one, it checks that the new key opens what it has wrapped.

`loom.Rewrap` is for PostgreSQL only and has no dry run. It wraps every key again each time and remembers each until it ends, so its memory grows with their number. For
that it goes over the keys until it has wrapped every one of them itself, also if streams are shredded and written again meanwhile. If it ends without an error when
no instance of before step 3 is left, that stands for the last dry run of step 4. It needs the same steps around it. It ends with an error, and has to run again, if each of 30 looks finds another key, or if another `Rewrap` runs and it
has waited a minute for its turn, or for a connection to begin with. A `KeyWrapper` that starts a `Rewrap` inside a `Rewrap` gets that error too.

### More than one master

`loom.MultiKeys(primary, older...)` takes wrappers of any kind, such as `LocalKeys` and `gkms.Keys` together. It wraps
with the primary. It opens with the primary, then with each older one in order, and the first success counts.
For Cloud KMS keys alone, `gkms.NewMulti` takes their names, for example from a list in the settings. It refuses a name that is
empty or given twice, and `Close` closes the clients of all:

```go
keys, err := gkms.NewMulti(ctx, names[0], names[1:]...)
```

- **A refusal goes on to the next wrapper**: the key is another one, disabled or gone, or there is no right to use it. If all
  refuse, the error has what each said.
- **A failure that passes does not**: the key service is unavailable or too slow, a quota is used up, the context has ended. It is
  returned as it is, so `errors.Is(err, loom.ErrKeysUnavailable)`, or the error of the context, says that a later try can
  succeed. While one KMS is down, a data key of a wrapper after it does not open either, unless it is cached.
- **An error that panics when it is asked what it is** is no refusal either. The next wrapper is asked, and if none opens the data key the error is
  `loom.ErrKeysUnavailable`, so that nothing is taken for erased.
- **A `KeyWrapper` of your own** tells the two apart by adding `loom.ErrKeysUnavailable` to an error that passes:
  `fmt.Errorf("mykms: %w: %w", loom.ErrKeysUnavailable, err)`. One that does not still works, but its outage reads like a refusal.
- Each data key of an older master costs a refused call to every wrapper before it, once per stream and process.

## Batches

`loom.AsBatch(cmds...)` from a reaction (enqueued atomically with the
triggering event), `cli.EnqueueBatch`, or `POST /batches` fan out thousands
of commands durably: chunked SKIP LOCKED claims, per-item outcomes, live
progress on the batch row (`GET /batches/{id}`, streamable). Delivery is
at-least-once per item — deterministic aggregate ids make redeliveries
converge. The batch becomes `completed` together with the outcome of its last
item. If a service stops in the middle, another instance takes over what it had
claimed after 2 minutes.

## The service is the API

`cli.HTTPHandler()` mounts the whole service over HTTP, driven entirely by
the registry — no per-service handler code. It checks nobody and takes the
caller's word for who it is (`X-Actor`), so keep it on the private network.
What faces callers is [the gateway](#rest-the-gateway-without-graphql), and
`cli.OperatorHandler()` is the operator routes alone, without commands,
uploads, series or batch writes, to mount behind the operators' sign-in:

```
POST /commands/PlaceOrder                      dispatch (JSON body; 400 on an unknown field, 409 on conflict)
GET  /entities/OrderSummary?namespace=demo&status=shipped&total_cents.gte=1000
GET  /entities/OrderSummary/{id}               one row
GET  /records/LedgerEntry/{id}                 state-of-record reads
GET  /aggregates/Order/{id}                    folded state + version
POST /series/PricePoint                        bulk append observations (idempotent on identity)
GET  /series/PricePoint?namespace=...&since=   time-range read, filters on real columns
GET  /series/PricePoint/buckets?bucket=month&value=price_cents&by=grade   bucketed aggregates
GET  /events?correlation_id=...                log browser
GET  /events/stats?since=...                   counts by type
POST /batches                                  durable command fan-out
GET  /batches/{id}                             batch progress (+ /failures, /stream)
GET  /effects?status=running                   the effect journal
POST /effects/resolve                          settle an in-doubt effect ("redrive": true re-runs its dead letter too)
GET  /dead_letters?runner=&after_id=&limit=    parked deliveries by id, one runner's or all; after_id is the last page's last id
POST /dead_letters/{id}/redrive                re-run one parked delivery
POST /dead_letters/{id}/dismiss                take one off the list for good, and keep the record (body: reason; X-Actor)
GET  /dead_letters/dismissed                   what was dismissed, by whom, when and why (limit, after)
GET  /retries?namespace=&process=&aggregate=&id=   reactions that wait to run again, and why (limit, after)
POST /uploads                                  open a resumable file-upload session
GET  /files?key=...                            stream a stored file back
POST /shred                                    delete a stream's PII key and files (irreversible)
GET  /readiness                                whether this instance can serve: 200, or 503 with the errors of the failed checks
GET  /health                                   operational warnings and sampled logical event storage
GET  /stats                                    outbox / dead letters / timers / effects health
GET  /console                                  the ops console (see below)
GET  /registry                                 the service as its schema sees it
GET  /runners                                  checkpoint lag per projection/process, and a stalled projection's failing seq/error
POST /runners/projection:{name}/skip           park a stalled projection's failing event to dead letters and move past it
GET  /timers                                   pending schedules, reaction retries and effect lease waits (overdue flagged)
GET  /batches                                  recent batches
```

See [Storage health](docs/notes/storage-health.md) for readiness, sampling, warning limits and CLI examples.

`QueryEntities`/`QueryRecords` take an opt-in `Query.Fields []string`: name
the state fields a list read actually needs and the SQL selects only those
columns instead of the whole row — nil/empty keeps the existing whole-row
read. GraphQL's list fields (`{x}s`, `{x}sChanged`) opt in automatically
from the query's own selection set
([ADR 0009](docs/adr/0009-a-list-read-selects-only-asked-fields.md)).

A list read answers one page: at most `loom.MaxPage` (500) rows, in
`OrderBy` and then id. The next page is the same query with `After` set
to the cursor of the last row (`Row.Cursor(orderBy)`), so rows that tie
on the order field are each read once
([ADR 0014](docs/adr/0014-list-reads-page-by-cursor.md)). To read a
whole list, let loom walk it:

```go
// every row, or an error and none: never part of the list
rows, err := loom.Every(ctx, cli.ListEntities("GoalIndex"), loom.Query{Namespace: ns})

// a page at a time, for a list too long to hold
for page, err := range loom.Pages(ctx, cli.ListEntities("WorkItemIndex"), loom.Query{Namespace: ns, OrderBy: "seq"}) {
    if err != nil { return err }
    ...
}
```

`cli.ListRecords(name)` is the same for a record, and any
`func(ctx, loom.Query) ([]loom.Row, error)` is a `loom.ListRead`. A row
that changes place in the order while the pages are read is read where
it stands: order by a field that does not change, or leave `OrderBy`
empty in `Every`, which reads ascending by `updated_at` so a row written
to meanwhile is met again and answered once. `Every` reads
`-updated_at` the same way and answers it in reverse.

In a test, a fake list read answers `loomtest.Page(rows, q)`: the rows
after the one `q.After` names, at most `q.Limit`.

## Uploads: large files, chunked, event-sourced

Declare an upload on the aggregate/record that owns the file; its
lifecycle dispatches your commands, so the domain sees uploads as events
like everything else:

```
aggregate Order {
  state { contract: file? }
  command AttachContract { contract: file! } -> ContractAttached
  event ContractAttached { contract: file! }
  upload Contract {
    on uploaded -> AttachContract
  }
}
```

`POST /uploads` (or the gateway's `createContractUpload` mutation) opens a
resumable session and returns a URL the browser PUTs chunks to *directly*
— file bytes never transit the service, events carry a `FileRef`, and the
`on uploaded` command fires from storage's finalize signal (GCS → Pub/Sub
→ `gcs.Watch`), never from the client's say-so. Locally,
`loom.NewDirBlobStore` speaks the same chunked resumable protocol and
finalizes synchronously:

```go
store  := loom.NewDirBlobStore("data/blobs", "http://localhost:8099/blobs") // dev
// store, _ := gcs.New(ctx, gcs.Config{Bucket: "acme-uploads"})          // prod
cli, _ := loom.New(loom.Config{DB: pool, Registry: NewRegistry(), Blobs: store})
mux.Handle("/blobs/", http.StripPrefix("/blobs", store)) // dev store only
// prod: go store.Watch(ctx, projectID, "loom-uploads-orders", cli.FinalizeUpload)
```

### Limits on size and type

An upload can say what files it takes:

```
upload Contract {
  on uploaded -> AttachContract
  max_bytes: 10485760
  media_types: ["application/pdf", "image/png"]
}
```

Loom checks the object that landed in storage, not what the client said of
it: the size is the store's own count, and the type is read from the file's
first 512 bytes. A file of exactly `max_bytes` is taken. One that is larger, or
is none of the types, never runs `on uploaded`. It is deleted, and
`FinalizeUpload` answers `loom.ErrUploadRejected`: a 422 from the dev store's
last chunk and from an S3 upload's `/complete`. A GCS client is not told,
because the check runs after its last chunk: `gcs.Watch` logs a warning and
acknowledges the notification. A `size` or `content_type` that is already
outside the limits is refused before a session opens, and before `on started`
runs.

`media_types` takes only types that the first bytes tell apart, and
`loom check` lists them when it refuses another. A CSV or JSON file is
`text/plain` by its bytes, and a `.docx` is `application/zip`: declare those,
have the client send the same `content_type`, and check the rest in your
own code. `FileRef.content_type` is the client's word when the bytes bear it
out, and the type found otherwise.

Shred deletes a stream's files along with its data key.

## Loops, waits and approvals

Some aggregates need looking after, not just reacting to: a goal that
must keep moving, an order that must not sit unpaid. Mark the aggregate
`@loop` and loom calls its look for every live instance. The normal schedule
starts at creation, looks within a second of an event, and polls at least
every minute. Failure backoff, holds and handoff contention can delay a look.

```
aggregate Order @loop {
  ...
}
```

```go
func (l *Look) LookOrder(ctx context.Context) (loom.Commands, error) {
    told := loom.LookingAt(ctx)           // which order, and why it was called
    state, _, _ := loom.Load(ctx, "Order", told.Namespace, told.ID)
    order := state.(*loomgen.Order)
    switch {
    case order.Shipped:
        loom.LookDone(ctx)                // nothing left to look after
        return nil, nil
    case order.Paid:
        return loom.Issue(&loomgen.ShipOrder{...})
    }
    return nil, nil                       // nothing to do yet
}
```

A look reads how things stand and answers the one next step, so calling
it again changes nothing: it is level-triggered, like a controller. The
commands it returns run as one unit of work. `loom.LookAgain(ctx, d)`
asks for the next look sooner than the minute.

Instances from before the aggregate was marked `@loop` get their first look
at their next event. `client.AdoptLoop(ctx, "Order")`, run once the new build
is out, [gives it to all of them](docs/notes/workflow-recovery.md#marking-an-existing-aggregate-loop).

**A wait** says the loop is waiting on someone: a name, an owner and a
deadline, none of them optional.

```go
loom.WaitFor(ctx, loom.Wait{Name: "payment", Owner: "customer:" + id, Deadline: told.At.Add(48 * time.Hour)})
```

When the deadline passes with the wait still open, the look is called
and told so, once: `told.ExpiredWait("payment")`. `loom.StopWaiting`
ends a wait that has been answered. Outside a look, `Client.Wait` and
`Client.EndWait` do the same. `Client.ListWaits` reads the waits of many
instances, such as [all that are overdue](docs/notes/workflow-recovery.md#listing-overdue-waits).

**An approval** is a wait on a person's yes or no, kept as a record:

```go
loom.AskApproval(ctx, loom.Approval{
    Name: "refund", What: "Refund order " + id + " in full",
    Role: "support-lead", Deadline: told.At.Add(4 * time.Hour),
    AtDeadline: loom.AtDeadlineReject,   // or approve, or expire
})
```

`Client.Approvals` lists what is waiting on a role, and
`Client.AnswerApproval` takes the answer from someone who holds it. With
no answer by the deadline the approval becomes what it declared. Either
way the look is called and reads the outcome:

```go
if refund, ok := told.Approval("refund"); ok && refund.Status == loom.ApprovalApproved { ... }
```

An answer may carry `Evidence`, a reference to what it rests on, which the
record keeps. To run commands with an answer, give them to
`Client.AnswerApprovalWith`:

```go
rec, err := client.AnswerApprovalWith(ctx, "Order", ns, id, "refund",
    loom.ApprovalAnswer{Approve: true, Evidence: "https://tickets.example/812", Roles: roles},
    &RecordSignOff{...})
```

The answer, its evidence, the end of the wait and what the commands did
are committed in one transaction. If a command fails, the approval stays
open and can be answered again. The commands run for a no as well as a yes.

A refused answer matches one of these with `errors.Is`; an error of the
store matches none of them:

| Error | The approval |
| --- | --- |
| `loom.ErrNotYourApproval` | asks for a role or grant the answerer lacks |
| `loom.ErrApprovalMissing` | was never asked for |
| `loom.ErrApprovalSettled` | was answered or withdrawn already |
| `loom.ErrApprovalExpired` | had no answer by its deadline, whatever it became |
| `loom.ErrApprovalTransport` | takes no answer over this transport |

Through the gateway, `approvals` and `answerApproval` are served for
any service with a `@loop` aggregate, and the caller must hold the
approval's role in the namespace to answer. A caller with access to every
namespace and no roles (`Access{All: true}`), or any caller of a gateway
with no `Auth`, answers for whatever role is asked. To need a grant from
them too, name a command:

```go
loom.AskApproval(ctx, loom.Approval{
    Name: "refund", What: "Refund order " + id + " in full",
    Command:    "RefundOrder",                      // its @role and @allow say who may answer
    Transports: []string{loom.TransportGraphQL},    // not over MCP, nor from Go
    Deadline:   told.At.Add(4 * time.Hour), AtDeadline: loom.AtDeadlineReject,
})
```

`Command` is one of the asking aggregate's own, and must declare a `@role`
or an `@allow`. The answerer must hold one of its roles and meet one of its
rules (through the gateway, by the role they have in the namespace, or
their `"*"` role when they have none there), compared with the asking instance's state; with a `Role` as well,
they must hold that too. The rules are read when the answer comes. Your
`Policy` is asked about the command as well, with `Decision.Stage` set to
`StageAnswer`, and can refuse but not excuse a caller. A caller whose
`Access.Mutations` leaves the command out is refused by the default policy.

`Transports` lists what an answer may come over, and `NoGateway` refuses
the gateway altogether, GraphQL and MCP. Your own mutations (`Fields`) that
call `AnswerApproval` with their context count as the gateway. A call from
Go is `loom.TransportClient`, unless your code names its own transport with
`loom.WithTransport(ctx, "rest")`. `Client.AnswerApproval` trusts the
`Roles` and `Attrs` it is given, so take them from the caller's session.

A caller of `approval` and `approvals` sees the approvals of the
instances it may read: each is decided by the `@role` and `@allow` of the
aggregate that asks, and by your `Policy`, as a get of that instance would
be. The others are left out before `limit` is counted, and `approval`
answers null for them. An approver who may not read the aggregate needs
`Config.ApprovalVisible`, a predicate that replaces those rules:

```go
ApprovalVisible: func(ctx context.Context, r loom.ApprovalRecord) (bool, error) {
    a, _ := loomgraphql.AccessFrom(ctx)
    return a.Roles[r.Namespace] == r.Role, nil
},
```

In Go, `Client.Approval` and `Client.Approvals` check no caller. Give the
same predicate to `Client.VisibleApproval` and `ApprovalQuery.Visible`,
and page with `ApprovalQuery.After`. A list asks it of each approval until
the page is full, so narrow the query when few are visible.

When the question no longer stands, withdraw it:
`loom.WithdrawApproval(ctx, "refund", "the order was cancelled")` in a
look, or `Client.WithdrawApproval` outside one. The approval becomes
`withdrawn`, its wait ends with it, and an answer that comes later is
refused. If an answer comes first, the withdrawal does not take effect.
`Client.WithdrawApproval` checks no role, so authorize its callers.

**A resource** is something outside the process that the loop holds, such
as a container or a process:

```
aggregate Lease @loop {
  resource pod { driver: "podman", start_timeout: 2m, stop_timeout: 30s }
  ...
}
```

```go
return nil, loom.Hold(ctx, loomgen.LeaseResourcePod, podman.Spec{Template: "job"})
```

Loom commits the intent with the look, then starts, watches and stops the
instance through a driver. A restarted controller adopts what runs. A start
whose outcome is not known is reported, not repeated on a guess. It is off
until you configure drivers, bind the store and set `Config.ResourceRunner` on
the replicas that are to do this.
`providers/proc` (processes) and `providers/podman` work on the controller's
own host. The release evidence is not complete, and SQLite did not keep up with
10,000 held attempts when measured. Read
[held resources](docs/notes/held-resources.md) for setup, limits and the
operator runbook before you use it.

`loomtest.Loop` tests a look with no database: when it would next be
called, what it is told, and what it decides.

Use `FreezeOperationPlan` in a look to pin a candidate's checks, dependencies,
policy and deadlines across retries and restart. Read the committed snapshot
with `LoadOperationPlan` or `Client.OperationPlan`.
[Operation plans](docs/notes/workflow-recovery.md#freezing-an-operation-plan)
Use `AdvanceOperation` to dispatch planned children with bounded concurrency
and retry, join them once, or close with cancel, bounded wait or transfer.
[Dispatch and join](docs/notes/workflow-recovery.md#dispatching-and-joining-operation-children)
Freeze all-required or all-settled group gates with the plan and read the
verdict through `OperationTurn.Outcome` or `Client.OperationOutcome`.
[Group outcomes](docs/notes/workflow-recovery.md#reading-group-outcomes)
Use `RecordOperationRepair` to open one repair per rejected input. Append
findings to that repair and use `StageOperationReplacement` when a changed
input is ready. [Candidate repair](docs/notes/workflow-recovery.md#repairing-a-rejected-input)

Inspect stalled workflows with `loom workflow status` and `loom workflow inspect`
for an exact namespace, and the reactions that wait there with `loom workflow retries`. `loom workflow versions`
counts the open work at each version of the service's loops and processes
([rolling out, rolling back and dropping a version](docs/notes/workflow-versions.md)). See [workflow recovery](docs/notes/workflow-recovery.md#diagnosing-a-stall)
for database flags, lease and retry fields, migration, and authorized resume.
The default inspect view shows the managed wait, including a repair's own wait
or recovery hold. Read a repair's findings and replacement link with
`Client.OperationRepair`.
Authorized Go callers can pause, resume, cancel, or retry a child and read
its intervention history.
[Child interventions](docs/notes/workflow-recovery.md#intervening-in-an-operation-child)

Use `loom workflow inspect --operation ID` for the grouped check summary and
`--format json` for the nested view. Both work after join. In Go, read
`Client.OperationView` or rebuild the view from retained operation history.
After a writer rollback, run `Client.Migrate` on re-upgrade to restore the
grouped view with incomplete earlier history.
[Grouped operation inspection](docs/notes/workflow-recovery.md#inspecting-grouped-operations)

Use `loom workflow inspect --agent NAME` to read the latest attempt for an
agent. The output includes its deadline, the operation number when set, and
the reason for a timed expiry.
See [operation timing](docs/notes/workflow-recovery.md#bounding-an-agent-operation)
to configure timeouts, report progress, or start a new operation on the same agent.
For a deployment that has enabled these features, see the
[rollback procedure](docs/notes/workflow-recovery.md#rolling-back-after-enabling-timed-or-numbered-asks).

## Testing: given/when/then

`loomtest` exercises generated handlers and reactions against the real
registry with no database — tests read like the schema:

```go
loomtest.Aggregate(t, reg, "Invoice").
    Given(&loomgen.InvoiceRaised{Status: "raised", AmountCents: 4000}).
    When(&loomgen.MarkInvoicePaid{CommandBase: base}).
    Then(&loomgen.InvoicePaid{Status: "paid", AmountCents: 4000})

loomtest.Reaction(t, reg, "raiseOnOrder").
    When("ns", orderID, &loomgen.OrderPlaced{TotalCents: 4000}).
    Then(&loomgen.RaiseInvoice{...})
```

`ThenNothing` asserts convergence no-ops, `ThenError` asserts guards, and
`Reading(...)` fakes `loom.Load` for reactions that read state. Effects,
projections, timers and batches stay e2e territory — this harness tests
domain decisions, not delivery.

For those, and for anything else that needs the store, `loomtest.Postgres(t)`
gives the test a database of its own on a real server: it creates one on
the server `LOOM_TEST_PG` names, answers a pool on it, and drops it when
the test ends (the test is skipped when there is no server to reach).

```go
pool := loomtest.Postgres(t)
cli, _ := loom.New(loom.Config{DB: pool, Registry: NewRegistry(), Release: 5})
_ = cli.Migrate(ctx)
```

`loomtest.SQLitePath(t)` is the single-process counterpart: a fresh
SQLite file of the test's own, in a directory the test framework removes
when the test ends, with no server to reach or database to drop.

```go
cli, _ := loom.New(loom.Config{SQLitePath: loomtest.SQLitePath(t), Registry: NewRegistry()})
_ = cli.Migrate(ctx)
```

To test a process's effects, `@retry` and timers without waiting for
them, open a stepper on either store. Nothing runs until the test polls,
and time stands still until the test moves it:

```go
s := loomtest.OpenStepper(t, loom.Config{SQLitePath: loomtest.SQLitePath(t), Registry: NewRegistry()})
_ = s.Client.Dispatch(ctx, &loomgen.PlaceOrder{...})
_, _ = s.PollProcesses(ctx)  // the reaction's three attempts fail, and @retry(3, 1m..1m) takes over
s.Advance(time.Minute)
s.Reopen()                   // as after a restart
_, _ = s.PollTimers(ctx, 10) // the retry: effects that completed are read from the journal
```

The store, checkpoints and effect journal are the real ones. Projections,
loops, batches and events of other services do not run. The test's cleanup
closes the stepper, and waits for every goroutine it started.
## Testing: replay a captured instance (a trial)

**This is a trial. It may change, and it does not do everything yet.** `Client.CaptureFixture` takes one workflow instance out of a
store, and `loomtest.OpenReplay` runs a build on it with no live call that goes through Loom. Use it for debugging, in a store
of its own, never in one that holds real data. A fixture can hold customer data.

What does not hold yet:

- After the newest events of the store were deleted, a process can pass over new events in silence.
- Instances that share a data key, such as a stream and its fork, do not load together.
- A new dead letter can get the ID of a dismissed one, and then cannot be dismissed.
- On PostgreSQL, an erased field of a stream that was shredded under `v0.223.0` or older can fail to open.
- The release of a resource that never started can stay undone, and then its replacement does not start.
- Items of a batch can stay pending if the store fails twice in a row.

The [guide](docs/notes/instance-replay.md#what-does-not-hold-yet) says for each what you see and what to do instead.

## Testing: the access contract

A rule that holds for the principals someone thought to test and is
skipped for one nobody ran is the bug an ordinary test misses. Package
`contract` runs them all. Give it the gateway, the kinds of principal
the service's policy tells apart, and the namespaces the test seeded:

```go
contract.Run(t, contract.Suite{
    Gateway: gateway, // loom/graphql.New(...), over a seeded store
    Principals: []contract.Principal{
        {Name: "person", Access: person},
        {Name: "org admin", Access: orgAdmin},
        {Name: "estate staff", Access: staff},
    },
    Namespaces: []string{"acme", "globex"},
    Labels:     map[string]string{archived.String(): "the archived project"},
    Golden:     "testdata/contract.json",
})
```

It reads the gateway's own schema, so every query and mutation is in
it the moment it exists, and records for each principal:

- **who may run each operation**, by the gateway's own probe
  (`Executor.Allowed`);
- **which rows each list shows it**, in each namespace, by label or id,
  or the refusal it got;
- **which fields are hidden from it**, per type.

That record is the contract, a JSON file committed beside the code.
`Run` fails for every operation and principal that now differs from it,
naming both: `query projects as estate staff in acme: shown [the
archived project, the live project]; the contract says shown [the live
project]`. Record it the first time, and after a change that is meant,
with `LOOM_CONTRACT_UPDATE=1`, and read the diff: the file is where a
reviewer sees what each kind of caller is shown. Give seeded rows ids
that are the same on every run, or a label.

Mutations and reads that take more than a namespace are probed, not
run: the contract says who may run them, not what they answer.

A client that publishes what it asks of the gateway is checked the same
way. `contract.ReadAsks` reads a file of the queries and mutations it
sends and the fields it reads on each type (the shape of runsheet's
console manifest, `/.well-known/gateway-asks.json`); set it as
`Suite.Asks` and every ask must be served to every principal in
`AsksFor`. An asked query the policy refuses a principal, one the
gateway does not have, and a field hidden from a principal each fail by
name: `the client asks query parcels, which is refused as org admin`.
`AsksExcept` excuses what the client asks only on behalf of some.

## The gateway

One GraphQL endpoint over any number of loom services, built at boot from
their registries — no gqlgen build step, no resolver boilerplate, and it
matches the SDL contracts `loom graphql` emits (plus `id`/`namespace`/
`updatedAt` on rows, and `version`, the stream version, on aggregates):

```go
gateway, _ := loomgraphql.New(loomgraphql.Config{
    Services: []*loom.Client{recipientsCli, filingsCli},
    Joins: []loomgraphql.Join{{
        OnType: "FormList", Field: "recipient", Returns: "RecipientSummary",
        Resolve: func(ctx context.Context, src map[string]any) (any, error) { ... },
    }},
})
mux.Handle("/graphql", gateway)
mux.Handle("/files", loomgraphql.Files(recipientsCli, filingsCli)) // FileRef.downloadUrl points here
```

An aggregate's `version` is that of exactly the state returned with it,
from `{x}`, `{x}s` and both subscriptions. A state field or a join named
`version` keeps the name, and the stream version is `aggregateVersion`
(then `aggregateVersion2`, and so on, if that is taken too).

Mutations dispatch commands (`placeOrder(input: {...}) { status }`),
queries serve aggregates and filtered read-model lists. Cross-entity
edges are declared in the schema with `join` — the gateway wires the
resolvers at compose time:

```
entity FormList @table {
  recipient_id: uuid
  join recipient -> recipients.RecipientSummary via recipient_id
}

entity RecipientSummary @table {
  join forms -> [filings.FormList] via recipient_id
}
```

A single join follows the local `via` field to the target's row id (a
dangling or null reference resolves to null); a `[list]` join collects
the target rows whose `via` field equals this row's id. Targets may
live in another service (`service.Entity`) — the edge only materializes
on a gateway that mounts both sides, so partial gateways stay valid,
same-namespace scoping applies, and same-service targets are validated
by `loom check`. The `Joins` config hook remains for resolvers no
declaration can express — hand-written entries land after declared ones,
so they can override a field.

Joins compose recursively (every joined row carries `id`/`namespace`,
so the target's own joins keep resolving — cycles included), which is
why the gateway bounds query nesting: `Config.MaxDepth` (default
`DefaultMaxDepth` = 20, deep enough for GraphiQL's introspection;
negative disables) rejects over-deep requests before execution. Within
one execution a per-request loader memoizes join lookups, so a cyclic
traversal or a list sharing one foreign key reads each row once —
`Client.Entities` (the batched `Entity`) is there when a hot path wants
one round-trip for many rows. A subscription resolves its joins afresh
at every look, with a memo for that look alone.

Subscriptions are served on the same endpoint over SSE (GET with
`?query=&variables=` works with the browser's native EventSource), and
each change arrives as an `event: next` execution result. The operation
picks the transport: a subscription streams, a query or mutation is
answered as JSON, and one whose `Accept` header leaves its transport out
gets `406` with `extensions.code` `NOT_ACCEPTABLE`. Both are UTF-8, so a range
asking for another `charset` leaves them out. A subscription selects one root field; more than one is `400` `SUBSCRIPTION_UNSUPPORTED`.

- `{x}Changed(namespace, id)` watches one doc. While it does not exist the
  payload is `null`, sent at once.
- `{x}sChanged(namespace, where, order, limit)` is a live filtered list: the
  whole fresh list on every change, which is how a masspayout screen
  watches its payments settle.
  It holds the first `limit` rows and no others.
- `{x}sPaged(namespace, where, order, limit)` follows a list longer than its
  `limit`, to its end. Each payload is one page, `{ page rows { … } more }`:
  every page once at first, then each page that changed. Keep the pages by
  their number, from 1: a payload takes the place of the page it names, and
  `more: false` drops the pages after it. A row that enters or leaves shifts
  the ones behind it, so their pages come too; an `order` by a field that
  does not change keeps an update to a row on one page. Every change reads
  the whole list again, so keep it to lists of a size to hold.
- `{x}sDelta(namespace, where, limit)` sends what changed and nothing else.
  Each payload is `{ changes { change namespace id row { … } } more }`: first
  every matching row, as `ADDED`, then for each change to the list the rows
  that were `ADDED`, `CHANGED` or `REMOVED`, once each; `row` is `null` for a
  removed one. The first payload is always sent, and is empty when there is
  nothing yet. `limit` is the most changes in one payload, not the length of
  the list: `more: true` says that the next payload goes on with the same
  answer. A row has changed when a field selected under `row` has, so a write
  to anything else sends nothing; select `version` or `updatedAt` to have
  every write. With a joined field selected, any field of the row counts.
  A change is a commit: commits to one row that follow each other quickly are
  each sent, in order, and what one transaction does to a row (one `Dispatch`,
  or the events a projection folds in one batch) is one change, with the row
  as the transaction left it. Triggers keep the changes in a journal while a
  subscription is open; the first subscription to a list installs them, or
  [`EnableFollowing`](docs/notes/following.md) does at deployment, for a
  database role that may not. A subscriber that takes nothing for two minutes
  is ended with an error, not sent a list with changes missing. Rows come in
  the order they were last written: keep them by `namespace` and `id`, and
  sort them as you show them. A new subscription starts from the whole list.
  When a rule or a filter depends on related rows, each commit to those rows
  is a change of the list too: a grant revoked and restored sends its rows
  `REMOVED` and then `ADDED`. Each such commit reads the whole list; a commit
  to the list's own rows reads only those.
- `{x}sAdded(namespace, where, limit, after)`, for a `@table` aggregate, is
  the incremental one: each row once, oldest first, in pages. The first
  payload is always sent, and is empty when there is nothing yet. Select
  `cursor` and pass the last one received as `after` to resume. A page holds
  `limit` rows until the last. The filter
  is tested once, when a row is reached: a row that comes to match later is
  not delivered, and a later update to a row does not repeat it.
  A joined field is read when its row is sent, and a later change to it does
  not repeat the row either.
- A joined field that is selected counts as part of the row in `{x}Changed`,
  `{x}sChanged`, `{x}sPaged` and `{x}sDelta`: when it alone changes, the row is
  sent again with its new value. It makes no difference how deep the join is,
  or whether it is declared or one of `Config.Joins`. A change to a field of
  the joined record that is not selected sends nothing for the join. The joins
  are resolved again at each look, after every commit of the services the
  subscription watches and at least every two seconds, so a change made
  elsewhere, or read by a hand-written join, arrives within about that time.
  Values that a joined record had only between two looks are not sent, and with a joined
  field `{x}sDelta` reads its whole list at each look. A hand-written join that
  answers differently each time, as with the current time, sends the row each
  time.
- `{x}OperationChanged(namespace, id, operationId)`, with
  `Config.Operations`, follows an operation run by a `@loop` aggregate:
  `null` before it starts, `complete` once it has joined. `{x}Operation` is
  the query for the same view.
- A `Field` with `On: "Subscription"` and a `Subscribe` function is a
  hand-written one, for instance an incremental list of an entity, whose
  rows have no place in the log to resume from.

`event: complete` means that everything was delivered, without an error, and
there will be no more. Set `Config.Final` to say when what a subscription follows is
finished: it is asked before each read, so everything committed by then is
delivered, the last page included, and `complete` follows. A stream that
ends for any other reason ends without `complete`, after a `next` that
carries only `errors`, with the `extensions` of the error behind them. A
result can also have `errors` beside its `data`, as when `@allow` hides a
field from the caller. The stream goes on after it, and when it finishes the
last such errors are sent again in the place of `complete`.

```go
Final: func(ctx context.Context, f loomgraphql.Following) (bool, error) {
    if f.Field != "orderChanged" || f.Doc == nil { return false, nil }
    return f.Doc["status"] == "delivered", nil
},
```

Raw
resumable watches also pass through via `loomgraphql.Streams`. Together
with `Files`, the gateway is the whole public surface: keep the
services' own HTTP handlers on the private network. Schema `int` fields
are served as the 64-bit `Long` scalar — GraphQL `Int` is 32-bit and
cent totals are not. An `Int` or a `Long` with a fraction, or out of its
range, is refused before any resolver runs, whether it is written in the
query or sent as a variable, and the error names the argument. A `Map` or
`JSON` argument is the same Go value either way: a `map[string]any` for an
object, with its lists and nested objects converted too. A literal of either
takes no variable inside it: send the whole value as the variable.

Because it's the public surface, the gateway carries the authorization
model. Authentication stays yours — parse a JWT, API key, or session in
the `Auth` hook (or your own middleware via `WithAccess`) — and return
an `Access` saying what the caller may do:

```go
gateway, _ := loomgraphql.New(loomgraphql.Config{
    Services: services,
    Auth: func(r *http.Request) (loomgraphql.Access, error) {
        claims, err := verify(r)               // your authentication
        if err != nil { return loomgraphql.Access{}, err }  // → 401
        if claims.Admin {
            return loomgraphql.Access{All: true, Mutate: true}, nil // god mode
        }
        return loomgraphql.Access{
            Namespaces: claims.Orgs, Mutate: true,
            ExpiresAt: claims.Expiry, // ends open subscriptions too
        }, nil
    },
})
mux.Handle("/files", loomgraphql.Protect(auth, loomgraphql.Files(...)))
mux.Handle("/streams/", http.StripPrefix("/streams", loomgraphql.Protect(auth, loomgraphql.Streams(...))))
```

Past `Access.ExpiresAt` a request is `401` with `extensions.code`
`ACCESS_EXPIRED`, and a subscription opened before ends with that error and
nothing after it. A result the client is still receiving at that moment is cut
off with the connection, without the error. Authenticate again and resume from the last `cursor`.

The gateway also ships a generated admin UI — a self-contained page
that introspects the schema at load time and builds itself from it, so
there is nothing to regenerate and nothing to drift:

```go
mux.Handle("/ui", loomgraphql.UI("/graphql"))
```

Entity list views with filters, ordering, and pagination; a **live**
toggle that rides the `{x}sChanged` subscription so rows update (and
flash) as events land; row-click doc detail; mutation forms generated
from the command input types; and a Bearer-token + namespace header, so
it's also the fastest way to *see* the Access model work — switch
tokens and watch namespaces appear and disappear (`"*"` included). Dev
links prefill: `/ui?token=…&ns=…&view=OrderSummary`.

`Namespaces` scopes every read, subscription, mutation, file download,
and raw watch; `Mutate` gates writes (optionally narrowed to specific
mutation fields via `Mutations`); `All` is god mode. List queries and
list subscriptions take the `Namespace` scalar, whose special value
`"*"` searches every namespace at once — god access only, and rows
carry their namespace (`orderSummarys(namespace: "*") { namespace … }`).
Denials are per-field GraphQL errors; a failed hook is a 401 before
anything executes. No hook = the open pre-auth gateway, for mounts
behind trusted middleware. The playground page itself always serves —
the queries it fires are enforced like any other.

Coarse `Mutate` can't express "owner in acme, viewer in globex" — that
per-namespace granularity is `@role`, declared on the command itself so
the write rules live in the schema, not in a hand-kept table in the
deployment:

```
command ShipOrder @role(owner, shipper) -> OrderShipped
```

The Auth hook maps each caller's memberships to `Access.Roles`
(namespace → role; `"*"` grants everywhere), and the gateway demands
one of the declared roles in the mutation's *target* namespace. Role
names are yours — loom compares strings, nothing more. Ungated commands
are unchanged, and an `All` access with no `Roles` map keeps god-mode
semantics, so existing deployments don't move. Everything else stays
where it was: `@role` gates only the GraphQL gateway — in-process
`Dispatch` (policies, processes, timers) and the service's own HTTP API
never consult it — and state-dependent rules ("only placed orders
ship") stay in the command handler. `loom graphql` stamps the gate on
the SDL artifact as a `@role(anyOf: [...])` field directive, so
consumers can read the contract.

A role says what a caller is in a namespace. `@allow` says what the
caller is at all, and what it owns:

```
aggregate Parcel @table @allow(kind: admin) @allow(kind: courier, depot_id: caller.depot) {
  state { depot_id: uuid  label: string }
  command RelabelParcel @allow(kind: admin) @allow(kind: courier, depot_id: caller.depot) {
    label: string!
  } -> ParcelRelabelled
}
```

Each `@allow` is one rule and any one may hold. `attr: value` compares
an attribute your `Auth` hook put in `Access.Attrs` (`kind: courier`);
`field: caller.attr` demands that a field of the thing operated on
equals a caller attribute. On an aggregate, record or entity the rules
gate its reads; on a command, the command. The gateway does the
comparing:

- **A command** is checked against the stored state. Its payload counts
  only where the state has no value — a thing being created — so a
  caller cannot claim another owner's thing by what it sends.
- **A get** is refused unless the stored doc is the caller's.
- **A list**, and its subscription, is narrowed to the caller's rows
  whatever else it filters by. The rows come out of the statement that
  pages, so a page is short only when it is the last.

When several rules are for a caller, it reads the rows any of them lets
it, one by one and in a list alike.

#### Rules that compare the row

A rule can compare the stored record with values, with what the caller
holds, and with related records:

```
scope covered(this.region in caller.regions)
scope live(this.closed_at blank, this.status in [open, moving])

aggregate Shipment @table
  @allow(kind: admin)
  @allow(
    kind in [agent, lead], use covered, use live,
    exists Grant(depot_id: this.depot_id, status: active, members contains caller.user),
    not exists Hold(shipment_id: this.id)
  ) { … }
```

| In a rule | Holds when |
| --- | --- |
| `kind in [agent, lead]` | the caller's attribute is one of these |
| `this.status: open`, `this.owner: caller.user` | the field has that value |
| `this.status in [open, moving]` | it has one of them |
| `this.region in caller.regions` | it is in the caller's list, of the record's namespace |
| `this.tags contains urgent` | a list of strings, uuids, whole numbers or booleans has it, or a string has it somewhere; also `caller.attr`, `any [a, b]`, `any caller.list` |
| `this.closed_at blank` | null, `""`, the zero uuid or time (as Loom writes it: `0001-01-01T00:00:00Z`), or an empty list; `0` and `false` are values, and what a number or boolean stored before its field was declared reads as |
| `exists Grant(depot_id: this.depot_id, …)` | a row of that entity, record or `@table` aggregate, in the same namespace, has all of it |
| `use covered` | the scope's conditions hold |

`not` goes before `in`, `contains`, `blank` and `exists`. A `scope` is a
named set of conditions that any rule may use, declared anywhere in the
schema. `loom access` writes it out where it is used.

`Access.Lists` is the caller's lists, by namespace and then by name:

```go
Lists: map[string]map[string][]string{
    "east": {"regions": {"north"}},
    "west": {"regions": {"south", "coast"}},
}
```

Each row is compared with the list of its own namespace, so one list over
both (`namespace: "*"`, which needs `All`) returns northern rows of east
and southern ones of west. There is no key for every namespace. A caller
without the attribute or list a rule names, or with an empty one, fails
the rule, also under `not`. A field stored encrypted (`@pii`, `@secret`)
cannot be compared.

A single subscription (`{x}Changed`) is decided again on every read. When
the row, or a row related to it, no longer passes, the stream ends with
the refusal a get would have. A list subscription drops the row.
A join is not narrowed by the rules of the type it returns; the rules on
that type's fields do apply. Raw watches of a type with rules about the
row are refused: subscribe instead.

#### Fields for some callers

A field can be for fewer callers than the record it is on:

```
aggregate Project @allow(kind: admin) @allow(kind: session, id: caller.project) {
  state {
    name: string
    billing_email: string @allow(kind: admin)
  }
}
```

A session reads its project and is not shown `billing_email`. It is
not handed an empty one either: the field resolves to null and the
response says why, at the field's path and under a code a client can
test —

```json
{ "data": { "project": { "name": "Foghorn", "billingEmail": null } },
  "errors": [{ "message": "hidden: Project.billingEmail is shown when kind is admin",
               "path": ["project", "billingEmail"],
               "extensions": { "code": "FIELD_HIDDEN" } }] }
```

— so a page written once for every caller still loads for the ones a
field is not for. A caller may not filter or order a list by a field
hidden from it, which would read the value back a comparison at a
time. For a field hidden on every record, the MCP tools say so before the
caller asks: `describe` marks the field, a default `get` or `list`
leaves it out and says so beside the data, and asking for it by name is
refused.

A field's rule can depend on the row too, with everything above but
`field: caller.attr` (write `this.field: caller.attr`):

```
value_cents: int @allow(kind: lead) @allow(kind: agent, this.tags contains shared)
```

An agent then gets the value on shared rows, and null with the error above
on the others. If it filters by the field, only rows where it is shown it
can match, so the filter tells nothing of the rest. It cannot order by the
field at all. A hand-written resolver that returns a type with such a
field must return the whole state, with `namespace` and `id`.

A hidden field is the one case in which the gateway answers in
part: a `Policy` that forbids a field still denies the whole operation.

An upload answers to the same gates. Opening one asks for its commands
to be run — by the store, when the bytes land — so `create<Name>Upload`
is decided against each of those commands' `@role` and `@allow`, for
the caller opening it.

`@allow` sits beside `@role`: both must pass. Attribute names and
values are yours. A scoped caller with no `Attrs` meets no rule, so
adding `@allow` fails closed until `Auth` grants attributes; `All`
access with neither an `Attrs` nor a `Lists` map keeps god-mode semantics. A custom `Policy`
sees the rules as `Decision.Rules` (with `List` and a lazy `Target`)
and inherits the checks by delegating to `DefaultPolicy`. Like `@role`,
`@allow` gates only the gateway — and so the MCP tools — never
in-process `Dispatch`. The one exception is an approval that names a
command: whoever answers it must satisfy both.

`loom access` prints all of this as one document — every command and
generated read under the name the gateway serves, with its roles, its
rules read aloud and whether it is planned first. Check it in, and
`loom access --check` fails a build whose schema says otherwise, so a
change to who may run what shows in the pull request that makes it.

The gateway also records who ran a command. Set `Access.Actor` in your
`Auth` hook (`user:<id>`, `session:<job>` — your ids) and it is stamped
on the metadata of every command the request dispatches, over GraphQL
and through the MCP tools, so the events say who caused them. A planned
command's events name whoever ran the plan, with `plan:<id>` as their
cause.

Some commands should not be run on a caller's first word. Mark one
`@plan` and the gateway holds it back:

```
/// Throw a parcel away. It cannot be brought back.
command DiscardParcel @plan -> ParcelDiscarded
```

Its mutation now changes nothing. It works out what running the
command would lead to and answers a `Plan`: the events, the target and
its version, an expiry, and an id.
`runPlan(namespace, id)` runs that plan — exactly the command that was
planned, since the plan's id is all it takes:

- **Once.** The plan is spent when it runs, whether or not the command
  then succeeds.
- **Only if nothing moved.** The command runs only while its target is
  at the version it was planned against; otherwise the plan is stale,
  and is planned again.
- **For a while.** A plan expires (`loom.DefaultPlanTTL`, 15 minutes).
- **By whoever may run the command.** Planning and running each answer
  to the command's own `@role` and `@allow`, for the caller of that
  step. Each is its own `Decision` — `Stage` is `StagePlan`, then
  `StageRun` — so a `Policy` can let an agent plan what only a person
  may run.

A command its handler refuses is refused at planning, with the
handler's error. Otherwise the plan runs the command, its policies and
its processes on a transaction it rolls back, and answers what that
came to:

- **Every event, in order.** The command's own, then those of the
  commands its reactions decide on. Each names the command that emits
  it and the reaction that dispatches that command (`cause`: "policy
  postLedger", "process coolAnvil"), and whether it goes to the bus.
- **What each reaction decided.** Beside each event is what reacts to
  it, with an `outcome`. A policy is `decided`, with the `commands` it
  dispatches: run at once, set as a timer (with when it fires), or
  queued as a batch. Timers and batches are shown and not followed. A
  policy that fails, or whose command is refused, fails the plan, as it
  would fail the command.
- **Processes, as far as the outside.** A process is run too, and what
  it dispatches is run in its turn. One that reaches an outside call
  (`loom.Once`) stops there with outcome `calls` and the call's name:
  the call is not made, so what the process does with its answer is not
  known. One that returns an error or dispatches a refused command is
  `fails`; `loom.NotYet` is `not_yet`. A plan follows processes ten
  deep and for two seconds; past that they are `not_followed`.
- **Who else reacts.** Projections with the read model they update, and
  other services' processes on the same gateway that consume the event,
  are named from the schema and not run.

Three things to know. A plan runs your handlers and reactions for
something that has not happened, so anything they do outside the
transaction must go through `loom.Once`, or check `loom.Planning(ctx)`
first; `Client.Dispatch` under a plan's context is refused. A real
process runs after the commit, beside the others; a plan runs them one
after another on its own transaction. And `runPlan` checks that the
command's own target has not moved, not everything its reactions read,
so what they decide at the run may differ from the plan. `@plan` holds
back only the gateway, and so the MCP tools; in-process `Dispatch`
(processes, timers, your own code) runs the command as any other, and
`Client.Plan` / `Client.RunPlan` are there to call directly.

When flat roles run out — "platform staff bypass everything", "this
client must be tagged to the caller's org" — set a `Policy`: the OPA
shape with Go as the rule language. Every operation (reads, lists,
subscriptions, mutations, uploads, file downloads, raw watches)
resolves to one `Decision` — kind, field, target namespace, args, the
requested selection paths (`Fields`, dotted through nested selections
and joins, fragments resolved), the `@role` contract, and the caller's
`Access` including an opaque `Claims` slot the Auth hook fills — and
the policy answers it. Rules can range over argument *values*
(`d.Args`: "only staff grant the owner role") and over what the query
asks to *read* (`d.Fields`: "support never sees `reason`"); forbidding
a field denies the operation whole, so callers re-shape their query and
partial results never happen. A set
policy *replaces* the built-in checks (`Access` becomes input, not
verdict); `DefaultPolicy` is those built-ins exported, so a policy
special-cases what it must and delegates the rest:

```go
gateway, _ := loomgraphql.New(loomgraphql.Config{
    Services: services,
    Auth:     auth,      // still authenticates; now also attaches Claims
    Policy: func(ctx context.Context, d loomgraphql.Decision) error {
        if c, ok := d.Access.Claims.(*Claims); ok && c.Staff != "" {
            return nil                      // staff: everything
        }
        return loomgraphql.DefaultPolicy(d) // everyone else: stock rules
    },
})
mux.Handle("/files", loomgraphql.ProtectWith(auth, policy, loomgraphql.Files(...)))
```

The policy runs with the request context, so relationship rules can
load aggregates or entities through a loom client before answering.
`ProtectWith` carries the same policy to the file and stream mounts.

A policy can also narrow an operation to some rows, on top of the rules
of the schema and of what the caller filters by:

```go
Policy: func(ctx context.Context, d loomgraphql.Decision) error {
    if d.Field == "orders" || d.Field == "order" {
        // only orders whose customer has a tag naming this caller's org
        if err := d.Narrow(
            loom.Condition{Field: "region", Op: loom.OpIn, List: "regions"},
            loom.Condition{Related: &loom.Related{
                Entity: "Customer", On: map[string]string{"id": "customer_id"},
                Where: []loom.Condition{{Field: "tags", Op: loom.OpContains, Attr: "org"}},
            }},
        ); err != nil {
            return err
        }
    }
    return loomgraphql.DefaultPolicy(d)
},
```

Every `Narrow` must hold. `NarrowAny` takes several lists of conditions, of
which one must. A list puts them in its statement, before it pages; a get
or a command tests them on the stored row, and a subscription on every
read. A narrowing can only take rows away. One that cannot be done, as by a
field that is not there, refuses the operation even if the policy ignores
the error. A policy that allows a list without `DefaultPolicy` still gets
the rows the schema's rules leave, when one of the rules is for the caller.

What no generator can guess — derived views ("my orgs"), composite
operations — mounts as a
hand-written root field:

```go
Fields: []loomgraphql.Field{{
    On: "Query", Name: "myOrgs", Returns: "Map", List: true,
    Resolve: func(ctx context.Context, args map[string]any) (any, error) {
        a, _ := loomgraphql.AccessFrom(ctx)   // the caller, claims included
        return orgsFor(ctx, a.Claims), nil
    },
}}
```

`Returns` names any composed type or a scalar (`Map` for free-form
shapes); `Docs` renders loom rows the way generated resolvers do.
Custom fields answer to the same Decision gate as everything else —
under `DefaultPolicy` their empty namespace passes only god access, so
scoped callers reach one only when a policy explicitly allows it. They
are composed at the deployment, so the emitted SDL artifact does not
carry them.

Say what a field is for in `Doc`, and what its arguments are in `ArgDocs`
(by argument name). A `Join` takes a `Doc` too. They are the descriptions
GraphQL introspection and the OpenAPI document give.

#### Arguments of a hand-written field

`Args` gives each argument a type as GraphQL writes it: a scalar, an enum
of the composed schemas, an input object, or a list of one.

```go
Fields: []loomgraphql.Field{{
    On: "Query", Name: "quote", Returns: "Map",
    Args: map[string]string{
        "namespace": "Namespace!",
        "lines":     "[OrderLineInput!]!",
        "priority":  "Priority",
    },
    Resolve: func(ctx context.Context, args map[string]any) (any, error) {
        var lines []ordersgen.OrderLine
        raw, _ := json.Marshal(args["lines"])
        if err := json.Unmarshal(raw, &lines); err != nil {
            return nil, err
        }
        return quoteFor(ctx, lines), nil
    },
}},
```

The input objects are those of the commands (`{Command}Input`) and of the
types commands take (`{Type}Input`). For another type, give a value of it in
`Config.Inputs: []any{ordersgen.Crate{}}`. `Resolve` is given an enum as its
string, a list as `[]any`, and an input object as a map by the schema's own
names (`due_date`), which is why the JSON above reads into the generated
struct. A value of another type is refused before `Resolve` runs, whether it
is written in the query or given as a variable: a list is not a `String`.
So is an input object without an enum that its schema type requires, though
the served schema has every enum field nullable.

`Map` is a JSON object, whose numbers are Go's: one past the range of a
`float64` is refused. `JSON` is any JSON value with its numbers as they were
written, as `json.Number`. In a schema they are `map` and `json`: use `json`
for a document that must come back digit for digit, such as one with ids or
amounts longer than a `float64` holds. The limit is what PostgreSQL's `jsonb`
stores, 131,072 digits before the point and 16,383 after it, and a longer
number is refused with the request. An MCP tool returns any of them, but the
MCP SDK refuses a call whose arguments have a number of 1.8e308 or more.

`null` can be written in a query as it can be given in a variable. Within a
`Map` or a `JSON` value it is a null like any other. As a whole argument, or a
field of an input object, it is the same as leaving that out.

### What the server supplies, and a typed result

Some of a command's values are not the caller's to choose: a price, who is
signed in, a token's hash. Mark them `@server`:

```
command PlaceOrder @allow(kind: buyer) {
  lines: [OrderLine]
  price_cents: int! @server
  buyer: string! @server
  claim_hash: string! @server
} -> OrderPlaced
```

No input of the gateway has such a field, over GraphQL, REST or MCP, and a
request that gives one is refused. The deployment supplies them:

```go
Mutations: []loomgraphql.Mutation{{
    Command: "PlaceOrder",
    Returns: map[string]string{"claimToken": "String"},
    Prepare: func(ctx context.Context, w *loomgraphql.Write) error {
        cmd := w.Command.(*ordersgen.PlaceOrder)
        caller, _ := loomgraphql.AccessFrom(ctx)
        price, err := prices.Of(ctx, cmd.Lines) // may call out: no transaction is open
        if err != nil {
            return err
        }
        token := newToken()
        cmd.PriceCents, cmd.Buyer, cmd.ClaimHash = price, caller.Actor, hash(token)
        w.Also(&ordersgen.ReserveStock{AggregateID: stockID, Namespace: cmd.Namespace, Quantity: 1})
        w.Return("claimToken", token)
        return nil
    },
}},
```

`Prepare` runs after the caller is authorized, once for each request, and
before any transaction. An error from it refuses the request, and nothing is
written. It may not change what the command addresses, because the caller was
authorized for that. `graphql.New` fails if nothing supplies a required
`@server` field.

The caller's command and those of `Also` commit together or not at all. When
any of them meets a conflict, all the handlers run again on fresh state, with
the values `Prepare` gave the first time. The commands of `Also` are the
server's own, so no `@role` or `@allow` is asked about them.

The mutation then answers a type of its own in place of `DispatchResult`:

```graphql
mutation { placeOrder(input: {…}) { status id version claimToken state { priceCents } } }
```

- **`status`** is `ok`, `unchanged` when the handlers found nothing to do, or
  `duplicate` for a repeat under an idempotency key. The last two answer the
  order as it is. `Prepare` runs for a repeat too. It may set
  `w.IdempotencyKey`, so that a create repeated without a key runs once.
- **`state`** is a read, and answers to the type's own rules. A caller who may
  run the command and not read the order gets `null` there, with an error coded
  `FIELD_HIDDEN` beside it. The write stands.
- **What `Returns` names** is told once, by the write itself. It is in no
  event, state or idempotency record, so a repeat answers `null`.

A `@plan` command takes a `Prepare` for its `@server` fields, and answers its
plan as before: no `Also`, no `Returns`. The result types are composed at the
deployment, so the emitted SDL artifact does not have them; `graphql.SDL`
does. In process, `cli.DispatchResults(ctx, cmds...)` answers the same
version and state for each command.

`@server` is a rule of the gateway. The service's private HTTP API and
in-process `Dispatch` are trusted, and take every field.

### Addressing by a natural key

A caller often knows a thing by what is written on it, not by its UUID.
`@key` names the state fields that also address it:

```
aggregate Door @table @key(site, door_number) { … }

record Badge @key(code) { … }
```

Its get, its `{x}Changed` and its commands then take the key wherever they
take the id. The server looks the id up, in the call's namespace:

```graphql
{ door(namespace: "acme", key: {site: "north", doorNumber: 7}) { id label } }
mutation { labelDoor(input: {namespace: "acme", key: {site: "north", doorNumber: 7}, label: "Exit"}) { status } }
```

```
GET  /api/badge?namespace=acme&key={"code":"b7"}        (URL-encoded)
POST /api/noteBadge   {"namespace": "acme", "key": {"code": "b7"}, "note": "lost"}
```

Over MCP it is the same `key` in the `args` of `get`, and in the `input` of
`dispatch`. The `key` beside `args` there is the idempotency key.

- Give the id, the key, or both. Both must name the same thing, or the call
  is refused. So is a call with neither, or with a part missing or blank.
- Who may see the row is decided first. A caller whose `@allow` rules do not
  reach a row gets the same refusal for its key as for a key nothing has.
  One allowed whatever the row holds gets `null` (404 over REST) for a key
  nothing has, and a command says so.
- A key finds what exists. To create something, send its `aggregateId`.
- Loom does not make the key unique. When two rows have it, the key is
  refused and the id still works; keep it unique in your command handler if
  you need that.
- A part is a string, uuid, int, bool or enum field of the state, compared
  exactly: `"007"` is not `"7"`. It cannot be `@pii`, `@secret` or have its
  own `@allow`. A row has the key once the fields are stored on it.
- An aggregate needs `@table`, and `Migrate` adds an index on the key. A
  record gets no index, so a lookup reads the records of its type in the
  namespace.
- If a command changes the key itself, retry it by `aggregateId`: the old key
  no longer finds the thing.
- `{x}Operation`, approvals, uploads and entities take ids only.

A `Policy` that reads `Args["id"]` or `Args["aggregateId"]` finds neither on
a call by key. Use the row from `Decision.Target()`, or `Decision.Narrow`.
In Go, `Client.ResolveKey` finds the id for a key and authorizes nobody.

### Declared reads

The generated queries answer what is stored. A `read` answers a type of its
own, made from a row and whatever else you read:

```
type HolderCard { name: string!  desk: string? }

type PermitCard {
  code: string!
  /// What the gate says to whoever shows it.
  greeting: string!
  /// The holder, null for a permit nobody holds yet.
  holder: HolderCard?
  /// The plan of the site, as it was drawn.
  layout: map?
}

/// A permit and who holds it, as the gate shows them.
read permitCard @of(Permit) @alias(card) @allow(kind: admin) @allow(kind: keeper) {
  /// The language of the greeting.
  locale: string!
} -> PermitCard

/// Who went through which gate, oldest first.
read recentPassages @of(Passage) @max(50) @retain(at, 30d) -> [PassageLine]
```

`@of` names the entity, record or aggregate the read starts at. `-> Out` is
about the one row the caller names, by `id` or by [`key`](#addressing-by-a-natural-key).
`-> [Out]` is a page, and an aggregate needs `@table` for one. `loom generate`
writes the types and a stub for you to fill in:

```go
func (h *PermitCardRead) PermitCard(ctx context.Context, row loom.ReadRow[loomgen.Permit], args *loomgen.PermitCardArgs) (*loomgen.PermitCard, error) {
	out := &loomgen.PermitCard{Code: row.State.Code, Greeting: greet(args.Locale), Layout: row.State.Layout}
	if row.State.HolderId == uuid.Nil {
		return out, nil // holder is null
	}
	found, err := loom.GetRecord(ctx, "Holder", row.Namespace, row.State.HolderId)
	if err != nil {
		return nil, err
	}
	if holder, ok := found.(*loomgen.Holder); ok {
		out.Holder = &loomgen.HolderCard{Name: holder.Name}
	}
	return out, nil
}
```

```graphql
{ card(namespace: "acme", key: {code: "p7"}, locale: "nl") { greeting holder { name } layout } }
```

```
GET /api/permitCard?namespace=acme&key={"code":"p7"}&locale=nl&fields=greeting,holder.name        (URL-encoded)
```

Over MCP the same read is found by `search` and run by `get`, or by `list` for
a page. The `///` texts are in the schema and in OpenAPI.

**Who may see what.** A caller passes the `@role` and `@allow` of the type the
read starts at and those of the read. Rules about the row take rows out of a
page. A field the caller may not see is unset in `row.State` and named in
`row.Hidden`; a `@secret` is never there, and on a page neither is a `@pii`
field. Loom does not check what your code reads besides, the holder above:
the read's own `@allow` is the place to say who may have it.

**Nothing there.** A read of one row answers `null` when there is no row, or
when your code returns nil. With `@missing(error)` it is the error
`NOT_FOUND`, 404 over REST. A caller whose rules depend on the row is refused
in the same words for a missing row as for a hidden one.

**Pages.** A page takes `where`, `order`, `limit` and `after` as a list does,
and each output has a `cursor`. Return one output for each row, in order.

- `anyOf` is groups of conditions. A row must pass every condition of one
  group, besides what is in `where`. `HAS` is for a list with one of the
  values in it, or text that contains one:

  ```graphql
  { recentPassages(namespace: "acme", anyOf: [
      {all: [{field: "zone", op: IN, values: ["staff", "plant"]}, {field: "tags", op: HAS, values: ["late"]}]},
      {all: [{field: "gate", op: EQ, values: ["north"]}]}
    ]) { at gate cursor } }
  ```

- `@max(50)` refuses a larger `limit` with `LIMIT_EXCEEDED`, and `max` in the
  error's extensions. Without it a limit over 500 is cut to 500.
- `@retain(at, 30d)` keeps the page to rows no older than that, oldest first,
  and it takes no `order`. It hides older rows and deletes none. A cursor from
  before the window is refused with `CURSOR_EXPIRED`, 410 over REST. The
  extensions have `restart`, the cursor to go on from, and `retainedFrom`. The
  field is `updated_at`, or a required timestamp of something `@table`.

**A field from elsewhere.** A `graphql.Join` on the output type adds a field
at the deployment, and its `Returns` may be a scalar such as `"Int"` or
`"String"`. The parent has the `namespace` and `id` of the row the output was
made of, unless the type has fields of those names.

#### The composed schema as a file

`loom graphql` writes one service's fragment. `graphql.SDL` writes what the
gateway serves: every service, the joins and `Config.Fields`. Give it to a
client generator:

```go
gateway, err := graphql.New(cfg)
sdl, err := graphql.SDL(gateway)
err = os.WriteFile("schema.graphql", sdl, 0o644)
```

It has the types, arguments and descriptions, and not who may run what:
`graphql.OpenAPI` says that. The same gateway gives the same bytes.

### REST: the gateway without GraphQL

`graphql.REST` serves the same gateway to callers that want plain HTTP:

```go
gateway, _ := graphql.New(graphql.Config{Services: services, Auth: auth, Policy: policy})
api, err := graphql.REST(gateway)
if err != nil { return err }
mux.Handle("/graphql", gateway)
mux.Handle("/api/", http.StripPrefix("/api", api))

// administration is apart, behind the operators' own authentication
private.Handle("/ops/", operatorsOnly(http.StripPrefix("/ops", cli.OperatorHandler())))
```

```
GET  /api/parcels?namespace=acme&label=box&insured_cents.gte=100&order=-label&limit=20
GET  /api/parcel/{id}?namespace=acme&fields=label,depotId
POST /api/registerParcel     {"aggregateId": "…", "namespace": "acme", "label": "box", …}
GET  /api/settings?namespace=acme
POST /api/setSetting         {"namespace": "acme", "name": "parcel_cap", "value": "5", "reason": "rush"}
GET  /api/approvals?namespace=acme
POST /api/answerApproval     {"namespace": "acme", "aggregate": "Release", "id": "…", "name": "ship", "approve": true}
```

A route is named as the schema names its query or mutation, hand-written
`Field`s included. Each request runs as one GraphQL operation in-process, so
`Auth`, `Policy`, `@role`, `@allow`, `Limits` and redaction apply exactly as
they do there. The caller is who `Auth` says; `X-Actor` is not read.

- A read's arguments are query parameters. On a list, a parameter that is not
  an argument filters by that column: `status=shipped`, or `.ne`, `.gt`,
  `.gte`, `.lt`, `.lte` and `.like` after its name.
- `fields` chooses the fields. Without it you get every plain one; nested
  objects and joins come only when asked for (`fields=items.sku`).
- The answer is `{"data": …}`. `hidden` beside it names the fields `@allow`
  kept from this caller on every row; asking for one by name is a 403. One
  hidden on some rows is null there, with a `FIELD_HIDDEN` in `errors`.
- A refusal is `{"errors": [{"message", "extensions"}]}`: 400, 401, 403, 404,
  405, 409 for a lost race, 422 for a command that rejected, 429 when throttled.
- `Idempotency-Key` works as over GraphQL.

`Config.Status` and `Config.Fork` administer the service, so they stay off
REST whoever asks. Subscriptions, `Files` and `Streams` keep their own mounts.

#### The public OpenAPI document

`graphql.OpenAPI` writes the OpenAPI 3.1 document of what `REST` serves:

```go
api, err := graphql.REST(gateway, graphql.Internal("reindexParcel"))
if err != nil { return err }
doc, err := graphql.OpenAPI(api, graphql.OpenAPIOptions{
    Title: "Parcels", Version: "2.1.0", Server: "/api", GraphQL: "/graphql",
})
```

It is written from the handler's own routes: each one served is in it, and
nothing else, the HEAD beside each GET included. `Internal` names the operations to keep to yourselves. They
answer 404 over REST and the document does not mention them; GraphQL still has
them, under the same rules. A name the gateway does not have is an error.

| Extension | On | Says |
|---|---|---|
| `x-loom-roles` | operation, stream | the caller holds one of these roles |
| `x-loom-allow` | operation, stream, field | one of these `@allow` rules holds. `when` puts it in short, as a refusal does; `caller`, `callerIn`, `own` and `where` have it whole, a related row's `on` and `where` included |
| `x-loom-also` | upload operation | the gates of the other commands it runs |
| `x-loom-settings` | document | each setting declared: service, type, default, description |
| `x-loom-streams` | document | each subscription: its URL, query, variables and events |

A field with `@allow` is marked with who it is shown to. To leave it out, write
the document for one kind of caller with `For: &graphql.Access{…}`, as `Auth`
would return it. Operations that caller could never run, and fields it is never
shown, are not in it.

The extensions are what the schema declares. A `Policy` is code, so what it adds
or lifts is not in the document. `loom openapi` is a different document: the
private routes of one service's `HTTPHandler`.

### Agents: the gateway over MCP

`mcp.New` serves the same composed schema to agents over the Model
Context Protocol:

```go
gateway, _ := graphql.New(graphql.Config{Services: services, Auth: auth, Policy: policy})
agents, _ := mcp.New(mcp.Config{Gateway: gateway, Name: "orders"})
mux.Handle("/graphql", gateway)
mux.Handle("/mcp", agents)
```

An agent gets five tools whatever the schema holds: `search` finds a
command or read by name, `describe` says what it takes and returns,
`dispatch` runs a command, `get` reads one record and `list` reads many.
Every call is one GraphQL operation run in-process through the gateway,
so `Auth`, `Policy`, `@role`, the depth limit and `@secret` redaction
apply exactly as they do over HTTP, and a hand-written `Field` is
reachable like a generated one. `Config.Unauthenticated` lets a
deployment name its OAuth resource metadata in the 401 it answers.

A client with no token has to be told how to get one. Give the server
a `SignIn` and mount it with `mcp.Mount`:

```go
err := mcp.Mount(mux, "/mcp", mcp.Config{
    Gateway: gateway,
    SignIn: &mcp.SignIn{
        Resource:             "https://api.example.com/mcp",
        AuthorizationServers: []string{"https://auth.example.com"},
    },
})
```

A request with no usable token is then answered 401 naming the sign-in
document (`/.well-known/oauth-protected-resource/mcp`, RFC 9728), which
names the authorization servers — the two reads the MCP authorization
spec has a client make. loom only points: it issues no token, and the
gateway's `Auth` hook still decides who a bearer is, including that the
token was issued for this server.

A request that reaches the MCP server over loopback must name a loopback
`Host`, or it is answered 403: a web page could otherwise reach a local
server through a name of its own (DNS rebinding). Behind a proxy on the
same machine that keeps the public `Host`, list the names it serves:

```go
graphql.Config{MCP: graphql.MCPOptions{TrustedHosts: []string{"api.example.com"}}}
```

`mcp.Config` takes the same `TrustedHosts`. A host is trusted on any port
and a `host:port` on that port alone. There are no wildcards,
`X-Forwarded-Host` is not read, and every name not listed is still refused.

The gateway also serves its MCP server itself, at `/mcp`, with the sign-in
document beside it, shaped by `graphql.Config`:

```go
graphql.Config{
    Issuers: []string{"https://auth.example.com", "https://login.example.com"},
    MCP: graphql.MCPOptions{
        Resource:    "https://api.example.com/platform/mcp",
        MetadataURL: "https://api.example.com/platform/.well-known/oauth-protected-resource/mcp",
        Operations:  []string{"placeOrder"},
    },
}
```

`Issuers` are the authorization servers whose tokens `Auth` accepts;
`Issuer` is enough for one, and comes first when both are set.
`MetadataURL` is for a proxy that gives the service only the paths under a
prefix: the 401 names that URL and the gateway answers the document at its
path. It needs `Resource`. A proxy that takes the prefix off must leave a
path under `/.well-known/oauth-protected-resource`. With `mcp.Mount`, the
same address is `SignIn.DocumentURL`.

With an issuer, a GraphQL request that `Auth` refuses is answered 401 with the
same `WWW-Authenticate` challenge, so its `resource_metadata` names the same
sign-in document. Without `Resource`, that is the document of the `/mcp` beside
the GraphQL path: `/platform/mcp` for `/platform/graphql`. The gateway must be
mounted where it receives the document's path too. With `MCPOptions.Off` there
is no document, and the challenge is a plain `Bearer`.

`Operations` (also on `mcp.Config`) gives each command or read it names a
tool of that name, beside the five. Its input is `args`, typed by the
schema, with `fields` and, for a command, `key`. It runs as `dispatch`,
`get` or `list` would run it, so the same rules decide. `tools/list` shows
it only to a caller that could run it.

A refused call, by any of the tools, says why in its text and carries the
errors as structured content, `{"errors": [{"message", "extensions"}]}`.
The `extensions` are those a GraphQL client is sent, such as `code` and
`retryAfter`; an error with none has none here.

`search` and `describe` show a caller only what it could run. Each
operation is put to the gateway's own `Policy` as a probe — a
`Decision` with `Probe` set, the operation's `@role` and `@allow`
contract, a namespace the caller has, and no arguments — so a member is
not shown a command only an owner may run, and a read-only caller is
shown no commands. A custom `Policy` that cannot tell without arguments
should allow a probe: it decides only what is listed, and the call is
decided again in full when it comes.

What an agent reads about an operation is what the schema's doc
comments say. A `///` block directly above an aggregate, record, entity,
type, enum, command or field is its doc; the gateway serves it as the
GraphQL description, `search` matches on it and `describe` shows it:

```
/// Place a new order for a customer. The total is worked out from
/// the items.
command PlaceOrder {
  /// ISO 4217 code the prices are in, for example USD.
  currency: string!
} -> OrderPlaced
```

Plain `//` comments stay notes for whoever reads the schema and are
never published: a doc reaches every caller of the gateway, so writing
one is deliberate. A schema with no `///` generates exactly what it did
before.

### What the background work is doing

`Client.Status(ctx)` answers for the whole service from the database,
whichever instance is asked:

- **The lease:** whether the service needs a leader (it does when a
  process reacts to its own events), whether one holds it, the leader's
  generation and revision, whether it is yielding to a newer deploy, and
  the answering instance's own build. A leader on an older generation
  than the instance answering is a deploy whose hand-over has not
  happened.
- **Instances:** the builds with a live instance, newest first. More
  than one line after a deploy is the old revision still running. Only
  the newest generation alive fires timers, runs batches, folds
  projections, publishes the outbox and consumes the bus, so an old
  instance kept for a traffic tag never runs a held command with old
  code, never steps a projection past events only the new build folds,
  and hands a bus event back rather than handle it. A new instance announces itself, so older
  ones stand down at once; if the newer build's instances go away, the
  older ones take the work up again within a few beats. `HereNewest`
  says which kind answered.
- **Runners:** every projection and process with its position, its
  `Lag` in log positions, and `BehindSince` — when the oldest event it
  has not handled was written. Lag says how far behind; `BehindSince`
  says for how long.
- **Claims:** the timers, batch items, loops, resources, cleanups and
  effect submissions held under a lease now, each with its `Owner`, when
  the lease ends, and whether the answering client holds it. The owner is
  that client's `WorkerID()`. `Client.Claims(ctx)` reads these alone.
- **What is waiting:** timers pending and overdue, effects running and
  failed, the outbox's depth and oldest row, dead letters, held plans.

On SQLite the answer is the same, except that the lease is the answering
client's own: another process's could not be seen.

Set `graphql.Config.Status` and the gateway serves it as
`serviceStatus`, one entry per composed service, with
`runners(onlyBehind: true)` for what needs attention. It names no
tenant, so under `DefaultPolicy` only `All` access reads it; let your
operators in from your `Policy` by its field name. Through `mcp.New` an
agent finds it with `search` and reads it with `list`.

### Serving until a signal

`loom.Serve` runs a service built on a client, so that its `main` is the
config, the client and one call:

```go
func main() {
	client, err := loom.New(config())
	if err != nil {
		log.Fatal(err)
	}
	if err := loom.Serve(context.Background(), client, handler(client), loom.ServeOptions{Addr: ":8080"}); err != nil {
		log.Fatal(err)
	}
}
```

It starts the runners, then opens the listener. SIGINT, SIGTERM or the end
of the context stops the service, in this order:

1. The listener takes no more requests.
2. The requests in progress get `DrainLimit` to finish, 30 seconds by
   default. An open subscription counts as one, and lasts to the limit.
3. At the limit the remaining connections are closed, those that a handler
   took over (WebSockets) included, the contexts of their requests end, and
   a warning is logged.
4. The runners handle and publish what was dispatched meanwhile, for which
   they have `DeliverLimit`, 30 seconds by default. That takes moments
   unless a runner is stalled. What is left then is in the log for the next
   instance, and Serve returns an error that names it.
5. The runners stop. Serve returns when none is left.

A second signal while this goes on ends the process at once, with exit
status 130 for SIGINT and 143 for SIGTERM. It is also the way out when a
tick, a reaction or a driver call does not heed the end of its context,
which Serve waits for and logs after 10 seconds. Give the orchestrator a
grace period longer than `DrainLimit`, with room for the last two steps:
Kubernetes kills after 30 seconds unless told otherwise.

Serve closes the client before it returns, whatever the outcome, but not a
pool given as `Config.DB`. It returns nil after a stop that was asked for,
and otherwise the error: a port that is taken, a listener that failed,
runners that did not start, a change not delivered. It logs `listening`,
`draining`, a forced close if there is one, and `stopped`, to `Logger` or else the
client's. `Listener` replaces `Addr`, `OnListen` is called once requests
are being served, `Poll` is the runners' poll, and `IgnoreSignals` leaves
the signals to the caller. A request's header, the whole of a request and
an idle connection time out after 10 seconds, 5 minutes and 2 minutes
(`ReadHeaderTimeout`, `ReadTimeout`, `IdleTimeout`). Raise `ReadTimeout`
for uploads that take longer. Answers have no time limit.

### Shutting down

A service that `loom.Serve` runs needs none of this.

Cancelling the context given to `Start` stops the background work, but
does not wait for it. `Client.Close` does both:

```go
stop, cancel := context.WithTimeout(context.Background(), 20*time.Second)
defer cancel()
if err := client.Close(stop); err != nil {
	log.Printf("shutdown: %v", err)
}
```

Close waits for the tick, reaction, look or driver call under way, whose
context is cancelled. Then it hands back what the client still had
claimed, so that another instance takes it up at once, and closes the
SQLite database that `New` opened. A pool given as `Config.DB` stays
open: close it yourself, after the client. If the time runs out while
work is still running, Close returns the context's error and leaves the
claims and the database alone; call it again to go on waiting. End the
requests that the application serves with the client first, and do not
call Close from a tick, a reaction or a handler. A closed client cannot
be started again (`ErrClosed`).

## Audit: a signed export of the log

The log is the record of what a service did. `Client.ExportEvents`
writes it out for someone who must check it without the service:

```go
summary, err := cli.ExportEvents(ctx, file, loom.ExportOptions{
    Namespace: "acme",                        // or every namespace
    Signer:    loom.Ed25519Signer("audit-2026", key),
})
```

The export is lines of JSON: a header, one line an event in log order,
and a footer. Each event line carries a hash chained from the line
before, and the footer — the count and the last chain — is signed. So
`loom.VerifyExport`, or from a shell

```
loom verify-export --key audit.pub export.jsonl
verified: 1204 events of orders (namespace acme), ending at 88213, exported 2026-11-15T05:00:00Z, signed by audit-2026
```

fails on an event that was changed, dropped, added or moved, naming the
first one that does not check, and on a file cut short or signed by
another key. `Signer` is an interface: a product signs with the key its
identity service issued it. Events are exported as stored: a `@pii`
field that is sealed in the log leaves sealed, and one that
[rests there in plain text](docs/notes/shredded-streams.md#what-a-shred-does-not-reach)
leaves in plain text.

## Settings

A value the service's behaviour reads and a person may change while it
runs — a cap, a switch, a choice — is declared in the schema:

```
/// How many builds run at once.
setting build_cap: int @default(2)

setting tier: Tier @default(gold)   // an enum
setting paused: bool                // no default: the type's zero
```

Types are `string`, `int`, `bool`, `float` and enums. `loom generate`
writes a typed reader for each (`loomgen.SettingBuildCap(ctx, cli,
namespace)`), and the client reads and changes them:

```go
cap, _ := loomgen.SettingBuildCap(ctx, cli, "acme")           // 2
err := cli.SetSetting(ctx, "acme", "build_cap", 4, "two more runners arrived")
err = cli.SetSetting(ctx, loom.EveryNamespace, "build_cap", 3, "the new default for all")
err = cli.ResetSetting(ctx, "acme", "build_cap", "back with everyone else")
```

- **A change says why.** An empty reason is `loom.ErrNoReason`, and
  nothing changes.
- **A change is kept.** `Client.SettingHistory` lists who made each
  (the context's `Metadata.Actor`), when, why, and the value before and
  after.
- **A namespace reads its own value**, else the one set for every
  namespace (`"*"`), else the default; `Client.SettingValue` says which.
- **A value of the wrong type is refused**, as is a setting the schema
  does not declare.
- **A change is an event**, `loom.SettingChanged`, on the setting's own
  stream in the log: its value before and after, and the reason. The value,
  the history and the event commit together, and wake watchers.

To change only what you have read, pass the revision you read it at to
`SetSettingRevision` or `ResetSettingRevision`. They return the new one, and
`SettingValue` and `SettingHistory` show it:

```go
v, err := cli.SettingValue(ctx, "acme", "build_cap")
rev, err := cli.SetSettingRevision(ctx, "acme", "build_cap", 4, "two more runners arrived",
	loom.ExpectRevision(v.Revision))
if errors.Is(err, loom.ErrSettingConflict) { /* someone changed it: read it again */ }
```

`loom.ExpectRevision(loom.NoSettingHistory)` asks that the setting was never
changed in that namespace, so of two first writes one commits. A conflict
writes nothing and is not retried. A reset and an import are changes too:
after either, an earlier revision and `NoSettingHistory` both conflict. A
revision belongs to one namespace: to change the value set for every
namespace, read it at `loom.EveryNamespace`. Later revisions are higher, but
do not count on the next number. A repeat under an idempotency key returns
`NoSettingHistory`, so read the setting before you change it again.

To change a setting with other commands, or not at all, dispatch the
change beside them. If any command rejects, nothing is written and no
watcher is woken:

```go
err := cli.Dispatch(ctx,
	&loom.SettingUpdate{Namespace: "acme", Name: "build_cap", Value: 4, Reason: "two more runners arrived"},
	&loomgen.AddRunners{ /* … */ })
```

`loom.SettingReset` is the reset. `SetSetting` and `ResetSetting` are a
`Dispatch` of one of them, so do not call them inside a handler. A batch
(`EnqueueBatch`, `AsBatch`) takes both too, but runs each item on its own:
only `Dispatch` is all or nothing. Over REST they are
`POST /commands/loom:set_setting` and `/commands/loom:reset_setting`, which
answer with the `revision`. Each command takes an `ExpectedRevision`
(`expected_revision` in JSON); over REST a conflict is a 409. To follow one
setting:

```go
changes, err := cli.WatchChanges(ctx, loom.ChangeFilter{
	Types:        []string{loom.SettingChangedEvent},
	AggregateIDs: []uuid.UUID{loom.SettingID("build_cap")},
})
```

To bring in values from the system that kept them before, seed them from
your own import code, oldest first:

```go
ctx = loom.WithMeta(ctx, loom.Metadata{Actor: "import:mesh-api"}) // who runs the import
applied, err := cli.SeedSetting(ctx, loom.SettingSeed{
	Namespace: "acme", Name: "build_cap", Value: 4,
	At: changedAt, Actor: "user:ann", Reason: "two more runners arrived", // as it was made
})
```

The history keeps the original time, actor and reason as `At`, `Actor` and
`Reason`, and the import's own as `ImportedAt` and `ImportedBy`. A seed never
replaces a newer value: once the setting was changed or reset through Loom
in that namespace, or has an import as late as this one, nothing is written
and `applied` is false. So the import can be run again, but a value missed
before the first change cannot be added after it. `SeedSetting` is
privileged: only Go code holding the client can call it. It has no command,
so REST, the gateway, MCP, batches and timers do not offer it.

Through the gateway, a service that declares a setting gets `settings`
and `settingHistory` to read and `setSetting` and `resetSetting` to
change, under the gateway's own rules, with the caller as the actor —
and so through the MCP tools too. The reads give `revision`, the changes
take `expectedRevision`, and a conflict has the code `SETTING_CONFLICT`.

## The console

Every service carries its ops UI: open `/console` on any mounted service
(tabs deep-link: `/console#design`).
**Overview** (outbox, dead letters, effects, batches, event volumes),
**Design** (the drawn topology — command → event → reaction → command,
cross-service consumes dashed, uploads and projections in place, hover a
node to trace its edges — plus the schema tables: aggregates, reactions
with dispatch contracts and effects, projections, uploads), **Data**
(browse read models and records with filters, fetch any row or aggregate
by id), **Events** (log browser: filter by type/aggregate/correlation,
inspect payloads), **Resources** (held attempts, their next action and
deadline, read only), **Issues** (runner lag against the log head, a stalled
projection's failing event and error with skip, in-doubt
effects with resolve, dead letters with redrive and dismiss, the
dismissed ones, waiting reactions with their
reason, overdue timers). One
embedded self-contained page over the JSON endpoints — no build step, no
external assets (the topology layout is ~80 lines of hand-rolled layered
SVG), auth is whatever wraps the mount.

Filters are `field=value` with `.gte .lte .gt .lt .ne .like` suffixes,
compiled to parameterized jsonb SQL; `order` and `limit` shape a page,
and `after_id` with `after_value` (or `after_null=1`) reads the page
past a row. `/events` pages newest first: `before_seq` with the last
`global_seq` of a page reads the next one (`LogQuery.BeforeSeq` in Go).
Repeat `type` on `/events` and `/events/stream` to read events of any of
those types (`LogQuery.Types` in Go).
These per-service surfaces are ops-private by design — keep them off the
public edge (the gateway carries the public authorization model).

Streaming is SSE (browser-native, proxy/Workers friendly; deliberately not
gRPC — see DESIGN.md):

```
GET /events/stream?type=OrderPlaced&after_seq=0    live log tail, resumable
GET /entities/OrderSummary/{id}/stream             read-model watch
GET /aggregates/Order/{id}/stream                  state watch
```

The SSE id is the global sequence, so EventSource's automatic
Last-Event-ID reconnect resumes exactly where it left off. Instances wake
each other through pg LISTEN/NOTIFY.

### Workload advice

Open `/console#perf` or query the same running instance from the CLI.

```sh
loom perf --url http://localhost:8080/perf --window 5m
loom perf --url http://localhost:8080/perf --window 1h --json
```

`GET /perf?window=15m` reports up to one hour of client-local history in
10-second recorder slots. Each slot contributes once, by its start time.
Restarts clear history. Poll the same instance for a continuous series.
The endpoint reads runner status and returns advice without changing schema,
snapshots, cache entries or checkpoints.

- **Aggregate workload.** The top-level `buckets[].workload` groups all
  aggregate types. `aggregates[]` gives selected-window totals by registered
  type. `loads` and `load_ms_total` measure successful public `Client.Load`
  calls, including cache hits and empty streams. `replays`, `events_folded`
  and `replay_ms_total` cover successful nonempty aggregate replay loops,
  including command and transactional loads. They measure decryption, decoding
  and folding of the actual tail after any snapshot. Row fetch, archive reads
  and snapshot decoding precede this timer. Load and replay times overlap.
  A missing workload bucket predates recording. A zero sample count gives
  an unknown mean. No stream IDs, namespaces, payloads or errors are labels.
- **Snapshot interval.** At least five replays averaging at least 50 events
  and 10 ms qualify. The suggested interval is the number of events estimated
  to replay in 5 ms, rounded down with a minimum of one. For example, five
  replays totaling 500 events and 100 ms suggest `@snapshot(25)`. Configured
  aggregate read caches and existing intervals already within target suppress
  the suggestion. This heuristic assumes similar future event costs. It does
  not measure snapshot write cost or distinguish skew between streams.
- **Cache activity.** The caches table shows lifetime hits, misses, evictions
  and retained bytes for the aggregate, archive memory and archive disk caches.
  Hit rate is hits divided by hits plus misses, unknown before the first
  lookup. Evictions can include expiration, replacement and explicit clears.
- **Runner catch-up.** For each checkpointed runner, `catchup` uses the last
  observation in each sampled slot. Net positions per second equal checkpoint
  advance minus log-head advance, divided by elapsed seconds. A gap over 30
  seconds or a backwards position starts a new series. At least three samples
  spanning 20 seconds, a fresh observation and a positive net rate are required.
  For example, a gap of 80 positions closing at 4 positions/s gives 20 seconds.
  Stalled runners, bus consumers and unavailable estimates show unknown
  (`seconds: null`). Confidence is limited at three samples and moderate at
  six. These labels describe sample coverage. Sequence gaps and changing
  traffic limit how well a past rate predicts the next minute.

## Observability

Loom instruments with the OpenTelemetry **API only**: no exporters, no
config knobs, everything a no-op until the deployment installs SDK
providers (`otel.SetTracerProvider` / `otel.SetMeterProvider`) — then it
all lights up.

Spans cover every execution seam: `loom.dispatch` (the unit of work, with
command names and correlation/causation ids), `loom.publish` (relay →
bus), `loom.consume` (bus → process, dedup included), projection and
process steps (only when there's work — idle polls are not traces),
`loom.timer.fire`, `loom.schedule.tick` (each tick of a schedule or
`Client.Every`), `loom.loop.look`, `loom.effect` (outcome: executed /
replayed / failed / in-doubt), batch items. A background-work hook's `ctx`
carries the span of the work it is told about. Trace context rides the envelope (W3C
`traceparent` in a `trace` field), so a consumer's reaction **joins the
trace of the dispatch that published the event** — one trace from the
originating command through the bus to every downstream effect, across
services. Correlation ids ride every span as attributes, joining the
domain's own causality to trace ids.

Metrics mirror the `/stats` and `/runners` numbers: counters
(`loom.dispatch.count`, `.conflicts`, `loom.events.appended`,
`loom.outbox.published`, `loom.dead_letters.parked`,
`loom.consume.dedup_hits`, `loom.timers.fired`, `loom.batch.items`,
`loom.effects.calls`), histograms (`loom.dispatch.duration`,
`loom.runner.step.duration`), and DB-observed gauges on the SDK's
collection cycle (`loom.outbox.depth`, `.oldest_age`,
`loom.dead_letters.depth`, `loom.timers.pending`, `loom.effects.running`,
`.failed`, and `loom.runner.lag` per runner — the stuck-runner alarm as a
metric).

Logs go through whatever `slog` handler you put in `Config.Logger`. On
Google Cloud, wire `loom.CloudLogHandler` — a plain JSON handler writes
`level`, which Cloud Logging ignores, so every line lands at DEFAULT
severity and `severity>=ERROR` never finds `runner step failed`:

```go
slog.SetDefault(slog.New(loom.CloudLogHandler(os.Stdout)))
```

It renames `level` → `severity` (DEBUG/INFO/WARNING/ERROR — slog's WARN
is Cloud Logging's WARNING) and `msg` → `message`, and promotes the
context's OTel trace onto the entry (`logging.googleapis.com/trace`,
`/spanId`, `/trace_sampled`), so a log line links to the span that wrote
it — `projects/<id>/traces/...` when `GOOGLE_CLOUD_PROJECT` is set, the
bare trace id otherwise. `CloudLogHandlerOptions(w, opts)` takes the JSON
handler's options (a minimum level, `AddSource`); your own `ReplaceAttr`
runs after the mapping. Adopting it is the consumer's call — loom's
default is still `slog.Default()`.

## Storage (schema v2)

Postgres via pgx, hand-written SQL, no ORM, is the default store. Events
carry a global sequence (the backbone for catch-up readers),
correlation/causation ids, and a schema version. Optimistic concurrency is
a typed `ConflictError` with automatic dispatch retry. A dispatch PostgreSQL
aborts to break a deadlock (`40P01`) is retried whole within the same budget
(`Config.ConflictRetries`); a commit whose outcome is unknown is not.
Published events go through a transactional outbox (advisory-lock relay,
SKIP LOCKED, ordering keys) to a pluggable `Bus`: in-memory for tests and
single binaries, Google Cloud Pub/Sub for production:

```go
bus, _ := pubsub.New(ctx, pubsub.Config{ProjectID: "my-project"})
cli, _ := loom.New(loom.Config{DB: db, Bus: bus, Registry: reg})
```

One shared topic, a durable subscription per consumer group, ordering keys
per aggregate, nack-for-redelivery (loom's dedup and parking absorb
at-least-once). Runs against the Pub/Sub emulator with ordering disabled —
the emulator's ordered backlog is broken.

If a codec of your own reads another system's messages, fill in `Service` and `GlobalSeq` of the `Envelope`: **together they
name the event**, and one with a name that a process has handled counts as delivered again. If every message has the
number 0, a process handles only the first one of each service. Without data an event is parked as a dead
letter, since it cannot be decoded, and a redrive leaves it there. (A JSON `null` is data, and is read as an empty event. So is
the missing data in a letter that `v0.223.0` parked: dismiss that one.) Any other field may be missing, and the reaction gets it empty. Without
`SchemaVersion` it counts as version 1, and its data is upcast from there.

An event that waits for a `@retry`, or lies in the dead letters after its reaction failed, is stored with its data as upcast and the version of that, so no upcast runs on
it twice. A known limit: `v0.223.0` stored the old version beside such data, for events of the service's own too, and nothing tells those rows
apart. What it left there is upcast once more when it is retried or redriven. That matters only to an upcast that changes its own result.

The dead letter of an event that cannot be decoded has all that its envelope said but for `Trace`, so a redrive decodes it as it came. The trace
is not kept, as in `v0.223.0`: the redrive starts a trace of its own, or is part of that of the request that asks for it, and does not join that of the event's sender. What else the letter
cannot hold is named in its field `unkept`, and **a redrive of it is refused with that reason**: an `AggregateID` that is no UUID, an `At` that is no
time, data that is not JSON, or on PostgreSQL a text with a zero byte (`\u0000`). Send such an event again with a number of its own, and dismiss the letter.
`unkept` names what is missing, the Go type of the data and PostgreSQL's error code, and never the text of an error, which can quote a value.

A letter without data has `data: null` and `no_data: true`. This release goes by the second. After a rollback `v0.223.0` knows only the first, and reads
an empty event, or gives an upcast the `null`, as with the letters that it writes itself.

**Projections need more of an event than processes do**, and their inbox parks nothing. A known limit, as in `v0.223.0`:

- An event without `Service`, or from another service than the schema declares, is acknowledged and not folded, without a word in the log.
- One that lacks `GlobalSeq`, `AggregateID`, `AggregateType`, `Version` or `At`, or that cannot be decoded, is answered with an error. The bus delivers it
  again and again, until it is mended or dropped there. With ordering keys it can hold up those behind it.

`Config.SQLitePath` runs the same Storage interface against a single
SQLite file instead — no server, no pool, pure Go (modernc.org/sqlite, no
cgo), the deployment for a service that is one process:

```go
cli, _ := loom.New(loom.Config{SQLitePath: "./loom.db", Registry: reg})
```

Exactly one of `Config.DB` and `Config.SQLitePath` is required. Every
connection opens with `journal_mode=WAL` and `synchronous=FULL`, so a
crash or restart on the same file leaves the log, the outbox and the
schedules it was mid-processing intact. The handful of call sites whose
SQL has no SQLite equivalent (claiming a due timer or schedule, the
migration lock) branch on the backend instead of sharing one statement;
most runtime SQL is written in Postgres form and rewritten for SQLite
underneath — an advisory lock becomes the literal that a
try-lock reports when it always succeeds (nothing else in the one
process can hold it), and `FOR UPDATE`/`SKIP LOCKED` are dropped for the
same reason. There is no cross-instance LISTEN/NOTIFY on this path —
a single process has no other instance to tell.

Document-backed entity/record list queries choose SQLite expressions
explicitly for timestamp cursors, JSON field selection, and case-insensitive
LIKE filters. SQLite folds Unicode without a locale; PostgreSQL ILIKE follows
the database locale. Both retain SQL `%`/`_` wildcards and backslash escapes.
Selected JSON is constructed only after the page has been limited.

SQLite typed tables and series have engine-specific migration paths. See the
[migration guide](docs/notes/migrations.md) and the
[SQLite query compatibility notes](docs/notes/sqlite-query-compatibility.md).

## Status

**Breaking operator imports:** reusable commands now live under `cli/`, not
in top-level `*cli` packages. See the [AI migration guide](docs/notes/cli-import-migration.md)
and [package layout](docs/notes/package-layout.md). The `cmd/loom` tool path is unchanged.

Fresh rebuild (design of record: the es-v2 tracking issue). Working today:
the runtime core, the toolchain, and a two-service example under
`internal/e2e` whose cross-service loop (order → invoice → payment → ship,
correlation intact across the bus, dedup, rebuild) runs as the E2E suite.
The M1 extraction/topology tooling lives at tag `m1-extraction` and returns
as the legacy migration on-ramp.

See [DESIGN.md](DESIGN.md) for the SDL grammar and runtime semantics,
[TODO.md](TODO.md) for what comes next, [CHANGELOG.md](CHANGELOG.md) for
what changed in each release, and
[go-apis/loom-example](https://github.com/go-apis/loom-example) for the
example as a standalone repo.
