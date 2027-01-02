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
`loom.GetEntity` — so handler structs hold only genuine external
dependencies, and there's no client to plumb into the registry. Reads are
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
domain), the gateway serves real GraphQL enum types (invalid inputs die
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
    <name>_ledger_gen.go  # one per ledger: payouts_ledger_gen.go, …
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
(`PaymentTerms` → `payment_terms_gen.go`). It holds the aggregate's commands,
the events only it emits, its state and fold, its `Handlers` interface, and
its binding method on `Impl`. It registers itself with `NewRegistry`.
Each policy, process and `@fold` projection has its own file the same way
(`shipOnPayment` → `ship_on_payment_process_gen.go`): its `Reactions` or
`Folds` interface, its binding method and its definition. A projection
loom folds itself and a schedule each have a file with their definition
alone. A [ledger](#ledgers-money-credits-and-stock) has a file with its account types, commands and
events, and needs no implementation. Enums, types, shared events, `@table` entities and series are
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

A rollback is checked the other way, by the number of a build's release,
which the store keeps for each event type (its floor). `Start` refuses a
build with too low a number with a `*loom.FloorError`:

- **Each build that writes events or posts to a ledger states a number**,
  `Config.Release`, else `LOOM_RELEASE`. It belongs to the code: the same
  every time one build is deployed and larger for every later build (a
  build number, a commit count). Not the generation, which a rollback's
  deploy raises.
- **If every build has a number:** For a ledger, `Start` refuses every build
  with a lower number than the build that posted to that ledger first,
  whichever of its four events that was. A later build that takes the first
  settlement, failure or return does not raise that number. For every other
  event type, `Start` refuses every build with a lower number than the build
  that wrote that type first. Of all these numbers of the service the highest
  counts.
- **If a build without a number has ever written or posted, `Start` gives
  no such guarantee, in either direction.** So state a number before the
  first event or transfer, and run `Migrate` before each deployment: it
  refuses a build that does not declare an event type of the log.

`Client.EventFloors` lists the numbers. See
[ADR 0013](docs/adr/0013-an-event-type-has-a-release-floor.md#the-rule).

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
events, state folds), `record` (state-of-record: one value that somebody
sets, such as payment terms or an address — handlers mutate state directly;
emitted events are announcements into the log, never a rebuild source), and
`series` (append-only time-series observations — see below). Money, credits
and stock are none of these: declare a
[ledger](#ledgers-money-credits-and-stock).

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

## Ledgers: money, credits and stock

```
ledger Payouts {
  unit currency { scale: 2 }

  account org(id: uuid)
  account payee(id: uuid) { min: 0 }
  account fees

  transfer Pay { from org, to payee  timeout: 7d  fields { payment_id: uuid! } }
  transfer Fee { from org, to fees  instant }

  total earnings on payee by year("America/New_York") { pending Pay }
}
```

A `ledger` declares accounts and the transfers between them
([ADR 0023](docs/adr/0023-a-transfer-is-a-stream-and-balances-are-written-with-it.md)). The [guide](docs/notes/ledgers.md) says when to use one and not a `record` or an
aggregate, how to bring in balances that you keep today, what to do with an overdrawn account or a transfer that waits, and what a ledger does not do.

- `unit credit` is one fixed unit. With `unit currency` each transfer gives its own, such as `USD`. `scale`
  is the number of decimals, 0 to 8 and 0 if unset. An amount is a whole number of the smallest part: 1250 at scale 2 is 12.50.
- An account with `(id: uuid)` is one account for each id. Without it, a namespace has one. `min` is the balance
  that no new transfer may take the account below.
- A transfer waits as pending until it settles or fails. `timeout` makes it fail after that time, with the reason `timed_out`
  (`loom.ReasonTimedOut`), and `instant` settles it at once. Never give a `timeout` to a payout that a bank may still make: the money
  would be free to spend again. `fields` are what else its command and events carry. They are permanent, so
  `@pii` and `@secret` are refused there. A field is a `uuid`, `string`, `int`, `bool`, `timestamp` or a declared enum, or a list
  of one of these: two calls can then be told apart without doubt. `any`, `map`, `file`, `bytes`, `float`, objects and your own types are
  refused. Keep such data in the product, and name it here by its id.

`loom generate` writes `loomgen/payouts_ledger_gen.go`: the account types `PayoutsOrg(id)`, `PayoutsPayee(id)` and
`PayoutsFees{}`; the commands `PostPay`, `PostFee`, `SettlePayouts`, `FailPayouts` and `ReturnPayouts`; and the events
`PayoutsPending`, `PayoutsSettled`, `PayoutsFailed` and `PayoutsReturned`. A policy dispatches the
commands, and reactors and projections subscribe to the events, like any others. No aggregate or record may emit them.

Posting a transfer writes its event, an entry for each account and both balances in the transaction of the dispatch. So
several transfers in one dispatch are all posted or none, and a refused transfer of a policy also takes back the event that it answers.

- **The same `TransferID` again does nothing.** With other content it is a `*loom.TransferMismatchError`. A date that you leave out
  is filled in, and is then not part of the comparison: leave it out in the repeat as well. A date in another zone is the same date.
  A `nil` list and an empty one are not the same content, nor are `nil` and a zero in a field with `?`.
  A build that lacks a field which is set in a stored transfer does not run it: redrive the timer, run the plan or send the batch item again
  in a build that has the field.
- **A field that the caller did not set is null in the events.** In a field without `?`, Go has one value for not set and for `0`, `false` or empty
  text, so these are null too, also with `!`: check for `nil` before you read one. Declare `int?` where a zero says something.
- **Later steps report what has happened outside.** `SettlePayouts` and `FailPayouts` end a pending transfer, and `ReturnPayouts` gives back a
  settled one, all of it or in parts, each with its own `ReturnID`. Any other order is a `*loom.TransferStateError`, which says where the
  transfer is, and for a return how much is left. An instant transfer has settled already, so it can only come back.
- **The same step again does nothing**, also after later steps. If its date, reason or amount is another, it is a
  `*loom.TransferMismatchError` with the `Step`. A step whose date you left out is repeated without a date.
- **`At` is when it happened, and may lie in the past**, also before the step that came earlier. The event keeps it as `at`, and `counts_from` is that
  date, or the `counts_from` of the step before if that is later. The event's own time is when Loom recorded it.
- **A `timeout` runs from when Loom recorded the transfer**, not from its `At`. It is a timer, stored with the transfer, so it outlives a restart, and it
  is looked at with each poll of a started client. Whatever ends the transfer first wins, also after the time is up: a timeout then does nothing. A settle that comes after the
  timeout is a `*loom.TransferStateError`. If a policy refuses the failure, the transfer stays pending and the timer becomes a dead letter. Timers with commands of the
  same transfer fire in the order in which they are due, the timeout too, with the [limits](#timers) that this order has for an aggregate. One that the ledger refuses is a dead letter with the code of the refusal (`Failure.Code`). A changed `timeout` is for new transfers:
  those that wait keep the one that the build that posted them declared, or none.
- **Without a `timeout` a transfer waits for ever.** `Client.PendingTransfers(ctx, olderThan, after, limit)` lists those of all ledgers that were recorded that long ago or
  before, page by page: pass the `GlobalSeq` of the last one as `after`. The gauge `loom.ledger.pending` counts all that are pending by ledger and transfer. Watch both.
- **`Replaces`** names the transfer that a new one is posted in place of: one of the same ledger and namespace that failed or came back in full. The
  step that ends the old one and the new transfer can go in one dispatch, in this order.
- **A transfer has one live replacement.** While a replacement is pending, or has settled and not come back in full, another transfer that `Replaces` the same one is a `*loom.TransferReplacedError`, which names both, whoever posts
  it and at whatever moment. Once the first replacement failed or came back in full, a new one is taken. So a failed payment cannot be split into two that replace it. The first replacement again does nothing, as any transfer.
- **No minimum refuses a step**, so an account may end below its `min`. `Client.OverdrawnAccounts(ctx, after, limit)` lists the accounts that have less available than
  the minimum that the store keeps, page by page, until they have it again.
- **`Client.Balance(ctx, namespace, loomgen.PayoutsOrg(id), "USD")`** gives what is `Available`, the `Balance`, and what is pending in and out, as whole
  numbers of the smallest part. A ledger with one unit takes `""`.
- **`Client.BalanceAt`** gives them at a date. It counts the steps whose `counts_from` is that date or before, so a step that is recorded late changes the
  answer for the dates after it happened. `RecordedBy`, a position in the log such as `Client.Head` gave, leaves out what was recorded after it: the answer is
  what was known then. It adds up the steps of the account each time.
- **`Client.Statement`** pages through the steps of an account in the order in which they were recorded, in one unit or in all. Each has the date as reported,
  the date from which it counts and the date of recording. Pass the `GlobalSeq` of the last entry as `After`: a step that arrives between two pages comes at the
  end, whatever its date is.
- **`loom.Balance(ctx, …)` and `loom.Transfer(ctx, "Payouts", namespace, id)`** do the same in a handler or a policy, in the transaction that is under way, so they see what it has
  posted. A policy's commands run after those of the caller, so a later command in the same dispatch does not see them yet. They take no lock: what an account must never go
  below is a `min`, which the transfer itself checks. `Client.Transfer` is the same from outside.
- **`*loom.InsufficientError`** has the account, what was available and what was asked. What is still pending on its way in does not count as available.
- **`*loom.LedgerRangeError`**: a new transfer takes no balance further than 2^62-1 from zero, half of what 64 bits hold. All
  that came into an account, or went out of it, has to fit 64 bits too, less what failed or came back: 92 billion for each unit at 8 decimals. So a
  transfer that fails or comes back always has room.
- **`DeleteStream` does not delete a transfer.** It refuses its id with `loom.ErrTransferStays`. A Loom from before ledgers does not know them, and would delete the stream. A transfer is not archived, forked or captured either, and has no snapshots: what works on aggregates
  says that the name is a ledger ([the whole list](docs/adr/0023-a-transfer-is-a-stream-and-balances-are-written-with-it.md#the-rest-of-loom)).
- **`Reset` empties a ledger as a whole**, and keeps what it declares. On PostgreSQL it needs a moment in which nobody writes, and may give up with
  `loom.ErrResetBusy` and nothing changed ([how long it waits](CHANGELOG.md#how-long-a-reset-waits-on-postgresql)).
- **A policy may go from a record to a ledger, or from a ledger to a record.** If both directions are busy on the same record at once, PostgreSQL may end one unit of work with a deadlock (`40P01`), as it may
  without a ledger. Nothing of it is kept, and Loom does not repeat it: ask again with the same `TransferID`.
- **The store keeps the declaration.** `Migrate` writes the unit, the scale and the minimums, and every build obeys what is stored,
  also one from before a new `min`. Until `Migrate` has run, a transfer is refused. If builds state a `Config.Release`, the `Migrate` of an
  older one leaves the minimums of a newer one alone. Without releases, the last `Migrate` decides, and logs a warning
  if it lowers a minimum. Once a transfer is posted, `Migrate` and `Start` refuse another unit or scale.

### Serving a ledger

`cli.HTTPHandler()`, the gateway and its MCP server serve every ledger. Who may is in the schema:

```
account payee(id: uuid) @allow(kind: staff) @allow(id: caller.payee)
transfer Pay @role(clerk, finance) { from org, to payee }
settle @role(clerk, finance)
```

- **On an account, `@role` and `@allow` say who may read it**: its balance, its statement and its totals. A rule may compare `id`, so that a caller reads
  their own. Without either, whoever has the namespace may. A transfer is shown to who may read both of its accounts. For any other caller it is not there.
  Which one it `replaces` is left out unless the caller may read both accounts of that one too.
- **The commands are closed to callers from outside unless the schema opens them**, with `@role` or `@allow` on the transfer, or on `settle`, `fail` and `return`. A closed
  one is an unknown command, for everybody. A rule on a transfer may compare its accounts, by their names in the command: `@allow(customer: caller.customer)`.
  Policies, processes and `Client.Dispatch` in the service are not asked.
- **A caller who may not read an account learns nothing of it**, not even from an error. If a command is refused, they get `TRANSFER_REFUSED` or `TRANSFER_NOT_FOUND`,
  whatever the reason was. That holds too where a policy posts the transfer for another command. Whoever may read the accounts gets the reason, and whoever may read one
  of the two gets the reason of that one, in the same words whatever the other one has. An id that
  a transfer has which they may not read is answered as a free one is, and `replaces` takes only a transfer that they may read. If that one has a live replacement which they may not read, the answer is the one for a taken id. The id of a transfer that a
  policy named, and not the caller, is in no `TRANSFER_NOT_FOUND`, and a plan (`@plan`) has zeros for that of one that they may not read.
- **An amount is a string of digits, both ways**: `"9007199254740993"`. JSON readers round such a number, so one that is sent as a number is refused, as are `"10.9"` and
  `"1e3"`. In GraphQL the type is `LedgerAmount`. It is always in the smallest part of the unit, also in the text of an error.
- **The lists for an operator have a `scale` in each line**, as has a balance over REST: with `"2"`, `"1234"` is 12.34. It is the one that the store keeps, so it is right for a ledger that the build does not declare. If the store has
  none, it is `"smallest parts"`, and the console shows these words after the digits.

| Code | HTTP | Error of the Go API |
| --- | --- | --- |
| `INSUFFICIENT` | 422 | `*loom.InsufficientError` |
| `LEDGER_RANGE` | 422 | `*loom.LedgerRangeError` |
| `TRANSFER_STATE` | 409 | `*loom.TransferStateError` |
| `TRANSFER_MISMATCH` | 409 | `*loom.TransferMismatchError` |
| `TRANSFER_REPLACED` | 409 | `*loom.TransferReplacedError` |
| `ACCOUNT_HELD` | 409 | `*loom.AccountHeldError`: [a rebuild](#proving-the-balances) has not put its balance right yet |
| `TOTAL_NOT_FILLED` | 409 | `*loom.TotalNotFilledError` |
| `TRANSFER_NOT_FOUND` | 404 | no transfer with this id that the caller may read |
| `TRANSFER_REFUSED` | 422 | refused, for a reason that this caller may not read |

REST has the code as `code` and what the error says as `details`. GraphQL has both in `extensions`, and `/batches/{id}/failures` with each item. If `POST /batches` itself refuses one, its answer has them too, and the number of the `item`, from 0. MCP has only text, which starts with the code.

**Mount `cli.HTTPHandler()` behind `graphql.Protect` if anybody but an operator reaches it.** The rules above then hold there. What goes by no account, such as `/events`, `/dead_letters`,
`/batches` and `/ledgers/pending`, is then only for a caller who may read every account in all namespaces: a role in one namespace takes the place of the role for `*` there. If the store has an account that this build does not declare, as while a new version is
rolled out, its rule is not known, and only an operator without roles (`Access.All` with no `Roles`) gets them until every build declares it. That holds too for a build
that declares no ledger, as after a rollback: it serves the lists of balances, pending and overdrawn once its store has a ledger, and nothing about one account. Without `Protect` the mount is open, as for everything else in a service. The commands that the
schema does not open are closed there as well.

**What writes there without going by an account**, such as a redrive, a dismissal or `/reset`, is for the same callers. If it is refused with 403, nothing was done, also if another build has added a ledger or an account while the request ran. Who may read that one too gets 409,
and asks again. On SQLite `/effects/resolve` can get this 409 also because another service makes the first ledger of the store at that moment: nothing was done, and the same request works when it is sent again.
[The changelog](CHANGELOG.md#a-write-that-is-refused-has-done-nothing) has the writes that cannot look for one in the transaction that they commit.

A surface of your own asks `Client.LedgerGateway`, which applies the same rules, and answers its errors with `loom.LedgerOutside`.

### Yearly totals

`total earnings on payee by year("America/New_York") { pending Pay }` keeps what came into each `payee` in a calendar year, for example for a tax form.
After the zone come the step that counts, `pending` or `settled`, and the transfers. They have to pay into that kind of account, and what it pays out is not in the total.

- **The year is that of the counted step's `counts_from`, in the zone.** The zone is a name of the IANA list. Loom carries the zones itself, so a
  machine without zone data, or with older data, gives the same year. It is the year on the calendar there at that moment.
- **What fails or comes back is taken off in the year in which the transfer was counted**, whenever that happens. One that fails before it was
  counted takes nothing off. No total falls below zero.
- **`Client.Total(ctx, loom.TotalQuery{Namespace, Account, Total, Unit, Year})`** gives what was `Counted`, what was `TakenOff` and the `Net` of the two.
  In a handler or a policy, `loom.Total` does the same in the transaction that is under way, so it sees what that has posted.
- **`Client.Totals`** pages through the accounts that have the total in a year: all, those whose net is `Least` or more, or those in `Accounts`. A list that is empty and
  not `nil` finds none. Pass the last line as `After`.
- **`RecordedBy`**, a position in the log such as `Client.Head` gave, gives a total as it was known then, for example when a form was filed.
  `Client.TotalChanges` lists the steps recorded after a position that changed a year, with the date reported, the date from which each counts and that of recording.
- **`Migrate` writes the total to the store, and every build keeps it**, also one whose schema does not declare it. Its account, step, zone and transfers never change:
  `Migrate` and `Start` refuse others under the same name. Declare another total instead. One that is no longer declared stays in the store, and is still kept.
- **A total that is declared after transfers were posted has to be filled**: run `loom ledger rebuild --service NAME --postgres` (it takes the PG environment variables), or
  `--sqlite FILE`, as `loom ledger balances`, `pending` and `overdrawn` do, which list what their names say. In the service, `cli/ledger.Run` and `Client.RebuildLedgers` do the same. Until it is done, a read is a `*loom.TotalNotFilledError`. Transfers go on
  meanwhile, and it can be stopped and run again: it goes on with the next account. Of a total that is filled it writes only the accounts that [differ](#proving-the-balances), and with `--all` every one.
- **A total refuses a new transfer only if what a year has counted would not fit 64 bits**: a `*loom.LedgerRangeError` with the `Total`. It never refuses a later step. If one
  finds that something other than Loom has changed the rows of a total, the step is recorded, an error is logged, and the total is not read until a rebuild.

### Proving the balances

The log says what is right. Entries, balances and yearly totals are written with it, and differ only if something else has changed them: SQL by hand, a disk, a restore of some of the tables, or a Loom from before ledgers that deleted the stream of a transfer.

**`loom ledger verify --service NAME (--postgres | --sqlite FILE)`** compares each entry with its step in the log, each balance with the sum of its entries, and each yearly total with the entries that it
counts, and checks that the balances of each unit in a namespace add up to zero and that no transfer has two live replacements. It prints one JSON line for each difference, then one with what it has compared, and ends with an error if there was any difference, also if an entry is wrong and the balance is right.

- **It changes nothing and runs beside a busy service.** It reads one snapshot and takes no lock, so a transfer that commits meanwhile is no difference. It keeps a page of steps or units in memory, whatever the size of the ledger, however many units an account has and however often a transfer came back.
  On PostgreSQL a snapshot keeps `VACUUM` from cleaning up for as long as it is open, so run it when that is no trouble.
- **In the service** it is `Client.VerifyLedgers`, which gives each `loom.LedgerDifference` to a function, and whose error is then `loom.ErrLedgerDiffers`. Run it regularly, and raise an alert if it fails.

| `kind` | What differs |
| --- | --- |
| `entry` | an entry is not what its step says, is missing, belongs to no step, or is in a form that Loom does not write |
| `pending` | the list of what is pending has a transfer too many, too few, or a wrong one |
| `balance` | a balance is not the sum of its entries |
| `unit` | the balances of a unit do not add up to zero |
| `replaced` | the transfer replaces one that has another live replacement: something other than Loom has changed the log. The balances may be right, so a rebuild does nothing about it. Let one of the two fail or come back, or both are paid |
| `total` | a yearly total or its steps are not what the entries say, or it is not filled yet |
| `held` | a rebuild holds the account, or was stopped |
| `log` | the log itself lacks a step or has one that is not sound (see below). With an account it is an entry of such a step. Nothing repairs that but a backup |
| `declaration` | what the store declares of the ledger cannot be right: a row of `loom_ledgers`, `loom_ledger_accounts` or `loom_ledger_transfers` is missing, a value is one that Loom does not write, a unit, scale or total is not that of this build, or `loom_ledgers.totals` does not say whether the ledger has totals |

**A step in the log is sound only if it is what Loom itself would have written.** It is read, written again by the code that posts a step, and the two are compared as JSON values: no field may be missing, null, extra, of another type or in another spelling. Its columns are checked too, and the steps of
one transfer have to follow each other without a gap, stand in the log in that order, none before its first place, which is 1, and agree in amount, unit, accounts, transfer name and declared fields. If a step `replaces` a transfer, that one has to be of the same ledger and namespace, and has to have failed or come back in full earlier in the log.

- **The store keeps how each transfer was declared**: `Migrate` writes its accounts, whether it is instant, and its fields with their types and the values of each enum, and keeps every earlier form beside the new one. A step has to be right by one of these. So the standalone command finds the same as `Client.VerifyLedgers` in the service, a field that no transfer ever had is
  an error in both, and a schema that adds, drops or changes a field, or makes a transfer instant, causes no false alarm. Run `Migrate` before such a build posts: a step whose transfer the store does not know as it was posted is not sound until then.
- **One thing only the service knows**: what this build itself declares. It compares that with the store if its `Config.Release` is not older than the newest that the store has seen.
- **A step fits one kept form as a whole**: all fields of that form are there and none more, each with its type. Loom writes every field into a step, `null` if it has no value or belongs to another transfer of the ledger, so a field that is missing is damage, also if all steps of a transfer lack it, or its only one.
  A step may lack a field only if an earlier form lacked it, as that of a build from before the field was declared.
- **What it cannot see.** The log is what all is compared with. So a step that was changed into another sound step, with its entries changed to match, is not found by verify. If the entry that would contradict it is only taken out, verify finds that, and a rebuild believes the step. Neither is a change found to what no table repeats, if the step stays sound: the reason, the id of a return, or the value of a declared field of a transfer that has only one step, also if it is
  made null. A field that is taken out of all steps of a transfer is found, unless the steps then fit an earlier form of it, from before the field was declared. Nor is a step whose event has another id, name and place, once its entries are gone too. The checks named here are all that there are: damage that keeps every one of these rules is not seen.

**`loom ledger rebuild`** writes again what differs, and nothing in Loom runs it by itself. `--ledger` leaves out the others. Find out first what has changed the tables: the difference is the trace of it.

- **An account that differs is held first.** Until its balance is right, a new transfer out of it is refused with a `*loom.AccountHeldError` if the account has a `min`, since nobody knows what it may spend. What comes in, later steps, accounts
  without a `min` and all other accounts go on.
- **It can be stopped at any moment.** What was held stays held, and the next run goes on with it. Each balance is computed and written in one transaction under the log lock, so no transfer is lost or counted twice. An account with very many entries holds up
  all transfers of the service for as long as it takes to add these up.
- **An entry whose transfer is gone from the log stays**, its account stays held, and the run ends with an error: it is the last trace of a transfer. Restore the log if you can. `--drop-lost` removes such entries, and a transfer with the same id can then be posted
  again. An entry is lost only if the log has no event at all with the id of its transfer. If it has one, of whatever type, aggregate type, service or content, that may be the step, and without the entry money that was spent would come back. So the ledger is then not sound: `verify` names the event, and see the next point.
- **If one step of a ledger is not sound or is missing, nothing is written in that ledger**, in no namespace, also with `--drop-lost` or `--ledger`: no entry, balance or total, and no account is let go. The run names the steps and ends with an error. Nobody can know which accounts such a step moved, so a repair could give money back that
  was spent. That is stricter than some accounts need, and money that comes from a wrong repair is worse. Only the hold is still set on the accounts there that differ, so that a balance that is too high is not spent. Other ledgers are repaired. Restore the log and run it again.
- **The same goes for a `declaration`**, but for `loom_ledgers.totals`: a rebuild sets that right by the rules that the store has, before it writes the totals.
- **A step that its entries contradict** may have been changed itself, though it is sound: both say one and the same other step, or none that is left says this one. If the balances agree with the log, the entries are written again. If not, the step counts as not sound. If you are sure that the log is right, delete the two entries by hand and run the rebuild again: an entry that is missing contradicts nothing.
- **A value that Loom does not write counts as missing.** SQLite takes any value in any column, so an id in capitals or a name stored as a blob looks right and is found by no transfer. Verify names such a row, and what should be there as missing. A rebuild
  removes the row and writes the right one from the log. A step in the log with such a value is not sound. An entry like that whose step is gone stays as well, and then every account that differs in its ledger and namespace stays held, unless you say `--drop-lost`.
- **Two runs may overlap.** Each takes over the accounts that it finds held. One that ends while another run, or one that was stopped, still holds an account ends with an error: start it again once no other one runs.
- **Rows that belong to nothing go**: a total of an account that no transfer has paid, or one that the store does not declare.
- **SQLite has one writer at a time.** Stop the service before you run it on its file, or call `Client.RebuildLedgers` in the service.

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
are kept (default 7). A deployment that runs Migrate as the schema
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
overlap, across instances of the service too, and so do those of one transfer of a ledger, its timeout among them, and the events of one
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
again at the next interval whatever came of the last call. It is for
work the service does once, wherever it runs. A cache each instance
keeps in its own memory is not that: every instance refreshes its own,
with a ticker of its own.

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
`"redrive": true` on the resolve. At-most-once, with loud ambiguity instead
of silent duplicates. Undeclared effect keys are runtime errors — a typo
must not mint a fresh journal identity.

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
untouched. **A rewrap alone is not safe while services run**: an instance that has only the old master cannot open a data key that was moved, unless it has it cached. Either stop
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

5. **Deploy with the new key alone.** Since that last dry run no data key in this database needs the old one.
   After some time, and if nothing else uses it, such as a service with another database, disable the old key, and do not destroy it yet: the data keys in a backup from before step 4 need it.

Step 2 is needed. If the new key went first at once, an instance that still has the old one alone could not open what its neighbour just
wrote, nor could any after a rollback.

**To go back**, deploy what the step before had, one step at a time, and wait until no instance of the later one is left:

- From step 1: nothing uses the new key yet.
- From step 2: deploy with the old key alone, if no instance of step 3 has run.
- From step 3: deploy with the old key first and the new one second, and not with the old key alone.
- From step 4: there is nothing to undo, since every instance opens both. If you go on to the deploy of step 2, do steps 3 and 4 again later.
- From step 5: enable the old key, and deploy with both keys again, the new one first.

After step 3, the old key alone is safe again only once a rewrap the other way has moved the data keys back. It moves those of all services in the database, so
each of them has to be back at the deploy of step 2 before it.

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
the registry — no per-service handler code:

```
POST /commands/PlaceOrder                      dispatch (JSON body; 409 on conflict)
GET  /entities/OrderSummary?namespace=demo&status=shipped&total_cents.gte=1000
GET  /entities/OrderSummary/{id}               one row
GET  /records/PaymentTerms/{id}                state-of-record reads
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
GET  /dead_letters                             parked deliveries
POST /dead_letters/{id}/redrive                re-run one parked delivery
POST /dead_letters/{id}/dismiss                take one off the list for good, and keep the record (body: reason; X-Actor)
GET  /dead_letters/dismissed                   what was dismissed, by whom, when and why (limit, after)
GET  /retries?namespace=&process=&aggregate=&id=   reactions that wait to run again, and why (limit, after)
POST /uploads                                  open a resumable file-upload session
GET  /files?key=...                            stream a stored file back
POST /shred                                    delete a stream's PII key and files (irreversible)
GET  /health                                   operational warnings and sampled logical event storage
GET  /stats                                    outbox / dead letters / timers / effects health, and pending transfers
GET  /ledgers/Payouts/accounts/payee/balance?namespace=&id=&unit=USD    what an account has now
GET  /ledgers/Payouts/accounts/payee/statement?namespace=&id=           its steps (unit, after, limit)
GET  /ledgers/Payouts/accounts/payee/totals/earnings?namespace=&id=&unit=USD&year=2026
GET  /ledgers/Payouts/transfers/{id}?namespace=                         a transfer with its steps
GET  /ledgers/balances                         what every account has, by page
GET  /ledgers/pending?older_than=36h           transfers that wait (limit, after)
GET  /ledgers/overdrawn                        accounts below their minimum, by page
GET  /console                                  the ops console (see below)
GET  /registry                                 the service as its schema sees it
GET  /runners                                  checkpoint lag per projection/process, and a stalled projection's failing seq/error
POST /runners/projection:{name}/skip           park a stalled projection's failing event to dead letters and move past it
GET  /timers                                   pending schedules, reaction retries and effect lease waits (overdue flagged)
GET  /batches                                  recent batches
```

See [Storage health](docs/notes/storage-health.md) for sampling, warning limits and CLI examples.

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

**A wait** says the loop is waiting on someone: a name, an owner and a
deadline, none of them optional.

```go
loom.WaitFor(ctx, loom.Wait{Name: "payment", Owner: "customer:" + id, Deadline: told.At.Add(48 * time.Hour)})
```

When the deadline passes with the wait still open, the look is called
and told so, once: `told.ExpiredWait("payment")`. `loom.StopWaiting`
ends a wait that has been answered. Outside a look, `Client.Wait` and
`Client.EndWait` do the same.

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

Through the gateway, `approvals` and `answerApproval` are served for
any service with a `@loop` aggregate, and the caller must hold the
approval's role in the namespace.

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

A [ledger](#ledgers-money-credits-and-stock) is held in memory: `Given` posts and steps transfers, `When` runs commands in one unit of work, and it
answers the reads of a `loom.Client` with the errors of the runtime. As `Reader.Ledgers` it is also what a handler reads
with `loom.Balance`, and what the timers of a scenario post to:

```go
books := loomtest.Ledgers(t, reg).
    Given(&loomgen.PostPurchase{Namespace: "ns", TransferID: id, Customer: customer, Amount: 10})
books.When(&loomgen.PostUnlock{Namespace: "ns", TransferID: other, Customer: customer, Amount: 11}).
    ThenError("is too much")
has, err := books.Balance(ctx, "ns", customer, "") // still 10
```

It runs no policies and does not check the room of a yearly total.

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
`updatedAt` on rows):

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
one round-trip for many rows. Subscriptions skip the memo: their
context outlives a single execution.
Subscriptions are served on the same endpoint over SSE — send
`Accept: text/event-stream` (GET with `?query=&variables=` works with
the browser's native EventSource) and each change arrives as an
`event: next` execution result. `{x}Changed(namespace, id)` watches one
doc; `{x}sChanged(namespace, where, order, limit)` is a live filtered
list — the whole fresh list on every change, which is how a masspayout
screen watches its payments settle. Raw
resumable watches also pass through via `loomgraphql.Streams`. Together
with `Files`, the gateway is the whole public surface: keep the
services' own HTTP handlers on the private network. Schema `int` fields
are served as the 64-bit `Long` scalar — GraphQL `Int` is 32-bit and
cent totals are not.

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
        return loomgraphql.Access{Namespaces: claims.Orgs, Mutate: true}, nil
    },
})
mux.Handle("/files", loomgraphql.Protect(auth, loomgraphql.Files(...)))
mux.Handle("/streams/", http.StripPrefix("/streams", loomgraphql.Protect(auth, loomgraphql.Streams(...))))
```

A browser app of another origin needs one more line, outside all of this
([CORS](docs/notes/cors.md)):

```go
h, err := cors.New(cors.Config{Origins: []string{"https://app.example.com"}}, mux)
if err != nil { log.Fatal(err) }
http.ListenAndServe(":8080", h)
```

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
  whatever else it filters by.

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
time. A field's rule compares the caller alone (`attr: value`); whose
record it is stays a rule on the record. That makes what is hidden the
same on every record a caller reads, so the MCP tools can say it
before the caller asks: `describe` marks the field, a default `get` or
`list` leaves it out and says so beside the data, and asking for it by
name is refused. This is the one case in which the gateway answers in
part: a `Policy` that forbids a field still denies the whole operation.

An upload answers to the same gates. Opening one asks for its commands
to be run — by the store, when the bytes land — so `create<Name>Upload`
is decided against each of those commands' `@role` and `@allow`, for
the caller opening it.

`@allow` sits beside `@role`: both must pass. Attribute names and
values are yours. A scoped caller with no `Attrs` meets no rule, so
adding `@allow` fails closed until `Auth` grants attributes; `All`
access with no `Attrs` map keeps god-mode semantics. A custom `Policy`
sees the rules as `Decision.Rules` (with `List` and a lazy `Target`)
and inherits the checks by delegating to `DefaultPolicy`. Like `@role`,
`@allow` gates only the gateway — and so the MCP tools — never
in-process `Dispatch`.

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

What no generator can guess — derived views ("my orgs"), row-scoped
lists a policy can't filter, composite operations — mounts as a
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
- **What is waiting:** timers pending and overdue, effects running and
  failed, the outbox's depth and oldest row, dead letters, held plans.

Set `graphql.Config.Status` and the gateway serves it as
`serviceStatus`, one entry per composed service, with
`runners(onlyBehind: true)` for what needs attention. It names no
tenant, so under `DefaultPolicy` only `All` access reads it; let your
operators in from your `Policy` by its field name. Through `mcp.New` an
agent finds it with `search` and reads it with `list`.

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

Through the gateway, a service that declares a setting gets `settings`
and `settingHistory` to read and `setSetting` and `resetSetting` to
change, under the gateway's own rules, with the caller as the actor —
and so through the MCP tools too.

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
deadline, read only), **Ledgers** (balances, transfers that wait and
accounts below their minimum; only for a service with a ledger), **Issues** (runner lag against the log head, a stalled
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
past a row.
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
`loom.timer.fire`, `loom.effect` (outcome: executed / replayed / failed /
in-doubt), batch items. Trace context rides the envelope (W3C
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
`.failed`, `loom.runner.lag` per runner — the stuck-runner alarm as a
metric — and, for a service with a ledger, `loom.ledger.pending` by ledger
and transfer).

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
a typed `ConflictError` with automatic dispatch retry. Published events go
through a transactional outbox (advisory-lock relay, SKIP LOCKED, ordering
keys) to a pluggable `Bus`: in-memory for tests and single binaries,
Google Cloud Pub/Sub for production:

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
