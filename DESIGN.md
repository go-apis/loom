# Loom design

The design of record is the es-v2 tracking issue (Design v2). This file
covers what's implemented and the decisions embedded in the code.

## SDL grammar

A schema is one or more `.loom` files: a directory (every `*.loom` under it,
at any depth), a single file, or a glob. The files are joined in
slash-separated path order and parsed once as one token stream, so a
declaration in one file may refer to anything declared in another; errors
name `path:line:` ([ADR 0003](docs/adr/0003-schema-is-a-directory.md)).
"First" is by path (`billing/invoice.loom` sorts before `orders.loom`), so
the recommended layout opens every file with the same `service X`; a
declaration must end in the file it starts in.

```
schema      := file+                    // joined in path order, parsed once
file        := header? decl*            // header required on the first file by path; decls never span files
header      := "service" IDENT          // later files: omit, or repeat the same name
decl        := aggregate | record | entity | series | event | consume
             | policy | process | projection | type | upcast | enum | scope | read
aggregate   := "aggregate" IDENT directives? "{" (state | command | event | upload)* "}"
record      := "record" IDENT directives? "{" (state | command | event | upload)* "}"
state       := "state" fields
command     := "command" IDENT fields? "->" identList
event       := "event" IDENT directives? fields?
upload      := "upload" IDENT "{" (("on" ("started"|"uploaded") "->" IDENT)
             | ("max_bytes" ":" NUM) | ("media_types" ":" "[" STRING ("," STRING)* "]"))* "}"
consume     := "consume" IDENT "." IDENT fields?
upcast      := "upcast" eventRef "@from" "(" NUM ("," NUM)* ")"   // an unqualified name may be a command
policy      := "policy" IDENT "{" on* "}"
process     := "process" IDENT directives? "{" (on | effect | react)* "}"
react       := "react" "@v" "(" NUM ")" "{" (on | effect)* "}"   // another version's reaction
look        := "look" "@v" "(" NUM ")"                 // @loop aggregate: another version it carries
migrate     := "migrate" "@from" "(" NUM ")" "@to" "(" NUM ")"   // @loop aggregate
in          := "@in" "(" NUM ("," NUM)* ")"            // after a loop's deadline, agent or resource
effect      := "effect" IDENT "@idempotent"?
projection  := "projection" IDENT "->" IDENT "@fold"? "{" projOn* "}"
projOn      := "on" eventRef ("key" "(" IDENT ")")?
on          := "on" eventRef ("->" identList)?
eventRef    := IDENT | IDENT "." IDENT          // qualified = foreign
scope       := "scope" IDENT "(" clause ("," clause)* ")"      // conditions @allow rules share with `use`
read        := "read" IDENT readDir* fields? "->" (IDENT | "[" IDENT "]")   // the output is a declared type; a list is a page
readDir     := "@of" "(" IDENT ")"          // required: the entity, record or aggregate it starts at
             | "@alias(a, b)" | "@role(...)" | "@allow(...)"
             | "@max(N)" | "@retain(FIELD, Nd)"      // a page's
             | "@missing(error)"                     // one row's
type        := "type" IDENT fields
enum        := "enum" IDENT "+="? "{" IDENT+ "}"     // += extends an enum declared once elsewhere
entity      := "entity" IDENT "@table"? "{" (field | index)* "}"   // index needs @table
index       := "index" "(" indexCol ("," indexCol)* ")"
indexCol    := IDENT "desc"? ("nulls" ("first" | "last"))?
series      := "series" IDENT "@time" "(" IDENT ")" "@dim" "(" identList ")"
               ("@key" "(" identList ")")? fields
fields      := "{" field* "}"
field       := IDENT ":" ftype "!"? ("@pii" | "@secret" | "@allow(...)" | "@server")*   // @server: a command's own field
ftype       := builtin ("(" IDENT ")")? | IDENT | "[" ftype "]"     ("?" = nullable)
builtin     := string int float bool uuid timestamp bytes any map json file
directives  := "@snapshot(N)" | "@publish" | "@v(N)" | "@alias(A, B)"
             | "@retired"
             | "@from(head|origin)"      // process start position
             | "@retry(N, DUR..DUR)"     // process durable retry: max, min..max backoff
             | "@key(A, B)"              // record or @table aggregate: state fields that also address it
             | "@loop"                   // aggregate only: one recurring look per type
```

Rules enforced at parse/validate time:

- aggregate commands must emit (records' may not: the state write is the
  effect); emits/dispatches must name declared things
- policies cannot subscribe to foreign events (they run in the producing
  transaction — use a process)
- nested object literals are forbidden: declare a `type` (keeps generated
  code flat and contracts referencable across languages)
- foreign events (`consume`/qualified refs) are implicitly published
  contracts
- `@from` is a process's start position on its first run and belongs to
  processes only (a policy runs inside the producing transaction and has
  no start position): `@from(head)` — the default when omitted — means a
  process with no checkpoint row starts at the log's head and reacts only
  to what happens after it is deployed; `@from(origin)` is the explicit
  opt-in to replaying the whole log (a backfilling process). A process
  that already has a checkpoint row keeps it, so a redeploy is untouched.
  Projections are not affected: they always fold from the origin by design
- `@retry(max, min..max)` is a process's durable retry policy and belongs
  to processes only (a policy fails with the producing transaction):
  `max` is a positive count of durable attempts, `min`/`max` are Go
  durations (`100ms`, `5s`, `5m`) with `0 < min <= max`. The range is one
  directive argument, `5s..5m`. It lands on `schema.Reactor.Retry` and the
  generated `ReactorDef.Retry` (`loom.RetryPolicy`, bounds emitted as
  nanoseconds). Without it a process keeps the fixed in-process attempts,
  then parks — opt-in, not a default change
- `@v(n)` on a `@loop` aggregate or a process is the version that new work
  begins at ([ADR 0022](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md)).
  Without it the version is 1, and the generated names have no version.
  `look @v(n)` and `react @v(n) { ... }` carry another version, which may be
  higher. `migrate @from(a) @to(b)` registers a move of an instance to a
  carried version. A deadline, agent or resource with `@in(n)` belongs to those
  versions only, and without it to all. Its name stays unique in the loop, since
  waits, requests and resources are kept by name. Any of these makes the
  loop or process versioned: every method generated for it then names its
  version (`LookItemV2`, `OnPaidV1`, `MigrateItemV1ToV2`), and none is without.
  They land on `AggregateDef.Version`, `.Looks` and `.Migrations`, and on
  `ReactorDef.Version` and `.Carried`. The insert that creates a loop's row
  pins the current version (`loom_loop_due.definition_version`,
  `newLoopVersion`), or that of a plan that the instance left open as it ended
  (`newLoopVersionSQL`). A plan takes that of the look that froze it
  (`loom_operation_plans.definition_version`), and no look of another advances it. Only a migration changes the first, and
  none changes the second. Null means version 1. `Client.MigrateWorkflow`
  (`workflow_migration.go`) runs the registered function under the row's lease, with the
  lock on the row only where a look settles, and compares there what it read before. It is refused after an event that its inspection
  did not have, and tells the next look of one that is not on the row. An operation goes on at
  `loom_operation_runs.advanced_by`, or before its first run at that of its plan. `loom_workflow_audit` has the record. `runLook` takes the look, deadlines, agents and resources of that version
  (`AggregateDef.ForVersion`). If the build has none, it holds the row
  (`workflow_hold.go`): a classified park whose `version_hold` keeps what the row
  said before, for the build that releases it. Election does not look at versions.
  A plan's policy is opaque, so `OperationAdvance.Supports` says which children the build can
  run. One that it cannot holds the operation and not the loop (`operation_hold.go`): the
  hold is in the run and in each history revision while it stands, so a revision by an
  older Loom ends it. `Client.MigrateOperation` moves the policy to another revision
  (`operation_migration.go`). The plan's row stays as it is: `loom_operation_runs.policy_revision`
  names the revision in use, and the last row of `loom_operation_migrations` to that revision has
  the policy. Null means that of the plan, also after a return to it. The run's revision
  fences a look that raced it, and an attempt keeps the revision that it began with.
  A process that declares a version writes that of a delivery to
  `loom_delivery_versions` before the reaction (`workflow_delivery.go`). Whoever settles the
  delivery says so in the row, which stays until the checkpoint has passed the event and no dead
  letter or retry names it. The claim of an effect and a dispatch hold only while the row is at the
  attempt's version, so an attempt whose delivery was moved or settled gets `ErrDeliveryLost`,
  and a move is refused while an attempt that has acted has not ended
  (`workflow_attempt.go`). Retries and redrives take the reaction and
  effects of that version (`ReactorDef.reactionTo`). If the build has none, or it does not subscribe to the event, or an event of the log is another service's there (`reactsToLogged`), the delivery
  is a dead letter with the code `no_workflow_handler`. `Client.RedriveDeadLetterAs`
  (`workflow_redrive.go`) changes the version of a delivery, unless an effect of it is in doubt.
  A dismissal before the checkpoint has passed the event leaves version 0 there, and a later
  build passes the event by (`endDismissed`). The effects have the version too
  (`loom_effects.definition_version`), and a fork's copy of the event runs at it (`resumeForks`)
- effects are declared on processes only (a policy runs in the producing
  transaction and must not touch the outside world); `loom.Once` refuses
  undeclared keys — a typo'd key would be a fresh journal identity and a
  repeated call, so declaration is the safety net, not ceremony
- `@idempotent` is the only directive an effect takes, with no arguments;
  it lands on `schema.Reactor.Idempotent` and the generated
  `ReactorDef.IdempotentEffects`, beside the unchanged `Effects` list
- `@pii` lives only on top-level fields of local unpublished events and
  aggregate/record/entity states: commands are transient inputs, published
  events cross the bus in plaintext (keep PII on a private event — the
  ten99 private/published pair pattern), foreign events belong to another
  service's keys, and named types would smuggle PII anywhere
- series fields: `@time` names a required timestamp field; every `@dim`
  and `@key` field must be a required scalar (they become NOT NULL
  identity columns); `@pii`/`@secret` are rejected (typed columns, and a
  bulk-appended observation has no stream to key a DEK on); the name
  shares the query surface with aggregates, records, and entities
- `upcast X @from(n)` declares a hand-written migration hop n → n+1 for
  stored events behind the current `@v`; hops are code-first (raw JSON in,
  raw JSON of the next version out, generated `EventUpcasts` interface +
  once-only stub) and chain at the decode chokepoint, so folds and
  reactions only ever see the current shape. Coverage must be contiguous
  up to the current version (a gap would strand older rows). Declaring
  any upcast turns on strict version handling for that event — an
  unliftable stored version (below coverage, failing hop, or NEWER than
  the registry: deploy skew) is a loud `UpcastError`, never a silent
  zero-value fold; events without upcasts keep the permissive
  unmarshal-as-is behavior so additive changes stay free
- a command takes `@v(n)` too, and `upcast X @from(n)` names a command
  when X is one (resolved once the whole schema is read; a name that is
  both a command and an event is refused). A command loom stores to run
  later — a timer (`At`/`After`, and the row a parked timer leaves in the
  dead letters), a batch item, a plan — rests with its version in
  `command_version`; reading it to run lifts it through the hops first
  (`decodeStoredCommand`, `storedcommands.go`), so a handler only ever
  sees the current shape. Rows from before the column read as 1, the
  only version a command had. Command decode is always strict: a stored
  version behind with no hop, or ahead (deploy skew), is an
  `UpcastError`. `Migrate` refuses while any timer, pending batch item or
  unexpired plan holds a version no declared hop brings forward, naming
  the command, the version and the count of stored rows; a schedule's
  row is exempt (rewritten in the current shape at start), and so is a
  stored version newer than the build (refusing would block a rollback).
  The hops are `CommandUpcasts`, beside `EventUpcasts`: its own
  interface in `upcasts_gen.go`, its own `Impl.CommandUpcasts` field and
  once-only stub (`command_upcasts.go`)
- `@loop` belongs to aggregates only (rejected on a record, naming the file
  and line); it declares one recurring look for the aggregate TYPE, not its
  instances. `loom generate` emits a service-wide `Look` interface — one
  `Look<Name>(ctx) (loom.Commands, error)` method per looping aggregate —
  and a once-only stub, the same shape as `EventUpcasts`/`Upcasts`; the
  wait between calls is the runtime's to keep, not the implementation's to
  hand-roll ([ADR 0012](docs/adr/0012-a-loop-is-declared-per-aggregate-and-a-wait-is-built-in.md)).
  The base schedule (`loom.LoopState.NextLook`) reads no clock and no store.
  An active loop is normally due within `LoopEvery` (a minute) of its last
  look, within `LoopSoon` (a second) of a new event, or at its earliest
  wait deadline. Each wait has a name, an owner and a deadline.
  A `@loop` aggregate may declare
  `deadline <name> after <d> while <field> in (<values>)` on its own
  state: loom keeps that wait itself (`DeadlineWait(name)`, owner
  `loom`) — the look that finds the field in the values starts it, After
  from then; the look that finds it out ends it; when it expires the look
  is told once, and it does not start again until the field has left
  the values (`loom_loop_due.deadlines_fired`). A `@loop` aggregate may
  declare `agent <name> { kind: "<kind>", deadline: <d> }`: an agent step
  its look asks of Mesh, a job of that kind waited on for `<d>` (both
  required; refused on an aggregate that is not `@loop`; see "An agent
  step is a wait on Mesh" below, ADR 0017). A `@loop` aggregate may
  declare `resource <name> { driver: "<driver>", start_timeout: <d>,
  stop_timeout: <d> }`: something outside the process that it holds
  (`driver` required, the timeouts `5m` and `1m` by default; refused on an
  aggregate that is not `@loop`; see "A loop holds its resources" below,
  ADR 0021). A `@loop` aggregate may
  declare `@supervised_by(Parent, field)`: its instances are children of
  the Parent instance whose id `field` holds (the runner records it on the
  child's row at each look). A child that is parked, reaches its end
  (`LookDone`) or is told a wait ran out leaves a `ChildNote` on its
  parent's row in the same transaction as the child settlement and brings
  the parent's scheduled look to within `LoopSoon`. The parent's look is
  told `Looking.Children` (its live children: failures,
  parked, last error, waits) and `Looking.ChildNotes` (pending notes since
  its last successful look). It decides with ordinary commands or
  `loom.RestartChild`, which clears the child's failures, makes it due
  immediately, and records `restarted_at` and `restarted_by`.
  A parked parent reports its failure to its own supervisor.
  Failed looks, including recovered panics, count toward the failure limit.
  `loom.LoopBackoff(failures)` starts at one second and doubles up to a
  minute. A successful look clears the count. Unclassified failures park
  at `Config.LoopFailureLimit` (default 10) and can resume on an event,
  the one-day `loom.looks-failing` wait deadline, or `Client.EndWait`.
  A classified failure parks immediately if it has no retry time or is
  marked persistent. Classified retries honor both the retry time and
  backoff and park at the failure limit. A negative `LoopFailureLimit`
  disables parking for unclassified failures and falls back to the default
  limit for classified retries.
  A classified hold keeps pending input and resumes only when an authorized
  caller ends `loom.looks-failing` with `Client.EndWait` or the supervisor
  calls `RestartChild`. The hold's deadline is a review target for its
  owner. `Client.LoopDue` reports the next action, recovery owner and deadline.
  Worker attribution belongs to the lease. `Status.Loops` and
  `Client.NamespaceLoopsStatus` count durable claims and applicable due looks
  by their effective retry and handoff schedule. A look reads
  `loom.LookingAt(ctx)` to learn whether
  an event arrived and which waits expired. The part of a look that reads
  no clock and no store is one `loom.LookTurn` (`StartLook`, `Context`,
  `End`). It handles declared deadlines, what the look sees and says, and
  the resulting state and schedule. The runner makes every look through one, and
  `loomtest.Loop` / `loomtest.LoopOf` make the same turns with no
  database. Their `RunFor` / `RunUntil` sleep to each look the rule
  makes due and to each timer (`loomtest.Timers`, which holds what
  `loom.At` / `loom.After` schedule), so inside a `testing/synctest`
  bubble a test walks a backoff, a park, a day's wait or a week's
  approval in no real time and in the same order every run. An
  approval's deadline action and an answer's checks are
  `ApprovalRecord.PastDeadline` / `Answer` / `Withdraw`, and an outside wait's start
  and end `LoopState.Waited` / `WaitEnded`, shared the same way. Left
  out, being the store's: claims and leases, the newest-generation rule,
  a look's commands as one unit of work, the reactions they start, and
  supervisors' children; a durable `@retry`'s backoff is jittered
  (`math/rand`), so it is not walked in a bubble either.
  `loomtest.FaultSchedule` drives logical-time checkpoints and seeded
  message delivery order. Its `WorkflowClaimant` fixtures poll real
  SQLite or PostgreSQL workflow claims with that clock. PostgreSQL dispatch
  uses the native batched append and combined snapshot and tail read.
  Restart closes the claimant's store handles and reopens the same database
  with fresh connections. Look handler context deadlines run on wall time.
  Store-level conformance fixtures also drive process and timer steps.
  Durable process retry scheduling uses the fixture clock for initial
  backoff and re-arming.
  [Fault schedule guide](docs/features.md#reproducible-workflow-faults)
- an `upload` needs an `on uploaded` command; both lifecycle commands must
  belong to the enclosing aggregate/record and carry exactly one required
  `file` field (loom fills it); upload names are service-unique — they
  become API surface (`create{Name}Upload`); its `media_types` must be types
  that a file's first bytes tell
- a projection's `key(field)` must name a required uuid field on that
  event's payload — a missing key would route to the nil row
- an aggregate's state folds every event its commands emit and every
  event declared in its block that is not `@retired`, emitted or not: a
  command deleted or changed to stop emitting an event leaves the event's
  fold in place, so its stored rows replay as before (ADR 0016)
- `event X @retired` keeps a declaration alive for its stored rows alone:
  the payload struct stays generated, so replays and rebuilds still decode
  X and then fold nothing (a retired event has no case in any fold) —
  decode-skip, cleanly.
  Nothing may emit it, subscribe to it (policy, process, or projection
  `on`), or `upcast` it: all four are validation errors. Deleting the
  declaration instead is what leaves the log holding a type nothing can
  name, which `Migrate` now refuses (see Runtime)
- `index (col [desc] [nulls first|last], ...)` inside an `entity X @table`
  block declares a secondary index on its typed table. Columns are the
  entity's state fields or the meta columns `service`, `namespace`, `id`,
  `updated_at`, in the order written. The SDL gives no name: it defaults
  deterministically to `idx_` + snake_case(entity) + `_` + each column
  joined by `_` (WorkItem's `index (service, namespace, org_id, updated_at
  desc nulls last)` is `idx_work_item_service_namespace_org_id_updated_at`).
  It lands on `schema.Entity.Indexes` (`schema.Index{Name, Columns
  []IndexColumn{Name, Desc, Nulls}}`). Validation refuses an index on an
  entity without `@table` (and so on an aggregate mirror), a column the
  entity does not have (naming the entity and the column), and two indexes
  with identical column lists. `index` is a keyword only when `(` follows,
  so a field named `index` still parses
  ([ADR 0009](docs/adr/0009-a-projection-declares-its-indexes.md))
- `query (filter_col, ..., order_col [desc] [nulls first|last])`, also
  inside an `entity X @table` block, declares the index a filtered,
  ordered, paginated list read needs without the author working out the
  index by hand: it desugars at parse time into the same `schema.Index`
  a hand-written `index (...)` line would produce, plus a trailing `id`
  column appended automatically in the order column's own direction, as
  the stable tie-breaker a list page needs to never split or repeat a
  row. `query (status, updated_at desc nulls last)` and
  `index (status, updated_at desc nulls last, id desc)` are
  indistinguishable once parsed — same columns, same default name — so
  nothing downstream of parsing (`TableDef.Indexes`, `tables_gen.sql`,
  `Migrate`) changed to support it. Restricted to entity `@table`, like
  `index`
  ([ADR 0011](docs/adr/0011-a-declared-query-generates-its-index.md))

## Generated code

`loom generate` writes `loomgen/` (always regenerated, deterministically): typed
structs for commands (embedding `loom.CommandBase`), events (with
`LoomEvent()`), aggregate/entity states with `Fold` (field-name merge between
event and state, optionality-bridged), and `NewRegistry(Impl)` wiring
everything into `loom.Registry`. Each aggregate and record gets its own
`<snake name>_gen.go`: its commands, the events only it emits, its state and
fold, its `Handlers` interface, its def function, and its binding method on
`Impl` (`impl.Order(h)`). It registers itself, in `init`, into a table that
`NewRegistry` reads in kind-then-name order. An owner left unbound panics at
boot with its name. Each policy, process and `@fold` projection gets a file
the same way, `<snake name>_<kind>_gen.go`: its `Reactions` or `Folds`
interface, its binding method on `Impl` (`impl.ShipOnPayment(h)`), and an
`init` that registers its definition. So policies reacting to one event run
in name order. Each schema file gets `<its name>_types_gen.go`
(`goal.loom` → `goal_types_gen.go`): the enums, named types, entities and
series it declares, and the events it declares that several aggregates emit
or none does. So an edit to one schema file's types changes that file's
generated file and no other schema file's. A name a Go file cannot carry is
rewritten, and two schema files of one name take a number, in path order.
`models_gen.go` holds only what no schema file declares: everything, for a
schema parsed from a lone unnamed source, and nothing otherwise.
No file holds the whole registry. A schema file's types file also registers
what it declares: its enums, its types' required fields and docs, its shared
events, its entities' joins and `@table` definitions, and its series. A
projection loom folds itself and a schedule each get a file holding their
definition alone (`<snake name>_projection_gen.go`,
`<snake name>_schedule_gen.go`). The fixed scaffolding is `loom_gen.go`:
`Impl`, `NewRegistry`, and the two tables the other files add themselves to
in `init` — declarations that need an implementation, and those that do
not. It names nothing the schema declares but the service. The two
implementations no declaration's file holds stay fields on `Impl`,
`Upcasts`, `CommandUpcasts` and `Look`, each present once the schema has
an event upcast, a command upcast or a `@loop`, with its interface in
`upcasts_gen.go` or `look_gen.go`. So a
schema change edits `loom_gen.go` only when the first of either arrives. `NewRegistry` puts every list in name order,
never init order.
`generate` removes a generated file the schema no longer
produces (ADR 0008). Stubs (once, then yours): one file per aggregate and
reactor implementing the generated interfaces, plus `registry.go`, which
binds each of them through its method on `Impl`.
`layout: folders` puts stubs in per-kind packages (aggregates/, records/,
policies/, processes/) with registry.go at the root; flat stays the
default. Dependency structs are the user's to place — a leaf package like
processes/ is the natural home, since registry.go (root) imports the kind
packages, never the reverse.

No reflection anywhere: names come from generated methods, routing from
generated switches, folds from generated assignments.

## Runtime

- **Unit of work** (`Dispatch`): load (snapshot + fold in version order),
  handle, enforce the emit contract, append with the stream's UNIQUE
  constraint as the optimistic-concurrency guard (typed `ConflictError`,
  automatic retry against fresh state, as for a transaction PostgreSQL aborts
  with `40P01`; a commit whose outcome is unknown is never retried), run
  subscribed policies in the same
  transaction (depth-capped), write outbox rows for published events,
  snapshot every N.
- **Snapshot shape**: a snapshot is stored with `AggregateDef.StateShape`, a
  generated hash of the state's fields, and with the version that was written
  for. Both reads load it only if the shape is this build's and that version is
  the row's, which an older build's upsert breaks. Any other snapshot, and one
  from before shapes, is ignored until the next due write replaces it. If a
  sealed value of the stream or its key does not open, one from before shapes is loaded
  after all, as v0.223.0 does, and no snapshot is saved from that state
  ([docs/notes/snapshot-shape.md](docs/notes/snapshot-shape.md)). Where
  generated code has no `StateShape`, the Go type of the state is hashed by
  reflection. A changed fold with the same fields is not detected.
- **Snapshot backfill** (`BackfillSnapshots`): folds streams without a usable
  snapshot from their first event in a read-only transaction, and saves in a
  second, short one. Neither takes the log lock. The save locks the last event
  against `DeleteStream`, compares the service's shred epoch with the fold's, and
  replaces a row only if its version is not later
  ([docs/notes/snapshot-backfill.md](docs/notes/snapshot-backfill.md)).
- **Lazy decode**: the local log read (`readLog`) decrypts every row but
  decodes none: the payload rides `Event.raw` and each runner decodes only
  the types its own subscription check already let through, into a copy
  (the fan-out buffer hands one `*Event` to every runner at once, so
  decoding must never write to the shared pointer). Decoding eagerly for
  everyone meant one row of an undeclared or `@retired` type failed the
  whole batch for every runner sharing the buffer, including the ones that
  never look at that type. Aggregate replay (`loadState`) and bus
  deliveries (`eventFromEnvelope`, already subscription-filtered) decode
  as they always did. The cost of lazy decode is that an undeclared type
  is now invisible until something subscribes to it, so `Migrate` closes
  the gap: after the DDL and table/series diff it reads
  `SELECT DISTINCT type FROM loom_events` for the service and fails if any
  stored type is absent from the registry (active or `@retired`). Loud
  once at deploy time beats every runner tripping on it forever.
- **Global sequence**: `loom_events.global_seq` (identity). Projections and
  local processes are checkpointed catch-up readers over it — rebuildable,
  no bus, no publish-to-self hack for async self-handling. Both are elected
  so a scaled-out service runs one of each: a projection step by a
  transaction-scoped advisory lock (folds + checkpoint in one tx); the
  local-event processes by a per-service leader holding a session-scoped
  lock on a dedicated connection (`election.go`). Not per event: a
  reaction is an external call, and a lock that pinned a pool connection
  through it doubled every process step's connection use and starved
  projections and Dispatch (measured: projection lag ×3). A lease costs
  one connection, only while leading; hand-over is at-least-once. A
  strictly newer generation (`Config.Generation`, else the deploy's
  `LOOM_GENERATION`, else the Cloud Run revision's createTime; never the
  revision name's number, which Cloud Run does not assign in deploy order)
  takes the lease: the leader yields between events, or has its
  session ended if it does not answer (ADR 0010).
- **A runner passes a run of events it ignores in one write.** A process
  reads the whole log and reacts to a few types. It wrote its checkpoint
  after every event it read, its own or not, so 84,000 events of one type
  cost each of a service's 205 processes 84,000 writes through six step
  slots: hours, during which nothing reacted to anything (runsheet,
  2026-11-18). A process step now writes after each event it subscribes
  to, as before, and once for each run of events it does not: to the
  last ignored event before the next subscribed one, so a reaction that
  fails leaves the checkpoint just short of its event. When a batch read
  ends inside such a run, one statement finds where the run ends, up to
  10,000 events on (`ignoredAhead`, `skip.go`), and the step passes all
  of it; a projection step does the same inside its transaction. The
  rule for what a checkpoint may hold is the old one: sequence S only
  when every subscribed event at or before S was handled, parked or
  handed to a durable retry. The look ahead is one statement, so one
  snapshot, and a service's appends commit in sequence order under its
  log lock, so nothing subscribed can appear behind what it answered
  (the same argument `readLog` rests on). A crash redelivers at most the
  one event whose reaction finished without its write, as it always
  did. The write that passes a run moves the checkpoint only from where
  the step left it (`passCheckpoint`): a step that has lost its place —
  an operator's reset, a second leader after a forced hand-over — passes
  nothing and reads again. Since ADR 0019 the write after a handled
  event is guarded too.
- **A runner writes its checkpoint only when it matters** (ADR 0019,
  `runner_checkpoint.go`). Within a step, a run of ignored events was one
  write. With events arriving a few at a time, each runner still wrote
  about once an event: ~46 writes an event and 89% of the statements on
  a runsheet e2e shard (2026-11-21).
  - A runner now holds its position in memory and writes its row with
    every event it applies.
  - Every `Config.CheckpointEvery` (1s), the client's flusher writes
    every runner's passed position and reads every row back, all in one
    statement (`flushCheckpoints`).
  - Every write is conditional on the row the runner last knew. A write
    that misses means the row was moved (a rebuild, a skip, a reset,
    another instance), and the runner reads the row again.
  - An idle step that knows where it is sends nothing. One that does
    not sends one statement with no transaction (`probeCheckpoint`:
    try-lock, row, any event past the position).
  - Liveness bound for readers of `loom_checkpoints`: `CheckpointEvery`
    plus a step, over ignored events only.
  - `AwaitProjection` and `RunnersBehind` count only the events a runner
    subscribes to.
- **A loop is looked at per instance.** Each instance of a `@loop`
  aggregate has a row in `loom_loop_due`: when it is next looked at, when
  it last was, when its newest event arrived, and its waits. The first
  event of an instance writes the row, due at once; every later event
  brings `next_look` to within `LoopSoon` on the appending transaction.
  The loop runner (`looprun.go`), on every instance of the newest
  generation, claims due rows under a lease, calls the aggregate's look
  — which reads which instance it is, and why it was called, with
  `LookingAt(ctx)` — runs the commands it answers with as one unit of
  work, and writes the next look by `LoopState.NextLook`. A look's own
  events count as arrived since it began, so it is looked at once more
  and finds nothing to do. `LookDone(ctx)` ends an instance's looks until
  an event arrives for it; `LookAgain(ctx, d)` asks for the next sooner
  than the minute. Failure scheduling follows the rules above (ADR 0012).
  A stream from before its aggregate was marked `@loop` has no row until
  `Client.AdoptLoop` writes it as a first event would, one stream a
  transaction (`loop_adopt.go`). `LookDone` leaves the stream's version in
  `loom_loop_ended`, so the pass can tell an ended loop from an idle stream.
  A supervised turn commits its commands with any parent or child handoff.
  On PostgreSQL,
  after three contended turns Loom probes the blocked row every 30 seconds
  until the lock clears. `Client.LoopDue` reports the blocked target, owner,
  reason and next recovery deadline. Contention preserves pending input and
  has its own budget for full turns. The recorded pacing token carries no
  worker attribution and adds no live or expired lease to status.
- **A loop that keeps acting without progress is backed off.** A look's
  own events call it again within `LoopSoon`, which is right once — it
  sees what its commands did — and wrong for ever: a look that sends a
  command on every call ran flat out (runsheet's item loop polled a
  deploy every 1.4s on 18 items for three hours, 2026-11-18). The row
  now tells the two kinds of event apart: `event_at` is any event,
  `outside_at` only one that no look of the instance's own caused (the
  unit of work of a look's commands is marked on its context, and
  `noteLoopEvents` leaves `outside_at` alone for it; answers and child
  notes set both). `event_version` and `outside_version` track pending
  input even when wall-clock times repeat or move backward. Settlement
  compares versions and timestamps with the claim and records observed
  timestamps so writes from older builds count too. `acting` counts
  the looks in a row that sent the same
  commands and left what loom records as it was: the waits (name, owner,
  deadline) and the outcome (not failed, parked or done), with no event
  from outside in between (`actingAfter`, `loopturn.go`). "The same
  commands" is their types and payloads in order (`CommandsDigest`, kept
  in `acting_sent`): a look that sends something else than the one
  before is a loop taking its steps and is never held back, and one that
  sends the same again is polling. From the
  second such look (`LoopActingFrom`) the look's own events bring the
  next only to `LoopActingBackoff` after it — 2s, doubling, never past
  `LoopEvery` — and `LookAgain` is held to the same floor. An hour of it
  is 65 looks, not 3,600. Nothing else is held: an event from outside
  still brings the look within `LoopSoon` (the appending transaction
  moves `next_look` itself) and ends the run, a wait's deadline is kept,
  and a look that sends nothing, fails, or changes what is recorded ends
  it too. The look that begins a spell is logged at WARN and told to
  `Config.OnLoopActing(ctx, LoopActing)` — service, aggregate, namespace,
  id, the commands it sent, the next look — once per spell: the count
  passes two once, under the row's lock. It is the rule's, not a
  watchdog's: it runs on the instance that made the look, at most once
  (an instance that dies between the row's commit and the call does not
  repeat it). The incident's own look is caught: past its wait's
  deadline runsheet's item loop sent one `PollWorkItemDeploy`, the same
  each time, straight from the look, and ended a wait that was no longer
  there; before the deadline it restarted the wait with the deadline it
  already had, which changes nothing either. What the rule cannot see:
  a look that restarts a wait with a new deadline each time has changed
  what is recorded, one that alternates two commands sends something
  else each time, and one driven by a timer or a process it set off
  gets its events from outside.
- **A wait belongs to a loop, and has an owner and a deadline.** A
  `Wait` is a name, who is to answer (`Owner`) and when to stop waiting
  (`Deadline`); one with any of the three missing is refused, so nothing
  waits on nobody or for ever. It is kept with its instance's looks, in
  `loom_loop_due.waits`. A look starts one with `WaitFor(ctx, w)` and
  ends one that has been answered with `StopWaiting(ctx, name)`; code
  outside a look uses `Client.Wait` and `Client.EndWait`, which take the
  row's lock, so a wait started while a look runs is kept. A wait's
  deadline is a time the instance is looked at: when it passes with the
  wait still open, the instance's look is called and told the wait has
  expired (`Looking.Expired`). An ordinary wait is dropped after a
  successful look. An operation wait stays visible until the run advances
  (`wait.go`, ADR 0012). An ordinary event leaves the
  wait open until application code ends it. If the answering look runs
  late, it can see both pending event input and the expired wait.
  `Client.QueryWaits` lists waits across instances by aggregate, namespace
  and deadline, one row each, with a keyset cursor over the deadline and
  the wait's identity (`wait_query.go`).
- **An operation plan is frozen on its loop turn.** `FreezeOperationPlan`
  stages a versioned snapshot in `loom_operation_plans`, keyed by the service,
  loop instance, and operation ID. Lease-fenced settlement commits the plan
  with the turn's returned commands and requests with their waits. Resubmitting
  the same snapshot is idempotent. A different snapshot for the same ID fails
  the turn. The plan outlives its due row and is read through `LoadOperationPlan`
  or `Client.OperationPlan`. Products supply policy and freeze the required
  gates, advisory checks, and outcome mode for each group.
  [Freezing a plan](docs/notes/workflow-recovery.md#freezing-an-operation-plan)
- **A look can dispatch and join operation children.** `AdvanceOperation`
  schedules ready children against the frozen dependencies and deadlines,
  with a per-operation concurrency limit and per-child retry budget.
  Fenced settlement commits product commands, the `loom_operation_runs`
  state and its managed wait. Finishes update the run and wake the parent
  under the same due row lock. The run revision prevents a stale look from
  committing commands across an accepted finish or intervention. A committed
  join records one parent transition. Early closure cancels, waits with a
  deadline, or hands unfinished children off to a named owner.
  [Dispatch and join](docs/notes/workflow-recovery.md#dispatching-and-joining-operation-children)
- **An operation verdict follows its frozen gates.** All-required passes when
  the required results succeed. All-settled also waits for advisory children
  to settle. Both modes block on any terminal required child without success,
  including a skipped check. The verdict comes from the plan and current run.
  It can block before the parent joins or the provider confirms cancellation.
  Products choose how to act on it.
  [Group outcomes](docs/notes/workflow-recovery.md#reading-group-outcomes)
- **A repair is recorded once for an item and input digest.** A look stages
  the obligation and immutable finding references in `loom_operation_repairs`.
  The lease fences the journal, the repair command, and its product wait.
  Later looks can append findings and freeze one changed replacement. The
  product owns the active input, approval scope, and release decision.
  [Candidate repair](docs/notes/workflow-recovery.md#repairing-a-rejected-input)
- **A product can authorize intervention on one operation child.**
  `Client.InterveneOperationChild` checks the run version under the parent
  loop lock. It commits a pause, resume, cancellation, or retry with its
  audit entry in `loom_operation_interventions` and the parent wake.
  A pause holds dispatch while active attempts and deadlines continue.
  A running cancellation retains a pending stop for the next fenced look.
  Retry requires a reported failure and uses the existing attempt budget.
  [Child interventions](docs/notes/workflow-recovery.md#intervening-in-an-operation-child)
- **Grouped inspection follows committed run revisions.** A changed revision
  appends its child state and control changes, attempt evidence and store time
  to `loom_operation_history` in the run transaction. Migration baselines
  service runs whose snapshots are ahead of history, including after a writer
  rollback. The first upgraded change can baseline its prior snapshot in the
  same transaction if the table already exists. Reads replay from the latest
  baseline or initial dispatch with the frozen plan, including after restart
  or closure. A baseline makes the grouped history incomplete. Elapsed time
  spans observed transitions, including concurrent work and retry waits.
  [Grouped inspection](docs/notes/workflow-recovery.md#inspecting-grouped-operations)
- **An approval is a wait on a person's yes or no.** It says what is
  asked, the role that may answer, the deadline, and what it becomes at
  the deadline if nobody has answered (`approve`, `reject` or `expire`);
  one that leaves any of those out is refused. It is a row of
  `loom_approvals`, so what is waiting on whom can be listed
  (`Client.Approvals`), and a wait on its instance, so the loop is called
  when it is settled. `AnswerApproval` takes an answer from someone
  holding the role, before the deadline, records who and why, ends the
  wait and brings the instance's next look to now. `AnswerApprovalWith`
  does so in one unit of work with the caller's commands: it locks the
  approval's row before them and the loop's row after, the order of a
  look's settlement. At the deadline the
  runner gives an open approval its declared action, by `deadline`,
  before the look that is told the wait has expired. The look reads how
  it came out with `LookingAt(ctx).Approval(name)`. The gateway serves
  `approval`, `approvals` and `answerApproval`. An answer needs the
  approval's role in the namespace. An approval may instead, or also, name
  a command of its aggregate, whose `@role` and `@allow` the answerer must
  satisfy, and may limit the transports it is answered over or refuse
  gateways. The runtime checks all of these under the approval's row lock,
  so a gateway's `Policy` cannot widen them, and all-namespace access or an
  open mount does not satisfy a command's rules (`approval_answer.go`). A read shows the approvals of the
  instances the caller may read, or those `Config.ApprovalVisible` allows,
  chosen before the page is cut (`approval.go`, `graphql/approvals.go`).
  `WithdrawApproval`, in
  a look or on the client, settles an open approval as `withdrawn`, with a
  reason, and ends its wait in the same transaction. An answer, a deadline
  and a withdrawal each settle only an open approval, so one of them stands.
- **An agent step is a wait on Mesh.** A `@loop` aggregate declares
  `agent triage { kind: "triage", deadline: 30m }`; the generator writes
  `AggregateDef.Agents` and, beside the `Look` interface,
  `Ask<Aggregate><Agent>(ctx, loom.AgentAsk)` and a name constant. A
  look asks with it (or `loom.AskAgent(ctx, name, ask)`): after a look
  that did not fail, the runner records the request in `loom_agents`
  (status `requested`, attempt n, the ask, the effective deadline),
  starts a wait `AgentWait(name)` owned by `mesh` until the deadline,
  and offers one Mesh job (`Config.Mesh`, `POST /v1/jobs`) under an
  idempotency key naming the service, instance, agent and attempt, with
  `refs.loom` naming them too. An ask while the request is open changes
  nothing, so a level-triggered look may ask on every look. For an open
  request with no job, `offer_retry_at` gates the next offer on the
  original key. After a failed offer, retry intervals are 2 seconds,
  then 4 seconds, then at least 30 seconds while the loop is runnable
  and before the original deadline. An interrupted offer keeps its
  30-second reservation. A same-key receipt resolves uncertain acceptance,
  and a matching signed finalization can settle the open attempt.
  See [workflow recovery](docs/notes/workflow-recovery.md#recovering-a-mesh-offer).
  `Client.MeshHook` (mounted at the gateway with `graphql.MeshHooks`, routed
  by `refs.loom.service`)
  verifies `X-Mesh-Signature` under `Config.MeshHookSecret` (401 if
  not; 400 for a body that is not a feed entry); a `job.ended` entry for
  an open request records it `finished` (end `finished`) or `failed`
  (any other nonempty end) with Mesh's outcome, ends the wait and brings the next
  look to now. A retried hook settles once. A `job.confirm` ask is answered `run` while the
  request is open and `cancel` once it is not. At the deadline the runner
  marks an open request `expired` and cancels its job before the look
  that is told the wait expired. The look reads how it came out with
  `LookingAt(ctx).Agent(name)`. `mesh.HTTPClient` follows Mesh's own API
  (mesh-api `server/jobs.go`, `server/cancel.go`, `conformance/`);
  `mesh.Fake` takes offers the same way and posts signed hooks, and
  `loomtest.LoopScenario.Mesh`/`AgentAnswered` test a look's agent
  decisions with no database (`agent.go`, `mesh/`, ADR 0017). Clock-driven
  scenarios check the fake's recorded completion time at the next look.
  Explicit looks treat the supplied time as the delivery time.
- **A loop holds its resources.** A `@loop` aggregate declares
  `resource pod { driver: "podman" }`; the generator writes
  `AggregateDef.Resources` and a constant per name. A look calls
  `loom.Hold`, `loom.Restart` or `loom.Release`, which only stage intent:
  `settleLookResources` commits it, with the note acknowledgements, in the
  transaction of the look's commands, and no driver is called there. With
  `Config.ResourceRunner` (off by default) a runner, on PostgreSQL the one
  that the clients with it elect apart from the process lease, then claims due attempts
  and calls the `ResourceDriver` outside any transaction (`workResource`).
  A possible start is on record before `Start`. After a crash, timeout or
  lost reply the runner looks for the instance (`Find`), and repeats the
  start only for a `ReplaySafe` driver; otherwise the attempt stays
  `unknown` until an operator resolves it. A claim has a token, an epoch and
  a lease, and an answer that comes too late changes nothing. After a
  confirmed start, only `Alive` establishes `running`, `exited` or `gone`. A failed probe is `unknown` and
  starts nothing. `LookDone` releases everything, the last opened first, and
  the loop ends with the last confirmed release.
  An attempt's outside name derives from the installation, the store's
  incarnation, the full owner and the attempt number, so it is never used
  twice. A store holds nothing until an operator binds it
  (`Client.BindResources`) and has its inventory accounted for, driver by driver
  (`Client.TrustResources`), which a store trusted as a whole by an older build needs too; `Client.ResetResourceTrust` quarantines a
  restored one, whose revocations and used grants since the backup an operator
  repeats from an exported audit (`ReleaseResource`, `SettleResourceGrant`)
  before it is trusted again. Orphans are reported, and stopped only with
  `Config.ResourceSweepCleanup` and within `Config.ResourceSweepMax` for
  each driver. A driver that is not trusted, or cannot list everything, is left out
  and reported, and its peers are swept.
  A client without a runner cannot keep others from the work, and warns if
  nobody does it. Local drivers need one controller on one host, under a file lock. At
  10,000 held attempts a round of probes took 8 to 11 s on PostgreSQL, and 87 s on
  SQLite, longer than `LoopEvery`. Real-driver and Mesh evidence is still outstanding. States,
  limits, runbook and what is deferred:
  [held resources](docs/notes/held-resources.md) (`resource_*.go`,
  `cli/resources`, ADR 0021).
- **Agent operation timing is opt-in.** `AgentAsk.Timeouts` keeps the
  earliest limit on the managed wait and records its cause in
  `loom_agents.timing`. The request-opening transaction samples the store
  clock for the ask and its per-attempt deadlines. A signed `job.taken`
  or trusted start observation ends queue timing. If the new deadline needs a
  wait that is gone, the hook returns HTTP 200 and rolls back the start.
  Direct `ObserveAgent` calls return `ErrWorkflowInactive` in that case.
  Sequenced heartbeat and product progress observations maintain independent
  clocks. Retries keep the operation's original absolute overall deadline.
  A valid non-null provider result closes the operation. Products can start
  distinct work with a higher `AgentAsk.Operation` after the prior attempt
  ends. Loom stores this number in the ask, ignores stale numbers and
  replays of a successful numbered operation, and keeps the attempt counter
  increasing. Zero follows the current operation, with implicit new work
  after a successful finish on agents that have never been numbered. Timed
  requests report the SDL deadline as `declared_deadline`. Elapsed durations for
  expired attempts stop at the deadline.
  The look reconciles agent deadlines updated between the claim and preparation.
  Expiry fences results. A timed retry or a numbered ask can follow expiry
  once provider termination or definite non-acceptance is recorded.
  A matching signed `job.ended` with a nonempty end confirms termination even
  when its end value is unfamiliar. Inspect the latest
  attempt with `Client.Agent` or `loom workflow inspect --agent NAME`.
  An older runner can replace the attempt while leaving its prior timing
  metadata in the row. If the current ask lacks timeouts, inspection shows
  its stored deadline as untimed. Expiry uses the legacy cancellation reason,
  and a late signed end records termination evidence without scheduling a look.
  See [operation timing](docs/notes/workflow-recovery.md#bounding-an-agent-operation).
- **An event type has a floor.** The release that first writes an event
  type is recorded with that event, in `loom_event_floors`, on the
  appending transaction: first write wins. `Start` refuses, with a
  `*FloorError`, a build whose `Config.Release` (else `LOOM_RELEASE`) is
  older than any floor in the store, naming the type and the release to
  start instead, because it could not decode what its runners would
  read. A release is the code's number, the same on every deploy of one
  build; a generation is the deploy's, and a rollback gets a new one. A
  build that states no release writes floors of zero and is never
  refused; so are the types a log held before floors were kept, seeded
  at zero by the first `Migrate` (`floor.go`, ADR 0013). The first release
  that declares a workflow version writes a floor named `workflow versions
  (@v)`, on its own and before any work that has a version
  (`keepVersionFloor`, ADR 0022). A build with no release writes none, not a
  zero, which a later release could not replace. The first migration of an
  operation's policy writes one named `operation policy migrations` in its
  transaction (`keepPolicyFloor`). `checkFloor` passes that one by, since a
  Loom that knows the name holds the operation instead.
- **The log can be exported, signed.** `Client.ExportEvents` writes a
  service's events in log order as lines of JSON — a header, one line an
  event, a footer — each event line carrying a SHA-256 chain over the
  line before it and its own bytes, and the footer (the count, the last
  sequence, the last chain) signed by a `Signer` the caller gives.
  `VerifyExport`, and `loom verify-export` on the command line, check it
  away from the service: a changed, dropped, added or moved event breaks
  the chain at that event, and a file cut short or added to does not
  match its footer. Events are exported as stored, so a `@pii` field
  leaves sealed (`export.go`).
- **A setting is declared, and every change says why.**
  `setting build_cap: int @default(2)` declares a value a person may
  change while the service runs: a `string`, `int`, `bool`, `float` or an
  enum, with a default. It is read per namespace (`Client.Setting`, or
  the typed `loomgen.SettingBuildCap`): the namespace's own value, else
  the one set for every namespace (`EveryNamespace`, `"*"`), else the
  default. `SetSetting` and `ResetSetting` refuse an empty reason
  (`ErrNoReason`) and a value of the wrong type, and write the value, a
  history row and a `SettingChanged` event in one transaction: who (the
  context's actor), when, why, the value before and after
  (`loom_settings`, `loom_setting_changes`, `loom_events`). Each is a
  `Dispatch` of a built-in command, `SettingUpdate` or `SettingReset`,
  which can be dispatched with other commands to commit or fail with
  them. The log lock is taken before the setting's row, so changes to one
  setting are in the order of its stream. A setting's revision in a
  namespace is the id of its latest history row, 0 for none; a change
  that expects another (`ExpectRevision`) is `ErrSettingConflict`,
  checked under that lock and never retried. `SeedSetting` imports a value
  from before Loom kept it, with its original time, actor and reason, and
  records the import's own time and actor beside them; it writes nothing
  over a newer change, and is not a command a caller can send
  (`setting_seed.go`). The gateway serves `settings`,
  `settingHistory`, `setSetting` and `resetSetting` for any service that
  declares one, under its own rules (`settings.go`,
  `graphql/settings.go`).
- **One connection per caller.** Nothing waits for a pooled connection
  while it holds one: rows are read in full and closed before the
  events or rows in them are opened, a data-key read or mint runs on the
  caller's own connection or transaction, and a projection step reads the
  log on its own transaction. Holding one connection while waiting for a
  second deadlocks the pool once every connection is held that way, and
  under load that is a matter of time (readLog opening @pii fields with
  its rows still open did it on 2026-10-30). A handler's or policy's
  `loom.Load`/`GetRecord`/`GetEntity`/`QueryRecords`/`QueryEntities`
  runs on the dispatch's own transaction for the same reason: that
  transaction holds the log lock, the dispatches queued on the lock hold
  the pool, and a policy read on the pool hung mesh-api on 2026-10-30. A service's own handler can still
  read through a client that it holds, and an `Every` function can open a
  transaction. So one timer fires at a time, unless `Config.TimerConcurrency` asks for more, and beside it as many processes
  react as in v0.223.0. Neither ever waits for the other's place. More timers fire at once only on a pool with room for all
  that they and the reactions may hold (`pool_shares.go`, [the rule](docs/cloud-run.md#postgres-connections)). That is not
  the default on any pool: two timers may also wait for each other through what their own code waits for, and
  no count of connections can rule that out.
- **The log lock is waited for with a deadline** (`Config.LogLockWait`,
  default 15s). A unit holds it for milliseconds; one that holds it for
  longer is stuck on something outside its transaction, and unbounded,
  every dispatch behind it waits with a connection apiece until the
  service hangs. Past the wait the dispatch fails with a `*LogLockError`
  naming the holder, logged at ERROR, and its connection goes back.
- **Process start position**: a missing checkpoint row reads as sequence
  0, so a process deployed into a service with history would react to all
  of it on its first run. `Start` closes that: before a process runner can
  step, it inserts the runner's checkpoint at the current head unless the
  process declares `@from(origin)` (`ON CONFLICT DO NOTHING` — an existing
  row, from a redeploy or another instance, is never moved). Projections
  are deliberately exempt: folding from the origin is what a read model
  is.
- **A projection halts; it does not retry forever or skip.** An event a
  projection cannot decode, fold, or write stops it at that event: the
  events before it commit, the checkpoint stops just short of it, and the
  same transaction records the stall on the `loom_checkpoints` row —
  `failing_seq` (the event), `attempts`, `last_error`, `stalled_since`
  (first failure only). Skipping would be worse than stopping: a read
  model folded out of order is wrong in ways no later event repairs.
  The runner backs off by attempts (twice the poll, doubling, capped at
  five minutes) instead of refolding the batch on every wake — the
  incident this replaces retried one unwritable row every 2s for six
  hours. The next step that gets past the event clears the stall. The
  way out is the operator's: fix the fold and `Rebuild`, or
  `POST /runners/{name}/skip` (`Client.SkipStalled`), which parks the
  event to `loom_dead_letters` in park's shape and advances the
  checkpoint past it in one transaction under the runner's lock.
  `GET /runners` carries `stalled`/`failing_seq`/`last_error`/
  `stalled_since`, so the read surface shows what skip acts on. Every
  runner is loud without being noisy: `runner step failed` logs at most
  once a minute per runner, with the failures since the last line; a
  runner whose checkpoint row still doesn't exist one poll after `Start`
  logs `runner never checkpointed` under the same ceiling (an idle
  runner seeds its row, so silence means it never got to step — a lock
  held elsewhere, a starved pool). Processes keep their own policy:
  retry, then park and move on. The four columns are additive; a
  consumer upgrading runs `Migrate` before the new runners start.
- **Idle runners back off** (`Config.RunnerIdlePoll`, distinct from the
  stalled-runner backoff above — this one backs off a runner with
  nothing to do, not a failing one). A runner that had work or an error
  steps again after `Start`'s poll; `idleWait` doubles that on each
  idle round, up to `RunnerIdlePoll`. Zero (the default) keeps every
  round at the poll, as before. New events still wake a runner at once
  through the log fan-out, so the unwoken step backed off here is only
  the safety net for a wake it missed, not the common path.
- **Outbox relay**: the one component ported by design from the old
  runtime: advisory-lock election, SKIP LOCKED claims, insert-order drain,
  per-aggregate ordering keys.
- **Bus providers**: `MemoryBus` (in-process, tests/single-binary) and
  `pubsub` (Google Cloud Pub/Sub: one shared topic, subscription per
  consumer group, per-aggregate ordering keys, ResumePublish after a
  failed keyed publish, ordering disabled under the emulator whose ordered
  backlog is broken — lessons carried over from the old provider).
  Undecodable messages ack-and-log (nacking garbage redelivers forever);
  handler errors nack, and loom's dedup + parking make at-least-once safe.
  A `Codec` seam exists for bridging the old eventsourcing envelope during
  the (parked) six-service migration.
- **Processes**: local events from the log; foreign events from the bus
  with consumer-side dedup (`loom_dedup`). Retries with backoff, then loud
  parking to `loom_dead_letters`. Silent drops are structurally impossible.
- **Durable retries** (`@retry(max, min..max)`, `retry.go`): the fixed
  in-process attempts (three, 100/200ms between attempts) cover a blip, not an outage
  of minutes. A process declaring `@retry` does not park when they run
  out: the reaction is written to `loom_timers` as a retry row —
  `command_type = 'loom:retry'`, key
  `loom:retry:process:<name>/<service>:<global_seq>` (one per process and
  event), `command` holding the event in dead-letter shape (@pii
  re-sealed), the durable attempts so far and the last error — and the
  timer runner's existing lease re-fires it (claim -> commit -> fire, see
  Timers below). Each durable attempt is one reaction, after a backoff of
  full jitter over `[min, min(min·2^(n-1), max)]`. The reaction runs with
  no transaction open; its outcome is written afterwards in a short
  transaction of its own, every write conditional on the row still being
  the version the lease claimed (leased `fire_at` and `command`).
  Success deletes the row (and marks a foreign event processed in
  `loom_dedup`); failure re-arms it with the next backoff; the `max`-th
  failure parks the event to `loom_dead_letters` in park's shape
  (actual immediate and durable attempts, runner `process:<name>`) and
  deletes the row in the same transaction. Keying by (process, event) makes it converge: arming
  inserts `ON CONFLICT DO NOTHING` (if an ordinary timer has that key by `WithKey`, it
  stays and the event parks), and a redelivery of an event a retry
  row already owns (a checkpoint rewound by a crash, a bus redelivery) is
  skipped rather than reacted to twice. Retry rows fire on any instance,
  like timers, not only the process leader — the lease is the election. **Visible while it waits**: between the immediate attempts
  and the eventual park the reaction is listed by `Client.Retries`
  (`retries.go`, `GET /retries`) with its reason, attempts and next time, or
  as running while a claim on it is live. The statement cuts the event's
  payload out of the row, and the values of its @pii fields are taken out of
  the reason when it is recorded. It is also a `loom:retry` row on
  `GET /timers` (its `fire_at` is the next attempt, or the lease's end while
  it runs; overdue flags a stuck runner) and counts in `/stats`' `timers_pending` and the timers gauge;
  each failed attempt logs `durable retry failed; re-arming` at WARN with
  the attempt and max, and each fire is a `loom.retry.fire` span. No
  schema change: the rows reuse `loom_timers`' columns.
  A reaction blocked by a live `OnceReconciled` submission lease uses the
  same timer row with `fire_at` set to lease expiry, even without `@retry`.
  Lease waits spend no attempts. A lease timer resuming a process without
  `@retry` runs the normal immediate attempts, while an `@retry` delivery
  makes one attempt per firing. `ReplayProcess` parks a blocked replay
  delivery for operator inspection.
- **Persistent errors** (`loom.Persistent(err)`, `IsPersistent`): a
  reaction failing with an error so marked will not pass by trying again,
  so it skips the immediate attempts, `@retry`'s backoff and the redrive
  ladder: it parks at once and is reported to
  `OnDeadLetter`. Every other error retries as before.
- **Background-work hooks** (`hooks.go`): `Config.OnDeadLetter`,
  `OnRunnerLag` and `OnEffectInDoubt` tell a service its background work
  went wrong instead of it polling. A watchdog loop runs every poll on the
  instance holding the process lease (a service with hooks and no local
  process stands for the lease too). Each hook is called at most once per
  occurrence, and "once" lives in the store — the row is claimed before
  the hook runs — so a change of leader does not repeat it. A hook runs
  on the watchdog goroutine; a panic is recovered and logged. Its context
  carries the span of the work it is about, which the row keeps as W3C
  trace context: the one that parked the letter, or that called the effect. A
  lagging runner gives the span of the step at work on the event it stands
  at, or that a projection last stalled in. Processes run where the watchdog
  does, but a projection may run on another instance: its step writes its
  span to the row (`step_trace`, for the event `step_seq`) once it has run
  for 100ms. When no step is known, the watchdog claims the report under the
  projection's step lock. If a step holds that lock, the report waits for a
  later sweep, for 10s at most (a step of an older build writes no span).
  With no step at work, the lag check has a
  span of its own (`loom.runner.lag`).
  - **Redrive ladder** (`Config.RedriveLadder []time.Duration`): a
    process or timer letter parks with `redrive_at = now + ladder[0]`;
    the watchdog redrives due letters (`RedriveDeadLetter`), looks just before each
    reaction whether it still has the lease it began the sweep with, and leaves the rest to the next leader if not. Each
    failure bumps `redrives` and sets the next step, or `NULL` when the
    ladder is spent (or the error is Persistent). A live submission lease
    moves `redrive_at` to lease expiry without spending the step. A letter
    whose redrive succeeds is deleted. An empty ladder (the default)
    disables automatic redrive. A manual `RedriveDeadLetter` that fails
    stores its error and classification by the same rules but leaves
    `redrives` alone: a held or Persistent failure clears `redrive_at`,
    a live lease moves it, and any other keeps it, or sets it to the
    current step when it was clear and the ladder is not spent. A redrive
    that ran no reaction (no slot, no such process) or that its caller
    cancelled changes nothing.
    disables automatic redrive.
  - **Dismissal** (`dismiss.go`, `Client.DismissDeadLetter`): an operator
    gives a letter up, with a reason and an actor. One transaction moves it to
    `loom_dismissed_letters`, so whatever reads `loom_dead_letters` is done
    with it, and marks a foreign delivery in `loom_dedup`. A redrive claims
    its letter first (`redrive_claim`, `redriving_until`), renews the claim
    while it runs and is canceled if it cannot, and deletes the letter only
    under that claim; a dismissal refuses a claimed letter. Both take the row,
    so there is one outcome. The effects and dispatches of a redrive ask for the
    claim in their own statement or transaction (`attempt.fence`, `ownsLetter`),
    so one that went on after its lease changes nothing. All lock the letter
    first, then the delivery's row, then write its receipt. Effects are left alone and named in the answer.
    @pii values are sealed in the record's envelope, with the key that was read and
    never a new one. Those that are recognised in its error are replaced
    before it is written, since a Shred cannot reach a text; a search cannot recognise every
    form, so a text can still hold one. Whatever stores an
    error of work on @pii values does the same (`hiddenError`), and whatever copies a
    stored text into another record looks through it again, or withholds it if the
    values cannot be read (`storedTexts`). The records are
    kept until `Reset`.
  - **OnDeadLetter(ctx, DeadLetter)**: called once for each letter with
    `redrive_at IS NULL` (ladder spent, Persistent, no ladder, or a runner
    with no redrive such as a skipped projection event), marking
    `notified_at`. Letters parked before the upgrade are reported once.
  - **OnRunnerLag(ctx, RunnerLag)**: a runner's lag is the age of the
    oldest event of a type it subscribes to past its checkpoint (zero when
    it has none to handle) — a time, so it reads the same for a busy and a
    quiet log, and an event of a type the runner ignores never counts.
    Past `RunnerLagThreshold` (default 1m) the hook is called once and
    `loom_checkpoints.lag_notified_at` set; back within it the mark clears
    and a later crossing is reported again. Projections and local-event
    processes; foreign (bus) subscriptions have no checkpoint.
  - **OnEffectInDoubt(ctx, EffectRecord)**: the effects journal marks
    unsettled calls with `loom_effects.in_doubt_at`. The watchdog reports
    each marked, still-running row once (`doubt_notified_at`). A new
    submission claim clears both marks, and `ResolveEffect` can settle
    the journal after an operator verifies the outcome.
  Schema: `loom_dead_letters` gains `redrives`, `redrive_at`,
  `notified_at`, `trace`; `loom_checkpoints` gains `lag_notified_at`,
  `step_trace`, `step_seq`; `loom_effects` gains `in_doubt_at`, `doubt_notified_at`,
  `trace`. All additive.
  A fourth hook, `OnLoopActing`, is not the watchdog's. The loop runner
  calls it from the look that begins a spell of acting without progress
  (see "A loop that keeps acting without progress is backed off"), with
  that look's `loom.loop.look` span.
- **Metadata**: correlation ids propagate across dispatches and the bus;
  causation records the triggering event. Both are columns, not folklore.
- **Observability**: OTel API only (no SDK dependency, no exporters, no
  config — a no-op until the deployment installs global providers). Spans
  at every execution seam; W3C trace context rides the envelope's `trace`
  field so consumers join the producing dispatch's trace across the bus;
  counters/histograms at the natural code points and DB-observed gauges
  (outbox depth/age, dead letters, timers, effects, per-runner lag) on
  the SDK's collection cycle. Correlation/causation ids ride spans as
  attributes. Logs are the same stance: loom logs through the `slog`
  handler the deployment gives it, and `loom.CloudLogHandler(w)` is an
  opt-in JSON handler a consumer's `main` wires when that deployment is
  Google Cloud — `level`→`severity` (DEBUG/INFO/WARNING/ERROR; slog's
  WARN is Cloud Logging's WARNING), `msg`→`message`, and the context's
  OTel trace promoted to Cloud Logging's trace/span fields. Without it a
  plain `slog.NewJSONHandler` writes `level`, which Cloud Logging does
  not read, and `severity>=ERROR` never finds `runner step failed`.
- **Context-injected reads**: every handler/reaction invocation carries
  read access (`loom.Load`/`GetRecord`/`GetEntity`, and
  `QueryRecords`/`QueryEntities` for lists, on the ctx), so
  implementations never hold a client and registries wire without the
  set-client-after-New dance. Reads only — dispatch from inside a handler
  would nest units of work; reactions return commands. Inside a unit of
  work the reads run on its transaction and see its writes so far; a
  process's reads run on the pool.
- **Read models**: one `loom_entities` jsonb doc table by default; `@table`
  opts an entity into its own typed table (`loom_t_<service>_<entity>`, one
  real column per state field, non-scalars as jsonb). Generated code owns
  the shape — DDL, columns, typed upsert extractor — so the runtime never
  reflects; reads come back doc-shaped via `to_jsonb(row)` minus the meta
  columns, so folds and typed decodes share one path. `Migrate` applies the
  DDL plus an additive-only declarative diff: missing columns added, type
  drift a loud error, never an `ALTER TYPE` or drop (the remediation is
  drop table → `Migrate` → `Rebuild`; a storage swap is exactly the same
  move — a perf change, not a semantic one). `@table` + `@pii` is a
  validation error. An aggregate's table also stores the stream version
  each row was folded to, in a column the runtime owns.
- **Incremental projection reads**: an application can enable revision
  tracking per service, projection and namespace for eligible public
  document and `@table` entities. Database triggers update the revision
  index in the row write's transaction. Typed scopes bind the declared
  columns and use the application registry. Rebuild and Reset invalidate
  saved cursors. See [projection paging](docs/notes/projection-paging.md).
- **Declared indexes**: a `@table` entity's SDL `index` lines generate
  `TableDef.Indexes` (`[]loom.TableIndex{Name, DDL}`), each DDL
  `CREATE INDEX CONCURRENTLY IF NOT EXISTS <name> ON <table> ("col" [DESC]
  [NULLS FIRST|LAST], ...);`, also written to `loomgen/tables_gen.sql`
  right after the table's CREATE TABLE. `Migrate` creates them after the
  table DDL and column diff (`migrateIndexes`), in table-name then
  declared order. CONCURRENTLY builds without blocking writes on a live
  table but cannot run in a transaction block, so each index runs
  autocommitted on its own `pool.Acquire`d connection. A failed or
  interrupted concurrent build leaves an invalid index (`pg_index.indisvalid
  = false`) that `IF NOT EXISTS` would skip forever and the planner never
  uses, so before each create `Migrate` looks the name up in `pg_index`:
  valid is a no-op (a second `Migrate` changes nothing), invalid is dropped
  `CONCURRENTLY` and created again, up to 3 attempts, then an error naming
  the index and table. A build that ends in a deadlock goes through the retry
  that every step of `Migrate` has (`retryDeadlock`, `db_migrate_steps.go`). An index is matched by name only — a changed
  column list gets a new default name, and the old index is left for the
  operator to drop, like an extra column. `Rebuild` and `Reset` empty
  tables with `DELETE`, never truncate or drop, so declared indexes (slow
  to build on a large table) survive both
  ([ADR 0009](docs/adr/0009-a-projection-declares-its-indexes.md)).
- **Natural keys**: `@key` on a `@table` aggregate generates one more such
  index on its mirror, `loom_key_<aggregate>_<parts>` over service,
  namespace and the parts. A record gets none: its lookup walks the
  primary key's service, namespace and type. The key is not unique. Loom
  cannot promise that for rows written before it was declared, so a key two
  rows have is refused and neither is picked.
- **List reads select only the fields they ask**: `Query.Fields []string`
  is opt-in; nil/empty is the whole-row read, byte-identical SQL to before
  it existed. Named, it narrows a `@table` list read's SELECT to those
  real columns — an unasked TOASTed column is never read off disk — and
  narrows the jsonb-document path's projection the same way, though that
  path still reads the whole `data` value server-side, so its saving is on
  the wire and in decoding only. The meta fields (`id`, `namespace`,
  `updated_at`) always ride the `Row`; `Filters`/`OrderBy` may still name
  fields `Fields` leaves out. The GraphQL list resolvers (`{x}s`,
  `{x}sChanged`) opt in automatically from the list field's own selection
  ([ADR 0009](docs/adr/0009-a-list-read-selects-only-asked-fields.md)).
- **Records** (`loom_records`): state-of-record persistence for the
  ledger/balance class. Row-locked writes, version per write; emitted
  events enter the log with the record's stream identity (projections and
  processes see them) but never rebuild the record. Deliberately a separate
  table from `loom_entities`: projection Rebuild empties entities and
  must never touch records.
  A record that becomes an aggregate keeps its state through a baseline
  (`loom_baselines`, `record_migration.go`): `FormerRecord.Map` turns the
  row's state into the aggregate's, stored once at the row's version. Folds
  start there and apply only the events above it. A stream whose record has
  no baseline yet is refused, not folded from announcements.
- **Timers** (`loom_timers`): durable scheduled commands, written in the
  scheduling unit's transaction. Keyed idempotently (default: command type
  + target) so redelivered reactions overwrite; `loom.CancelTimer` deletes
  by the same key. The runner (`timer_runner.go`) goes **claim -> commit ->
  fire**, and no transaction is open while it dispatches (ADR 0002). It fires
  one row at a time, or up to `Config.TimerConcurrency` side by side if that is
  set, and then one whose call hangs holds only its own slot. A row is claimed by the goroutine that fires it,
  once it has a slot (`pool_shares.go`): one
  autocommitted statement moves its `fire_at` 5 minutes on, if the row is
  still as it was read and the first of its lane (`FOR UPDATE SKIP LOCKED` on Postgres). SKIP LOCKED
  separates concurrent pollers only while that statement runs; after it, the
  pushed-out `fire_at` keeps them apart. What waits for a slot is unclaimed
  and spends no lease. Rows of one aggregate instance share a **lane**, which
  fires one at a time in due order, also across processes; lanes take turns.
  The claim is what keeps that order (`timer_lane.go`): a row's lane is that of
  the command it has now, also after its key was armed again for another one.
  On Postgres a row that another transaction holds locked holds up its lane for 30 seconds, and is
  passed over then (`timer_locked.go`).
  All timers of an aggregate share one lane if one of its commands is written by hand with
  a `CommandTarget` or JSON methods of its own.
  What is due is read a page at a time and a bounded part is remembered, so
  the cost of a fire does not grow with the backlog (`timer_backlog.go`, which
  also says what a row that is written late may wait for). Each claimed timer
  fires in its own unit of work (three in-process attempts). A fire that still
  fails is parked (runner `timer`). Either way the row is deleted afterwards,
  conditionally: `WHERE fire_at = <leased> AND command = <claimed>`. A
  reaction to the fired command that re-armed the same key has changed
  that row (`writeTimer`'s upsert) and has made the next firing, so the
  delete leaves it alone. Delivery is at-least-once. A process that dies
  between the claim and the delete leaves a leased row that comes due
  again when the lease expires. A fire that outlasts the lease may be
  repeated by another poller. On SQLite neither holds: a claim is a locked
  file as well (`timer_hold.go`), so it is given back as soon as its
  process has gone, and not before. A fire that a stopping runner cuts off
  hands its claim back at the original due time. In the first design the
  claim's FOR UPDATE was held across the fires. A same-key re-arm then waited on
  that lock while holding the namespace append lock, and the poller waited
  on the dispatch, which is a cycle Postgres cannot detect (runsheet,
  2026-09-25). A leased row shows on `GET /timers` with its lease expiry
  as `fire_at`. The same claim carries durable reaction retries and
  effect submission lease waits (`loom:retry`, above).
  A daily schedule's row (`daily.go`) keeps its target in `claimed_due`
  through a claim, also one taken over from a dead instance, and the
  claim is renewed while the tick runs. Its next target is counted from
  that one, so a late tick moves none after it.
- **Batches** (`loom_batches`/`loom_batch_items`): durable chunked fan-out
  of many commands (CopyFrom insert, SKIP LOCKED chunk claims, stale-claim
  reclaim). Per-item outcomes are recorded (at-least-once per item — use
  deterministic ids); the batch row is live progress, streamable over SSE.
  Reactions enqueue atomically via `loom.AsBatch`.
- **Effects** (`loom_effects`): journaled external calls — the outbox's
  cousin for the request/response direction. `loom.Once(ctx, key, fn)` in a
  process reaction claims a row (committed before fn runs), settles it with
  the JSON result or the error, and replays `done` results on every retry
  or redelivery. The settle write runs on `context.WithoutCancel` of the
  reaction's ctx: once the call has returned, its outcome is a settled fact,
  so a per-step deadline that fires while the call was in flight records
  `failed` (or `done`) instead of leaving the row in doubt. An unsettled
  claim (crash between call and record) is *in doubt*. Before declaring
  it, the claim consults what the service told it: an `@idempotent` effect
  (the call is safe to repeat) is re-claimed like a failed one — attempts
  bumped, back to running — and re-runs; otherwise a `Config.Reconcile`
  hook registered for the effect name
  (`func(ctx, scope, key) (result, executed, err)`) is asked: executed
  settles the row `done` with the hook's result (on `WithoutCancel`, like
  every settle) and `Once` replays it; not executed re-claims and re-runs;
  an error keeps the doubt. With neither — the default for most effects —
  the runtime refuses to re-run it and parks the reaction with
  `EffectInDoubtError`: an operator resolves it (recording what actually
  happened on the other side) and redrives the dead letter, in one call
  with `POST /effects/resolve {…, "redrive": true}` /
  `ResolveEffect(…, ResolveOptions{Redrive: true})`. The redrive finds the
  letter from the effect's scope, `process:<name>/<service>:<global_seq>`:
  runner `process:<name>`, envelope `service` and `global_seq`. The resolve
  commits first and stands if the redrive fails (the letter stays; a
  plain redrive retries it); no letter yet (the reaction is still in its
  retries) is not an error — the next retry sees the resolution.
  At-most-once with loud ambiguity, the strongest guarantee non-idempotent
  APIs admit. Failed settles re-run on retry: an error return is the
  handler asserting the call did not happen. When a delivery succeeds and
  its reaction did not call an effect of its scope that had failed, the row
  becomes `superseded`: error, attempts and times stay, and health no longer
  counts it. A failure the successful reaction itself met stays `failed`, and
  a row in doubt stays in doubt. A later delivery that calls a superseded
  effect re-claims it like a failed one.
  `loom.OnceReconciled` uses the same journal for calls that can be accepted
  despite an error. It commits the request intent, a scoped provider key,
  and a submission lease before calling the adapter. An explicit
  `EffectNotExecuted` settles a definite rejection as failed. After an
  interruption or ambiguous reply, the adapter looks up the same provider
  key once the lease clears. Acceptance records the receipt, confirmed
  absence allows a fenced resubmission with the same key, and inconclusive
  results leave the effect in doubt for retry or operator resolution.
- **PII encryption** (`loom_keys`): `@pii` fields are sealed with
  AES-256-GCM under a per-stream data key wrapped by a `KeyWrapper`
  (`LocalKeys` master key today; a KMS wrapper is the same interface).
  `MultiKeys` opens the keys of several, to move from one to another: a
  refusal goes on to the next wrapper, and a failure that passes
  (`ErrKeysUnavailable`, the end of a context) is returned at once, or an
  outage of the right one would read like damaged data (`multi_keys.go`).
  A rewrap of the stored keys is safe beside running services only as one
  step of a sequence ([runbook](docs/notes/key-move.md)).
  Sealing happens at every rest boundary — log, snapshots, read models,
  records, parked dead letters — and opening happens on folds and typed
  reads (`Load`/`Entity`/`Record` and their GET endpoints). Raw list
  queries and the log browser return ciphertext as stored, and jsonb
  filters can't match PII fields (keep a plain derived field like
  `tin_last4` for that). `Shred(ns, id)` deletes the key: every copy of
  that stream's PII becomes permanently unreadable and decodes as zero
  values, so replays and rebuilds keep working, redacted — erasure for an
  append-only store. New PII for the stream mints a new key. What does not
  open under it is redacted only if it is known to be older than the key:
  `loom_keys.minted_after` is the log's head when the key was made
  (`pii_replaced.go`, [note](docs/notes/shredded-streams.md)). A unit of work
  opens and seals a stream under one key, and is done again if a shred
  replaced it meanwhile (`pii_unit.go`).
  Cached keys are evicted cluster-wide via the LISTEN
  channel. A fork's stream has no key of its own: a `loom_key_aliases`
  row points it at its source's namespace, so one person's stream has
  one key however many forks copied it, and shredding the source
  redacts every fork (ADR 0018). `appendEvents` seals every event's
  `@pii` fields — minting or unwrapping a key, a `KeyWrapper` call that
  may reach a KMS over the network — before it takes the service's log
  lock, never while holding it, and `handleCommand` seals a due
  snapshot's `StatePII` the same way, before `appendEvents` is called:
  a slow KMS call under that lock would hang every other dispatch to
  the service behind it.
- **Forks** (`fork.go`, `compare.go`, ADR 0018): `ForkStream` copies an
  instance's events up to a version into another namespace through
  `appendEvents`, with the settled `loom_effects` of reactions to them
  re-keyed to the copies, so the service re-runs the instance from that
  step on today's code and `loom.Once` replays what the source recorded.
  A reaction with copied effects runs at their version (ADR 0022).
  Copies are caused `fork:<ns>/<id>@<seq>` and are not put on the bus.
  `CompareFork` lines the two runs up by position after the fork point
  and lists the steps whose command (`loom_events.command`), event or
  payload differ: a recorded run as a regression test of changed look or
  agent code. The gateway serves both with `Config.Fork`, to All access
  only.
- **The log as a timeseries**: `global_seq` is monotonic and rows are
  append-only, so time queries are sequence-range queries. A BRIN index on
  `at` makes time-window scans cheap at ~zero write cost, and
  `(service, correlation_id)` serves trace-a-flow lookups. Deliberately no
  TimescaleDB dependency (unavailable on Cloud SQL); if volume ever
  demands it, native partitioning by `global_seq` range and rollup tables
  are the escalation path, not an engine change.
- **Series** (`series.go`): the third persistence shape — append-only
  observations (price ticks, readings, scraped sales) at volumes the
  log must not carry, and with none of its guarantees needed: no
  commands, no events, no reactions, no outbox, no global_seq traffic.
  `AppendSeries` bulk-inserts with `ON CONFLICT DO NOTHING` on
  `(service, namespace, dims-or-keys, time)`, so any batch replays
  idempotently — the crawler's retry story is the insert itself.
  `SeriesAppend` (`series_dispatch.go`) is the same insert as a built-in
  command, on the transaction of the `Dispatch` it is passed to, for
  rows that must commit with events. It emits none itself. A missing day
  partition is created on that transaction too, under a savepoint.
  Queries are the raw time-range read (filters on real columns) and
  `date_trunc` buckets (count/avg/min/max/last, grouped by dims) —
  date_trunc rather than time_bucket so the SQL is engine-portable.
  The engine question the log settled stays settled here: the
  declaration is engine-neutral, and Migrate *detects* TimescaleDB —
  extension present, the table becomes a hypertable (`create_hypertable`,
  `migrate_data => TRUE`); absent (Cloud SQL), a BRIN time index rides
  the same escalation path as the log. Series data is NOT rebuildable
  (the table is the only copy), which is why the additive column diff
  reports incompatible drift for hand migration instead of the
  drop-Migrate-Rebuild remediation, and why Reset's sweep is the only
  thing that ever empties one. Rows expire by `@retain`, in whole days,
  or by `Config.SeriesRetention`, to the second (`seriesretention.go`);
  Migrate reconciles the TimescaleDB policy and the partition functions
  with whichever applies.
- **HTTP API** (`api.go` / `query.go`): the registry drives a complete
  mounted surface — command dispatch, filtered entity/record queries
  (validated field names, parameterized values, typed numeric/bool
  comparisons), log browsing, ops stats. A command body is held to the
  command's generated type (`api_fields.go`): an undeclared property is a
  400 with its path, before dispatch. This surface is ops-private;
  the deployment guards it. The GATEWAY is the public edge and carries
  the authorization model: `graphql.Access{Namespaces, All, Mutate,
  Mutations}` resolved per request by a `Config.Auth` hook (or the
  deployment's own middleware via `WithAccess`) — namespace scoping on
  every read/write/subscription and, via `Protect`, on Files downloads
  and Streams watches; `All` is god mode, unlocking namespace-less
  cross-namespace list queries (`Query.AllNamespaces`). Authentication
  itself (JWT/API key/session parsing) stays the deployment's job —
  loom only consumes the resulting capability.
- **Streaming = SSE, deliberately not gRPC** (`stream.go`): every streaming
  need in the domain is one-directional (server → client) — progress, log
  tails, state watches — which SSE serves over plain HTTP with native
  browser support and no proxy/Workers friction. The schema is already the
  typed contract, the bus already handles service-to-service, so gRPC
  would buy bidirectional streaming nobody needs at real compatibility
  cost. Resumability rides the global sequence (SSE id = seq →
  Last-Event-ID reconnect). Cross-instance wake-ups via pg LISTEN/NOTIFY
  (`listenLoop`), which also makes runners multi-instance-responsive. The
  NOTIFY is sent after an append commits, never inside it (`notifyLog`):
  a transaction that has queued a NOTIFY takes a cluster-wide lock at
  commit, so every append serialised on it. Notifies coalesce — one
  pending at a time, so the appends that commit while one is in flight
  share the next — and a lost one (a crash between commit and notify) is
  a lost wake the other instances' poll recovers. `WatchChanges` filters
  by reading the log from its own cursor at each wake, not by a payload in
  the NOTIFY: only committed events match, and a lost or coalesced wake
  loses none. A
  gRPC transport can be added from the same registry later if a genuine
  internal-RPC need appears.
- **Storage is behind an interface; SQLite is the one-process backend**
  (`db.go`'s `Storage`/`Tx`/`Conn`/`ScanRow`/`Rows`/`CommandTag`, reached
  by every other file in the package instead of `pgx` types directly).
  Postgres (`pgPool`/`pgTx`/`pgConn`) is the default; `Config.SQLitePath`
  (mutually exclusive with `Config.DB`) runs the same interface against
  one pure-Go SQLite file (`sqliteStorage`/`sqliteTx`/`sqliteConn`,
  `modernc.org/sqlite`, no cgo, no server, no pool) — the deployment for
  a service that is one process. Every connection opens
  `journal_mode=WAL` plus `synchronous=FULL`, so a crash or restart on
  the same file leaves the log, the outbox, and whatever was
  mid-processing intact. The rest of the package still writes one
  dialect of SQL, Postgres'; `sqlite.Translate` rewrites it for SQLite at
  the driver boundary (placeholders, `FOR UPDATE`/`SKIP LOCKED`/
  `CONCURRENTLY` dropped, an advisory lock becomes the literal a
  try-lock reports when it always succeeds, interval/cast syntax
  rewritten), and the handful of call sites with no shared statement at
  all (claiming a due timer, schedule, or look; pruning stale schedules;
  the migration lock) branch on `c.pool == nil` instead. `Client.Start`
  refuses `Config.SQLitePath` paired with a generation —
  `Config.Generation`, `LOOM_GENERATION`, or a pending Cloud Run
  lookup — naming the source: nothing is reachable to order a second
  instance against on a single file, and `election.go`'s lead reaching
  for a `*pgx.Conn` a SQLite connection always answers `nil` for would
  otherwise panic rather than do nothing; a negative generation still
  turns the election off and runs as one instance, as it always could.
  `loom generate` likewise refuses, at generate time, a declared index
  naming a jsonb-backed column (array, map, named type, file, or bytes
  field) for a `sqlite` target (`gen.Config.Target`, wired through
  `loom.yml`'s `target:` key): that column wants Postgres' GIN/
  containment index, which SQLite has no equivalent for, and a plain
  index over the serialized text would not match what the column means.
  `Config.Retention` now archives completed loop payloads on both stores.
  History, journal and snapshots are preserved, so file growth is no longer
  bounded by destructive cleanup ([retention guide](docs/notes/retention.md)).

## Parent–child (1-*) across aggregates

The MassPayout problem: a parent with many child aggregates, and a UI
that wants to watch the children as a group. Aggregates are consistency
boundaries, so the parent must NOT fold its children (contention
hotspot, consistency lie). The relationship lives in three places:

1. Child events carry the parent id (`PaymentSettled { mass_payout_id }`).
2. Read models re-group children by parent — `key(field)` routes an
   event to the row named by that payload field instead of the event's
   own aggregate id, and `@fold` hands the projection's fold to a
   once-generated stub for shapes assignment folds can't express
   (`settled_count++`, per-child status maps). Checkpointing, the
   advisory lock, and rebuild stay framework-owned; hand-written folds
   must stay deterministic because rebuild refolds the whole log.
3. A process drives the parent's own transitions (`on PaymentSettled ->
   RecordPaymentOutcome`); the process runner serializes the commands,
   so no conflict storm.

The UI watches either the parent-keyed progress row (`{x}Changed`) or a
live filtered list: `{x}sChanged(namespace, where, order, limit)` is a
subscription form of every list query — requery on log wake-ups, diff,
re-send the whole list. No delta bookkeeping, so rows entering and
leaving the filter just work; size it with where/limit (tables, not
unbounded feeds).

A list longer than one page is `{x}sPaged`: every page in turn, then the
pages that differ, each under its number. It has a type of its own because
a bare list of rows cannot say which page it is or that the list got
shorter. A change still requeries, the whole list this time; only a digest
of each page is kept between.

`{x}sDelta` sends the changes alone: the list once, then the rows added,
changed or removed. A bare list cannot say that a row left either, so each
row comes under the kind of its change. Requerying would lose the
first of two commits between two reads, so `loom.Follower` reads a journal
of the table's committed rows, which triggers write while somebody follows
it ([following](docs/notes/following.md)). A row can also enter or leave
because of a related one. The journal holds each row before and after a
transaction, for the related tables too, so the list is read as each commit
to a related row left it. Commits are replayed in the order they became
visible: on PostgreSQL a deferred trigger numbers each transaction as it
commits, under a lock, since one may write first and commit last. The server
keeps a digest of each row it sent, of the selected fields only, so nothing is sent
that looks the same to the caller. It reads by `updated_at` and offers no
`order`: a read of several pages in any other order can miss a row that
moves, and would report it removed and then added.

What a join returns is not in the row it hangs off, and a hand-written join
can read anything, so there is no journal to follow for it. A subscription
that selects a joined field resolves it at every look, compares what is
selected of it together with the row, and answers with the very values it
compared. A second read for the payload could show a value that the next look
takes for already sent. `{x}sDelta` then also goes through its list again at
each look; commits to the rows themselves still come one by one.

A feed is `{x}sAdded`, for `@table` aggregates: each row once, resumable.
Its cursor is the log position of the aggregate's first event, not a value
of the row. Positions commit in order, so nothing can appear behind a
cursor already handed out; a creation time or an id gives no such promise.
Entities and records have no such position and get no `{x}sAdded`.

## The gateway is the public surface

Services stay on the private network; the gateway serves everything a
UI needs, federating at the client level (it holds `*loom.Client`s, not
HTTP proxies): `/graphql` for queries, mutations, and `{x}Changed`
subscriptions — served over SSE on the same endpoint (the operation picks
the transport, `Accept` can only refuse it; graphql-sse-shaped
`next`/`complete` events, `complete` only after everything was delivered;
EventSource-compatible GET) via graphql-go's native `Subscribe` and the
exported `Client.Watch` wake-ups — plus `graphql.Files` for downloads
and `graphql.Streams` for raw resumable entity/aggregate watches. Only
watch paths pass through Streams; the ops surfaces (events log, stats,
console, redrive) never face the internet. GraphQL numbers: schema
`int` is int64 and emits/serves the `Long` scalar everywhere — money in
cents must not squeeze through a 32-bit Int (decided 2026-07-17).

The gateway serves REST too. `graphql.REST` writes each request as one
GraphQL operation and runs it through the same handler, instead of putting
Auth and Policy in front of `HTTPHandler`: with one set of resolvers there is
no second place for a row or field rule to be missed. The catalogue of
operations it routes by is the one the MCP server searches
(`internal/gateway`). Fields that administer the service are marked where the
builder adds them and are left out of it. A service's operator routes are a
handler of their own, `Client.OperatorHandler`, which no public mount includes.

A natural key is resolved in the gateway, before the row rules, and the
result is a row or no row. The rules then refuse a hidden row and a missing
one in the same words, and only after they pass is the caller told that
nothing has the key, that several things do, or that the id beside it is
another's. The command itself receives an id and never sees the key. REST
and MCP get this from the same operations as everything else.

A declared read splits the work where the authority does. The gateway decides
which rows: it runs the gate, row rules and field rules of the type the read
starts at, then the read's own, then the filters, the keyset and the window.
The service's code gets those rows with the hidden fields already out, and
only makes outputs of them. So a handler cannot forget a rule about its first
source. What it reads beside that is its own to guard, because Loom cannot
tell what an output says about a second row. A page answers one output for
each row, which keeps its cursors those of the rows.

A retained page is always oldest first by the retained field, and its window
is a keyset start and not another predicate. A cursor from before the window
is refused and not moved up in silence: rows between it and the window may
have gone unread, and only the client knows whether that matters.

The public OpenAPI document is written from the REST handler and not from the
schema, so a route and its description cannot disagree. `graphql.OpenAPI` reads
the catalogue the handler routes by, after `graphql.Internal` has taken
operations out of it, and the gates the handler checks. `loom openapi` stays the
document of a service's private routes.

A rule about the row is one predicate with two readings. An `@allow`, a
field's `@allow` and a policy's `Decision.Narrow` all come down to a
`loom.Where`, with the caller's attributes and lists already in it
(`row_rule.go`). A list puts it in its `WHERE` clause beside the caller's
filters, ahead of order and page (`row_rule_sql.go`). A get, a command, a
followed object and a field of a page already read test it on the document
(`row_rule_match.go`), and ask for related rows in batches. Filtering a page
after it was read was rejected: pages come out short, and their size tells of
rows the caller may not see. A filter by a field shown on some rows is joined
with that field's own predicate, and an order by one is refused, since either
would give the hidden value away. A caller's list is held by exact namespace:
a list for all of them would grant in a namespace nobody named.

The gateway serves agents too. `graphql.New` builds the MCP server
(package `mcp`: search, describe, dispatch, get, list) over its own
executor, and the handler answers any path ending in `/mcp` with it and
any path under `/.well-known/oauth-protected-resource` with the RFC 9728
sign-in document naming `Config.Issuer` and `Config.Issuers`; every other
path is GraphQL. `MCPOptions.MetadataURL` moves the document: the 401 names
that URL, and its path is answered too.
Mount it at the root (`mux.Handle("/", gateway)`) and a service serves
MCP with no wiring of its own; `MCPOptions.Off` opts out (both paths
404). Each tool call is one in-process operation of the same gateway,
so Auth, Policy, `@role`, `@allow`, the depth limit and redaction apply
exactly as to an HTTP caller. The Executor contract lives in
`internal/gateway` so `graphql` can import `mcp` without a cycle;
`graphql.Executor` and `graphql.Result` are aliases of it.
`MCPOptions.Operations` gives chosen operations a typed tool each
(`mcp/operations.go`). Its handler fills in the name and calls what the
generic tool calls, so there is one path to the rules and one to a refusal,
whose errors are structured content with the extensions GraphQL sends. A
caller that could never run such a tool is not listed it, but calling it is
refused as `dispatch` refuses, not as an unknown tool.
The SDK refuses a public `Host` that arrives over loopback (DNS
rebinding), and can only turn that off whole. `MCPOptions.TrustedHosts`
therefore routes a listed `Host` to a second SDK handler without the
protection, and every other request to the one that has it.

The MCP server speaks MCP 2026-07-28 (go-sdk v1.8.0, stateless
streamable HTTP): no `initialize`, no `Mcp-Session-Id`, `server/discover`,
the version in each request's `_meta`, `resultType` on every result.
Clients on 2025-11-25 and earlier, with `initialize` and a session id,
are still served. It advertises tools (no `listChanged`: they never
change) and nothing else. Not yet mapped: an approval or wait a command
opens answering `input_required`, and a loop instance's work as a task
(`io.modelcontextprotocol/tasks`) — both need the dispatch to wait on a
look that runs after the command commits.

A generated mutation is the caller's half of a write; `Config.Mutations`
holds the server's. `Prepare` runs outside the transaction, so that it can
call out without holding the log lock, and once a request, so that a conflict
does not call out again. `@server` is in the schema and not in the Go
config because it changes the served input, which `loom compat` and the
OpenAPI document have to know. The answer's state is read in the unit that
wrote it (`DispatchResults`), and is gated as a read: a right to run a command
is not a right to see what it wrote. A value of `Write.Return` is kept beside
the command and never in it, so there is no place it could be stored.

GraphQL variables are checked before graphql-go coerces them
(`graphql/variables.go`), because it reads its own scalars loosely. What is
refused names the argument the variable is for, as it does for a literal.
Its parser has no `null`, so a query with one is parsed with a placeholder
name of the same length there, and the null put back in the tree
(`graphql/literals.go`), found by its place. Every reader of a query goes through that parse, the
depth and cost limits included.

Input nullability follows the schema, not Go: a GraphQL input field is
NonNull exactly when the schema marks it required, at a command's top
level (`CommandDef.Required`) and inside a nested type
(`Registry.Types`) alike, so the served schema matches the emitted SDL;
enums stay nullable, and a required one left out is refused when the
operation runs, by the gateway before a resolver or `Prepare`
(`builder.validInput`) and by the command's generated `Validate()`
([ADR 0004](docs/adr/0004-nested-input-nullability-follows-the-schema.md)).
The lists of a nested output type follow the same required list: a nil
slice in a stored value is `[]` where the list is required and null where
it is not.

## Uploads: large files without bytes in the domain

Files never enter the log or cross the bus — events carry a `FileRef`
(id, key, name, content type, size), bytes live behind the `BlobStore`
seam (gcs on GCS, `DirBlobStore` locally — same chunked-PUT/308
resumable protocol, so upload client code is identical in dev). The
runtime brokers the session: `POST /uploads` (or the gateway's
`create{Name}Upload` mutation) opens a resumable session server-side
and returns the session URL; the browser PUTs chunks straight to
storage. Zero file bytes transit the service — which also sidesteps
Cloud Run's request-size ceiling.

The lifecycle is domain-visible by declaration, not convention:

```
upload Contract {
  on started  -> RequestContract   // optional: session opened
  on uploaded -> AttachContract    // object finalized and verified
}
```

`on uploaded` is never driven by the client claiming completion: it
fires from storage's own finalize signal (GCS Object Finalize →
Pub/Sub → `gcs.Watch` → `FinalizeUpload`; the dev store calls it
synchronously on the last chunk). FinalizeUpload Stats the object and
builds the FileRef from what storage actually holds, then dispatches;
deliveries are at-least-once, dedup'd on the object key in
`loom_dedup` like foreign events. Fold caveat worth knowing: folds
merge by field name, so give the `started` event a different field
name than the state's — a merely-requested file must not read as
attached.

`max_bytes` and `media_types` in the block limit what is taken.
FinalizeUpload checks them between the Stat and the dispatch, on the size
the store counted and the type sniffed from the object's first 512 bytes
(a ranged read where the store has one). The client's `size` and
`content_type` only refuse a session early. A refused object is deleted,
so that a limit on size also limits what is stored, and leaves a receipt
in `loom_dedup` (`uploads-rejected`), so that a redelivered signal is
answered `ErrUploadRejected` again and not retried forever.

Object keys are stream-prefixed (`service/namespace/streamID/upload/
fileID`), which is Shred's lever: shredding a stream deletes its
objects outright alongside its data key (bytes are outside the DEK's
reach, so deletion, not crypto-shred). A GCS lifecycle rule on
incomplete sessions cleans up abandoned uploads; `@pii` on a `file`
field seals the *reference* at rest like any other field.

The one place the provider shows through is the chunk dialect the
browser speaks at the session URL, so `UploadSession` carries a
`protocol` discriminator (`gcs-resumable` today; `s3-multipart`
reserved for S3/R2). Clients switch on it — never assume the dialect —
so adding a Cloudflare R2 or S3 store later is additive: new store
package + new client adapter, no contract break.

Downloads keep the services private: `FileRef.downloadUrl` points at
the gateway's `graphql.Files` handler, which routes by the key's
service prefix and streams through the owning client — the gateway
federates at the client level, so no service HTTP surface is involved.
The per-service `GET /files` remains for internal/ops use. A signed-URL
upgrade later changes what ServeFile does (redirect instead of stream),
not who calls it.

GraphQL note: `FileRef.size` rides a `Long` scalar — GraphQL `Int` is
32-bit and files are not. Long now exists in the SDL contract and the
runtime gateway for future opt-in use by `int` fields.

## The console (M2)

`/console` on every service: an embedded, self-contained page over the
JSON endpoints. Overview (health cards, batches, event volumes), Design
(the registry as a document — commands' emit contracts, reactions'
dispatch contracts via `ReactorDef.Subs`, effects, PII markers), Events
(log browser), Issues (checkpoint lag per runner — the stuck-detection
signal — with a stalled projection's failing seq, error, and a skip
button over `POST /runners/{name}/skip`; in-doubt effect resolution,
dead-letter redrive, overdue timers).
Deliberately no framework UI dependency and no build step; a topology
graph and the Performance tab are the deferred follow-ons.

## Not yet built (tracked on the issue)

Console topology graph + Performance tab, old-envelope compat codec for
pubsub (migration on-ramp), persisted process state + timeouts, upcasters
beyond aliases, given/when/then harness generation, `loom extract` (legacy
on-ramp, returning from tag `m1-extraction`), replay-parity harness, table
migrator, OTel, TypeScript target.
