# Loom architecture and change map

Start with the behavior below. Each row names a current entry point, not
necessarily every caller. The [decision records](../adr/) explain *why*;
this map tracks *where*. Keep links relative to this directory and update
the symbol alongside its path when moving code.

## Generation and repair

| Change | Source | Symbol |
| --- | --- | --- |
| Service configuration and preflight | [loader](../../internal/project/load.go) | `ForGeneration` |
| Schema files and globbing | [sources](../../internal/project/schema.go) | `LoadSchema` |
| Render outputs | [generator](../../gen/gen.go) | `render` |
| Snapshot rendered bytes | [plan](../../gen/plan.go) | `Plan` |
| Read-only changes, including missing stubs | [preview](../../gen/preview.go) | `Preview` |
| Table SQL | [tables](../../gen/tables.go) | `tablesSQL` |
| `@allow` and `scope` syntax | [rules](../../sdl/rules.go) | `allowRule` |
| What a rule may compare | [schema](../../schema/rules.go) | `checkConditions` |
| Resource declarations | [schema](../../schema/resource.go) | `Resource` |
| Loop and process versions | [schema](../../schema/version.go) | `Migration` |
| Generated names that carry a version | [versions](../../gen/versions.go) | `lookMethods` |
| Version of a delivery, and the reaction it runs with | [pin](../../workflow_attempt.go) | `beginDelivery` |
| Refusal of an attempt whose delivery was moved or settled | [fence](../../workflow_attempt.go) | `fence` |
| Which attempts at a delivery are under way | [attempts](../../workflow_attempt.go) | `renew` |
| Who may delete a delivery's row | [drop](../../workflow_attempt.go) | `dropDelivery` |
| What a statement reads of a stored letter, whatever its shape | [letters](../../stored_json.go) | `letterKey` |
| What says that a delivery is settled, until its event is passed | [settle](../../workflow_attempt.go) | `closeDelivery` |
| Deliveries under way when a leader takes the lease | [resume](../../workflow_delivery.go) | `resumeDeliveries` |
| Dead letter of a delivery that no reaction fits | [hold](../../workflow_delivery.go) | `holdDelivery` |
| Loop handler of an instance's version | [choice](../../workflow_version.go) | `ForVersion` |
| Hold of an instance that no handler fits | [hold](../../workflow_hold.go) | `holdLook` |
| No hold by a build that a newer one has replaced | [refusal](../../workflow_hold.go) | `newerAlive` |
| Release by a build that has the handler | [release](../../workflow_hold.go) | `checkVersionHolds` |
| Hold of an operation with a child that the build cannot run | [hold](../../operation_hold.go) | `askSupports` |
| Migration of an operation's policy | [migration](../../operation_migration.go) | `MigrateOperation` |
| Migration of an instance to another version | [migration](../../workflow_migration.go) | `MigrateWorkflow` |
| Open work, token and records of an instance | [inspection](../../workflow_open.go) | `InspectWorkflow` |
| Redrive of a dead letter as another version | [redrive](../../workflow_redrive.go) | `RedriveDeadLetterAs` |
| Open work at each version | [counts](../../workflow_hold.go) | `WorkflowVersions` |
| Deliveries without a recorded version that are still open | [traces](../../workflow_delivery.go) | `unrecordedDeliveriesSQL` |
| Version of a new loop instance | [pin](../../workflow_version.go) | `newLoopVersion` |
| Floor against a Loom that does not read versions | [floor](../../floor.go) | `keepVersionFloor` |
| Floor against a Loom that does not read migrated policies | [floor](../../floor.go) | `keepPolicyFloor` |
| Resource constants and their collisions | [resources](../../gen/resources.go) | `addResourceConstants` |
| Merge preflight and staging | [repair](../../cmd/loom/merge.go) | `runMerge` |
| Verify against fresh inputs before staging | [repair](../../cmd/loom/merge.go) | `verifyRepair` |

Edit schema inputs, not generated files. Use `loom generate --dry-run` for
paths, `--diff` for contents, then generate and run `--check`. A plan is a
snapshot, not a cache across config or input changes. Keep diagnostic input
limits separate from normal project loading. For schema branches see
[split output](../notes/split-generated.md) and [merge repair](../notes/merge-generated.md).

## Commands, events and reads

| Change | Source | Symbol |
| --- | --- | --- |
| Construction | [client](../../client.go) | `New` |
| Command transaction | [dispatch](../../dispatch.go) | `dispatchOnce` |
| Policies and commands in one unit | [dispatch](../../dispatch.go) | `runUnit` |
| Commands in the caller's transaction | [transaction](../../transaction.go) | `Transaction` |
| Results of a unit's commands | [results](../../dispatch_result.go) | `DispatchResults` |
| An approval's answer with commands in one unit | [approvals](../../approval.go) | `AnswerApprovalWith` |
| Batched loads and writes of a unit | [dispatch group](../../dispatch_group.go) | `group` |
| Setting changes in a unit | [settings](../../settings.go) | `handleSettingCommand` |
| Series rows in a unit | [series dispatch](../../series_dispatch.go) | `handleSeriesAppend` |
| Importing a setting's earlier values | [setting seed](../../setting_seed.go) | `SeedSetting` |
| Aggregate state | [fold](../../db_fold.go) | `loadState` |
| Snapshot backfill and rebuild | [backfill](../../snapshot_backfill.go) | `BackfillSnapshots` |
| Operator snapshot command | [command](../../cli/snapshots/run.go) | `Run` |
| Append order and batching | [append](../../db_append.go) | `appendEvents` |
| Aggregate reads | [reads](../../client_read.go) | `Load` |
| Reads inside a handler or reaction | [handler reads](../../reader.go) | `QueryRecords` |
| Batched aggregate and record reads | [batched reads](../../load_many.go) | `LoadMany` |
| Batched entity reads | [reads](../../client_read.go) | `Entities` |
| HTTP routes | [API](../../api.go) | `HTTPHandler` |
| Operator routes alone | [API](../../api.go) | `OperatorHandler` |
| Public REST over the gateway | [REST](../../graphql/rest.go) | `REST` |
| Public OpenAPI document | [OpenAPI](../../graphql/openapi.go) | `OpenAPI` |
| Operations REST and MCP offer | [catalogue](../../internal/gateway/catalogue.go) | `NewCatalogue` |
| Command HTTP handler | [commands](../../api_service.go) | `apiDispatch` |
| Batch jobs | [batches](../../api_batch.go) | `apiEnqueueBatch` |
| Files | [uploads](../../api_upload.go) | `ServeFile` |
| A file's type, from its bytes | [media types](../../internal/mediatype/mediatype.go) | `Sniff` |
| Retention and admin operations | [operations](../../api_operations.go) | `apiRetentionAction` |
| Series | [series](../../api_series.go) | `apiAppendSeries` |
| Query decoding and JSON responses | [codec](../../api_codec.go) | `queryFromURL` |
| GraphQL field selection | [resolvers](../../graphql/resolvers.go) | `listFields` |
| Rules about the row: meaning and checks | [row rules](../../row_rule.go) | `Condition` |
| Row rules in a list's statement | [row SQL](../../row_rule_sql.go) | `narrowed` |
| Row rules on documents already read | [row match](../../row_rule_match.go) | `MatchRows` |
| Documents read without rounding whole numbers | [documents](../../internal/jsondoc/jsondoc.go) | `Decode` |
| Row rules at the gateway, policy narrowing | [gateway rows](../../graphql/row_rules.go) | `Narrow` |
| Natural keys: the lookup | [natural keys](../../natural_key.go) | `ResolveKey` |
| Natural keys at the gateway | [gateway keys](../../graphql/keys.go) | `addressed` |
| Declared reads: the handler's side | [reads](../../read.go) | `RunRead` |
| Declared reads: generated stubs and types | [read stubs](../../gen/reads.go) | `readFile` |
| Declared reads at the gateway | [gateway reads](../../graphql/reads.go) | `declaredReads` |
| Prepared mutations and typed results | [mutations](../../graphql/mutations.go) | `Mutation` |
| Hand-written fields and their arguments | [roots](../../graphql/roots.go) | `rootField` |
| Variable checks before a request runs | [variables](../../graphql/variables.go) | `variables` |
| Literals graphql-go misreads: `null`, a surrogate pair, a long `Int` | [literals](../../graphql/literals.go) | `parseLiterals` |
| Composed schema as SDL | [SDL](../../graphql/sdl.go) | `SDL` |
| List cursors | [lists](../../graphql/lists.go) | `pageQuery` |
| Subscriptions | [subscriptions](../../graphql/subscriptions.go) | `streamed` |
| Transport by operation | [transport](../../graphql/transport.go) | `streams` |

Trace a write from Dispatch through the transaction and the command handler.
Aggregate commands reconstruct state, produce events and may write snapshots.
A snapshot is loaded only with the shape of this build's state
([schema](../../schema/shape.go) `StateShape`, [runtime](../../snapshot_shape.go)
`snapshotShape`, [why](../notes/snapshot-shape.md)). Those that no dispatch saved are
saved by a [backfill](../notes/snapshot-backfill.md).
Keep the append lock and published outbox writes on the transaction; waking
readers is not a substitute for commit. Planning rolls back and skips the
normal log lock. Aggregate reads reconstruct state; entity reads observe a
projection that can lag the log.

## Projection lifecycle

| Change | Source | Symbol |
| --- | --- | --- |
| Startup | [runners](../../runner.go) | `Start` |
| A service's whole run: serve, drain, stop | [serve](../../serve.go) | `Serve` |
| Stop signals, shared with `cmd/loom` | [signals](../../internal/stopsignal/stopsignal.go) | `Context` |
| Background work and its end | [close](../../close.go) | `Close` |
| Claims, their owners and their release | [claims](../../claims.go) | `releaseClaims` |
| Due timers side by side, and their order | [timers](../../timer_runner.go) | `timerRunner` |
| Which rows keep an order, and the claim that keeps it | [lanes](../../timer_lane.go) | `claimTimer` |
| How long a locked row holds up what is behind it | [locked rows](../../timer_locked.go) | `lockedTimers` |
| Which due timer is next, whatever the backlog | [backlog](../../timer_backlog.go) | `timerBacklog` |
| How many timers and process steps a pool lets run, and the least one | [shares](../../pool_shares.go) | `planPool` |
| Polling | [loop](../../runner_poll.go) | `runLogLoop` |
| Projection execution | [projection](../../runner_projection.go) | `projectionStep` |
| Batched folds | [fold](../../runner_fold.go) | `foldEventsBatched` |
| Capture and load an instance (a trial, see `docs/notes/instance-replay.md`) | [fixture](../../instance_fixture.go) | `CaptureFixture` |
| Refuse live calls in a replay | [isolation](../../replay_isolation.go) | `isolatedConfig` |
| Replay work in a fixed order | [replay](../../replay_run.go) | `replayRun` |
| Compare the records of replays | [record](../../internal/replay/replay.go) | `Record` |
| Dismiss a dead letter | [dismissal](../../dismiss.go) | `DismissDeadLetter` |
| Ask an error of the service for the record of a failure | [service errors](../../service_error.go) | `asked` |
| What code of the service panicked with | [panics](../../internal/panics/text.go) | `Text` |
| Redrive a dead letter, and its claim | [dead letters](../../runner_deadletter.go) | `RedriveDeadLetter` |
| Durable retry jitter | [delays](../../internal/retry/backoff.go) | `Jitter` |
| Stalled projection delay | [delays](../../internal/retry/backoff.go) | `StallBackoff` |
| Append rate from observed heads | [telemetry](../../internal/telemetry/rate.go) | `Rate` |
| Process reactions | [process](../../runner_process.go) | `processStep` |
| In-memory position | [position](../../runner_checkpoint.go) | `runnerPos` |
| Durable checkpoint | [store](../../runner_checkpoint_store.go) | `saveCheckpoint` |
| Flush | [flush](../../runner_checkpoint_flush.go) | `flushCheckpoints` |

Start a goroutine that outlives its caller with `goWork`, or `goClocked` if its
time is on the client's clock, and name it: `Close` waits for what is counted there
and for nothing else. Work that callers or a transport bring in goes through `enter`,
which refuses it once the client is closed. Every exported call that writes begins with
it: add a new one to `closeWrites` in [its test](../../close_work_test.go) and to the
[list](../notes/shutdown.md#what-a-closed-client-refuses). The order for a server's shutdown and for
a backup is in [shutdown and backup](../notes/shutdown.md).

Distinguish committed projection writes from a runner advancing past unrelated
events. An in-memory position can lead its durable checkpoint. Check restart,
idle and competing-runner behavior before changing when a position is saved.
Do not carry a database transaction across a process reaction's dispatch.

A due timer is claimed by the goroutine that fires it, never before it has a slot.
On SQLite it holds a locked file meanwhile ([timer holds](../../timer_hold.go)), which
is how others tell a claim of a dead process from that of a living client. Others may have
files in the same folder: only [`timerFiles`](../../timer_files.go) knows
Loom's own, so open, make and remove none without it.
Rows that must keep an order share a lane (`timerLane`). The statement that claims a row
checks that order (`firstOf`), for all instances of the service. Sizes of pages are fields (`timerSizes`) so that a test can have small ones. What a runner knows of the lanes
only tells it what to try, and only its own goroutine touches that. Pages are read beside it, and what happened meanwhile (`timerRead`) is
weighed when one is taken in. A command on PostgreSQL may go on with the next of its lane, or of any if there is one slot (`fireOn`),
but a schedule's tick may not, since its row stays. Anything new that a client
keeps a connection for as long as it runs belongs in `keptConnections`, which `Start`
counts against the pool. Anything new that may keep one while it waits for another, many
at a time, takes a share first (`poolShares`), and holds no connection while it waits for it. A timer and a reaction never
wait for a share of each other: one may be waiting for what the other does.

## Storage

| Change | Source | Symbol |
| --- | --- | --- |
| Storage contracts | [interfaces](../../db.go) | `Storage` |
| Migration orchestration | [migration](../../db_migrate.go) | `Migrate` |
| Resumable fill of a new aggregate mirror | [fill](../../table_fill.go) | `fillAggregateTables` |
| Aggregate mirror versions | [versions](../../table_version.go) | `migrateMirrorVersion` |
| Records that became aggregates | [baselines](../../record_migration.go) | `MigrateRecords` |
| PostgreSQL schema | [DDL](../../internal/postgres/schema.go) | `DDL` |
| SQLite schema | [DDL](../../internal/sqlite/schema.go) | `DDL` |
| SQLite translation | [translation](../../internal/sqlite/translate.go) | `Translate` |
| Driver and watcher contracts, public records | [drivers](../../resource_driver.go) | `ResourceDriver` |
| Spec limits, closed schemas and secret references | [specs](../../resource_spec.go) | `validateResourceSpec` |
| Outside names and ownership digests | [identity](../../resource_identity.go) | `newResourceKey` |
| Their format, shared with `loomtest` | [format](../../internal/resourceid/resourceid.go) | `Identity` |
| Host lock and stored binding checks | [binding](../../resource_binding.go) | `lockLocalResources` |
| Held resource attempts, claims and audit | [resources](../../resource_store.go) | `openResourceAttempt` |
| Resource claims, launches and fenced answers | [claims](../../resource_claim.go) | `workResource` |
| Starts after commit, and uncertain ones | [resource runner](../../resource_runner.go) | `startResourceRunner` |
| The lead for resource work, apart from the process lease | [election](../../election.go) | `resourceLead` |
| Warning that no client does resource work | [unworked](../../resource_unworked.go) | `watchUnworkedResources` |
| Attempts whose resource or driver a build does not know | [undeclared](../../resource_undeclared.go) | `findResourcesAtStart` |
| Clients that learn of resources while they run | [late](../../resource_late.go) | `learnResources` |
| Offering the resource lead when a driver is missing | [undeclared](../../resource_undeclared.go) | `offerResourceLead` |
| Held attempts that no loop will release | [loopless](../../resource_loopless.go) | `checkLooplessResources` |
| Probes, watcher hints and refreshes before a look | [observation](../../resource_watch.go) | `watchResources` |
| Stops, and the ending of a loop that holds resources | [release](../../resource_release.go) | `releaseResource` |
| Orphan reports and cleanup | [sweep](../../resource_sweep.go) | `sweepResources` |
| Operator view of attempts | [inspection](../../resource_inspect.go) | `Resources` |
| A look's resource intents and note acknowledgements | [intents](../../resource_intent.go) | `settleLookResources` |
| Operator release, reauthorization, resolution and used grants | [operations](../../resource_operate.go) | `ReleaseResource` |
| Resource archive, and refusals to delete held work | [resource retention](../../resource_retention.go) | `archiveResources` |
| Redacted resource list and inventory report | [report](../../resource_report.go) | `ListResources` |
| Driver call traces and resource measurements | [measurements](../../resource_telemetry.go) | `beginResourceCall` |
| Operator resources command | [command](../../cli/resources/run.go) | `Run` |
| Resource binding and inventory trust | [trust](../../resource_trust.go) | `TrustResources` |
| Retention preview | [policy](../../retention.go) | `PreviewArchive` |

Keep dialect packages independent of `loom` and of one another. They supply
schema text and statement translation, not execution. The adapters in
[db_postgres.go](../../db_postgres.go) and [sqlite.go](../../sqlite.go) implement
runtime-owned interfaces. Moving those behind the same boundary would
introduce a reverse dependency. Migration planning and execution consume
the same DDL constants; transaction lifetime and append ordering stay in Loom.

[Held resources](../notes/held-resources.md) is the guide for services and
operators, with the limits that were measured and the gates still open. Its
runbook commands are run by `TestResourceRunbook` on SQLite, so change the two
together. The local drivers are
[process groups](../../providers/proc/README.md) and
[Podman](../../providers/podman/README.md); the runtime imports neither.

Pass `newLoopVersion` by `newLoopVersionSQL` in every insert that can create a row of `loom_loop_due`, never
in the update of an existing one, and call `keepVersionFloor` before the transaction.
The plan and the version in a plan's row are never updated. Only a migration sets its `advanced_by`, before the first run.

Resource storage and look settlement call no driver. Pass
`trustedResourceBinding` for the driver, in the same transaction, before opening or
claiming anything that starts or stops work. Trust is kept by driver
(`ResourceBinding.Trusts`), in `loom_resource_bindings.trusted_drivers`. Ask it for the
driver at hand: `Trusted` is about all of them. The column `trusted` alone, as an older
build leaves it, is trust in none. A driver stays trusted for one incarnation, so compare
that, and not the revision, to see whether its trust is still the same. Make driver calls through `workResource`:
it holds no transaction during the call, records a possible start before it,
and refuses the answer of a claim that expired or was superseded.
The resource runner is off unless `Config.ResourceRunner` is set. With remote
drivers on PostgreSQL the clients that set it elect one of themselves
(`leadsResources`). Never tie resource work to the process lease or to `newest`:
a client without a runner may have either. It looks for
an instance before it repeats an uncertain start, and repeats one only for a
driver that is safe to replay.
Attempts are released one at a time per loop instance, the last opened first
(`resourceReleaseIs`, evaluated under the instance's row lock). Put an
instance on record before stopping it, and stop only what is on record: a
crash after the stop must still know what was stopped. An instance that is not
found is not released while its start may still take effect.
`LookDone` with something left to release opens an ending, which keeps the
loop from being looked at. The transaction that records the last release
removes the loop and tells its parent (`finishResourceEnding`). A failed stop
or a passed deadline leaves the ending and lets the loop look again.
Only a probe (`Alive`) under a claim establishes that an instance runs, exited
or is gone. A watcher's hint, or the loss of a watcher, only makes attempts
due. A failed probe records `unknown` and keeps the last confirmed state, and
one canceled by a shutdown records nothing. Take a slot with
`takeResourceProbe` before a call that probes.
The sweep compares each driver's inventory with the store, reading the store
last. It only reports unless `Config.ResourceSweepCleanup` is set. What it saw
in earlier sweeps is kept in memory alone, so whatever breaks the watch starts
the grace over (`reset`). Its own stops do not break it (`unbroken`), and the
least recently tried orphan is next (`compareTurns`). Add a doubt about one driver to
`resourceSweepReport.refused`: nothing of that driver is stopped or concluded, and its
suspects are forgotten. An error of `observe` or `decide` does that for every
driver, so keep it for the store, the binding and the lead. List drivers only through
`resourceInventories`, which has no part of an inventory that failed. Stop an orphan only through `clean`, whose cleanup
claim excludes adoption and whose `confirm` repeats the checks. An attempt
that is not listed is only probed. The outcome of a whole sweep is recorded when
it changes. A complete one is recorded only if the last on record is not
(`settle`). Decisions go to `loom_resource_audit` with
the action `sweep`, without backend identities or error text.
Run an operator's decision through `decideResources`, which audits a refusal
as well, and go on with the authority that `checkResourceAuthority` answers: it
trims the texts, and nothing else does. Give each refusal an error listed in `resourceRefusal`: any other
error leaves no record. On SQLite take `lockResourceOperation` first: it keeps a
controller in another process out until the decision is made. A decision only writes intent or settles an uncertain
start through `recordResourceAnswer`, and never releases what has an instance
on record. Delete attempts only by `moveResourcesToArchive`, and never delete
from `loom_resource_owners`: its numbers and barriers keep a name from being
used twice and a revoked resource revoked. A restored store has lost the
barriers and used grants since its backup and cannot tell: `ReleaseResource`
therefore takes an attempt it does not know, on a quarantined store only.
Call a driver only through `startInstance`, `findResource`, `resourceAlive`,
`stopInstance`, `listResources` and `followResources`: they trace and time the
call. Label a resource metric with the driver, operation and outcome alone,
each from a fixed list, and never put an error or a panic's value in a span,
log or label. Only the kind and ID in a driver's `ResourceInventoryRefused` are
shown, in the error of `resourceInventory`. Show a listed instance's name through `publicResourceName`.
Test it on both stores with `ResourceStores` in
[the shared fixture](../../internal/e2e/resources_fixture.go), which fails
without a live PostgreSQL server unless `LOOM_TEST_STORE=sqlite`.

Check both dialects when changing DDL or transaction semantics. PostgreSQL
uses a pool; SQLite is a single-process store, not a distributed election
backend. Treat retention as a restorable archive operation; inspect the
preview before changing policy.

## Package boundaries

For cloud adapters under `providers/`, see the [import migration](../migrations/provider-imports.md).

- `cmd/loom` owns process flags and exit handling. Embeddable operator
  commands live under `cli/`. Neither belongs in the root runtime.
- `sdl` parses into `schema`; `gen` renders service code. The runtime
  must not depend on generator, CLI or gateway implementations.
- Keep public Client methods, transaction ownership and sequencing in
  `loom`. Extract independent logic under `internal/` without importing
  the runtime back into a package it uses.
- GraphQL, MCP and optional cloud adapters depend on runtime contracts,
  not the other way round. Keep vendor SDKs out of the core dependency tree.
- `loomtest` opens clock-controlled workflow claimants through
  `internal/faultschedule`. The root runtime registers the fixture opener.
  Only `loomtest` uses that opener.
- `loomtest.OpenStepper` works the same way. `stepped_client.go` calls the
  process and timer steps that `Start`'s runners call, so a change to
  what `Start` sets up for them may be needed there too.
  Its `Close` waits for each goroutine of its store, so its PostgreSQL
  connections must come from `c.db`, not from `c.pool` (`stepped_pool.go`),
  and it opens no second SQLite handle. A `Client` method that works
  without `Start` starts its goroutines in `c.owned`.

## Validation

`internal/architecture` checks the runtime dependency tree for the active
Go build configuration, excluding test imports. The retry, telemetry, panics and
storage dialect packages use only the standard library. Keep source rows in
this map in the three-column format above, with one relative Go file link
and a declaration name. Tests check local links and parse the named files.

Use a **disposable** PostgreSQL test database. Set `LOOM_TEST_PG` to its
DSN and verify connectivity first; a green run without a live database
can skip coverage. From the module root:

```sh
go test ./internal/architecture -count=1
go test ./gen ./cmd/loom -run 'Test(Generation|Stable|MergeGenerated)' -count=1
go test ./... -count=1
LOOM_TEST_STORE=sqlite go test ./... -count=1
go test -race . -run 'Test(TwentyRunners|CheckpointProbe)' -count=1
go test ./gen -run '^$' -bench GenerationPlan -benchmem
go vet ./...
go build -o /dev/null ./cmd/...
git diff --check
```

Tailor focused tests to the change. See [agent instructions](../../AGENTS.md)
for the full review and merge requirements.
