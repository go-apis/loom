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
| Shutdown, and the workers it waits for | [shutdown](../../shutdown.go) | `Close` |
| Claims, their owners and their release | [claims](../../claims.go) | `releaseClaims` |
| The least pool that `Start` accepts | [pool](../../pool.go) | `refuseSmallPool` |
| Polling | [loop](../../runner_poll.go) | `runLogLoop` |
| Projection execution | [projection](../../runner_projection.go) | `projectionStep` |
| Batched folds | [fold](../../runner_fold.go) | `foldEventsBatched` |
| Durable retry jitter | [delays](../../internal/retry/backoff.go) | `Jitter` |
| Stalled projection delay | [delays](../../internal/retry/backoff.go) | `StallBackoff` |
| Append rate from observed heads | [telemetry](../../internal/telemetry/rate.go) | `Rate` |
| Process reactions | [process](../../runner_process.go) | `processStep` |
| Reactions of independent instances at once | [flight](../../process_flight.go) | `processFlight` |
| In-memory position | [position](../../runner_checkpoint.go) | `runnerPos` |
| Durable checkpoint | [store](../../runner_checkpoint_store.go) | `saveCheckpoint` |
| Flush | [flush](../../runner_checkpoint_flush.go) | `flushCheckpoints` |

Distinguish committed projection writes from a runner advancing past unrelated
events. An in-memory position can lead its durable checkpoint. Check restart,
idle and competing-runner behavior before changing when a position is saved.
Do not carry a database transaction across a process reaction's dispatch.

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
Go build configuration, excluding test imports. The retry, telemetry and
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
