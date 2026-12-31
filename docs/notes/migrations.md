# Database migrations

Run `Client.Migrate(ctx)` as a **deployment step, once per registered service**. Use the build and registry you intend to deploy. Services on one database share Loom's core tables, but each registry contributes its own aggregate mirrors, entity tables, series and indexes. Keep migration out of application boot. The serving role can have different privileges from the deployment role.

## Inspect a deployment

Call `MigrationPlan` on the client you would migrate. It reads the catalog in one transaction and returns a deterministic report. PostgreSQL uses a read-only repeatable-read snapshot. SQLite opens the existing file separately in read-only mode. An empty database can be inspected; a missing SQLite file returns an error. Inspection never runs DDL, invokes handlers, scans event data, takes the migration lock or starts a service.

```go
plan, err := client.MigrationPlan(ctx)
if err != nil {
    return err
}
fmt.Println(plan.Service, plan.Engine, plan.Status)
for _, change := range plan.Changes {
    fmt.Println(change.Action, change.Object, change.Detail)
}
for _, limitation := range plan.Limitations {
    fmt.Println(limitation)
}
```

With a generated project, point the pinned tool at the directory containing `loom.yml`. It reads the configured schema file, directory or glob and uses the generator's storage declarations and target dialect.

```sh
go tool loom migrate status --dir . --sqlite ./orders.db
go tool loom migrate plan --dir . --sqlite ./orders.db
go tool loom migrate verify --dir . --sqlite ./orders.db
```

For runtime customizations or a partial registry, export the exact registration from the deployment build. In a service subcommand with the application's actual `reg *loom.Registry`, write the manifest to stdout:

```go
return json.NewEncoder(os.Stdout).Encode(reg.MigrationSchema())
```

Save that output as `orders-registry.json`. Use the same Loom tool version as the service. The manifest contains storage declarations. The tool reads them as data. It does not compile or load service code. A stale manifest or a different partial registry describes a different deployment.

```sh
go tool loom migrate status --registry orders-registry.json --sqlite ./orders.db
go tool loom migrate plan --registry orders-registry.json --sqlite ./orders.db

# PostgreSQL uses the usual PG connection environment and its search path.
go tool loom migrate plan --registry orders-registry.json
```

Pass `--sqlite-list-indexes` when the target client sets `Config.SQLiteListIndexes`. Disabling this option leaves installed indexes alone. The equivalent Go entry point for an operator with a registry but no serving client is `reg.MigrationSchema().Plan(ctx, pool, "", false)` for PostgreSQL or `reg.MigrationSchema().Plan(ctx, nil, path, listIndexes)` for SQLite. Use an existing file-backed SQLite database and the PostgreSQL schema that the deployment role will use.

Each successful inspection writes one JSON object to stdout. All reports have `service`, `engine`, `status`, `changes` and `limitations`. For `status`, `changes` is an integer. For `plan` and `verify`, it is an ordered array of objects with `object`, `action` and `detail` fields. A current plan has an empty array. Use the status and action fields in scripts. Detail and limitation strings are for operators.

`status` and `plan` exit zero when inspection succeeds, including when they find changes. **Use `verify` as the deployment gate.** It prints the full plan and exits 1 for pending objects or review findings. Invalid input, missing registry declarations, unsupported plans and database errors also exit 1. An inspection failure produces a diagnostic on stderr and no catalog report.

| Status | How to interpret it |
| --- | --- |
| `current` | The checked objects match in this snapshot. Read the limitations before deploying. |
| `pending` | The report found missing tables, additive columns or indexes. It lists them even when a prerequisite table is also missing. |
| `review` | At least one difference needs operator review. Other pending objects are still listed. |

For example, on an existing typed table, a newly declared nullable field produces `add_column loom_t_orders_order_summary.reason`. A missing core column from the original CREATE TABLE produces `review` because rerunning CREATE TABLE cannot add it. A matching explicit ADD COLUMN migration, such as the archive-state upgrade, produces `add_column loom_events.archive_state`. After a rollback, or while other services on the database are on a newer release, the older release reports each column that the newer one added to a core table as `review`, with `extra column; Migrate does not remove it`, so its `verify` exits 1 and its `apply` refuses. The columns stay. The changelog has [the list for `v0.223.0`, and what to do](../../CHANGELOG.md#if-you-go-back-to-v02230). PostgreSQL and SQLite have different core upgrade paths.

## Bind apply to the deployment build

Apply requires the application's real client. Its registry supplies event and command versions, upcasts, typed values and any aggregate mirror backfill code. The standalone tool can inspect schema files and JSON manifests. A manifest cannot supply these application bindings.

Build a deployment command with the same registry constructor and configuration as the release. For example, a flat generated service with module `example.com/ledger`, using PostgreSQL and requiring no external adapters, can use this `cmd/deploy/main.go`:

```go
package main

import (
    "context"
    "fmt"
    "os"

    ledger "example.com/ledger"
    "github.com/go-apis/loom"
    "github.com/go-apis/loom/cli/migrate"
    "github.com/jackc/pgx/v5/pgxpool"
)

func main() {
    if len(os.Args) < 2 || os.Args[1] != "migrate" {
        fmt.Fprintln(os.Stderr, "usage: deploy migrate <status|plan|verify|apply>")
        os.Exit(2)
    }
    ctx := context.Background()
    pool, err := pgxpool.New(ctx, "") // deployment's PG environment
    if err != nil {
        fmt.Fprintln(os.Stderr, "invalid PostgreSQL configuration")
        os.Exit(1)
    }
    client, err := loom.New(loom.Config{DB: pool, Registry: ledger.NewRegistry()})
    if err != nil {
        pool.Close()
        fmt.Fprintln(os.Stderr, "invalid deployment client configuration")
        os.Exit(1)
    }
    err = migrate.Run(ctx, client, os.Args[2:], os.Stdout)
    pool.Close()
    if err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

For wired projects pass the deployment dependencies to the generated registry constructor. Configure the service's key and blob adapters when required. For SQLite supply the existing file in `Config.SQLitePath` and the service's `SQLiteListIndexes` setting. The bound command takes its database and registry exclusively from the client. Keep credentials in deployment configuration.

```sh
./deploy migrate plan
./deploy migrate apply --confirm
./deploy migrate verify
```

An unconfirmed apply exits nonzero before inspection. A confirmed apply first inspects the target. Review findings produce the full plan and a nonzero exit before any migration. A pending or current catalog runs `Client.Migrate(ctx)` exactly once, including its stored-data compatibility checks. Success triggers a fresh catalog inspection on the same target. Apply prints that plan and succeeds only if it is current. A migration or post-apply inspection error exits nonzero. Earlier steps may already have committed. Reinspect before retrying.

The CLI executes no SQL from manifests or plans and performs no drift repair. Apply runs configured backfills and provisions partitions. For this call it skips immediate series expiry and index removal, preserving existing rows and old partitions. The application’s scheduled maintenance and TimescaleDB retention policies still enforce configured retention. Direct calls to `Client.Migrate(ctx)` keep their existing maintenance behavior. Keep this command separate from service startup.

## Beside a running service

On PostgreSQL, Migrate may run while services dispatch. Each statement of Loom's own schema is a transaction of its own that locks one table, and a column or index that is there already takes no lock. A missing column needs a short exclusive lock on its table, so it waits for the transactions that use the table, and later ones wait behind it. A missing index of Loom's own schema is built with a plain `CREATE INDEX`: **writes to its table wait until the build is done**, those of all services on the database, and reads go on. How long that takes depends on the size of the table, so rehearse it on a copy of production size. The indexes that your schema declares for a `@table` are built concurrently, and hold up no writes.

**Do not repeat Migrate by hand after a deadlock (SQLSTATE 40P01).** It tries the step again itself, up to 10 times, with a growing wait of at most 2 seconds, and keeps the migration lock meanwhile. The wait ends when the context does. If all tries fail, the error gives their number and unwraps to the `*pgconn.PgError`: look for what else locks the tables, such as another tool's DDL. Any other error returns at once.

Loom does not repeat a dispatch that ends in a deadlock, since the caller decides that. None did in the [measurements](../measurements/migrate-deadlocks.md). SQLite has no such error.

## Catalog coverage

- The planner checks core tables, archive storage, dedup blocks, shred epochs, configured indexes, typed tables and series. It compares column names, declared types, nullability, defaults, primary-key order and the event stream uniqueness constraint. SQLite typed tables accept the runtime and generated SQL type spellings. An extra column on a managed table is reported for review. Unrelated tables and undeclared indexes are left alone.
- It checks declared index ownership, access method, keys, sort order, partial predicates and PostgreSQL validity. A same-named index on another service's table needs review. PostgreSQL creates declared typed-table indexes concurrently and can retry an invalid one. Both engines may keep a valid same-named index whose definition differs. Superseded application indexes remain in place. Loom's explicitly retired index names are flagged because Migrate attempts to drop them.
- A missing aggregate mirror may be populated from stored streams. Projection data may need a separate rebuild. **Series data can be the only copy.** Adding a nullable observation field differs from changing identity, converting an existing heap to a retained partitioned table, or changing a field's type. Plan a data-preserving migration for incompatible changes. Review retained series on either engine because Migrate can expire data.
- A registry and a catalog contain no rename history. An added and an extra column may represent a rename. The planner never suggests dropping data, rewriting a column or executing a generated SQL script.

## What a current report leaves open

Catalog inspection cannot establish that Migrate will succeed or that a rollout is safe. It does not validate stored command versions, historical event types, event floors, data/backfill outcomes, privileges, lock waits, disk space or runtime cost. It checks ordinary tables and explicit indexes in the target schema. Triggers, other unique, foreign-key and check constraints, collations on columns, SQLite rowid/autoincrement details and physical storage settings are outside its coverage. Unrecognized or differently rendered index definitions may require review even when equivalent. PostgreSQL identifiers exceeding its 63-byte limit need manual comparison.

On plain PostgreSQL the planner checks partitioned parents, their range key and expected series BRIN indexes. Partition bounds, children and maintenance functions require separate inspection. With TimescaleDB it leaves hypertable conversion and retention policies unverified. SQLite uses a time index and row expiry. None of these checks estimates affected rows.

If Migrate stopped partway through a deployment, inspect again. Earlier steps may already have committed. A plan checks shape, so it can report `current` while an aggregate table is still partly filled. Run Migrate again to finish the fill.

Review the plan for **each service**, rehearse Migrate on a restorable copy, and run the existing deployment migration under the intended role. Migrate still performs its normal locking, schema changes, backfills, index maintenance, series maintenance and stored-data compatibility checks. A plan is a snapshot. Another deployment can change the database before execution.

## Filling a new aggregate table

When `@table` is added to an aggregate that already has streams, Migrate fills the table from them, listing up to 500 streams at a time. `loom_table_fills` has a row for each service and aggregate table:

| Column | Meaning |
| --- | --- |
| `rows_filled` | Rows written by the finished batches of all runs. |
| `started_at`, `updated_at` | When the fill was recorded, and when its last batch finished. |
| `completed_at` | Null until the last batch is done. |

```sql
SELECT service, table_name, rows_filled, updated_at FROM loom_table_fills WHERE completed_at IS NULL;
```

**If Migrate stops partway, run it again.** It passes over the streams whose row is at their last version and loads only the rest. That includes streams that an older build, which does not know the table, wrote after the interruption. A row is replaced only by a later version of its stream, so a command that writes during the fill wins.

The first Migrate after upgrading to a loom that has `loom_table_fills` checks every existing aggregate table once, because an older loom kept no record of an interrupted fill. It loads only streams with no row or with one behind them.

A completed fill is not repeated. To have Migrate check a table again, for example after an old build without the `@table` ran past the migration, delete its row from `loom_table_fills` and run Migrate.

## Turning a record into an aggregate

A record's row is its state. Its events are announcements and need not carry every field a handler wrote. When a `record` is changed to an `aggregate`, a fold of those events alone would lose what they leave out. Declare the former record and how its state maps, and `Client.MigrateRecords` gives each stream a **baseline**: the mapped state, at the version the record's row had. Loads and rebuilds start at the baseline and fold only the events after it.

Set the declaration on the definition before the registry goes to `loom.New`, in the same build that makes the change:

```go
reg := loomgen.NewRegistry(impl)
for _, a := range reg.Aggregates {
    if a.Name == "Account" {
        a.FormerRecord = &loom.FormerRecord{
            StatePII: []string{"email"}, // the record's @pii state fields, opened for Map
            Map: func(record json.RawMessage) (loom.AggregateState, error) {
                var was struct {
                    Owner, Email   string
                    Credit, Balance int64
                }
                if err := json.Unmarshal(record, &was); err != nil {
                    return nil, err
                }
                return &AccountState{Owner: was.Owner, Email: was.Email, Limit: was.Credit, Balance: was.Balance}, nil
            },
        }
    }
}
```

If the aggregate has another name, put the record's in `FormerRecord.Record`. Then, for each service:

1. Take a backup, and stop every build that still declares the record.
2. Run `Client.Migrate(ctx)` with the new build. It adds `loom_baselines`.
3. Run `Client.MigrateRecords(ctx, "Account")`. It answers how many streams it migrated.
4. Start the new build.

Until a stream is migrated, a load or command on it returns a `*loom.RecordNotMigratedError`. It never answers with a partial state.

**The pass is resumable.** It commits one stream at a time. After an error or a restart, run it again: it carries on with the streams that have no baseline. Several clients may run it at once. **A rerun overwrites nothing.** A baseline is written once, and the pass leaves the later events, snapshots and table rows of a migrated stream alone. If an old build wrote a record after its baseline was taken, the pass finishes the others and then returns an error that names it. The aggregate keeps its own state, and you decide what to do with the late write.

**Keep the declaration** for as long as the streams live. `Migrate` refuses a build that drops it while baselines exist.

What to know before you run it:

- `Map` runs once per record. The baseline holds its result as JSON, so a later build must still be able to read those state fields. Unlike a snapshot, it cannot be made again from events.
- A field is sealed in the baseline if the **aggregate** declares it `@pii`. Shredding the stream redacts it there too.
- If the aggregate ran for a while without the declaration, its events may have taken versions that the record's row had already used. The pass stops at such a stream with an error, since a baseline would hide those events.
- No event is appended. Projections and `Watch` are not told of the migration, and `AdoptLoop` does not find a stream that has a baseline but no events.
- `InspectHistory` and `ForkStream` start at the baseline. They refuse a position among the record's own writes.
- The record's row stays in `loom_records`. `DeleteStream` removes it with the baseline, so a rerun does not bring a deleted stream back.
