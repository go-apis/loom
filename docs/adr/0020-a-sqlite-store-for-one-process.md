---
title: "ADR 0020 — a SQLite store for one process"
status: accepted
date: 2026-12-15
summary: Config.SQLitePath runs loom against a single pure-Go SQLite file instead of Postgres, behind the same Storage interface (db.go) every other file in the package already wrote to. Every connection opens WAL plus synchronous=FULL for crash durability; translateSQL rewrites the package's Postgres-dialect SQL into SQLite's at the driver boundary, and a handful of call sites with no SQLite equivalent branch on c.pool == nil instead. Client.Start refuses a generation (Config.Generation, LOOM_GENERATION, or a pending Cloud Run lookup) on SQLitePath, since nothing is reachable to order a second instance against; loom generate refuses a declared index on a jsonb-backed column for a sqlite target, since SQLite has no GIN/containment equivalent. Config.Retention (SQLite only) sweeps ended @loop instances hourly so the one file does not grow forever.
---

# ADR 0020 — a SQLite store for one process

## Context

Every loom service so far assumed Postgres: a pool, a connection string,
a server to run beside the service. Some deployments are one process —
a CLI tool, a single-tenant agent, a demo — with nothing to share a
database with and no appetite for running one. They still want the rest
of loom: the event log, the read models, timers, the loop runner,
durable retries.

Postgres-specific code was reached directly throughout the package:
`pgx.Tx`, `pgx.Row`, `pgx.Rows`, `pgconn.CommandTag` in every file that
touched storage. A second backend needed that abstracted first (ADR-less
groundwork, `db.go`'s `Storage`/`Tx`/`Conn`/`ScanRow`/`Rows`/`CommandTag`
interfaces), before a SQLite implementation could sit behind it without
teaching ~25 files a second dialect each.

Three things a Postgres deployment gets for free have no single-file
SQLite equivalent:

- **A second instance.** `Config.Generation` (or `LOOM_GENERATION`, or a
  Cloud Run revision's createTime) orders this instance against another
  one reading the same store: `loom_instances` (`instances.go`) and
  `election.go`'s lead, which LISTENs on the lease channel for a newer
  follower's ask. A single SQLite file has no second instance to hear
  from, and `election.go`'s lead reaches a `*pgx.Conn` through `Conn()`,
  which a SQLite connection always answers `nil` — the first LISTEN
  with a generation set would panic rather than simply do nothing.
- **A GIN/containment index.** ADR 0011's declared indexes are plain
  btree except for one case: an index naming an array, map, named type,
  file, or bytes field is backed by a jsonb column on Postgres, and
  wants a GIN index for containment, not a btree over the serialized
  text.
- **Unbounded growth being someone else's problem.** A shared Postgres
  database is sized, backed up, and vacuumed by someone whose job is
  exactly that. A single file this package writes and reads by itself
  has no such owner — left alone, it only grows.

## Decision

1. **`Config.SQLitePath` selects the store**, mutually exclusive with
   `Config.DB` (`client.go`: `New` refuses a `Config` that sets neither
   or both). `openSQLite` (`sqlite.go`) opens the file with
   `_journal_mode=WAL`, `_synchronous=FULL`, `_busy_timeout=5000`, and
   `_txlock=immediate` — WAL plus full fsync is the durability guarantee
   (a crash or restart on the same file leaves the log, the outbox, and
   whatever was mid-processing intact, `TestSQLiteOpensDurably`); the
   immediate transaction lock exists because WAL-mode writes from the
   service's own background runners can otherwise collide with a
   deferred read snapshot going stale (`SQLITE_BUSY_SNAPSHOT`), which
   `_busy_timeout` alone does not retry.
2. **One dialect written, two spoken.** Most runtime statements write
   Postgres SQL once. Document list reads explicitly choose store-specific
   JSON/text expressions and timestamp bindings where translation would
   change their semantics (`query.go`, `sqlite_query.go`; follow-up #224). `sqliteStorage`
   (and `sqliteTx`, `sqliteConn`) adapt `database/sql` to the same
   `Storage`/`Tx`/`Conn` interfaces `pgPool`/`pgTx`/`pgConn` already
   implement, and `translateSQL` rewrites each statement at that
   boundary: `$N` placeholders to `?N`, `FOR UPDATE`/`SKIP LOCKED`/
   `CONCURRENTLY` dropped (nothing else in one process ever holds the
   lock they guard against), `pg_advisory_lock(hashtext(...))` to the
   literal a try-lock reports when it always succeeds, `LEAST`/
   `make_interval`/`INTERVAL '1 second'` and friends to their integer-
   microsecond equivalents, `to_regclass` to a `sqlite_master` lookup,
   and every `::cast` stripped. `translateSQLiteErr` maps
   `sql.ErrNoRows` to `pgx.ErrNoRows` and SQLite extended constraint codes
   to `*pgconn.PgError` SQLSTATE categories, preserving the diagnostic.
   Only UNIQUE/PRIMARY KEY violations are `23505`; NOT NULL, CHECK, and
   FOREIGN KEY are distinguished. Only the exact event stream unique key
   is named `loom_events_stream`, so `appendEvents` recognizes an actual
   optimistic version conflict rather than every error on the event table. `now()` and
   `clock_timestamp()` are registered as scalar functions returning a
   plain microsecond integer, process-wide, once, before the first
   connection opens.
3. **A few call sites have no shared statement at all** and branch on
   `c.pool == nil` instead of going through `translateSQL`: claiming a
   due timer or schedule (`timers.go`, `schedules.go`), claiming a due
   look (`looprun.go`, the same select-then-CAS shape the timer claim
   uses, since SQLite rejects the aliased `UPDATE ... FROM ... RETURNING`
   the Postgres claim relies on), pruning stale schedule keys (one
   `DELETE` per key instead of binding a Go slice through `= ANY($N)`,
   which `database/sql` has no equivalent for), the migration lock
   (`db.go`), and a bare `SELECT clock_timestamp()` with no destination
   column to key a type-driven scan off (`sqliteNow`, used by
   `approval.go` and `looprun.go`).
4. **`sqliteDDL` (`sqlite.go`) is `ddl` (`db.go`) folded flat**: every
   historical `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` is already in
   the `CREATE TABLE` it follows, since SQLite's own `ADD COLUMN` cannot
   be made conditional and this is the only shape the schema ever has
   on this path. Identity columns are `INTEGER PRIMARY KEY AUTOINCREMENT`,
   `uuid`/`jsonb` columns are `text`, `bytea` is `blob`, the one boolean
   column is an integer, and `loom_events_at_brin` (a BRIN index, a
   time-range-scan optimization with no SQLite equivalent and no
   correctness role) is omitted.
5. **`Client.Start` refuses a generation paired with `SQLitePath`**
   (`sqliteGenerationRefused`, `election.go`), before any runner starts:
   `Config.Generation` or `LOOM_GENERATION` set to a non-negative value,
   or a pending Cloud Run lookup (`K_SERVICE`/`K_REVISION` set with
   neither given) all name a second instance to order against that a
   single file can never reach. A negative `Config.Generation` (or
   `LOOM_GENERATION`) still turns the election off and runs as one
   instance, as it always could — the refusal is new, the escape hatch
   is not. For the same reason `Start` never launches `listenLoop`
   (gated on `c.pool != nil`): there is no cross-process `LISTEN`/
   `NOTIFY` to speak of with one process and one file.
6. **`loom generate` refuses a jsonb-backed indexed column for a sqlite
   target** (`gen.Config.Target`, `"postgres"` default or `"sqlite"`,
   wired through `loom.yml`'s `target:` key). `sqliteRefusedIndex`
   (`gen/gen.go`) checks every declared index's columns against the
   generated table's column types before writing `tables_gen.sql`:
   an index naming an array, map, named type, file, or bytes field is
   refused by name (table and index), rather than built as something
   that would error, or silently index the serialized text instead of
   what the column means, at `Migrate` time. A `sqlite` target also
   drops `CONCURRENTLY` (no concurrent index build to need it — nothing
   else in one process holds the table open against it) and
   `NULLS FIRST`/`NULLS LAST` (SQLite's parser rejects both outright,
   even when one only restates a column's own default null order) from
   `CREATE INDEX`, and wraps a `now()` column default in parens (SQLite's
   grammar wants a literal or a parenthesized expression, not a bare
   function call — moot either way, since every upsert supplies
   `updated_at` explicitly).
7. **`Config.Retention` bounds the one file's growth** (SQLite only;
   zero, the default, disables it — `runner.go` gates the sweep on
   `c.pool == nil && c.retention > 0`). Every hour (`retentionSweepEvery`,
   `retention.go`), `sweepRetention` finds every `@loop` instance whose
   look has finished for good (no `loom_loop_due` row left —
   `looprun.go` deletes it once nothing is left to act on) and whose
   last event is older than `Config.Retention`, and deletes its events,
   snapshot, waits (`loom_approvals`, `loom_agents`), timers, and
   journal (`loom_effects`) rows in one transaction per instance. A live
   instance, a parked one, or one that ended within the window is left
   alone. SQLite reuses the freed pages, so repeated add-and-remove
   rounds stop growing the file rather than only ever adding to it.
   Postgres deployments ignore `Config.Retention`: there is no single
   pool connection to run this alone on across a scaled-out service, and
   nothing here a TimescaleDB-style retention policy would already need
   to do differently.

## Consequences

- `TestSQLiteOpensDurably` (`sqlite_test.go`) covers the WAL/fsync
  durability claim directly; `internal/e2e/sqlite_restart_test.go`'s
  `TestAServiceRestartsOnItsSQLiteFile` covers it end to end — a service
  stopped and restarted on the same file keeps its loop looking at a
  live instance, a due timer fires exactly once across the restart, and
  a durably-retried reaction's journaled effect is not repeated.
- `TestSQLiteRefusesWhatItCannotDo` (both `sqlite_config_test.go`, the
  runtime's `Client.Start` refusal, and `gen/sqlite_ddl_test.go`, the
  generator's jsonb-index refusal) covers every refusal path named
  above: `Config.Generation`, `LOOM_GENERATION`, a pending Cloud Run
  lookup, and the negative-generation escape hatch that still runs.
- `TestSQLiteRetentionRemovesOnlyEndedInstances` (`retention_test.go`)
  covers the sweep: an ended instance past the window loses its rows
  across every table the decision lists, while a live, parked, or
  recently-ended one keeps them.
- `gen/sqlite_ddl_test.go`'s `TestSQLiteDDLRunsOnThePureGoDriver` runs
  the generated SQLite DDL against the real `modernc.org/sqlite` driver,
  not just a string comparison, so a dialect difference the regex rules
  miss is a failing test, not a runtime surprise.
- A SQLite deployment is always one instance. Scaling a service past
  one process means moving it to `Config.DB` — there is no migration
  path from a SQLite file to a shared Postgres database here, and none
  is planned: the two are different deployments, not two sizes of one.
- `CopyFrom` on SQLite is row by row (`sqliteTx.CopyFrom`), same cost as
  any other write; there is no bulk-load path worth one for a store a
  single process holds.
