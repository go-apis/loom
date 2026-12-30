# SQLite typed tables (@table)

`@table` entities and aggregate mirrors run on SQLite (`Config.SQLitePath`)
with the same API as on PostgreSQL: `Migrate`, `Dispatch` (mirror upsert in
the command's transaction), projection batch folds, `Entity`,
`QueryEntities` (filters, `OrderBy`, `Fields`, keyset `After`), `Rebuild`,
`RebuildOnline` and `Entities`.

- The runtime builds SQLite DDL and SQL from `TableDef.Columns`
  (`table_sqlite.go`); `TableDef.DDL` is not executed on SQLite, so code
  generated for either target works.
- Column storage: `bigint`, `double precision`, `text` native; `boolean`
  0/1; `uuid` canonical text (declared `uuid text`); `timestamptz` integer
  Unix microseconds; `jsonb` JSON text (declared `jsonb text`). Migrate
  also accepts the PostgreSQL type names on tables created from a
  SQLite-targeted `tables_gen.sql`.
- Migrate is additive like PostgreSQL: missing columns are added; a type
  change is reported as drift (drop the table, Migrate, Rebuild). A new
  aggregate mirror is [filled from the log](migrations.md#filling-a-new-aggregate-table)
  in batches, and an interrupted fill resumes at the next Migrate.
- Public typed entity projections can opt into
  [incremental reads](projection-paging.md) after migration. Enable each
  namespace with the application registry and keep its cursor with the
  local rows. Aggregate mirrors have no projection checkpoint and are
  outside incremental paging.
- Declared indexes run with `CONCURRENTLY` and `NULLS FIRST/LAST` removed.
- Filter and cursor values are parsed to the column type (`bigint`,
  `double precision`, `boolean`, `uuid`, RFC 3339 `timestamptz`); an
  unparsable value is an error, as PostgreSQL rejects it. `like` folds
  Unicode case through `loom_lower`, not a database locale.
- Documents are built with `json_object` (`sqliteTableDoc(def)` gives the
  full document over unaliased columns, e.g. `SELECT id, <doc> FROM
  <table> ...`). Timestamps render as `YYYY-MM-DDTHH:MM:SS.ffffffZ`.
- Batch folds read all touched rows in one statement (keys bound as one
  JSON parameter) and upsert each changed row in the same transaction.

## Aggregate versions

On both stores an aggregate mirror has a column the runtime owns,
`loom_version bigint`: the stream version the row's state was folded to
(`table_version.go`). It is not in `TableDef.Columns` or `tables_gen.sql`,
so generated code does not change.

- `Dispatch` writes state and version in one statement, and a list read
  selects both from one row, so `Row.Version` is always that of `Row.Data`.
- `Migrate` adds the column, nullable, then stamps every row that has none
  with the last version whose fold is the state the row holds. That is
  nearly always the stream's head. A row that fell behind its stream keeps
  its state, at the version it stopped at. If no version folds to the row,
  because the fold or the columns changed since it was written, it takes the
  head's state and version together. `updated_at` is kept. The stamp applies
  only while the row has no version, so a command that writes the row
  meanwhile wins, and running `Migrate` again finds nothing left to do.
- A mirror row whose stream has no events is no state of any aggregate, so
  no version is true of it. `DeleteStream` removes the two together; only a
  hand edit leaves one. `Migrate` stamps every other row, then fails naming
  these and leaves them as they are. Delete them or restore their events,
  then migrate again. Until then `Row.Version` is 0 and the gateway serves
  their `version` as null.
- An instance of an older release does not know the column. Two triggers on
  each mirror give its writes the last version in `loom_events`, which its
  transaction has already appended to. A write that carries its version does
  not run them.
