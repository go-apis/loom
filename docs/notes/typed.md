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
  aggregate mirror is backfilled from the log.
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
