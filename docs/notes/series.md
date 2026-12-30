# Series on SQLite

`Config.SQLitePath` clients now support `series` end to end:
`Migrate`, `AppendSeries`, `RetractSeries`, `QuerySeries`,
`QuerySeriesBuckets` and `MaintainSeries`. The PostgreSQL path is unchanged.
Code is in `series_sqlite.go`, and `series.go` hands off to it when
`c.pool == nil`.

| Concern | PostgreSQL | SQLite |
| --- | --- | --- |
| Migrate | DDL, BRIN or hypertable, `information_schema` diff | `SeriesDef.DDL` (never `PartitionDDL`), a btree index `<table>_time` on the time column, a diff through `pragma_table_info` |
| Column diff | additive; type drift is an error | same: missing columns are added with `ALTER TABLE ... ADD COLUMN`, and a declared type that changed is reported as drift |
| `@retain` | day partitions or a TimescaleDB policy | `DELETE` of rows before UTC midnight minus `RetainDays`, run at Migrate and on every `MaintainSeries` |
| `Config.SeriesRetention` | the same with the override's age, then a `DELETE` of rows older than it, to the second | the `DELETE` alone, to the second |
| Append / retract | `ON CONFLICT DO NOTHING` / row-value `IN` | the same SQL |
| Range read | `to_jsonb(t)` | real columns, assembled into a doc in Go (times as RFC 3339, `jsonb` inline, booleans as booleans) |
| Filters | text value cast by PostgreSQL | value parsed to the column type in Go (RFC 3339 times, ints, floats, bools); a bad value is an error. `like` is `loom_lower(col) LIKE loom_lower(?)` |
| Buckets | `date_trunc`, `array_agg`, `percentile_cont` | UTC bucket starts from `strftime`/`date` (weeks start Monday); count, avg, min, max, last and `percentile_cont`-style interpolation folded in Go from rows streamed in bucket order |

`SeriesAppend` in a `Dispatch` runs the same append SQL on the dispatch's
transaction, on both stores. On PostgreSQL a row on a day with no partition
creates it on that transaction, which locks the series, for readers too, until
the dispatch ends. Maintenance makes `Config.SeriesPartitionAhead` days in
advance, so this is for backfills and rows further ahead.

## Limitations

- Buckets and percentiles are computed in Go. Each bucket's values are
  held in memory only when percentiles are requested.
- `Group` values for non-text dims are formatted by Go
  (`strconv`/RFC 3339), not by PostgreSQL's `::text`.
- With a retention, rows older than the cutoff can still be appended. They
  are removed at the next `MaintainSeries` run. PostgreSQL rejects them
  instead, because their partition is missing.

Tests: `series_sqlite_test.go` runs on real files. It covers migrate and
repeat migrate, idempotent append, retract, namespaces, range, filters and
pagination, every bucket unit, groups, percentiles, an additive column on
a reopened file, drift reporting and retention.
