# Projection waits and type-selective reads on SQLite

`AwaitProjection`, `RunnersBehind`, the ignored-run skip (`ignoredAhead`),
`ReplayProcess`'s read and the `OnRunnerLag` check pick events by type.
On Postgres they bind a `text[]` (`= ANY($n::text[])`, `unnest`). SQLite
cannot bind arrays and has no `bool_or`, `ANY` or `unnest`, so:

- `Client.typeIn(col, n, types)` (await.go) returns the predicate and its
  argument for the store: `col = ANY($n::text[])` with a `[]string` on
  Postgres, `col IN (SELECT value FROM json_each($n))` with a JSON array
  on SQLite. Callers splice the predicate into their SQL and bind the arg.
- `foldedThrough` is now an `EXISTS` over the single checkpoint row
  (`(service, runner)` is the key) instead of `bool_or`. The same SQL
  runs on both stores.
- `RunnersBehind` on SQLite zips the runner and type lists, both sent as
  JSON arrays, by `json_each` key. It then matches a runner's
  `,`-joined types with `instr`.
- `probeCheckpointSQL` already works on SQLite unchanged. The
  advisory-lock call is rewritten to `1`, the casts are stripped, and a Go
  `bool` binds as 0/1. `waits_sqlite_test.go` covers it.

Test: `go test -run TestSQLiteProjectionWaitsAndRunnersBehind .` runs
these statements against event and checkpoint rows stored in a SQLite
file.
