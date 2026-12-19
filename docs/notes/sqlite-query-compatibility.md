# SQLite query compatibility follow-up

Tracking: https://github.com/go-apis/loom/issues/224

Baseline: merged PR #223 (`e300ec2`), released as `v0.149.0`. The failures below predate that PR and were reproduced on the preceding upstream main as well.

## Confirmed SQLite compatibility gaps

Four reproducing tests fail on both the former upstream `3f140eb` and the merged runtime-fix tree. These are pre-existing SQLite backend gaps, not regressions introduced by #223. The runtime/lifecycle work remains a separate change.

### 1. Timestamp keyset pagination repeats rows (highest priority)

Seed three `loom_entities` rows with distinct `updated_at` times. Call:

```go
first, _ := cli.QueryEntities(ctx, "Summary", loom.Query{Namespace: "ns", Limit: 1})
cursor, _ := first[0].Cursor("")
second, _ := cli.QueryEntities(ctx, "Summary", loom.Query{Namespace: "ns", Limit: 1, After: &cursor})
```

The second page repeats the first row. `Row.Cursor` emits an RFC3339 string, but SQLite stores times as integer microseconds; `keysetFilter` binds the cursor as a string instead of a backend-appropriate timestamp.

### 2. Case-insensitive filters emit unsupported ILIKE

`QueryEntities(..., Query{Namespace:"ns", Filters:[]Filter{{Field:"name", Op:"like", Value:"alp"}}})` fails with:

```
SQL logic error: near "ILIKE": syntax error (1)
```

The same shared filter path is used by records; table/series paths also emit ILIKE and need coverage rather than a blind textual rewrite.

### 3. Selected-field queries emit PostgreSQL-only JSON construction

`QueryEntities(..., Query{Namespace:"ns", Fields:[]string{"name"}})` fails with:

```
SQL logic error: no such function: jsonb_build_object (1)
```

Use backend-appropriate JSON construction, preserving JSON types, null/missing-field behavior, and wide selections. PostgreSQL's JSON-object concatenation must not become invalid text concatenation on SQLite.

### 4. All SQLite constraints become unique violations

A NOT NULL violation is currently mapped to PostgreSQL code `23505`, rather than `23502`, with the original diagnostic lost. `translateSQLiteErr` tests only the primary constraint-code byte, so CHECK/FK/NOT NULL errors are conflated with UNIQUE/PRIMARY KEY conflicts. Preserve meaningful diagnostics and only classify actual unique conflicts as such; verify the special `loom_events_stream` constraint mapping too.

## Acceptance

- Real SQLite regressions for all four failures; preserve equivalent Postgres behavior.
- Pagination tests cover complete traversal, no repeated/missing rows, ascending/descending timestamp order, ties, and invalid cursor input.
- Filter and field-selection tests cover document and typed-table queries, nested JSON/scalars/nulls and wide field selections where supported.
- Error tests distinguish UNIQUE/PRIMARY KEY, NOT NULL, CHECK and FK constraints and preserve messages.
- Both declared suites (`test`, `test-sqlite`) plus relevant race checks pass.
- Separate focused follow-up PR; do not re-open the already merged background-runtime PR for these pre-existing query gaps.

The initial audit tests/logs are kept locally in `/tmp/loom-sqlite-audit-jUDbvl/sqlite_review_probe_test.go`, `/tmp/loom-sqlite-audit-results.log`, and `/tmp/loom-sqlite-upstream-results.log`; the follow-up branch should commit permanent regressions and notes so it does not depend on temporary files.
