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

## Follow-up implementation

The follow-up branch fixes the document-backed public `QueryEntities` and
`QueryRecords` paths, without changing the PostgreSQL SQL shapes or public
cursor format:

- Bind timestamp cursors as `time.Time` on SQLite, so the driver converts
  them to the same Unix-microsecond INTEGER as the column. Reject invalid
  timestamp strings and NULL timestamp boundaries before executing SQL.
- Use explicit NULLS LAST and textual JSON scalar expressions for custom
  ordering. Preserve raw numeric tokens (decimal scale, exponent spelling,
  and large integers), so `Row.Cursor` and SQL compare the same value.
- Use Unicode lowercasing plus SQLite LIKE with PostgreSQL-style backslash
  escapes. `%` and `_` remain SQL wildcards; values stay bound parameters.
  Unicode lowercasing is locale-independent on SQLite, whereas PostgreSQL
  ILIKE follows the database locale; locale-specific equivalence is not
  promised.
- Construct selected JSON with chunked `json_set`, preserving nested JSON,
  booleans, explicit/missing nulls, large numbers, and duplicate selections.
  Scan SQLite TEXT expressions and stored BLOB documents through `[]byte`.
- Materialize the filtered/ordered/limited page before constructing
  selected JSON. Repeat the ordering outside the CTE rather than relying
  on incidental materialization order.
- Classify native extended constraint codes as UNIQUE/PRIMARY KEY `23505`,
  NOT NULL `23502`, CHECK `23514`, FOREIGN KEY `23503`, or generic integrity
  violation `23000`. Keep the original diagnostic. Recognize only the exact
  event stream unique key as `loom_events_stream`, not the global primary
  key or every constraint on the events table.

### Timing benchmark

`sqlite_query_bench_test.go` contains public-read timings and a controlled
comparison of the two valid SQLite projection shapes. On the same local
1,000-row fixture, selecting 151 fields for a 25-row page:

| Prebuilt SQL shape | Three samples |
| --- | --- |
| JSON construction before top-N LIMIT | 1.287–1.336 s/op |
| Materialize page, then construct JSON | 35.99–36.19 ms/op |

The median improvement is about **36×** on this fixture. This compares two
working SQL shapes in this branch, **not** the released broken field query;
it is not a production latency guarantee. Fixture setup/writes are outside
the timed iterations. Reproduce with:

```sh
go test . -run '^$' -bench 'SQLiteDocumentQueries/projection_shape' -benchmem -benchtime=1s -count=3
go test . -run '^$' -bench 'SQLiteDocument|DocumentQuerySQL' -benchmem
```

## Remaining SQLite boundaries

- **Typed tables and series are a separate gap**, tracked in
  [#225](https://github.com/go-apis/loom/issues/225). A fresh SQLite client
  registering a typed table fails `Migrate` on `information_schema.columns`;
  registering a series fails on `pg_extension`. These were reproduced,
  rather than inferred from a string search. The generated SQLite DDL
  test alone does not prove Client.Migrate or runtime query/batch support.
  Typed/series `ILIKE`, `to_jsonb`, JSON constructors, batch SQL, and schema
  introspection need an end-to-end port, not a blind SQL-text replacement.
- Default document reads still sort candidates without a dedicated
  `(service, namespace, type, updated_at, id)` list index in `sqliteDDL`.
  Custom document ordering and substring LIKE also scan candidates. The
  new benchmarks measure those paths; consider matching indexes after
  measuring representative read/write workloads rather than adding all
  speculative indexes to every embedded database.
- PostgreSQL normalizes JSON numbers on storage; SQLite preserves their
  original lexical representation here. Document ordering is textual on
  both backends, not numeric ordering. Locale and JSON normalization can
  therefore affect ordering across stores even though each store's cursor
  traversal must remain internally consistent.
- SQLite remains one process/file, with no cross-instance LISTEN/NOTIFY or
  generation coordination. These query fixes do not change Cloud Run's
  CPU allocation, instance lifetime, or durable-volume requirements.

## Acceptance

- Real SQLite regressions for all four failures; preserve equivalent Postgres behavior.
- Pagination tests cover complete traversal, no repeated/missing rows, ascending/descending timestamp order, ties, and invalid cursor input.
- Filter and field-selection tests cover supported document queries, nested JSON/scalars/nulls and wide field selections; unsupported typed-table/series paths remain explicitly tracked in #225.
- Error tests distinguish UNIQUE/PRIMARY KEY, NOT NULL, CHECK and FK constraints and preserve messages.
- Both declared suites (`test`, `test-sqlite`) plus relevant race checks pass.
- Separate focused follow-up PR; do not re-open the already merged background-runtime PR for these pre-existing query gaps.

Permanent regressions are committed in `sqlite_query_compat_test.go`,
`query_compat_test.go`, `sqlite_query_unit_test.go`, and
`sqlite_constraint_test.go`. The initial regressions were committed and run
red before implementation; numeric precision got its own additional red
regression. Fixtures use fixed microsecond timestamps and no sleeps.
PostgreSQL parity cases skip without a server; SQLite always runs.

## Local validation results

The follow-up implementation passed:

- Full PostgreSQL suite: `go test ./... -count=1 -timeout 10m` with an
  isolated PostgreSQL 16 test server.
- Full SQLite suite: `LOOM_TEST_STORE=sqlite go test ./... -count=1 -timeout 10m`.
- Focused query, constraint and SQL-shape tests: **223 passing
  tests/subtests, no skips**, with both real backends.
- `go test . ./graphql ./gpub ./loomtest -race -count=1 -timeout 5m`.
- SQLite document-query regressions repeated **10 times under race**.
- `go vet ./...`, `go build -o /dev/null ./cmd/...`, benchmarks, and
  `git diff --check`.

These are local results, not a signed Runsheet/node attestation. PR
[#226](https://github.com/go-apis/loom/pull/226) was initially left draft
because the Mesh session could not refresh while its endpoint DNS lookup
failed. At the maintainer's request, the signed-node prerequisite has since
been removed: Codex runs and reports both suites and relevant checks locally.
GitHub PR CI is not a replacement requirement. See `AGENTS.md` and the latest
amendment to [ADR 0001](../adr/0001-ci-and-release-tagging.md). Node validation
is optional; existing push-to-main CI and release tagging are unchanged.
