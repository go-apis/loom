# Runtime performance — 2026-12-20

[Benchmark screenshot](runtime/benchmarks.png) · [Raw baseline](runtime/before.txt) · [After](runtime/after.txt) · [Index experiment](runtime/index.txt) · [Tooling & joins](runtime/extras.txt) · [Live SQLite console](runtime/console.png) · [PostgreSQL order flow](runtime/example.txt) · [Feature review](../notes/feature-review.md)

## What changed

- **MemoryBus**: publish takes a fixed-length view under the read lock.
  Subscribe appends; unsubscribe creates a new array rather than changing
  entries an in-flight publish can see. This shifts copying to removals, a
  tradeoff for stable subscriber sets. The benchmark counts actual handler
  invocations, not subscription churn or an external broker.
- **SQLite**: repeated parameterized statements no longer run 11 regular
  expressions every time. A process-wide 256-slot cache checks exact SQL
  equality, replaces collisions, and bypasses inputs or outputs over 4 KiB.
  At most 2 MiB of SQL text plus overhead; no bind values, rows, prepared
  handles or connections are cached. The 1,024-shape rotation deliberately
  stresses misses. `uncached_read` measures the original rewrite directly.
- **Both SQL builders**: render selected document fields into one sized
  buffer. The field grammar, parameter bindings, metadata exclusions and
  50-pair SQL chunk boundaries are unchanged. This measures **building**
  the query separately from executing it. No public API, durability or
  database schema change.

## Comparison

Go 1.26.4, Linux/amd64 (WSL2), Intel Core i9-14900HX, `GOMAXPROCS=4`.
Baseline is `79dce56` with the same benchmark harness, compiled before the
runtime edits. Six samples per variant, 200 ms minimum per case, alternating
which binary ran first each round. Medians below; lower is better. File-based
SQLite used Loom's normal WAL and full sync. PostgreSQL 17.12 ran locally in
Docker with a fresh database per store run. Compare **within** a backend;
PostgreSQL includes a localhost round trip. These are local measurements,
not production latency guarantees.

| Timed operation | Baseline | After | Time change | Allocs/op |
|---|---:|---:|---:|---:|
| Bus publish · 1 subscriber | 32.88 ns | 15.53 ns | -52.8% | 1 → 0 |
| Bus publish · 8 subscribers | 84.78 ns | 50.14 ns | -40.9% | 1 → 0 |
| Bus publish · 64 subscribers | 500.00 ns | 343.85 ns | -31.2% | 1 → 0 |
| SQLite load · 1 event | 60.16 µs | 22.69 µs | -62.3% | 101 → 61 |
| SQLite load · 25 events | 97.46 µs | 61.93 µs | -36.5% | 394 → 354 |
| SQLite load · 100 events | 237.22 µs | 192.32 µs | -18.9% | 1297 → 1257 |
| SQLite log · 1 event | 73.65 µs | 27.44 µs | -62.7% | 117 → 80 |
| PostgreSQL SQL build · 151 fields | 42.35 µs | 18.47 µs | -56.4% | 487 → 19 |
| SQLite SQL build · 151 fields | 52.47 µs | 19.42 µs | -63.0% | 647 → 27 |
| SQLite dispatch + commit | 4.68 ms | 5.12 ms | +9.6% | 374 → 209 |
| PostgreSQL dispatch + commit | 5.55 ms | 5.39 ms | -2.8% | 196 → 196 |
| SQLite translation only · repeated | 22,157.00 ns | 18.01 ns | -99.9% | 39 → 0 |
| SQLite translation only · rotating | 24.07 µs | 22.86 µs | -5.0% | 39 → 40 |

`benchstat` found clear changes for the populated bus, repeated SQL,
wide SQL generation and 1/25-event SQLite reads (p=0.002 each). No
statistically clear timing change for the 100-event SQLite loads
(p=0.093), full SQLite document queries, rotating SQL, row cursors or
PostgreSQL store operations. **No dispatch speedup established**: SQLite
median +9.6% (p=0.394) despite lower allocations; PostgreSQL −2.8%
(p=0.937). The cache miss path can cost extra allocations. A hot
translation hit does not make SQLite execution itself nanosecond-scale.

Five runs reported a late PostgreSQL `log notify failed` warning on pool
teardown across the two versions: the asynchronous notifier outlived the
benchmark's database pool. The commands committed and all timed read
checks passed. This benchmark does **not** verify remote wake delivery;
use `BenchmarkBackgroundRemoteWatch` for that.

## Index experiment — not enabled by default

On a disposable 1,000-document SQLite fixture (151 numbered fields plus
name and rank, ties in `updated_at`), measured 25-row public reads and
single-row timestamp changes with and without an index on
`(service, namespace, entity_type, updated_at DESC, id DESC)`.
Six samples per case, 250 ms minimum. The write loop rotates through all
1,000 IDs inside one transaction, rolled back afterwards: this isolates
index maintenance and **does not** measure committed write latency.

| Operation | Default | With index |
|---|---:|---:|
| First page | 3.795 ms | 89.88 µs |
| Next page (keyset) | 3.554 ms | 98.04 µs |
| Update timestamp | 11.76 µs | 17.09 µs |

The roughly 42× first-page improvement comes with ~45% more time per
update. Consider an optional list index for read-heavy deployments after
measuring their data distribution, file size and write mix. This isn't a
result for custom order fields, all-namespace reads, or substring filters.

## Coverage and reproduction

41 new cases across seven benchmark families: MemoryBus (4), SQLite
translation (5), row cursors (3), SQLite list index (6), the two-store
runtime (14), multi-file schema parse/render (6) and GraphQL joins (3).
The existing document SQL and public-query benchmarks also serve as
controls. `BenchmarkStore` uses the real generated `solo` registry. Load
replays fixed 1/25/100-event streams without snapshots. Log reads check
row count and final version. Dispatch commits to fresh IDs; total table
size grows, WAL checkpoints and fsync can dominate. No `Client.Start`
workers run. The join benchmark uses a counting reader, not database I/O:
100 parents with 1, 10 or 100 distinct IDs caused 1, 10 or 100 lookups.
Schema render includes validation and gofmt but not disk I/O or compilation.

Run from the Loom Go module. Set `LOOM_TEST_PG` to a **test** admin DSN
that can create and drop databases. Without a reachable server the
PostgreSQL helper skips; check for `BenchmarkStore/postgres` output.

```sh
export GOMAXPROCS=4
go test . -run '^$' -bench 'MemoryBusPublish|SQLiteTranslate|RowCursor|DocumentQuerySQL' -benchmem -benchtime=200ms -count=6
go test . -run '^$' -bench SQLiteListIndex -benchmem -benchtime=250ms -count=6
go test . -run '^$' -bench 'SQLiteDocumentQueries/^(newest|one_field|wide_fields)$' -benchmem -benchtime=200ms -count=6
go test ./internal/e2e -run '^$' -bench '^BenchmarkStore$' -benchmem -benchtime=200ms -count=6
go test ./gen ./graphql -run '^$' -bench 'SchemaPipeline|JoinLoader' -benchmem -benchtime=200ms -count=3
benchstat docs/measurements/runtime/{before,after}.txt
```

The stored comparison used `go test -c` for each revision and ran each
binary once per round (`-test.count=1`), rather than grouping samples by
revision. The index and tooling files are separate runs. An early,
non-interleaved pass showed timing drift even on unchanged controls, so
it is not used to attribute improvements.

## Checks and limitations

- `go test ./... -count=1` and `LOOM_TEST_STORE=sqlite go test ./... -count=1`
  passed against a reachable PostgreSQL server. The latter flag alone does
  not disable PostgreSQL helpers. A separate no-server run also passed
  with `LOOM_TEST_PG` pointing at a nonexistent Unix socket (the default
  localhost port timed out, so that attempt was stopped). PostgreSQL-only
  tests skip in that mode. No Pub/Sub emulator or TimescaleDB was provisioned.
- `go test -race . -run 'MemoryBus|SQLite|DocumentQuery|DocumentSelection|Allocs' -count=1`
  passed, as did three repeats of the snapshot/cache/selection and allocation
  tests under race. `go vet ./...`, `go build -o /dev/null ./cmd/...` and
  `git diff --check` passed. No production or migration benchmark used
  an existing application database.
- The three allocation guards failed on the pre-change runtime, then
  passed. For 151 selected fields without a cursor the original test
  measured 481 allocations (PostgreSQL) and 640 (SQLite); the guard is
  under 100. Bus publish with one subscriber and repeated SQL translation
  now pass zero-allocation checks. The separate SQL benchmarks include
  a keyset cursor, so their allocation counts differ.
- Claude independently inspected the implementation, including the
  snapshot, cache and SQL builder, and reported no blockers. The local
  checks above were run separately. Coverage includes replacement during
  publish, spare-capacity append, concurrent SQL collisions, oversized
  statements, and SQL equivalence around the 50-pair boundaries.
- The [console capture](runtime/console.png) is from Chromium against the
  local HTTP handler after dispatching `LightLamp` and three `CheckLamp`
  commands on SQLite. `Load` returned version 4 and checks 3. The
  [PostgreSQL transcript](runtime/example.txt) pairs a direct event-log
  query with the upgraded demo in a disposable copy, not the checked-in
  example's old runtime.
- These pass results apply to **Loom**, not the legacy library. Unmodified
  `eventsourcing` failed `TestEventRegistry/Should_Fail_AddEvent` with a
  nil-pointer panic; `es/providers/stream/apub` also lacked AWS profile
  `Test`. The example has no Go test cases. Both companion trees are unchanged.
