# December feature verification — 2026-12-20

[Configuration and rollout](../notes/implemented-features.md) · [Original review](../notes/feature-review.md) · [Earlier performance work](runtime-performance.md)

## Live service checks

Chromium loaded the embedded console of a local SQLite service running a
`LampChecks` projection. The Performance page rendered five charts from
live requests. In another run the Issues action streamed a completed
online rebuild: `LampChecks: done · 63 events · position 63/63 · 0 restarts`.

![Performance tab with running projection](runtime/performance.png)
![Online rebuild completed in the Issues tab](runtime/online-rebuild.png)

On PostgreSQL, [the pinned example](runtime/pinned-example.txt) passed both
code generation checks and shipped a 4000-cent order. In a disposable copy,
we replaced the module with this local runtime, added `PaymentView` and
`readBilling` from the rollout guide to the orders schema, regenerated, and
checked the invoice timestamp before and after `RebuildOnline`. The generated
projection returned the same nonzero timestamp after switching at 13/13.
That position is the local log head, not the number of invoices.
[Generated demo output](runtime/payment-replay.txt).

## Measurements

Go 1.26.4, linux/amd64, i9-14900HX. Medians of three samples of each case
on this machine, not production latency predictions. [Raw output](runtime/feature-benchmarks.txt).

| Operation | Baseline | Feature enabled |
|---|---:|---:|
| SQLite: decode 100 wide documents | 3.313 ms (individual) | 2.026 ms (batch) |
| Allocations for those documents | 4,901 | 1,464 |
| SQLite first page | 3.828 ms | 104.85 µs |
| SQLite next page | 3.380 ms | 103.50 µs |
| SQLite timestamp update | 10.86 µs | 13.62 µs |

The list fixture has 1,000 rows. Use `SQLiteListIndexes` only when faster
newest-first reads justify more expensive writes. The entity comparison
includes decoding and does not depend on the optional indexes.

Both GraphQL benchmarks measured **one reader call** per 100-parent page
at 1, 10 and 100 distinct keys, in one compatible group. Single joins
previously needed one call per distinct key. These are instrumented readers,
not database latency measurements. The list case includes GraphQL execution.
Separate store tests check grouped results and SQL statement counts. Larger
pages, multiple namespaces and fallback paths can need more than one query.

## Correctness

- [47 focused passing tests](runtime/feature-tests.txt) include late delivery,
  compaction, foreign replay, budget rejection before resolvers, range reads,
  signing, migration parity and SQL parity for grouped reads. The full suites
  also exercise projection waits and storage range requests.
- Claude identified a possible interleaving between duplicate delivery and
  compaction. The inbox rechecks the durable block inside the transaction
  after acquiring the receipt. `TestForeignInboxConcurrentCompaction` covers
  that interleaving on SQLite and PostgreSQL. `TestDedupCompaction` packs
  599 receipts into 10 blocks, preserves a hole at 28, then accepts and
  remembers the late receipt.
- `TestRebuildOnline` covers append during staging, failure, cancellation and
  erasure during replay. The PostgreSQL test uses a second client without
  notifications to check the durable epoch guard.
- [Package results](runtime/feature-suites.txt) include PostgreSQL, SQLite
  configuration, focused race checks and targeted SQLite tests with the
  PostgreSQL endpoint deliberately unreachable. The full SQLite configuration
  still uses PostgreSQL for tests that explicitly need it. `go vet ./...`
  and `go build -o /dev/null ./cmd/...` passed.
- Remote storage checks used local signing and HTTP test doubles, not live
  cloud buckets. Legacy migration used sanitized fixtures, not customer data.

## Reproduce

Use a disposable PostgreSQL database and run in the Loom checkout:

```sh
export LOOM_TEST_PG='postgres://user:password@localhost:5432/loom_test?sslmode=disable'
go test -count=1 ./...
LOOM_TEST_STORE=sqlite go test -count=1 ./...
go test -race . ./graphql ./legacy ./gblob ./s3blob -count=1 \
  -run 'Test(Foreign|SQLite|RebuildOnline|OnlineRebuild|Dedup|QueryEntityGroups|Perf|Budget|ListJoin|Join|MaxSubscriptions|RateLimit|Throttle|ServeFile|.*Download|Sanitized|Manifest|ParityMismatch|Codec)'
go test ./graphql -run '^$' -bench 'Benchmark(JoinLoader|ListJoinPage)' -benchmem -benchtime=200ms -count=3
go test . -run '^$' -bench 'BenchmarkSQLite(ListIndex|EntityPage)' -benchmem -benchtime=200ms -count=3
(cd ../loom-example && PG_URL="$LOOM_TEST_PG" ./smoke.sh)
```
