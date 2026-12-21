# Local event-store scale harness

Run from the repository root. The CLI is the Go test binary. Its default integration workload writes 48 events with four concurrent stream writers and two Loom replicas. Larger workloads require explicit flags. Use `-count=1` to execute a fresh run and `-v` to see measurements and skips.

```sh
export GOCACHE=/tmp/loom-size-gocache GOPROXY=off GOSUMDB=off GOTELEMETRY=off
export TMPDIR="$(mktemp -d /tmp/loom-scale.XXXXXXXX)"
go test . -run '^TestRoadmapScale' -count=1 -v
go test . -run '^$' -bench '^BenchmarkScaleAppend$' -benchtime=20x -benchmem -count=1
```

SQLite uses a new file in a private test directory for each subtest and benchmark case. PostgreSQL requires an explicit `LOOM_TEST_PG` pointing to an administrative database on a local test server (loopback or Unix socket) with database-creation privileges. The existing `checkpointPG` helper creates a uniquely named disposable database and drops it during cleanup. Replicas open independent pools in that disposable database. All workload DDL, writes and reads run there. The harness takes no application DSN or existing SQLite path. An absent DSN or unreachable server yields a PostgreSQL skip. Check both PostgreSQL subtest lines for PASS when collecting live validation.

To select a store, use the subtest name. These examples run the 128-client case and request the million-event scenario, respectively.

```sh
go test . -run '^TestRoadmapScaleRun$/SQLite$' -count=1 -v \
  -scale.events=4097 -scale.clients=128 -scale.replicas=4
go test . -run '^TestRoadmapScaleRun$/PostgreSQL$' -count=1 -v -timeout=2h \
  -scale.events=1000000 -scale.clients=128 -scale.replicas=4 -scale.batch=32
```

| Flag | Default | Accepted values |
| --- | ---: | --- |
| `-scale.events` | 48 | At least 3 per writer, at most 1,000,000 total |
| `-scale.clients` | 4 | Replica count through 1,024 |
| `-scale.replicas` | 2 | 2 through 32 |
| `-scale.batch` | 32 | 1 through 256 events in one transaction, capped at phase boundaries |

## What a run exercises

1. Each writer owns one deterministic stream. Three synchronized phases distribute the exact requested total, including remainders. All replicas first write schema v1. Even-numbered replicas reopen with a v2 registry for the middle third of each stream. The other replicas upgrade for the last third. The v1 JSON field is `legacy` and the v2 field is `value`. Both carry the writer and stream version. Global commit order varies with scheduling.
2. Writes use Loom's transactional event append path. Each stream's first event is backdated by 48 hours. A one-day archive policy moves that event into the real local SQL archive. The test checks the archive count and joins the archive and event tables to verify persisted cold rows before closing every writer pool.
3. A fresh v2 client pages through `QueryLog`. After the first page the harness closes its database handle, requires the next read to fail, and opens another client at the last accepted global sequence. Every returned row must advance the cursor and match the expected stream, stream version, schema version, event type, namespace and exact JSON fields and values. Each stream must reach its planned length. A final `Load` folds archived and hot history through the v1-to-v2 upcaster and checks the decoded sequence, fold count, last value and aggregate version.
4. The negative integration test reads separately seeded rows with incorrect payload values, field sets, stream versions and schema versions. The bounds test covers invalid settings and uneven workload sizes.

The replicas and rollout are in-process simulations. The writers are concurrent goroutines sharing replica pools, with one SQLite connection or up to two PostgreSQL connections per replica. Database operations, connection closure, restart of client objects, archive compression, reads and folds are real. Separate binaries, command dispatch, background runners, database-server crashes, network partitions, cloud archives and recovery of in-flight transactions are outside this measurement. The reader retains its cursor in memory across reconnects.

## Measurements

Append throughput divides committed events by wall time across the three writing phases. Append latency covers one transaction, including connection and lock waits. Read throughput divides verified events by the sum of nonempty page query times. Read latency covers one such query, including archive inflation. Migration, replica replacement, archiving, row assertions, the terminal empty page and final folds are outside those rates. Percentiles use nearest ranks. Two replay pages give only two latency observations.

Observed on Linux/amd64, Intel Core i9-14900HX, Go 1.26.4, SQLite, batch limit 32. Each row describes one run.

| Events / writers / replicas | Phase | Operations | Events/s | p50 | p95 | p99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 48 / 4 / 2 | Append | 12 | 924.6 | 8.86 ms | 17.46 ms | 17.46 ms |
| 48 / 4 / 2 | Replay | 2 | 41,797 | 0.446 ms | 0.703 ms | 0.703 ms |
| 4,097 / 128 / 4 | Append | 384 | 1,751.6 | 381.64 ms | 844.17 ms | 880.88 ms |
| 4,097 / 128 / 4 | Replay | 17 | 354,243 | 0.497 ms | 1.679 ms | 1.679 ms |

`BenchmarkScaleAppend` writes the same 16 events per iteration with and without grouping them into one durable transaction. It checks the persisted event count after timing. The table gives one 20-iteration SQLite measurement.

| Events/op | Commits/op | ms/op | B/op | allocs/op |
| ---: | ---: | ---: | ---: | ---: |
| 16 | 16 | 49.29 | 93,399 | 1,706 |
| 16 | 1 | 3.76 | 60,778 | 1,114 |

The million-event case was not executed. Both PostgreSQL integration subtests skipped in this sandbox because no local test DSN was configured. The measurements above cover SQLite only.

## PostgreSQL append pipelining

Native PostgreSQL transactions send a multi-event append as ordered pgx
batches of up to 128 inserts and 1 MiB of variable-width input per batch.
A larger individual event goes through the single-insert path. This bound
limits the additional buffering for pipelining, not the size of a command
or the total memory used by pgx. SQLite, custom transaction adapters and
single-event appends still use individual inserts. No migration or flag is
needed. Query instrumentation using pgx should implement `BatchTracer` as
well as `QueryTracer` to see pipelined inserts.

The service log lock is still held through commit. This reduces time spent
waiting for individual insert responses under that lock; it does not allow
writers to commit out of global sequence order, coalesce separate commands,
or eliminate waits for a connection. Each statement still returns its own
sequence and a stream conflict still identifies the failing version.

To compare the portable path (`native=false`) and native pgx on a disposable
local PostgreSQL database, configure `LOOM_TEST_PG` as above and run:

```sh
go test . -run '^$' -bench '^BenchmarkPGAppend$' -benchtime=30x -count=3 -benchmem
```

Each iteration commits one transaction. The benchmark checks the stored
row count after timing. On one local PostgreSQL 17.12 run with durability on,
32 events took a median 16.13 ms on the portable path and 4.21 ms pipelined.
Bytes allocated per transaction rose from about 69,000 to 104,000. The host
was also running a separate load test. Use the concurrent scale run above to
measure lock and pool contention, not this single-writer sample.

## Repeated page reads on one database

`BenchmarkReplayPage` uses the root Go test binary and the same isolated database helpers as the scale harness. Set the Go environment and private `TMPDIR` as above. For PostgreSQL, set `LOOM_TEST_PG` to the local test server before running these commands. Substitute `SQLite` for `PostgreSQL` to use a temporary SQLite file.

```sh
go test . -run '^TestRoadmapPagesResultBuffer$/PostgreSQL$' -count=1 -v
go test . -run '^$' -bench '^BenchmarkReplayPage$/PostgreSQL' -benchtime=100x -count=1 -benchmem -v
```

Check for both PostgreSQL benchmark result lines. The helper skips PostgreSQL when the local test server is unavailable. With a fixed iteration count, read the log lines with `pages=100` for each case. Go also prints its one-round calibration with verbose output.

Each store gets two streams of 1,001 events in a single database. One stream is entirely hot. In the mixed stream, versions 1, 9, 17 and every eighth version thereafter have compressed payloads in the local SQL archive. Setup checks the persisted archive rows. After one untimed warm-up read per case, each round reads the first 8, 100 and 1,000 events of each stream, rotating the starting case by one position per round. The ordinary append-growth baseline (`presize=false`) and QueryLog’s bounded buffer growth (`presize=true`) use the same client, SQL, scan and payload decoding path. Both read the same fixture. The public API always uses bounded growth.

- Each case logs nearest-rank p50, p95 and p99 of wall time around the read, including fetching, scanning and SQL archive inflation. Events/s divides verified events by summed query time. Every returned row must match the planned global sequence, stream, version, schema, event type, namespace and complete JSON object.
- Allocs/page and B/page are mean process-wide Go allocation deltas around the reads. They can include background goroutines and exclude database-server allocations. The standard benchmark line covers one round of six pages and 2,216 events. Migration, population, archive work, validation and metric reporting are outside query timing.
- These are serial, repeated prefix reads with small JSON payloads. Results describe the supplied page sizes, archive mix, host and cache state. The probe does not reset caches or collect server plans, I/O or wait statistics. With fewer than 100 samples, p99 is the largest observation. Record the sample count, database and Go versions and concurrent load when comparing runs. The measured differences alone do not identify the cause of latency variation.

QueryLog keeps its existing default of 100 rows for a nonpositive limit and caps larger requests at 1,000. An empty page still returns a nil slice. Requests for at most eight rows reserve their limit on the first successful row. For larger requests the result grows on demand through the first eight rows, then reserves up to four times the filled capacity at each growth step, capped by the effective limit. A one-row tail on a 1,000-row request therefore retains a one-row buffer.

One Linux/amd64 SQLite run on an Intel Core i9-14900HX produced the following 1,000-row page measurements, with 100 samples per case.

| Payloads | Buffer growth | p50 (ms) | p95 (ms) | p99 (ms) | Allocs/page | B/page | Events/s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Hot | Ordinary append | 2.89 | 5.21 | 10.50 | 18,462.9 | 1,305,546 | 308,484 |
| Hot | Bounded | 2.24 | 4.31 | 7.27 | 18,459.0 | 1,019,855 | 396,385 |
| Mixed | Ordinary append | 6.59 | 11.44 | 15.99 | 19,969.4 | 6,477,387 | 140,919 |
| Mixed | Bounded | 5.90 | 10.10 | 17.12 | 19,965.1 | 6,191,625 | 153,873 |

On a local PostgreSQL 17.12 server with durable writes enabled, three sets of 100 reads per case gave these median results for 1,000 rows. Percentiles are medians of the three per-run percentiles, not pooled.

| Payloads | Growth | p50 (ms) | p95 (ms) | B/page |
| --- | --- | ---: | ---: | ---: |
| Hot | Ordinary append | 2.19 | 2.69 | 1,152,179 |
| Hot | Bounded | 2.14 | 2.57 | 866,509 |
| Mixed | Ordinary append | 3.65 | 4.31 | 6,310,403 |
| Mixed | Bounded | 3.57 | 4.41 | 6,024,617 |

The mixed archive workload used substantially more memory and time even after reducing slice growth. The lower bytes per page did not consistently improve tail latency. Use matching page sizes and archive mixes for comparisons.
