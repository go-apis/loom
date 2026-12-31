# The release candidate after v0.223.0

What was run on commit `abdd10133cd97fe7a2bc8750076c15a45bd0a6df` on 2026-12-26, and
what came of it. The change that adds this directory adds no production code. Nothing
was published, merged or tagged.

**Result:** the last run of each suite passes on both stores, with and without `-race`,
and no data race was reported. A v0.223.0 store migrates on both, and both builds work on one
PostgreSQL database at the same time. No benchmark shows a loss. There are
[two findings](#findings) for the maintainer, and neither is fixed here. Both have been fixed since.

## Suites

A Go program connected to the server that `LOOM_TEST_PG` names before the runs and was
answered `Live PostgreSQL 18.6`. No test was skipped for want of PostgreSQL.

| Suite | Tests passed | Failed | Skipped | With subtests, passed | Skipped |
| --- | --- | --- | --- | --- | --- |
| PostgreSQL | 1,017 | 0 | 7 | 4,132 | 7 |
| PostgreSQL, `-race` | 1,017 | 0 | 7 | 4,132 | 7 |
| SQLite | 1,017 | 0 | 7 | 3,166 | 7 |
| SQLite, `-race` | 1,017 | 0 | 7 | 3,166 | 7 |

Each is `./...`, 36 packages with tests ([counts by package](results/suites.txt)). The
PostgreSQL suites also run the SQLite subtests.

```sh
export LOOM_TEST_PG=...
sh docs/measurements/release-candidate/suite.sh OUT/pg
sh docs/measurements/release-candidate/suite.sh OUT/pg-race -race
LOOM_TEST_STORE=sqlite sh docs/measurements/release-candidate/suite.sh OUT/sqlite
LOOM_TEST_STORE=sqlite sh docs/measurements/release-candidate/suite.sh OUT/sqlite-race -race
```

(`suite.sh` has since been changed to name the tree of the code that it tests, and to run before a commit.)

`suite.sh` runs what `go test ./... -count=1` runs, but with the root package and `internal/e2e` in
shards side by side, and checks that every listed test of those two gave a result. In one
command they take more than the 10 minutes that a command could take here. The `-race`
suites were spread over several calls (`JOBS`), as below. Temporary files were in memory (`TMPDIR` in `/dev/shm`).

The same 7 tests are skipped in each:

| Test | What it needs |
| --- | --- |
| `TestPubSubBus`, `TestPubSubPush`, `TestPubSubRedeliversWhatAnOlderBuildHandsBack` | `PUBSUB_EMULATOR_HOST` |
| `TestSeriesHypertable`, `TestSeriesCompressAndRollup` | TimescaleDB |
| `TestPodmanIntegration` | a disposable Podman service |
| `TestContainerScale` | its container harness |

So Pub/Sub, TimescaleDB, Podman and the container scale run were **not** tested.

### Runs that did not pass

- **The first sharded PostgreSQL run had one failure**, `TestClientCloseTimeout/sqlite/during_Start`:
  the first finding below. The table has the full run after it.
- Before that, a single `go test ./... -count=1` was cut off at 595 s with 467 of the root
  package's 468 tests done. None had failed.
- An attempt at the `-race` suite in 12 shards was void: the server ran out of its 180
  connections ("too many clients"), and four shards reached their time limit.
- The PostgreSQL `-race` result is put together from several calls. 38 tests were cut off by
  the time limit, while other work kept the machine at a load of 75 to 110, and 3 failed there on a deadline or
  a wait: `TestSQLiteBackgroundStartupAndLocalWatch`, `TestBatchDispatch` and
  `TestEffectSettlesAfterContextCancelled`. All 41 passed when run again (`JOBS=again`).
  One more call was thrown away, because a mistake in the script ran the root package twice at once.
  `TestListenerRefreshesOnConnectAndDiscardsSessionOnCancel` failed in both copies there, and
  `TestSQLiteBackgroundStartupAndLocalWatch` in one. Both pass in the results above.
- Those 41, and the SQLite `-race` shards but the first three of the root package, were built with
  `-gcflags=all=-d=checkptr=0`. `-race` also turns on checks of unsafe pointers,
  which took some 60% of the time in the SQLite library. The race detector is not affected.

## Upgrade from v0.223.0

[`testdata/compat`](testdata/compat) is a service with snapshots, a `@pii` field, timers, a schedule and
an `@retry` process. It is built against each version. [`upgrade.sh`](upgrade.sh)
runs the builds and checks what they leave ([full output](results/upgrade.txt)).

**One after the other, on SQLite and PostgreSQL.** v0.223.0 fills the store, and is killed with
SIGKILL while it fires a timer. That leaves 20 snapshots, 5 dead letters, 3 waiting retries and
22 timers, one of them claimed. Then, on both stores:

- `Migrate` changes no value in any of the 40 tables, and can be repeated.
- Every stream folds to the right state, also one whose old snapshot was spoiled on purpose. The
  next due write and `BackfillSnapshots` replace the old snapshots.
- The 20 timers that came due fire once each. The one for tomorrow waits. Rows that the killed
  process had claimed keep the end of their lease. To save 5 minutes the script then
  moves that into the past, and they fire.
- The waiting retries are listed and succeed. An old dead letter is redriven, and two are dismissed.

**Both at once, on PostgreSQL.** The candidate migrates under a running v0.223.0, serves beside it for
22 s with a newer generation, and leaves, as in a rollback. v0.223.0 goes on
alone. Both write to the same 10 streams.

- All 12,703 events are accounted for: 9,372 dispatched by v0.223.0, 2,118 by the candidate, 1,145 timers and 68 ticks.
- Each timer fired once: 636 in v0.223.0 and 509 in the candidate.
- Each event had its reaction once, but for the 195 made to fail. Both builds list the same 367 dead letters.
- No handler was given a wrong state, and both builds fold every stream rightly, over
  snapshots that either wrote.

To repeat it:

```sh
D=docs/measurements/release-candidate
mkdir OLD && git archive v0.223.0 | tar -x -C OLD
mkdir -p OLD/$D/testdata && cp -r $D/testdata/compat OLD/$D/testdata/
(cd OLD && go build -tags v0223 -o ../old ./$D/testdata/compat)
go build -o NEW ./$D/testdata/compat
# PGHOST, PGPORT and PGUSER name a disposable server. Its databases loom_rc_* are left there.
mkdir OUT && sh $D/upgrade.sh ./old ./NEW OUT sqlite postgres together
```

## Settled deliveries, and a rollback

Run on 2026-12-29 for the change that keeps a delivery at one version until its process has passed it
([ADR 0022](../../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#one-attempt-at-a-delivery-acts)).
The rest of this page is of the commit named at the top, this section is of the code tree that its two results name.

[`rollback.sh`](rollback.sh) runs [`testdata/settled`](testdata/settled) on PostgreSQL ([output](results/rollback.txt)).
This Loom is killed after it parked an event and before it wrote the checkpoint. A redrive then settles the delivery.

- **The next version of this Loom** passes the event and does not run it again. Each of the 3 events had its reaction.
- **After a rollback to v0.223.0, and back:** each of the 4 events had its reaction, so none is lost. v0.223.0 runs the
  settled delivery once more, as it always did, since it does not know the row.
- No dead letter and no row of a delivery is left in either.

[`upgrade.sh`](upgrade.sh) was run again with that code, and all three parts pass
([output](results/upgrade-deliveries.txt)). With both builds on one database, 13,117 events are accounted for. Each had its
reaction once, but for the 188 made to fail, and each of the 1,179 timers fired once.

To repeat it, with `OLD` from [above](#upgrade-from-v02230):

```sh
cp -r $D/testdata/settled OLD/$D/testdata/
(cd OLD && go build -tags v0223 -o ../old.settled ./$D/testdata/settled)
go build -o NEW.settled ./$D/testdata/settled
# createdb of PostgreSQL does. So does ./NEW -mode createdb -pg "..." of testdata/compat.
mkdir OUT2 && CREATEDB=createdb sh $D/rollback.sh ./old.settled ./NEW.settled OUT2
```

## Benchmarks

Median of 6 rounds (lowest to highest, standard deviation as a share of the mean). The two builds took turns,
and the order changed each round. For `ms` less is better, for `timers/s` more.

| Benchmark | Unit | v0.223.0 | Candidate | Change of the median |
| --- | --- | --- | --- | --- |
| CommandPathDispatch/SQLite/Baseline/writers=1 | ms | 3.74 (3.30 to 5.28, 21%) | 4.89 (3.09 to 5.61, 21%) | +31% |
| CommandPathDispatch/SQLite/Baseline/writers=4 | ms | 5.07 (4.59 to 5.93, 10%) | 4.69 (3.89 to 6.57, 21%) | -8% |
| CommandPathDispatch/SQLite/PII/writers=1 | ms | 3.98 (3.78 to 4.44, 6%) | 4.26 (3.33 to 4.91, 13%) | +7% |
| CommandPathDispatch/SQLite/PII/writers=4 | ms | 4.98 (4.03 to 5.64, 14%) | 4.25 (3.92 to 5.30, 13%) | -15% |
| CommandPathDispatch/PostgreSQL/Baseline/writers=1 | ms | 0.61 (0.45 to 1.18, 38%) | 0.52 (0.45 to 0.80, 22%) | -14% |
| CommandPathDispatch/PostgreSQL/Baseline/writers=4 | ms | 0.32 (0.26 to 0.47, 23%) | 0.35 (0.28 to 0.40, 14%) | +10% |
| CommandPathDispatch/PostgreSQL/PII/writers=1 | ms | 1.00 (0.80 to 1.34, 20%) | 1.00 (0.90 to 1.21, 10%) | +1% |
| CommandPathDispatch/PostgreSQL/PII/writers=4 | ms | 0.36 (0.31 to 0.42, 11%) | 0.36 (0.34 to 0.43, 10%) | +2% |
| SnapshotDispatch/native | ms | 0.75 (0.57 to 1.05, 22%) | 0.66 (0.55 to 0.85, 15%) | -12% |
| SnapshotDispatch/portable | ms | 0.82 (0.61 to 1.07, 23%) | 0.70 (0.60 to 0.88, 14%) | -15% |
| PerfDispatchOne | ms | 0.54 (0.50 to 1.04, 33%) | 0.56 (0.52 to 0.64, 7%) | +3% |
| PerfDispatchToALongStream | ms | 1.76 (1.43 to 2.83, 28%) | 1.71 (1.41 to 2.29, 19%) | -3% |
| Timers/postgres/wait=0s | timers/s | 1,027.65 (629.50 to 1,352.00, 23%) | 2,291.50 (2,207.00 to 2,731.00, 9%) | +123% |
| Timers/postgres/wait=5ms | timers/s | 147.05 (127.10 to 153.00, 6%) | 668.80 (637.20 to 718.00, 4%) | +355% |
| Timers/sqlite/wait=0s | timers/s | 83.69 (73.49 to 94.76, 10%) | 78.82 (38.49 to 101.60, 30%) | -6% |
| Timers/sqlite/wait=5ms | timers/s | 55.50 (44.61 to 64.28, 13%) | 47.02 (43.21 to 56.80, 11%) | -15% |

- **Timers on PostgreSQL** fire 2.2 times as fast, and 4.5 times with a 5 ms wait in each. The client uses up to 10
  connections for it, where it used 6 ([why](../timers.md)). That was with 5 at a time, which Loom chose by the pool then. Since 2026-12-30 one
  fires at a time unless `Config.TimerConcurrency` is set, and that is 6 to 9 percent slower than v0.223.0 ([measured](../timers.md#one-at-a-time-by-default)).
- **Dispatch and snapshots** differ by less than they vary. `SnapshotDispatch` and the `PerfDispatch` pair are on PostgreSQL.
- Two SQLite rows looked slower, so they were run again, 20 rounds of the first and 8 of the second. The
  difference did not hold:

| Benchmark | Unit | v0.223.0 | Candidate | Change of the median |
| --- | --- | --- | --- | --- |
| CommandPathDispatch/SQLite/Baseline/writers=1 | ms | 4.87 (3.39 to 7.83, 27%) | 4.88 (3.69 to 7.95, 22%) | +0% |
| Timers/sqlite/wait=5ms | timers/s | 45.28 (35.58 to 48.04, 10%) | 43.17 (31.55 to 46.74, 12%) | -5% |

Differences below some 20% cannot be seen in these numbers. The first fold after the
upgrade, which ignores an old snapshot, is a cost of its own
([measurements](../snapshot-shape.md)).

**Hardware:** Intel Core i9-14900HX (32 threads), 46 GiB of memory, Linux 6.18.33.1 under WSL2, Go
1.26.11. PostgreSQL 18.6 on the same host over a Unix socket, **with `fsync` off**. SQLite on
ext4, with its syncs. The machine was not idle: its load was 6 to 10 during the rounds
([each](results/bench-load.txt)).

**Commands:** [`bench.sh`](bench.sh) names the benchmarks and [`compare.py`](compare.py) makes the tables, from
[v0.223.0](results/bench-v0.223.0.txt) and [candidate](results/bench-candidate.txt)
([again](results/bench-again-v0.223.0.txt), [again](results/bench-again-candidate.txt)).
v0.223.0 has no `BenchmarkTimers`, so the candidate's was copied into its tree with the helpers it uses. There
it cancels the context of `Start`, for want of `Close`, after the time is taken.

## Findings

1. **`Start` can answer nil although `Close` was called meanwhile.** `Close` cancels a `Start` under way in another
   goroutine (`context.AfterFunc` in `untilClose`, `close.go`), so on a busy machine `Start` can end first.
   `TestClientCloseTimeout/sqlite/during_Start` then fails. It did in the first sharded PostgreSQL run, and in none of
   the later suites nor of 60 repeats. With a delay of 300 ms put before that cancellation, in a copy, it
   fails each time. `Close` still waits for all that `Start` launched, so nothing is left running.
   **Fixed since:** `Start` looks once more in the same step in which `Close` stops waiting for it (`leaveStart`,
   `close.go`), and `TestStartReportsClose` forces the losing order. With the fix `TestClientCloseTimeout`
   passed 50 of 50 times with `-race` on both stores, at a load average of about 50 on 32 processors.
2. **`Migrate` beside a running service can fail with a deadlock** (SQLSTATE 40P01), or make a dispatch of
   the service fail with one. It takes exclusive locks on many tables in one transaction. **v0.223.0 does the
   same**: beside a running v0.223.0, in three rounds of 20 calls each, 3 of its calls failed and 3 of the
   candidate's, all in the busiest round. The first migration to the candidate met it in 3 of 4 tries. Nothing is half done, and a
   repeated call succeeds.
   **Fixed since:** `Migrate` tries a step again by itself after a deadlock, and locks one table at a time, and only
   if something is missing. Do not repeat it by hand. Beside a busy service 51 of 300 calls failed before and none
   after, and 1,752 of 7,506 dispatches ended in a deadlock before and none of 7,565 after
   ([measurements](../migrate-deadlocks.md)). v0.223.0 itself still needs the repeat.
