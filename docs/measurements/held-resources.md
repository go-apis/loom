# Held resources: runtime overhead and recovery — 2026-12-24 and 2026-12-25

What Loom itself costs a service that holds resources
([spec §11](../../specs/loom-held-resources.md)), measured with
`BenchmarkResource*` in [`resource_bench_test.go`](../../resource_bench_test.go).

**This is a simulation of the backend, on real stores.** PostgreSQL and SQLite,
the SQL, claims, runner, watcher and sweep are the shipped ones. The driver is
a fake that answers from memory at once, and its calls are labelled `fake-*`.
No process or pod was started. Nothing here says how long a real instance takes
to launch, answer or stop, or how fast a job runs.

## Findings since the due query is indexed — 2026-12-25

"Before" and "after" were measured on 2026-12-25 on one machine. The
[findings of 2026-12-24](#findings-of-2026-12-24-the-baseline) are the baseline.

1. **On PostgreSQL a probe round of 10,000 takes 8.2 to 11.3 s, before 99 s.** It
   is due every 60 s. Adoption, watch and release gain as much.
2. **On SQLite it still takes longer than 60 s**: 87 s on this disk, before 119 s.
   What is left is the disk: each attempt needs two durable commits, one after
   another. At 1,000 nothing changed beyond the noise.
3. **Stale statistics were one of two causes of the slow release, not the only
   one.** See [below](#release-and-stale-statistics).
4. **Cost** on PostgreSQL: about 0.02 ms for a recorded probe and 0.03 to 0.12 ms
   for an intent to release, at the median. That intent is no longer a heap-only
   update. When just built the three indexes are 14.6% of all index size at 10,000 and
   18.8% at 1,000. See [below](#what-the-indexes-cost).

| 10,000 attempts, seconds | PostgreSQL before | after | SQLite before | after |
| --- | ---: | ---: | ---: | ---: |
| Adopt, recorded | 107.4 | 9.4 – 9.6 | 126.3 | 83.5 |
| Adopt, uncertain | 115.7 | 9.2 – 9.3 | 107.3 | 90.1 |
| Probe round | 98.6 | 8.2 – 11.3 | 118.7 | 86.8 |
| Watch, all exit | 91.0 | 8.4 – 9.9 | 118.9 | 89.4 |
| Release | 270.4 | 11.6 – 13.7 | 209.3 | 96.6 |

| 1,000 attempts, seconds | PostgreSQL before | after | SQLite before | after |
| --- | ---: | ---: | ---: | ---: |
| Adopt, recorded | 1.41 – 1.48 | 0.87 – 0.91 | 8.8 – 8.9 | 8.8 – 9.1 |
| Adopt, uncertain | 1.42 – 1.55 | 0.84 – 0.86 | 9.1 – 9.2 | 8.7 – 9.2 |
| Probe round | 1.36 – 1.53 | 0.78 – 0.93 | 8.6 – 8.8 | 8.7 – 9.9 |
| Watch, all exit | 1.43 – 1.52 | 0.87 – 1.04 | 8.6 – 9.5 | 9.0 – 9.3 |
| Release | 3.13 – 3.36 | 0.95 – 0.99 | 9.4 – 9.5 | 8.9 – 11.1 |

A range is the least and most of three runs on PostgreSQL and two on SQLite. On
PostgreSQL the release of 10,000 has five, the probe round of 10,000 fifteen, and
that of 1,000 six before and fifteen after. A single number is one run. The last three rows
for 10,000 are from the `*-again-*` runs, made after
[the benchmark's wait was corrected](#how-these-runs-differ-from-r16s).
Do not compare the stores.

### What was shipped

One partial index for each lane of the runner, in both schemas:

```sql
(installation, service, (coalesce(retry_at, opened_at)), seq)
loom_resources_launch   WHERE desired='hold' AND status='requested' AND NOT uncertain_start
loom_resources_observe  WHERE desired='hold' AND (uncertain_start OR status IN ('starting', 'running', 'unknown'))
loom_resources_release  WHERE desired='release' AND status<>'released'
```

The order is that of the query and each `WHERE` is that of a lane, so an attempt is
in one of them at most. The two trial indexes were not shipped. Their general one
also holds what is no longer to be observed: with all 10,000 to be released, the
query that found nothing to observe read all of it (2.5 to 5 ms), after each release.
It gave the launch lane no order either: that lane used `loom_resources_work` and
sorted.

Two conditions of the query changed form, not meaning:

- The check for a later attempt still to be released can no longer use the release
  index. The reason is [below](#release-and-stale-statistics).
- The hold barrier is looked up by its key. As an `EXISTS`, PostgreSQL answered it
  from a hash of the whole of `loom_resource_owners`, built again for each query,
  once many starts were due and the statistics knew it.

`loom_resources_work` **stays**. No due query uses it any more, but
`hastenResources` does on both stores, when a controller takes over or a watcher
hints at everything. With 1,000 held among 10,000 rows, that read took 0.7 ms on
PostgreSQL and 1.3 ms on SQLite. Without the index both scanned the table, in
2.0 and 3.4 ms.

`TestResourceDueQueryPlan` takes the SQL that the runner sends and checks its plan
in each lane: with no statistics, with those from before all attempts became due,
and with fresh ones. On PostgreSQL it checks custom and generic plans and allows 64
rows read. With the three indexes taken out of the schemas every one of its cases
fails on both stores. With the old release check, `release` fails on PostgreSQL:
"16088 rows of loom_resources read, want at most 64", of 2,000 attempts.

### Release and stale statistics

R16 suspected that the planner went on using statistics from before the release.
**Confirmed, but it explains only part.** 10,000 attempts, PostgreSQL. The
statistics are from while all were held, and then: never renewed, renewed by
autovacuum whenever it came, or renewed as soon as all were to be released.

| Release, seconds | Never (`stale`) | Autovacuum (`stop`) | At once (`analyzed`) |
| --- | ---: | ---: | ---: |
| Trial indexes, old check | 130, 158, 133 | 72, 67, 58 | 60, 65, 65 |
| Index per lane, old check | 110, 146 | not run | 15.0, 15.8 |
| **Shipped** | 13.4 – 17.2 | 11.6 – 13.7 | 21.3 – 23.4 |

- **Cause 1, stale statistics.** They say that nothing is to be released, so the
  release index looks empty, and PostgreSQL also used it to check whether a later
  attempt of the same loop is still to be released. In truth it held 10,000 rows:
  about 5,000 were read for each candidate, and one due query took 18 ms instead
  of 0.1 ms. Renewed statistics end that. The shipped check cannot use that index.
- **Cause 2, the general trial index**, read in full to find nothing to observe.
  It made a release slow even with fresh statistics.
- The shipped release does not depend on when statistics are taken in that way. It
  was slowest right after an `ANALYZE`, by 5 to 10 s at the median. The reason was not
  examined.
  The five runs of a column share one table with autovacuum off (`stale`,
  `analyzed`), and the later ones tend to be slower.
- The shipped row is `after-again-release-postgres`, with the corrected wait. The
  rows above it, and `after-release-postgres` (14.3 – 16.0, 11.9 – 14.9 and
  19.0 – 22.1 s), are from before that correction.
- `trial-release` has three more `stale` runs, 156, 175 and 189 s. Another
  benchmark ran beside them and beside its first `analyzed` run, so the `stale`
  ones were repeated alone.

### SQLite: why 10,000 did not finish in 100 s

Two causes. `EXPLAIN QUERY PLAN` shows the first:

| Lane | Before | After |
| --- | --- | --- |
| Start | `SEARCH … loom_resources_work (service=? AND status=?)`, `USE TEMP B-TREE FOR ORDER BY` | `SEARCH … loom_resources_launch (installation=? AND service=?)` |
| Observe | `SCAN loom_resources`, `USE TEMP B-TREE FOR ORDER BY` | `SEARCH … loom_resources_observe (installation=? AND service=?)` |
| Release | the same scan and sort | `SEARCH … loom_resources_release (installation=? AND service=?)` |

1. **The scan**, as on PostgreSQL. With 10,000 to observe that lane's query took
   5.9 ms and now 0.35 ms; with 10,000 to release, 19.8 ms and now 0.38 ms. The
   indexes help, so they are in SQLite's schema too. SQLite never used the release
   index for the inner check.
2. **The commits, which are left.** SQLite admits one writer, and with
   `synchronous=FULL` each commit waits for the disk. One small committed update
   took 3.3 to 3.9 ms on this disk, with one writer or eight, and 0.04 to 0.12 ms on
   tmpfs. An attempt needs two, its claim and its answer: 20,000 commits are 66 s
   before any other work.

Without the disk the scan stands alone: on tmpfs an adoption of 10,000 took 113.9 s
before and 19.1 s after (`before-tmpfs-sqlite`, `after-tmpfs-sqlite`). On the disk
it went from 126.3 s to 83.5 s. No index can take a round below 60 s here. That
would need fewer commits for each attempt, which is outside this change. The query
and commit times in the list come from a temporary test that is not in the tree.

### What the indexes cost

Medians in ms of one write, with nothing else going on. PostgreSQL: three runs of
1,000 writes, before and after in turn. SQLite: one run of 400, where the wait for
the disk is most of each.

| Write | PostgreSQL 1,000 before | after | 10,000 before | after | SQLite 1,000 before | after | 10,000 before | after |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Claim | 0.50 – 0.51 | 0.51 – 0.53 | 0.51 – 0.52 | 0.51 – 0.52 | 4.15 | 4.17 | 3.74 | 4.05 |
| Renew | 0.16 – 0.17 | 0.16 – 0.17 | 0.15 – 0.17 | 0.16 – 0.17 | 3.83 | 3.01 | 3.29 | 3.01 |
| Observe | 0.36 – 0.38 | 0.39 | 0.37 – 0.38 | 0.39 – 0.40 | 3.30 | 3.21 | 3.21 | 3.31 |
| Intent to release | 0.27 | 0.30 – 0.33 | 0.26 – 0.27 | 0.30 – 0.39 | 3.14 | 2.95 | 3.14 | 3.21 |
| Release | 0.99 – 1.01 | 1.00 – 1.13 | 1.00 – 1.04 | 1.04 – 1.07 | 3.46 | 3.86 | 3.57 | 3.88 |

**Heap-only updates on PostgreSQL.** Share of updates that were heap-only:

| Write | Before | After |
| --- | ---: | ---: |
| Claim | 88% | 88% |
| Renew | 100% | 100% |
| Observe | 0% | 0% |
| **Intent to release** | **99 – 100%** | **0%** |
| Release, two updates | 30 – 48% | 30 – 47% |

Only the intent to release lost it: it sets `desired`, which no index mentioned
before. It is written once for an attempt. `retry_at` and `status` were already in
`loom_resources_work`, so observing never was heap-only. `uncertain_start` is in
the new indexes too: an update that changes it alone would no longer be heap-only.

**Size**, in KB, of all indexes of `loom_resources`, and of the three new ones:

| | Before | After | Of it new |
| --- | ---: | ---: | ---: |
| PostgreSQL, 1,000, just built | 416 | 512 | 96 |
| the same, after each was claimed and observed once | 792 | 1,096 | 304 |
| PostgreSQL, 10,000, just built | 3,560 | 4,168 | 608 |
| the same, after each was claimed and observed once | 7,408 | 10,088 | 2,688 |
| SQLite, 1,000, just built | 432 | 500 | 72 |
| SQLite, 10,000, just built | 4,040 | 4,656 | 616 |

### How these runs differ from R16's

- "Before" is `-resource.without-due-indexes`: the same code and store without the
  three indexes. The two changed conditions are in both. The old plan of the
  release check, by `loom_resources_owner`, is the same in either form.
- **The machine was shared.** The runs of the two stores went on side by side, and
  a test suite that is not part of this work ran during part of them.
  Before and after ran under like conditions, not the same ones.
  `after-again-rounds-postgres` had no other benchmark beside it. Another run of
  SQLite's adoption before the change, alone on the machine, took 101.8 s, not 126.3 s.
- `trial-*` used a temporary build with R16's two indexes and the old release
  check, `lanes-old-check` one with the shipped indexes and the old check. Their
  commands cannot be repeated from the tree.
- **The benchmark's wait before `Poll`, `Watch` and `Release` was wrong in two ways**,
  and was corrected on 2026-12-25. Runs named `*-again-*` have both corrections.
  - *It could end too early.* A new controller takes over by making every attempt due
    in one update. Until that commits, the store looks as if nothing were due. In a
    temporary build (`old-wait-postgres`) the old wait ended with 10,000 of 10,000
    attempts not yet probed by the takeover, in three of three runs, and with 0 of
    1,000. So at 10,000 the measured round ran into the takeover, whose update could
    make an attempt due that the round had just probed. That explains the 10,006 and
    10,148 probes in rounds of 9.9 and 9.7 s in `after-10000-postgres`. The wait now
    lasts until the takeover has probed every attempt. All 15 rounds of 10,000
    recorded since on PostgreSQL with the indexes made exactly 10,000 probes.
    R16 waited in the old way, so its rounds of 10,000 can hold work of the takeover
    too.
  - *It could last for ever*, since a controller that needs over 60 s for a round is
    never at rest. For such a one the wait ends with the takeover.
    `before-10000-sqlite-1` was stopped for this reason.
- **A round must make exactly one probe for each attempt, unless it lasts longer than
  60 s.** Then the first are due again before the last are probed, and up to two are
  allowed. The slow rounds made at most 229 probes more than 10,000.
  `before-10000-postgres-1` failed on one more, before this was allowed.
- `after-again-rounds-cut-postgres` was printed with each line cut at 160 characters
  and without the load average. The times, CPU time and probe counts are complete;
  what was cut is a dash in the results. Its slowest round, 11.3 s, is the slowest of all.
- SQLite's adoption of 10,000 `uncertain` starts was measured last, with no other
  benchmark beside it (`before-uncertain-sqlite`, `after-uncertain-sqlite`).

### Limits that remain

- The query stops at eight attempts that are due. **With fewer due it reads its
  whole lane**: with 10,000 held and none due, 1.9 to 2.3 ms on PostgreSQL and
  about 4 ms on SQLite, each time the runner looks. Requests that wait for a barrier
  or for an earlier attempt are read past in the same way.
- Every round had all attempts due at once. A round of 10,000 spread over the
  minute was not measured.
- Starts were not timed, since no benchmark may start anything. The launch index
  rests on the plans alone.

## Findings of 2026-12-24: the baseline

1. **On PostgreSQL the runner's due query is a real scaling limit.** 1,000 attempts are adopted in 1.67 s and 10,000 in 139 s. One
   probe round of 10,000 took 99.6 s, and the runner owes one every `LoopEvery`
   (60 s): it cannot keep up at the §11 limit. Releasing 10,000 took 298 s.
   This is not an artefact of the dataset or of stale statistics.
   See [the diagnosis](#why-10000-attempts-take-so-long).
2. **SQLite handles about 65 to 113 attempts per second** for adoption, probes
   and release. At 10,000 neither adoption nor a round finished in 100 s (9,180
   and 9,028 were done), so there too a round takes longer than `LoopEvery`.
   The rate hardly falls with n, so this is another limit than the first. Its
   cause was not examined; SQLite commits one writer at a time, each to disk.
3. **Turns and lookups stay cheap.** A median turn that opens two attempts took
   4 to 12 ms on PostgreSQL and about 8 ms on SQLite. Reading one loop's
   attempts took under 1 ms at every size. `HeldResources` is linear: 65 ms
   and 105 ms for 10,000.
4. **A watcher shortens detection, not work.** With 1,000 held, a single exit
   was on record after 3.9 ms (PostgreSQL) and 13 ms (SQLite) at the median.
   Polling alone found exits after 30 s at the median and 60 s at most, which
   is `LoopEvery` by design. Each exit cost one probe either way.
5. **Idle overhead is small on PostgreSQL.** Over one minute the process used
   237 ms of CPU with no resources declared, 307 ms with resources declared and
   none held, and 525 to 579 ms with 1,000 held. SQLite, which runs inside the
   process, used 526, 755 and 4,932 to 5,156 ms. Each is one window.
6. **Claims stay exclusive.** At 128 claimants there was one winner per attempt
   and no error on either store. SQLite admits one writer: the slowest of 128
   separate claims waited 1.45 s.
7. **An inventory of 100,000** (10,000 owned, 90,000 orphans) is compared in
   0.27 s (PostgreSQL) and 0.30 s (SQLite), and allocates about 420 MB. It was
   over the sweep's limit, and nothing was stopped.

## Environment

| | |
| --- | --- |
| Hardware | Intel Core i9-14900HX, 32 logical CPUs, 46 GiB RAM, ext4 |
| System | Linux 6.18.33.1 (WSL2), amd64, Go 1.26.11, `GOMAXPROCS=32` |
| PostgreSQL | 18.6 on the same host over a Unix socket, 128 MB shared buffers, **started with `-F`: fsync off** |
| SQLite | modernc.org/sqlite 1.64.0, WAL, `synchronous=FULL`, `busy_timeout=5000`, at most 10 connections |
| Pool | 20 PostgreSQL connections, shared by all claimants of a case |
| Code | `92ac7c8` plus the benchmark file. `-resource.explain` and `-resource.trial-indexes` were added after the first six runs, whose cases they do not change. On 2026-12-25: `0e85894` plus this change |

The machine was not reserved. The load average stands above each raw run.
**Do not compare the stores with each other**: SQLite waits for the disk at
each commit and this PostgreSQL does not. With fsync on, PostgreSQL's times
will be higher.

## Dataset and method

- Every case has a disposable database. `n` attempts are written as committed
  holds and starts leave them, `pod` and `egress` for each of `n/2` loops, then
  `ANALYZE` runs. No loop is due, so looks take no part unless the case makes one.
- `ns/op`, `B/op` and `allocs/op` are Go's. `cpu-ms` is user plus system time
  of the test process. `live-heap-MB` is the heap after a collection, with the
  fake's own inventory in it.
- Percentiles are nearest-rank over `samples`, which is small in some cases: with
  under 100 samples p99 is the maximum. For attempts they run from the start of
  the operation to the store's own timestamp of the recorded answer.
- An operation over many attempts ends when a count over the table is zero.
  The harness spends at most a tenth of its time asking, so the end can be seen
  up to about ten query times late.

| Benchmark | One operation |
| --- | --- |
| `Register` | One turn, from claiming the look to settling it: `disabled` (no resource declared), `empty` (none held), `held` (both held again), `hold` (two attempts opened) |
| `Lookup` | What a look is told of an `empty` or holding loop, `Resources`, `HeldResources` |
| `Claim` | N claimants at once, for one attempt or each its own |
| `Adopt` | A new controller, until every instance left behind is on record: handle `recorded`, or start `uncertain` (`Find`, then `Alive`) |
| `Inventory` | One report-only sweep |
| `Release` | All to be released at once, until the last is; `egress` before `pod` is checked. On PostgreSQL the statistics are renewed by autovacuum (`stop`), never (`stale`) or at once (`analyzed`) |
| `Write` | One claim, renewal, recorded probe, intent to release or recorded stop, and the size of the indexes |
| `Poll` | A look with a fresh or stale observation; one `round` of probes; exits found by polling |
| `Watch` | One exit, or all at once, hinted at by the watcher, until on record |
| `Idle` | One window of a whole controller under `Client.Start`, after its first round and sweep |

## Reproduce

Needs `LOOM_TEST_PG`, a disposable PostgreSQL server where databases may be
created. A missing server fails; `LOOM_TEST_STORE=sqlite` asks for SQLite alone.
The small default, about 40 seconds:

```sh
go test -run '^$' -bench '^BenchmarkResource' -benchtime=1x -benchmem . ./internal/e2e
```

Larger sizes are opt-in. The exact command stands above each raw run below.

| Flag | Default | Limit |
| --- | ---: | ---: |
| `-resource.attempts` | 100 | 10,000 |
| `-resource.inventory` | 1,000 | 100,000 |
| `-resource.claimants` | 8 | 128 |
| `-resource.window` | 1s | from 1m on, `Poll/exit=all` runs too |
| `-resource.patience` | 9m | how long one operation may take |
| `-resource.explain` | off | prints the plans of the due queries |
| `-resource.without-due-indexes` | off | drops the due queries' indexes from the throwaway store |

The results table is made from the raw output in this file:

```sh
awk "$(sed -n '/^```awk$/,/^```$/p' docs/measurements/held-resources.md | sed '1d;$d')" docs/measurements/held-resources.md
```

```awk
function num(u) { return (u in v) ? v[u] : "–" }
BEGIN {
  print "| Run | Case | Ops | ms/op | p50 ms | p95 ms | p99 ms | max ms | samples | allocs/op | KB/op | cpu-ms/op | heap MB | fake calls/op |"
  print "| --- | --- " "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |"
}
/^# run / { run = $3 }
/^BenchmarkResource.*ns\/op/ {
  split("", v); for (i = 3; i < NF; i += 2) v[$(i + 1)] = $i
  name = $1; sub(/^BenchmarkResource/, "", name); sub(/-[0-9]+$/, "", name)
  calls = ""; k = split("start find alive stop list", c, " ")
  for (i = 1; i <= k; i++) if (v["fake-" c[i] "/op"] + 0 > 0) calls = calls (calls ? ", " : "") c[i] " " v["fake-" c[i] "/op"] + 0
  printf "| %s | %s | %s | %.3f | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", run, name, $2, v["ns/op"] / 1e6,
    num("p50-ms"), num("p95-ms"), num("p99-ms"), num("max-ms"), num("samples"), num("allocs/op"), ("B/op" in v) ? sprintf("%.0f", v["B/op"] / 1000) : "–", num("cpu-ms/op"), num("live-heap-MB"), calls ? calls : "none"
}
```

## Why 10,000 attempts take so long

This is R16's diagnosis of 2026-12-24, before the indexes. Kept as it was.

**Verdict: a runtime limit, not a benchmark artefact.** `runResources` is one
loop. Each finished attempt makes it run `dispatchResources`, which asks one due
query per lane, one after another, before it hands out more work
([`resource_runner.go`](../../resource_runner.go)). The query's `ORDER BY
coalesce(retry_at, opened_at), seq LIMIT 8`
([`resource_claim.go`](../../resource_claim.go)) has no index that gives this
order. So PostgreSQL reads the whole table to find eight rows. Work per attempt
grows with n, and the total with n².

Evidence, from PostgreSQL at n=10,000. The statement times and wait samples come
from a temporary pgx tracer that is not in the tree. The plans can be printed
again:

```sh
go test . -run '^$' -bench '^BenchmarkResourcePoll$/^postgres$/^n=10000$/^look=fresh$' -benchtime=1x -resource.attempts=10000 -resource.explain -resource.without-due-indexes
```

- **Where the time goes.** In the first 60 s of an adoption, which finished
  6,547 attempts, three due queries per dispatch took 58.9 s in all:

  | Statement | Calls | Total | Mean |
  | --- | ---: | ---: | ---: |
  | Due, to observe | 6,541 | 41.99 s | 6.42 ms |
  | Due, to release | 6,600 | 15.96 s | 2.42 ms |
  | Due, to launch | 6,601 | 0.92 s | 0.14 ms |
  | Claim `UPDATE` | 6,547 | 1.18 s | 0.18 ms |
  | Answer `UPDATE` | 6,547 | 1.18 s | 0.18 ms |

- **Sequential scans: yes.** To observe: `Seq Scan`, 5,000 of 10,000 rows due,
  top-N sort, 1,493 buffers, 6.1 ms. To release, with nothing to release:
  `Seq Scan`, 10,000 rows removed, 2.4 ms. The claim uses
  `loom_resources_owner`: 24 buffers, 0.07 ms.
- **Release is worst** because `resourceReleaseIs` also runs a subquery for
  every candidate: 9,019 index probes and 35 ms per due query. In 40 s that
  query took 36.8 s, and 981 attempts were released.
- **Stale statistics: no.** The scans and times are the same right after the
  first `ANALYZE` (6.1 ms), after the 60 s run (7.6 ms), after another `ANALYZE`
  (7.3 ms) and after `VACUUM ANALYZE` (6.4 ms).
- **Bloat: minor.** After that run there were 218 dead rows, and the table had
  grown from 1,181 to 2,145 pages. All were read from shared buffers.
- **Lock waits: none seen.** Sampled every 200 ms, active backends were on CPU,
  nearly always in the due query, or waiting for the client.

This diagnosed run was faster than the recorded one, which needed 139 s for all
10,000. The cause of that difference is not known; the machine was shared.

**Proposed fix**, outside this change since it touches the schema:

```sql
CREATE INDEX ON loom_resources (installation, service, (coalesce(retry_at, opened_at)), seq) WHERE status<>'released';
CREATE INDEX ON loom_resources (installation, service, (coalesce(retry_at, opened_at)), seq) WHERE status<>'released' AND desired='release';
```

With both (run `trial` below, by a flag that is gone since the indexes shipped) each lane reads its rows
in order and stops at the eighth:

| n=10,000, PostgreSQL | As shipped then | With trial indexes |
| --- | ---: | ---: |
| Adopt, recorded | 139.3 s | 8.4 s |
| Adopt, uncertain | 131.3 s | 8.4 s |
| Probe round | 99.6 s | 8.3 s |
| Watch, all exit | 90.2 s | 25.0 s |
| Release | 298.3 s | 70.3 s |

The first index alone brought adoption to 31.8 s, with the scan for releases
left. Release varied: 27.3 s in the diagnosis, 70.3 s here with a median of
61 s, so most of it finished at the end. A likely cause, not verified, is that
the planner first used statistics from before anything was to be released, until
autovacuum's `ANALYZE`. A fix should therefore be tested for that change of
state, and for what two more indexes cost each write. Asking for a larger batch,
or only the lanes with a free worker and something due, would also cut queries.
The indexes were not tried on SQLite, and SQLite's plans were not examined.

## Real-driver evidence

Kept apart from the numbers above, and none of it is a timing:

- `go test ./providers/proc -run '^TestResourceProcessLifecycle$' -count=1`
  passed on this host with real local processes.
- `go test ./providers/podman -count=1` passed against its fake API, but
  `TestPodmanIntegration` was **skipped**: no `LOOM_TEST_PODMAN_SOCKET`.

## Missing data and limits

Of the runs of 2026-12-24. Those of 2026-12-25 have [their own](#limits-that-remain).

- **SQLite at 10,000**: `Adopt/recorded` and `Poll/round` were stopped after
  100 s, unfinished. `Adopt/uncertain`, `Release` and `Watch/exit=all` were not run.
- **Idle and polled exits** were run at 1,000 only, for one 60 s window each and
  with both stores' runs side by side. On PostgreSQL the window cut through a
  round (365 and 391 of 1,000 probes), so its CPU is lower than a full round's.
- **10,000 on PostgreSQL** is one operation per case.
- **128 claimants** are goroutines of one process on one pool, not 128
  controllers or connections.
- **PostgreSQL server** CPU, memory and disk I/O were not measured, only the
  client process. Neither was fsync on, a network in between, or another
  PostgreSQL version.
- **Not measured**: launch throughput, the election and the wait for it, the
  settlement of a whole `LookDone`, a sweep that stops orphans, slow or failing
  drivers.
- **Real launch, probe and stop latency**: none, for any driver. macOS: none.
- **Mesh**: its phase count and elapsed time were not compared with the original
  spike. No baseline is claimed.

## Results

Run names refer to the raw output. Those from `trial-stale-1` on are of
2026-12-25. `trial*` and `lanes-old-check` are **not** the shipped schema.

| Run | Case | Ops | ms/op | p50 ms | p95 ms | p99 ms | max ms | samples | allocs/op | KB/op | cpu-ms/op | heap MB | fake calls/op |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| turns | Register/postgres/n=100/disabled | 100 | 2.058 | 2.121 | 2.743 | 2.993 | 6.014 | 100.0 | 272 | 14 | 1.517 | 1.443 | none |
| turns | Register/postgres/n=100/empty | 100 | 2.367 | 2.233 | 5.104 | 9.950 | 10.28 | 100.0 | 428 | 22 | 1.181 | 1.518 | none |
| turns | Register/postgres/n=100/held | 100 | 3.322 | 3.144 | 5.796 | 11.90 | 18.77 | 100.0 | 1259 | 71 | 1.934 | 1.550 | none |
| turns | Register/postgres/n=100/hold | 100 | 6.842 | 5.928 | 13.86 | 14.36 | 14.95 | 100.0 | 2621 | 122 | 3.891 | 1.577 | none |
| turns | Register/postgres/n=1000/disabled | 100 | 1.858 | 2.209 | 2.646 | 3.375 | 8.809 | 100.0 | 272 | 14 | 1.405 | 2.815 | none |
| turns | Register/postgres/n=1000/empty | 100 | 3.064 | 3.200 | 3.696 | 5.697 | 9.379 | 100.0 | 428 | 22 | 2.227 | 2.885 | none |
| turns | Register/postgres/n=1000/held | 100 | 5.277 | 5.741 | 6.655 | 7.028 | 8.184 | 100.0 | 1258 | 70 | 3.770 | 2.913 | none |
| turns | Register/postgres/n=1000/hold | 100 | 12.351 | 12.42 | 14.49 | 15.53 | 15.84 | 100.0 | 2621 | 122 | 8.782 | 2.934 | none |
| turns | Register/postgres/n=10000/disabled | 100 | 0.767 | 0.7870 | 1.227 | 1.316 | 1.533 | 100.0 | 272 | 14 | 0.5100 | 13.74 | none |
| turns | Register/postgres/n=10000/empty | 100 | 1.062 | 1.066 | 1.428 | 1.621 | 2.883 | 100.0 | 428 | 22 | 0.6725 | 13.81 | none |
| turns | Register/postgres/n=10000/held | 100 | 2.014 | 2.031 | 2.698 | 2.882 | 2.996 | 100.0 | 1258 | 70 | 1.248 | 13.84 | none |
| turns | Register/postgres/n=10000/hold | 100 | 4.596 | 4.350 | 6.456 | 8.103 | 14.33 | 100.0 | 2620 | 121 | 2.973 | 13.86 | none |
| turns | Register/sqlite/n=100/disabled | 100 | 6.923 | 6.556 | 10.99 | 13.79 | 14.17 | 100.0 | 467 | 20 | 0.9441 | 8.813 | none |
| turns | Register/sqlite/n=100/empty | 100 | 7.281 | 6.853 | 11.09 | 13.28 | 14.04 | 100.0 | 690 | 29 | 1.350 | 8.869 | none |
| turns | Register/sqlite/n=100/held | 100 | 7.255 | 7.258 | 10.33 | 12.26 | 13.37 | 100.0 | 1593 | 70 | 1.756 | 8.915 | none |
| turns | Register/sqlite/n=100/hold | 100 | 8.136 | 7.700 | 11.43 | 13.54 | 30.57 | 100.0 | 2776 | 116 | 2.464 | 8.938 | none |
| turns | Register/sqlite/n=1000/disabled | 100 | 6.964 | 6.444 | 12.04 | 14.64 | 16.06 | 100.0 | 467 | 20 | 0.9895 | 10.27 | none |
| turns | Register/sqlite/n=1000/empty | 100 | 6.688 | 6.763 | 8.996 | 11.84 | 12.74 | 100.0 | 689 | 29 | 1.234 | 10.32 | none |
| turns | Register/sqlite/n=1000/held | 100 | 7.103 | 7.121 | 9.090 | 11.41 | 17.07 | 100.0 | 1592 | 70 | 1.714 | 10.36 | none |
| turns | Register/sqlite/n=1000/hold | 100 | 8.018 | 7.715 | 11.45 | 13.01 | 16.13 | 100.0 | 2776 | 116 | 2.569 | 10.35 | none |
| turns | Register/sqlite/n=10000/disabled | 100 | 6.222 | 6.383 | 8.354 | 11.39 | 11.53 | 100.0 | 467 | 20 | 0.9716 | 21.36 | none |
| turns | Register/sqlite/n=10000/empty | 100 | 8.355 | 7.452 | 13.19 | 17.96 | 19.71 | 100.0 | 689 | 29 | 1.487 | 21.39 | none |
| turns | Register/sqlite/n=10000/held | 100 | 11.035 | 11.40 | 14.81 | 29.13 | 64.37 | 100.0 | 1593 | 70 | 1.983 | 21.44 | none |
| turns | Register/sqlite/n=10000/hold | 100 | 7.987 | 7.793 | 11.30 | 13.36 | 17.76 | 100.0 | 2776 | 116 | 2.518 | 21.47 | none |
| turns | Lookup/postgres/n=100/empty | 100 | 0.338 | 0.3817 | 0.4843 | 0.5372 | 0.6007 | 100.0 | 104 | 6 | 0.1946 | 16.73 | none |
| turns | Lookup/postgres/n=100/look | 100 | 0.307 | 0.3373 | 0.5117 | 0.5490 | 0.6654 | 100.0 | 231 | 15 | 0.2234 | 16.76 | none |
| turns | Lookup/postgres/n=100/instance | 100 | 0.441 | 0.4329 | 0.9319 | 1.388 | 2.115 | 100.0 | 252 | 18 | 0.3366 | 16.76 | none |
| turns | Lookup/postgres/n=100/all | 100 | 0.957 | 0.9661 | 1.318 | 2.260 | 2.391 | 100.0 | 5733 | 490 | 0.8516 | 16.77 | none |
| turns | Lookup/postgres/n=1000/empty | 100 | 0.236 | 0.2461 | 0.5016 | 0.7830 | 1.334 | 100.0 | 104 | 6 | 0.1962 | 17.96 | none |
| turns | Lookup/postgres/n=1000/look | 100 | 0.355 | 0.4002 | 0.6466 | 0.7888 | 0.8505 | 100.0 | 231 | 15 | 0.3178 | 17.98 | none |
| turns | Lookup/postgres/n=1000/instance | 100 | 0.298 | 0.3321 | 0.5027 | 0.7765 | 0.7866 | 100.0 | 252 | 18 | 0.2433 | 17.98 | none |
| turns | Lookup/postgres/n=1000/all | 100 | 6.058 | 5.630 | 8.704 | 9.588 | 10.83 | 100.0 | 56159 | 5233 | 6.261 | 17.99 | none |
| turns | Lookup/postgres/n=10000/empty | 100 | 0.504 | 0.6027 | 0.8862 | 1.424 | 1.510 | 100.0 | 104 | 6 | 0.5161 | 28.75 | none |
| turns | Lookup/postgres/n=10000/look | 100 | 0.555 | 0.6693 | 0.8551 | 0.9299 | 2.314 | 100.0 | 231 | 15 | 0.5185 | 28.77 | none |
| turns | Lookup/postgres/n=10000/instance | 100 | 0.664 | 0.7675 | 1.051 | 1.093 | 1.467 | 100.0 | 252 | 18 | 0.5667 | 28.78 | none |
| turns | Lookup/postgres/n=10000/all | 100 | 65.651 | 64.65 | 77.36 | 86.21 | 114.1 | 100.0 | 560262 | 58336 | 73.96 | 28.80 | none |
| turns | Lookup/sqlite/n=100/empty | 100 | 0.223 | 0.3423 | 0.4543 | 0.5554 | 0.5601 | 100.0 | 176 | 7 | 0.3560 | 23.57 | none |
| turns | Lookup/sqlite/n=100/look | 100 | 0.322 | 0.4418 | 0.6181 | 0.9699 | 1.195 | 100.0 | 308 | 15 | 0.4916 | 23.57 | none |
| turns | Lookup/sqlite/n=100/instance | 100 | 0.253 | 0.4245 | 0.5835 | 0.6927 | 0.9574 | 100.0 | 340 | 16 | 0.4474 | 23.57 | none |
| turns | Lookup/sqlite/n=100/all | 100 | 1.205 | 1.309 | 1.784 | 2.080 | 2.267 | 100.0 | 7815 | 520 | 1.656 | 23.58 | none |
| turns | Lookup/sqlite/n=1000/empty | 100 | 0.251 | 0.3443 | 0.4884 | 0.5479 | 0.5909 | 100.0 | 176 | 7 | 0.4280 | 24.79 | none |
| turns | Lookup/sqlite/n=1000/look | 100 | 0.279 | 0.3905 | 0.5282 | 0.5720 | 0.5965 | 100.0 | 308 | 15 | 0.4129 | 24.80 | none |
| turns | Lookup/sqlite/n=1000/instance | 100 | 0.214 | 0.3483 | 0.4904 | 0.5353 | 0.5707 | 100.0 | 340 | 16 | 0.3452 | 24.80 | none |
| turns | Lookup/sqlite/n=1000/all | 100 | 9.282 | 8.981 | 12.37 | 13.09 | 13.33 | 100.0 | 76239 | 5550 | 12.01 | 24.81 | none |
| turns | Lookup/sqlite/n=10000/empty | 100 | 0.280 | 0.3823 | 0.5131 | 0.6447 | 0.8449 | 100.0 | 176 | 7 | 0.4621 | 35.70 | none |
| turns | Lookup/sqlite/n=10000/look | 100 | 0.334 | 0.4630 | 0.5945 | 0.6312 | 0.7116 | 100.0 | 308 | 15 | 0.5032 | 35.70 | none |
| turns | Lookup/sqlite/n=10000/instance | 100 | 0.213 | 0.3604 | 0.4509 | 0.5355 | 0.5706 | 100.0 | 340 | 16 | 0.3499 | 35.70 | none |
| turns | Lookup/sqlite/n=10000/all | 100 | 105.421 | 105.1 | 116.7 | 118.5 | 121.3 | 100.0 | 760340 | 61533 | 133.5 | 35.71 | none |
| claim | Claim/postgres/n=128/claimants=2/all=one | 20 | 1.003 | 0.7596 | 1.367 | 2.195 | 2.195 | 40.00 | 433 | 19 | 0.7743 | 1.432 | none |
| claim | Claim/postgres/n=128/claimants=2/each=own | 20 | 0.744 | 0.6165 | 1.232 | 1.293 | 1.293 | 40.00 | 582 | 27 | 0.8380 | 1.450 | none |
| claim | Claim/postgres/n=128/claimants=8/all=one | 20 | 1.953 | 1.324 | 2.253 | 2.932 | 3.169 | 160.0 | 1288 | 54 | 2.355 | 2.034 | none |
| claim | Claim/postgres/n=128/claimants=8/each=own | 20 | 1.127 | 0.8686 | 1.314 | 1.715 | 1.732 | 160.0 | 2331 | 110 | 3.172 | 2.102 | none |
| claim | Claim/postgres/n=128/claimants=32/all=one | 20 | 4.145 | 2.265 | 4.451 | 5.016 | 5.300 | 640.0 | 4751 | 199 | 10.99 | 3.530 | none |
| claim | Claim/postgres/n=128/claimants=32/each=own | 20 | 4.506 | 2.775 | 5.167 | 6.986 | 7.617 | 640.0 | 9460 | 455 | 21.16 | 3.940 | none |
| claim | Claim/postgres/n=128/claimants=128/all=one | 20 | 10.603 | 5.889 | 10.41 | 12.65 | 13.54 | 2560 | 18689 | 762 | 47.70 | 4.677 | none |
| claim | Claim/postgres/n=128/claimants=128/each=own | 20 | 11.928 | 6.317 | 12.01 | 16.06 | 17.41 | 2560 | 37690 | 1785 | 65.11 | 4.785 | none |
| claim | Claim/sqlite/n=128/claimants=2/all=one | 20 | 9.366 | 6.210 | 9.502 | 9.803 | 9.803 | 40.00 | 463 | 20 | 2.129 | 2.504 | none |
| claim | Claim/sqlite/n=128/claimants=2/each=own | 20 | 11.275 | 4.587 | 13.44 | 15.12 | 15.12 | 40.00 | 664 | 27 | 2.081 | 2.506 | none |
| claim | Claim/sqlite/n=128/claimants=8/all=one | 20 | 63.713 | 14.16 | 61.71 | 88.43 | 110.3 | 160.0 | 1626 | 76 | 19.89 | 2.513 | none |
| claim | Claim/sqlite/n=128/claimants=8/each=own | 20 | 100.127 | 27.50 | 94.64 | 116.2 | 116.9 | 160.0 | 3061 | 130 | 20.57 | 2.514 | none |
| claim | Claim/sqlite/n=128/claimants=32/all=one | 20 | 173.216 | 13.47 | 113.7 | 237.0 | 240.6 | 640.0 | 4901 | 225 | 33.03 | 2.526 | none |
| claim | Claim/sqlite/n=128/claimants=32/each=own | 20 | 588.228 | 66.68 | 448.7 | 648.8 | 758.4 | 640.0 | 11314 | 469 | 51.97 | 2.506 | none |
| claim | Claim/sqlite/n=128/claimants=128/all=one | 20 | 329.665 | 34.37 | 83.34 | 238.6 | 541.1 | 2560 | 17286 | 773 | 84.98 | 2.527 | none |
| claim | Claim/sqlite/n=128/claimants=128/each=own | 20 | 1151.823 | 271.4 | 706.6 | 1056 | 1454 | 2560 | 43312 | 1752 | 149.5 | 2.526 | none |
| inventory | Inventory/postgres/empty/n=0 | 10 | 0.618 | 0.5493 | 1.597 | 1.597 | 1.597 | 10.00 | 164 | 10 | 0.4341 | 1.274 | list 1 |
| inventory | Inventory/postgres/owned/n=100 | 10 | 1.771 | 1.495 | 3.194 | 3.194 | 3.194 | 10.00 | 4940 | 920 | 2.038 | 1.444 | list 1 |
| inventory | Inventory/postgres/owned/n=1000 | 10 | 5.362 | 5.522 | 6.659 | 6.659 | 6.659 | 10.00 | 47832 | 9379 | 8.373 | 2.875 | list 1 |
| inventory | Inventory/postgres/owned/n=10000 | 10 | 42.380 | 40.92 | 44.93 | 44.93 | 44.93 | 10.00 | 476452 | 92211 | 76.72 | 15.46 | list 1 |
| inventory | Inventory/postgres/orphans=90%/n=100 | 10 | 0.924 | 0.8590 | 1.945 | 1.945 | 1.945 | 10.00 | 2024 | 423 | 0.7209 | 15.59 | list 1 |
| inventory | Inventory/postgres/orphans=90%/n=1000 | 10 | 3.412 | 2.876 | 5.561 | 5.561 | 5.561 | 10.00 | 18668 | 4453 | 5.284 | 16.49 | list 1 |
| inventory | Inventory/postgres/orphans=90%/n=10000 | 10 | 24.850 | 25.08 | 27.78 | 27.78 | 27.78 | 10.00 | 184857 | 43072 | 40.86 | 25.13 | list 1 |
| inventory | Inventory/postgres/orphans=90%/n=100000 | 10 | 270.246 | 270.6 | 278.0 | 278.0 | 278.0 | 10.00 | 1846115 | 418129 | 481.0 | 109.8 | list 1 |
| inventory | Inventory/sqlite/empty/n=0 | 10 | 0.107 | 0.2232 | 0.3405 | 0.3405 | 0.3405 | 10.00 | 269 | 13 | 0.2087 | 109.7 | list 1 |
| inventory | Inventory/sqlite/owned/n=100 | 10 | 0.531 | 0.5671 | 0.6568 | 0.6568 | 0.6568 | 10.00 | 5937 | 929 | 0.6594 | 109.9 | list 1 |
| inventory | Inventory/sqlite/owned/n=1000 | 10 | 6.972 | 6.651 | 9.781 | 9.781 | 9.781 | 10.00 | 56914 | 9482 | 10.43 | 111.3 | list 1 |
| inventory | Inventory/sqlite/owned/n=10000 | 10 | 54.496 | 55.04 | 56.87 | 56.87 | 56.87 | 10.00 | 566529 | 93534 | 86.51 | 124.0 | list 1 |
| inventory | Inventory/sqlite/orphans=90%/n=100 | 10 | 0.822 | 0.3094 | 5.746 | 5.746 | 5.746 | 10.00 | 2220 | 426 | 0.4578 | 124.2 | list 1 |
| inventory | Inventory/sqlite/orphans=90%/n=1000 | 10 | 3.394 | 3.331 | 6.061 | 6.061 | 6.061 | 10.00 | 19670 | 4463 | 3.308 | 125.1 | list 1 |
| inventory | Inventory/sqlite/orphans=90%/n=10000 | 10 | 30.269 | 25.58 | 40.70 | 40.70 | 40.70 | 10.00 | 193951 | 43188 | 46.35 | 133.7 | list 1 |
| inventory | Inventory/sqlite/orphans=90%/n=100000 | 10 | 299.101 | 298.7 | 312.3 | 312.3 | 312.3 | 10.00 | 1936206 | 419471 | 516.5 | 218.4 | list 1 |
| bulk-1000 | Adopt/postgres/n=100/recorded | 3 | 93.829 | 52.51 | 95.77 | 104.7 | 107.4 | 300.0 | 118453 | 11020 | 116.1 | 2.737 | alive 100, list 1 |
| bulk-1000 | Adopt/postgres/n=100/uncertain | 3 | 78.921 | 39.54 | 75.74 | 83.66 | 85.96 | 300.0 | 133763 | 11370 | 138.3 | 2.911 | find 100, alive 100, list 1 |
| bulk-1000 | Adopt/postgres/n=1000/recorded | 3 | 1665.549 | 882.0 | 1569 | 1770 | 1822 | 3000 | 1203879 | 110450 | 1123 | 4.237 | alive 1000, list 1 |
| bulk-1000 | Adopt/postgres/n=1000/uncertain | 3 | 2320.853 | 1066 | 3016 | 3259 | 3310 | 3000 | 1350401 | 114102 | 1944 | 4.201 | find 1000, alive 1000, list 1 |
| bulk-1000 | Adopt/sqlite/n=100/recorded | 3 | 1527.761 | 724.4 | 1360 | 1483 | 1596 | 300.0 | 201077 | 13691 | 1006 | 2.886 | alive 100, list 1 |
| bulk-1000 | Adopt/sqlite/n=100/uncertain | 3 | 935.627 | 427.3 | 840.0 | 894.6 | 951.1 | 300.0 | 209660 | 13800 | 505.3 | 3.026 | find 100, alive 100, list 1 |
| bulk-1000 | Adopt/sqlite/n=1000/recorded | 3 | 8815.634 | 4338 | 8239 | 8632 | 8935 | 3000 | 2835420 | 133806 | 5220 | 4.364 | alive 1000, list 1 |
| bulk-1000 | Adopt/sqlite/n=1000/uncertain | 3 | 10246.797 | 4850 | 10511 | 12066 | 12524 | 3000 | 2881017 | 135368 | 6603 | 4.457 | find 1000, alive 1000, list 1 |
| bulk-1000 | Release/postgres/n=100/stop | 3 | 80.028 | 43.79 | 76.52 | 80.75 | 82.85 | 300.0 | 167383 | 11792 | 129.3 | 5.344 | stop 100 |
| bulk-1000 | Release/postgres/n=1000/stop | 3 | 2971.535 | 1965 | 2938 | 3065 | 3098 | 3000 | 1715263 | 121511 | 1407 | 7.459 | stop 1000 |
| bulk-1000 | Release/sqlite/n=100/stop | 3 | 1128.206 | 434.4 | 955.5 | 1153 | 1175 | 300.0 | 243759 | 20121 | 502.3 | 5.014 | stop 100 |
| bulk-1000 | Release/sqlite/n=1000/stop | 3 | 9089.433 | 4465 | 8556 | 8949 | 9287 | 3000 | 2632495 | 197900 | 5876 | 7.192 | stop 1000 |
| bulk-1000 | Poll/postgres/n=100/round | 3 | 64.351 | 32.67 | 61.54 | 64.85 | 65.88 | 300.0 | 112389 | 9753 | 82.36 | 7.154 | alive 100 |
| bulk-1000 | Poll/postgres/n=1000/round | 3 | 1396.713 | 762.2 | 1337 | 1389 | 1414 | 3000 | 1154913 | 100598 | 907.9 | 8.374 | alive 1000 |
| bulk-1000 | Poll/sqlite/n=100/round | 3 | 1151.882 | 402.1 | 788.8 | 1049 | 1249 | 300.0 | 197090 | 11113 | 415.7 | 6.578 | alive 100 |
| bulk-1000 | Poll/sqlite/n=1000/round | 3 | 9571.367 | 4957 | 8912 | 9487 | 9782 | 3000 | 2714286 | 112349 | 5528 | 7.839 | alive 1000 |
| bulk-1000 | Watch/postgres/n=100/exit=all | 3 | 142.337 | 104.3 | 143.9 | 149.7 | 151.7 | 300.0 | 143002 | 11091 | 150.3 | 8.944 | alive 100 |
| bulk-1000 | Watch/postgres/n=1000/exit=all | 3 | 1778.821 | 1028 | 1711 | 1803 | 1843 | 3000 | 1378707 | 109709 | 1396 | 10.37 | alive 1000 |
| bulk-1000 | Watch/sqlite/n=100/exit=all | 3 | 1500.222 | 751.8 | 1223 | 1439 | 1567 | 300.0 | 229671 | 14824 | 533.1 | 8.565 | alive 100 |
| bulk-1000 | Watch/sqlite/n=1000/exit=all | 3 | 9705.793 | 4988 | 9136 | 9735 | 10093 | 3000 | 2085014 | 138061 | 5693 | 9.921 | alive 1000 |
| bulk-10000-postgres | Adopt/postgres/n=10000/recorded | 1 | 139301.173 | 91186 | 134644 | 138363 | 139294 | 10000 | 13032001 | 1289128 | 21254 | 13.67 | alive 10001, list 3 |
| bulk-10000-postgres | Adopt/postgres/n=10000/uncertain | 1 | 131322.224 | 69541 | 123868 | 129769 | 131312 | 10000 | 14380284 | 1292931 | 25070 | 13.90 | find 10000, alive 10000, list 3 |
| bulk-10000-postgres | Release/postgres/n=10000/stop | 1 | 298286.383 | 220354 | 295077 | 297736 | 298282 | 10000 | 19083399 | 1545636 | 29389 | 25.48 | stop 10000, list 4 |
| bulk-10000-postgres | Poll/postgres/n=10000/round | 1 | 99642.687 | 54824 | 95287 | 98772 | 99638 | 10000 | 12079184 | 1103180 | 14729 | 26.78 | alive 10000, list 1 |
| bulk-10000-postgres | Watch/postgres/n=10000/exit=all | 1 | 90200.070 | 52990 | 86955 | 89529 | 90191 | 10000 | 14284841 | 1193229 | 15424 | 33.41 | alive 10000, list 1 |
| single | Poll/postgres/n=100/look=fresh | 50 | 0.109 | 0.1447 | 0.2898 | 0.3653 | 0.3653 | 50.00 | 55 | 4 | 0.1152 | 1.417 | none |
| single | Poll/postgres/n=100/look=stale | 50 | 1.570 | 1.549 | 2.376 | 2.746 | 2.746 | 50.00 | 1656 | 99 | 1.417 | 1.527 | alive 2 |
| single | Poll/postgres/n=1000/look=fresh | 50 | 0.130 | 0.1437 | 0.4319 | 0.9720 | 0.9720 | 50.00 | 55 | 4 | 0.1352 | 2.743 | none |
| single | Poll/postgres/n=1000/look=stale | 50 | 1.431 | 1.415 | 2.235 | 2.550 | 2.550 | 50.00 | 1654 | 98 | 1.209 | 2.839 | alive 2 |
| single | Poll/postgres/n=10000/look=fresh | 50 | 0.116 | 0.1384 | 0.3428 | 0.5378 | 0.5378 | 50.00 | 55 | 4 | 0.1277 | 13.62 | none |
| single | Poll/postgres/n=10000/look=stale | 50 | 1.572 | 1.568 | 2.116 | 2.569 | 2.569 | 50.00 | 1653 | 98 | 1.296 | 13.71 | alive 2 |
| single | Poll/sqlite/n=100/look=fresh | 50 | 0.245 | 0.3067 | 0.3790 | 1.002 | 1.002 | 50.00 | 130 | 5 | 0.3660 | 8.565 | none |
| single | Poll/sqlite/n=100/look=stale | 50 | 30.621 | 30.37 | 38.15 | 42.43 | 42.43 | 50.00 | 1833 | 91 | 4.827 | 8.632 | alive 2 |
| single | Poll/sqlite/n=1000/look=fresh | 50 | 0.252 | 0.2988 | 0.4393 | 1.069 | 1.069 | 50.00 | 130 | 5 | 0.3809 | 9.971 | none |
| single | Poll/sqlite/n=1000/look=stale | 50 | 32.247 | 31.99 | 41.18 | 57.87 | 57.87 | 50.00 | 1833 | 91 | 7.070 | 10.03 | alive 2 |
| single | Poll/sqlite/n=10000/look=fresh | 50 | 0.481 | 0.6081 | 1.016 | 2.602 | 2.602 | 50.00 | 130 | 5 | 0.8744 | 20.97 | none |
| single | Poll/sqlite/n=10000/look=stale | 50 | 39.327 | 38.46 | 56.63 | 59.85 | 59.85 | 50.00 | 1833 | 91 | 9.229 | 21.02 | alive 2 |
| single | Watch/postgres/n=100/exit=1 | 50 | 7.158 | 4.290 | 6.325 | 6.870 | 6.870 | 50.00 | 1382 | 115 | 4.276 | 17.46 | alive 1 |
| single | Watch/postgres/n=1000/exit=1 | 50 | 5.921 | 3.860 | 4.919 | 5.993 | 5.993 | 50.00 | 1382 | 114 | 2.697 | 18.75 | alive 1 |
| single | Watch/postgres/n=10000/exit=1 | 50 | 45.978 | 38.45 | 120.1 | 265.3 | 265.3 | 50.00 | 1699 | 111 | 6.094 | 29.38 | alive 1 |
| single | Watch/sqlite/n=100/exit=1 | 50 | 12.820 | 8.715 | 10.10 | 18.96 | 18.96 | 50.00 | 2183 | 113 | 5.903 | 23.41 | alive 1 |
| single | Watch/sqlite/n=1000/exit=1 | 50 | 20.197 | 13.08 | 23.90 | 25.03 | 25.03 | 50.00 | 3878 | 118 | 12.21 | 24.73 | alive 1 |
| single | Watch/sqlite/n=10000/exit=1 | 50 | 41.833 | 28.91 | 57.47 | 122.2 | 122.2 | 50.00 | 23745 | 293 | 36.38 | 35.65 | alive 1 |
| idle-postgres | Idle/postgres/disabled | 1 | 60000.391 | – | – | – | – | – | 8422 | 741 | 237.4 | 1.650 | none |
| idle-postgres | Idle/postgres/empty | 1 | 60001.076 | – | – | – | – | – | 17874 | 2515 | 306.9 | 2.107 | list 1 |
| idle-postgres | Idle/postgres/n=1000/polled | 1 | 60000.021 | – | – | – | – | – | 486911 | 48400 | 525.1 | 4.096 | alive 365, list 1 |
| idle-postgres | Idle/postgres/n=1000/watched | 1 | 60000.027 | – | – | – | – | – | 515415 | 50796 | 578.5 | 4.491 | alive 391, list 1 |
| idle-sqlite | Idle/sqlite/disabled | 1 | 60000.159 | – | – | – | – | – | 28366 | 1244 | 526.3 | 1.052 | none |
| idle-sqlite | Idle/sqlite/empty | 1 | 60000.486 | – | – | – | – | – | 57025 | 3321 | 755.1 | 1.162 | list 1 |
| idle-sqlite | Idle/sqlite/n=1000/polled | 1 | 60000.534 | – | – | – | – | – | 3925504 | 212322 | 5156 | 2.874 | alive 1000, list 1 |
| idle-sqlite | Idle/sqlite/n=1000/watched | 1 | 60000.032 | – | – | – | – | – | 3908383 | 211645 | 4932 | 3.007 | alive 984, list 1 |
| exits-postgres | Poll/postgres/n=1000/exit=all | 1 | 60467.884 | 30463 | 57464 | 59474 | 60464 | 1000 | 1412656 | 117026 | 4855 | 4.175 | alive 1000, list 1 |
| exits-sqlite | Poll/sqlite/n=1000/exit=all | 1 | 60093.645 | 30085 | 57040 | 59870 | 60088 | 1000 | 3793084 | 158526 | 13027 | 2.799 | alive 1000, list 1 |
| trial | Adopt/postgres/n=10000/recorded | 1 | 8414.423 | 4304 | 7985 | 8305 | 8410 | 10000 | 12020960 | 1098781 | 8232 | 13.76 | alive 10000, list 1 |
| trial | Adopt/postgres/n=10000/uncertain | 1 | 8404.914 | 4037 | 7909 | 8262 | 8391 | 10000 | 13486017 | 1135015 | 10084 | 14.07 | find 10000, alive 10000, list 1 |
| trial | Release/postgres/n=10000/stop | 1 | 70313.890 | 61246 | 69537 | 70152 | 70302 | 10000 | 17558175 | 1287224 | 14428 | 24.45 | stop 10000, list 1 |
| trial | Poll/postgres/n=10000/round | 1 | 8341.931 | 4355 | 7916 | 8231 | 8339 | 10000 | 11541398 | 1005257 | 8042 | 26.89 | alive 10000 |
| trial | Watch/postgres/n=10000/exit=all | 1 | 24989.858 | 8467 | 22890 | 24544 | 24980 | 10000 | 13720587 | 1094194 | 10652 | 33.54 | alive 10000 |
| trial-stale-1 | Release/postgres/n=10000/stale | 1 | 130028.196 | 95491 | 129107 | 129874 | 130009 | 10000 | 17968168 | 1354601 | 17686 | 20.52 | stop 10000, list 2 |
| trial-stale-1 | Release/postgres/n=10000/stale | 1 | 157689.196 | 115552 | 156687 | 157535 | 157680 | 10000 | 18003178 | 1366633 | 19497 | 18.72 | stop 10000, list 2 |
| trial-stale-2 | Release/postgres/n=10000/stale | 1 | 132877.980 | 95525 | 131867 | 132710 | 132849 | 10000 | 17971949 | 1355224 | 18654 | 20.16 | stop 10000, list 2 |
| trial-release | Release/postgres/n=10000/stop | 1 | 71996.287 | 63155 | 71232 | 71831 | 71983 | 10000 | 17582506 | 1291400 | 14285 | 16.65 | stop 10000, list 1 |
| trial-release | Release/postgres/n=10000/stop | 1 | 67421.865 | 55821 | 66410 | 67205 | 67404 | 10000 | 17527706 | 1276445 | 14130 | 19.51 | stop 10000, list 1 |
| trial-release | Release/postgres/n=10000/stop | 1 | 57539.295 | 48699 | 56924 | 57423 | 57538 | 10000 | 17179573 | 1215389 | 13966 | 14.21 | stop 10000 |
| trial-release | Release/postgres/n=10000/stale | 1 | 156039.307 | 113990 | 154989 | 155850 | 156005 | 10000 | 18015951 | 1366738 | 17208 | 18.80 | stop 10000, list 2 |
| trial-release | Release/postgres/n=10000/stale | 1 | 175228.352 | 125804 | 174038 | 175037 | 175209 | 10000 | 18033963 | 1371670 | 18330 | 18.40 | stop 10000, list 2 |
| trial-release | Release/postgres/n=10000/stale | 1 | 188791.885 | 137132 | 187408 | 188574 | 188782 | 10000 | 18380263 | 1428665 | 21731 | 21.67 | stop 10000, list 3 |
| trial-release | Release/postgres/n=10000/analyzed | 1 | 59666.050 | 29848 | 56702 | 59024 | 59621 | 10000 | 17443836 | 1258419 | 19174 | 23.01 | stop 10000, list 1 |
| trial-release | Release/postgres/n=10000/analyzed | 1 | 64852.984 | 32688 | 61592 | 64192 | 64826 | 10000 | 17456257 | 1262311 | 18398 | 22.37 | stop 10000, list 1 |
| trial-release | Release/postgres/n=10000/analyzed | 1 | 65377.335 | 35316 | 62437 | 64761 | 65348 | 10000 | 17458982 | 1263455 | 17027 | 22.23 | stop 10000, list 1 |
| lanes-old-check | Release/postgres/n=10000/stale | 1 | 110418.841 | 79335 | 109486 | 110257 | 110399 | 10000 | 17586164 | 1291994 | 17672 | 16.66 | stop 10000, list 1 |
| lanes-old-check | Release/postgres/n=10000/stale | 1 | 146392.949 | 101455 | 145354 | 146208 | 146355 | 10000 | 17982459 | 1361037 | 19542 | 19.25 | stop 10000, list 2 |
| lanes-old-check | Release/postgres/n=10000/analyzed | 1 | 15045.372 | 7489 | 14051 | 14806 | 15011 | 10000 | 17108038 | 1209974 | 12692 | 14.26 | stop 10000 |
| lanes-old-check | Release/postgres/n=10000/analyzed | 1 | 15798.680 | 8381 | 15026 | 15631 | 15783 | 10000 | 17107826 | 1209985 | 13122 | 14.39 | stop 10000 |
| before-1000-postgres | Adopt/postgres/n=1000/recorded | 1 | 1414.973 | 801.7 | 1358 | 1402 | 1412 | 1000 | 1209288 | 112324 | 1031 | 3.508 | alive 1000, list 1 |
| before-1000-postgres | Adopt/postgres/n=1000/recorded | 1 | 1452.448 | 830.5 | 1394 | 1441 | 1452 | 1000 | 1205443 | 111210 | 987.6 | 3.628 | alive 1000, list 1 |
| before-1000-postgres | Adopt/postgres/n=1000/recorded | 1 | 1479.756 | 842.6 | 1419 | 1466 | 1477 | 1000 | 1205798 | 111423 | 969.8 | 3.805 | alive 1000, list 1 |
| before-1000-postgres | Adopt/postgres/n=1000/uncertain | 1 | 1426.294 | 772.4 | 1360 | 1410 | 1422 | 1000 | 1352872 | 114973 | 1181 | 3.924 | find 1000, alive 1000, list 1 |
| before-1000-postgres | Adopt/postgres/n=1000/uncertain | 1 | 1417.549 | 768.1 | 1353 | 1402 | 1414 | 1000 | 1352347 | 114882 | 1120 | 4.016 | find 1000, alive 1000, list 1 |
| before-1000-postgres | Adopt/postgres/n=1000/uncertain | 1 | 1547.437 | 782.7 | 1477 | 1530 | 1545 | 1000 | 1352758 | 115059 | 1273 | 4.114 | find 1000, alive 1000, list 1 |
| before-1000-postgres | Release/postgres/n=1000/stop | 1 | 3126.011 | 2057 | 3058 | 3111 | 3122 | 1000 | 1719288 | 122601 | 1668 | 4.615 | stop 1000 |
| before-1000-postgres | Release/postgres/n=1000/stop | 1 | 3357.133 | 2231 | 3289 | 3338 | 3354 | 1000 | 1716543 | 122222 | 1641 | 4.899 | stop 1000 |
| before-1000-postgres | Release/postgres/n=1000/stop | 1 | 3238.535 | 2142 | 3176 | 3224 | 3237 | 1000 | 1716231 | 122219 | 1499 | 4.890 | stop 1000 |
| before-1000-postgres | Poll/postgres/n=1000/round | 1 | 1478.897 | 819.4 | 1421 | 1466 | 1478 | 1000 | 1157468 | 101588 | 1024 | 5.566 | alive 1000 |
| before-1000-postgres | Poll/postgres/n=1000/round | 1 | 1511.019 | 836.8 | 1448 | 1497 | 1508 | 1000 | 1156831 | 101478 | 997.1 | 5.849 | alive 1000 |
| before-1000-postgres | Poll/postgres/n=1000/round | 1 | 1526.560 | 816.6 | 1460 | 1512 | 1524 | 1000 | 1156286 | 101453 | 996.6 | 5.707 | alive 1000 |
| before-1000-postgres | Watch/postgres/n=1000/exit=all | 1 | 1428.989 | 796.2 | 1362 | 1412 | 1425 | 1000 | 1375471 | 110634 | 1150 | 6.435 | alive 1000 |
| before-1000-postgres | Watch/postgres/n=1000/exit=all | 1 | 1516.053 | 836.8 | 1453 | 1502 | 1514 | 1000 | 1374800 | 110407 | 1172 | 6.694 | alive 1000 |
| before-1000-postgres | Watch/postgres/n=1000/exit=all | 1 | 1506.089 | 824.4 | 1443 | 1492 | 1504 | 1000 | 1373915 | 110320 | 1121 | 6.821 | alive 1000 |
| after-1000-postgres | Adopt/postgres/n=1000/recorded | 1 | 908.660 | 473.7 | 862.5 | 896.1 | 906.4 | 1000 | 1207297 | 112202 | 975.6 | 3.504 | alive 1000, list 1 |
| after-1000-postgres | Adopt/postgres/n=1000/recorded | 1 | 872.291 | 451.0 | 826.5 | 859.7 | 870.5 | 1000 | 1203250 | 111101 | 949.4 | 3.642 | alive 1000, list 1 |
| after-1000-postgres | Adopt/postgres/n=1000/recorded | 1 | 881.290 | 458.1 | 835.0 | 869.3 | 879.8 | 1000 | 1203115 | 111040 | 936.8 | 3.883 | alive 1000, list 1 |
| after-1000-postgres | Adopt/postgres/n=1000/uncertain | 1 | 862.366 | 437.1 | 815.4 | 848.1 | 859.3 | 1000 | 1350860 | 114868 | 1077 | 3.935 | find 1000, alive 1000, list 1 |
| after-1000-postgres | Adopt/postgres/n=1000/uncertain | 1 | 841.649 | 415.0 | 792.5 | 825.6 | 837.2 | 1000 | 1350722 | 114886 | 1063 | 4.047 | find 1000, alive 1000, list 1 |
| after-1000-postgres | Adopt/postgres/n=1000/uncertain | 1 | 845.624 | 423.7 | 801.0 | 833.2 | 844.0 | 1000 | 1350182 | 114773 | 1098 | 4.099 | find 1000, alive 1000, list 1 |
| after-1000-postgres | Release/postgres/n=1000/stop | 1 | 987.692 | 514.5 | 939.5 | 976.9 | 986.4 | 1000 | 1711551 | 121903 | 1328 | 4.855 | stop 1000 |
| after-1000-postgres | Release/postgres/n=1000/stop | 1 | 978.391 | 491.9 | 920.6 | 965.3 | 974.5 | 1000 | 1710326 | 121787 | 1322 | 4.864 | stop 1000 |
| after-1000-postgres | Release/postgres/n=1000/stop | 1 | 952.523 | 485.3 | 905.4 | 942.7 | 951.6 | 1000 | 1709076 | 121649 | 1334 | 4.931 | stop 1000 |
| after-1000-postgres | Poll/postgres/n=1000/round | 1 | 861.633 | 436.7 | 817.1 | 849.5 | 859.9 | 1000 | 1154845 | 101357 | 904.5 | 5.599 | alive 1000 |
| after-1000-postgres | Poll/postgres/n=1000/round | 1 | 856.519 | 429.8 | 810.8 | 844.1 | 854.8 | 1000 | 1154038 | 101240 | 906.0 | 5.813 | alive 1000 |
| after-1000-postgres | Poll/postgres/n=1000/round | 1 | 875.196 | 456.6 | 827.2 | 860.5 | 870.8 | 1000 | 1153957 | 101286 | 916.1 | 5.773 | alive 1000 |
| after-1000-postgres | Watch/postgres/n=1000/exit=all | 1 | 889.516 | 462.9 | 843.1 | 876.8 | 885.8 | 1000 | 1373613 | 110512 | 1063 | 6.482 | alive 1000 |
| after-1000-postgres | Watch/postgres/n=1000/exit=all | 1 | 868.698 | 445.7 | 822.1 | 856.9 | 865.4 | 1000 | 1371602 | 110054 | 1058 | 6.699 | alive 1000 |
| after-1000-postgres | Watch/postgres/n=1000/exit=all | 1 | 1037.567 | 606.7 | 996.9 | 1028 | 1035 | 1000 | 1392950 | 111161 | 1113 | 6.730 | alive 1000 |
| before-10000-postgres-1 | Adopt/postgres/n=10000/recorded | 1 | 107383.547 | 58314 | 102656 | 106418 | 107383 | 10000 | 12562693 | 1202887 | 15788 | 13.68 | alive 10002, list 2 |
| before-10000-postgres-1 | Adopt/postgres/n=10000/uncertain | 1 | 115731.237 | 60595 | 109807 | 114609 | 115722 | 10000 | 13938776 | 1214381 | 19752 | 13.87 | find 10000, alive 10001, list 2 |
| before-10000-postgres-2 | Poll/postgres/n=10000/round | 1 | 112382.652 | 61078 | 107353 | 111377 | 112382 | 10000 | 12089478 | 1110855 | 16003 | 13.88 | alive 10001, list 1 |
| before-10000-postgres-3 | Release/postgres/n=10000/stop | 1 | 267662.340 | 192066 | 264759 | 267158 | 267661 | 10000 | 19046863 | 1538163 | 22020 | 20.32 | stop 10000, list 4 |
| before-10000-postgres-3 | Watch/postgres/n=10000/exit=all | 1 | 86428.647 | 50682 | 83382 | 85819 | 86424 | 10000 | 14268681 | 1198554 | 13473 | 20.71 | alive 10000, list 1 |
| after-10000-postgres | Adopt/postgres/n=10000/recorded | 1 | 9385.860 | 4753 | 8902 | 9257 | 9371 | 10000 | 12031620 | 1105590 | 9371 | 13.87 | alive 10000, list 1 |
| after-10000-postgres | Adopt/postgres/n=10000/recorded | 1 | 9427.533 | 4756 | 8924 | 9292 | 9415 | 10000 | 12026701 | 1104320 | 9342 | 13.91 | alive 10000, list 1 |
| after-10000-postgres | Adopt/postgres/n=10000/recorded | 1 | 9568.989 | 4843 | 9054 | 9433 | 9560 | 10000 | 12026058 | 1104355 | 9519 | 14.11 | alive 10000, list 1 |
| after-10000-postgres | Adopt/postgres/n=10000/uncertain | 1 | 9177.923 | 4483 | 8635 | 9017 | 9150 | 10000 | 13494556 | 1141275 | 11027 | 14.39 | find 10000, alive 10000, list 1 |
| after-10000-postgres | Adopt/postgres/n=10000/uncertain | 1 | 9244.863 | 4536 | 8698 | 9079 | 9216 | 10000 | 13493141 | 1141072 | 11168 | 14.08 | find 10000, alive 10000, list 1 |
| after-10000-postgres | Adopt/postgres/n=10000/uncertain | 1 | 9277.275 | 4547 | 8732 | 9101 | 9238 | 10000 | 13493881 | 1141190 | 11305 | 14.35 | find 10000, alive 10000, list 1 |
| after-10000-postgres | Poll/postgres/n=10000/round | 1 | 9813.388 | 5040 | 9294 | 9675 | 9796 | 10000 | 11552977 | 1012502 | 9582 | 20.68 | alive 10000 |
| after-10000-postgres | Poll/postgres/n=10000/round | 1 | 9865.238 | 5054 | 9317 | 9699 | 9833 | 10000 | 11556618 | 1012307 | 9650 | 20.90 | alive 10006 |
| after-10000-postgres | Poll/postgres/n=10000/round | 1 | 9706.424 | 4951 | 9184 | 9569 | 9697 | 10000 | 11719439 | 1026479 | 9627 | 20.91 | alive 10148 |
| after-10000-postgres | Watch/postgres/n=10000/exit=all | 1 | 9633.689 | 4904 | 9136 | 9525 | 9624 | 10000 | 13722333 | 1099946 | 11210 | 27.54 | alive 10000 |
| after-10000-postgres | Watch/postgres/n=10000/exit=all | 1 | 9815.551 | 5085 | 9308 | 9690 | 9787 | 10000 | 13733557 | 1099363 | 11340 | 27.67 | alive 10000 |
| after-10000-postgres | Watch/postgres/n=10000/exit=all | 1 | 9872.176 | 5066 | 9366 | 9751 | 9846 | 10000 | 13736228 | 1099443 | 11349 | 27.85 | alive 10000 |
| after-release-postgres | Release/postgres/n=10000/stop | 1 | 11925.381 | 6096 | 11319 | 11794 | 11909 | 10000 | 17111900 | 1216376 | 13689 | 13.98 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/stop | 1 | 12566.134 | 6375 | 11924 | 12434 | 12557 | 10000 | 17108187 | 1215975 | 13887 | 14.20 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/stop | 1 | 13208.839 | 6703 | 12547 | 13060 | 13185 | 10000 | 17107271 | 1216193 | 13726 | 14.33 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/stop | 1 | 13901.909 | 7064 | 13174 | 13727 | 13861 | 10000 | 17107158 | 1216228 | 14041 | 14.39 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/stop | 1 | 14858.539 | 7489 | 14071 | 14656 | 14804 | 10000 | 17107172 | 1216281 | 14552 | 14.35 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/stale | 1 | 14545.919 | 7346 | 13771 | 14351 | 14507 | 10000 | 17107150 | 1216086 | 14513 | 14.44 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/stale | 1 | 14266.938 | 7309 | 13553 | 14066 | 14209 | 10000 | 17106662 | 1216077 | 14504 | 14.40 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/stale | 1 | 15508.928 | 7759 | 14695 | 15294 | 15452 | 10000 | 17107234 | 1216283 | 14252 | 14.57 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/stale | 1 | 15953.450 | 8218 | 15173 | 15761 | 15908 | 10000 | 17107230 | 1216288 | 14703 | 14.69 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/stale | 1 | 15586.505 | 7816 | 14789 | 15382 | 15534 | 10000 | 17107055 | 1216395 | 14191 | 14.60 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/analyzed | 1 | 18970.625 | 9565 | 17953 | 18716 | 18912 | 10000 | 17106952 | 1216112 | 15119 | 14.64 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/analyzed | 1 | 19761.329 | 9980 | 18781 | 19543 | 19743 | 10000 | 17107304 | 1216036 | 14982 | 14.65 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/analyzed | 1 | 20412.755 | 10204 | 19339 | 20152 | 20354 | 10000 | 17107405 | 1215953 | 14918 | 14.64 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/analyzed | 1 | 21429.265 | 10929 | 20359 | 21201 | 21415 | 10000 | 17107387 | 1215745 | 15325 | 14.68 | stop 10000 |
| after-release-postgres | Release/postgres/n=10000/analyzed | 1 | 22141.957 | 11115 | 21022 | 21889 | 22100 | 10000 | 17107132 | 1215725 | 15854 | 14.77 | stop 10000 |
| before-1000-sqlite | Adopt/sqlite/n=1000/recorded | 1 | 8933.900 | 4371 | 8376 | 8704 | 8928 | 1000 | 2771167 | 124182 | 5088 | 2.656 | alive 1000, list 1 |
| before-1000-sqlite | Adopt/sqlite/n=1000/recorded | 1 | 8783.335 | 4369 | 8207 | 8640 | 8778 | 1000 | 2764903 | 123347 | 5089 | 2.683 | alive 1000, list 1 |
| before-1000-sqlite | Adopt/sqlite/n=1000/uncertain | 1 | 9220.846 | 4732 | 8726 | 9086 | 9217 | 1000 | 2824921 | 125583 | 5427 | 2.739 | find 1000, alive 1000, list 1 |
| before-1000-sqlite | Adopt/sqlite/n=1000/uncertain | 1 | 9098.660 | 4449 | 8580 | 8924 | 9093 | 1000 | 2816725 | 125054 | 5359 | 2.759 | find 1000, alive 1000, list 1 |
| before-1000-sqlite | Release/sqlite/n=1000/stop | 1 | 9426.585 | 4675 | 8902 | 9259 | 9423 | 1000 | 2573884 | 127194 | 5910 | 3.581 | stop 1000 |
| before-1000-sqlite | Release/sqlite/n=1000/stop | 1 | 9470.510 | 4765 | 8941 | 9290 | 9467 | 1000 | 2571845 | 127060 | 6051 | 3.576 | stop 1000 |
| before-1000-sqlite | Poll/sqlite/n=1000/round | 1 | 8609.683 | 4253 | 8090 | 8418 | 8605 | 1000 | 2713518 | 113372 | 5024 | 4.304 | alive 1000 |
| before-1000-sqlite | Poll/sqlite/n=1000/round | 1 | 8764.706 | 4523 | 8239 | 8561 | 8758 | 1000 | 2718358 | 113486 | 4996 | 4.344 | alive 1000 |
| before-1000-sqlite | Watch/sqlite/n=1000/exit=all | 1 | 9505.748 | 5186 | 9039 | 9388 | 9502 | 1000 | 2024524 | 118502 | 5262 | 5.186 | alive 1000 |
| before-1000-sqlite | Watch/sqlite/n=1000/exit=all | 1 | 8569.356 | 4306 | 8047 | 8395 | 8566 | 1000 | 1981018 | 116656 | 4990 | 5.169 | alive 1000 |
| after-1000-sqlite | Adopt/sqlite/n=1000/recorded | 1 | 9063.154 | 4757 | 8583 | 8890 | 9056 | 1000 | 1783886 | 116582 | 4350 | 2.694 | alive 1000, list 1 |
| after-1000-sqlite | Adopt/sqlite/n=1000/recorded | 1 | 8837.746 | 4014 | 8049 | 8565 | 8831 | 1000 | 1777799 | 115462 | 4250 | 2.797 | alive 1000, list 1 |
| after-1000-sqlite | Adopt/sqlite/n=1000/uncertain | 1 | 9160.951 | 4676 | 8510 | 8834 | 9149 | 1000 | 1832928 | 117540 | 4450 | 2.809 | find 1000, alive 1000, list 1 |
| after-1000-sqlite | Adopt/sqlite/n=1000/uncertain | 1 | 8731.001 | 4421 | 8236 | 8558 | 8724 | 1000 | 1823323 | 117112 | 4359 | 2.837 | find 1000, alive 1000, list 1 |
| after-1000-sqlite | Release/sqlite/n=1000/stop | 1 | 11116.170 | 5601 | 10558 | 10929 | 11112 | 1000 | 2414789 | 204884 | 6209 | 3.664 | stop 1000 |
| after-1000-sqlite | Release/sqlite/n=1000/stop | 1 | 8882.818 | 4473 | 8324 | 8661 | 8879 | 1000 | 2392281 | 202898 | 4570 | 3.735 | stop 1000 |
| after-1000-sqlite | Poll/sqlite/n=1000/round | 1 | 9892.096 | 5294 | 9288 | 9620 | 9886 | 1000 | 1737645 | 106066 | 4423 | 4.389 | alive 1000 |
| after-1000-sqlite | Poll/sqlite/n=1000/round | 1 | 8671.909 | 4322 | 8121 | 8534 | 8668 | 1000 | 1726446 | 105606 | 4192 | 4.436 | alive 1000 |
| after-1000-sqlite | Watch/sqlite/n=1000/exit=all | 1 | 9011.427 | 4446 | 8409 | 8761 | 9008 | 1000 | 1973318 | 116432 | 4294 | 5.215 | alive 1000 |
| after-1000-sqlite | Watch/sqlite/n=1000/exit=all | 1 | 9328.287 | 4694 | 8730 | 9072 | 9323 | 1000 | 1979134 | 116575 | 4344 | 5.179 | alive 1000 |
| before-10000-sqlite-1 | Adopt/sqlite/n=10000/recorded | 1 | 126282.213 | 61755 | 119414 | 124897 | 126273 | 10000 | 118782855 | 2109169 | 159709 | 12.92 | alive 10000, list 3 |
| before-10000-sqlite-2 | Poll/sqlite/n=10000/round | 1 | 115190.896 | 57498 | 109069 | 113965 | 115184 | 10000 | 118199513 | 2014883 | 145105 | 12.91 | alive 10000, list 2 |
| before-10000-sqlite-3 | Release/sqlite/n=10000/stop | 1 | 212515.182 | 133545 | 206752 | 211500 | 212507 | 10000 | 49313933 | 2316968 | 261119 | 19.55 | stop 10000, list 3 |
| before-10000-sqlite-3 | Watch/sqlite/n=10000/exit=all | 1 | 113539.292 | 58625 | 108563 | 112566 | 113530 | 10000 | 19914364 | 1894981 | 142598 | 19.91 | alive 10000, list 1 |
| after-10000-sqlite-1 | Adopt/sqlite/n=10000/recorded | 1 | 83476.328 | 41239 | 78840 | 82611 | 83488 | 10000 | 17821095 | 1225177 | 41651 | 12.82 | alive 10124, list 2 |
| after-10000-sqlite-2 | Release/sqlite/n=10000/stop | 1 | 90375.829 | 44575 | 85687 | 89330 | 90366 | 10000 | 22390263 | 1266798 | 44095 | 16.29 | stop 10000, list 1 |
| after-10000-sqlite-2 | Poll/sqlite/n=10000/round | 1 | 87094.325 | 45913 | 82709 | 86254 | 87084 | 10000 | 17427255 | 1141000 | 42250 | 19.37 | alive 10229, list 1 |
| after-10000-sqlite-2 | Watch/sqlite/n=10000/exit=all | 1 | 89432.280 | 45126 | 84997 | 88396 | 89423 | 10000 | 19065791 | 1205724 | 47132 | 26.05 | alive 10000, list 1 |
| before-tmpfs-sqlite | Adopt/sqlite/n=10000/recorded | 1 | 113924.409 | 57310 | 107968 | 112747 | 113913 | 10000 | 118106324 | 2011860 | 139579 | 12.91 | alive 10001, list 2 |
| after-tmpfs-sqlite | Adopt/sqlite/n=10000/recorded | 1 | 19139.958 | 9547 | 18115 | 18867 | 19103 | 10000 | 17055795 | 1113704 | 34975 | 12.91 | alive 10000, list 1 |
| before-write-postgres-1 | Write/postgres/n=1000/claim | 1000 | 0.474 | 0.5087 | 0.6721 | 1.007 | 1.389 | 1000 | 290 | 14 | 0.3399 | 2.568 | none |
| before-write-postgres-1 | Write/postgres/n=1000/renew | 1000 | 0.123 | 0.1654 | 0.2281 | 0.2833 | 0.7767 | 1000 | 96 | 3 | 0.1289 | 2.572 | none |
| before-write-postgres-1 | Write/postgres/n=1000/observe | 1000 | 0.332 | 0.3781 | 0.5036 | 0.6121 | 1.083 | 1000 | 137 | 5 | 0.2612 | 2.578 | none |
| before-write-postgres-1 | Write/postgres/n=1000/intent | 1000 | 0.224 | 0.2679 | 0.3624 | 0.4820 | 0.9969 | 1000 | 87 | 3 | 0.2027 | 2.612 | none |
| before-write-postgres-1 | Write/postgres/n=1000/release | 1000 | 0.968 | 1.003 | 1.245 | 1.563 | 2.623 | 1000 | 608 | 27 | 0.6682 | 2.620 | none |
| before-write-postgres-1 | Write/postgres/n=10000/claim | 1000 | 0.471 | 0.5097 | 0.6579 | 0.8968 | 1.462 | 1000 | 290 | 14 | 0.3385 | 13.37 | none |
| before-write-postgres-1 | Write/postgres/n=10000/renew | 1000 | 0.123 | 0.1647 | 0.2223 | 0.2890 | 1.163 | 1000 | 96 | 3 | 0.1237 | 13.37 | none |
| before-write-postgres-1 | Write/postgres/n=10000/observe | 1000 | 0.333 | 0.3764 | 0.4852 | 0.7056 | 0.9651 | 1000 | 137 | 5 | 0.2609 | 13.37 | none |
| before-write-postgres-1 | Write/postgres/n=10000/intent | 1000 | 0.228 | 0.2724 | 0.3857 | 0.5524 | 1.016 | 1000 | 87 | 3 | 0.2083 | 13.40 | none |
| before-write-postgres-1 | Write/postgres/n=10000/release | 1000 | 1.006 | 1.036 | 1.252 | 1.597 | 2.456 | 1000 | 608 | 27 | 0.6735 | 13.40 | none |
| after-write-postgres-1 | Write/postgres/n=1000/claim | 1000 | 0.482 | 0.5287 | 0.6537 | 0.9284 | 1.423 | 1000 | 290 | 14 | 0.3424 | 2.563 | none |
| after-write-postgres-1 | Write/postgres/n=1000/renew | 1000 | 0.125 | 0.1646 | 0.2400 | 0.3476 | 0.8958 | 1000 | 96 | 3 | 0.1251 | 2.567 | none |
| after-write-postgres-1 | Write/postgres/n=1000/observe | 1000 | 0.346 | 0.3917 | 0.4983 | 0.5973 | 1.315 | 1000 | 137 | 5 | 0.2584 | 2.574 | none |
| after-write-postgres-1 | Write/postgres/n=1000/intent | 1000 | 0.254 | 0.3017 | 0.4019 | 0.4747 | 0.7583 | 1000 | 87 | 3 | 0.2058 | 2.606 | none |
| after-write-postgres-1 | Write/postgres/n=1000/release | 1000 | 0.987 | 1.020 | 1.236 | 1.565 | 2.237 | 1000 | 608 | 27 | 0.6629 | 2.620 | none |
| after-write-postgres-1 | Write/postgres/n=10000/claim | 1000 | 0.475 | 0.5190 | 0.6555 | 0.9382 | 3.384 | 1000 | 290 | 14 | 0.3407 | 13.37 | none |
| after-write-postgres-1 | Write/postgres/n=10000/renew | 1000 | 0.128 | 0.1710 | 0.2305 | 0.3037 | 0.6435 | 1000 | 96 | 3 | 0.1278 | 13.37 | none |
| after-write-postgres-1 | Write/postgres/n=10000/observe | 1000 | 0.356 | 0.3986 | 0.5183 | 0.6771 | 1.228 | 1000 | 137 | 5 | 0.2664 | 13.37 | none |
| after-write-postgres-1 | Write/postgres/n=10000/intent | 1000 | 0.369 | 0.3891 | 0.7909 | 1.149 | 3.431 | 1000 | 87 | 3 | 0.2898 | 13.40 | none |
| after-write-postgres-1 | Write/postgres/n=10000/release | 1000 | 1.013 | 1.043 | 1.295 | 1.640 | 2.435 | 1000 | 608 | 27 | 0.6665 | 13.40 | none |
| before-write-postgres-2 | Write/postgres/n=1000/claim | 1000 | 0.458 | 0.4960 | 0.6456 | 0.8533 | 1.475 | 1000 | 290 | 14 | 0.3264 | 2.562 | none |
| before-write-postgres-2 | Write/postgres/n=1000/renew | 1000 | 0.121 | 0.1583 | 0.2293 | 0.2995 | 0.8879 | 1000 | 96 | 3 | 0.1222 | 2.567 | none |
| before-write-postgres-2 | Write/postgres/n=1000/observe | 1000 | 0.318 | 0.3635 | 0.4678 | 0.5571 | 1.000 | 1000 | 137 | 5 | 0.2584 | 2.573 | none |
| before-write-postgres-2 | Write/postgres/n=1000/intent | 1000 | 0.224 | 0.2701 | 0.3537 | 0.4643 | 1.584 | 1000 | 87 | 3 | 0.2000 | 2.606 | none |
| before-write-postgres-2 | Write/postgres/n=1000/release | 1000 | 0.993 | 1.011 | 1.306 | 1.637 | 2.808 | 1000 | 608 | 27 | 0.6676 | 2.615 | none |
| before-write-postgres-2 | Write/postgres/n=10000/claim | 1000 | 0.474 | 0.5147 | 0.6514 | 0.7919 | 1.734 | 1000 | 290 | 14 | 0.3424 | 13.36 | none |
| before-write-postgres-2 | Write/postgres/n=10000/renew | 1000 | 0.114 | 0.1508 | 0.2149 | 0.3010 | 0.9321 | 1000 | 96 | 3 | 0.1226 | 13.36 | none |
| before-write-postgres-2 | Write/postgres/n=10000/observe | 1000 | 0.323 | 0.3663 | 0.4639 | 0.5295 | 1.366 | 1000 | 137 | 5 | 0.2556 | 13.37 | none |
| before-write-postgres-2 | Write/postgres/n=10000/intent | 1000 | 0.217 | 0.2634 | 0.3461 | 0.4043 | 1.354 | 1000 | 87 | 3 | 0.2025 | 13.39 | none |
| before-write-postgres-2 | Write/postgres/n=10000/release | 1000 | 0.971 | 1.003 | 1.201 | 1.462 | 2.636 | 1000 | 608 | 27 | 0.6503 | 13.41 | none |
| after-write-postgres-2 | Write/postgres/n=1000/claim | 1000 | 0.492 | 0.5319 | 0.6910 | 1.027 | 1.479 | 1000 | 290 | 14 | 0.3473 | 2.561 | none |
| after-write-postgres-2 | Write/postgres/n=1000/renew | 1000 | 0.128 | 0.1702 | 0.2446 | 0.3808 | 0.6496 | 1000 | 96 | 3 | 0.1270 | 2.571 | none |
| after-write-postgres-2 | Write/postgres/n=1000/observe | 1000 | 0.345 | 0.3907 | 0.5095 | 0.5956 | 0.9514 | 1000 | 137 | 5 | 0.2599 | 2.579 | none |
| after-write-postgres-2 | Write/postgres/n=1000/intent | 1000 | 0.286 | 0.3328 | 0.4645 | 0.5915 | 0.9275 | 1000 | 87 | 3 | 0.2272 | 2.611 | none |
| after-write-postgres-2 | Write/postgres/n=1000/release | 1000 | 1.174 | 1.125 | 1.974 | 2.780 | 6.373 | 1000 | 608 | 27 | 0.7764 | 2.618 | none |
| after-write-postgres-2 | Write/postgres/n=10000/claim | 1000 | 0.473 | 0.5110 | 0.6731 | 0.9155 | 1.701 | 1000 | 290 | 14 | 0.3313 | 13.37 | none |
| after-write-postgres-2 | Write/postgres/n=10000/renew | 1000 | 0.121 | 0.1623 | 0.2211 | 0.2678 | 0.9301 | 1000 | 96 | 3 | 0.1246 | 13.37 | none |
| after-write-postgres-2 | Write/postgres/n=10000/observe | 1000 | 0.344 | 0.3889 | 0.5002 | 0.5767 | 0.9795 | 1000 | 137 | 5 | 0.2602 | 13.37 | none |
| after-write-postgres-2 | Write/postgres/n=10000/intent | 1000 | 0.251 | 0.2997 | 0.3816 | 0.4283 | 0.8180 | 1000 | 87 | 3 | 0.2057 | 13.40 | none |
| after-write-postgres-2 | Write/postgres/n=10000/release | 1000 | 1.036 | 1.067 | 1.304 | 1.480 | 2.253 | 1000 | 608 | 27 | 0.6877 | 13.40 | none |
| before-write-postgres-3 | Write/postgres/n=1000/claim | 1000 | 0.471 | 0.5093 | 0.6513 | 0.9039 | 1.307 | 1000 | 290 | 14 | 0.3402 | 2.562 | none |
| before-write-postgres-3 | Write/postgres/n=1000/renew | 1000 | 0.128 | 0.1696 | 0.2454 | 0.3823 | 0.8233 | 1000 | 96 | 3 | 0.1303 | 2.567 | none |
| before-write-postgres-3 | Write/postgres/n=1000/observe | 1000 | 0.329 | 0.3768 | 0.4836 | 0.5528 | 0.8535 | 1000 | 137 | 5 | 0.2581 | 2.572 | none |
| before-write-postgres-3 | Write/postgres/n=1000/intent | 1000 | 0.220 | 0.2654 | 0.3432 | 0.3888 | 0.6154 | 1000 | 87 | 3 | 0.1969 | 2.606 | none |
| before-write-postgres-3 | Write/postgres/n=1000/release | 1000 | 0.958 | 0.9930 | 1.200 | 1.473 | 2.516 | 1000 | 608 | 27 | 0.6576 | 2.616 | none |
| before-write-postgres-3 | Write/postgres/n=10000/claim | 1000 | 0.481 | 0.5215 | 0.6833 | 0.9275 | 1.558 | 1000 | 290 | 14 | 0.3408 | 13.36 | none |
| before-write-postgres-3 | Write/postgres/n=10000/renew | 1000 | 0.127 | 0.1701 | 0.2322 | 0.3266 | 1.065 | 1000 | 96 | 3 | 0.1315 | 13.36 | none |
| before-write-postgres-3 | Write/postgres/n=10000/observe | 1000 | 0.332 | 0.3753 | 0.4873 | 0.5814 | 1.286 | 1000 | 137 | 5 | 0.2601 | 13.37 | none |
| before-write-postgres-3 | Write/postgres/n=10000/intent | 1000 | 0.225 | 0.2677 | 0.3649 | 0.5055 | 1.137 | 1000 | 87 | 3 | 0.2018 | 13.40 | none |
| before-write-postgres-3 | Write/postgres/n=10000/release | 1000 | 0.979 | 1.016 | 1.211 | 1.495 | 2.079 | 1000 | 608 | 27 | 0.6610 | 13.40 | none |
| after-write-postgres-3 | Write/postgres/n=1000/claim | 1000 | 0.463 | 0.5055 | 0.6396 | 0.9590 | 1.502 | 1000 | 290 | 14 | 0.3294 | 2.557 | none |
| after-write-postgres-3 | Write/postgres/n=1000/renew | 1000 | 0.123 | 0.1630 | 0.2346 | 0.3153 | 0.8955 | 1000 | 96 | 3 | 0.1250 | 2.566 | none |
| after-write-postgres-3 | Write/postgres/n=1000/observe | 1000 | 0.344 | 0.3893 | 0.5023 | 0.6639 | 1.339 | 1000 | 137 | 5 | 0.2612 | 2.574 | none |
| after-write-postgres-3 | Write/postgres/n=1000/intent | 1000 | 0.255 | 0.3003 | 0.3985 | 0.4757 | 0.9714 | 1000 | 87 | 3 | 0.2054 | 2.606 | none |
| after-write-postgres-3 | Write/postgres/n=1000/release | 1000 | 0.962 | 0.9957 | 1.226 | 1.614 | 2.269 | 1000 | 608 | 27 | 0.6630 | 2.615 | none |
| after-write-postgres-3 | Write/postgres/n=10000/claim | 1000 | 0.464 | 0.5058 | 0.6390 | 0.8079 | 1.593 | 1000 | 290 | 14 | 0.3286 | 13.36 | none |
| after-write-postgres-3 | Write/postgres/n=10000/renew | 1000 | 0.128 | 0.1695 | 0.2360 | 0.3759 | 0.8420 | 1000 | 96 | 3 | 0.1317 | 13.36 | none |
| after-write-postgres-3 | Write/postgres/n=10000/observe | 1000 | 0.359 | 0.4004 | 0.5210 | 0.6854 | 2.250 | 1000 | 137 | 5 | 0.2658 | 13.37 | none |
| after-write-postgres-3 | Write/postgres/n=10000/intent | 1000 | 0.263 | 0.3083 | 0.3929 | 0.4989 | 1.062 | 1000 | 87 | 3 | 0.2104 | 13.39 | none |
| after-write-postgres-3 | Write/postgres/n=10000/release | 1000 | 1.034 | 1.052 | 1.361 | 1.825 | 2.214 | 1000 | 608 | 27 | 0.6878 | 13.40 | none |
| before-write-sqlite | Write/sqlite/n=1000/claim | 400 | 4.101 | 4.148 | 5.589 | 7.438 | 13.08 | 400.0 | 327 | 13 | 0.9168 | 2.475 | none |
| before-write-sqlite | Write/sqlite/n=1000/renew | 400 | 3.694 | 3.831 | 5.417 | 7.475 | 9.097 | 400.0 | 48 | 2 | 0.3996 | 2.510 | none |
| before-write-sqlite | Write/sqlite/n=1000/observe | 400 | 3.353 | 3.301 | 4.615 | 6.681 | 8.219 | 400.0 | 123 | 6 | 0.4839 | 2.549 | none |
| before-write-sqlite | Write/sqlite/n=1000/intent | 400 | 3.226 | 3.135 | 4.478 | 6.398 | 12.16 | 400.0 | 59 | 3 | 0.4581 | 2.540 | none |
| before-write-sqlite | Write/sqlite/n=1000/release | 400 | 3.508 | 3.460 | 4.867 | 6.961 | 13.88 | 400.0 | 562 | 23 | 0.8125 | 2.558 | none |
| before-write-sqlite | Write/sqlite/n=10000/claim | 400 | 3.691 | 3.742 | 4.888 | 6.389 | 7.528 | 400.0 | 326 | 13 | 0.9273 | 13.39 | none |
| before-write-sqlite | Write/sqlite/n=10000/renew | 400 | 3.360 | 3.286 | 4.670 | 6.501 | 8.346 | 400.0 | 48 | 2 | 0.4315 | 13.38 | none |
| before-write-sqlite | Write/sqlite/n=10000/observe | 400 | 3.262 | 3.206 | 4.573 | 6.545 | 8.871 | 400.0 | 123 | 6 | 0.4999 | 13.39 | none |
| before-write-sqlite | Write/sqlite/n=10000/intent | 400 | 3.144 | 3.136 | 4.421 | 5.959 | 6.553 | 400.0 | 59 | 3 | 0.4445 | 13.38 | none |
| before-write-sqlite | Write/sqlite/n=10000/release | 400 | 3.566 | 3.573 | 4.838 | 6.605 | 8.682 | 400.0 | 562 | 23 | 0.8092 | 13.40 | none |
| after-write-sqlite | Write/sqlite/n=1000/claim | 400 | 4.049 | 4.166 | 5.161 | 6.523 | 8.090 | 400.0 | 327 | 13 | 1.100 | 2.481 | none |
| after-write-sqlite | Write/sqlite/n=1000/renew | 400 | 3.029 | 3.010 | 4.406 | 6.089 | 11.68 | 400.0 | 48 | 2 | 0.3804 | 2.489 | none |
| after-write-sqlite | Write/sqlite/n=1000/observe | 400 | 3.275 | 3.212 | 4.587 | 6.557 | 8.251 | 400.0 | 123 | 6 | 0.5440 | 2.494 | none |
| after-write-sqlite | Write/sqlite/n=1000/intent | 400 | 3.566 | 2.954 | 6.660 | 16.43 | 22.23 | 400.0 | 59 | 3 | 0.4709 | 2.489 | none |
| after-write-sqlite | Write/sqlite/n=1000/release | 400 | 3.763 | 3.863 | 4.995 | 6.846 | 12.73 | 400.0 | 562 | 23 | 0.8921 | 2.522 | none |
| after-write-sqlite | Write/sqlite/n=10000/claim | 400 | 3.923 | 4.046 | 5.043 | 6.281 | 7.687 | 400.0 | 326 | 13 | 1.016 | 13.38 | none |
| after-write-sqlite | Write/sqlite/n=10000/renew | 400 | 3.013 | 3.006 | 4.339 | 5.919 | 7.742 | 400.0 | 48 | 2 | 0.4089 | 13.38 | none |
| after-write-sqlite | Write/sqlite/n=10000/observe | 400 | 3.334 | 3.309 | 4.668 | 6.956 | 8.002 | 400.0 | 123 | 6 | 0.5580 | 13.38 | none |
| after-write-sqlite | Write/sqlite/n=10000/intent | 400 | 3.204 | 3.212 | 4.495 | 6.804 | 8.179 | 400.0 | 59 | 3 | 0.4956 | 13.38 | none |
| after-write-sqlite | Write/sqlite/n=10000/release | 400 | 3.805 | 3.877 | 5.038 | 7.088 | 10.02 | 400.0 | 562 | 23 | 0.8861 | 13.40 | none |
| before-again-postgres-1 | Poll/postgres/n=10000/round | 1 | 98586.136 | 56174 | 94426 | 97760 | 98581 | 10000 | 12567910 | 1202589 | 14214 | 14.16 | alive 10001, list 2 |
| before-again-postgres-1 | Watch/postgres/n=10000/exit=all | 1 | 91047.702 | 51998 | 87738 | 90385 | 91041 | 10000 | 14276945 | 1198994 | 14984 | 20.98 | alive 10000, list 1 |
| before-again-postgres-2 | Release/postgres/n=10000/stop | 1 | 270441.560 | 188678 | 267216 | 269905 | 270440 | 10000 | 19461135 | 1610277 | 23434 | 21.87 | stop 10000, list 5 |
| after-again-postgres | Poll/postgres/n=10000/round | 1 | 9657.301 | 4829 | 9133 | 9517 | 9640 | 10000 | 11550676 | 1012138 | 9620 | 14.17 | alive 10000 |
| after-again-postgres | Poll/postgres/n=10000/round | 1 | 9754.756 | 4888 | 9215 | 9600 | 9728 | 10000 | 11549366 | 1011953 | 9692 | 14.35 | alive 10000 |
| after-again-postgres | Poll/postgres/n=10000/round | 1 | 9713.013 | 4991 | 9177 | 9553 | 9683 | 10000 | 11550266 | 1012301 | 9928 | 14.60 | alive 10000 |
| after-again-postgres | Watch/postgres/n=10000/exit=all | 1 | 9867.618 | 5102 | 9372 | 9764 | 9861 | 10000 | 13736048 | 1100716 | 11378 | 21.25 | alive 10000 |
| after-again-postgres | Watch/postgres/n=10000/exit=all | 1 | 8662.640 | 4453 | 8212 | 8555 | 8646 | 10000 | 13738543 | 1100045 | 9703 | 21.32 | alive 10000 |
| after-again-postgres | Watch/postgres/n=10000/exit=all | 1 | 8433.600 | 4333 | 8024 | 8347 | 8428 | 10000 | 13720149 | 1099048 | 9824 | 21.35 | alive 10000 |
| after-again-rounds-postgres | Poll/postgres/n=1000/round | 1 | 790.583 | 406.1 | 748.8 | 778.8 | 788.7 | 1000 | 1155970 | 101744 | 833.1 | 3.834 | alive 1000 |
| after-again-rounds-postgres | Poll/postgres/n=1000/round | 1 | 776.598 | 396.8 | 737.4 | 766.6 | 776.2 | 1000 | 1154461 | 101482 | 824.7 | 3.993 | alive 1000 |
| after-again-rounds-postgres | Poll/postgres/n=1000/round | 1 | 790.532 | 405.0 | 747.6 | 777.2 | 787.0 | 1000 | 1155749 | 101751 | 841.8 | 4.157 | alive 1000 |
| after-again-rounds-postgres | Poll/postgres/n=1000/round | 1 | 789.993 | 405.2 | 744.9 | 776.9 | 787.0 | 1000 | 1154920 | 101555 | 832.3 | 4.134 | alive 1000 |
| after-again-rounds-postgres | Poll/postgres/n=1000/round | 1 | 793.277 | 403.6 | 749.7 | 779.3 | 791.6 | 1000 | 1154291 | 101449 | 840.1 | 4.422 | alive 1000 |
| after-again-rounds-postgres | Poll/postgres/n=1000/round | 1 | 795.885 | 400.5 | 750.2 | 781.8 | 792.7 | 1000 | 1154496 | 101496 | 840.3 | 4.189 | alive 1000 |
| after-again-rounds-postgres | Poll/postgres/n=10000/round | 1 | 8178.716 | 4089 | 7722 | 8053 | 8163 | 10000 | 11550326 | 1011878 | 8002 | 15.15 | alive 10000 |
| after-again-rounds-postgres | Poll/postgres/n=10000/round | 1 | 8244.620 | 4135 | 7796 | 8126 | 8237 | 10000 | 11548424 | 1011597 | 8026 | 15.16 | alive 10000 |
| after-again-rounds-postgres | Poll/postgres/n=10000/round | 1 | 8233.377 | 4124 | 7758 | 8092 | 8203 | 10000 | 11548588 | 1011787 | 8133 | 15.19 | alive 10000 |
| after-again-rounds-postgres | Poll/postgres/n=10000/round | 1 | 8213.560 | 4188 | 7775 | 8101 | 8205 | 10000 | 11548521 | 1011738 | 8096 | 15.38 | alive 10000 |
| after-again-rounds-postgres | Poll/postgres/n=10000/round | 1 | 8163.755 | 4097 | 7712 | 8041 | 8155 | 10000 | 11547505 | 1011534 | 7993 | 15.37 | alive 10000 |
| after-again-rounds-postgres | Poll/postgres/n=10000/round | 1 | 8291.045 | 4163 | 7822 | 8156 | 8276 | 10000 | 11547868 | 1011644 | 8112 | 15.34 | alive 10000 |
| after-again-release-postgres | Release/postgres/n=10000/stop | 1 | 12692.521 | 6448 | 12045 | 12539 | 12662 | 10000 | 17109883 | 1216144 | 14112 | 14.24 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/stop | 1 | 13697.861 | 6930 | 12981 | 13531 | 13668 | 10000 | 17107982 | 1216288 | 14301 | 14.39 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/stop | 1 | 11562.275 | 5825 | 10993 | 11436 | 11547 | 10000 | 17107232 | 1215472 | 14219 | 14.48 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/stop | 1 | 12774.909 | 6499 | 12131 | 12637 | 12763 | 10000 | 17106929 | 1216008 | 13798 | 14.61 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/stop | 1 | 13701.708 | 6983 | 13100 | 13568 | 13695 | 10000 | 17107473 | 1216266 | 14290 | 14.69 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/stale | 1 | 13399.786 | 6743 | 12742 | 13255 | 13391 | 10000 | 17107088 | 1216002 | 13843 | 14.67 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/stale | 1 | 14445.709 | 7248 | 13688 | 14285 | 14435 | 10000 | 17107102 | 1216283 | 14095 | 14.71 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/stale | 1 | 15488.385 | 7762 | 14735 | 15341 | 15482 | 10000 | 17106812 | 1216213 | 14266 | 14.72 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/stale | 1 | 17065.330 | 8907 | 16219 | 16884 | 17042 | 10000 | 17107434 | 1216254 | 14433 | 14.64 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/stale | 1 | 17249.190 | 8841 | 16356 | 17032 | 17210 | 10000 | 17107312 | 1216316 | 14335 | 14.69 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/analyzed | 1 | 21339.136 | 10688 | 20206 | 21057 | 21275 | 10000 | 17107334 | 1215673 | 15577 | 14.76 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/analyzed | 1 | 22864.785 | 11473 | 21720 | 22623 | 22847 | 10000 | 17107984 | 1215972 | 15305 | 14.75 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/analyzed | 1 | 22394.421 | 11116 | 21261 | 22162 | 22386 | 10000 | 17107683 | 1216007 | 14675 | 14.86 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/analyzed | 1 | 23364.413 | 12043 | 22243 | 23097 | 23307 | 10000 | 17108576 | 1216385 | 14272 | 14.88 | stop 10000 |
| after-again-release-postgres | Release/postgres/n=10000/analyzed | 1 | 22049.290 | 11237 | 20961 | 21820 | 22037 | 10000 | 17108456 | 1216425 | 13128 | 14.78 | stop 10000 |
| before-again-1000-postgres | Poll/postgres/n=1000/round | 1 | 1356.258 | 770.9 | 1305 | 1345 | 1356 | 1000 | 1157596 | 101802 | 898.3 | 3.686 | alive 1000 |
| before-again-1000-postgres | Poll/postgres/n=1000/round | 1 | 1448.051 | 776.4 | 1383 | 1432 | 1445 | 1000 | 1157292 | 101775 | 928.4 | 3.866 | alive 1000 |
| before-again-1000-postgres | Poll/postgres/n=1000/round | 1 | 1464.857 | 791.4 | 1402 | 1451 | 1462 | 1000 | 1156924 | 101700 | 893.3 | 3.967 | alive 1000 |
| before-again-sqlite-1 | Poll/sqlite/n=10000/round | 1 | 118659.687 | 59272 | 112458 | 117375 | 118648 | 10000 | 118265943 | 2015932 | 149781 | 12.99 | alive 10002, list 2 |
| before-again-sqlite-1 | Watch/sqlite/n=10000/exit=all | 1 | 118935.197 | 61103 | 113211 | 117592 | 118929 | 10000 | 19622916 | 1297690 | 152767 | 19.74 | alive 10000, list 2 |
| before-again-sqlite-2 | Release/sqlite/n=10000/stop | 1 | 209317.770 | 130905 | 203410 | 208165 | 209308 | 10000 | 48567120 | 1617050 | 255941 | 19.39 | stop 10000, list 3 |
| after-again-sqlite | Release/sqlite/n=10000/stop | 1 | 96598.300 | 49256 | 92168 | 95668 | 96594 | 10000 | 23742466 | 1973826 | 54001 | 21.17 | stop 10000, list 2 |
| after-again-sqlite | Poll/sqlite/n=10000/round | 1 | 86767.692 | 43219 | 82541 | 85940 | 86761 | 10000 | 17105226 | 1121165 | 42888 | 19.35 | alive 10037, list 1 |
| after-again-sqlite | Watch/sqlite/n=10000/exit=all | 1 | 89399.184 | 45135 | 84767 | 88349 | 89388 | 10000 | 20006400 | 1854332 | 46559 | 26.21 | alive 10000, list 1 |
| old-wait-postgres | Poll/postgres/n=1000/round | 1 | 862.907 | 458.8 | 820.7 | 852.8 | 862.7 | 1000 | 1155783 | 101668 | 916.9 | 3.911 | alive 1000 |
| old-wait-postgres | Poll/postgres/n=10000/round | 1 | 8462.798 | 4273 | 8012 | 8347 | 8454 | 10000 | 11550466 | 1011937 | 8179 | 15.07 | alive 10000 |
| after-again-rounds-cut-postgres | Poll/postgres/n=1000/round | 1 | 807.192 | – | – | – | – | – | – | – | 869.7 | – | alive 1000 |
| after-again-rounds-cut-postgres | Poll/postgres/n=1000/round | 1 | 802.539 | – | – | – | – | – | – | – | 844.7 | – | alive 1000 |
| after-again-rounds-cut-postgres | Poll/postgres/n=1000/round | 1 | 932.817 | – | – | – | – | – | – | – | 987.9 | – | alive 1000 |
| after-again-rounds-cut-postgres | Poll/postgres/n=1000/round | 1 | 805.190 | – | – | – | – | – | – | – | 840.0 | – | alive 1000 |
| after-again-rounds-cut-postgres | Poll/postgres/n=1000/round | 1 | 802.824 | – | – | – | – | – | – | – | 863.8 | – | alive 1000 |
| after-again-rounds-cut-postgres | Poll/postgres/n=1000/round | 1 | 801.529 | – | – | – | – | – | – | – | 852.4 | – | alive 1000 |
| after-again-rounds-cut-postgres | Poll/postgres/n=10000/round | 1 | 8555.798 | – | – | – | – | – | – | – | 8352 | – | alive 10000 |
| after-again-rounds-cut-postgres | Poll/postgres/n=10000/round | 1 | 8642.559 | – | – | – | – | – | – | – | 8425 | – | alive 10000 |
| after-again-rounds-cut-postgres | Poll/postgres/n=10000/round | 1 | 9255.280 | – | – | – | – | – | – | – | 9247 | – | alive 10000 |
| after-again-rounds-cut-postgres | Poll/postgres/n=10000/round | 1 | 11287.313 | – | – | – | – | – | – | – | 12215 | – | alive 10000 |
| after-again-rounds-cut-postgres | Poll/postgres/n=10000/round | 1 | 9608.995 | – | – | – | – | – | – | – | 9639 | – | alive 10000 |
| after-again-rounds-cut-postgres | Poll/postgres/n=10000/round | 1 | 9659.778 | – | – | – | – | – | – | – | 9862 | – | alive 10000 |
| before-uncertain-sqlite | Adopt/sqlite/n=10000/uncertain | 1 | 107315.534 | 52228 | 101377 | 106122 | 107313 | 10000 | 119352570 | 2164532 | 137519 | 13.10 | find 10000, alive 10003, list 2 |
| after-uncertain-sqlite | Adopt/sqlite/n=10000/uncertain | 1 | 90097.965 | 45780 | 85727 | 89257 | 90099 | 10000 | 18374510 | 1232479 | 44583 | 12.96 | find 10000, alive 10179, list 2 |

## Raw output

Of both days. Whitespace is squeezed and Go's four header lines are left out. `sqlite-10000`
is the run that did not finish.

```text
# run turns
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Register|Lookup)$' -benchtime=100x -resource.attempts=10000
21:28:05 up 8:50, 0 user, load average: 5.04, 6.24, 7.82
BenchmarkResourceRegister/postgres/n=100/disabled-32 100 2057552 ns/op 1.517 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 486.0 items/s 1.443 live-heap-MB 6.014 max-ms 2.121 p50-ms 2.743 p95-ms 2.993 p99-ms 100.0 samples 13810 B/op 272 allocs/op
BenchmarkResourceRegister/postgres/n=100/empty-32 100 2366594 ns/op 1.181 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 422.5 items/s 1.518 live-heap-MB 10.28 max-ms 2.233 p50-ms 5.104 p95-ms 9.950 p99-ms 100.0 samples 21839 B/op 428 allocs/op
BenchmarkResourceRegister/postgres/n=100/held-32 100 3322120 ns/op 1.934 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 301.0 items/s 1.550 live-heap-MB 18.77 max-ms 3.144 p50-ms 5.796 p95-ms 11.90 p99-ms 100.0 samples 70620 B/op 1259 allocs/op
BenchmarkResourceRegister/postgres/n=100/hold-32 100 6842005 ns/op 3.891 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 146.2 items/s 1.577 live-heap-MB 14.95 max-ms 5.928 p50-ms 13.86 p95-ms 14.36 p99-ms 100.0 samples 122226 B/op 2621 allocs/op
BenchmarkResourceRegister/postgres/n=1000/disabled-32 100 1857815 ns/op 1.405 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 538.3 items/s 2.815 live-heap-MB 8.809 max-ms 2.209 p50-ms 2.646 p95-ms 3.375 p99-ms 100.0 samples 13813 B/op 272 allocs/op
BenchmarkResourceRegister/postgres/n=1000/empty-32 100 3064242 ns/op 2.227 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 326.3 items/s 2.885 live-heap-MB 9.379 max-ms 3.200 p50-ms 3.696 p95-ms 5.697 p99-ms 100.0 samples 21816 B/op 428 allocs/op
BenchmarkResourceRegister/postgres/n=1000/held-32 100 5276782 ns/op 3.770 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 189.5 items/s 2.913 live-heap-MB 8.184 max-ms 5.741 p50-ms 6.655 p95-ms 7.028 p99-ms 100.0 samples 70435 B/op 1258 allocs/op
BenchmarkResourceRegister/postgres/n=1000/hold-32 100 12350849 ns/op 8.782 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 80.97 items/s 2.934 live-heap-MB 15.84 max-ms 12.42 p50-ms 14.49 p95-ms 15.53 p99-ms 100.0 samples 121904 B/op 2621 allocs/op
BenchmarkResourceRegister/postgres/n=10000/disabled-32 100 767059 ns/op 0.5100 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1304 items/s 13.74 live-heap-MB 1.533 max-ms 0.7870 p50-ms 1.227 p95-ms 1.316 p99-ms 100.0 samples 13736 B/op 272 allocs/op
BenchmarkResourceRegister/postgres/n=10000/empty-32 100 1062146 ns/op 0.6725 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 941.5 items/s 13.81 live-heap-MB 2.883 max-ms 1.066 p50-ms 1.428 p95-ms 1.621 p99-ms 100.0 samples 21707 B/op 428 allocs/op
BenchmarkResourceRegister/postgres/n=10000/held-32 100 2013838 ns/op 1.248 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 496.6 items/s 13.84 live-heap-MB 2.996 max-ms 2.031 p50-ms 2.698 p95-ms 2.882 p99-ms 100.0 samples 69959 B/op 1258 allocs/op
BenchmarkResourceRegister/postgres/n=10000/hold-32 100 4596012 ns/op 2.973 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 217.6 items/s 13.86 live-heap-MB 14.33 max-ms 4.350 p50-ms 6.456 p95-ms 8.103 p99-ms 100.0 samples 121280 B/op 2620 allocs/op
BenchmarkResourceRegister/sqlite/n=100/disabled-32 100 6923295 ns/op 0.9441 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 144.4 items/s 8.813 live-heap-MB 14.17 max-ms 6.556 p50-ms 10.99 p95-ms 13.79 p99-ms 100.0 samples 19815 B/op 467 allocs/op
BenchmarkResourceRegister/sqlite/n=100/empty-32 100 7280813 ns/op 1.350 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 137.3 items/s 8.869 live-heap-MB 14.04 max-ms 6.853 p50-ms 11.09 p95-ms 13.28 p99-ms 100.0 samples 28747 B/op 690 allocs/op
BenchmarkResourceRegister/sqlite/n=100/held-32 100 7254998 ns/op 1.756 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 137.8 items/s 8.915 live-heap-MB 13.37 max-ms 7.258 p50-ms 10.33 p95-ms 12.26 p99-ms 100.0 samples 70053 B/op 1593 allocs/op
BenchmarkResourceRegister/sqlite/n=100/hold-32 100 8135998 ns/op 2.464 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 122.9 items/s 8.938 live-heap-MB 30.57 max-ms 7.700 p50-ms 11.43 p95-ms 13.54 p99-ms 100.0 samples 115760 B/op 2776 allocs/op
BenchmarkResourceRegister/sqlite/n=1000/disabled-32 100 6963572 ns/op 0.9895 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 143.6 items/s 10.27 live-heap-MB 16.06 max-ms 6.444 p50-ms 12.04 p95-ms 14.64 p99-ms 100.0 samples 20226 B/op 467 allocs/op
BenchmarkResourceRegister/sqlite/n=1000/empty-32 100 6688308 ns/op 1.234 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 149.5 items/s 10.32 live-heap-MB 12.74 max-ms 6.763 p50-ms 8.996 p95-ms 11.84 p99-ms 100.0 samples 29092 B/op 689 allocs/op
BenchmarkResourceRegister/sqlite/n=1000/held-32 100 7103214 ns/op 1.714 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 140.8 items/s 10.36 live-heap-MB 17.07 max-ms 7.121 p50-ms 9.090 p95-ms 11.41 p99-ms 100.0 samples 70015 B/op 1592 allocs/op
BenchmarkResourceRegister/sqlite/n=1000/hold-32 100 8017644 ns/op 2.569 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 124.7 items/s 10.35 live-heap-MB 16.13 max-ms 7.715 p50-ms 11.45 p95-ms 13.01 p99-ms 100.0 samples 115846 B/op 2776 allocs/op
BenchmarkResourceRegister/sqlite/n=10000/disabled-32 100 6222382 ns/op 0.9716 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 160.7 items/s 21.36 live-heap-MB 11.53 max-ms 6.383 p50-ms 8.354 p95-ms 11.39 p99-ms 100.0 samples 20169 B/op 467 allocs/op
BenchmarkResourceRegister/sqlite/n=10000/empty-32 100 8355283 ns/op 1.487 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 119.7 items/s 21.39 live-heap-MB 19.71 max-ms 7.452 p50-ms 13.19 p95-ms 17.96 p99-ms 100.0 samples 28954 B/op 689 allocs/op
BenchmarkResourceRegister/sqlite/n=10000/held-32 100 11035131 ns/op 1.983 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 90.62 items/s 21.44 live-heap-MB 64.37 max-ms 11.40 p50-ms 14.81 p95-ms 29.13 p99-ms 100.0 samples 70040 B/op 1593 allocs/op
BenchmarkResourceRegister/sqlite/n=10000/hold-32 100 7987288 ns/op 2.518 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 125.2 items/s 21.47 live-heap-MB 17.76 max-ms 7.793 p50-ms 11.30 p95-ms 13.36 p99-ms 100.0 samples 115713 B/op 2776 allocs/op
BenchmarkResourceLookup/postgres/n=100/empty-32 100 337794 ns/op 0.1946 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 16.73 live-heap-MB 0.6007 max-ms 0.3817 p50-ms 0.4843 p95-ms 0.5372 p99-ms 100.0 samples 6265 B/op 104 allocs/op
BenchmarkResourceLookup/postgres/n=100/look-32 100 307009 ns/op 0.2234 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 6514 items/s 16.76 live-heap-MB 0.6654 max-ms 0.3373 p50-ms 0.5117 p95-ms 0.5490 p99-ms 100.0 samples 14990 B/op 231 allocs/op
BenchmarkResourceLookup/postgres/n=100/instance-32 100 440712 ns/op 0.3366 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 4538 items/s 16.76 live-heap-MB 2.115 max-ms 0.4329 p50-ms 0.9319 p95-ms 1.388 p99-ms 100.0 samples 17942 B/op 252 allocs/op
BenchmarkResourceLookup/postgres/n=100/all-32 100 957087 ns/op 0.8516 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 104484 items/s 16.77 live-heap-MB 2.391 max-ms 0.9661 p50-ms 1.318 p95-ms 2.260 p99-ms 100.0 samples 490305 B/op 5733 allocs/op
BenchmarkResourceLookup/postgres/n=1000/empty-32 100 236161 ns/op 0.1962 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 17.96 live-heap-MB 1.334 max-ms 0.2461 p50-ms 0.5016 p95-ms 0.7830 p99-ms 100.0 samples 6269 B/op 104 allocs/op
BenchmarkResourceLookup/postgres/n=1000/look-32 100 355362 ns/op 0.3178 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 5628 items/s 17.98 live-heap-MB 0.8505 max-ms 0.4002 p50-ms 0.6466 p95-ms 0.7888 p99-ms 100.0 samples 14986 B/op 231 allocs/op
BenchmarkResourceLookup/postgres/n=1000/instance-32 100 297568 ns/op 0.2433 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 6721 items/s 17.98 live-heap-MB 0.7866 max-ms 0.3321 p50-ms 0.5027 p95-ms 0.7765 p99-ms 100.0 samples 17939 B/op 252 allocs/op
BenchmarkResourceLookup/postgres/n=1000/all-32 100 6058140 ns/op 6.261 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 165067 items/s 17.99 live-heap-MB 10.83 max-ms 5.630 p50-ms 8.704 p95-ms 9.588 p99-ms 100.0 samples 5232538 B/op 56159 allocs/op
BenchmarkResourceLookup/postgres/n=10000/empty-32 100 503513 ns/op 0.5161 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 28.75 live-heap-MB 1.510 max-ms 0.6027 p50-ms 0.8862 p95-ms 1.424 p99-ms 100.0 samples 6281 B/op 104 allocs/op
BenchmarkResourceLookup/postgres/n=10000/look-32 100 554527 ns/op 0.5185 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 3607 items/s 28.77 live-heap-MB 2.314 max-ms 0.6693 p50-ms 0.8551 p95-ms 0.9299 p99-ms 100.0 samples 14994 B/op 231 allocs/op
BenchmarkResourceLookup/postgres/n=10000/instance-32 100 664442 ns/op 0.5667 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 3010 items/s 28.78 live-heap-MB 1.467 max-ms 0.7675 p50-ms 1.051 p95-ms 1.093 p99-ms 100.0 samples 17935 B/op 252 allocs/op
BenchmarkResourceLookup/postgres/n=10000/all-32 100 65651020 ns/op 73.96 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 152321 items/s 28.80 live-heap-MB 114.1 max-ms 64.65 p50-ms 77.36 p95-ms 86.21 p99-ms 100.0 samples 58336446 B/op 560262 allocs/op
BenchmarkResourceLookup/sqlite/n=100/empty-32 100 223244 ns/op 0.3560 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 23.57 live-heap-MB 0.5601 max-ms 0.3423 p50-ms 0.4543 p95-ms 0.5554 p99-ms 100.0 samples 7043 B/op 176 allocs/op
BenchmarkResourceLookup/sqlite/n=100/look-32 100 321765 ns/op 0.4916 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 6216 items/s 23.57 live-heap-MB 1.195 max-ms 0.4418 p50-ms 0.6181 p95-ms 0.9699 p99-ms 100.0 samples 14583 B/op 308 allocs/op
BenchmarkResourceLookup/sqlite/n=100/instance-32 100 252516 ns/op 0.4474 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 7920 items/s 23.57 live-heap-MB 0.9574 max-ms 0.4245 p50-ms 0.5835 p95-ms 0.6927 p99-ms 100.0 samples 15950 B/op 340 allocs/op
BenchmarkResourceLookup/sqlite/n=100/all-32 100 1204963 ns/op 1.656 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 82990 items/s 23.58 live-heap-MB 2.267 max-ms 1.309 p50-ms 1.784 p95-ms 2.080 p99-ms 100.0 samples 520363 B/op 7815 allocs/op
BenchmarkResourceLookup/sqlite/n=1000/empty-32 100 250816 ns/op 0.4280 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 24.79 live-heap-MB 0.5909 max-ms 0.3443 p50-ms 0.4884 p95-ms 0.5479 p99-ms 100.0 samples 7047 B/op 176 allocs/op
BenchmarkResourceLookup/sqlite/n=1000/look-32 100 278901 ns/op 0.4129 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 7171 items/s 24.80 live-heap-MB 0.5965 max-ms 0.3905 p50-ms 0.5282 p95-ms 0.5720 p99-ms 100.0 samples 14600 B/op 308 allocs/op
BenchmarkResourceLookup/sqlite/n=1000/instance-32 100 213632 ns/op 0.3452 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 9362 items/s 24.80 live-heap-MB 0.5707 max-ms 0.3483 p50-ms 0.4904 p95-ms 0.5353 p99-ms 100.0 samples 15945 B/op 340 allocs/op
BenchmarkResourceLookup/sqlite/n=1000/all-32 100 9282019 ns/op 12.01 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 107735 items/s 24.81 live-heap-MB 13.33 max-ms 8.981 p50-ms 12.37 p95-ms 13.09 p99-ms 100.0 samples 5550245 B/op 76239 allocs/op
BenchmarkResourceLookup/sqlite/n=10000/empty-32 100 279628 ns/op 0.4621 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 35.70 live-heap-MB 0.8449 max-ms 0.3823 p50-ms 0.5131 p95-ms 0.6447 p99-ms 100.0 samples 7043 B/op 176 allocs/op
BenchmarkResourceLookup/sqlite/n=10000/look-32 100 334390 ns/op 0.5032 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 5981 items/s 35.70 live-heap-MB 0.7116 max-ms 0.4630 p50-ms 0.5945 p95-ms 0.6312 p99-ms 100.0 samples 14587 B/op 308 allocs/op
BenchmarkResourceLookup/sqlite/n=10000/instance-32 100 212996 ns/op 0.3499 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 9390 items/s 35.70 live-heap-MB 0.5706 max-ms 0.3604 p50-ms 0.4509 p95-ms 0.5355 p99-ms 100.0 samples 15949 B/op 340 allocs/op
BenchmarkResourceLookup/sqlite/n=10000/all-32 100 105420610 ns/op 133.5 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 94858 items/s 35.71 live-heap-MB 121.3 max-ms 105.1 p50-ms 116.7 p95-ms 118.5 p99-ms 100.0 samples 61533369 B/op 760340 allocs/op
PASS
ok github.com/go-apis/loom 76.602s
exit 0

# run claim
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceClaim$' -benchtime=20x -resource.claimants=128
21:29:22 up 8:51, 0 user, load average: 8.34, 7.21, 8.05
BenchmarkResourceClaim/postgres/n=128/claimants=2/all=one-32 20 1002746 ns/op 0.7743 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1995 items/s 1.432 live-heap-MB 2.195 max-ms 0.7596 p50-ms 1.367 p95-ms 2.195 p99-ms 40.00 samples 19271 B/op 433 allocs/op
BenchmarkResourceClaim/postgres/n=128/claimants=2/each=own-32 20 744081 ns/op 0.8380 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 2688 items/s 1.450 live-heap-MB 1.293 max-ms 0.6165 p50-ms 1.232 p95-ms 1.293 p99-ms 40.00 samples 27452 B/op 582 allocs/op
BenchmarkResourceClaim/postgres/n=128/claimants=8/all=one-32 20 1953085 ns/op 2.355 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 4096 items/s 2.034 live-heap-MB 3.169 max-ms 1.324 p50-ms 2.253 p95-ms 2.932 p99-ms 160.0 samples 53851 B/op 1288 allocs/op
BenchmarkResourceClaim/postgres/n=128/claimants=8/each=own-32 20 1127326 ns/op 3.172 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 7096 items/s 2.102 live-heap-MB 1.732 max-ms 0.8686 p50-ms 1.314 p95-ms 1.715 p99-ms 160.0 samples 110006 B/op 2331 allocs/op
BenchmarkResourceClaim/postgres/n=128/claimants=32/all=one-32 20 4145309 ns/op 10.99 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 7720 items/s 3.530 live-heap-MB 5.300 max-ms 2.265 p50-ms 4.451 p95-ms 5.016 p99-ms 640.0 samples 199077 B/op 4751 allocs/op
BenchmarkResourceClaim/postgres/n=128/claimants=32/each=own-32 20 4506406 ns/op 21.16 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 7101 items/s 3.940 live-heap-MB 7.617 max-ms 2.775 p50-ms 5.167 p95-ms 6.986 p99-ms 640.0 samples 455008 B/op 9460 allocs/op
BenchmarkResourceClaim/postgres/n=128/claimants=128/all=one-32 20 10602687 ns/op 47.70 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 12072 items/s 4.677 live-heap-MB 13.54 max-ms 5.889 p50-ms 10.41 p95-ms 12.65 p99-ms 2560 samples 761832 B/op 18689 allocs/op
BenchmarkResourceClaim/postgres/n=128/claimants=128/each=own-32 20 11928465 ns/op 65.11 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 10731 items/s 4.785 live-heap-MB 17.41 max-ms 6.317 p50-ms 12.01 p95-ms 16.06 p99-ms 2560 samples 1784934 B/op 37690 allocs/op
BenchmarkResourceClaim/sqlite/n=128/claimants=2/all=one-32 20 9365994 ns/op 2.129 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 213.5 items/s 2.504 live-heap-MB 9.803 max-ms 6.210 p50-ms 9.502 p95-ms 9.803 p99-ms 40.00 samples 19786 B/op 463 allocs/op
BenchmarkResourceClaim/sqlite/n=128/claimants=2/each=own-32 20 11274987 ns/op 2.081 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 177.4 items/s 2.506 live-heap-MB 15.12 max-ms 4.587 p50-ms 13.44 p95-ms 15.12 p99-ms 40.00 samples 27143 B/op 664 allocs/op
BenchmarkResourceClaim/sqlite/n=128/claimants=8/all=one-32 20 63712892 ns/op 19.89 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 125.6 items/s 2.513 live-heap-MB 110.3 max-ms 14.16 p50-ms 61.71 p95-ms 88.43 p99-ms 160.0 samples 76392 B/op 1626 allocs/op
BenchmarkResourceClaim/sqlite/n=128/claimants=8/each=own-32 20 100126912 ns/op 20.57 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 79.90 items/s 2.514 live-heap-MB 116.9 max-ms 27.50 p50-ms 94.64 p95-ms 116.2 p99-ms 160.0 samples 130133 B/op 3061 allocs/op
BenchmarkResourceClaim/sqlite/n=128/claimants=32/all=one-32 20 173215557 ns/op 33.03 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 184.7 items/s 2.526 live-heap-MB 240.6 max-ms 13.47 p50-ms 113.7 p95-ms 237.0 p99-ms 640.0 samples 224603 B/op 4901 allocs/op
BenchmarkResourceClaim/sqlite/n=128/claimants=32/each=own-32 20 588228077 ns/op 51.97 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 54.40 items/s 2.506 live-heap-MB 758.4 max-ms 66.68 p50-ms 448.7 p95-ms 648.8 p99-ms 640.0 samples 468874 B/op 11314 allocs/op
BenchmarkResourceClaim/sqlite/n=128/claimants=128/all=one-32 20 329665356 ns/op 84.98 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 388.3 items/s 2.527 live-heap-MB 541.1 max-ms 34.37 p50-ms 83.34 p95-ms 238.6 p99-ms 2560 samples 773270 B/op 17286 allocs/op
BenchmarkResourceClaim/sqlite/n=128/claimants=128/each=own-32 20 1151823388 ns/op 149.5 cpu-ms/op 0 errors/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 111.1 items/s 2.526 live-heap-MB 1454 max-ms 271.4 p50-ms 706.6 p95-ms 1056 p99-ms 2560 samples 1752260 B/op 43312 allocs/op
PASS
ok github.com/go-apis/loom 54.971s
exit 0

# run inventory
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceInventory$' -benchtime=10x -resource.inventory=100000
21:30:18 up 8:52, 0 user, load average: 4.37, 6.27, 7.68
BenchmarkResourceInventory/postgres/empty/n=0-32 10 617705 ns/op 0.4341 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1.274 live-heap-MB 1.597 max-ms 0.5493 p50-ms 1.597 p95-ms 1.597 p99-ms 10.00 samples 10029 B/op 164 allocs/op
BenchmarkResourceInventory/postgres/owned/n=100-32 10 1770562 ns/op 2.038 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 56479 items/s 1.444 live-heap-MB 3.194 max-ms 1.495 p50-ms 3.194 p95-ms 3.194 p99-ms 10.00 samples 920434 B/op 4940 allocs/op
BenchmarkResourceInventory/postgres/owned/n=1000-32 10 5362163 ns/op 8.373 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 186492 items/s 2.875 live-heap-MB 6.659 max-ms 5.522 p50-ms 6.659 p95-ms 6.659 p99-ms 10.00 samples 9379059 B/op 47832 allocs/op
BenchmarkResourceInventory/postgres/owned/n=10000-32 10 42379943 ns/op 76.72 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 235961 items/s 15.46 live-heap-MB 44.93 max-ms 40.92 p50-ms 44.93 p95-ms 44.93 p99-ms 10.00 samples 92211019 B/op 476452 allocs/op
BenchmarkResourceInventory/postgres/orphans=90%/n=100-32 10 923695 ns/op 0.7209 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 108261 items/s 15.59 live-heap-MB 1.945 max-ms 0.8590 p50-ms 1.945 p95-ms 1.945 p99-ms 10.00 samples 422696 B/op 2024 allocs/op
BenchmarkResourceInventory/postgres/orphans=90%/n=1000-32 10 3412182 ns/op 5.284 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 293068 items/s 16.49 live-heap-MB 5.561 max-ms 2.876 p50-ms 5.561 p95-ms 5.561 p99-ms 10.00 samples 4452719 B/op 18668 allocs/op
BenchmarkResourceInventory/postgres/orphans=90%/n=10000-32 10 24849770 ns/op 40.86 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 402418 items/s 25.13 live-heap-MB 27.78 max-ms 25.08 p50-ms 27.78 p95-ms 27.78 p99-ms 10.00 samples 43071536 B/op 184857 allocs/op
BenchmarkResourceInventory/postgres/orphans=90%/n=100000-32 10 270246292 ns/op 481.0 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 370033 items/s 109.8 live-heap-MB 278.0 max-ms 270.6 p50-ms 278.0 p95-ms 278.0 p99-ms 10.00 samples 418129293 B/op 1846115 allocs/op
BenchmarkResourceInventory/sqlite/empty/n=0-32 10 106941 ns/op 0.2087 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 109.7 live-heap-MB 0.3405 max-ms 0.2232 p50-ms 0.3405 p95-ms 0.3405 p99-ms 10.00 samples 13158 B/op 269 allocs/op
BenchmarkResourceInventory/sqlite/owned/n=100-32 10 530790 ns/op 0.6594 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 188398 items/s 109.9 live-heap-MB 0.6568 max-ms 0.5671 p50-ms 0.6568 p95-ms 0.6568 p99-ms 10.00 samples 929068 B/op 5937 allocs/op
BenchmarkResourceInventory/sqlite/owned/n=1000-32 10 6971615 ns/op 10.43 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 143439 items/s 111.3 live-heap-MB 9.781 max-ms 6.651 p50-ms 9.781 p95-ms 9.781 p99-ms 10.00 samples 9481884 B/op 56914 allocs/op
BenchmarkResourceInventory/sqlite/owned/n=10000-32 10 54496083 ns/op 86.51 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 183499 items/s 124.0 live-heap-MB 56.87 max-ms 55.04 p50-ms 56.87 p95-ms 56.87 p99-ms 10.00 samples 93534291 B/op 566529 allocs/op
BenchmarkResourceInventory/sqlite/orphans=90%/n=100-32 10 822372 ns/op 0.4578 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 121599 items/s 124.2 live-heap-MB 5.746 max-ms 0.3094 p50-ms 5.746 p95-ms 5.746 p99-ms 10.00 samples 425937 B/op 2220 allocs/op
BenchmarkResourceInventory/sqlite/orphans=90%/n=1000-32 10 3393998 ns/op 3.308 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 294638 items/s 125.1 live-heap-MB 6.061 max-ms 3.331 p50-ms 6.061 p95-ms 6.061 p99-ms 10.00 samples 4463498 B/op 19670 allocs/op
BenchmarkResourceInventory/sqlite/orphans=90%/n=10000-32 10 30269414 ns/op 46.35 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 330366 items/s 133.7 live-heap-MB 40.70 max-ms 25.58 p50-ms 40.70 p95-ms 40.70 p99-ms 10.00 samples 43187520 B/op 193951 allocs/op
BenchmarkResourceInventory/sqlite/orphans=90%/n=100000-32 10 299101462 ns/op 516.5 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 334335 items/s 218.4 live-heap-MB 312.3 max-ms 298.7 p50-ms 312.3 p95-ms 312.3 p99-ms 10.00 samples 419471289 B/op 1936206 allocs/op
PASS
ok github.com/go-apis/loom 54.351s
exit 0

# run bulk-1000
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Adopt|Release|Poll|Watch)$/.*/^n=(100|1000)$/^(recorded|uncertain|stop|round|exit=all)$' -benchtime=3x -resource.attempts=1000
21:31:13 up 8:53, 0 user, load average: 3.85, 5.78, 7.43
BenchmarkResourceAdopt/postgres/n=100/recorded-32 3 93828588 ns/op 116.1 cpu-ms/op 100.0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1066 items/s 2.737 live-heap-MB 107.4 max-ms 52.51 p50-ms 95.77 p95-ms 104.7 p99-ms 300.0 samples 11019688 B/op 118453 allocs/op
BenchmarkResourceAdopt/postgres/n=100/uncertain-32 3 78920647 ns/op 138.3 cpu-ms/op 100.0 fake-alive/op 100.0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1267 items/s 2.911 live-heap-MB 85.96 max-ms 39.54 p50-ms 75.74 p95-ms 83.66 p99-ms 300.0 samples 11369794 B/op 133763 allocs/op
BenchmarkResourceAdopt/postgres/n=1000/recorded-32 3 1665548776 ns/op 1123 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 600.4 items/s 4.237 live-heap-MB 1822 max-ms 882.0 p50-ms 1569 p95-ms 1770 p99-ms 3000 samples 110449600 B/op 1203879 allocs/op
BenchmarkResourceAdopt/postgres/n=1000/uncertain-32 3 2320853181 ns/op 1944 cpu-ms/op 1000 fake-alive/op 1000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 430.9 items/s 4.201 live-heap-MB 3310 max-ms 1066 p50-ms 3016 p95-ms 3259 p99-ms 3000 samples 114102448 B/op 1350401 allocs/op
BenchmarkResourceAdopt/sqlite/n=100/recorded-32 3 1527760714 ns/op 1006 cpu-ms/op 100.0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 65.46 items/s 2.886 live-heap-MB 1596 max-ms 724.4 p50-ms 1360 p95-ms 1483 p99-ms 300.0 samples 13691232 B/op 201077 allocs/op
BenchmarkResourceAdopt/sqlite/n=100/uncertain-32 3 935627298 ns/op 505.3 cpu-ms/op 100.0 fake-alive/op 100.0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 106.9 items/s 3.026 live-heap-MB 951.1 max-ms 427.3 p50-ms 840.0 p95-ms 894.6 p99-ms 300.0 samples 13800472 B/op 209660 allocs/op
BenchmarkResourceAdopt/sqlite/n=1000/recorded-32 3 8815633643 ns/op 5220 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 113.4 items/s 4.364 live-heap-MB 8935 max-ms 4338 p50-ms 8239 p95-ms 8632 p99-ms 3000 samples 133806085 B/op 2835420 allocs/op
BenchmarkResourceAdopt/sqlite/n=1000/uncertain-32 3 10246797441 ns/op 6603 cpu-ms/op 1000 fake-alive/op 1000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 97.59 items/s 4.457 live-heap-MB 12524 max-ms 4850 p50-ms 10511 p95-ms 12066 p99-ms 3000 samples 135367544 B/op 2881017 allocs/op
BenchmarkResourceRelease/postgres/n=100/stop-32 3 80028116 ns/op 129.3 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 100.0 fake-stop/op 1250 items/s 5.344 live-heap-MB 82.85 max-ms 43.79 p50-ms 76.52 p95-ms 80.75 p99-ms 300.0 samples 11791680 B/op 167383 allocs/op
BenchmarkResourceRelease/postgres/n=1000/stop-32 3 2971535016 ns/op 1407 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 1000 fake-stop/op 336.5 items/s 7.459 live-heap-MB 3098 max-ms 1965 p50-ms 2938 p95-ms 3065 p99-ms 3000 samples 121511325 B/op 1715263 allocs/op
BenchmarkResourceRelease/sqlite/n=100/stop-32 3 1128206200 ns/op 502.3 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 100.0 fake-stop/op 88.64 items/s 5.014 live-heap-MB 1175 max-ms 434.4 p50-ms 955.5 p95-ms 1153 p99-ms 300.0 samples 20121341 B/op 243759 allocs/op
BenchmarkResourceRelease/sqlite/n=1000/stop-32 3 9089432705 ns/op 5876 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 1000 fake-stop/op 110.0 items/s 7.192 live-heap-MB 9287 max-ms 4465 p50-ms 8556 p95-ms 8949 p99-ms 3000 samples 197900069 B/op 2632495 allocs/op
BenchmarkResourcePoll/postgres/n=100/round-32 3 64350802 ns/op 82.36 cpu-ms/op 100.0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1554 items/s 7.154 live-heap-MB 65.88 max-ms 32.67 p50-ms 61.54 p95-ms 64.85 p99-ms 300.0 samples 9752693 B/op 112389 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 3 1396712768 ns/op 907.9 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 716.0 items/s 8.374 live-heap-MB 1414 max-ms 762.2 p50-ms 1337 p95-ms 1389 p99-ms 3000 samples 100597688 B/op 1154913 allocs/op
BenchmarkResourcePoll/sqlite/n=100/round-32 3 1151881628 ns/op 415.7 cpu-ms/op 100.0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 86.81 items/s 6.578 live-heap-MB 1249 max-ms 402.1 p50-ms 788.8 p95-ms 1049 p99-ms 300.0 samples 11113317 B/op 197090 allocs/op
BenchmarkResourcePoll/sqlite/n=1000/round-32 3 9571367398 ns/op 5528 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 104.5 items/s 7.839 live-heap-MB 9782 max-ms 4957 p50-ms 8912 p95-ms 9487 p99-ms 3000 samples 112349088 B/op 2714286 allocs/op
BenchmarkResourceWatch/postgres/n=100/exit=all-32 3 142337030 ns/op 150.3 cpu-ms/op 100.0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 702.6 items/s 8.944 live-heap-MB 151.7 max-ms 104.3 p50-ms 143.9 p95-ms 149.7 p99-ms 300.0 samples 11091077 B/op 143002 allocs/op
BenchmarkResourceWatch/postgres/n=1000/exit=all-32 3 1778821318 ns/op 1396 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 562.2 items/s 10.37 live-heap-MB 1843 max-ms 1028 p50-ms 1711 p95-ms 1803 p99-ms 3000 samples 109708832 B/op 1378707 allocs/op
BenchmarkResourceWatch/sqlite/n=100/exit=all-32 3 1500222275 ns/op 533.1 cpu-ms/op 100.0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 66.66 items/s 8.565 live-heap-MB 1567 max-ms 751.8 p50-ms 1223 p95-ms 1439 p99-ms 300.0 samples 14824453 B/op 229671 allocs/op
BenchmarkResourceWatch/sqlite/n=1000/exit=all-32 3 9705793095 ns/op 5693 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 103.0 items/s 9.921 live-heap-MB 10093 max-ms 4988 p50-ms 9136 p95-ms 9735 p99-ms 3000 samples 138060754 B/op 2085014 allocs/op
PASS
ok github.com/go-apis/loom 330.657s
exit 0

# run bulk-10000-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Adopt|Release|Poll|Watch)$/^postgres$/^n=10000$/^(recorded|uncertain|stop|round|exit=all)$' -benchtime=1x -resource.attempts=10000 -resource.patience=8m
21:38:54 up 9:01, 0 user, load average: 6.87, 5.96, 6.80
BenchmarkResourceAdopt/postgres/n=10000/recorded-32 1 139301172772 ns/op 21254 cpu-ms/op 10001 fake-alive/op 0 fake-find/op 3.000 fake-list/op 0 fake-start/op 0 fake-stop/op 71.79 items/s 13.67 live-heap-MB 139294 max-ms 91186 p50-ms 134644 p95-ms 138363 p99-ms 10000 samples 1289128488 B/op 13032001 allocs/op
BenchmarkResourceAdopt/postgres/n=10000/uncertain-32 1 131322224048 ns/op 25070 cpu-ms/op 10000 fake-alive/op 10000 fake-find/op 3.000 fake-list/op 0 fake-start/op 0 fake-stop/op 76.15 items/s 13.90 live-heap-MB 131312 max-ms 69541 p50-ms 123868 p95-ms 129769 p99-ms 10000 samples 1292931424 B/op 14380284 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 298286382774 ns/op 29389 cpu-ms/op 0 fake-alive/op 0 fake-find/op 4.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 33.52 items/s 25.48 live-heap-MB 298282 max-ms 220354 p50-ms 295077 p95-ms 297736 p99-ms 10000 samples 1545636384 B/op 19083399 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 99642687448 ns/op 14729 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 100.4 items/s 26.78 live-heap-MB 99638 max-ms 54824 p50-ms 95287 p95-ms 98772 p99-ms 10000 samples 1103180344 B/op 12079184 allocs/op
BenchmarkResourceWatch/postgres/n=10000/exit=all-32 1 90200070186 ns/op 15424 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 110.9 items/s 33.41 live-heap-MB 90191 max-ms 52990 p50-ms 86955 p95-ms 89529 p99-ms 10000 samples 1193228688 B/op 14284841 allocs/op
PASS
ok github.com/go-apis/loom 799.621s
exit 0

# run single
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Poll|Watch)$/.*/.*/^(look=fresh|look=stale|exit=1)$' -benchtime=50x -resource.attempts=10000
21:36:44 up 8:58, 0 user, load average: 4.74, 5.28, 6.73
BenchmarkResourcePoll/postgres/n=100/look=fresh-32 50 109039 ns/op 0.1152 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 9171 items/s 1.417 live-heap-MB 0.3653 max-ms 0.1447 p50-ms 0.2898 p95-ms 0.3653 p99-ms 50.00 samples 4315 B/op 55 allocs/op
BenchmarkResourcePoll/postgres/n=100/look=stale-32 50 1570127 ns/op 1.417 cpu-ms/op 2.000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 636.9 items/s 1.527 live-heap-MB 2.746 max-ms 1.549 p50-ms 2.376 p95-ms 2.746 p99-ms 50.00 samples 99085 B/op 1656 allocs/op
BenchmarkResourcePoll/postgres/n=1000/look=fresh-32 50 129962 ns/op 0.1352 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 7695 items/s 2.743 live-heap-MB 0.9720 max-ms 0.1437 p50-ms 0.4319 p95-ms 0.9720 p99-ms 50.00 samples 4319 B/op 55 allocs/op
BenchmarkResourcePoll/postgres/n=1000/look=stale-32 50 1431351 ns/op 1.209 cpu-ms/op 2.000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 698.6 items/s 2.839 live-heap-MB 2.550 max-ms 1.415 p50-ms 2.235 p95-ms 2.550 p99-ms 50.00 samples 98300 B/op 1654 allocs/op
BenchmarkResourcePoll/postgres/n=10000/look=fresh-32 50 115852 ns/op 0.1277 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 8632 items/s 13.62 live-heap-MB 0.5378 max-ms 0.1384 p50-ms 0.3428 p95-ms 0.5378 p99-ms 50.00 samples 4369 B/op 55 allocs/op
BenchmarkResourcePoll/postgres/n=10000/look=stale-32 50 1572391 ns/op 1.296 cpu-ms/op 2.000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 636.0 items/s 13.71 live-heap-MB 2.569 max-ms 1.568 p50-ms 2.116 p95-ms 2.569 p99-ms 50.00 samples 97612 B/op 1653 allocs/op
BenchmarkResourcePoll/sqlite/n=100/look=fresh-32 50 244605 ns/op 0.3660 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 4088 items/s 8.565 live-heap-MB 1.002 max-ms 0.3067 p50-ms 0.3790 p95-ms 1.002 p99-ms 50.00 samples 5359 B/op 130 allocs/op
BenchmarkResourcePoll/sqlite/n=100/look=stale-32 50 30621360 ns/op 4.827 cpu-ms/op 2.000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 32.66 items/s 8.632 live-heap-MB 42.43 max-ms 30.37 p50-ms 38.15 p95-ms 42.43 p99-ms 50.00 samples 90655 B/op 1833 allocs/op
BenchmarkResourcePoll/sqlite/n=1000/look=fresh-32 50 252447 ns/op 0.3809 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 3961 items/s 9.971 live-heap-MB 1.069 max-ms 0.2988 p50-ms 0.4393 p95-ms 1.069 p99-ms 50.00 samples 5465 B/op 130 allocs/op
BenchmarkResourcePoll/sqlite/n=1000/look=stale-32 50 32247485 ns/op 7.070 cpu-ms/op 2.000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 31.01 items/s 10.03 live-heap-MB 57.87 max-ms 31.99 p50-ms 41.18 p95-ms 57.87 p99-ms 50.00 samples 90767 B/op 1833 allocs/op
BenchmarkResourcePoll/sqlite/n=10000/look=fresh-32 50 480960 ns/op 0.8744 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 2079 items/s 20.97 live-heap-MB 2.602 max-ms 0.6081 p50-ms 1.016 p95-ms 2.602 p99-ms 50.00 samples 5453 B/op 130 allocs/op
BenchmarkResourcePoll/sqlite/n=10000/look=stale-32 50 39327357 ns/op 9.229 cpu-ms/op 2.000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 25.43 items/s 21.02 live-heap-MB 59.85 max-ms 38.46 p50-ms 56.63 p95-ms 59.85 p99-ms 50.00 samples 90667 B/op 1833 allocs/op
BenchmarkResourceWatch/postgres/n=100/exit=1-32 50 7157781 ns/op 4.276 cpu-ms/op 1.000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 139.7 items/s 17.46 live-heap-MB 6.870 max-ms 4.290 p50-ms 6.325 p95-ms 6.870 p99-ms 50.00 samples 115118 B/op 1382 allocs/op
BenchmarkResourceWatch/postgres/n=1000/exit=1-32 50 5920956 ns/op 2.697 cpu-ms/op 1.000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 168.9 items/s 18.75 live-heap-MB 5.993 max-ms 3.860 p50-ms 4.919 p95-ms 5.993 p99-ms 50.00 samples 113527 B/op 1382 allocs/op
BenchmarkResourceWatch/postgres/n=10000/exit=1-32 50 45978222 ns/op 6.094 cpu-ms/op 1.000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 21.75 items/s 29.38 live-heap-MB 265.3 max-ms 38.45 p50-ms 120.1 p95-ms 265.3 p99-ms 50.00 samples 111392 B/op 1699 allocs/op
BenchmarkResourceWatch/sqlite/n=100/exit=1-32 50 12820114 ns/op 5.903 cpu-ms/op 1.000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 78.00 items/s 23.41 live-heap-MB 18.96 max-ms 8.715 p50-ms 10.10 p95-ms 18.96 p99-ms 50.00 samples 112647 B/op 2183 allocs/op
BenchmarkResourceWatch/sqlite/n=1000/exit=1-32 50 20197257 ns/op 12.21 cpu-ms/op 1.000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 49.51 items/s 24.73 live-heap-MB 25.03 max-ms 13.08 p50-ms 23.90 p95-ms 25.03 p99-ms 50.00 samples 118190 B/op 3878 allocs/op
BenchmarkResourceWatch/sqlite/n=10000/exit=1-32 50 41833213 ns/op 36.38 cpu-ms/op 1.000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 23.90 items/s 35.65 live-heap-MB 122.2 max-ms 28.91 p50-ms 57.47 p95-ms 122.2 p99-ms 50.00 samples 292789 B/op 23745 allocs/op
PASS
ok github.com/go-apis/loom 128.923s
exit 0

# run idle-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceIdle$/^postgres$/^(disabled|empty|n=1000)$' -benchtime=1x -resource.attempts=1000 -resource.window=1m
21:56:11 up 9:18, 0 user, load average: 1.94, 3.49, 5.49
BenchmarkResourceIdle/postgres/disabled-32 1 60000391117 ns/op 0.3957 cpu-% 237.4 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 13.00 goroutines 1.650 live-heap-MB 740736 B/op 8422 allocs/op
BenchmarkResourceIdle/postgres/empty-32 1 60001076128 ns/op 0.5114 cpu-% 306.9 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 16.00 goroutines 2.107 live-heap-MB 2514800 B/op 17874 allocs/op
BenchmarkResourceIdle/postgres/n=1000/polled-32 1 60000021106 ns/op 0.8751 cpu-% 525.1 cpu-ms/op 365.0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 24.00 goroutines 4.096 live-heap-MB 48399896 B/op 486911 allocs/op
BenchmarkResourceIdle/postgres/n=1000/watched-32 1 60000027487 ns/op 0.9642 cpu-% 578.5 cpu-ms/op 391.0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 26.00 goroutines 4.491 live-heap-MB 50796280 B/op 515415 allocs/op
PASS
ok github.com/go-apis/loom 248.255s
exit 0

# run idle-sqlite
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceIdle$/^sqlite$/^(disabled|empty|n=1000)$' -benchtime=1x -resource.attempts=1000 -resource.window=1m
21:56:11 up 9:18, 0 user, load average: 1.94, 3.49, 5.49
BenchmarkResourceIdle/sqlite/disabled-32 1 60000159321 ns/op 0.8772 cpu-% 526.3 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 12.00 goroutines 1.052 live-heap-MB 1244128 B/op 28366 allocs/op
BenchmarkResourceIdle/sqlite/empty-32 1 60000486237 ns/op 1.258 cpu-% 755.1 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 14.00 goroutines 1.162 live-heap-MB 3320792 B/op 57025 allocs/op
BenchmarkResourceIdle/sqlite/n=1000/polled-32 1 60000534037 ns/op 8.594 cpu-% 5156 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 15.00 goroutines 2.874 live-heap-MB 212321584 B/op 3925504 allocs/op
BenchmarkResourceIdle/sqlite/n=1000/watched-32 1 60000032308 ns/op 8.220 cpu-% 4932 cpu-ms/op 984.0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 32.00 goroutines 3.007 live-heap-MB 211645008 B/op 3908383 allocs/op
PASS
ok github.com/go-apis/loom 262.450s
exit 0

# run exits-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourcePoll$/^postgres$/^n=1000$/^exit=all$' -benchtime=1x -resource.attempts=1000 -resource.window=1m
22:00:20 up 9:22, 0 user, load average: 1.23, 2.16, 4.44
BenchmarkResourcePoll/postgres/n=1000/exit=all-32 1 60467884104 ns/op 4855 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 16.54 items/s 4.175 live-heap-MB 60464 max-ms 30463 p50-ms 57464 p95-ms 59474 p99-ms 1000 samples 117026000 B/op 1412656 allocs/op
PASS
ok github.com/go-apis/loom 62.717s
exit 0

# run exits-sqlite
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourcePoll$/^sqlite$/^n=1000$/^exit=all$' -benchtime=1x -resource.attempts=1000 -resource.window=1m
22:00:34 up 9:22, 0 user, load average: 1.33, 2.13, 4.40
BenchmarkResourcePoll/sqlite/n=1000/exit=all-32 1 60093645202 ns/op 13027 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 16.64 items/s 2.799 live-heap-MB 60088 max-ms 30085 p50-ms 57040 p95-ms 59870 p99-ms 1000 samples 158526080 B/op 3793084 allocs/op
PASS
ok github.com/go-apis/loom 69.692s
exit 0

# run sqlite-10000
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Adopt|Poll)$/^sqlite$/^n=10000$/^(recorded|round)$' -benchtime=1x -resource.attempts=10000 -resource.patience=100s
22:04:31 up 9:26, 0 user, load average: 1.89, 1.95, 3.80
--- FAIL: BenchmarkResourceAdopt/sqlite/n=10000/recorded
resource_bench_test.go:655: 820 attempts left after 1m40s; driver calls [0 0 9183 0 3]
--- FAIL: BenchmarkResourceAdopt/sqlite/n=10000
--- FAIL: BenchmarkResourceAdopt/sqlite
--- FAIL: BenchmarkResourceAdopt
--- FAIL: BenchmarkResourcePoll/sqlite/n=10000/round
resource_bench_test.go:811: 972 attempts left after 1m40s; driver calls [0 0 9029 0 3]
--- FAIL: BenchmarkResourcePoll/sqlite/n=10000
--- FAIL: BenchmarkResourcePoll/sqlite
--- FAIL: BenchmarkResourcePoll
FAIL
exit status 1
FAIL github.com/go-apis/loom 203.369s
FAIL
exit 1

# run trial
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Adopt|Release|Poll|Watch)$/^postgres$/^n=10000$/^(recorded|uncertain|stop|round|exit=all)$' -benchtime=1x -resource.attempts=10000 -resource.trial-indexes
22:01:54 up 9:24, 0 user, load average: 1.23, 1.91, 4.13
BenchmarkResourceAdopt/postgres/n=10000/recorded-32 1 8414422519 ns/op 8232 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1188 items/s 13.76 live-heap-MB 8410 max-ms 4304 p50-ms 7985 p95-ms 8305 p99-ms 10000 samples 1098780760 B/op 12020960 allocs/op
BenchmarkResourceAdopt/postgres/n=10000/uncertain-32 1 8404914170 ns/op 10084 cpu-ms/op 10000 fake-alive/op 10000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1190 items/s 14.07 live-heap-MB 8391 max-ms 4037 p50-ms 7909 p95-ms 8262 p99-ms 10000 samples 1135015440 B/op 13486017 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 70313889874 ns/op 14428 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 142.2 items/s 24.45 live-heap-MB 70302 max-ms 61246 p50-ms 69537 p95-ms 70152 p99-ms 10000 samples 1287224224 B/op 17558175 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 8341931409 ns/op 8042 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1199 items/s 26.89 live-heap-MB 8339 max-ms 4355 p50-ms 7916 p95-ms 8231 p99-ms 10000 samples 1005257064 B/op 11541398 allocs/op
BenchmarkResourceWatch/postgres/n=10000/exit=all-32 1 24989857863 ns/op 10652 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 400.2 items/s 33.54 live-heap-MB 24980 max-ms 8467 p50-ms 22890 p95-ms 24544 p99-ms 10000 samples 1094194008 B/op 13720587 allocs/op
PASS
ok github.com/go-apis/loom 148.603s
exit 0

# run trial-stale-1
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceRelease$/^postgres$/^n=10000$/^stale$' -benchtime=1x -count=2 -resource.attempts=10000 -resource.without-due-indexes
03:49:30 up 15:11, 0 user, load average: 2.01, 3.09, 2.38
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 130028196136 ns/op 17686 cpu-ms/op 0 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 76.91 items/s 20.52 live-heap-MB 130009 max-ms 95491 p50-ms 129107 p95-ms 129874 p99-ms 10000 samples 1354601304 B/op 17968168 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 157689195833 ns/op 19497 cpu-ms/op 0 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 63.42 items/s 18.72 live-heap-MB 157680 max-ms 115552 p50-ms 156687 p95-ms 157535 p99-ms 10000 samples 1366632608 B/op 18003178 allocs/op
PASS
exit 0

# run trial-stale-2
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceRelease$/^postgres$/^n=10000$/^stale$' -benchtime=1x -count=1 -resource.attempts=10000 -resource.without-due-indexes
03:54:25 up 15:16, 0 user, load average: 2.58, 2.74, 2.41
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 132877979951 ns/op 18654 cpu-ms/op 0 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 75.26 items/s 20.16 live-heap-MB 132849 max-ms 95525 p50-ms 131867 p95-ms 132710 p99-ms 10000 samples 1355224368 B/op 17971949 allocs/op
PASS
exit 0

# run trial-release
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceRelease$/^postgres$/^n=10000$' -benchtime=1x -count=3 -resource.attempts=10000 -resource.without-due-indexes
03:33:42 up 14:55, 0 user, load average: 1.00, 1.41, 1.48
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 71996287289 ns/op 14285 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 138.9 items/s 16.65 live-heap-MB 71983 max-ms 63155 p50-ms 71232 p95-ms 71831 p99-ms 10000 samples 1291400480 B/op 17582506 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 67421864539 ns/op 14130 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 148.3 items/s 19.51 live-heap-MB 67404 max-ms 55821 p50-ms 66410 p95-ms 67205 p99-ms 10000 samples 1276444976 B/op 17527706 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 57539294817 ns/op 13966 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 173.8 items/s 14.21 live-heap-MB 57538 max-ms 48699 p50-ms 56924 p95-ms 57423 p99-ms 10000 samples 1215389136 B/op 17179573 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 156039307099 ns/op 17208 cpu-ms/op 0 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 64.09 items/s 18.80 live-heap-MB 156005 max-ms 113990 p50-ms 154989 p95-ms 155850 p99-ms 10000 samples 1366738072 B/op 18015951 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 175228351897 ns/op 18330 cpu-ms/op 0 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 57.07 items/s 18.40 live-heap-MB 175209 max-ms 125804 p50-ms 174038 p95-ms 175037 p99-ms 10000 samples 1371670432 B/op 18033963 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 188791884851 ns/op 21731 cpu-ms/op 0 fake-alive/op 0 fake-find/op 3.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 52.97 items/s 21.67 live-heap-MB 188782 max-ms 137132 p50-ms 187408 p95-ms 188574 p99-ms 10000 samples 1428665232 B/op 18380263 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 59666050355 ns/op 19174 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 167.6 items/s 23.01 live-heap-MB 59621 max-ms 29848 p50-ms 56702 p95-ms 59024 p99-ms 10000 samples 1258418752 B/op 17443836 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 64852984251 ns/op 18398 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 154.2 items/s 22.37 live-heap-MB 64826 max-ms 32688 p50-ms 61592 p95-ms 64192 p99-ms 10000 samples 1262311264 B/op 17456257 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 65377335474 ns/op 17027 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 153.0 items/s 22.23 live-heap-MB 65348 max-ms 35316 p50-ms 62437 p95-ms 64761 p99-ms 10000 samples 1263454864 B/op 17458982 allocs/op
PASS
exit 0

# run lanes-old-check
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceRelease$/^postgres$/^n=10000$/^(stale|analyzed)$' -benchtime=1x -resource.attempts=10000 -count=2
04:31:37 up 15:53, 0 user, load average: 3.71, 3.89, 3.84
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 110418841231 ns/op 17672 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 90.56 items/s 16.66 live-heap-MB 110399 max-ms 79335 p50-ms 109486 p95-ms 110257 p99-ms 10000 samples 1291994320 B/op 17586164 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 146392949444 ns/op 19542 cpu-ms/op 0 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 68.31 items/s 19.25 live-heap-MB 146355 max-ms 101455 p50-ms 145354 p95-ms 146208 p99-ms 10000 samples 1361036768 B/op 17982459 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 15045372042 ns/op 12692 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 664.7 items/s 14.26 live-heap-MB 15011 max-ms 7489 p50-ms 14051 p95-ms 14806 p99-ms 10000 samples 1209973816 B/op 17108038 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 15798680243 ns/op 13122 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 633.0 items/s 14.39 live-heap-MB 15783 max-ms 8381 p50-ms 15026 p95-ms 15631 p99-ms 10000 samples 1209985064 B/op 17107826 allocs/op
PASS
exit 0

# run before-1000-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Adopt|Poll|Watch|Release)$/^postgres$/^n=1000$/^(recorded|uncertain|round|exit=all|stop)$' -count=3 -benchtime=1x -resource.attempts=1000 -resource.without-due-indexes
04:27:27 up 15:49, 0 user, load average: 2.64, 3.83, 3.79
BenchmarkResourceAdopt/postgres/n=1000/recorded-32 1 1414973499 ns/op 1031 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 706.7 items/s 3.508 live-heap-MB 1412 max-ms 801.7 p50-ms 1358 p95-ms 1402 p99-ms 1000 samples 112323752 B/op 1209288 allocs/op
BenchmarkResourceAdopt/postgres/n=1000/recorded-32 1 1452447667 ns/op 987.6 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 688.5 items/s 3.628 live-heap-MB 1452 max-ms 830.5 p50-ms 1394 p95-ms 1441 p99-ms 1000 samples 111210136 B/op 1205443 allocs/op
BenchmarkResourceAdopt/postgres/n=1000/recorded-32 1 1479755562 ns/op 969.8 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 675.8 items/s 3.805 live-heap-MB 1477 max-ms 842.6 p50-ms 1419 p95-ms 1466 p99-ms 1000 samples 111423296 B/op 1205798 allocs/op
BenchmarkResourceAdopt/postgres/n=1000/uncertain-32 1 1426294365 ns/op 1181 cpu-ms/op 1000 fake-alive/op 1000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 701.1 items/s 3.924 live-heap-MB 1422 max-ms 772.4 p50-ms 1360 p95-ms 1410 p99-ms 1000 samples 114972504 B/op 1352872 allocs/op
BenchmarkResourceAdopt/postgres/n=1000/uncertain-32 1 1417549086 ns/op 1120 cpu-ms/op 1000 fake-alive/op 1000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 705.4 items/s 4.016 live-heap-MB 1414 max-ms 768.1 p50-ms 1353 p95-ms 1402 p99-ms 1000 samples 114882168 B/op 1352347 allocs/op
BenchmarkResourceAdopt/postgres/n=1000/uncertain-32 1 1547437126 ns/op 1273 cpu-ms/op 1000 fake-alive/op 1000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 646.2 items/s 4.114 live-heap-MB 1545 max-ms 782.7 p50-ms 1477 p95-ms 1530 p99-ms 1000 samples 115058984 B/op 1352758 allocs/op
BenchmarkResourceRelease/postgres/n=1000/stop-32 1 3126011205 ns/op 1668 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 1000 fake-stop/op 319.9 items/s 4.615 live-heap-MB 3122 max-ms 2057 p50-ms 3058 p95-ms 3111 p99-ms 1000 samples 122600840 B/op 1719288 allocs/op
BenchmarkResourceRelease/postgres/n=1000/stop-32 1 3357133403 ns/op 1641 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 1000 fake-stop/op 297.9 items/s 4.899 live-heap-MB 3354 max-ms 2231 p50-ms 3289 p95-ms 3338 p99-ms 1000 samples 122222384 B/op 1716543 allocs/op
BenchmarkResourceRelease/postgres/n=1000/stop-32 1 3238535139 ns/op 1499 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 1000 fake-stop/op 308.8 items/s 4.890 live-heap-MB 3237 max-ms 2142 p50-ms 3176 p95-ms 3224 p99-ms 1000 samples 122219024 B/op 1716231 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 1478896854 ns/op 1024 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 676.2 items/s 5.566 live-heap-MB 1478 max-ms 819.4 p50-ms 1421 p95-ms 1466 p99-ms 1000 samples 101587568 B/op 1157468 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 1511019076 ns/op 997.1 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 661.8 items/s 5.849 live-heap-MB 1508 max-ms 836.8 p50-ms 1448 p95-ms 1497 p99-ms 1000 samples 101478136 B/op 1156831 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 1526559645 ns/op 996.6 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 655.1 items/s 5.707 live-heap-MB 1524 max-ms 816.6 p50-ms 1460 p95-ms 1512 p99-ms 1000 samples 101453440 B/op 1156286 allocs/op
BenchmarkResourceWatch/postgres/n=1000/exit=all-32 1 1428988751 ns/op 1150 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 699.8 items/s 6.435 live-heap-MB 1425 max-ms 796.2 p50-ms 1362 p95-ms 1412 p99-ms 1000 samples 110633840 B/op 1375471 allocs/op
BenchmarkResourceWatch/postgres/n=1000/exit=all-32 1 1516053034 ns/op 1172 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 659.6 items/s 6.694 live-heap-MB 1514 max-ms 836.8 p50-ms 1453 p95-ms 1502 p99-ms 1000 samples 110407080 B/op 1374800 allocs/op
BenchmarkResourceWatch/postgres/n=1000/exit=all-32 1 1506088583 ns/op 1121 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 664.0 items/s 6.821 live-heap-MB 1504 max-ms 824.4 p50-ms 1443 p95-ms 1492 p99-ms 1000 samples 110319520 B/op 1373915 allocs/op
PASS
exit 0

# run after-1000-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Adopt|Poll|Watch|Release)$/^postgres$/^n=1000$/^(recorded|uncertain|round|exit=all|stop)$' -count=3 -benchtime=1x -resource.attempts=1000
04:28:13 up 15:50, 0 user, load average: 3.25, 3.85, 3.80
BenchmarkResourceAdopt/postgres/n=1000/recorded-32 1 908660101 ns/op 975.6 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1101 items/s 3.504 live-heap-MB 906.4 max-ms 473.7 p50-ms 862.5 p95-ms 896.1 p99-ms 1000 samples 112201648 B/op 1207297 allocs/op
BenchmarkResourceAdopt/postgres/n=1000/recorded-32 1 872291104 ns/op 949.4 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1146 items/s 3.642 live-heap-MB 870.5 max-ms 451.0 p50-ms 826.5 p95-ms 859.7 p99-ms 1000 samples 111100760 B/op 1203250 allocs/op
BenchmarkResourceAdopt/postgres/n=1000/recorded-32 1 881290317 ns/op 936.8 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1135 items/s 3.883 live-heap-MB 879.8 max-ms 458.1 p50-ms 835.0 p95-ms 869.3 p99-ms 1000 samples 111040120 B/op 1203115 allocs/op
BenchmarkResourceAdopt/postgres/n=1000/uncertain-32 1 862366351 ns/op 1077 cpu-ms/op 1000 fake-alive/op 1000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1160 items/s 3.935 live-heap-MB 859.3 max-ms 437.1 p50-ms 815.4 p95-ms 848.1 p99-ms 1000 samples 114867968 B/op 1350860 allocs/op
BenchmarkResourceAdopt/postgres/n=1000/uncertain-32 1 841648608 ns/op 1063 cpu-ms/op 1000 fake-alive/op 1000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1188 items/s 4.047 live-heap-MB 837.2 max-ms 415.0 p50-ms 792.5 p95-ms 825.6 p99-ms 1000 samples 114885792 B/op 1350722 allocs/op
BenchmarkResourceAdopt/postgres/n=1000/uncertain-32 1 845623686 ns/op 1098 cpu-ms/op 1000 fake-alive/op 1000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1183 items/s 4.099 live-heap-MB 844.0 max-ms 423.7 p50-ms 801.0 p95-ms 833.2 p99-ms 1000 samples 114772680 B/op 1350182 allocs/op
BenchmarkResourceRelease/postgres/n=1000/stop-32 1 987692411 ns/op 1328 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 1000 fake-stop/op 1012 items/s 4.855 live-heap-MB 986.4 max-ms 514.5 p50-ms 939.5 p95-ms 976.9 p99-ms 1000 samples 121903048 B/op 1711551 allocs/op
BenchmarkResourceRelease/postgres/n=1000/stop-32 1 978391321 ns/op 1322 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 1000 fake-stop/op 1022 items/s 4.864 live-heap-MB 974.5 max-ms 491.9 p50-ms 920.6 p95-ms 965.3 p99-ms 1000 samples 121787488 B/op 1710326 allocs/op
BenchmarkResourceRelease/postgres/n=1000/stop-32 1 952523014 ns/op 1334 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 1000 fake-stop/op 1050 items/s 4.931 live-heap-MB 951.6 max-ms 485.3 p50-ms 905.4 p95-ms 942.7 p99-ms 1000 samples 121648528 B/op 1709076 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 861632897 ns/op 904.5 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1161 items/s 5.599 live-heap-MB 859.9 max-ms 436.7 p50-ms 817.1 p95-ms 849.5 p99-ms 1000 samples 101357024 B/op 1154845 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 856518951 ns/op 906.0 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1168 items/s 5.813 live-heap-MB 854.8 max-ms 429.8 p50-ms 810.8 p95-ms 844.1 p99-ms 1000 samples 101239576 B/op 1154038 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 875195949 ns/op 916.1 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1143 items/s 5.773 live-heap-MB 870.8 max-ms 456.6 p50-ms 827.2 p95-ms 860.5 p99-ms 1000 samples 101285640 B/op 1153957 allocs/op
BenchmarkResourceWatch/postgres/n=1000/exit=all-32 1 889515870 ns/op 1063 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1124 items/s 6.482 live-heap-MB 885.8 max-ms 462.9 p50-ms 843.1 p95-ms 876.8 p99-ms 1000 samples 110512136 B/op 1373613 allocs/op
BenchmarkResourceWatch/postgres/n=1000/exit=all-32 1 868697956 ns/op 1058 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1151 items/s 6.699 live-heap-MB 865.4 max-ms 445.7 p50-ms 822.1 p95-ms 856.9 p99-ms 1000 samples 110054424 B/op 1371602 allocs/op
BenchmarkResourceWatch/postgres/n=1000/exit=all-32 1 1037567213 ns/op 1113 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 963.8 items/s 6.730 live-heap-MB 1035 max-ms 606.7 p50-ms 996.9 p95-ms 1028 p99-ms 1000 samples 111160968 B/op 1392950 allocs/op
PASS
exit 0

# run before-10000-postgres-1
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Adopt|Poll)$/^postgres$/^n=10000$/^(recorded|uncertain|round)$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
03:58:23 up 15:20, 0 user, load average: 1.63, 2.49, 2.40
BenchmarkResourceAdopt/postgres/n=10000/recorded-32 1 107383547450 ns/op 15788 cpu-ms/op 10002 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 0 fake-stop/op 93.12 items/s 13.68 live-heap-MB 107383 max-ms 58314 p50-ms 102656 p95-ms 106418 p99-ms 10000 samples 1202886632 B/op 12562693 allocs/op
BenchmarkResourceAdopt/postgres/n=10000/uncertain-32 1 115731237404 ns/op 19752 cpu-ms/op 10001 fake-alive/op 10000 fake-find/op 2.000 fake-list/op 0 fake-start/op 0 fake-stop/op 86.41 items/s 13.87 live-heap-MB 115722 max-ms 60595 p50-ms 109807 p95-ms 114609 p99-ms 10000 samples 1214380672 B/op 13938776 allocs/op
--- FAIL: BenchmarkResourcePoll/postgres/n=10000/round
resource_bench_test.go:1001: driver calls [0 0 10001 0 1] in 1 operations, want 10000 to 10000 of number 2 in each
--- FAIL: BenchmarkResourcePoll/postgres/n=10000
--- FAIL: BenchmarkResourcePoll/postgres
--- FAIL: BenchmarkResourcePoll
FAIL
exit 1

# run before-10000-postgres-2
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourcePoll$/^postgres$/^n=10000$/^round$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
04:08:40 up 15:30, 0 user, load average: 4.17, 3.67, 3.18
BenchmarkResourcePoll/postgres/n=10000/round-32 1 112382652214 ns/op 16003 cpu-ms/op 10001 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 88.98 items/s 13.88 live-heap-MB 112382 max-ms 61078 p50-ms 107353 p95-ms 111377 p99-ms 10000 samples 1110854752 B/op 12089478 allocs/op
PASS
exit 0

# run before-10000-postgres-3
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Release|Watch)$/^postgres$/^n=10000$/^(stop|exit=all)$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
04:11:20 up 15:33, 0 user, load average: 3.64, 4.11, 3.46
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 267662340413 ns/op 22020 cpu-ms/op 0 fake-alive/op 0 fake-find/op 4.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 37.36 items/s 20.32 live-heap-MB 267661 max-ms 192066 p50-ms 264759 p95-ms 267158 p99-ms 10000 samples 1538162904 B/op 19046863 allocs/op
BenchmarkResourceWatch/postgres/n=10000/exit=all-32 1 86428646882 ns/op 13473 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 115.7 items/s 20.71 live-heap-MB 86424 max-ms 50682 p50-ms 83382 p95-ms 85819 p99-ms 10000 samples 1198554016 B/op 14268681 allocs/op
PASS
exit 0

# run after-10000-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Adopt|Poll|Watch)$/^postgres$/^n=10000$/^(recorded|uncertain|round|exit=all)$' -count=3 -benchtime=1x -resource.attempts=10000
04:17:38 up 15:39, 0 user, load average: 2.01, 3.37, 3.40
BenchmarkResourceAdopt/postgres/n=10000/recorded-32 1 9385859684 ns/op 9371 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1065 items/s 13.87 live-heap-MB 9371 max-ms 4753 p50-ms 8902 p95-ms 9257 p99-ms 10000 samples 1105590064 B/op 12031620 allocs/op
BenchmarkResourceAdopt/postgres/n=10000/recorded-32 1 9427532665 ns/op 9342 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1061 items/s 13.91 live-heap-MB 9415 max-ms 4756 p50-ms 8924 p95-ms 9292 p99-ms 10000 samples 1104320400 B/op 12026701 allocs/op
BenchmarkResourceAdopt/postgres/n=10000/recorded-32 1 9568988750 ns/op 9519 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1045 items/s 14.11 live-heap-MB 9560 max-ms 4843 p50-ms 9054 p95-ms 9433 p99-ms 10000 samples 1104355264 B/op 12026058 allocs/op
BenchmarkResourceAdopt/postgres/n=10000/uncertain-32 1 9177923307 ns/op 11027 cpu-ms/op 10000 fake-alive/op 10000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1090 items/s 14.39 live-heap-MB 9150 max-ms 4483 p50-ms 8635 p95-ms 9017 p99-ms 10000 samples 1141274744 B/op 13494556 allocs/op
BenchmarkResourceAdopt/postgres/n=10000/uncertain-32 1 9244863299 ns/op 11168 cpu-ms/op 10000 fake-alive/op 10000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1082 items/s 14.08 live-heap-MB 9216 max-ms 4536 p50-ms 8698 p95-ms 9079 p99-ms 10000 samples 1141071880 B/op 13493141 allocs/op
BenchmarkResourceAdopt/postgres/n=10000/uncertain-32 1 9277274743 ns/op 11305 cpu-ms/op 10000 fake-alive/op 10000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 1078 items/s 14.35 live-heap-MB 9238 max-ms 4547 p50-ms 8732 p95-ms 9101 p99-ms 10000 samples 1141189824 B/op 13493881 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 9813388040 ns/op 9582 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1019 items/s 20.68 live-heap-MB 9796 max-ms 5040 p50-ms 9294 p95-ms 9675 p99-ms 10000 samples 1012502088 B/op 11552977 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 9865238325 ns/op 9650 cpu-ms/op 10006 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1014 items/s 20.90 live-heap-MB 9833 max-ms 5054 p50-ms 9317 p95-ms 9699 p99-ms 10000 samples 1012306648 B/op 11556618 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 9706423623 ns/op 9627 cpu-ms/op 10148 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1030 items/s 20.91 live-heap-MB 9697 max-ms 4951 p50-ms 9184 p95-ms 9569 p99-ms 10000 samples 1026478792 B/op 11719439 allocs/op
BenchmarkResourceWatch/postgres/n=10000/exit=all-32 1 9633689337 ns/op 11210 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1038 items/s 27.54 live-heap-MB 9624 max-ms 4904 p50-ms 9136 p95-ms 9525 p99-ms 10000 samples 1099946416 B/op 13722333 allocs/op
BenchmarkResourceWatch/postgres/n=10000/exit=all-32 1 9815551072 ns/op 11340 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1019 items/s 27.67 live-heap-MB 9787 max-ms 5085 p50-ms 9308 p95-ms 9690 p99-ms 10000 samples 1099363080 B/op 13733557 allocs/op
BenchmarkResourceWatch/postgres/n=10000/exit=all-32 1 9872175661 ns/op 11349 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1013 items/s 27.85 live-heap-MB 9846 max-ms 5066 p50-ms 9366 p95-ms 9751 p99-ms 10000 samples 1099443296 B/op 13736228 allocs/op
PASS
exit 0

# run after-release-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceRelease$/^postgres$/^n=10000$' -count=5 -benchtime=1x -resource.attempts=10000
04:20:03 up 15:42, 0 user, load average: 4.63, 3.99, 3.63
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 11925381100 ns/op 13689 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 838.5 items/s 13.98 live-heap-MB 11909 max-ms 6096 p50-ms 11319 p95-ms 11794 p99-ms 10000 samples 1216376064 B/op 17111900 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 12566134496 ns/op 13887 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 795.8 items/s 14.20 live-heap-MB 12557 max-ms 6375 p50-ms 11924 p95-ms 12434 p99-ms 10000 samples 1215974688 B/op 17108187 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 13208839247 ns/op 13726 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 757.1 items/s 14.33 live-heap-MB 13185 max-ms 6703 p50-ms 12547 p95-ms 13060 p99-ms 10000 samples 1216193456 B/op 17107271 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 13901909095 ns/op 14041 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 719.3 items/s 14.39 live-heap-MB 13861 max-ms 7064 p50-ms 13174 p95-ms 13727 p99-ms 10000 samples 1216227640 B/op 17107158 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 14858539100 ns/op 14552 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 673.0 items/s 14.35 live-heap-MB 14804 max-ms 7489 p50-ms 14071 p95-ms 14656 p99-ms 10000 samples 1216281440 B/op 17107172 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 14545918912 ns/op 14513 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 687.5 items/s 14.44 live-heap-MB 14507 max-ms 7346 p50-ms 13771 p95-ms 14351 p99-ms 10000 samples 1216085784 B/op 17107150 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 14266937834 ns/op 14504 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 700.9 items/s 14.40 live-heap-MB 14209 max-ms 7309 p50-ms 13553 p95-ms 14066 p99-ms 10000 samples 1216077352 B/op 17106662 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 15508928390 ns/op 14252 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 644.8 items/s 14.57 live-heap-MB 15452 max-ms 7759 p50-ms 14695 p95-ms 15294 p99-ms 10000 samples 1216283288 B/op 17107234 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 15953450443 ns/op 14703 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 626.8 items/s 14.69 live-heap-MB 15908 max-ms 8218 p50-ms 15173 p95-ms 15761 p99-ms 10000 samples 1216287784 B/op 17107230 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 15586504526 ns/op 14191 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 641.6 items/s 14.60 live-heap-MB 15534 max-ms 7816 p50-ms 14789 p95-ms 15382 p99-ms 10000 samples 1216394872 B/op 17107055 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 18970624613 ns/op 15119 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 527.1 items/s 14.64 live-heap-MB 18912 max-ms 9565 p50-ms 17953 p95-ms 18716 p99-ms 10000 samples 1216112024 B/op 17106952 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 19761329003 ns/op 14982 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 506.0 items/s 14.65 live-heap-MB 19743 max-ms 9980 p50-ms 18781 p95-ms 19543 p99-ms 10000 samples 1216035600 B/op 17107304 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 20412755425 ns/op 14918 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 489.9 items/s 14.64 live-heap-MB 20354 max-ms 10204 p50-ms 19339 p95-ms 20152 p99-ms 10000 samples 1215953496 B/op 17107405 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 21429265450 ns/op 15325 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 466.7 items/s 14.68 live-heap-MB 21415 max-ms 10929 p50-ms 20359 p95-ms 21201 p99-ms 10000 samples 1215745312 B/op 17107387 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 22141956549 ns/op 15854 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 451.6 items/s 14.77 live-heap-MB 22100 max-ms 11115 p50-ms 21022 p95-ms 21889 p99-ms 10000 samples 1215724560 B/op 17107132 allocs/op
PASS
exit 0

# run before-1000-sqlite
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Adopt|Poll|Watch|Release)$/^sqlite$/^n=1000$/^(recorded|uncertain|round|exit=all|stop)$' -count=2 -benchtime=1x -resource.attempts=1000 -resource.without-due-indexes
04:36:49 up 15:58, 0 user, load average: 3.52, 3.83, 3.83
BenchmarkResourceAdopt/sqlite/n=1000/recorded-32 1 8933899515 ns/op 5088 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 111.9 items/s 2.656 live-heap-MB 8928 max-ms 4371 p50-ms 8376 p95-ms 8704 p99-ms 1000 samples 124181720 B/op 2771167 allocs/op
BenchmarkResourceAdopt/sqlite/n=1000/recorded-32 1 8783334900 ns/op 5089 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 113.9 items/s 2.683 live-heap-MB 8778 max-ms 4369 p50-ms 8207 p95-ms 8640 p99-ms 1000 samples 123347336 B/op 2764903 allocs/op
BenchmarkResourceAdopt/sqlite/n=1000/uncertain-32 1 9220846119 ns/op 5427 cpu-ms/op 1000 fake-alive/op 1000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 108.4 items/s 2.739 live-heap-MB 9217 max-ms 4732 p50-ms 8726 p95-ms 9086 p99-ms 1000 samples 125582800 B/op 2824921 allocs/op
BenchmarkResourceAdopt/sqlite/n=1000/uncertain-32 1 9098659793 ns/op 5359 cpu-ms/op 1000 fake-alive/op 1000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 109.9 items/s 2.759 live-heap-MB 9093 max-ms 4449 p50-ms 8580 p95-ms 8924 p99-ms 1000 samples 125053760 B/op 2816725 allocs/op
BenchmarkResourceRelease/sqlite/n=1000/stop-32 1 9426585206 ns/op 5910 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 1000 fake-stop/op 106.1 items/s 3.581 live-heap-MB 9423 max-ms 4675 p50-ms 8902 p95-ms 9259 p99-ms 1000 samples 127193968 B/op 2573884 allocs/op
BenchmarkResourceRelease/sqlite/n=1000/stop-32 1 9470509558 ns/op 6051 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 1000 fake-stop/op 105.6 items/s 3.576 live-heap-MB 9467 max-ms 4765 p50-ms 8941 p95-ms 9290 p99-ms 1000 samples 127059920 B/op 2571845 allocs/op
BenchmarkResourcePoll/sqlite/n=1000/round-32 1 8609682563 ns/op 5024 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 116.1 items/s 4.304 live-heap-MB 8605 max-ms 4253 p50-ms 8090 p95-ms 8418 p99-ms 1000 samples 113372192 B/op 2713518 allocs/op
BenchmarkResourcePoll/sqlite/n=1000/round-32 1 8764706325 ns/op 4996 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 114.1 items/s 4.344 live-heap-MB 8758 max-ms 4523 p50-ms 8239 p95-ms 8561 p99-ms 1000 samples 113485536 B/op 2718358 allocs/op
BenchmarkResourceWatch/sqlite/n=1000/exit=all-32 1 9505748131 ns/op 5262 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 105.2 items/s 5.186 live-heap-MB 9502 max-ms 5186 p50-ms 9039 p95-ms 9388 p99-ms 1000 samples 118501656 B/op 2024524 allocs/op
BenchmarkResourceWatch/sqlite/n=1000/exit=all-32 1 8569356117 ns/op 4990 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 116.7 items/s 5.169 live-heap-MB 8566 max-ms 4306 p50-ms 8047 p95-ms 8395 p99-ms 1000 samples 116655896 B/op 1981018 allocs/op
PASS
exit 0

# run after-1000-sqlite
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Adopt|Poll|Watch|Release)$/^sqlite$/^n=1000$/^(recorded|uncertain|round|exit=all|stop)$' -count=2 -benchtime=1x -resource.attempts=1000
04:39:15 up 16:01, 0 user, load average: 3.04, 3.55, 3.73
BenchmarkResourceAdopt/sqlite/n=1000/recorded-32 1 9063154309 ns/op 4350 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 110.3 items/s 2.694 live-heap-MB 9056 max-ms 4757 p50-ms 8583 p95-ms 8890 p99-ms 1000 samples 116582064 B/op 1783886 allocs/op
BenchmarkResourceAdopt/sqlite/n=1000/recorded-32 1 8837745758 ns/op 4250 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 113.2 items/s 2.797 live-heap-MB 8831 max-ms 4014 p50-ms 8049 p95-ms 8565 p99-ms 1000 samples 115461784 B/op 1777799 allocs/op
BenchmarkResourceAdopt/sqlite/n=1000/uncertain-32 1 9160951487 ns/op 4450 cpu-ms/op 1000 fake-alive/op 1000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 109.2 items/s 2.809 live-heap-MB 9149 max-ms 4676 p50-ms 8510 p95-ms 8834 p99-ms 1000 samples 117540096 B/op 1832928 allocs/op
BenchmarkResourceAdopt/sqlite/n=1000/uncertain-32 1 8731000727 ns/op 4359 cpu-ms/op 1000 fake-alive/op 1000 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 114.5 items/s 2.837 live-heap-MB 8724 max-ms 4421 p50-ms 8236 p95-ms 8558 p99-ms 1000 samples 117112072 B/op 1823323 allocs/op
BenchmarkResourceRelease/sqlite/n=1000/stop-32 1 11116170279 ns/op 6209 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 1000 fake-stop/op 89.96 items/s 3.664 live-heap-MB 11112 max-ms 5601 p50-ms 10558 p95-ms 10929 p99-ms 1000 samples 204884024 B/op 2414789 allocs/op
BenchmarkResourceRelease/sqlite/n=1000/stop-32 1 8882817729 ns/op 4570 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 1000 fake-stop/op 112.6 items/s 3.735 live-heap-MB 8879 max-ms 4473 p50-ms 8324 p95-ms 8661 p99-ms 1000 samples 202898120 B/op 2392281 allocs/op
BenchmarkResourcePoll/sqlite/n=1000/round-32 1 9892096445 ns/op 4423 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 101.1 items/s 4.389 live-heap-MB 9886 max-ms 5294 p50-ms 9288 p95-ms 9620 p99-ms 1000 samples 106065584 B/op 1737645 allocs/op
BenchmarkResourcePoll/sqlite/n=1000/round-32 1 8671908556 ns/op 4192 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 115.3 items/s 4.436 live-heap-MB 8668 max-ms 4322 p50-ms 8121 p95-ms 8534 p99-ms 1000 samples 105606360 B/op 1726446 allocs/op
BenchmarkResourceWatch/sqlite/n=1000/exit=all-32 1 9011427459 ns/op 4294 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 111.0 items/s 5.215 live-heap-MB 9008 max-ms 4446 p50-ms 8409 p95-ms 8761 p99-ms 1000 samples 116432128 B/op 1973318 allocs/op
BenchmarkResourceWatch/sqlite/n=1000/exit=all-32 1 9328287370 ns/op 4344 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 107.2 items/s 5.179 live-heap-MB 9323 max-ms 4694 p50-ms 8730 p95-ms 9072 p99-ms 1000 samples 116575448 B/op 1979134 allocs/op
PASS
exit 0

# run before-10000-sqlite-1
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Adopt|Poll)$/^sqlite$/^n=10000$/^(recorded|round)$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
03:58:23 up 15:20, 0 user, load average: 1.63, 2.49, 2.40
BenchmarkResourceAdopt/sqlite/n=10000/recorded-32 1 126282213357 ns/op 159709 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 3.000 fake-list/op 0 fake-start/op 0 fake-stop/op 79.19 items/s 12.92 live-heap-MB 126273 max-ms 61755 p50-ms 119414 p95-ms 124897 p99-ms 10000 samples 2109168784 B/op 118782855 allocs/op
(BenchmarkResourcePoll/sqlite/n=10000/round was stopped by hand: its preparation could not end)
exit 2

# run before-10000-sqlite-2
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourcePoll$/^sqlite$/^n=10000$/^round$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
04:11:20 up 15:33, 0 user, load average: 3.64, 4.11, 3.46
BenchmarkResourcePoll/sqlite/n=10000/round-32 1 115190895977 ns/op 145105 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 0 fake-stop/op 86.81 items/s 12.91 live-heap-MB 115184 max-ms 57498 p50-ms 109069 p95-ms 113965 p99-ms 10000 samples 2014883088 B/op 118199513 allocs/op
PASS
exit 0

# run before-10000-sqlite-3
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Watch|Release)$/^sqlite$/^n=10000$/^(stop|exit=all)$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
04:17:38 up 15:39, 0 user, load average: 2.01, 3.37, 3.40
BenchmarkResourceRelease/sqlite/n=10000/stop-32 1 212515182155 ns/op 261119 cpu-ms/op 0 fake-alive/op 0 fake-find/op 3.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 47.06 items/s 19.55 live-heap-MB 212507 max-ms 133545 p50-ms 206752 p95-ms 211500 p99-ms 10000 samples 2316967920 B/op 49313933 allocs/op
BenchmarkResourceWatch/sqlite/n=10000/exit=all-32 1 113539291942 ns/op 142598 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 88.08 items/s 19.91 live-heap-MB 113530 max-ms 58625 p50-ms 108563 p95-ms 112566 p99-ms 10000 samples 1894981432 B/op 19914364 allocs/op
PASS
exit 0

# run after-10000-sqlite-1
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceAdopt$/^sqlite$/^n=10000$/^recorded$' -benchtime=1x -resource.attempts=10000
04:15:12 up 15:37, 0 user, load average: 3.84, 3.99, 3.56
BenchmarkResourceAdopt/sqlite/n=10000/recorded-32 1 83476328007 ns/op 41651 cpu-ms/op 10124 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 0 fake-stop/op 119.8 items/s 12.82 live-heap-MB 83488 max-ms 41239 p50-ms 78840 p95-ms 82611 p99-ms 10000 samples 1225177168 B/op 17821095 allocs/op
PASS
exit 0

# run after-10000-sqlite-2
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Poll|Watch|Release)$/^sqlite$/^n=10000$/^(stop|round|exit=all)$' -benchtime=1x -resource.attempts=10000
04:27:27 up 15:49, 0 user, load average: 2.64, 3.83, 3.79
BenchmarkResourceRelease/sqlite/n=10000/stop-32 1 90375828992 ns/op 44095 cpu-ms/op 0 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 110.6 items/s 16.29 live-heap-MB 90366 max-ms 44575 p50-ms 85687 p95-ms 89330 p99-ms 10000 samples 1266797920 B/op 22390263 allocs/op
BenchmarkResourcePoll/sqlite/n=10000/round-32 1 87094324700 ns/op 42250 cpu-ms/op 10229 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 114.8 items/s 19.37 live-heap-MB 87084 max-ms 45913 p50-ms 82709 p95-ms 86254 p99-ms 10000 samples 1141000048 B/op 17427255 allocs/op
BenchmarkResourceWatch/sqlite/n=10000/exit=all-32 1 89432280407 ns/op 47132 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 111.8 items/s 26.05 live-heap-MB 89423 max-ms 45126 p50-ms 84997 p95-ms 88396 p99-ms 10000 samples 1205724088 B/op 19065791 allocs/op
PASS
exit 0

# run before-tmpfs-sqlite
$ TMPDIR=/dev/shm/r20 go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceAdopt$/^sqlite$/^n=10000$/^recorded$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
04:36:49 up 15:58, 0 user, load average: 3.52, 3.83, 3.83
BenchmarkResourceAdopt/sqlite/n=10000/recorded-32 1 113924408822 ns/op 139579 cpu-ms/op 10001 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 0 fake-stop/op 87.78 items/s 12.91 live-heap-MB 113913 max-ms 57310 p50-ms 107968 p95-ms 112747 p99-ms 10000 samples 2011860120 B/op 118106324 allocs/op
PASS
exit 0

# run after-tmpfs-sqlite
$ TMPDIR=/dev/shm/r20 go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceAdopt$/^sqlite$/^n=10000$/^recorded$' -benchtime=1x -resource.attempts=10000
04:38:44 up 16:00, 0 user, load average: 3.05, 3.60, 3.75
BenchmarkResourceAdopt/sqlite/n=10000/recorded-32 1 19139958324 ns/op 34975 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 522.5 items/s 12.91 live-heap-MB 19103 max-ms 9547 p50-ms 18115 p95-ms 18867 p99-ms 10000 samples 1113704104 B/op 17055795 allocs/op
PASS
exit 0

# run before-write-postgres-1
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceWrite$/^postgres$/^n=(1000|10000)$/^(claim|renew|observe|intent|release)$' -benchtime=1000x -resource.attempts=10000 -resource.without-due-indexes
04:28:40 up 15:50, 0 user, load average: 4.10, 4.01, 3.86
BenchmarkResourceWrite/postgres/n=1000/claim-32 1000 474238 ns/op 0.3399 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 87.90 hot-% 2109 items/s 2.568 live-heap-MB 1.389 max-ms 0.5087 p50-ms 0.6721 p95-ms 1.007 p99-ms 1000 samples 1.000 updates/op 13695 B/op 290 allocs/op
BenchmarkResourceWrite/postgres/n=1000/renew-32 1000 123348 ns/op 0.1289 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 100.0 hot-% 8107 items/s 2.572 live-heap-MB 0.7767 max-ms 0.1654 p50-ms 0.2281 p95-ms 0.2833 p99-ms 1000 samples 1.000 updates/op 3342 B/op 96 allocs/op
BenchmarkResourceWrite/postgres/n=1000/observe-32 1000 331995 ns/op 0.2612 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 3012 items/s 2.578 live-heap-MB 1.083 max-ms 0.3781 p50-ms 0.5036 p95-ms 0.6121 p99-ms 1000 samples 1.000 updates/op 5255 B/op 137 allocs/op
BenchmarkResourceWrite/postgres/n=1000/intent-32 1000 223751 ns/op 0.2027 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 98.70 hot-% 4469 items/s 2.612 live-heap-MB 0.9969 max-ms 0.2679 p50-ms 0.3624 p95-ms 0.4820 p99-ms 1000 samples 1.000 updates/op 3101 B/op 87 allocs/op
BenchmarkResourceWrite/postgres/n=1000/release-32 1000 967987 ns/op 0.6682 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 47.60 hot-% 1033 items/s 2.620 live-heap-MB 2.623 max-ms 1.003 p50-ms 1.245 p95-ms 1.563 p99-ms 1000 samples 2.000 updates/op 27380 B/op 608 allocs/op
BenchmarkResourceWrite/postgres/n=10000/claim-32 1000 471251 ns/op 0.3385 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 87.60 hot-% 2122 items/s 13.37 live-heap-MB 1.462 max-ms 0.5097 p50-ms 0.6579 p95-ms 0.8968 p99-ms 1000 samples 1.000 updates/op 13657 B/op 290 allocs/op
BenchmarkResourceWrite/postgres/n=10000/renew-32 1000 123261 ns/op 0.1237 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 99.90 hot-% 8113 items/s 13.37 live-heap-MB 1.163 max-ms 0.1647 p50-ms 0.2223 p95-ms 0.2890 p99-ms 1000 samples 1.000 updates/op 3337 B/op 96 allocs/op
BenchmarkResourceWrite/postgres/n=10000/observe-32 1000 332888 ns/op 0.2609 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 3004 items/s 13.37 live-heap-MB 0.9651 max-ms 0.3764 p50-ms 0.4852 p95-ms 0.7056 p99-ms 1000 samples 1.000 updates/op 5227 B/op 137 allocs/op
BenchmarkResourceWrite/postgres/n=10000/intent-32 1000 228426 ns/op 0.2083 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 100.0 hot-% 4378 items/s 13.40 live-heap-MB 1.016 max-ms 0.2724 p50-ms 0.3857 p95-ms 0.5524 p99-ms 1000 samples 1.000 updates/op 3097 B/op 87 allocs/op
BenchmarkResourceWrite/postgres/n=10000/release-32 1000 1005660 ns/op 0.6735 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 30.20 hot-% 994.4 items/s 13.40 live-heap-MB 2.456 max-ms 1.036 p50-ms 1.252 p95-ms 1.597 p99-ms 1000 samples 2.000 updates/op 27231 B/op 608 allocs/op
PASS
exit 0

# run after-write-postgres-1
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceWrite$/^postgres$/^n=(1000|10000)$/^(claim|renew|observe|intent|release)$' -benchtime=1000x -resource.attempts=10000
04:29:02 up 15:51, 0 user, load average: 3.99, 3.99, 3.85
BenchmarkResourceWrite/postgres/n=1000/claim-32 1000 482106 ns/op 0.3424 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 87.90 hot-% 2074 items/s 2.563 live-heap-MB 1.423 max-ms 0.5287 p50-ms 0.6537 p95-ms 0.9284 p99-ms 1000 samples 1.000 updates/op 13687 B/op 290 allocs/op
BenchmarkResourceWrite/postgres/n=1000/renew-32 1000 124555 ns/op 0.1251 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 100.0 hot-% 8029 items/s 2.567 live-heap-MB 0.8958 max-ms 0.1646 p50-ms 0.2400 p95-ms 0.3476 p99-ms 1000 samples 1.000 updates/op 3343 B/op 96 allocs/op
BenchmarkResourceWrite/postgres/n=1000/observe-32 1000 345763 ns/op 0.2584 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 2892 items/s 2.574 live-heap-MB 1.315 max-ms 0.3917 p50-ms 0.4983 p95-ms 0.5973 p99-ms 1000 samples 1.000 updates/op 5252 B/op 137 allocs/op
BenchmarkResourceWrite/postgres/n=1000/intent-32 1000 254256 ns/op 0.2058 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 3933 items/s 2.606 live-heap-MB 0.7583 max-ms 0.3017 p50-ms 0.4019 p95-ms 0.4747 p99-ms 1000 samples 1.000 updates/op 3101 B/op 87 allocs/op
BenchmarkResourceWrite/postgres/n=1000/release-32 1000 986874 ns/op 0.6629 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 47.40 hot-% 1013 items/s 2.620 live-heap-MB 2.237 max-ms 1.020 p50-ms 1.236 p95-ms 1.565 p99-ms 1000 samples 2.000 updates/op 27371 B/op 608 allocs/op
BenchmarkResourceWrite/postgres/n=10000/claim-32 1000 475107 ns/op 0.3407 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 87.60 hot-% 2105 items/s 13.37 live-heap-MB 3.384 max-ms 0.5190 p50-ms 0.6555 p95-ms 0.9382 p99-ms 1000 samples 1.000 updates/op 13660 B/op 290 allocs/op
BenchmarkResourceWrite/postgres/n=10000/renew-32 1000 127861 ns/op 0.1278 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 99.90 hot-% 7821 items/s 13.37 live-heap-MB 0.6435 max-ms 0.1710 p50-ms 0.2305 p95-ms 0.3037 p99-ms 1000 samples 1.000 updates/op 3337 B/op 96 allocs/op
BenchmarkResourceWrite/postgres/n=10000/observe-32 1000 356131 ns/op 0.2664 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 2808 items/s 13.37 live-heap-MB 1.228 max-ms 0.3986 p50-ms 0.5183 p95-ms 0.6771 p99-ms 1000 samples 1.000 updates/op 5227 B/op 137 allocs/op
BenchmarkResourceWrite/postgres/n=10000/intent-32 1000 368738 ns/op 0.2898 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 2712 items/s 13.40 live-heap-MB 3.431 max-ms 0.3891 p50-ms 0.7909 p95-ms 1.149 p99-ms 1000 samples 1.000 updates/op 3096 B/op 87 allocs/op
BenchmarkResourceWrite/postgres/n=10000/release-32 1000 1013359 ns/op 0.6665 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 30.25 hot-% 986.8 items/s 13.40 live-heap-MB 2.435 max-ms 1.043 p50-ms 1.295 p95-ms 1.640 p99-ms 1000 samples 2.000 updates/op 27233 B/op 608 allocs/op
PASS
exit 0

# run before-write-postgres-2
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceWrite$/^postgres$/^n=(1000|10000)$/^(claim|renew|observe|intent|release)$' -benchtime=1000x -resource.attempts=10000 -resource.without-due-indexes
04:29:26 up 15:51, 0 user, load average: 3.97, 3.99, 3.86
BenchmarkResourceWrite/postgres/n=1000/claim-32 1000 457853 ns/op 0.3264 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 87.90 hot-% 2184 items/s 2.562 live-heap-MB 1.475 max-ms 0.4960 p50-ms 0.6456 p95-ms 0.8533 p99-ms 1000 samples 1.000 updates/op 13686 B/op 290 allocs/op
BenchmarkResourceWrite/postgres/n=1000/renew-32 1000 120716 ns/op 0.1222 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 100.0 hot-% 8284 items/s 2.567 live-heap-MB 0.8879 max-ms 0.1583 p50-ms 0.2293 p95-ms 0.2995 p99-ms 1000 samples 1.000 updates/op 3342 B/op 96 allocs/op
BenchmarkResourceWrite/postgres/n=1000/observe-32 1000 317981 ns/op 0.2584 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 3145 items/s 2.573 live-heap-MB 1.000 max-ms 0.3635 p50-ms 0.4678 p95-ms 0.5571 p99-ms 1000 samples 1.000 updates/op 5254 B/op 137 allocs/op
BenchmarkResourceWrite/postgres/n=1000/intent-32 1000 224156 ns/op 0.2000 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 98.70 hot-% 4461 items/s 2.606 live-heap-MB 1.584 max-ms 0.2701 p50-ms 0.3537 p95-ms 0.4643 p99-ms 1000 samples 1.000 updates/op 3102 B/op 87 allocs/op
BenchmarkResourceWrite/postgres/n=1000/release-32 1000 992647 ns/op 0.6676 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 47.60 hot-% 1007 items/s 2.615 live-heap-MB 2.808 max-ms 1.011 p50-ms 1.306 p95-ms 1.637 p99-ms 1000 samples 2.000 updates/op 27390 B/op 608 allocs/op
BenchmarkResourceWrite/postgres/n=10000/claim-32 1000 474284 ns/op 0.3424 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 87.60 hot-% 2108 items/s 13.36 live-heap-MB 1.734 max-ms 0.5147 p50-ms 0.6514 p95-ms 0.7919 p99-ms 1000 samples 1.000 updates/op 13656 B/op 290 allocs/op
BenchmarkResourceWrite/postgres/n=10000/renew-32 1000 114214 ns/op 0.1226 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 99.90 hot-% 8755 items/s 13.36 live-heap-MB 0.9321 max-ms 0.1508 p50-ms 0.2149 p95-ms 0.3010 p99-ms 1000 samples 1.000 updates/op 3336 B/op 96 allocs/op
BenchmarkResourceWrite/postgres/n=10000/observe-32 1000 323151 ns/op 0.2556 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 3095 items/s 13.37 live-heap-MB 1.366 max-ms 0.3663 p50-ms 0.4639 p95-ms 0.5295 p99-ms 1000 samples 1.000 updates/op 5227 B/op 137 allocs/op
BenchmarkResourceWrite/postgres/n=10000/intent-32 1000 216588 ns/op 0.2025 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 100.0 hot-% 4617 items/s 13.39 live-heap-MB 1.354 max-ms 0.2634 p50-ms 0.3461 p95-ms 0.4043 p99-ms 1000 samples 1.000 updates/op 3097 B/op 87 allocs/op
BenchmarkResourceWrite/postgres/n=10000/release-32 1000 971375 ns/op 0.6503 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 30.20 hot-% 1029 items/s 13.41 live-heap-MB 2.636 max-ms 1.003 p50-ms 1.201 p95-ms 1.462 p99-ms 1000 samples 2.000 updates/op 27235 B/op 608 allocs/op
PASS
exit 0

# run after-write-postgres-2
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceWrite$/^postgres$/^n=(1000|10000)$/^(claim|renew|observe|intent|release)$' -benchtime=1000x -resource.attempts=10000
04:29:48 up 15:51, 0 user, load average: 4.02, 4.00, 3.87
BenchmarkResourceWrite/postgres/n=1000/claim-32 1000 491860 ns/op 0.3473 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 87.90 hot-% 2033 items/s 2.561 live-heap-MB 1.479 max-ms 0.5319 p50-ms 0.6910 p95-ms 1.027 p99-ms 1000 samples 1.000 updates/op 13686 B/op 290 allocs/op
BenchmarkResourceWrite/postgres/n=1000/renew-32 1000 128192 ns/op 0.1270 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 100.0 hot-% 7801 items/s 2.571 live-heap-MB 0.6496 max-ms 0.1702 p50-ms 0.2446 p95-ms 0.3808 p99-ms 1000 samples 1.000 updates/op 3343 B/op 96 allocs/op
BenchmarkResourceWrite/postgres/n=1000/observe-32 1000 345400 ns/op 0.2599 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 2895 items/s 2.579 live-heap-MB 0.9514 max-ms 0.3907 p50-ms 0.5095 p95-ms 0.5956 p99-ms 1000 samples 1.000 updates/op 5250 B/op 137 allocs/op
BenchmarkResourceWrite/postgres/n=1000/intent-32 1000 286137 ns/op 0.2272 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 3495 items/s 2.611 live-heap-MB 0.9275 max-ms 0.3328 p50-ms 0.4645 p95-ms 0.5915 p99-ms 1000 samples 1.000 updates/op 3102 B/op 87 allocs/op
BenchmarkResourceWrite/postgres/n=1000/release-32 1000 1174399 ns/op 0.7764 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 47.40 hot-% 851.5 items/s 2.618 live-heap-MB 6.373 max-ms 1.125 p50-ms 1.974 p95-ms 2.780 p99-ms 1000 samples 2.000 updates/op 27365 B/op 608 allocs/op
BenchmarkResourceWrite/postgres/n=10000/claim-32 1000 473064 ns/op 0.3313 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 87.60 hot-% 2114 items/s 13.37 live-heap-MB 1.701 max-ms 0.5110 p50-ms 0.6731 p95-ms 0.9155 p99-ms 1000 samples 1.000 updates/op 13658 B/op 290 allocs/op
BenchmarkResourceWrite/postgres/n=10000/renew-32 1000 121420 ns/op 0.1246 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 99.90 hot-% 8236 items/s 13.37 live-heap-MB 0.9301 max-ms 0.1623 p50-ms 0.2211 p95-ms 0.2678 p99-ms 1000 samples 1.000 updates/op 3336 B/op 96 allocs/op
BenchmarkResourceWrite/postgres/n=10000/observe-32 1000 344408 ns/op 0.2602 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 2904 items/s 13.37 live-heap-MB 0.9795 max-ms 0.3889 p50-ms 0.5002 p95-ms 0.5767 p99-ms 1000 samples 1.000 updates/op 5228 B/op 137 allocs/op
BenchmarkResourceWrite/postgres/n=10000/intent-32 1000 250968 ns/op 0.2057 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 3985 items/s 13.40 live-heap-MB 0.8180 max-ms 0.2997 p50-ms 0.3816 p95-ms 0.4283 p99-ms 1000 samples 1.000 updates/op 3097 B/op 87 allocs/op
BenchmarkResourceWrite/postgres/n=10000/release-32 1000 1035951 ns/op 0.6877 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 30.25 hot-% 965.3 items/s 13.40 live-heap-MB 2.253 max-ms 1.067 p50-ms 1.304 p95-ms 1.480 p99-ms 1000 samples 2.000 updates/op 27232 B/op 608 allocs/op
PASS
exit 0

# run before-write-postgres-3
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceWrite$/^postgres$/^n=(1000|10000)$/^(claim|renew|observe|intent|release)$' -benchtime=1000x -resource.attempts=10000 -resource.without-due-indexes
04:30:11 up 15:52, 0 user, load average: 4.08, 4.02, 3.88
BenchmarkResourceWrite/postgres/n=1000/claim-32 1000 470879 ns/op 0.3402 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 87.90 hot-% 2124 items/s 2.562 live-heap-MB 1.307 max-ms 0.5093 p50-ms 0.6513 p95-ms 0.9039 p99-ms 1000 samples 1.000 updates/op 13680 B/op 290 allocs/op
BenchmarkResourceWrite/postgres/n=1000/renew-32 1000 128243 ns/op 0.1303 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 100.0 hot-% 7798 items/s 2.567 live-heap-MB 0.8233 max-ms 0.1696 p50-ms 0.2454 p95-ms 0.3823 p99-ms 1000 samples 1.000 updates/op 3343 B/op 96 allocs/op
BenchmarkResourceWrite/postgres/n=1000/observe-32 1000 328892 ns/op 0.2581 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 3041 items/s 2.572 live-heap-MB 0.8535 max-ms 0.3768 p50-ms 0.4836 p95-ms 0.5528 p99-ms 1000 samples 1.000 updates/op 5240 B/op 137 allocs/op
BenchmarkResourceWrite/postgres/n=1000/intent-32 1000 220089 ns/op 0.1969 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 98.70 hot-% 4544 items/s 2.606 live-heap-MB 0.6154 max-ms 0.2654 p50-ms 0.3432 p95-ms 0.3888 p99-ms 1000 samples 1.000 updates/op 3097 B/op 87 allocs/op
BenchmarkResourceWrite/postgres/n=1000/release-32 1000 957803 ns/op 0.6576 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 47.55 hot-% 1044 items/s 2.616 live-heap-MB 2.516 max-ms 0.9930 p50-ms 1.200 p95-ms 1.473 p99-ms 1000 samples 2.000 updates/op 27391 B/op 608 allocs/op
BenchmarkResourceWrite/postgres/n=10000/claim-32 1000 480983 ns/op 0.3408 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 87.50 hot-% 2079 items/s 13.36 live-heap-MB 1.558 max-ms 0.5215 p50-ms 0.6833 p95-ms 0.9275 p99-ms 1000 samples 1.000 updates/op 13659 B/op 290 allocs/op
BenchmarkResourceWrite/postgres/n=10000/renew-32 1000 127132 ns/op 0.1315 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 99.90 hot-% 7866 items/s 13.36 live-heap-MB 1.065 max-ms 0.1701 p50-ms 0.2322 p95-ms 0.3266 p99-ms 1000 samples 1.000 updates/op 3337 B/op 96 allocs/op
BenchmarkResourceWrite/postgres/n=10000/observe-32 1000 331585 ns/op 0.2601 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 3016 items/s 13.37 live-heap-MB 1.286 max-ms 0.3753 p50-ms 0.4873 p95-ms 0.5814 p99-ms 1000 samples 1.000 updates/op 5226 B/op 137 allocs/op
BenchmarkResourceWrite/postgres/n=10000/intent-32 1000 225159 ns/op 0.2018 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 99.80 hot-% 4441 items/s 13.40 live-heap-MB 1.137 max-ms 0.2677 p50-ms 0.3649 p95-ms 0.5055 p99-ms 1000 samples 1.000 updates/op 3097 B/op 87 allocs/op
BenchmarkResourceWrite/postgres/n=10000/release-32 1000 978928 ns/op 0.6610 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 29.65 hot-% 1022 items/s 13.40 live-heap-MB 2.079 max-ms 1.016 p50-ms 1.211 p95-ms 1.495 p99-ms 1000 samples 2.000 updates/op 27232 B/op 608 allocs/op
PASS
exit 0

# run after-write-postgres-3
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceWrite$/^postgres$/^n=(1000|10000)$/^(claim|renew|observe|intent|release)$' -benchtime=1000x -resource.attempts=10000
04:30:34 up 15:52, 0 user, load average: 3.86, 3.97, 3.86
BenchmarkResourceWrite/postgres/n=1000/claim-32 1000 463352 ns/op 0.3294 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 87.90 hot-% 2158 items/s 2.557 live-heap-MB 1.502 max-ms 0.5055 p50-ms 0.6396 p95-ms 0.9590 p99-ms 1000 samples 1.000 updates/op 13683 B/op 290 allocs/op
BenchmarkResourceWrite/postgres/n=1000/renew-32 1000 123287 ns/op 0.1250 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 100.0 hot-% 8111 items/s 2.566 live-heap-MB 0.8955 max-ms 0.1630 p50-ms 0.2346 p95-ms 0.3153 p99-ms 1000 samples 1.000 updates/op 3342 B/op 96 allocs/op
BenchmarkResourceWrite/postgres/n=1000/observe-32 1000 343735 ns/op 0.2612 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 2909 items/s 2.574 live-heap-MB 1.339 max-ms 0.3893 p50-ms 0.5023 p95-ms 0.6639 p99-ms 1000 samples 1.000 updates/op 5243 B/op 137 allocs/op
BenchmarkResourceWrite/postgres/n=1000/intent-32 1000 254599 ns/op 0.2054 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 3928 items/s 2.606 live-heap-MB 0.9714 max-ms 0.3003 p50-ms 0.3985 p95-ms 0.4757 p99-ms 1000 samples 1.000 updates/op 3102 B/op 87 allocs/op
BenchmarkResourceWrite/postgres/n=1000/release-32 1000 961582 ns/op 0.6630 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 47.55 hot-% 1040 items/s 2.615 live-heap-MB 2.269 max-ms 0.9957 p50-ms 1.226 p95-ms 1.614 p99-ms 1000 samples 2.000 updates/op 27397 B/op 608 allocs/op
BenchmarkResourceWrite/postgres/n=10000/claim-32 1000 463804 ns/op 0.3286 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 87.60 hot-% 2156 items/s 13.36 live-heap-MB 1.593 max-ms 0.5058 p50-ms 0.6390 p95-ms 0.8079 p99-ms 1000 samples 1.000 updates/op 13659 B/op 290 allocs/op
BenchmarkResourceWrite/postgres/n=10000/renew-32 1000 128490 ns/op 0.1317 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 99.90 hot-% 7783 items/s 13.36 live-heap-MB 0.8420 max-ms 0.1695 p50-ms 0.2360 p95-ms 0.3759 p99-ms 1000 samples 1.000 updates/op 3337 B/op 96 allocs/op
BenchmarkResourceWrite/postgres/n=10000/observe-32 1000 358577 ns/op 0.2658 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 2789 items/s 13.37 live-heap-MB 2.250 max-ms 0.4004 p50-ms 0.5210 p95-ms 0.6854 p99-ms 1000 samples 1.000 updates/op 5226 B/op 137 allocs/op
BenchmarkResourceWrite/postgres/n=10000/intent-32 1000 262564 ns/op 0.2104 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 0 hot-% 3809 items/s 13.39 live-heap-MB 1.062 max-ms 0.3083 p50-ms 0.3929 p95-ms 0.4989 p99-ms 1000 samples 1.000 updates/op 3097 B/op 87 allocs/op
BenchmarkResourceWrite/postgres/n=10000/release-32 1000 1033864 ns/op 0.6878 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 30.25 hot-% 967.2 items/s 13.40 live-heap-MB 2.214 max-ms 1.052 p50-ms 1.361 p95-ms 1.825 p99-ms 1000 samples 2.000 updates/op 27230 B/op 608 allocs/op
PASS
exit 0

# run before-write-sqlite
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceWrite$/^sqlite$/^n=(1000|10000)$/^(claim|renew|observe|intent|release)$' -benchtime=400x -resource.attempts=10000 -resource.without-due-indexes
04:41:48 up 16:03, 0 user, load average: 3.27, 3.82, 3.83
BenchmarkResourceWrite/sqlite/n=1000/claim-32 400 4100695 ns/op 0.9168 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 243.9 items/s 2.475 live-heap-MB 13.08 max-ms 4.148 p50-ms 5.589 p95-ms 7.438 p99-ms 400.0 samples 13007 B/op 327 allocs/op
BenchmarkResourceWrite/sqlite/n=1000/renew-32 400 3693569 ns/op 0.3996 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 270.7 items/s 2.510 live-heap-MB 9.097 max-ms 3.831 p50-ms 5.417 p95-ms 7.475 p99-ms 400.0 samples 2362 B/op 48 allocs/op
BenchmarkResourceWrite/sqlite/n=1000/observe-32 400 3352545 ns/op 0.4839 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 298.3 items/s 2.549 live-heap-MB 8.219 max-ms 3.301 p50-ms 4.615 p95-ms 6.681 p99-ms 400.0 samples 5641 B/op 123 allocs/op
BenchmarkResourceWrite/sqlite/n=1000/intent-32 400 3225585 ns/op 0.4581 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 310.0 items/s 2.540 live-heap-MB 12.16 max-ms 3.135 p50-ms 4.478 p95-ms 6.398 p99-ms 400.0 samples 2563 B/op 59 allocs/op
BenchmarkResourceWrite/sqlite/n=1000/release-32 400 3507764 ns/op 0.8125 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 285.1 items/s 2.558 live-heap-MB 13.88 max-ms 3.460 p50-ms 4.867 p95-ms 6.961 p99-ms 400.0 samples 23087 B/op 562 allocs/op
BenchmarkResourceWrite/sqlite/n=10000/claim-32 400 3690728 ns/op 0.9273 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 270.9 items/s 13.39 live-heap-MB 7.528 max-ms 3.742 p50-ms 4.888 p95-ms 6.389 p99-ms 400.0 samples 12912 B/op 326 allocs/op
BenchmarkResourceWrite/sqlite/n=10000/renew-32 400 3360048 ns/op 0.4315 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 297.6 items/s 13.38 live-heap-MB 8.346 max-ms 3.286 p50-ms 4.670 p95-ms 6.501 p99-ms 400.0 samples 2336 B/op 48 allocs/op
BenchmarkResourceWrite/sqlite/n=10000/observe-32 400 3262402 ns/op 0.4999 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 306.5 items/s 13.39 live-heap-MB 8.871 max-ms 3.206 p50-ms 4.573 p95-ms 6.545 p99-ms 400.0 samples 5618 B/op 123 allocs/op
BenchmarkResourceWrite/sqlite/n=10000/intent-32 400 3144351 ns/op 0.4445 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 318.0 items/s 13.38 live-heap-MB 6.553 max-ms 3.136 p50-ms 4.421 p95-ms 5.959 p99-ms 400.0 samples 2563 B/op 59 allocs/op
BenchmarkResourceWrite/sqlite/n=10000/release-32 400 3565704 ns/op 0.8092 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 280.4 items/s 13.40 live-heap-MB 8.682 max-ms 3.573 p50-ms 4.838 p95-ms 6.605 p99-ms 400.0 samples 22939 B/op 562 allocs/op
PASS
exit 0

# run after-write-sqlite
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceWrite$/^sqlite$/^n=(1000|10000)$/^(claim|renew|observe|intent|release)$' -benchtime=400x -resource.attempts=10000
04:42:19 up 16:04, 0 user, load average: 3.45, 3.82, 3.83
BenchmarkResourceWrite/sqlite/n=1000/claim-32 400 4049470 ns/op 1.100 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 246.9 items/s 2.481 live-heap-MB 8.090 max-ms 4.166 p50-ms 5.161 p95-ms 6.523 p99-ms 400.0 samples 13015 B/op 327 allocs/op
BenchmarkResourceWrite/sqlite/n=1000/renew-32 400 3028771 ns/op 0.3804 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 330.2 items/s 2.489 live-heap-MB 11.68 max-ms 3.010 p50-ms 4.406 p95-ms 6.089 p99-ms 400.0 samples 2358 B/op 48 allocs/op
BenchmarkResourceWrite/sqlite/n=1000/observe-32 400 3275310 ns/op 0.5440 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 305.3 items/s 2.494 live-heap-MB 8.251 max-ms 3.212 p50-ms 4.587 p95-ms 6.557 p99-ms 400.0 samples 5642 B/op 123 allocs/op
BenchmarkResourceWrite/sqlite/n=1000/intent-32 400 3566064 ns/op 0.4709 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 280.4 items/s 2.489 live-heap-MB 22.23 max-ms 2.954 p50-ms 6.660 p95-ms 16.43 p99-ms 400.0 samples 2572 B/op 59 allocs/op
BenchmarkResourceWrite/sqlite/n=1000/release-32 400 3762643 ns/op 0.8921 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 265.8 items/s 2.522 live-heap-MB 12.73 max-ms 3.863 p50-ms 4.995 p95-ms 6.846 p99-ms 400.0 samples 23090 B/op 562 allocs/op
BenchmarkResourceWrite/sqlite/n=10000/claim-32 400 3922664 ns/op 1.016 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 254.9 items/s 13.38 live-heap-MB 7.687 max-ms 4.046 p50-ms 5.043 p95-ms 6.281 p99-ms 400.0 samples 12902 B/op 326 allocs/op
BenchmarkResourceWrite/sqlite/n=10000/renew-32 400 3012569 ns/op 0.4089 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 331.9 items/s 13.38 live-heap-MB 7.742 max-ms 3.006 p50-ms 4.339 p95-ms 5.919 p99-ms 400.0 samples 2336 B/op 48 allocs/op
BenchmarkResourceWrite/sqlite/n=10000/observe-32 400 3333814 ns/op 0.5580 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 300.0 items/s 13.38 live-heap-MB 8.002 max-ms 3.309 p50-ms 4.668 p95-ms 6.956 p99-ms 400.0 samples 5614 B/op 123 allocs/op
BenchmarkResourceWrite/sqlite/n=10000/intent-32 400 3203573 ns/op 0.4956 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 312.2 items/s 13.38 live-heap-MB 8.179 max-ms 3.212 p50-ms 4.495 p95-ms 6.804 p99-ms 400.0 samples 2572 B/op 59 allocs/op
BenchmarkResourceWrite/sqlite/n=10000/release-32 400 3804506 ns/op 0.8861 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 262.8 items/s 13.40 live-heap-MB 10.02 max-ms 3.877 p50-ms 5.038 p95-ms 7.088 p99-ms 400.0 samples 22930 B/op 562 allocs/op
PASS
exit 0

# run before-sizes-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceWrite$/^postgres$/^n=(1000|10000)$/^sizes$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
04:30:57 up 15:53, 0 user, load average: 3.51, 3.88, 3.83
BenchmarkResourceWrite/postgres/n=1000/sizes-32 1 805595205 ns/op 0 built-due-KB 416.0 built-index-KB 529.3 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1241 items/s 2.548 live-heap-MB 0 used-due-KB 792.0 used-index-KB 19921864 B/op 428359 allocs/op
BenchmarkResourceWrite/postgres/n=10000/sizes-32 1 8354542923 ns/op 0 built-due-KB 3560 built-index-KB 5528 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1197 items/s 13.36 live-heap-MB 0 used-due-KB 7408 used-index-KB 197776312 B/op 4280996 allocs/op
PASS
exit 0

# run after-sizes-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceWrite$/^postgres$/^n=(1000|10000)$/^sizes$' -benchtime=1x -resource.attempts=10000
04:31:18 up 15:53, 0 user, load average: 3.80, 3.92, 3.85
BenchmarkResourceWrite/postgres/n=1000/sizes-32 1 811691144 ns/op 96.00 built-due-KB 512.0 built-index-KB 528.7 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1232 items/s 2.542 live-heap-MB 304.0 used-due-KB 1096 used-index-KB 19920144 B/op 428395 allocs/op
BenchmarkResourceWrite/postgres/n=10000/sizes-32 1 8042595914 ns/op 608.0 built-due-KB 4168 built-index-KB 5270 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1243 items/s 13.36 live-heap-MB 2688 used-due-KB 10088 used-index-KB 197781288 B/op 4280916 allocs/op
PASS
exit 0

# run before-sizes-sqlite
$ TMPDIR=/dev/shm/r20 go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceWrite$/^sqlite$/^n=(1000|10000)$/^sizes$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
04:39:05 up 16:01, 0 user, load average: 3.32, 3.62, 3.75
BenchmarkResourceWrite/sqlite/n=1000/sizes-32 1 650199826 ns/op 0 built-due-KB 432.0 built-index-KB 944.1 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1538 items/s 2.507 live-heap-MB 0 used-due-KB 436.0 used-index-KB 18782640 B/op 450336 allocs/op
BenchmarkResourceWrite/sqlite/n=10000/sizes-32 1 6540811119 ns/op 0 built-due-KB 4040 built-index-KB 9489 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1529 items/s 13.35 live-heap-MB 0 used-due-KB 4084 used-index-KB 185290960 B/op 4497386 allocs/op
PASS
exit 0

# run after-sizes-sqlite
$ TMPDIR=/dev/shm/r20 go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceWrite$/^sqlite$/^n=(1000|10000)$/^sizes$' -benchtime=1x -resource.attempts=10000
04:39:17 up 16:01, 0 user, load average: 3.12, 3.56, 3.73
BenchmarkResourceWrite/sqlite/n=1000/sizes-32 1 746132842 ns/op 72.00 built-due-KB 500.0 built-index-KB 1063 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1340 items/s 2.482 live-heap-MB 84.00 used-due-KB 516.0 used-index-KB 18773200 B/op 450424 allocs/op
BenchmarkResourceWrite/sqlite/n=10000/sizes-32 1 7492083909 ns/op 616.0 built-due-KB 4656 built-index-KB 10601 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1335 items/s 13.37 live-heap-MB 692.0 used-due-KB 4776 used-index-KB 185386832 B/op 4498697 allocs/op
PASS
exit 0

# run before-again-postgres-1
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Poll|Watch)$/^postgres$/^n=10000$/^(round|exit=all)$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
05:00:37 up 16:22, 0 user, load average: 3.42, 3.38, 3.65
BenchmarkResourcePoll/postgres/n=10000/round-32 1 98586135917 ns/op 14214 cpu-ms/op 10001 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 0 fake-stop/op 101.4 items/s 14.16 live-heap-MB 98581 max-ms 56174 p50-ms 94426 p95-ms 97760 p99-ms 10000 samples 1202589032 B/op 12567910 allocs/op
BenchmarkResourceWatch/postgres/n=10000/exit=all-32 1 91047702400 ns/op 14984 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 109.8 items/s 20.98 live-heap-MB 91041 max-ms 51998 p50-ms 87738 p95-ms 90385 p99-ms 10000 samples 1198993600 B/op 14276945 allocs/op
PASS
exit 0

# run before-again-postgres-2
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceRelease$/^postgres$/^n=10000$/^stop$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
05:09:42 up 16:31, 0 user, load average: 2.12, 3.08, 3.53
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 270441559972 ns/op 23434 cpu-ms/op 0 fake-alive/op 0 fake-find/op 5.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 36.98 items/s 21.87 live-heap-MB 270440 max-ms 188678 p50-ms 267216 p95-ms 269905 p99-ms 10000 samples 1610277192 B/op 19461135 allocs/op
PASS
exit 0

# run after-again-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Poll|Watch)$/^postgres$/^n=10000$/^(round|exit=all)$' -benchtime=1x -resource.attempts=10000 -count=3
05:15:58 up 16:38, 0 user, load average: 3.51, 3.39, 3.53
BenchmarkResourcePoll/postgres/n=10000/round-32 1 9657301168 ns/op 9620 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1035 items/s 14.17 live-heap-MB 9640 max-ms 4829 p50-ms 9133 p95-ms 9517 p99-ms 10000 samples 1012138360 B/op 11550676 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 9754755586 ns/op 9692 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1025 items/s 14.35 live-heap-MB 9728 max-ms 4888 p50-ms 9215 p95-ms 9600 p99-ms 10000 samples 1011953032 B/op 11549366 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 9713012871 ns/op 9928 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1030 items/s 14.60 live-heap-MB 9683 max-ms 4991 p50-ms 9177 p95-ms 9553 p99-ms 10000 samples 1012301152 B/op 11550266 allocs/op
BenchmarkResourceWatch/postgres/n=10000/exit=all-32 1 9867617763 ns/op 11378 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1013 items/s 21.25 live-heap-MB 9861 max-ms 5102 p50-ms 9372 p95-ms 9764 p99-ms 10000 samples 1100716160 B/op 13736048 allocs/op
BenchmarkResourceWatch/postgres/n=10000/exit=all-32 1 8662639654 ns/op 9703 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1154 items/s 21.32 live-heap-MB 8646 max-ms 4453 p50-ms 8212 p95-ms 8555 p99-ms 10000 samples 1100044632 B/op 13738543 allocs/op
BenchmarkResourceWatch/postgres/n=10000/exit=all-32 1 8433599694 ns/op 9824 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1186 items/s 21.35 live-heap-MB 8428 max-ms 4333 p50-ms 8024 p95-ms 8347 p99-ms 10000 samples 1099047664 B/op 13720149 allocs/op
PASS
exit 0

# run after-again-rounds-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourcePoll$/^postgres$/^n=(1000|10000)$/^round$' -benchtime=1x -count=6 -resource.attempts=10000
05:26:29 up 16:48, 0 user, load average: 1.47, 3.66, 3.84
BenchmarkResourcePoll/postgres/n=1000/round-32 1 790583388 ns/op 833.1 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1265 items/s 3.834 live-heap-MB 788.7 max-ms 406.1 p50-ms 748.8 p95-ms 778.8 p99-ms 1000 samples 101744440 B/op 1155970 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 776598393 ns/op 824.7 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1288 items/s 3.993 live-heap-MB 776.2 max-ms 396.8 p50-ms 737.4 p95-ms 766.6 p99-ms 1000 samples 101481720 B/op 1154461 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 790532329 ns/op 841.8 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1265 items/s 4.157 live-heap-MB 787.0 max-ms 405.0 p50-ms 747.6 p95-ms 777.2 p99-ms 1000 samples 101751064 B/op 1155749 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 789993469 ns/op 832.3 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1266 items/s 4.134 live-heap-MB 787.0 max-ms 405.2 p50-ms 744.9 p95-ms 776.9 p99-ms 1000 samples 101555120 B/op 1154920 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 793277228 ns/op 840.1 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1261 items/s 4.422 live-heap-MB 791.6 max-ms 403.6 p50-ms 749.7 p95-ms 779.3 p99-ms 1000 samples 101448864 B/op 1154291 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 795884760 ns/op 840.3 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1256 items/s 4.189 live-heap-MB 792.7 max-ms 400.5 p50-ms 750.2 p95-ms 781.8 p99-ms 1000 samples 101495984 B/op 1154496 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 8178716245 ns/op 8002 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1223 items/s 15.15 live-heap-MB 8163 max-ms 4089 p50-ms 7722 p95-ms 8053 p99-ms 10000 samples 1011878128 B/op 11550326 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 8244620346 ns/op 8026 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1213 items/s 15.16 live-heap-MB 8237 max-ms 4135 p50-ms 7796 p95-ms 8126 p99-ms 10000 samples 1011596864 B/op 11548424 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 8233376539 ns/op 8133 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1215 items/s 15.19 live-heap-MB 8203 max-ms 4124 p50-ms 7758 p95-ms 8092 p99-ms 10000 samples 1011786896 B/op 11548588 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 8213560408 ns/op 8096 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1217 items/s 15.38 live-heap-MB 8205 max-ms 4188 p50-ms 7775 p95-ms 8101 p99-ms 10000 samples 1011738408 B/op 11548521 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 8163755399 ns/op 7993 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1225 items/s 15.37 live-heap-MB 8155 max-ms 4097 p50-ms 7712 p95-ms 8041 p99-ms 10000 samples 1011534136 B/op 11547505 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 8291045165 ns/op 8112 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1206 items/s 15.34 live-heap-MB 8276 max-ms 4163 p50-ms 7822 p95-ms 8156 p99-ms 10000 samples 1011643560 B/op 11547868 allocs/op
PASS
exit 0

# run after-again-release-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceRelease$/^postgres$/^n=10000$' -benchtime=1x -resource.attempts=10000 -count=5
05:18:11 up 16:40, 0 user, load average: 4.43, 3.87, 3.69
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 12692521312 ns/op 14112 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 787.9 items/s 14.24 live-heap-MB 12662 max-ms 6448 p50-ms 12045 p95-ms 12539 p99-ms 10000 samples 1216143832 B/op 17109883 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 13697861232 ns/op 14301 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 730.0 items/s 14.39 live-heap-MB 13668 max-ms 6930 p50-ms 12981 p95-ms 13531 p99-ms 10000 samples 1216287912 B/op 17107982 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 11562275030 ns/op 14219 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 864.9 items/s 14.48 live-heap-MB 11547 max-ms 5825 p50-ms 10993 p95-ms 11436 p99-ms 10000 samples 1215471504 B/op 17107232 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 12774909303 ns/op 13798 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 782.8 items/s 14.61 live-heap-MB 12763 max-ms 6499 p50-ms 12131 p95-ms 12637 p99-ms 10000 samples 1216008352 B/op 17106929 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stop-32 1 13701707501 ns/op 14290 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 729.8 items/s 14.69 live-heap-MB 13695 max-ms 6983 p50-ms 13100 p95-ms 13568 p99-ms 10000 samples 1216265976 B/op 17107473 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 13399786393 ns/op 13843 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 746.3 items/s 14.67 live-heap-MB 13391 max-ms 6743 p50-ms 12742 p95-ms 13255 p99-ms 10000 samples 1216002304 B/op 17107088 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 14445709216 ns/op 14095 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 692.2 items/s 14.71 live-heap-MB 14435 max-ms 7248 p50-ms 13688 p95-ms 14285 p99-ms 10000 samples 1216283216 B/op 17107102 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 15488384522 ns/op 14266 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 645.6 items/s 14.72 live-heap-MB 15482 max-ms 7762 p50-ms 14735 p95-ms 15341 p99-ms 10000 samples 1216213464 B/op 17106812 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 17065329733 ns/op 14433 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 586.0 items/s 14.64 live-heap-MB 17042 max-ms 8907 p50-ms 16219 p95-ms 16884 p99-ms 10000 samples 1216254264 B/op 17107434 allocs/op
BenchmarkResourceRelease/postgres/n=10000/stale-32 1 17249190489 ns/op 14335 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 579.7 items/s 14.69 live-heap-MB 17210 max-ms 8841 p50-ms 16356 p95-ms 17032 p99-ms 10000 samples 1216316040 B/op 17107312 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 21339136399 ns/op 15577 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 468.6 items/s 14.76 live-heap-MB 21275 max-ms 10688 p50-ms 20206 p95-ms 21057 p99-ms 10000 samples 1215673376 B/op 17107334 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 22864784750 ns/op 15305 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 437.4 items/s 14.75 live-heap-MB 22847 max-ms 11473 p50-ms 21720 p95-ms 22623 p99-ms 10000 samples 1215972160 B/op 17107984 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 22394420814 ns/op 14675 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 446.5 items/s 14.86 live-heap-MB 22386 max-ms 11116 p50-ms 21261 p95-ms 22162 p99-ms 10000 samples 1216007240 B/op 17107683 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 23364413386 ns/op 14272 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 428.0 items/s 14.88 live-heap-MB 23307 max-ms 12043 p50-ms 22243 p95-ms 23097 p99-ms 10000 samples 1216385336 B/op 17108576 allocs/op
BenchmarkResourceRelease/postgres/n=10000/analyzed-32 1 22049289840 ns/op 13128 cpu-ms/op 0 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 10000 fake-stop/op 453.5 items/s 14.78 live-heap-MB 22037 max-ms 11237 p50-ms 20961 p95-ms 21820 p99-ms 10000 samples 1216425400 B/op 17108456 allocs/op
PASS
exit 0

# run before-again-1000-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourcePoll$/^postgres$/^n=1000$/^round$' -benchtime=1x -count=3 -resource.attempts=1000 -resource.without-due-indexes
05:28:28 up 16:50, 0 user, load average: 2.56, 3.32, 3.69
BenchmarkResourcePoll/postgres/n=1000/round-32 1 1356257944 ns/op 898.3 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 737.3 items/s 3.686 live-heap-MB 1356 max-ms 770.9 p50-ms 1305 p95-ms 1345 p99-ms 1000 samples 101802240 B/op 1157596 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 1448051304 ns/op 928.4 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 690.6 items/s 3.866 live-heap-MB 1445 max-ms 776.4 p50-ms 1383 p95-ms 1432 p99-ms 1000 samples 101775168 B/op 1157292 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 1464857193 ns/op 893.3 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 682.7 items/s 3.967 live-heap-MB 1462 max-ms 791.4 p50-ms 1402 p95-ms 1451 p99-ms 1000 samples 101700312 B/op 1156924 allocs/op
PASS
exit 0

# run before-again-sqlite-1
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Poll|Watch)$/^sqlite$/^n=10000$/^(round|exit=all)$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
05:09:42 up 16:31, 0 user, load average: 2.12, 3.08, 3.53
BenchmarkResourcePoll/sqlite/n=10000/round-32 1 118659687302 ns/op 149781 cpu-ms/op 10002 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 0 fake-stop/op 84.27 items/s 12.99 live-heap-MB 118648 max-ms 59272 p50-ms 112458 p95-ms 117375 p99-ms 10000 samples 2015931592 B/op 118265943 allocs/op
BenchmarkResourceWatch/sqlite/n=10000/exit=all-32 1 118935196631 ns/op 152767 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 0 fake-stop/op 84.08 items/s 19.74 live-heap-MB 118929 max-ms 61103 p50-ms 113211 p95-ms 117592 p99-ms 10000 samples 1297689544 B/op 19622916 allocs/op
PASS
exit 0

# run before-again-sqlite-2
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceRelease$/^sqlite$/^n=10000$/^stop$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
05:18:11 up 16:40, 0 user, load average: 4.43, 3.87, 3.69
BenchmarkResourceRelease/sqlite/n=10000/stop-32 1 209317769587 ns/op 255941 cpu-ms/op 0 fake-alive/op 0 fake-find/op 3.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 47.77 items/s 19.39 live-heap-MB 209308 max-ms 130905 p50-ms 203410 p95-ms 208165 p99-ms 10000 samples 1617049504 B/op 48567120 allocs/op
PASS
exit 0

# run after-again-sqlite
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResource(Poll|Watch|Release)$/^sqlite$/^n=10000$/^(round|exit=all|stop)$' -benchtime=1x -resource.attempts=10000
05:00:37 up 16:22, 0 user, load average: 3.42, 3.38, 3.65
BenchmarkResourceRelease/sqlite/n=10000/stop-32 1 96598300454 ns/op 54001 cpu-ms/op 0 fake-alive/op 0 fake-find/op 2.000 fake-list/op 0 fake-start/op 10000 fake-stop/op 103.5 items/s 21.17 live-heap-MB 96594 max-ms 49256 p50-ms 92168 p95-ms 95668 p99-ms 10000 samples 1973826488 B/op 23742466 allocs/op
BenchmarkResourcePoll/sqlite/n=10000/round-32 1 86767691701 ns/op 42888 cpu-ms/op 10037 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 115.3 items/s 19.35 live-heap-MB 86761 max-ms 43219 p50-ms 82541 p95-ms 85940 p99-ms 10000 samples 1121165096 B/op 17105226 allocs/op
BenchmarkResourceWatch/sqlite/n=10000/exit=all-32 1 89399184019 ns/op 46559 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 1.000 fake-list/op 0 fake-start/op 0 fake-stop/op 111.9 items/s 26.21 live-heap-MB 89388 max-ms 45135 p50-ms 84767 p95-ms 88349 p99-ms 10000 samples 1854331600 B/op 20006400 allocs/op
PASS
exit 0

# run old-wait-postgres
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourcePoll$/^postgres$/^n=(1000|10000)$/^round$' -benchtime=1x -count=3 -resource.attempts=10000
05:28:37 up 16:50, 0 user, load average: 2.32, 3.25, 3.66
OLD WAIT OVER: not yet probed by the takeover: 0
BenchmarkResourcePoll/postgres/n=1000/round-32 1 862907358 ns/op 916.9 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1159 items/s 3.911 live-heap-MB 862.7 max-ms 458.8 p50-ms 820.7 p95-ms 852.8 p99-ms 1000 samples 101668088 B/op 1155783 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 OLD WAIT OVER: not yet probed by the takeover: 0
1 819957934 ns/op 878.6 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1220 items/s 4.035 live-heap-MB 817.9 max-ms 416.4 p50-ms 776.3 p95-ms 807.6 p99-ms 1000 samples 101561048 B/op 1154770 allocs/op
BenchmarkResourcePoll/postgres/n=1000/round-32 OLD WAIT OVER: not yet probed by the takeover: 0
1 803613169 ns/op 842.2 cpu-ms/op 1000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1244 items/s 4.149 live-heap-MB 801.2 max-ms 408.1 p50-ms 758.8 p95-ms 790.5 p99-ms 1000 samples 101508632 B/op 1154663 allocs/op
OLD WAIT OVER: not yet probed by the takeover: 10000
BenchmarkResourcePoll/postgres/n=10000/round-32 1 8462797891 ns/op 8179 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1182 items/s 15.07 live-heap-MB 8454 max-ms 4273 p50-ms 8012 p95-ms 8347 p99-ms 10000 samples 1011936776 B/op 11550466 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 OLD WAIT OVER: not yet probed by the takeover: 10000
1 8427505279 ns/op 8219 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1187 items/s 15.03 live-heap-MB 8418 max-ms 4263 p50-ms 7975 p95-ms 8307 p99-ms 10000 samples 1011683928 B/op 11548466 allocs/op
BenchmarkResourcePoll/postgres/n=10000/round-32 OLD WAIT OVER: not yet probed by the takeover: 10000
1 8408903765 ns/op 8218 cpu-ms/op 10000 fake-alive/op 0 fake-find/op 0 fake-list/op 0 fake-start/op 0 fake-stop/op 1189 items/s 15.17 live-heap-MB 8389 max-ms 4250 p50-ms 7946 p95-ms 8272 p99-ms 10000 samples 1011822440 B/op 11548687 allocs/op
PASS
exit 0

# run after-again-rounds-cut-postgres
$ go test . -run '^$' -bench='^BenchmarkResourcePoll$/^postgres$/^n=(1000|10000)$/^round$' -benchtime=1x -count=6 -resource.attempts=10000 | cut -c1-160
BenchmarkResourcePoll/postgres/n=1000/round-32 1 807191757 ns/op 869.7 cpu-ms/op 1000 fake-alive/op 0 fake-find/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 802538702 ns/op 844.7 cpu-ms/op 1000 fake-alive/op 0 fake-find/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 932817047 ns/op 987.9 cpu-ms/op 1000 fake-alive/op 0 fake-find/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 805189550 ns/op 840.0 cpu-ms/op 1000 fake-alive/op 0 fake-find/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 802824256 ns/op 863.8 cpu-ms/op 1000 fake-alive/op 0 fake-find/op
BenchmarkResourcePoll/postgres/n=1000/round-32 1 801528752 ns/op 852.4 cpu-ms/op 1000 fake-alive/op 0 fake-find/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 8555797988 ns/op 8352 cpu-ms/op 10000 fake-alive/op 0 fake-find/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 8642559152 ns/op 8425 cpu-ms/op 10000 fake-alive/op 0 fake-find/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 9255279677 ns/op 9247 cpu-ms/op 10000 fake-alive/op 0 fake-find/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 11287313377 ns/op 12215 cpu-ms/op 10000 fake-alive/op 0 fake-find/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 9608994618 ns/op 9639 cpu-ms/op 10000 fake-alive/op 0 fake-find/op
BenchmarkResourcePoll/postgres/n=10000/round-32 1 9659777808 ns/op 9862 cpu-ms/op 10000 fake-alive/op 0 fake-find/op
PASS

# run before-uncertain-sqlite
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceAdopt$/^sqlite$/^n=10000$/^uncertain$' -benchtime=1x -resource.attempts=10000 -resource.without-due-indexes
05:46:31 up 17:08, 0 user, load average: 1.65, 1.95, 2.47
BenchmarkResourceAdopt/sqlite/n=10000/uncertain-32 1 107315533556 ns/op 137519 cpu-ms/op 10003 fake-alive/op 10000 fake-find/op 2.000 fake-list/op 0 fake-start/op 0 fake-stop/op 93.18 items/s 13.10 live-heap-MB 107313 max-ms 52228 p50-ms 101377 p95-ms 106122 p99-ms 10000 samples 2164532048 B/op 119352570 allocs/op
PASS
exit 0

# run after-uncertain-sqlite
$ go test . -run '^$' -benchmem -timeout=1h -bench='^BenchmarkResourceAdopt$/^sqlite$/^n=10000$/^uncertain$' -benchtime=1x -resource.attempts=10000
05:48:20 up 17:10, 0 user, load average: 2.55, 2.20, 2.51
BenchmarkResourceAdopt/sqlite/n=10000/uncertain-32 1 90097964911 ns/op 44583 cpu-ms/op 10179 fake-alive/op 10000 fake-find/op 2.000 fake-list/op 0 fake-start/op 0 fake-stop/op 111.0 items/s 12.96 live-heap-MB 90099 max-ms 45780 p50-ms 85727 p95-ms 89257 p99-ms 10000 samples 1232479032 B/op 18374510 allocs/op
PASS
exit 0
```
