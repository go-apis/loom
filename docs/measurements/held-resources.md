# Held resources: runtime overhead and recovery — 2026-12-24

What Loom itself costs a service that holds resources
([spec §11](../../specs/loom-held-resources.md)), measured with
`BenchmarkResource*` in [`resource_bench_test.go`](../../resource_bench_test.go).

**This is a simulation of the backend, on real stores.** PostgreSQL and SQLite,
the SQL, claims, runner, watcher and sweep are the shipped ones. The driver is
a fake that answers from memory at once, and its calls are labelled `fake-*`.
No process or pod was started. Nothing here says how long a real instance takes
to launch, answer or stop, or how fast a job runs.

## Findings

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
| Code | `92ac7c8` plus the benchmark file. `-resource.explain` and `-resource.trial-indexes` were added after the first six runs, whose cases they do not change |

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
| `Release` | All to be released at once, until the last is; `egress` before `pod` is checked |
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
| `-resource.trial-indexes` | off | adds the proposed indexes to the throwaway store |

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
  printf "| %s | %s | %s | %.3f | %s | %s | %s | %s | %s | %s | %.0f | %s | %s | %s |\n", run, name, $2, v["ns/op"] / 1e6,
    num("p50-ms"), num("p95-ms"), num("p99-ms"), num("max-ms"), num("samples"), v["allocs/op"], v["B/op"] / 1000, v["cpu-ms/op"], v["live-heap-MB"], calls ? calls : "none"
}
```

## Why 10,000 attempts take so long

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
go test . -run '^$' -bench '^BenchmarkResourcePoll$/^postgres$/^n=10000$/^look=fresh$' -benchtime=1x -resource.attempts=10000 -resource.explain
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

With both (`-resource.trial-indexes`, run `trial` below) each lane reads its rows
in order and stops at the eighth:

| n=10,000, PostgreSQL | As shipped | With trial indexes |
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

Run names refer to the raw output. `trial` is **not** the shipped schema.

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

## Raw output

Whitespace is squeezed and Go's four header lines are left out. `sqlite-10000`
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
```
