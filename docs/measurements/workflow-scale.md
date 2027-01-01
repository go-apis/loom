# Workflow scale

What a plan of 300 children costs, and the workflow baseline for 5, 20 and 100
children, duplicate deliveries, a backlog of 10,000 loops and status reads. How to run
these is in [the guide](../notes/workflow-recovery.md#workflow-scale-baseline).

**The 1 s target is met on PostgreSQL.** In a 300-child plan, p95 from a child's last
dependency finishing to its start, when a slot is free, was 0.39, 0.44 and 0.36 s in
three runs. This does not include the wait for a slot, which reached 3.6 s.

## A plan of 300 children

`BenchmarkWorkflowT03RiggerPlan` has the shape of a Rigger plan
for a whole tenant: 6 groups of 50 children in chains of 5 to 10, some of which also
depend on the group before. `MaxConcurrent` is 4 and `MaxAttempts` 3. 30 children fail
once and pass on retry, so there are 330 attempts. An attempt works for 20 to 400 ms, and
a retry is due 1 s after its failure.

The client is a started one, so the times include the wait for the loop runner's next
poll (every 250 ms). They are the store's own times of the finish and of the start, as the
operation history records them. The process that would do the work sees the start a little
later, once the turn has committed. The final counts are checked before any time is reported.

| | PostgreSQL | SQLite |
| --- | --- | --- |
| Slot free: dependency finished to child started, p50 | 169 / 161 / 169 ms | 163 / 144 / 149 ms |
| p95 | **392 / 438 / 359 ms** | 352 / 244 / 246 ms |
| p99 | 482 / 480 / 408 ms | 455 / 401 / 458 ms |
| Children in this group | 244 / 248 / 247 | 245 / 245 / 245 |
| Wait for a slot, p50 | 2.44 / 2.35 / 1.90 s | 2.25 / 2.10 / 2.17 s |
| p95 | 3.56 / 3.64 / 3.35 s | 3.48 / 3.12 / 3.45 s |
| p99 | 3.60 / 3.64 / 3.35 s | 3.48 / 3.12 / 3.45 s |
| Children in this group | 20 / 16 / 17 | 19 / 19 / 19 |
| Whole plan | 35.2 / 33.7 / 34.2 s | 34.7 / 30.7 / 32.3 s |
| Revisions of the run | 445 / 443 / 445 | 444 / 444 / 450 |
| Rows written per revision | 4.058 / 4.090 / 4.054 | 4.068 / 4.041 / 4.036 |

- **A slot was free** if the first turn that started anything after the child's last
  dependency finished started that child. Otherwise that turn gave every free slot to
  other children, and the child is under **wait for a slot**, with all of its time from
  the dependency's finish to its own start. Slots go to ready children in plan order.
- Both count first attempts of the 264 children with dependencies. The 36 heads of chains
  and the retries are in neither. With 16 to 20 children that waited, p95 and p99 of that
  wait are its one or two longest samples.
- The wait for a slot depends on how long the children work, so a plan with slow steps
  waits longer. Loom's own part of it is the same as with a free slot: the wait for the
  next poll and the turn.

### Rows written

A transition is one revision of the run: a finish, a turn that starts children, or the
join. By table, in the first of the three runs on PostgreSQL:

| Table | Rows written | Per transition |
| --- | --- | --- |
| `loom_loop_due` | 582 | 1.308 |
| `loom_operation_runs` | 445 | 1.000 |
| `loom_operation_history` | 445 | 1.000 |
| `loom_events` | 331 | 0.744 |
| `loom_event_floors` | 2 | 0.004 |
| `loom_operation_plans` | 1 | 0.002 |

These are rows inserted, updated and deleted in these six tables. The runner's own
records, such as its heartbeat, are not counted.

### What a finished plan leaves

One plan, after its loop has ended. No other table grew. The first run on each store:

| Table | Rows | PostgreSQL, row bytes | On disk | Compacted | SQLite, row bytes | On disk |
| --- | --- | --- | --- | --- | --- | --- |
| `loom_events` | 331 | 131,516 | 286,720 | 221,184 | 119,185 | 159,744 |
| `loom_operation_history` | 445 / 444 | 120,047 | 262,144 | 188,416 | 152,256 | 196,608 |
| `loom_operation_plans` | 1 | 3,113 | 32,768 | 32,768 | 33,269 | 32,768 |
| `loom_operation_runs` | 1 | 1,659 | 442,368 | 16,384 | 41,262 | 40,960 |
| `loom_event_floors` | 2 | 86 | 16,384 | 16,384 | 76 | 0 |
| `loom_loop_due` | 0 | 0 | 65,536 | 0 | 0 | 0 |
| **Total** | **780 / 779** | **256,421** | **1,105,920** | **475,136** | **346,048** | **430,080** |

- The other runs left 778 and 780 rows on PostgreSQL and 779 and 785 on SQLite. The number
  differs because finishes that arrive together share a turn.
- Row bytes are the stored column values on PostgreSQL, after its compression, and the
  record payloads on SQLite. On disk counts whole pages, with indexes and TOAST, above
  those of an empty store. Compacted is after `VACUUM FULL`. SQLite is the same after
  `VACUUM`.
- **Each revision rewrites the whole run**, one row of about 41 kB of JSON for 300 children.
  PostgreSQL keeps the old versions until a vacuum, which is why that one row took
  237,568 to 442,368 bytes on disk. That space is used again and does not add up from plan
  to plan.
- The events here are the test's own: one for each start and one for the join. A product's
  commands record what they choose, so its `loom_events` will differ.

### Where it was measured

On 2026-12-26, on commit `9279c00` with the tests that came with this page and no change to
the runtime. Go 1.26.11 on an Intel i9-14900HX (32 threads, Linux under WSL2), with
PostgreSQL 18.6 on the same host and disk, in its default configuration apart from
its connection settings (so `fsync` was on). **The machine was busy**: other work kept the load
between 25 and 50. [The whole output](workflow-scale/rigger-plan.txt).

```sh
go test . -run '^$' -bench '^BenchmarkWorkflowT03RiggerPlan$/^postgres$' -benchtime=1x -count=3 -timeout=9m -v
LOOM_TEST_STORE=sqlite go test . -run '^$' -bench '^BenchmarkWorkflowT03RiggerPlan$/^sqlite$' -benchtime=1x -count=3 -timeout=9m -v
```

### The same plan across restarts

`TestWorkflowT03RiggerPlan` replaces the process twice while children run, on a clock that
the test moves. The first is a **clean close and reopen** between two turns, with four children
running. The second is a **simulated kill**, not a `SIGKILL`: the client loses its store in the
middle of a turn, after it chose what to start and before it committed, and leaves its
lease behind. The next process waits for that lease to run out. Both run in the test's own
process. The test sets no limit on real time.

## The baseline

21 cases, three samples each. They poll the runtime directly, so they leave out the
runner's poll interval. What each case does, and what counts as a transition, is in
[the guide](../notes/workflow-recovery.md#workflow-scale-baseline). A run is one
iteration of the benchmark: with few runs, the percentiles are of few wakes, and
with one they are all the same wake. A restart drain has 9,950 wakes in each run.

**Where it was measured:** on 2026-12-24, on commit `644a889` of the branch for T03, which
adds only tests and docs to `b64d9ba`. The runtime has changed since. Each
case was run once more on the current code, to see that it still completes, but these
numbers are all from that log. Go 1.26.11 on the same machine, with a disposable PostgreSQL server
whose version and settings the log does not say.
[The whole log](workflow-scale/t03-bench.txt) ends in `PASS` after 2,057 s.

```sh
go test ./... -run '^$' -bench '^BenchmarkWorkflowT03' -benchmem -count=3
```

**One outlier is unexplained.** In the third sample of the restart drain with two workers on
PostgreSQL, the oldest loop was already 33.0 s overdue when the timed drain began, against
8.7 and 9.5 s in the other two. The excess built up before the timing, and it is in that
sample's wake times too. The log does not show the cause.

### PostgreSQL

| Case | Runs | Wake p50 | Wake p95 | Wake p99 | Oldest due | Writes per transition | Allocations per run |
| --- | --- | --- | --- | --- | --- | --- | --- |
| SingleTurn | 67 / 60 / 67 | 8.36 / 9.11 / 8.56 ms | 9.66 / 10.2 / 9.79 ms | 17.6 / 12.8 / 14.7 ms | 4.86 / 8.32 / 7.07 ms | 3.000 | 496 |
| DuplicateBurst | 1 / 1 / 1 | 3,803 / 3,675 / 3,473 ms | 3,803 / 3,675 / 3,473 ms | 3,803 / 3,675 / 3,473 ms | 3,797 / 3,669 / 3,468 ms | 5.000 | 104,567 / 104,551 / 104,573 |
| Grouped, 5 | 12 / 10 / 12 | 43.7 / 48.3 / 45.7 ms | 52.1 / 59.0 / 55.1 ms | 52.1 / 59.0 / 55.1 ms | 48.1 / 52.4 / 49.2 ms | 4.429 | 3,712 / 3,713 / 3,718 |
| Grouped, 20 | 4 / 3 / 4 | 185 / 227 / 204 ms | 196 / 239 / 229 ms | 196 / 239 / 229 ms | 192 / 230 / 225 ms | 4.136 | 14,243 / 14,249 / 14,154 |
| Grouped, 100 | 1 / 1 / 1 | 971 / 954 / 984 ms | 971 / 954 / 984 ms | 971 / 954 / 984 ms | 966 / 951 / 979 ms | 4.029 | 169,073 / 169,062 / 169,059 |
| RestartDrain, workers: 1 | 1 / 1 / 1 | 48.1 / 48.9 / 64.8 s | 82.1 / 82.9 / 97.3 s | 85.3 / 86.0 / 100 s | 8.73 / 9.44 / 9.60 s | 2.000 | 2,595,987 / 2,595,769 / 2,595,656 |
| RestartDrain, workers: 2 | 1 / 1 / 1 | 31.0 / 40.0 / 66.0 s | 51.2 / 61.8 / 88.8 s | 52.5 / 62.8 / 90.5 s | 8.73 / 9.52 / 33.0 s | 2.073 / 2.000 / 2.007 | 2,596,368 / 2,595,974 / 2,598,643 |

Compared with `SingleTurn` on PostgreSQL, by the median of the three samples:

| Case | Transitions/s | Rate | Wake p95 | Oldest due | Writes per transition | Allocations per transition |
| --- | --- | --- | --- | --- | --- | --- |
| SingleTurn | 59.4 / 56.3 / 59.2 | ×1.00 | ×1.00 | ×1.00 | ×1.00 | 496 (×1.00) |
| DuplicateBurst | 0.26 / 0.27 / 0.29 | ×0.0046 | ×375 | ×519 | ×1.67 | 104,567 (×210.82) |
| Grouped, 5 | 73.6 / 69.0 / 72.7 | ×1.23 | ×5.62 | ×6.95 | ×1.48 | 530 (×1.07) |
| Grouped, 20 | 78.9 / 64.6 / 67.8 | ×1.14 | ×23.4 | ×31.8 | ×1.38 | 647 (×1.31) |
| Grouped, 100 | 78.0 / 81.0 / 78.0 | ×1.32 | ×99.1 | ×137 | ×1.34 | 1,657 (×3.34) |
| RestartDrain, workers: 1 | 123 / 124 / 104 | ×2.07 | ×8,470 | ×1,335 | ×0.67 | 261 (×0.53) |
| RestartDrain, workers: 2 | 218 / 175 / 167 | ×2.96 | ×6,306 | ×1,347 | ×0.67 | 261 (×0.53) |

### SQLite

| Case | Runs | Wake p50 | Wake p95 | Wake p99 | Oldest due | Writes per transition | Allocations per run |
| --- | --- | --- | --- | --- | --- | --- | --- |
| SingleTurn | 86 / 93 / 88 | 9.41 / 8.92 / 8.97 ms | 13.5 / 10.2 / 11.9 ms | 25.6 / 13.0 / 17.1 ms | 10.7 / 8.39 / 9.23 ms | 3.000 | 755 / 753 / 753 |
| DuplicateBurst | 8 / 9 / 10 | 124 / 118 / 110 ms | 158 / 122 / 138 ms | 158 / 122 / 138 ms | 153 / 116 / 129 ms | 5.000 | 150,818 / 150,786 / 150,787 |
| Grouped, 5 | 26 / 24 / 22 | 28.3 / 27.1 / 26.9 ms | 41.4 / 48.7 / 35.3 ms | 42.7 / 59.3 / 49.2 ms | 35.4 / 42.8 / 43.4 ms | 4.429 | 4,731 / 4,732 / 4,729 |
| Grouped, 20 | 8 / 9 / 9 | 107 / 104 / 102 ms | 142 / 123 / 145 ms | 142 / 123 / 145 ms | 137 / 118 / 141 ms | 4.136 | 16,483 / 16,503 / 16,487 |
| Grouped, 100 | 2 / 2 / 2 | 526 / 616 / 729 ms | 687 / 723 / 756 ms | 687 / 723 / 756 ms | 683 / 719 / 751 ms | 4.029 | 190,264 / 190,250 / 190,206 |
| RestartDrain, workers: 1 | 1 / 1 / 1 | 52.7 / 56.9 / 55.6 s | 137 / 120 / 108 s | 141 / 124 / 112 s | 1.71 / 1.74 / 2.16 s | 2.064 / 2.083 / 2.051 | 4,398,601 / 4,396,329 / 4,382,174 |

Compared with `SingleTurn` on SQLite, by the median of the three samples:

| Case | Transitions/s | Rate | Wake p95 | Oldest due | Writes per transition | Allocations per transition |
| --- | --- | --- | --- | --- | --- | --- |
| SingleTurn | 64.5 / 75.0 / 70.1 | ×1.00 | ×1.00 | ×1.00 | ×1.00 | 753 (×1.00) |
| DuplicateBurst | 7.53 / 8.42 / 8.27 | ×0.12 | ×11.6 | ×13.9 | ×1.67 | 150,787 (×200.25) |
| Grouped, 5 | 146 / 144 / 148 | ×2.08 | ×3.49 | ×4.63 | ×1.48 | 676 (×0.90) |
| Grouped, 20 | 166 / 176 / 172 | ×2.45 | ×12.0 | ×14.8 | ×1.38 | 749 (×1.00) |
| Grouped, 100 | 151 / 137 / 125 | ×1.96 | ×61.0 | ×77.9 | ×1.34 | 1,865 (×2.48) |
| RestartDrain, workers: 1 | 67.6 / 73.8 / 86.1 | ×1.05 | ×10,107 | ×188 | ×0.69 | 442 (×0.59) |

### Status reads

| Case | Runs | PostgreSQL, reads/s | SQLite, reads/s | PostgreSQL, allocations | SQLite, allocations | Oldest due, PostgreSQL | Oldest due, SQLite |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 active | 57 / 61 / 57; 61 / 68 / 75 | 53.1 / 46.6 / 47.0 | 56.9 / 57.0 / 58.8 | 71 | 152 | 7.72 / 9.51 / 7.45 s | 2.30 / 2.41 / 2.47 s |
| Grouped, 5 | 552 / 730 / 855; 9084 / 7581 / 6496 | 474 / 609 / 634 | 6,073 / 6,191 / 6,049 | 355 | 410 | not measured | not measured |
| Grouped, 20 | 712 / 525 / 513; 2326 / 3067 / 2962 | 442 / 458 / 382 | 2,106 / 2,431 / 2,214 | 868 | 968 | not measured | not measured |
| Grouped, 100 | 301 / 375 / 367; 870 / 762 / 687 | 244 / 315 / 323 | 752 / 688 / 648 | 3,520 | 3,861 | not measured | not measured |

A status read settles nothing, so it has no wake, no writes and no comparison with
`SingleTurn`. The runs are those of PostgreSQL, then of SQLite.

What the comparison shows:

- Writes per transition fall from 4.4 to 4.0 as a group grows, against 3 for a single turn.
  A drained loop costs 2, since nothing wakes it.
- 1,000 copies of a delivery make one turn. The wake time of that case is the time to
  submit the copies.
- Two PostgreSQL workers drained the backlog 1.4 times as fast as one, by the median.
