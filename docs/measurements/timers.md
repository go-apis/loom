# Timers side by side

What `Config.TimerConcurrency` changes in throughput and in connections, before
(commit `42b7bfc`, one timer after the other) and after.

`BenchmarkTimers` starts a client on 500 due commands, each to an aggregate instance
of its own, with a pool of 10 connections and nothing else to do. So 5 fire at a
time by default. "5 ms" is a command that waits that long before its transaction,
as one does that calls another service.

| Store | Each timer waits | Before, timers/s | After, timers/s | Connections in use at most, before | after |
| --- | --- | --- | --- | --- | --- |
| PostgreSQL | 0 | 1,422 | 2,719 | 6 | 10 |
| PostgreSQL | 5 ms | 150 | 729 | 6 | 10 |
| SQLite | 0 | 96 | 106 | 4 | 5 |
| SQLite | 5 ms | 64 | 63 | 4 | 5 |

- Repeated runs on PostgreSQL gave 1,311 to 1,544 before and 2,719 to 3,296 after, and
  150 to 154 before and 729 to 749 after with the wait.
- The connections are those of the whole client: the listener, the projections'
  and loops' polls and the notifier are among them. Timers account for the
  difference: one before, and up to five and one that looks for due rows after.
- Commands take turns on SQLite, which has one writer, so their throughput stays the
  same. Functions and `@retry` reactions do run side by side there
  (`TestASlowTimerDoesNotDelayOthers`).
- PostgreSQL ran on the same host. Each claim is now a statement of its own, where one
  claimed up to 50 rows before. A slower network makes that cost more, and it is paid
  by each slot on its own.

Measured on 2026-12-26 with Go 1.26.11 on an Intel i9-14900HX (32 threads, Linux under
WSL2), as the mean of three rounds:

```sh
go test -run '^$' -bench '^BenchmarkTimers$' -benchtime 3x .
```

The locked file that each fire holds on SQLite since then ([ADR 0002](../adr/0002-no-transaction-across-a-dispatch.md))
does not show: in three rounds that took turns, on a busier machine, SQLite without a
wait gave 40, 51 and 30 timers/s before it and 43, 55 and 24 with it.

## Beside processes, against v0.223.0

Since then timers and process steps share the pool ([the count](../cloud-run.md#postgres-connections)).
`BenchmarkTimers` again, on PostgreSQL with a pool of 10: v0.223.0, the commit before the
change (`8beaa9e`) and after it. With processes, 8 of them react to the event of each command
meanwhile. Median of 6 rounds (lowest to highest), in which the builds took turns:

| Each timer waits | Processes | v0.223.0, timers/s | Before, timers/s | After, timers/s | After against v0.223.0 |
| --- | --- | --- | --- | --- | --- |
| 0 | none | 1,644 (1,583 to 1,775) | 3,552 (2,673 to 3,840) | 3,552 (3,016 to 3,721) | 2.2 times |
| 0 | 8 | 1,500 (1,471 to 1,573) | 2,962 (2,662 to 3,121) | 2,842 (2,311 to 2,932) | 1.9 times |
| 5 ms | none | 140 (137 to 145) | 741 (709 to 748) | 745 (724 to 753) | 5.3 times |
| 5 ms | 8 | 145 (144 to 148) | 736 (724 to 755) | 717 (698 to 731) | 4.9 times |

These handlers do not read through the client. `TestTimersAndStepsShareThePool` has handlers
that do, 5 ms after their transaction began: 100 events before 8 processes, 800 due
commands, a schedule, 8 `Client.Every` functions that open a transaction, and 100 `@retry`
reactions, with the default settings. The time until all are done:

| `MaxConns` | v0.223.0 | Before | After |
| --- | --- | --- | --- |
| 4, the least that `Start` accepts | stops for ever | stops for ever | 11.4 s |
| 5 | stops for ever | stops for ever | 7.0 s |
| 6 | stops for ever | stops for ever | 4.3 s |
| 7 | 5.9 s | stops for ever | 3.3 s |
| 10 | 5.9 s | stops for ever | 2.0 s |
| 16 | 5.8 s | stops for ever | 1.3 s |

"Stops for ever" is every connection taken and 0 to 12 of the 1,601 commands done
after 20 s or more. The sizes of one build ran side by side, each on a database of its
own. Measured on 2026-12-27 on the same machine. For v0.223.0 the test files were
copied into its tree, with a stand-in for `Client.Close`, which it lacks:

```sh
go test -run '^$' -bench '^BenchmarkTimers$/^postgres$' -benchtime 1x .
go test -v -count=1 -run '^TestTimersAndStepsShareThePool$' .
```

## With a large backlog, against v0.223.0

`BenchmarkTimerBacklog` has 20,000 or 100,000 commands due when a client with a pool of 10
starts, all to one aggregate instance or each to one of its own, and counts what
fires in the first 5 s. Median (lowest to highest) of 3 rounds in which the builds took turns, and of 8
for the row marked *:

| Store | Due | Instances | v0.223.0, timers/s | Now, timers/s |
| --- | --- | --- | --- | --- |
| PostgreSQL | 20,000 | one | 600 (591 to 601) | 598 (595 to 603) |
| PostgreSQL | 20,000 | 20,000 | 1,644 (1,642 to 1,656) | 3,892 (3,883 to 3,932) |
| PostgreSQL | 100,000 | one * | 606 (600 to 620) | 608 (591 to 620) |
| PostgreSQL | 100,000 | 100,000 | 1,629 (1,617 to 1,667) | 3,801 (3,781 to 3,843) |
| SQLite | 20,000 | one | 104 (103 to 110) | 108 (106 to 109) |
| SQLite | 20,000 | 20,000 | 105 (101 to 119) | 112 (106 to 112) |
| SQLite | 100,000 | one | 102 (100 to 105) | 104 (102 to 105) |
| SQLite | 100,000 | 100,000 | 108 (107 to 114) | 110 (109 to 112) |

- Commands to one instance take turns, so more slots do not help there, and it is as fast
  as v0.223.0. Nor do they on SQLite, which has one writer.
- The commit before the change (`7716f6e`) gave, in one round and in the order of the table, 520, 3,735, 483, 3,723,
  101, 104, 93 and 62. It read the whole backlog before it handled a fire that had
  ended. How much that costs depends on how fast the store reads, so a test counts pages and not time:
  `TestTimerBacklogKeepsFiring` lets a page be read only once enough timers have fired, and that commit
  stops there after one.
- 60 timers and 12 polls read about 15,500 rows of 10,000 due to one instance on PostgreSQL, and 45,000 of
  40,000: each due row once, and as much again for either
  (`TestTimerPollsReadNoBacklogAgain`).

Measured on 2026-12-27 on the same machine, both stores side by side. The test server runs with `fsync` off. For
v0.223.0 the test files were copied into its tree, as above.

```sh
go test -run '^$' -bench '^BenchmarkTimerBacklog$' -benchtime 1x .
```

### With the order checked by each claim

Since 2026-12-28 the statement that claims a timer also checks that nothing goes before it for
its instance ([ADR 0002](../adr/0002-no-transaction-across-a-dispatch.md)). `BenchmarkTimerBacklog`
against the commit before (`c47e15f`), which is "Now" in the table above. Both builds ran at the same
moment, each on a database of its own, so only their ratio counts. Median (lowest to highest) of 5
rounds, and of 9 for many instances in memory:

| Store | Due | Instances | After, against before |
| --- | --- | --- | --- |
| PostgreSQL | 20,000 | one | 0.94 (0.93 to 0.95) |
| PostgreSQL | 20,000 | 20,000 | 0.99 (0.99 to 1.00) |
| PostgreSQL | 100,000 | one | 0.94 (0.94 to 0.95) |
| PostgreSQL | 100,000 | 100,000 | 0.99 (0.99 to 0.99) |
| SQLite, on a disk | 20,000 | one | 1.00 (1.00 to 1.00) |
| SQLite, on a disk | 20,000 | 20,000 | 1.00 (1.00 to 1.01) |
| SQLite, in memory | 20,000 | one | 1.01 (1.01 to 1.01) |
| SQLite, in memory | 20,000 | 20,000 | 0.97 (0.95 to 0.97) |

- Timers to one instance on PostgreSQL are about 6% slower, 0.1 ms each, and so 6% slower than
  in v0.223.0. The statement that deletes the row that has fired and claims the next one is the cause: it takes 0.32 to
  0.34 ms where it took 0.26, and the other statements of a fire take what they did. It now looks in the index
  `loom_timers_lane` for what goes first, and takes an advisory lock before that, in a statement of its own, since the look
  has to see what was committed until then. It takes no round trip more, so with a network in between, which each fire crosses
  six times, the share is smaller. The server here was on the same host, with its data in memory.
- That look also passes the entries of the instance's timers that have fired since the last vacuum of
  `loom_timers`, as PostgreSQL keeps them until then. For each 1,000 of those a claim takes 0.007 ms
  longer, or 0.01 ms with keys as long as the default ones: 0.14 ms after the first 1,000, 0.26 to 0.35 ms
  after 20,000, and 0.15 ms again after a `VACUUM`. By default autovacuum comes once a fifth of the table
  has changed, and looks every minute. Timers to many instances do not pass each other's entries.
- However many are due, a claim reads that index alone, whatever the planner knows of the table
  (`TestAClaimReadsItsLaneAlone`).
- On PostgreSQL the entries of `loom_timers_lane` and `loom_timers_order` have hashes instead of whole namespaces and keys since
  2026-12-29, so that names of any length fit. A claim takes as long as before for one instance (0.157 ms, the median of 2,800, in 4 rounds
  in turn), and 0.158 ms instead of 0.146 with an instance for each timer. `BenchmarkTimerBacklog` with 20,000 due gave 0.98 to 1.00 of the
  timers/s before for one instance and 0.99 for many, in 4 rounds in which both builds ran at the same moment. Pages are read from the
  index as before (`TestAPageIsReadInTheDueOrder`).
- A sweep of more than a page counts once, at its end, how many rows are due. With 100,000 that took 9 ms on PostgreSQL and 4 ms on
  SQLite, beside about 200 pages that it has read. The benchmark gave 0.99 to 1.00 of the timers/s without it, in 3 rounds.
- SQLite compiles a statement each time it is run, and the longer claim took 0.06 ms more for that. So the claim and the
  delete after a fire stay compiled (`withSQLiteKept`). Before that, many instances in memory were about 35% slower.
  They are 3% slower now. Each update of a row also has `loom_timers_lane` to keep, which takes 0.01 to 0.02 ms.
- Since 2026-12-29 the claim and that index ask on SQLite whether it can parse a command before they do. With 20,000 due on a disk, `BenchmarkTimerBacklog`
  gave 0.98 to 1.02 of the timers/s without it, for one instance and for many, in 3 rounds in which both builds ran at the same moment. In memory
  that costs about 0.05 ms for each timer: `BenchmarkTimers` gave 2,418 timers/s instead of 2,747, the mean of 12 rounds in turn. PostgreSQL has no such check, and gave the same.
- The bound on the pages that a timer which could start waits for is in `timer_backlog.go`, and
  `TestTimersPastTheFirstPageFire` holds it to that, on pages of 50 rows instead of 500, with 1, 2 and 4 slots, with a poll after each page and with commands
  that run for longer than all of them. It also has another instance fire a timer between each read and the claim that follows, with 40 and 101 due.
  A runner that loses all of its claims that way reads about 3 pages for each on PostgreSQL and 7 on SQLite, and every timer fires once.

## The smallest pool

A client without processes needs the connections it keeps for good, one for each timer that
fires at once, and one more ([the count](../cloud-run.md#postgres-connections)). For timers beside
process steps see `TestStartRefusesAPoolThatStepsAndTimersCanFill`.
`TestTimerConcurrencyIsBounded` shows that this is enough and not too much, with
functions that each keep a transaction open on the pool and then call `Dispatch`:

| Timers at once | Kept | `MaxConns` | Outcome |
| --- | --- | --- | --- |
| 1 | 2 | 3 | refused by `Start` |
| 1 | 2 | 4 | all finish, and the lease and the listener have their connections |
| 4 | 2 | 6 | refused by `Start` |
| 4 | 2 | 7 | all finish, and the lease and the listener have their connections |
| 3 | 0 | 3 | without the one more: each waits for the others until its own deadline |
