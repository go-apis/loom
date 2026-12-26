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

## The smallest pool

A client needs the connections it keeps for good, one for each timer that fires at
once, and one more ([the count](../cloud-run.md#postgres-connections)).
`TestTimerConcurrencyIsBounded` shows that this is enough and not too much, with
functions that each keep a transaction open on the pool and then call `Dispatch`:

| Timers at once | Kept | `MaxConns` | Outcome |
| --- | --- | --- | --- |
| 1 | 2 | 3 | refused by `Start` |
| 1 | 2 | 4 | all finish, and the lease and the listener have their connections |
| 4 | 2 | 6 | refused by `Start` |
| 4 | 2 | 7 | all finish, and the lease and the listener have their connections |
| 3 | 0 | 3 | without the one more: each waits for the others until its own deadline |
