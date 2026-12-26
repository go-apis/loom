# Deadlocks of Migrate beside a busy service

`TestMigrateBesideABusyService` (`internal/e2e/migrate_busy_test.go`) calls `Migrate` 60 times while another client
dispatches from 8 goroutines and runs its projections, processes and timers. All is migrated already, as in most
deploys. The same test was built with the code before the change (commit `0f7cc9a`) and after it, and the two
took turns, five runs each, on 2026-12-26.

| Run | Migrate failed, before | after | Dispatches in a deadlock, before | after | Longest dispatch, before | after |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 17 of 60 | 0 of 60 | 306 of 1,323 | 0 of 1,507 | 1,021 ms | 103 ms |
| 2 | 6 of 60 | 0 of 60 | 380 of 1,611 | 0 of 1,524 | 27 ms | 39 ms |
| 3 | 6 of 60 | 0 of 60 | 378 of 1,619 | 0 of 1,510 | 28 ms | 34 ms |
| 4 | 11 of 60 | 0 of 60 | 345 of 1,474 | 0 of 1,500 | 1,024 ms | 26 ms |
| 5 | 11 of 60 | 0 of 60 | 343 of 1,479 | 0 of 1,524 | 24 ms | 32 ms |
| All | **51 of 300** | **0 of 300** | **1,752 of 7,506 (23%)** | **0 of 7,565** | | |

The 60 calls took 1.9 to 5.4 s before and 1.8 to 3.0 s after. The machine was busy with other work (load 14 to 33 on 32
processors), so the times say little. PostgreSQL 18.6 on the same host, over a Unix socket.

## Why

A dispatch reads `loom_events`, waits its turn for the service's log lock, and then writes `loom_events`. `Migrate`
applied its whole schema in one transaction. There `CREATE INDEX IF NOT EXISTS` took a lock on the table that stops
writes, and `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` then an exclusive one, both also if there was nothing to add. So `Migrate` waited for every
dispatch that had read the table, and those waited for `Migrate` to write it.

## What changed

- **Each statement of the core schema is a transaction of its own**, which locks one table. All are additive and say `IF NOT
  EXISTS`, so the next `Migrate` completes what a stopped one leaves.
- **A column or index that exists is left out**, so a `Migrate` with nothing to add locks no core table.
- The triggers of reused entities (`Config.Cache.Entities`) have a transaction for each entity, and it takes its strongest lock first.
- `Migrate` tries a step that still ends in a deadlock again. A dispatch is not tried again.

The retry is tested apart from this, with deadlocks forced by the order of locks (`internal/e2e/migrate_deadlock_test.go`).

To repeat it:

```sh
go test ./internal/e2e -run '^TestMigrateBesideABusyService$' -count=1 -v | grep 'calls of'
```
