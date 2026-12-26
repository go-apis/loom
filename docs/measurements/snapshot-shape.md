# Folding a stream again after its state's shape changed

What a load costs from a snapshot of the last event, and from the events, as each
load does until the next due snapshot once the state has another shape or the
snapshot is from before shapes were saved ([why](../notes/snapshot-shape.md)).

| Store | Events | From the snapshot | From the events | Allocated from the events |
| --- | --- | --- | --- | --- |
| PostgreSQL | 100 | 0.23 to 0.42 ms | 1.3 to 1.6 ms | 0.08 MB |
| PostgreSQL | 1,000 | 0.54 to 0.60 ms | 10.4 to 10.9 ms | 0.73 MB |
| PostgreSQL | 10,000 | 0.52 to 0.54 ms | 86 to 92 ms | 8.7 MB |
| PostgreSQL | 100,000 | 0.35 to 0.51 ms | 502 to 513 ms | 92 MB |
| SQLite | 100 | 0.23 to 0.25 ms | 1.0 to 1.2 ms | 0.09 MB |
| SQLite | 1,000 | 0.23 to 0.28 ms | 7.8 to 8.0 ms | 0.87 MB |
| SQLite | 10,000 | 0.27 to 0.34 ms | 69 to 79 ms | 10 MB |
| SQLite | 100,000 | 0.30 to 0.32 ms | 629 to 782 ms | 107 MB |

- It grows with the length of the stream, by 5 to 11 ms for each 1,000 events.
- The events are small (some 80 bytes) and have no `@pii` field. Larger ones and
  sealed ones cost more. Archived ones cost their reads too, from the archive store if
  they were offloaded.
- PostgreSQL ran on the same host, so a network adds the transfer of the events.

Measured on 2026-12-26 with Go 1.26.11 on an Intel i9-14900HX (32 threads, Linux under
WSL2) as the range of three rounds. The machine was busy with other work (load average
38), so the times are high rather than low. The allocations do not depend on it:

```sh
go test -run '^$' -bench '^BenchmarkSnapshotRefold$' -benchtime 300ms -count 3 .
```
