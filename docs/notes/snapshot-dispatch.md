# Snapshot reads during command dispatch

For an aggregate declared with `@snapshot(n)`, a command on a native PostgreSQL transaction reads the saved state and its event tail in one SQL statement. For example, the orders schema declares `aggregate Order @snapshot(5)`. When the saved order is at version 5 and events 6 and 7 have committed, dispatching the next command restores version 5 and folds 6 and 7 in order before the handler runs. With no snapshot, it folds the stream from version 1. With no tail, the handler receives the snapshot state and version directly.

The existing Dispatch API selects this path automatically. For example, for a previously placed order in the orders example:

```go
err := client.Dispatch(ctx, &ordersgen.ShipOrder{
    CommandBase: loom.CommandBase{Namespace: "default", AggregateID: orderID},
})
```

The query filters by service, namespace, aggregate type, ID and tail version before fetching archive payloads. An explicit row tag identifies the snapshot. After closing the rows, Loom opens the snapshot, resolves any cold tail events, and decrypts and folds the tail. A malformed snapshot fails the command with its stream identity. The command still uses the stream version for optimistic concurrency, takes the service ordering lock before append, and commits the event and any due snapshot together. Planning uses the same transactional fold and rolls back its simulated writes.

## Scope and measurement

This saves one database query per snapshot-enabled transactional fold. It applies to each such load even in a multi-command unit. SQLite, wrapped transactions and reads through the PostgreSQL pool use the portable separate reads. An aggregate with snapshots disabled queries only events, even if an older build left a snapshot. Both reads take a snapshot only if it has the shape of this build's state, and otherwise fold from version 1 ([shapes](snapshot-shape.md)).

One fold query is only part of a dispatch. Key lookups, archive object reads, appends, snapshot writes and commit have their own costs. The caller's pgx query mode still controls initial statement preparation. Memory for replay depends on the actual tail, which may include the full stream before the first snapshot.

With `LOOM_TEST_PG` pointing to an isolated test server that permits creation of test databases, run:

```sh
go test . -run '^TestRoadmapSingleDispatch' -count=1 -v
go test . -run '^$' -bench '^BenchmarkSnapshotDispatch$' -benchmem -benchtime=80x -count=3 -v
```

Both benchmark cases dispatch one event per transaction, starting at a saved snapshot and writing a new snapshot every eight events. The measured tail ranges from zero to seven events. The portable case wraps the same PostgreSQL transaction adapter. Each case checks the final state and version. Compare time, allocations, synchronous queries per dispatch and fold queries per dispatch. The pgx tracer excludes fixture setup, final verification and the asynchronous post-commit notification. Without a reachable PostgreSQL server the benchmark skips both cases.
