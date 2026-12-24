# Incremental projection reads

Use a page cursor to keep a local copy of a public entity projection in sync. A scope is one service, projection name and exact namespace. PostgreSQL and SQLite support `loom_entities` and dedicated typed `@table` projection tables named `loom_t_*`, including generated and hand-written folds. The projection must be the sole producer declared for its entity, with public input events and no declared PII, read roles, allow rules or field rules. Aggregate mirrors, records and series are outside projection paging. Each Go API read checks the client registry’s current declaration against the stored registration. For typed projections this includes the table name and declared column names and types. Missing declarations, newly restricted models and changed bindings cause reads to fail. Deploy the current registry to every reader when changing policy. Authenticate callers and authorize the requested scope before exposing results.

## Enable a scope

After the application's normal migration, enable paging once with its real registry.

```go
if err := client.EnableProjectionPaging(ctx, "invoiceSummary", "west"); err != nil {
    return err
}
```

Enablement installs database triggers and indexes existing IDs atomically. On PostgreSQL, setup blocks writes to `loom_entities` and the typed table being enabled. On SQLite, setup takes the write transaction. Schedule setup with the baseline size in mind. The registration survives application restarts. Calling enable again rebuilds that scope's baseline, removes old tombstones and invalidates outstanding cursors. The feature requires no separate schema migration or regeneration. Existing document registrations and cursors work across the upgrade. After changing a typed table or its declared column names or types, finish migration and any necessary rebuild, then re-enable each affected scope and discard its saved rows and cursor.

## Consume a window

```go
req := loom.ProjectionPageRequest{
    Projection: "invoiceSummary",
    Namespace:  "west",
    Cursor:     savedCursor, // empty on first use
    Limit:      100,
}
for {
    page, err := client.ReadProjectionPage(ctx, req)
    if errors.Is(err, loom.ErrStaleProjectionCursor) {
        // Clear this scope's local rows and cursor together, then start again.
        return restartScope()
    }
    if err != nil {
        return err
    }
    // Application transaction: upsert Data by ID, remove IDs marked Deleted,
    // and persist the cursor even for an empty page.
    if err := applyAndSave(page.Changes, page.Cursor); err != nil {
        return err
    }
    req.Cursor = page.Cursor
    if !page.More {
        break
    }
}
```

The default limit is 100 and the maximum is 500. A page returns at most the requested number of changes. The first page captures a revision ceiling. Each continuation seeks strictly past the last returned revision, up to that ceiling. Once the window finishes, poll its final cursor to start a new window. An idle poll returns the same cursor. Persist the cursor as an opaque string together with its scope.

A row edited repeatedly has one index entry. A row edited or deleted while its page is pending moves past the old ceiling and appears in a later window. A consumer converges by applying the latest row or tombstone for each ID. Replaying a cursor after a concurrent edit can therefore return different rows. This contract supports incremental synchronization. Auditing every transition or reading an immutable historical snapshot requires different storage.

For a typed projection, `Data` contains the current declared state columns as a JSON object. The row ID is separate, and storage metadata and undeclared live columns are omitted. The database encodes each value using the same types as an ordinary typed read.

For example, a local copy of `invoiceSummary` in `west` starts with open invoice A and invoice B pending on the second page. While the first window is open, B becomes paid, invoice C is inserted and A is deleted.

| Read | Changes applied | Local copy |
| --- | --- | --- |
| Initial page | Upsert A (`open`) | A |
| Finish the initial window | Empty page, save its completed cursor | A |
| Drain the next window | Upsert B (`paid`) and C, delete A | B, C |
| Poll after a rebuild | Stale cursor, clear the copy and start again | Fresh baseline |

## Read after a write

After a successful dispatch, take `seq, err := client.Head(ctx)` and set `req.MinSeq = seq`. Use a context deadline. The read checks the local projection's durable checkpoint in the same database statement that reads revisions and documents. A lagging or halted runner can exhaust the deadline. Unrelated events can delay the checkpoint until its next flush. `MinSeq` uses the local service log sequence, whereas a paging revision belongs to one scope. For a read-your-writes refresh, start from a **completed** cursor and drain the new window. A continuation always finishes its previously chosen ceiling.

Within a Loom unit of work, the page uses the injected transaction and sees its pending projection writes. A checkpoint wait that would block inside that transaction returns an error. Publish transaction-local results and persist their cursor only after commit.

## CLI

`loom paging` reads document scopes using the stored mapping. Read typed scopes in Go with the application registry and `ReadProjectionPage`. Before passing `--trust-registration`, a storage operator must independently verify that the stored entity still matches the intended projection and the entire document and its inputs are public. The corresponding Go entry point for a service-only registry is `ReadTrustedProjectionPage`. Use the same selectors and pass the returned cursor to continue or poll. The SQLite command opens an existing file read-only. PostgreSQL uses the usual PG environment.

```sh
loom paging --trust-registration --sqlite ./billing.db --service billing --projection invoiceSummary --namespace west --limit 25
loom paging --trust-registration --postgres --service billing --projection invoiceSummary --namespace west --cursor "$cursor" --min-seq 87 --timeout 5s
```

## Storage and operational limits

* Each tracked write advances a counter inside its own transaction. PostgreSQL holds the scope's counter-row lock until commit. A concurrent writer to that scope waits or receives a transaction error. Rollback undoes both the row write and its paging revision. SQLite serializes write transactions. Multi-scope writers should follow a consistent lock order and handle transaction retries.
* Tracking retains one ID and latest revision per distinct key, including deletions. The read joins to the current row. Paging stores no previous payloads or field values. The scope index can grow with deleted IDs until re-enabled or reset. Trigger checks add work to writes as the number of scopes on a table grows.
* Offline rebuild and the atomic switch of an online rebuild rotate that projection's cursor epochs. After an offline rebuild, a fresh cursor reflects the projection as the runner refolds the log. Set `MinSeq` to wait for a specific checkpoint. Reset preserves registrations, clears their key indexes and rotates every epoch. Use a typed-paging-capable client to administer typed scopes, including rebuilds and resets. Ordinary writes, including existing clients' batched writes, are tracked by the database.
* Keep the paging tables, constraints, trigger functions and triggers under migration control. Use a consistent PostgreSQL schema/search path, UTF-8 names and ordinary tables without inheritance, partitioning or row-level security. Writer roles need the corresponding metadata privileges. Reads check for active tracking triggers. PostgreSQL truncation also invalidates cursors. On SQLite, use Loom's declared primary key and ordinary inserts, updates and deletes. Paging reads reject additional unique constraints. Direct rowid replacement can bypass tracking.
* Re-enable affected scopes before resuming readers after a backup restore, schema replacement or any period with tracking bypassed. Treat scope registrations as deployment configuration. Review them before changing which documents or fields are public.

## Benchmark

`go test . -run '^$' -bench '^BenchmarkPagingSparse$' -benchmem` compares reading all 500 SQLite documents with reading the one change since a completed cursor. Both paths read the same database and return the current payload. The counters report documents and payload bytes returned per call. On the development sandbox, the full read returned 500 rows / 19,863 bytes and the incremental read returned 1 row / 13 bytes. This measures a sparse refresh with warm database pages. Initial indexing, writes and network latency are outside the timed loop.

`go test . -run '^$' -bench '^BenchmarkPagingWrites$' -benchmem -cpu 4` compares concurrent single-row commits to one scope with tracking disabled and enabled. Each worker writes its own key. Setup is outside the timed loop. Results include commits per second and allocations on SQLite and, with a reachable test database, PostgreSQL.

`LOOM_TEST_STORE=sqlite go test . -run '^$' -bench '^BenchmarkWorkflowG07TypedSparse$' -benchmem` compares a full 500-row typed read with a one-row refresh from a completed cursor. Baseline setup and the write occur outside the timed loops.
