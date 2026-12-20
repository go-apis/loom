# Incremental projection reads

Use a page cursor to keep a local copy of a public document projection in sync. A scope is one service, projection name and exact namespace. PostgreSQL and SQLite support entity projections stored in `loom_entities`, including generated and hand-written folds. The projection must be the sole producer declared for its entity, with public input events and no declared PII, read roles, allow rules or field rules. Typed `@table` projections, aggregate mirrors, records and series are unsupported. Each Go API read checks the client registry’s current declaration and compares its entity with the stored registration in the page query. Missing declarations, newly restricted models and changed entity mappings cause the read to fail. Deploy the current registry to every reader when changing policy. Authenticate callers and authorize the requested scope before exposing results.

## Enable a scope

After the application's normal migration, enable paging once with its real registry.

```go
if err := client.EnableProjectionPaging(ctx, "invoiceSummary", "west"); err != nil {
    return err
}
```

Enablement installs database triggers and indexes existing IDs atomically. It takes a PostgreSQL table lock that blocks writes to the document table during setup, or the SQLite write transaction. Schedule setup with the baseline size in mind. The registration survives application restarts. Calling enable again rebuilds that scope's baseline, removes old tombstones and invalidates outstanding cursors. Existing generated callers need no changes.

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

## Read after a write

After a successful dispatch, take `seq, err := client.Head(ctx)` and set `req.MinSeq = seq`. Use a context deadline. The read checks the local projection's durable checkpoint in the same database statement that reads revisions and documents. A lagging or halted runner can exhaust the deadline. Unrelated events can delay the checkpoint until its next flush. `MinSeq` uses the local service log sequence, whereas a paging revision belongs to one scope. For a read-your-writes refresh, start from a **completed** cursor and drain the new window. A continuation always finishes its previously chosen ceiling.

Within a Loom unit of work, the page uses the injected transaction and sees its pending projection writes. A checkpoint wait that would block inside that transaction returns an error. Publish transaction-local results and persist their cursor only after commit.

## CLI

The standalone CLI loads no application registry. Before passing the required `--trust-registration` flag, a storage operator must independently verify that the stored entity still matches the intended projection and the entire document and its inputs are public. The flag explicitly authorizes reading one JSON page using that stored mapping. The corresponding Go entry point for a service-only registry is `ReadTrustedProjectionPage`. Applications with a model registry should use `ReadProjectionPage`. Use the same selectors and pass the returned cursor to continue or poll. The SQLite command opens an existing file read-only. PostgreSQL uses the usual PG environment.

```sh
loom paging --trust-registration --sqlite ./billing.db --service billing --projection invoiceSummary --namespace west --limit 25
loom paging --trust-registration --postgres --service billing --projection invoiceSummary --namespace west --cursor "$cursor" --min-seq 87 --timeout 5s
```

## Storage and operational limits

* Each tracked write advances a counter inside its own transaction. PostgreSQL holds the scope's counter-row lock until commit. A concurrent writer to that scope waits or receives a transaction error. Rollback undoes both the document write and its paging revision. SQLite serializes write transactions. Multi-scope writers should follow a consistent lock order and handle transaction retries.
* Tracking retains one ID and latest revision per distinct key, including deletions. The read joins to the current document. Paging stores no previous payloads or field values. The scope index can grow with deleted IDs until re-enabled or reset. Trigger checks add work to document writes as the number of enabled scopes grows.
* Offline rebuild and the atomic switch of an online rebuild rotate that projection's cursor epochs. Reset preserves registrations, clears their key indexes and rotates every epoch. A fresh empty cursor can start immediately. Use a paging-aware client for administrative resets and rebuilds. Ordinary writes, including existing clients' batched writes, are tracked by the database.
* Keep the paging tables, constraints, trigger functions and triggers under migration control. Use a consistent PostgreSQL schema/search path, UTF-8 names and a normal, unpartitioned document table without row-level security. Writer roles need the corresponding metadata privileges. Reads check for active tracking triggers. PostgreSQL truncation also invalidates cursors. On SQLite, use Loom's declared primary key and ordinary inserts, updates and deletes. Custom unique constraints and direct rowid replacements can change the behavior of conflict replacement.
* Re-enable affected scopes before resuming readers after a backup restore, schema replacement or any period with tracking bypassed. Treat scope registrations as deployment configuration. Review them before changing which documents or fields are public.

## Benchmark

`go test . -run '^$' -bench '^BenchmarkPagingSparse$' -benchmem` compares reading all 500 SQLite documents with reading the one change since a completed cursor. Both paths read the same database and return the current payload. The counters report documents and payload bytes returned per call. On the development sandbox, the full read returned 500 rows / 19,863 bytes and the incremental read returned 1 row / 13 bytes. This measures a sparse refresh with warm database pages. Initial indexing, writes and network latency are outside the timed loop.

`go test . -run '^$' -bench '^BenchmarkPagingWrites$' -benchmem -cpu 4` compares concurrent single-row commits to one scope with tracking disabled and enabled. Each worker writes its own key. Setup is outside the timed loop. Results include commits per second and allocations on SQLite and, with a reachable test database, PostgreSQL.
