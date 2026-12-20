# Read caches

The performance console and `GET /perf` expose client-local bytes, limits,
hits, misses and evictions under `caches`. Counters are cumulative from
startup, not window deltas. `client.CacheStats()` returns the same snapshot.
Each tier has its own byte budget. These limits count retained payloads and
exclude Go object overhead.

```go
cfg.Cache = loom.CacheConfig{
    Aggregates: []string{"Product"},
    Entities: []string{"ProductCatalogEntry"},
    MaxBytes: 16 << 20,
    TTL: 2 * time.Minute,
    // Optional: only with ArchiveStore configured.
    ArchiveDisk: loom.ArchiveDiskConfig{
        Dir: "/var/cache/my-service/blocks", MaxBytes: 512 << 20,
        TTL: 12 * time.Hour,
    },
}
```

## Aggregate reads

Leave the list empty (default) to avoid caching aggregate state. Only opt in
plain, non-sensitive, deterministic states that round-trip through JSON.
`Load` probes the latest event sequence and version on **every read**; a
new event or a deleted and re-created stream invalidates the old entry even
without NOTIFY. This relies on Loom's immutable log and never reusing a
sequence. Restart clients when restoring a database backup or changing
its database identity. A miss costs an additional query; this is for
repeated reads of longer histories, not one-off reads. Entries are immutable
encoded bytes. Each hit reconstructs a private copy. Transactional reads
and replay do not use these entries. `ClearAggregateCache` evicts them.

Unknown, snapshotted, `@secret` or `@pii` state definitions are rejected;
streams containing protected events bypass storage. The cache checks a
round trip for equality before admitting a fold. This is not a privacy
classifier: do not opt in states containing unmarked personal data. Zero
size and TTL default to 32 MiB and five minutes for enabled aggregates.

## Entity and projection reads

Set `Cache.Entities` to **entity names** and run the configured client's
`Migrate(ctx)` before serving reads. An empty list is the default.
Both document projections and generated `@table` projections support reuse.

```go
cfg.Cache.Entities = []string{"ProductCatalogEntry"}
cfg.Cache.MaxBytes = 8 << 20
client, err := loom.New(cfg)
if err != nil {
    return err
}
if err := client.Migrate(ctx); err != nil {
    return err
}
if _, err := client.Entity(ctx, "ProductCatalogEntry", namespace, id); err != nil {
    return err
}
// A subsequent batch can reuse the same row.
rows, err := client.Entities(ctx, "ProductCatalogEntry", namespace, ids)
```

Select only models whose **entire stored document** is public, including
older rows and application-defined fields. Loom rejects unknown or ambiguous
projections, PII fields, entity roles, model or field allow rules, and unknown
or PII-bearing input events. Loom schemas prohibit secret entity fields.
Coordinate changes to sensitivity with all serving clients. Authorization
and field filtering continue at their normal entry points. Transaction
readers see their transaction's rows directly.

An opt-in migration installs a revision table and triggers. Within the
writing transaction, a trigger replaces the projection's revision with a
fresh random token. Writers can use ordinary SQL or an older client.
Each nonempty read checks the projection revision and the service's shred
epoch in SQL. A warm batch needs one probe. A partial miss fetches the
missing documents, then checks the revision again. If a writer committed
during the fill, the reader fetches the full batch from storage. Missing
rows and errors are never retained. Each returned row is decoded from a
private copy, including nested lists and nullable fields.

The cache is per client. Keys distinguish namespaces and IDs. A revision
change invalidates the entire projection across namespaces and services
sharing that projection table and model. SQLite additionally invalidates
document projections on inserts or updates to the shared document table,
since a conflict replacement can remove a different row. Shredding
invalidates reuse even if the public row itself stays the same. Removing
a revision during reset safely bypasses reuse until writes resume.
Old public bytes age out under the TTL and byte limit. Restart clients
after restoring a database backup or changing database identity.

Choose read-heavy models with repeated lookups between writes. Migration
adds a revision write per changed row on SQLite. On PostgreSQL, statement
triggers update one revision slot per affected projection and operation
(insert, update, delete or truncate). The update takes an **exclusive**
row lock until commit. Writers skip locked slots and allocate a new slot
when none is available. This avoids serializing writers of independent
entity rows on a single metadata lock. Multi-row writes still incur
trigger work, WAL and dead tuples. The revision probe reads all slots for
the model, including slots retained after a burst of concurrent writes.

Clearing the configuration stops reuse on that client. Installed triggers
continue tracking revisions for other readers. PostgreSQL writers need
SELECT, INSERT and UPDATE on the revision table. Readers need SELECT on
that table and the shred epoch table to reuse rows. An unavailable probe,
row-level security or column-only grants on the projection cause an ordinary
storage read. If the underlying row query fails, its error reaches the caller.
PostgreSQL checks the live column descriptors on each probe, including
columns added by a migrator with caching disabled. SQLite checks its schema
cookie. Use a consistent database identity, schema and session settings
for the client pool.

PostgreSQL installs ENABLE ALWAYS triggers, including for replica-mode writes.
Keep revision metadata local to the database and its triggers under Loom
migration control. Before serving reads after disabling or replacing the
triggers, rerun the opt-in migration to rotate the revision. Inherited and
partitioned PostgreSQL parent tables bypass reuse.

Inspect `client.CacheStats().Entities`, `caches.entities` in the performance
console or `loom perf --url http://localhost:8080/perf --json`. Hits and
misses count local per-row lookups, including lookups in a batch that
subsequently needed a fresh read. Bytes, limit and evictions describe
the client's entity tier. MaxBytes and TTL default to 32 MiB and five
minutes independently of the aggregate cache.

Run `go test . -run '^$' -bench '^BenchmarkEntityReuse' -benchmem -benchtime=1s -count=5`.
Set `LOOM_TEST_PG` to a local test server on which the isolated test database
can be created. Without it, only SQLite runs. Each store compares enabled
and disabled reads of the same typed projection. The cold case alternates
two rows in a cache sized for one. The absent case reads a missing ID.
The counters measure storage statements and reused rows per call.

Median SQLite times on an Intel Core i9-14900HX, five one-second samples,
for rows with a 1,200-byte description:

| Workload | Disabled | Enabled | Enabled data queries / revision probes per call |
| --- | ---: | ---: | ---: |
| Hot single | 26.8 µs | 20.2 µs | 0 / 1 |
| Hot batch of 32 | 374.3 µs | 253.9 µs | 0 / 1 |
| Cold single | 27.8 µs | 68.3 µs | 1 / 2 |
| Absent single | 17.5 µs | 42.2 µs | 1 / 1 |

Median PostgreSQL times (local disposable server, same payload and
five one-second samples per case):

| Workload | Disabled | Enabled |
| --- | ---: | ---: |
| Hot single | 314.1 µs | 398.0 µs |
| Hot batch of 32 | 1069.6 µs | 636.6 µs |
| Cold single | 360.7 µs | 1057.4 µs |
| Absent single | 256.4 µs | 664.4 µs |

On PostgreSQL, prefer reuse for repeated **batches** of public rows. Here
checking the revision and live schema cost more than reading one row.
Leave reuse disabled for single-row, cold, miss-heavy or write-heavy
workloads unless your own measurements show a benefit. Network latency,
row width, and the number of revision slots affect the tradeoff.

## GraphQL

The existing per-execution loader now also reuses up to 256 eligible
single-record, entity and aggregate root reads by field, namespace and id.
Authorization runs on each alias, and each gets a fresh document. State
and field rules, protected state fields, errors, mutations and subscriptions
bypass this new reuse. No response or authorization result is persisted.

## Encrypted archive disk tier

Disabled by default. Use a dedicated private (0700), single-client path on
local storage. Only immutable, encrypted archive object bytes are stored,
not their keys or event documents. The disk tier sits behind the existing
[memory cache](gcs-archive.md). Verified files survive restarts. Their
SHA-256 digest is checked on reads; a corrupt or expired file falls back
to object storage. Maximum bytes must be positive. TTL defaults to 24 hours
from fill; expiration is checked on access or startup. Recent reads affect
eviction while running; restart orders files by write time. Neither TTL
nor a cache clear is a deletion policy for the original archive.

Quiesce readers, call `ClearArchiveCache()` and check the error from
`ClearArchiveDisk()` before testing a cold remote read. Upload verification
always bypasses both. Back up SQL and the actual archive, not this directory.

## Reproduction

`go test . -run '^$' -bench '^BenchmarkReadCache' -benchmem -count=3`
measures repeated SQLite loads on a synthetic unsnapshotted stream. See
[raw measurements](../measurements/runtime/read-cache.txt). This is a warm
comparison; hit rates and end-to-end savings depend on actual workloads.
