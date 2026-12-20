# Read caches

The performance console and `GET /perf` expose client-local bytes, limits,
hits, misses and evictions under `caches`. Counters are cumulative from
startup, not window deltas. `client.CacheStats()` returns the same snapshot.
The three byte budgets are independent, not a process RSS limit.

```go
cfg.Cache = loom.CacheConfig{
    Aggregates: []string{"Product"},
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
