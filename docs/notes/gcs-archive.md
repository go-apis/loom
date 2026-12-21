# GCS archives and the event read cache

**Opt-in.** [Retention](retention.md) still defaults to keeping events and
its normal archive is still in the database. Offload moves **only already
archived event payloads** to a private GCS bucket. The local database keeps
the stream identity and a 73-byte reference per offloaded event, including
its key. Projections, snapshots, effects, metadata and hot payloads do not
move. Do not use this to select proxy audit rows from a mixed projection.

## Rollout

1. Complete the [local migration](retention.md#rollout-checklist). Deploy
   matching code to **all** readers, workers, migration tools, admin consoles
   and export jobs before enabling offload. Older releases (including
   v0.152.0) cannot hydrate remote references. No extra DDL beyond the local
   archive is needed. Preserve both the database and bucket in backups.
2. Provision a dedicated bucket with **uniform bucket-level access** and
   **public access prevention enforced** on the bucket. Do not use an
   application uploads bucket, signed download store, public URL, object
   finalization hook, or an age-based deletion rule. Keep soft delete or
   versioning for operator recovery. Use ADC / workload identity, not keys
   in application config. All readers need `storage.objects.get`. The
   uploader also needs `storage.objects.create` and `storage.buckets.get`
   to check IAM configuration. It needs no list, delete or overwrite rights.
3. Start with `ArchiveStore` configured everywhere and `ArchiveOffload:
   false`. Set `RetentionDryRun: true` to prevent even manual writes. Test
   against a disposable database and bucket first.

```go
// Imports: github.com/go-apis/loom, github.com/go-apis/loom/providers/gcs
store, err := gcs.New(ctx, gcs.Config{Bucket: "my-private-loom-archive"})
if err != nil { return err }
client, err := loom.New(loom.Config{
    DB: pool, Registry: registry, // or SQLitePath instead of DB
    ArchiveStore: store,
    ArchiveOffload: false,
    RetentionDryRun: true,
    ArchiveCacheBytes: 32 << 20,
    ArchiveCacheTTL: 5 * time.Minute,
})
if err != nil { return err }
preview, err := client.PreviewRetention(ctx)
if err != nil { return err }
for _, p := range preview {
    log.Printf("%s: %d local, %d remote, %d eligible for local archive",
        p.Aggregate, p.Archived-p.Offloaded, p.Offloaded, p.Eligible)
}
```

4. Once ready, create an operator client with dry-run disabled. Use
   `n, err := client.OffloadArchives(ctx, "Order")` to move existing local
   archives across that aggregate's namespaces, even if no age policy is
   currently configured. `n` is the count published by this invocation.
   Verify reads after a restart, a signed export, replay, and a stream
   restore. Confirm raw SQL consumers have migrated. To disable future
   moves, stop the operator job and turn off `ArchiveOffload` everywhere;
   readers still require this bucket. Never silently switch buckets.
5. For ongoing moves, set `ArchiveOffload: true` on **one** designated
   writer with a configured age policy. The local sweep runs at startup
   and hourly. `ArchiveEvents` (including the console Archive action)
   first commits local batches, then offloads local archives of that
   aggregate, including earlier runs. Its count is newly archived events,
   not cloud uploads. A failed upload leaves a local archive readable;
   the next run can resume even if no new events became eligible. A second
   uploader is safe but may create redundant, unreferenced objects.

## Integrity and recovery

- Group up to 250 events per immutable block, targeting 4 MiB. A single
  packed event may use a larger block, up to 32 MiB including GCM overhead.
  Both manual and automatic offload skip v1 payloads larger than 32 MiB
  minus the 28-byte nonce and tag. These events stay intact and replayable
  in SQL. Offload continues with later events, and the retention sweep
  continues with later aggregates. `PreviewRetention`, the retention API
  and **Console → Retention** report the current count per aggregate
  (`offload_oversize`) and the reason when nonzero (`offload_oversize_reason`).
  GCS names are
  `loom-archive/v1/<SHA-256 of ciphertext>`. Creation is conditional on
  absence (`ifGenerationMatch=0`). The uploader reads every object back
  without caching and verifies its checksum **before** publishing references.
  No database locks span this upload or verification.
- Each compressed payload has an independent random AES-256-GCM key. The
  authenticated service and sequence prevent swapping event references.
  Application-level PII keys remain separate. Local updates compare the
  exact old packed data and stream scope: concurrent restore or deletion
  wins. Interrupted uploads, races, restore and deletion can leave encrypted
  orphan blocks. One block can still have **other live references**. This
  release does not collect orphans; never expire objects based on age.
  Consider old DB backups and their keys in any future collection policy.
- A cold read must reach the bucket. Missing objects, corrupt content and
  key failures produce errors, not empty events. `RestoreStream` verifies
  and pins the stream's payloads back in hot SQL; it never restores a
  shredded PII key. Use it before downgrading and verify **zero remote
  references for every service**. Neither the bucket nor the database
  alone is a full backup. If access is lost, restore access or recover the
  exact ciphertext from a bucket backup before replaying.

## Cache tuning

The client keeps only checksum-verified **ciphertext**, never the row key,
plaintext, decrypted aggregate or projection. Every event still authenticates
and passes through normal PII handling. The cache uses a byte-bounded LRU
(default 32 MiB per client, not per tenant) and an absolute five-minute TTL.
TTL is checked on access, not by a background eraser. Expired ciphertext
may remain allocated until lookup, eviction or `ClearArchiveCache()`.
Concurrent misses for one digest share one request. Cancellation stops a
waiter, not other callers' download; the underlying request is capped at
30 seconds. Verification reads after uploads bypass the cache and counters.

- Start with defaults. Size for the repeatedly accessed set of blocks and
  multiply by client/replica count. The cap covers retained ciphertext, not
  map metadata, concurrent downloads, JSON or decompression buffers.
- `ArchiveCacheBytes: -1` disables retention, not concurrent coalescing.
  A block larger than the cap won't be retained. Sequential reads can then
  fetch the same object once **per event**. Monitor `ArchiveCacheStats()`
  or refresh **Console → Retention** for hits, misses, downloads and evictions.
- A warm hit can mask temporary bucket loss. To test actual recoverability,
  use the [cold verification API or CLI](archive-verification.md), which bypasses both caches.
  Consider GCS storage-class retrieval charges and latency before placing
  regularly replayed streams in a cold tier.

## Measurements

Five samples, ten 100-event pages each. Median per page with SQLite and the
real Go `gcs` HTTP client against a **loopback endpoint**, not production
GCS. All events fit in one object. Cold clears retained blocks before each
page, warm primes once; disabled deliberately keeps none. Bytes count object
bodies, not HTTP headers. These are not cloud latency or billing estimates.

| Mode | Time | Object GETs | Body bytes | Allocations |
|---|---:|---:|---:|---:|
| Disabled | 65.74 ms | 100 | 1,515,200 | 14,329 |
| Cold | 2.54 ms | 1 | 15,159 | 3,295 |
| Warm | 1.83 ms | 0 | 0 | 3,169 |

```sh
go test ./providers/gcs -run '^$' -bench '^BenchmarkArchivePage$' -benchtime=10x -benchmem -count=5
go test -race . ./providers/gcs -run 'Test(Archive|GCSArchive|Retention)' -count=1 -v
```

Set `LOOM_TEST_PG` for the PostgreSQL cases. [Raw samples](../measurements/runtime/gcs-archive-benchmark.txt).
A separate [Chromium run](../measurements/runtime/gcs-archive-console.txt)
read 105 synthetic PostgreSQL events twice through the loopback GCS API:
two downloads, 208 hits, then one confirmed stream restore.

![Retention console with encrypted block statistics](../measurements/runtime/gcs-archive.png)
