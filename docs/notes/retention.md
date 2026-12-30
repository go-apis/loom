# Restorable event archives

Use this guide for **event payloads** on PostgreSQL or SQLite. This is not a
TTL, a backup, or a mechanism for deleting projection rows. Time-series
`@retain` (and its override, `Config.SeriesRetention`) is a separate, destructive policy. For a mixed audit projection,
filter on the specific audit classes in the owning service instead of setting
an age on every event of the aggregate.

By default the archive stays local. For optional remote storage, follow
[GCS offload, cache tuning and recovery](gcs-archive.md) **after** these
migration steps. Older archive readers cannot read remote references.

For scoped inventory, policy previews, cold verification and single-stream
restore examples, see [the archive CLI](archive-cli.md).

## Rollout checklist

1. Back up the entire database, including stream keys. Disable old SQLite
   `Config.Retention` sweepers first: older versions **delete** completed
   workflows. Already-deleted history cannot be recovered by this migration.
2. Use a matching generator and runtime. Set `RetentionDryRun: true` on
   **every** instance. Run `Client.Migrate(ctx)` for each service as a
   deployment job. This adds `loom_events.archive_state` and
   `loom_event_archive`. Repeat the migration on a disposable copy to check
   idempotency. It does not archive anything itself.
3. Upgrade all readers, workers, maintenance commands and direct SQL consumers
   before enabling writes. Archived rows have JSON `null` in the original
   `data` column. Old readers cannot hydrate them. Use Loom's `QueryLog`,
   `ExportEvents`, or replay APIs instead of reading that column directly.
4. Review `PreviewRetention(ctx)` or **Console → Retention**. The preview is
   read-only; it scans history on demand and never runs on a five-second
   timer. Counts cover every namespace of the current service. Check the
   oldest event, events in the last day, logical sizes and the eligible count.
   Counts can change before execution. Packed bytes are not disk savings:
   small events can grow, and metadata, indexes, snapshots, effects, outbox
   and read models remain in the database.
5. After testing a restore and a rebuild on the copy, remove the dry-run
   flag. `Client.Start` runs configured policies immediately and hourly.
   PostgreSQL coordinates workers with transaction-scoped locks per
   service and aggregate. A busy batch is left to the other worker. Each
   transaction moves up to 250 events; retry after interruption. Earlier
   committed batches are preserved.

## Policies and operations

```loom
aggregate Order @archive(365d) {
  // existing state, commands and events
}
```

Use positive whole days (1–106751). Ordinary aggregates archive individual
old events. A `@loop` must also have **no** due row and its **last** event
must be older than the policy. Live and parked workflows are excluded.
`Config.Retention` is the fallback duration for completed loops only, now
on **both** stores. Zero disables that fallback. `@archive` takes precedence.
No policy means keep. The sweep never deletes stream history or journal rows.

```go
preview, err := client.PreviewRetention(ctx) // read only
// Check err and review preview first. The following are separate operations:
n, err := client.ArchiveEvents(ctx, "Order") // applies configured policy only
n, err = client.RestoreStream(ctx, "Order", namespace, id) // id: uuid.UUID
```

The console uses `GET /retention` and `POST /retention/archive` or
`POST /retention/restore`. Keep these behind operator authentication.
Both writes require `{"confirm":"<service>","aggregate":"Order"}`; restore
also requires `namespace` and `id`. Dry-run mode refuses both operations.
Archive applies the configured cutoff across namespaces, not an arbitrary
caller-supplied filter. Restore checks and moves a single stream atomically,
pinning those versions hot; future events still follow the policy.

## Integrity and rollback

The original event identity, version and metadata stay in the log. The
stored JSON, including sealed fields, is compressed with zlib, verified
against the original and saved with length and SHA-256 in the same
transaction. Reads hydrate from one statement snapshot **before** PII
handling. A missing or corrupt payload fails the read and the restore;
it is not an empty event. A restore does not recreate shredded keys.
Explicit stream deletion and reset also remove corresponding archives.
Keep independent backups and test recovery from those backups.

Before downgrading, stop writers and sweeps (remove policies, set the loop
fallback to zero, do not enable the dry-run write block on the restore
client). Use the new runtime's `RestoreStream` for each distinct
`(service, aggregate_type, namespace, aggregate_id)` with `archive_state=1`.
Confirm there are no archived rows left, then verify a signed export and
projection rebuild. Do not drop the archive table to roll back.

![Live console on a synthetic PostgreSQL service](../measurements/runtime/retention.png)

## Restoring an offloaded stream

For example, restore one Order from a shell through the service's existing
operator endpoint (supply the service name, namespace and stream UUID):

```sh
curl --fail-with-body "$LOOM_URL/retention/restore" \
  -H 'Content-Type: application/json' \
  -d '{"confirm":"orders","aggregate":"Order","namespace":"default","id":"2fdb539c-efcc-43b8-96c8-be5dc507c47c"}'
```

Restore checks the stream in sequence order, releases SQL connections for
remote reads, and authenticates each offloaded event before starting the
write transaction. Set the service's temporary directory (`TMPDIR` on Unix)
on a filesystem with room for the selected events' combined ciphertext.
Each concurrent restore uses its own private file, removed when the call
returns. Local-only streams need no spool. The file contains only encrypted
event slices. The archive keys stay in SQL and process memory.

The final transaction rechecks stream membership, archive state and packed
bytes, then commits all pins together. A concurrent append, archive,
replacement or deletion that changes the snapshot causes the restore to
fail with zero pins committed. Retry against the current stream after
writers settle. Corrupt data, cancellation during staging and insufficient
spool space also leave SQL unchanged. PostgreSQL holds the service log lock
during the final transaction, and SQLite serializes writes. A large stream
can therefore delay writers during local verification and publication.
