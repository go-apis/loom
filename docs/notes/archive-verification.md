# Scheduled cold archive verification

Run `loom verify-archives` from a scheduled maintenance job for each service.
Use an existing migrated database, a SQL account with SELECT access to
`loom_events` and `loom_event_archive`, and object-read access to the private
archive bucket when offload is in use. The command reads PostgreSQL connection
settings from the usual PG environment. For SQLite it opens the file read-only.

```sh
# Example daily cron entry. Configure PG settings and bucket access in the job environment.
15 2 * * * loom verify-archives --service orders --bucket orders-archive --limit 100

# Rehearse restoring one stream in an existing SQLite database.
loom verify-archives --service orders --sqlite ./orders.db --aggregate Order \
  --namespace west --id f9a9aa14-adc5-4079-ab9e-fdd2a7525469
```

Use the actual service name. A misspelled service, a missing stream, or a stream
with only hot or pinned rows all give zero checked events. Compare the checked
count to expected inventory. The CLI writes one JSON object per page, ending
with an empty page, and exits nonzero on any integrity failure or incomplete
scan. It continues past individual failures. An interrupt or SIGTERM cancels
the active query or object read. Supply `--after N` to resume after the last
completed sequence. Keep failures from earlier pages when resuming.

## Using an existing client

```go
page := loom.ArchiveVerifyPage{Limit: 100}
for {
    report, err := client.VerifyArchives(ctx, page)
    // For one stream use client.RehearseRestoreStream(ctx, aggregate, namespace, id, page).
    for _, failure := range report.Failures {
        log.Printf("archive seq=%d reason=%s", failure.Sequence, failure.Reason)
    }
    if err != nil {
        return err // report.LastSequence is the exclusive resume cursor
    }
    if report.Checked == 0 {
        break
    }
    page.After = report.LastSequence
}
```

Integrity failures are in the report even when the API returns a nil error.
A job should alert on either. The API defaults to 100 events and accepts a
maximum of 250 per page. Packed bytes also cap the batch after the row that
brings it to 4 MiB. Continue through short pages. The scan reads the current
SQL references for the service in sequence order and releases its connection
before object I/O. Each page has its own SQL snapshot. Concurrent archiving
of older events can add rows behind the cursor. Start each scheduled sweep
from zero.

## Interpreting the report

- `checked` counts completed rows, including failures. `verified` counts rows
  that passed all applicable checks. `local` and `remote` count recognized
  format prefixes. A missing archive row or unknown prefix contributes to neither.
- `stored_bytes` counts the SQL packed blobs or references examined.
  `raw_bytes` sums the verified uncompressed JSON sizes. `block_bytes` counts
  full digest-verified object bytes fetched, including a block whose event
  later fails. It excludes failed reads and is not a billing meter.
- A remote check opens the referenced immutable object directly, verifies its
  size limit and SHA-256, checks the exact slice bounds and opens the AEAD with
  the reference key and the owning service and global sequence. Consecutive
  references to one digest reuse one cold result within the page. Each event
  is authenticated separately. Neither memory nor disk cache contents,
  counters or eviction order change. Schedule with retrieval cost in mind.
- Both formats check the inner zlib data, declared length, SHA-256, SQL raw
  byte count and UTF-8 JSON syntax. New local writes append a SHA-256 binding
  the service, sequence and packed bytes after the v1 zlib stream. Earlier
  readers can still unpack them. This detects accidental substitution. An
  actor who can rewrite SQL can also recompute an unkeyed checksum.
- Older local archives contain no independent identity evidence. They remain
  readable. The verifier checks their content and reports
  `legacy_identity_unverified` for otherwise valid bytes. Investigate using
  an independently trusted backup or signed export. Remote archives from
  earlier writers already bind service and sequence at the point of offload.

## When a check fails

Record the service, sequence, reason, cursor and time. For `block_unavailable`
check object existence and the job's read access, then retry. For
`store_unconfigured` supply the service's archive store or CLI bucket.
For `missing_archive`, `block_checksum`, `invalid_reference`,
`authentication`, `identity`, `invalid_payload` or `invalid_json`, preserve
the evidence and check the exact reference and object against matching backups.
Retry a single sequence N with the API using After=N-1 and Limit=1, and check
that the returned sequence is N. Never log packed references, keys, provider
error bodies or event JSON. Avoid deleting a shared object or using warm
replay as evidence that cold recovery works.

Stream rehearsal checks only the archived payloads a restore would read. It
performs SELECTs and object reads, with no restore transaction, spool, pins,
event handlers or notifications. It does not rehearse write privileges,
locking, free space, application schema decoding, PII key recovery or an
end-to-end database restore. Unreferenced objects and deleted event rows are
outside the scan. Keep independent backups and test actual restores in an
isolated environment.
