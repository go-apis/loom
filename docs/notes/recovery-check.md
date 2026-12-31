# Check an isolated disaster recovery restore

Use `check-recovery` to decide whether a restored database, its archive objects and its stream keys can reproduce independently recorded application state. One run covers one service, namespace and opted-in aggregate, from the first event through an inclusive global sequence. Repeat for each scope in the drill.

## Prepare independent evidence

1. At backup time, record a positive committed service watermark and inventory **every** stream in the chosen scope through that cut. Capture each stream's last version and expected aggregate state from the same consistent point. A quiescent source or an application-controlled consistent snapshot is suitable. Sequential reads from a moving source can describe different cuts.
2. Use `loom.RecoveryStateDigest(expectedState)` on each typed state. It marshals the state, decodes the JSON with number precision preserved, re-encodes with ordered object keys, and returns the hex SHA-256. Use the same application build and JSON representation for the drill. Preserve the manifest independently of the restore. It contains identifiers and potentially guessable state fingerprints.
3. Include known stream erasures from an independent erasure record. Set `erased` and supply the digest for the expected *redacted* fold. Reconcile erasures that occurred after backup before accepting recovery. An erased stream without any sealed field to exercise fails, and so does one with a key row, unless some of its sealed fields are [older than that key](shredded-streams.md): the stream then got new data after its erasure, `fields_erased` counts the older fields and `fields_decrypted` the newer ones. Other streams with sealed fields require actual authenticated decryption.

For example, this manifest describes a two-event Note whose expected JSON state is `{"count":2,"email":""}` after erasure. Substitute evidence from your own backup.

```json
{
  "service": "notes",
  "namespace": "west",
  "aggregate": "Note",
  "watermark": 481,
  "streams": [{
    "id": "6ea7cb5a-07be-46d9-b4f6-b79243ce58d4",
    "version": 2,
    "state_sha256": "862425067e915c1a5e8875f759f13d332444b6df864332ff8b02dfa487c93eb5",
    "erased": true
  }]
}
```

## Bind the command

Link the in-process command from `github.com/go-apis/loom/cli/recovery` in the service's operator binary so it can use the real generated state factories, event codecs and upcasters. Use only trusted, side-effect-free folds that allocate fresh state. For example, in a subcommand dispatcher returning an integer exit code:

```go
case "check-recovery":
    reg := notes.NewRegistry()
    for _, a := range reg.Aggregates {
        if a.Name == "Note" {
            a.VerifyReplay = true
        }
    }
    cfg := loom.Config{
        Registry: reg, SQLitePath: "/srv/dr/notes-copy.db",
        Keys: restoreKeys, ArchiveStore: restoreArchives,
    }
    return recovery.Run(ctx, cfg, os.Args[2:], os.Stdin, os.Stdout)
```

Propagate the dispatcher's result with `os.Exit` in main. Pass a signal-aware context with a drill deadline. For the API, call `report, err := loom.CheckRecovery(ctx, cfg, isolatedRestore, manifest)`. Both forms open a read-only transaction directly. Service startup and migration are unnecessary.

## Run the drill

1. Provision an **isolated, existing** restore under a separate database name or absolute SQLite file path. Use a complete SQLite backup image including committed WAL data. Keep application writers and runners stopped. Configure read-only access to the matching private archive copy and key wrapper. Use the restored service's schema registrations and SQLite list-index setting.
2. Check the configured target independently. For SQLite, `cfg.SQLitePath` must be the exact absolute filename supplied to the flag. The checker opens it with `mode=ro`. For PostgreSQL, supply an explicit restore pool in `cfg.DB`, leave `SQLitePath` empty, and verify its host, database and schema search path. The checker compares the flag with `current_database()` in a repeatable-read, read-only transaction. A matching database name alone cannot establish isolation.
3. Run the operator command. The following examples assume its configuration already points to the corresponding isolated copy.

```sh
./notes-ops check-recovery --isolated-restore /srv/dr/notes-copy.db < west-note.json
./notes-ops check-recovery --isolated-restore notes_dr_december < west-note.json
```

4. Save the exit status and the single redacted JSON report. Exit **0** means the declared scope verified, **1** means a check, cancellation or output failed, and **2** means invalid invocation or manifest. A failed run stops at the first problem in manifest order. Counters include completed work through that point. For the example, if both events were archived locally and each contained one sealed email, a successful run would produce:

```json
{"status":"verified","watermark":481,"schema_current":true,"streams_verified":1,"events_read":2,"archives_verified":2,"offloaded_verified":0,"fields_decrypted":0,"fields_erased":2}
```

5. Compare the counters with drill coverage requirements. A zero count means that path was unexercised. `offloaded_verified` counts the subset of verified archive rows that required a block from the object store. Include streams with live keys, erased keys, database-packed archives and offloaded archives when those paths are required. On failure, keep the restore isolated. Check target identity and migration status for schema failures, backup cut and inventory for continuity failures, object versions for cold failures, and the wrapper and erasure record for key failures. For a state mismatch, check the reference state and application build. Repeat against a corrected isolated copy.

## Evidence and limits

- The catalog comparison uses the existing migration planner within the same database snapshot as the event scan. Its constraint, trigger, permission and Timescale policy limitations apply. No migration SQL runs.
- Versions must start at one and increase by one in global sequence order. Gaps in global sequence numbers are normal. Expected versions and inventory catch omitted tails and streams. Later events are excluded. Empty scopes and zero watermarks are refused.
- A stream that [was a record](migrations.md#turning-a-record-into-an-aggregate) is folded from its baseline. The events the baseline covers are not folded, but their archives are still checked.
- Cold verification bypasses serving caches and verifies packed size, JSON, integrity and row identity. Offloaded rows require the referenced block and authenticated event bytes. Legacy local archives without identity evidence fail closed. External objects and wrapping keys must stay stable while the database snapshot is read.
- Each stored event is decoded twice into fresh inputs and folded into two fresh states. Both canonical states must match each other and the independent expected digest. The check covers persisted aggregate JSON at the cut. It cannot prove every intermediate payload was identical, or determinism across all executions.
- PII checks cover the current registry's declared event fields and resolve fork key aliases from the restore. Known erasures exercise absent effective keys and zero-value replay. They cannot prove physical deletion from other backups or key systems. The checker does not inspect snapshot payloads, projections, record contents, effects, uploads or unreferenced objects.
- Work scales with the selected event prefix and manifest. The checker holds a database snapshot for the run and reads ordered event rows, 500 at a time, retaining one cold block at a time per stream. Application folds, archive readers and wrapper implementations execute in process and must return for cancellation to finish. The checker issues no repair, restore, dispatch or deployment operations.

## Synthetic GCS restore drill

Run the loopback exercise first. It uses the real `gcs` client with an
in-process JSON API endpoint, no credentials or cloud requests.

```sh
go test ./providers/gcs -run '^TestGCSRecoveryDrill' -race -count=1 -v
```

For a **live** exercise, independently confirm an isolated non-production
project and a dedicated disposable archive bucket. The project **number**
is the numeric owner returned by the bucket API, not the project ID. Use
staging-only application default credentials with `storage.buckets.get`,
`storage.objects.create` and `storage.objects.get`. Require uniform bucket
access and enforced public access prevention. Do not attach upload triggers.
Use a short lifecycle policy for the staging bucket: the test creates new
encrypted objects under `loom-archive/v1/`, never overwrites or deletes them,
and discards its temporary database and synthetic wrapping key. Storage and
transfer charges may apply. Never use a production bucket.

```sh
go test ./providers/gcs -run '^TestGCSRecoveryDrill$' -count=1 -v -timeout=3m -args \
  -dr.staging-project-number="${STAGING_PROJECT_NUMBER:?}" \
  -dr.staging-bucket="${STAGING_BUCKET:?}" -dr.confirm-upload
```

Check for `mode: live staging`, a passing test and a verified report with
four offloaded events, two decrypted fields and two erased fields. Partial
flags or a bucket owner mismatch fail before upload. Matching the supplied
number establishes ownership, not whether the project is safe to use.

The exercise dispatches two synthetic streams into a fresh SQLite database,
shreds one stream key, archives both, then takes a consistent `VACUUM INTO`
copy. A fresh store reader and independently expected state digests verify
the copy. It also simulates missing keys, an unconfigured store and an
unavailable block without deleting anything in GCS. Finally it restores the
live stream **on the copy** and checks its state with no store configured.
This tests the GCS data path, not a PostgreSQL backup, production KMS access,
a full application recovery or a bucket outage.
