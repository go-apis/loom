# Inspecting and restoring archives with loom

Use `loom archive` against an existing migrated database. The status, preview, cost, verify and restore commands
require a deployment registry file and an exact service, namespace and
aggregate. Choose the database explicitly with `--postgres` (standard PG
environment variables) or `--sqlite FILE`. For a private GCS archive, pass
the bucket name to verify or restore and provide Application Default
Credentials through the job environment. The job identity needs object-read
access. Local archives need no bucket or cloud identity.

## Bind the deployment registry

Export the policy from the same configured `loom.Config` used by the service,
after assigning its generated or application registry, `Retention` and
`RetentionDryRun`. For example, a service binary can write this from a
deployment subcommand with `writeArchiveRegistry(os.Stdout, cfg)`:

```go
func writeArchiveRegistry(w io.Writer, cfg loom.Config) error {
	return json.NewEncoder(w).Encode(cfg.ArchiveManifest())
}
```

Distribute that JSON file alongside the matching release. It contains the
service name, a format version, restore permission and a map of aggregate
names to effective ages (nanoseconds) and ended-workflow rules. The exporter
does not serialize database settings, keys, handlers or credentials. The
stock CLI only reads data from this file. Regenerate it whenever deployment
settings or the registry change. The CLI cannot detect that an otherwise
valid manifest for the same service is stale. Restrict who can supply the
manifest and grant write privileges only to the restore job. The manifest
is configuration, not an authorization boundary.

## Commands

```sh
# Use the same scope for each invocation (POSIX shell).
set -- --registry /etc/orders/archive.json --service orders --namespace west --aggregate Order
loom archive status "$@" --postgres
loom archive preview "$@" --postgres
loom archive verify "$@" --postgres --bucket orders-private --after 0 --limit 100

# Local SQL archives in a SQLite database.
id=f9a9aa14-adc5-4079-ab9e-fdd2a7525469
loom archive restore "$@" --sqlite ./orders.db --stream "$id"
loom archive restore "$@" --sqlite ./orders.db --stream "$id" --execute
```

| Command | JSON on stdout |
| --- | --- |
| `status` | One inventory object with `hot`, `archived`, `offloaded`, and `pinned` event counts. Pinned events are included in hot, offloaded events in archived. |
| `preview` | One `RetentionPreview` object with policy, inventory, eligible events and logical byte counts for the selector. Each query uses live data. |
| `cost` | One object with the scoped storage estimate, request and retrieval volumes, unit prices, costs and assumptions. See [Estimate archive object costs](#estimate-archive-object-costs). |
| `verify` | One cold verification page, including `checked`, `verified`, `last_sequence`, local/remote counts, byte totals and any failures. |
| `restore --stream UUID` | Dry run. Prints cold verification pages as newline-delimited JSON for that stream, stopping at an empty page or the first failing page. |
| `restore --stream UUID --execute` | One object such as `{"restored":3}` after the stream transaction completes. Previously restored events stay pinned. Retrying with no archived events returns zero. |

For verify, pass the returned `last_sequence` as the **exclusive** `--after`
cursor with the same selector. Continue until `checked` is zero, even after
a short page. The default limit is 100, the range is 1–250, and the API also
bounds pages by packed bytes. An empty namespace selection or unknown
aggregate name is rejected. A known aggregate or stream with no matching
archived events produces a successful empty verification. Concurrent archive
moves can introduce an older sequence behind a cursor. Start a fresh sweep
at zero to include those rows.

| Exit | Meaning |
| --- | --- |
| 0 | Requested operation completed, including an empty match. |
| 1 | Configuration, database, store setup, cancellation, output or execution error. |
| 2 | Invalid invocation, registry format, or selector mismatch. |
| 3 | Completed verification checks found at least one integrity failure. Inspect the reported sequence and reason. |

Inspection uses read-only SQLite access or a PostgreSQL session with
read-only transactions by default. It does not migrate, start workers,
modify archive rows or fill archive caches. Grant the inspection role SELECT
on `loom_events`, `loom_event_archive` and, for workflow policy checks,
`loom_loop_due`. A restore job needs privileges for the existing
`RestoreStream` transaction and space for any remote staging. Explicit
execution opens an existing SQLite file read-write and honors the exported
retention dry-run setting. Follow SQLite's single-process deployment model
when scheduling a writable maintenance job.

Dry run verifies cold payloads. It does not test write privileges, exercise
the restore transaction, or prove application decoding or PII key recovery.
For verification failure codes, legacy archives and concurrency limitations,
see [cold archive verification](archive-verification.md).

## Inventory orphan candidates across a database

Use the live primary database and the private archive bucket used by **every
service and namespace** in that database. Check the deployment history,
including bucket migrations, before supplying `--confirm-single-bucket`.
Loom v2 references contain a digest and omit the bucket name. A database
with mixed or uncertain bucket assignments cannot establish the required
scope. A matching digest alone cannot establish which bucket a writer used.

```sh
loom archive orphans --dry-run --postgres --bucket orders-private --confirm-single-bucket
loom archive orphans --dry-run --sqlite ./orders.db --bucket orders-private --confirm-single-bucket --grace 72h
```

This command takes no registry, aggregate, service or namespace selector.
Grant SELECT on both event and archive tables with unfiltered visibility,
and GCS permission to list objects throughout the archive prefix. Use a
bucket-wide listing identity without managed-folder or conditional visibility
restrictions. This inventory needs no upload, delete or object-body access.

The Go API accepts a dedicated read-only listing capability. For example,
given a configured Loom client, the confirmed bucket name and a context:

```go
list, err := gblob.NewArchiveLister(ctx, gblob.Config{Bucket: bucket})
if err != nil {
    return err
}
report, err := client.PreviewArchiveOrphans(ctx, list, bucket, 72*time.Hour)
if err != nil {
    return err
}
return json.NewEncoder(out).Encode(report)
```

Each of two passes lists the live generations under `loom-archive/` (including
every GCS page), then streams one database statement snapshot. Local v1
archives are decoded and checked. Every v2 reference must fit a listed block.
Invalid or missing rows, unknown formats, unexpected object keys, incomplete
listings and scan errors invalidate the whole report. The command writes one
JSON object only after both passes succeed. It reads metadata only from the
bucket and never deletes objects. On large deployments, budget for two full
listings, two SQL scans, local archive decompression and memory proportional
to the number of live archive objects.

A candidate has the same key, generation, creation time and byte size in both
listings, lacks references in both snapshots, and predates the start of the
scan by more than the grace period (default 24h, minimum 1m). Choose a grace
longer than the maximum upload-to-commit delay and clock skew. The object and
database inventories are independent snapshots. A stalled writer can publish
a reference after the final scan. Historical generations, backups, replicas,
other databases, other schemas and other buckets are outside this inventory.
No result establishes that an object can be deleted.

`candidate_bytes` sums the live ciphertext sizes in `candidates`. For an
estimated monthly storage charge, divide by the pricing unit (e.g. 2³⁰
bytes per GiB) and multiply by the applicable regional storage-class rate.
Account separately for listing operations, minimum storage durations,
retained versions and soft delete. Recovery requires both the exact encrypted
block and the matching database reference with its event key. Keep database
and bucket backups aligned throughout the recovery window.

## Estimate archive object costs

`loom archive cost` prints one JSON estimate for the exact deployment registry,
service, namespace and aggregate. It uses one read-only SQL statement and needs
no bucket, credentials or object listing. Choose a positive Go duration, a
three-letter uppercase currency label, and a finite nonnegative price for each
unit. Enter zero explicitly for a free unit. The following rates are examples.

```sh
set -- --registry /etc/orders/archive.json --service orders --namespace west --aggregate Order
set -- "$@" --sqlite ./orders.db --currency USD --window 168h \
  --storage-per-gib-month 0.02 --read-per-1000 0.001 \
  --write-per-1000 0.005 --retrieval-per-gib 0.01

# Price a week of observed traffic, including 1.5 GiB retrieved.
loom archive cost "$@" --read-requests 1200 --write-requests 80 --retrieved-bytes 1610612736

# Model one uncached read of every currently referenced block during the week.
loom archive cost "$@" --cold-sweep
```

**Storage.** For each distinct v2 digest the query takes the largest
`offset + length` in scope. Their sum, `minimum_referenced_bytes`, is the
minimum extent implied by the current references. The storage estimate is
`minimum_referenced_bytes / 2^30 × window_hours / 720 × storage_per_gib_month`.
It assumes constant occupancy over the requested window and prorates a 30-day pricing month. The snapshot cannot
recover historical occupancy, confirm object existence or see trailing bytes
whose references were removed or belong to another selector. Different
namespaces can reference the same block, so adding their reports can double
count. Local v1 archives and SQL references incur no object-storage charge in
this model. The scan uses memory proportional to the distinct digests in scope.

**Requests and retrieval.** Supply counter *deltas* for the same window and
selector from existing telemetry. Use object operations and transferred bytes.
For example, the difference between two `Client.ArchiveCacheStats().Downloads`
snapshots on the same running client counts read-path download attempts,
including failures. It excludes upload verification and other cold reads and
has client-wide scope. Use it only when that scope matches, and mark partial
coverage with `--sampled`. Omit a counter if a restart, missing samples or
scope mismatch makes the delta unknown. The estimate never infers bytes from
a cache hit or a logical event size. Read and write costs are each
`requests / 1000 × unit_price`. Retrieval is `retrieved_bytes / 2^30 × unit_price`.
For the observed example, the three traffic estimates are USD 0.0012,
0.0004 and 0.015 respectively, before storage.

`--cold-sweep` is a separate planning scenario with one read per distinct
digest, the minimum referenced byte volume and zero writes. It assumes each
block can be reused for every event in it during the sweep. An actual restore
can fetch the same block repeatedly. Use either the scenario or observed
counters. In JSON, `traffic` reports the volumes used and `model` records the
inputs. A missing counter gives a null line-item cost even at a zero price.
An observed zero gives zero. `--sampled` prices only supplied counts and
suppresses the total. Missing counters or missing/unrecognized archive rows
also yield a null total. Inspect `unknown_events` and `assumptions` alongside the
line items. Metadata inspection does not verify payload integrity.

These planning estimates exclude unreferenced objects, retained generations,
minimum storage periods, network egress, provider pricing tiers, discounts and
taxes. Currency is a label with no exchange-rate conversion. Applications can
obtain the same report via `Client.EstimateArchiveCost` with an
`ArchiveCostModel`. A nil traffic counter represents unknown usage.
