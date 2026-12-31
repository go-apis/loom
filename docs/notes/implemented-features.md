# Using the features from the December review

See [verification, raw results and screenshots](../measurements/features.md).
Run `Client.Migrate` on the new runtime first. This adds `loom_dedup_blocks`
and `loom_shred_epochs`, as well as any declared typed tables or series.
Upgrade every instance that may shred keys before using online rebuilds and
**every consumer before compacting receipts**. Test on a copy before rollout.

## Foreign deliveries and replay

```loom
service orders
consume billing.InvoicePaid { paid_at: timestamp }
entity PaymentView { paid_at: timestamp }
projection readBilling -> PaymentView { on billing.InvoicePaid }
```

Declare `consume` explicitly. This is the contract that the generated
projection will persist, so declare all fields needed for future folds and
apply the correct data classification. The schema checker rejects a bare
foreign subscription without a payload. Configure the services to share
`Config.Bus`, publish the source event, migrate, and call `Start` on both
clients. A private default memory bus cannot receive another client's events.

All local projections share one subscription, `<service>.loom-projections`.
It verifies the source and persists the decoded event and a receipt together
before acknowledgement. Local checkpoints follow **delivery order**, not the
producer's sequence. The local log uses `@billing/Invoice` as the aggregate
type to separate imported streams from local ones. It keeps the namespace,
aggregate ID, version and event time, and neither republishes the event nor
runs local dispatch policies. Normal rebuilds and [online rebuilds](online.md)
read the local log. They cannot invent events from before the subscription:
replay any missing source history in order at cutover. Use an ordered durable
bus in production. Erasing data in the producer does not erase independent
copies in consumers; propagate erasure to the owning services.

For a frozen export from the old library, see [legacy manifest and replay
verification](legacy.md). The adapter requires a verified expected state;
keep its manifest and ordinal history stable across retries.

## Deduplication and retention

`GET /dedup`, the Issues tab and `Client.DedupStats` show the number and
oldest timestamp of remaining individual receipts and the number of packed
blocks. Compaction is explicit; there is no age-based deletion.

```go
// Use a source position known to be through the replay window.
n, err := client.CompactDedup(ctx, "shipOnPayment", "billing", through)
// For the shared projection inbox use loom.ProjectionInbox as the process.
```

This packs positive `billing:<seq>` receipts for one service/process into
63-bit blocks in transactions of at most 512 receipts. Only observed bits
are set. Holes remain eligible even below `through`; legacy negative ordinals
and nonstandard keys remain individual, and so does a receipt whose number a
dead letter or a waiting retry of the process still has, and the receipt of a
dismissed dead letter while nothing else with its number was handled, or of a retried,
redriven or dismissed event that names the receiving service as its source. The count returned is receipts moved,
not events skipped. Cancelling or restarting is safe. Blocks retain replay
protection indefinitely, so sparse streams may still grow substantially.
This does not replace idempotent effects for simultaneous process deliveries.
**Do not downgrade to a reader that ignores the blocks after compaction.**

## SQLite

- `Client.Entities` chunks IDs in groups of 512. It omits absent rows, scopes
  by namespace and works on document and typed projections, and on `@table`
  aggregates without a projection. See also
  [projection waits](waits.md), [typed tables](typed.md) and [series](series.md).
- `Client.LoadMany`, `Client.Records` and a transaction's `Dispatch` batch in
  groups of at most 256 on both stores. A transaction from `Client.Begin` is the
  store's one writer from the start; see
  [your own transaction](../../README.md#many-commands-in-your-own-transaction).
- Set `loom.Config{SQLitePath: path, SQLiteListIndexes: true, Registry: reg}`
  before `Migrate` to create `loom_entities_newest` and `loom_records_newest`.
  These indexes speed up newest-first document lists at a write cost. False
  skips creation; it does not remove previously created indexes.

## Gateway, files and operations

- [Single joins](joins.md) and [list joins](listjoins.md) batch automatically.
  [GraphQL budgets](budgets.md) and tenant throttling are opt-in.
- [Range reads and signed downloads](downloads.md) work with the directory,
  GCS and S3 stores. Signing requires remote-store configuration. Keep the
  service API private and authorize callers before issuing a URL.
- [Performance](perfui.md) charts local rates, step durations, errors and
  sampled lag for up to one hour. It is not durable fleet history.
- The Issues tab now rebuilds online with progress and cancellation. The
  old unqualified HTTP request still performs a reset and replay.
- `loom-example` now pins the generator to its runtime version. Run its
  `./smoke.sh` with `PG_URL` pointing at a disposable PostgreSQL database.
