# Loom feature review — 2026-12-20

**Historical baseline.** See [implemented features and rollout](implemented-features.md) for current behavior.

Review of the Loom runtime, storage, schema and generator, gateway, console,
transports and tests at `79dce56`, alongside `loom-example` (`0f59f37`)
and legacy `eventsourcing` (`d51d9ca`). This is a prioritized proposal, not
an assertion that every deployment needs every feature. **Reproduced**
means a local command or database operation demonstrated the gap; the
remaining items are code-review findings. No production data was used.

## First: prevent silent failures and make the supported paths work

1. **Foreign-event projection diagnostics.** Reproduced: `loom check` accepts
   the schema below. `sdl/parse.go` registers `billing.InvoicePaid` as
   foreign, but `Schema.Validate` checks the projection's entity, event and
   key without rejecting that source. `runner.go` runs projections on the
   local log; only processes subscribe to the bus. Reject this combination
   with a diagnostic pointing to a process that emits a local event. Before
   adding direct support, specify durable ingestion, redelivery dedup and
   how to reconstruct the projection from history. Test both live delivery
   and rebuild; subscribing to new events alone isn't enough.

   ```loom
   service orders
   entity Summary { status: string }
   projection readBilling -> Summary { on billing.InvoicePaid }
   ```

2. **Batched SQLite entity reads.** Reproduced on a freshly migrated
   document projection: `Client.Entities(ctx, "Summary", "demo", ids)`
   with one UUID fails with `unsupported type []uuid.UUID, a slice of array`.
   `client.go` binds the slice to PostgreSQL `ANY`. Provide a bounded
   SQLite `IN` path, chunked to respect bind limits. Compare results with
   individual `Entity` calls including duplicates, missing IDs, more than
   one batch and a matching ID in another namespace.

3. **SQLite typed tables and series, or an early capability error.**
   Reproduced with the orders fixture's `Tables` and `Series` registered
   separately: `Migrate` reports `no such table: information_schema.columns`
   and `no such table: pg_extension`, respectively. Generated SQLite DDL
   alone doesn't imply runtime support. Cover migration, repeat migration,
   update, filters, pagination, batch folds and time buckets on real files.
   Until then, reject unsupported configurations before applying partial
   DDL. See [the existing compatibility issue](https://github.com/go-apis/loom/issues/225)
   and [the document-query scope](sqlite-query-compatibility.md).

4. **A version-matched example and a generator smoke check.** Reproduced:
   the pinned `v0.1.0` demo ships an order, but the README recommends
   `@latest`. Using this checkout's generator in a copy, `generate --check`
   flagged seven orders and six billing files. Regeneration then broke four
   `loomgen.Impl` field initializers. Pin runtime and CLI together, bind
   `Order`, `ShipOnPayment`, `Invoice` and `RaiseOnOrder` through the new
   `Impl` methods, and cancel workers **before** closing the pool. In a
   disposable copy these changes passed both generation checks and a real
   PostgreSQL demo: `OrderPlaced → InvoiceRaised → InvoicePaid → OrderShipped`,
   with `OrderSummary.Status=shipped` and `TotalCents=4000`. Make that a
   repeatable test, not just a README transcript.

## Next: reduce operational cost and improve visibility

5. **Online projection rebuild.** `Client.Rebuild` in `runner.go` deletes
   current rows and resets the checkpoint before replay. Readers can see
   empty or partially rebuilt views. Support a shadow build, progress and
   cancel, then switch at a verified log head. Test a concurrent append,
   rebuild failure, restart and shredding during catch-up; never switch
   back to stale plaintext.
6. **Batch distinct GraphQL join keys.** `graphql/loader.go` memoizes
   identical keys per execution but still reads each *distinct* key.
   `BenchmarkJoinLoader` verifies 1, 10 and 100 underlying reads for 100
   parents. Group compatible reads by client, entity and namespace; keep
   missing-row and per-field error behavior. Verify that subscriptions see
   fresh values. SQLite first needs item 2.
7. **Console performance history.** Issues already shows current runner
   lag, and Overview shows event counts. Add time windows for throughput,
   fold duration and lag trends with drill-down by runner. Use existing
   OTel instrumentation where available; don't add per-event writes just
   for the console. Distinguish missing telemetry from zero activity.
8. **GraphQL work budgets.** `Config.MaxDepth` bounds nesting but not
   breadth or total list fan-out. Add optional per-execution budgets for
   selected fields, nested list work and subscriptions, with separate
   tenant-level throttling at the gateway or ingress. Verify rejection
   before resolver work and keep introspection usable.
9. **Authorized large-file downloads.** `Client.ServeFile` in `api.go`
   copies the whole object through the service. Add range support for
   seekable stores and optional short-lived signed downloads for remote
   stores. Verify `206`, `416`, namespace checks, expiry and the expected
   behavior after shredding. Public URLs and resumable uploads don't
   provide private resumable downloads.

## Only when migration or retention requirements justify it

10. **Legacy event adapter with a replay-parity gate.** `gpub.Codec`
    exists, but `eventsourcing/es/event.go` lacks Loom's `global_seq`.
    `runner.go` currently deduplicates by service and sequence. A JSON
    decoder alone could collapse distinct legacy events onto one key.
    Require explicit versioned identity including service, namespace,
    aggregate type, ID and version, plus actor/metadata mapping. Verify
    replay order and final state against sanitized fixtures before cutover.
    Keep the legacy library bugfix-only.
11. **Dedup growth visibility and safe retention.** `loom_dedup` has a
    lookup and insert in `runner.go`, but no comparable cleanup in
    `retention.go`. Expose counts and age, then define a delivery/replay
    watermark before offering compaction. Never delete dedup keys solely
    by a short TTL: a late delivery must not repeat an external effect.

## Not missing

The `POST /projections/{name}/rebuild` handler and console action already
exist (`api.go`, `console.html`). Command versioning and upcasts, field
visibility rules, S3 multipart storage, series retention and percentile
buckets are also implemented. None should be counted as a new feature.

Claude independently reviewed the backlog and implementation. The
foreign-projection finding was then checked with the local CLI. The
console already displays **current** lag, so the proposal here is history,
not another lag counter. See [runtime measurements](../measurements/runtime-performance.md)
for the benchmark suite, controls and tradeoffs.
