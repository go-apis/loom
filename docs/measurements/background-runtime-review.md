# Background runtime review — 2026-12-19

## Scope and outcome

Reviewed the runtime's startup, local-event readers/fan-out,
checkpointing, process election, generation beats, notification sessions,
REST/GraphQL streaming, bus subscription lifetimes, relay, timers and loop
claims. Added targeted tests and benchmarks; existing generator, schema,
query and end-to-end tests remain part of validation. This is a
source-level review and local measurement, not an inspection of production
Cloud Run configuration or a production load test. No production access
was used. The adjacent `eventsourcing` and `loom-example` repos were not
modified.

The largest deployment constraint is unchanged: request-throttled or
scaled-to-zero instances cannot reliably run background workers. See the
[Cloud Run guide](../cloud-run.md) before tuning poll intervals.

## Issues fixed

| Area | Problem | Change / regression coverage |
|---|---|---|
| Startup | Workers launched before head/checkpoint/subscription initialization could fail; repeat `Start` launched duplicate worker sets | Fallible initialization precedes local launches; failed attempts cancel partial subscriptions; successful/concurrent duplicate starts are rejected; Postgres startup-failure/retry/concurrency tests |
| LISTEN recovery | Missed log notifications never refreshed raw watchers on reconnect; missed key-shred/alias notifications left cached keys/plaintext behind | Successful subscription invalidates key/alias/log caches and wakes consumers, even without a subsequent write; real backend-termination and missed-notification tests |
| Session ownership | Cancellation could release a still-LISTENing session into the request pool | Listener sessions are closed on exit; single-connection pool test verifies requests inherit no LISTEN state |
| Idle connection loss | A silent/half-open notification socket had no application probe | 30s idle wait followed by a bounded 5s ping; fake-time keepalive, immediate-delivery, cancellation and probe-timeout tests |
| Generation freshness | Failed first beats or an old successful beat could permit work with no current knowledge of newer instances | Generation-aware work requires a successful beat within a 30s-minimum liveness window, with a separate 5s query budget; status/logging exposes staleness, process steps recheck per event; fake-time and real slow-beat/recovery tests |
| Notifier lifetime | One idle goroutine survived indefinitely after each client's first append, including short-lived clients that never started runners | Burst-scoped, mutex-coalesced notifier exits when idle and restarts for later appends; concurrent burst/closed-pool tests |
| Fan-out allocation | Each append past 1,024 events copied the full retained tail | Slide an immutable window; amortize copies when capacity runs out. Borrowed tails remain valid. Trim/old-tail tests and batch-size benchmarks |
| Sparse sequences | Coverage inferred from the first buffered sequence mistook other services' sequence gaps for missing events | Track the actual reader/eviction boundary; sparse-log, eviction and flush tests prevent unnecessary direct SQL reads |
| Streams | REST and GraphQL ignored write/flush failures, retaining watches or subscriptions after disconnects | Propagate stream errors; GraphQL explicitly cancels the subscription context; fake-time poll/heartbeat/disconnect tests |
| Subscription lifetime | MemoryBus retained cancelled subscribers; Pub/Sub pull ran until bus close rather than subscription cancellation; push retained old callbacks | Remove cancelled consumers, stop new deliveries and allow a bounded 5s Pub/Sub drain, preserve replacement handlers; fake-time drain/reconnect and real dedup tests |
| Retry latency | Three failed attempts slept 100ms + 200ms + an unused final 300ms | Sleep only between attempts; reject cancelled work before another attempt. Fake-time success, exhaustion, persistent/not-ready and cancellation cases |
| Push authentication/config | Audience validation did not verify the configured service account; same-URL credential changes were ignored | Require matching verified email after token validation; reconcile endpoint/configured OIDC fields while preserving server/operator fields and infrastructure-owned authentication. Identity-claim and server-shaped fake gRPC regressions |

One existing deadline integration assertion observed a look callback
before the separate bookkeeping commit and immediately required the wait
row to have changed. It now waits for the commit-visible outcome rather
than assuming callback and commit are atomic. The focused deadline,
election, GraphQL subscription and cross-service scenarios passed after
that change.

## Measurements

Linux/amd64, Intel Core i9-14900HX, Go 1.26.4. Microbenchmarks use three
runs each; numbers below are approximate medians, not production latency
SLOs. They isolate the in-memory path from network/database work.

| Benchmark | Before | After | Allocation before → after |
|---|---:|---:|---:|
| Fan-out ingest, 1 event | 2.21 µs | 0.12 µs | 9,728 → 280 B/op |
| Fan-out ingest, 20 events | 2.36 µs | 0.40 µs | 9,728 → 747 B/op |
| Fan-out ingest, 200 events | 7.59 µs | 3.06 µs | 23,296 → 4,778 B/op |

The first post-change comparison measured about **10× faster** single-event
handling; the final three runs above measured about **18×**, with **97%
less allocation** in both. CPU timings vary with load on this shared
machine; the allocation reduction is the more stable result. Raw
[before](background-bench-before.txt), [after](background-bench-after.txt)
and [Postgres](background-bench-postgres.txt) outputs are kept alongside
this report.

Wake/broadcast costs scale with consumer count and allocate nothing in
these benchmarks; they are not the dominant database/HTTP cost.

Real local Postgres 16 (Docker, durability disabled for test isolation):

- dispatch + commit + NOTIFY + remote LISTEN/Watch: **3.8–4.7 ms/op**;
- existing one-command/new-stream dispatch benchmark: **2.4–2.5 ms/op**;
- existing 500-event stream load benchmark: **1.3–1.4 ms/op**.

These database benchmarks ran alongside validation on this shared machine.
They are useful reproducible baselines, not a before/after database-speed
claim. The remote-watch benchmark uses a one-hour poll and waits for the
initial LISTEN refresh, so each measured wake must come from the remote
notification path. It includes dispatch, not just notification latency,
and excludes projection catch-up, HTTP and external APIs. Re-run in a
quiet environment and in staging with production database/network latency.

## Remaining limits and next priorities

These are **not solved** by the fixes above:

1. **Worker availability on Cloud Run.** Always-allocated CPU and at least
   one live worker are required for continuous local work. Push handles
   foreign messages only. An equal-generation follower cannot evict a
   CPU-throttled leader. Generation freshness prevents new work based on
   a stale beat after resumption; it cannot run a frozen goroutine or
   fence an external call already in flight.
2. **Claims can expire before a batch finishes.** `looprun.go` leases 50
   looks for 30s and runs them serially; `timers.go` leases up to 50 timers
   for 5 minutes and also runs them serially. Queue time counts against
   the lease. Slow calls can let another instance reclaim an item while
   the original is still working. Prefer small/per-item claims or bounded
   workers with renewal and a fencing token. External effects still need
   idempotency/reconciliation; do not call this exactly-once execution.
3. **Long calls block unrelated work.** One process runner walks events
   serially, loop/timer batches are serial, and watchdog hooks run inline.
   There is no default per-reaction timeout. Use context-aware external
   clients and explicit deadlines now; consider bounded parallelism by
   aggregate/ordering key, with cancellation and lease ownership designed
   together rather than spawning unbounded goroutines.
4. **Relay transaction and publishing latency.** `drainBatch` holds a
   transaction/connection across `Bus.Publish` (already documented in
   ADR 0002). Pub/Sub waits for each publish result, while its batching
   delay is 100ms: serial low-volume sends may pay that delay per message
   rather than form a batch. Benchmark with a real broker before choosing
   lower delays or an async ordered publish/claim protocol. A memory-bus
   callback that dispatches also needs another connection.
5. **Pool exhaustion remains possible.** `StepConcurrency` is not a global
   background-work limit. LISTEN + leader + relay + heartbeat + request
   pressure can still exhaust a small pool. Large autoscaled pools can
   exhaust the server. Add pool-wait telemetry/load tests and consider
   separate session/worker/request budgets.
6. **Streaming reload amplification.** Every log wake can reload every
   document/list subscription, and each idle stream has a 2s fallback.
   Add event-type/key-aware subscriptions or shared result refreshes;
   benchmark SQL rates with realistic watcher counts. Per-write deadlines
   for slow clients are still worth adding: error propagation only helps
   once a write/flush returns.
7. **Lifecycle APIs.** There is no explicit worker readiness or bounded
   `Stop`/`Wait`, and no API-only/listener-only worker role. Add those
   before treating cancellation as a proven graceful drain. `Start` is
   now intentionally one successful call per client; standalone
   `StartRelay` remains a separate caller-managed entry point.
8. **Invalidation is not durable revocation.** Reconnection flushes stale
   key/plaintext caches, but notifications are not a durable invalidation
   log, a client never started does not listen, and data already copied
   into an in-flight handler cannot be recalled. If cross-instance key
   revocation needs a strict bound, introduce versioned/expiring caches or
   store-side checks, not stronger promises about NOTIFY.

## Reproduce

Use an isolated Postgres with permission to create/drop test databases:

```sh
export LOOM_TEST_PG=postgres://postgres:mysecret@localhost:5432/postgres

go test ./... -count=1 -timeout 10m
go test . ./graphql ./gpub ./loomtest -race -count=1 -timeout 5m
go vet ./...

# Fast, deterministic fake-clock tests (no injected production clock needed).
go test . ./graphql ./gpub -run 'Watch|StreamLoop|SSE|Reaction|NotificationSession|Newest|Push|Pull' -race

# In-memory timing/allocation comparisons.
go test . -run '^$' -bench 'Fanout|WatchBroadcast' -benchmem -count=5

# Database/network path, not a fake-clock benchmark.
go test ./internal/e2e -run '^$' \
  -bench 'BackgroundRemoteWatch|PerfDispatchOne|PerfLoadALongStream' \
  -benchtime 3s -benchmem -count=3
```

`testing/synctest` supplies fake time for real runtime sleeps, timers and
context deadlines. The keepalive uses a small session interface so tests
can replace only the network operation, not the timing rule. A real-pgx test
also exercises repeated timeouts/pings on the same LISTEN backend, using a
short per-call interval instead of mutating process-wide clock settings. Postgres
integration tests deliberately use real time/transactions: advancing Go's
fake clock does not advance Postgres's clock.

Postgres tests **skip** when no database is available. Check that they
actually executed; a green no-database run is not equivalent to the
validation above. Pub/Sub emulator integration tests require
`PUBSUB_EMULATOR_HOST` separately. The new push/lifetime/admin tests use
in-memory fakes and run without it; real Google token signature validation
and real Cloud Run scheduling remain staging checks.


## Follow-up review

Claude Code's independent review identified regressions in the first pass.
See [the test-first follow-up](background-review-fixes.md) for each finding,
the tests added before fixes, the checks performed, and the limits retained.
The original green suite did not cover all of these production-shaped cases.
