# Claude Code review follow-up — test-first fixes

This follows the independent review of the initial uncommitted runtime
changes. Production code was changed only after adding reproducing tests
for the confirmed defects. Cases that already behaved correctly were
verified rather than described as newly fixed bugs.

## Findings and disposition

| Finding | Regression / check written first | Resolution |
|---|---|---|
| P1 push configuration reconciliation | Fake broker replies with server attributes, default wrappers, infrastructure-owned OIDC, URL drift and credential drift. Tests failed with unwanted updates and erased fields. | Reconcile only endpoint and explicitly configured OIDC identity/audience. Clone existing config to preserve server/operator fields; absent Loom credentials never remove existing authentication. |
| P2 heartbeat timing / observability | Real 150ms beat at a 100ms poll failed; status claimed a stale instance was active; fake-clock stale episodes emitted no errors; process handled a second event after expiry. | Independent 5s query budget, 30s minimum liveness/freshness window, query-start timestamp, status/GraphQL fields, once-per-episode ERROR logging and per-event checks. |
| P2 shutdown cancellation | Push/pull in-flight completion tests returned cancellation instead of success; the real foreign-reaction test failed to write dedup. | Stop new deliveries immediately. Pub/Sub active deliveries get 5s after subscription cancellation to finish and write dedup; bus close and unrelated request/transport cancellation remain hard aborts. |
| P3 recovery-wake test | Changed the startup-wake drain to block until the guaranteed wake arrives. A separate temporary-copy mutation removing the recovery wake now fails the test. | The assertion can no longer mistake the startup wake for recovery. |
| P3 real pgx idle probing | Added repeated real timeout/ping cycles, then a remote notification, asserting the same backend PID and retained LISTEN registration. | Passes against pgx v5.10.0 and local Postgres 16. A per-call interval seam keeps the real-socket test fast without a mutable global. Custom pgx context-watcher configurations remain deployment-specific. |
| P3 failed Start / ErrStarted | A failed subscription initialization left standalone work disabled. | Keep the worker beat barrier unpublished until initialization succeeds. A separate registration gate prevents foreign reactions during initialization. Clarify that ErrStarted includes a start in progress. |
| P3 fan-out slice capacity | Appending to a limited borrowed tail overwrote another buffered event. | Return a capacity-limited slice, preserving zero-copy reads while forcing append to allocate. |
| P3 GraphQL forwarding leak | Two pending results plus a failed first HTTP write produced a deterministic synctest deadlock in graphql-go's unguarded send. | Cancel and drain the result channel in the background on SSE exit so the upstream forwarder can exit without holding the HTTP handler open. An uncooperative subscriber test covers the handler lifetime; resolvers must still honor cancellation/deadlines to avoid retaining their own work. |
| P3 SSE initial flush | A setup disconnect recorded both 200 and 500. | Distinguish unsupported streaming from an error after headers were committed. Return without writing another response on setup disconnects. |
| P3 MemoryBus semantics | Verified publishing with no active subscribers succeeds and does not replay later. | Document explicitly that MemoryBus is non-durable, including cancellation/no-subscriber behavior. |
| P3 default push audience | Source inspection found `New` already defaults audience to the endpoint. Added a regression for configuration construction. | The constructor concern was not a confirmed bug. Centralize the fallback as defense in depth; retain signature/audience verification and the verified-email check. |
| P3 invalidation versus in-flight reads | A paused reader reinserted a pre-flush batch; an old key unwrap and alias query refilled invalidated caches. All three tests failed. | Buffer epochs reject reads spanning a flush; cache epochs prevent stale in-flight key/alias reads from repopulating caches. Already-returned data in an active handler cannot be recalled. |
| P3 README wording | Source/documentation check. | Clarify that pool budgeting covers listener plus lease and that listener sessions are closed/replaced on reconnect. |

## Evidence and limits

The failing and passing test outputs from this session are retained under
`/tmp/loom-review-fixes/`. Tests live in `review_heartbeat_test.go`,
`review_cache_pg_test.go`, `review_probe_pg_test.go`, existing background
and fan-out test files, and the GraphQL/Pub/Sub packages. The temporary-copy
mutation did not modify the working repository.

Real Postgres tests use real database time and transactions. Fake-clock
tests cover retry, drain, stale transitions and the two-result subscription
leak. The broker admin tests use a real in-memory gRPC transport with
server-shaped responses, not a live Google project. Production Cloud Run,
actual Pub/Sub/IAM integration, and custom pgx watcher behavior still need
staging validation. The previously documented lease, pool, external-call,
and scale-to-zero limits still apply.


## Follow-up verification

Claude Code's follow-up confirmed the prior P1/P2 items resolved and
retracted the constructor/default-audience concern. It then found three
smaller issues, also addressed test-first:

- `Status` versus `Start`: the race test reproduced an unsynchronised beat
  barrier and "newest" during initialization. The barrier is now published
  atomically and starting is reported inactive until the first beat.
- GraphQL draining: an uncooperative subscriber test showed synchronous
  draining retained the HTTP handler. Cancellation plus background draining
  releases the handler while still unblocking the library forwarder.
- Explicit bus drain: `gpub.Bus.Shutdown(ctx)` now stops new work, drains
  pull and active push deliveries, closes resources, and honors an earlier
  caller deadline with an abort. `Close` remains the hard-abort path.
  Fake-time tests cover active push/pull, deadline expiry, rejected new work,
  and concurrent/idempotent Shutdown/Close calls.

The 30s minimum window intentionally also lengthens peer liveness after an
unclean crash; this is now explicit in the Cloud Run guide. Clean shutdowns
remove the instance row rather than waiting for that expiry.


A focused final Claude check confirmed the startup/status and HTTP-drain
corrections and found one publish-ordering issue in the new shutdown API.
A real Pub/Sub client against a paused fake gRPC publisher reproduced an
accepted publish being cancelled before its flush. Graceful shutdown now
flushes the publisher before cancelling its result contexts; hard Close or
an earlier shutdown deadline still aborts. `Close` documentation explicitly
states that it waits for handlers, while `Shutdown(ctx)` has a bounded caller
wait even when a handler ignores cancellation. These cases have regression
tests as well.

## Final validation

The final all-package `go test ./... -count=1 -timeout 10m` passed with real
Postgres 16. Race checks passed for root, GraphQL, Pub/Sub and loomtest,
plus focused cross-instance watch/election/generation/deadline scenarios.
Pub/Sub tests passed ten repeated race-enabled runs, including the
real-client/fake-broker publish-drain regression. Static analysis, CLI
builds with output outside the repository, and diff-format checks passed.

One intervening full run exposed an existing test-isolation defect: the
handover assertion queried cluster-wide advisory locks by only their low
key half. A concurrent isolated test database could supply another lease's
name. A two-database regression reproduced it; the assertions now filter by
database, advisory-key kind and both key halves, matching the runtime's
already-scoped lookup. The new regression and handover scenario passed
three repeated race-enabled runs before the final successful suite.

Test outputs are under `/tmp/loom-review-fixes/`. The temporary Postgres
container was removed after validation. No production resources, commits,
pushes or PRs were created.


## Integration with current main

Before PR preparation these changes were rebased onto `3f140eb`, which
introduced Storage and the single-process SQLite backend. The port keeps
SQLite's early generation refusal and no-LISTEN/no-remote-notification
behavior, adapts raw-Postgres test call sites to the Storage interface, and
adds a SQLite startup/local-watch regression.

The combined backend run exposed a clean-cancellation restart issue:
known loop claims could remain leased after a look's context was cancelled.
A deterministic test failed before the fix and now covers active/remaining
batch cleanup and preserving a replacement lease on both backends. The
release uses a short background context and compares the original lease
expiry token; process crashes or unknown/unread claims still fall back to
lease expiry. Repeated restart testing also found a stale receipt in the
new SQLite test fixture; its script and receipt are now reset together.

PR-preparation validation outputs are under `/tmp/loom-pr-validation/`.
The Postgres suite uses an isolated real Postgres 16 server. The SQLite
suite deliberately supplies a nonexistent Unix-socket DSN for Postgres-only
helpers, matching the no-Postgres CI job; SQLite startup, durability,
retention and restart scenarios execute, while Postgres-only tests skip.
Local passing runs do not substitute for the repository's signed node
attestation / merge gate.


The targeted Storage integration review found no blocking integration
regressions. Its two non-blocking coverage gaps were then covered explicitly:
cancellation after one look's bookkeeping commit but before the next look,
and a SQLite claim whose read-back fails after its lease update. Both leave
no abandoned known claims; the replacement-lease test still proves cleanup
cannot clear a newer owner's token.
