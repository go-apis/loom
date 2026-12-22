# Recovering a workflow turn

For `@loop` services. See [the loop design](../adr/0012-a-loop-is-declared-per-aggregate-and-a-wait-is-built-in.md)
and the [backlog](workflow-backlog.md) for work beyond these guarantees.

## Implementing a look

- Read current state each time. A look is a short decision, not a worker
  running a build. The runtime claims up to 50 instances at once, checks the
  database lease before entry, and refreshes a still-owned claim when earlier
  turns used more than a second of its 30 seconds. It reserves the last fifth
  for settlement. Pass the supplied context to every operation. A callback
  ignoring cancellation cannot be forcibly stopped by Go.
- Store long-running work as a request, return, and examine the response on
  another turn. Agent and approval requests commit with their waits. An offer
  happens after that commit. Use `LookingAt(ctx).Agent` and `.Approval` before
  asking again: an intentional request after settlement starts a new attempt.
  An answer arriving during a stale re-ask wins.
- `agent:` and `approval:` are managed wait prefixes. Do not create or replace
  them with `Wait` or `WaitFor`, or clear them with `EndWait` or `StopWaiting`.
  `EndWait` returns an error and `StopWaiting` ignores them. Use the request's
  answer or deadline. Rename any application waits using those prefixes.
  `LookDone` cannot retire an instance while a managed wait remains active;
  asking for new work and declaring completion together fails the turn.
- The final transaction checks the lease token and live database time. A lost
  claim cannot commit new requests, delete the loop or overwrite its successor.
  This does **not** reverse an external effect or an already dispatched command.
  Make commands idempotent. For a remote offer, reuse the same operation key
  until acceptance is resolved. Never infer a failed offer from a timeout.

## Supervised children

When the supervisor is known, completion, parking and wait-expiry notes
commit with the child change. A failed note write leaves the child able to
retry. A successful parent turn consumes only the notes it saw. If a turn
fails or loses its lease, its notes can be delivered again. Make downstream
commands idempotent; this is not exactly-once execution. `RestartChild` is
still a separate write after the parent turn.

If loading a child fails, Loom can notify its last recorded supervisor about
parking. On a first load failure there may be no such record; monitor parked
instances directly too. A PostgreSQL parent lock timeout rolls the turn back
and logs the contention. The claim is shortened to at most two more seconds
without changing the deadlines or increasing the failure count.
SQLite reads adjacent arrays from older versions and rewrites them as a single
list on the next successful append or settlement.

## Diagnosing a stall

Read `client.LoopsStatus(ctx)` from a trusted service context. `Ready` counts
runnable rows, `ExpiredLeases` is the subset awaiting reclamation, and
`OldestReady` is a separate sample that can be nil if another worker just took
it. `Failing` and `Parked` can overlap those counts; do not sum them. Use
`client.LoopDue(ctx, aggregate, namespace, id)` to inspect a known instance.
Check its deadline, wait owner, failure count and last error before intervening.
Look for sustained age, not a single expired lease. Do not expose service-wide
status to an unscoped tenant.

The existing Mesh adapter checks signed callbacks and uses a deadline if a hook
never arrives. Expiry is **not** proof the provider never finished. Ordered feed
reconciliation, recovery of historical orphan rows and a durable remote cancel
receipt are separate work. Do not use retries as a substitute for reconciliation.

## Reproduce

Set `LOOM_TEST_PG` to a reachable disposable PostgreSQL test server with database
creation rights. The focused tests exercise PostgreSQL and SQLite in subtests.
Check for skips. Run benchmarks separately from parallel loads.

```sh
go test -race . -run '^TestWorkflow' -count=1 -v
go test . -run '^$' -bench '^BenchmarkWorkflow(Turn|Store)$' -benchmem -count=5
```

[Recovery](../../workflow_recovery_test.go) drives real claim batches.
[Supervision](../../workflow_handoff_test.go) interrupts child settlement
before commit and hides a successful commit reply.
[Lease and provider races](../../workflow_mesh_test.go) inject specific handoffs
against both stores. [Candidate rework](../../workflow_nft_test.go) exercises a
synthetic product policy. These use a fake provider, not a live Mesh node or
production verification service.
