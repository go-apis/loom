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

### Classifying a failure

Return a `*loom.WorkflowFailure` from a look or process reaction. Set its
class (work, infrastructure, capacity, dependency, permission, cancellation
or invalid result), stable code, remedy and recovery owner. For example:

```go
return nil, &loom.WorkflowFailure{
    Class: loom.FailureCapacity, Code: "no_worker",
    RetryAt: retryAt, Owner: "worker-operations",
    Remedy: "restore capacity for the required worker kind",
}
```

- With a retry time, a look retries at or after that time and its normal
  backoff, within `LoopFailureLimit`. Zero retry time parks immediately.
  Classified looks use the default finite limit when legacy parking is disabled.
  `LoopDue` reports the failure and effective retry time. When parked, the
  operator wait carries the recovery owner and deadline. Incoming observations
  remain durable while held. After resolving the cause, an authorized caller
  can end `loom.LoopParkedWait` with `EndWait`, or the supervisor can use
  `RestartChild`. The operator deadline is a review target.
- A reaction uses its declared `@retry` budget for classified retries.
  Without that policy or a retry time, it parks on the first failure.
  Inspect the retry time and failure on `/timers` or the parked failure in
  `DeadLetters`. Classified failures stop at the declared budget. After
  remedying the cause, an operator can redrive the letter. An unresolved
  `OnceReconciled` effect still requires provider reconciliation or verified
  resolution after a delivery parks.
- Read `AgentRecord.Failure()` for provider observations and use `Result`
  to decode finalization. Missing, null and undecodable finalization return
  errors. Validate the report's required fields, candidate and evidence in
  the product. Check `Settled()` before reading the result. In earlier
  versions, returning a result decoding error from a look triggered ordinary
  backoff. Returning the classified error from `Result` now parks the look
  on the first terminal or decoding failure, with `mesh` as the owner,
  until explicitly resumed. The clock example's `DecideTicket` follows this
  pattern. Handle the result in your look if your product needs a different
  recovery decision.

### Recovering a Mesh offer

Run `Migrate` before starting the upgraded agent loops. Inspect the request
with `client.Agent(ctx, aggregate, namespace, id, name)`. `OfferAttempts`
counts offer attempts, including probes. `OfferFailure` shows the latest
failure and `OfferUncertain` tracks unresolved acceptance from any earlier
offer. A failure obtaining the product token is a definite permission
failure. `Failure()` continues to report acceptance uncertainty when an
earlier attempt might have reached Mesh. A successful same-key receipt
resolves acceptance. A signed finalization can still settle the matching
open attempt before its deadline.

After a failed offer, the next attempt is eligible in 2 seconds, then 4
seconds. After `AgentOfferLimit` (three attempts), Loom probes at intervals
of at least 30 seconds while the loop is runnable. `OfferRetryAt` and the
structured failure's `RetryAt` report the next eligible time when it fits
before the original deadline. The loop timer drives retries after recorded
failures. Wakes can run the look earlier and the offer stays gated. If a
runner stops mid-offer before recording a response, the request holds a
30-second reservation and a later eligible look can recover it under the
same key. Polling, time spent performing an offer, loop backoff and holds
can delay recovery. At expiry, the retry schedule ends with the attempt.

For example, a synthetic candidate requests build attempt 1 at 12:00:00
with a 12:05:00 deadline. Mesh returns 403 at 12:00:00, 12:00:02 and 12:00:06.
Earlier W06 code left attempt 1 stranded at three offers. With paced
recovery, restoring authorization at 12:00:20 lets the 12:00:36 probe
obtain the job under attempt 1's original key. The candidate waits for
valid signed finalization before starting its next check. Authorization,
severity policy, required checks and repair counts belong to the product.

### Reacting to an event

Read `loom.LookingAt(ctx).Event` in the callback and check current aggregate
state to decide which application wait to end with `loom.StopWaiting`.
Events pending in the claim snapshot coalesce into a single flag. A successful
settlement consumes that input, and a failed or superseded turn can see it
again. An event committed after that snapshot stays pending for another look,
even when the current callback calls `LookDone`. A payload-free `WakeLoop`
sets `Woken`, while `Event` reports pending event input separately.

For example, a look starts waits for the potter and carter at 12:00:01.
The clock steps back and the potter's answer commits at 12:00:00. The next
claim still reports `Event: true`, so the callback can stop the potter's
wait. At the deadline, only the carter's wait expires and the callback sees
`Event: false` if nothing else arrived.

Run `Migrate`, then make the upgraded loop runners the newest generation
before enabling upgraded writers. Older PostgreSQL instances can keep writing
events while the upgraded generation runs the looks. Settlement records the
event timestamps alongside the pending versions.
A legacy event can be detected even when its timestamp moves backward. For
example, if a runner claims a look at 12:00:01 and an older
instance writes an event stamped 12:00:00 before the callback starts, even
`LookDone` leaves the loop scheduled for another turn with `Event: true`.

Rows with no event version initially use timestamp ordering. Until the first
upgraded settlement establishes a baseline, an older write stamped at or
before the last look can be missed. A legacy write that leaves both timestamps
unchanged is indistinguishable. If only the outside timestamp changes and an
explicit wake arrives, that change can look like the wake. Upgraded writers
advance versions even when their timestamps match.

During a rolling upgrade an older runner can handle an upgraded writer's
event and leave the loop active. That runner leaves the pending version intact.
For example, an upgraded writer commits an answer at 12:00:00 and an older
look handles it at 12:00:01. The next upgraded look sees `Event: true` again.
After a successful upgraded settlement, a payload-free wake reports
`Woken: true` and `Event: false` if no new event has arrived.

Due times, expiry and leases still use the database's wall clock. A clock step
or polling delay can move when a callback runs relative to its deadline. An
event arriving before a deadline does not by itself end an application wait,
so check the domain state when handling expiry.

## Supervised children

When the supervisor is known, completion, parking and wait-expiry notes
commit with the child change. A failed note write leaves the child able to
retry. A successful parent turn consumes only the notes it saw. If a turn
fails or loses its lease, its notes can be delivered again. Call
`RestartChild(ctx, child.ChildRef)` during the parent's look to unpark an
existing child and make it due immediately. The restart commits with the
parent's successful settlement, including `LookDone`. It clears the
child's failure count and parking wait, preserves its other waits, and
invalidates any old child claim. Loom uses the child's recorded supervisor
and requires both instances to be in the same namespace. Make downstream
commands idempotent.

If loading a child fails, Loom can notify its last recorded supervisor about
parking. On a first load failure there may be no such record; monitor parked
instances directly too. Commands returned by a supervised turn commit
together with its handoff. After three PostgreSQL lock-contention failures,
Loom probes the blocking row every 30 seconds and resumes the turn when the
lock clears. `LoopDue.Contention` shows the blocked target, operator, reason
and next recovery deadline. Contention preserves pending input and uses a
separate budget from look failures. SQLite serializes writers and reads
adjacent arrays from older versions, rewriting them as a single list on the
next successful append or settlement.

## Delivering external observations

Run `Migrate` and upgrade the loop runners before enabling inbox producers.
In your delivery handler, verify the sender and authorize the service,
namespace and target. Pass the provider's stable delivery ID and JSON payload
to the bound client.

```go
cursor, err := client.DeliverWorkflowMessage(ctx, "Item", namespace, itemID, loom.WorkflowDelivery{
    Source: "worker", DeliveryID: deliveryID, Payload: payload,
})
```

Acknowledge the provider after success. If the commit reply is lost, retry
with the same key. Within a service, the namespace, source and delivery ID
identify the first accepted payload. A retry to the same target returns its
original cursor, even after closure. Reusing the key for another target
returns `ErrWorkflowDeliveryConflict`.

A delivery can arrive before the first look or wait, as soon as the target has
an active loop row. A new delivery to an unknown or closed target returns
`ErrWorkflowInactive`. Arrange start and retry at the caller. If your product
reuses a target for later runs, put the run or attempt ID in the observation
and check it in the look.

Read `loom.LookingAt(ctx).Inbox` in the look to process up to 100 pending
messages in acceptance order. Successful settlement handles that batch.
Failure or lease loss can expose it again, so use the delivery key or cursor
to make commands and effects idempotent. Later arrivals wake another turn.
Use `client.WakeLoop(ctx, aggregate, namespace, id)` for a payload-free nudge
and check `Looking.Woken` at the next claim. Wakes coalesce and preserve earlier
deadlines. The loop poller reads the durable schedule without a notification.

Use `client.WorkflowInbox(ctx, aggregate, namespace, id, after, limit)` to
replay accepted messages, including handled messages and closed targets.
Start at cursor zero and continue from the last cursor returned for that
target. Loom orders by acceptance, so use provider sequence or result metadata
if your product needs to interpret out-of-order messages. Replay is read-only.
The inbox has no automatic retention. Keep payloads small and use references
for large or sensitive results.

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

## Example recovery timeline

The synthetic Runsheet fixture pins findings and finalization to an item,
tenant, candidate and policy revision.

| Input | Durable outcome |
| --- | --- |
| A receives two blocking findings, one duplicated. Its completion notification is lost. | Restart reads both findings and creates one repair for A. A rejected comment parks independently. |
| B starts. A's late success arrives. B's finalization is missing, invalid or times out. | B remains held by delivery with a recovery deadline. There are zero integration decisions and the repair count stays at one. |
| Delivery authorizes recovery and the interrupted check produces fresh evidence for B. | One integration decision for B. The comment can be redriven separately. |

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
[Reverse handoff](../../workflow_w04_test.go) and [inbox](../../workflow_inbox_test.go)
exercise failed settlement, reopened stores and recovery through the loop timer.
[Lease and provider races](../../workflow_mesh_test.go) inject specific handoffs
against both stores. [Candidate rework](../../workflow_nft_test.go) exercises a
synthetic product policy. These use a fake provider, not a live Mesh node or
production verification service.
