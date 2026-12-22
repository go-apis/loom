# Temporal lessons for Loom workflows

Design review and recovery evidence. See the [workflow backlog](workflow-backlog.md).
Keep Loom's level-triggered model: a turn reads durable state and decides what
is due. Temporal is a research reference only. Implement the selected patterns
in Loom without a Temporal service, SDK or second event log.

## First fix: a finished child must leave a recoverable handoff (W04)

[Temporal's History Service](https://github.com/temporalio/temporal/blob/main/docs/architecture/history-service.md)
commits mutable state and follow-up tasks together. A processor can then retry
delivery. The distinction matters even when both sides use one database.

**Before the repair:** a supervised child calls `LookDone`.
[The loop runner](../../looprun.go) commits the child's deletion in `looked`
and only afterwards calls [`noteParent`](../../supervise.go). Inject one
failure on that insert, restore writes and poll three times. The parent had
no due row beforehand, so the note should have created one. These are counts
of `ChildDone` notes delivered to the parent callback, not job executions.

| Store | Normal | One interrupted insert | Child due row remains after interruption |
| --- | ---: | ---: | --- |
| PostgreSQL | 1 | 0 | No |
| SQLite | 1 | 0 | No |

This is an injected write error, not a process kill or proof of a historical
incident. A parent that already polls and can reconstruct completion from
other state may still make progress, but its completion note is lost.

**Local repair and evidence:** `looked` now writes the parent note in the
child transaction before the final lease check. A failed write or expired
claim rolls both changes back. No dispatch or network call is made inside
that handoff. [The regression](../../workflow_handoff_test.go) exercises the
real claim, callback and settlement paths on both stores:

| Fault | Durable state immediately afterwards | After recovery |
| --- | --- | --- |
| Parent write fails | Child remains; no parent note | One completion after retry |
| Commit succeeds, reply lost | Child gone; parent ready | One completion, no replayed child |
| Stale child attempts completion | No parent wake | Current claimant owns the outcome |
| Parent write fails while parking | Child not parked without a note | One parking note after retry |
| Two siblings finish, one wait expires | Three pending notes | All three delivered together |
| Parent fails while another child finishes | Both notes remain | Both delivered on retry |
| Lease expires after parent write | Child remains, note rolled back | No stale completion or park |
| PostgreSQL parent row busy | Claim released, no failure charged | One notification on retry |
| Child state fails to load at failure limit | Last recorded supervisor notified | Parent sees parking reason |

SQLite previously concatenated JSON text, so two sibling writes could leave
adjacent arrays instead of one list. The SQLite append now preserves both
arrays' elements and reads legacy adjacent arrays on upgrade. Pending notes
are still delivered after removing a supervision declaration.

The tests inject write and acknowledgement faults. Parent callbacks can be
retried, so effects must be idempotent. Use an attempt identifier when
deduplicating child outcomes because one child can finish multiple runs.

The reverse handoff now commits `RestartChild` with the parent's successful
settlement. The external inbox commits a deduplicated observation and wake
together and gives the look a bounded batch. Its cursor permits replay in
acceptance order. The inbox requires a live loop for each new delivery.
[Workflow recovery](workflow-recovery.md) describes rollout and integration.

## What to apply next

W13 brings these states and decisions together in Loom’s operator console.

| Temporal pattern | Loom application and test |
| --- | --- |
| [Activity failure detection](https://docs.temporal.io/encyclopedia/detecting-activity-failures) | **W06/W07/W08:** distinguish queue age, attempt runtime, time since progress and total time across retries. A live lease with a frozen step is not progress. Test a worker renewing indefinitely and a job with no eligible worker. A queue delay should not cause a second submission to the same queue. |
| [Signals, queries and updates](https://docs.temporal.io/sending-messages) | **W10/G06:** build authorised start and operator decisions on the W04 inbox. Require explicit authorization to create a missing workflow, return a decision result, and keep status reads side-effect free. Test duplicate decisions and late delivery after closure. |
| [Nexus operations](https://docs.temporal.io/nexus/operations) | **W05/W11/A01:** assume at-least-once delivery. Keep a stable operation ID, persisted intent, status, cancellation and receipt. Reconcile ambiguous acceptance before retrying. Extend [Once and reconciliation](../../effects.go); do not replace them with a second effects journal. |
| [Parent close policy](https://docs.temporal.io/parent-close-policy) | **G02/G03:** decide separately whether a group has a verdict and what happens to unfinished children. Test cancellation, waiting for evidence and explicit transfer to another owner. Late results must not reopen a superseded candidate. |
| [Worker versioning](https://docs.temporal.io/worker-versioning) and [history replay](https://docs.temporal.io/develop/go/testing-suite) | **G01/W09/T04:** pin the plan and decision version. Resume old fixtures on a new build and compare next commands, deadlines, effects and repair IDs without live calls. Refuse incompatible changes or migrate explicitly. [Generation election](../adr/0010-a-newer-generation-takes-the-process-lease.md) and [aggregate replay](replay-verification.md) alone do not test those decisions. |
| [Schedule overlap and catch-up](https://docs.temporal.io/schedule) | **G02/T01/W12:** preserve [current tick semantics](../../schedules.go) by default. For long operations let the product skip or buffer one pending run and bound catch-up. Simulate downtime spanning three ticks; verify the intended number of runs. |

For the first product exercise, start two Quality checks for candidate A.
One finishes with a blocking finding; its sibling keeps renewing without
progress. Block A immediately, durably schedule one repair, and apply the
chosen sibling policy. Interrupt the parent handoff, restart, and submit a
late passing result for A after candidate B starts. Only evidence for B can
approve B. The framework guarantees delivery and recovery; the product owns
the verdict.
