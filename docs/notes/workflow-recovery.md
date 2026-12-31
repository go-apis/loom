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
  An answer arriving during a stale re-ask wins, as does one arriving while a
  look withdraws the approval (`WithdrawApproval`): the loop then stays, even
  if that look said `LookDone`, and its next look reads the answer.
- `agent:`, `approval:` and `loom.operation:` are managed wait prefixes.
  `Wait`, `WaitFor` and `EndWait` return an error for these names.
  `StopWaiting` ignores them. Rename any application waits using these
  prefixes. Use the agent or approval answer, `WithdrawApproval`, its deadline, or the operation
  APIs to settle the associated work. `LookDone` cannot retire an instance with
  an active managed wait or operation run. Opening an agent or approval and
  declaring completion together fails the turn.
- The final transaction checks the lease token and live database time. A lost
  claim cannot commit new requests, delete the loop or overwrite its successor.
  A turn that freezes a plan or advances an operation commits its commands in
  this transaction too. Make independently dispatched commands and external effects
  idempotent. For a remote offer, reuse the same operation key until acceptance
  is resolved. Never infer a failed offer from a timeout.

### Freezing an operation plan

Run `Client.Migrate` before using the plan APIs. It creates the additive
`loom_operation_plans` table on PostgreSQL and SQLite. Existing loops can
continue as before. Products opt in by staging plans in their looks.

Give each operation a stable ID within its loop instance. A new candidate or
intentional replan gets a new ID. In the look, load that ID before reading
current policy or calculating a new deadline. If the plan exists, use the
stored snapshot. For example, a look can use the following flow with a
candidate ID, its digest, the product's policy revision and JSON snapshot,
and an absolute deadline.

```go
plan, found, err := loom.LoadOperationPlan(ctx, candidateID)
if err != nil {
    return nil, err
}
if found {
    return nextCommands(ctx, plan) // application logic reads the frozen plan
}

plan = loom.OperationPlan{
    ID: candidateID, Version: loom.OperationPlanVersion, InputDigest: digest,
    PolicyRevision: policyRevision, Policy: policyJSON, Deadline: deadline,
    Groups: []loom.OperationGroup{
        {ID: "build", Heading: "Build", Children: []loom.OperationChild{
            {ID: "compile", Heading: "Compile", Requirement: loom.OperationRequired},
            {ID: "unit", Heading: "Unit tests", Requirement: loom.OperationRequired},
        }},
        {ID: "quality", Heading: "Quality", Children: []loom.OperationChild{
            {ID: "compat", Heading: "Compatibility", Requirement: loom.OperationRequired,
                DependsOn: []string{"compile", "unit"}},
            {ID: "perf", Heading: "Performance", Requirement: loom.OperationAdvisory},
        }},
    },
}
if err := loom.FreezeOperationPlan(ctx, plan); err != nil {
    return nil, err
}
return nil, loom.WaitFor(ctx, loom.Wait{
    Name: "candidate-review", Owner: "reviewers", Deadline: plan.Deadline,
})
```

Group and child IDs share one namespace within the plan. Dependencies name
children, including children in other groups. Empty groups, unknown or repeated
dependency IDs, cycles, duplicate IDs, and omitted requirement flags fail
validation. An all-advisory plan needs `AdvisoryOnly: true`. Zero group and
child deadlines inherit from their parent. Explicit deadlines may be earlier
and are stored as UTC instants. The product supplies the input digest and the
non-null JSON policy. Include the policy values needed to resume the operation.

A turn can stage one plan. The snapshot becomes readable only after the turn
commits. A lost lease, failed command, or rolled-back transaction discards the
new plan, returned command events, and requests from that turn. If commit
succeeded before an acknowledgement was lost, a restarted look finds the plan.
Restaging the same normalized snapshot is idempotent for the plan write. JSON
whitespace and deadline offsets are normalized. Keep group, child, dependency,
and policy member order stable if restaging, or load the existing snapshot
first. Changing the contents under the same ID fails the turn with
`ErrOperationPlanConflict`. Use the committed plan and application state to
decide whether to issue further commands.

For example, `tenant-a` starts candidate A with policy `p17` and a **Build**
heading over Compile and Unit tests. After restart, A still has that heading,
both required checks, `p17`, and its original deadline. Candidate B can use
policy `p18`, the heading **Compile and test**, and advisory Unit tests under
the same child ID. Reading A still shows the original snapshot.

Use `Client.OperationPlan(ctx, aggregate, namespace, aggregateID, operationID)`
for an authorized read outside a look, including after `LookDone`. Plan
snapshots are stored separately from events and are absent from event exports.
`loom workflow inspect` can show the waits recorded by the look and the
grouped progress once a run exists. Read the full plan through the Go API.
`LoadOperationPlan` requires a database-backed look.
A product can use the snapshot with its own scheduler or opt in to Loom's
child dispatch and join.

### Dispatching and joining operation children

Run `Client.Migrate` before deploying this version on PostgreSQL or SQLite.
It adds `loom_operation_runs`. Existing plans stay readable and acquire
execution state when a look first advances them. Copy the runtime tables
along with the event log when moving an active deployment. Plan and run
state and grouped history are absent from event exports.

In the parent look, call `AdvanceOperation` once per active operation ID on
every turn. You can freeze a new plan in the same look. The first advance
fixes the per-operation concurrency limit, per-child attempt budget and
wait owner. On later looks, a zero `Dispatch` uses the stored settings.
For example, a look can call:

```go
turn, err := loom.AdvanceOperation(ctx, candidateID, loom.OperationAdvance{
    Dispatch: loom.OperationDispatch{
        MaxConcurrent: 4, MaxAttempts: 2, Owner: "build-ops",
    },
}, commandForAction)
if err != nil {
    return nil, err
}
if turn.Run.Joined {
    loom.LookDone(ctx) // when the enclosing workflow is also finished
}
if turn.Joining {
    return []loom.Command{recordJoin(turn.Run)}, nil
}
return nil, nil
```

`commandForAction` constructs a product command for each start, stop or
transfer. Use that command to commit a durable work request or update an
existing child. The builder can run again after rollback, so keep I/O in
the resulting event's process reaction. For remote work, use
`OnceReconciled` with a stable key derived from the parent, operation,
child, attempt and action. A parent command returned when `Joining` is
true commits with the latch and the action commands. A failed turn retries
these together. A restart after a committed join sees `Run.Joined` and
`Joining == false`. The product decides its next step from the execution
verdict and its own policy.

After authorizing a completion, call
`Client.FinishOperationChild(ctx, parentRef, operationID, childID, attempt, finish)`
from a callback or process reaction. For a local child, a reaction to its
terminal event can deliver the finish after that event commits.
The first valid finish for a running attempt commits with a wake. A replay
returns `(false, nil)` even after a retry or closure. The store clock sets
the acceptance cutoff at the effective deadline, and unstarted, expired,
cancelled or transferred attempts reject new finishes. Supply non-null
JSON on success, a `WorkflowFailure` on failure, or `SkipReason` for an
attempt that ended as skipped. An explicit retry time before the child's
deadline allows automatic retry within the attempt budget. Otherwise a
reported failure settles the child. An authorized caller can
[queue a manual retry](#intervening-in-an-operation-child) while the run
remains open and the child has time and attempts left. Dependents start
after successful prerequisites and settle as dependency failures if a
look observes a settled prerequisite without success. The per-operation
limit counts outstanding Loom attempts.
Remote acceptance, termination and provider concurrency still belong to
the work provider. Reconcile ambiguous acceptance before reporting an
attempt as failed.

To close early, pass an `OperationClose` through `OperationAdvance.Close`.
Once committed it survives restart and subsequent looks can omit it.

| Mode | Unfinished children |
| --- | --- |
| `OperationCloseCancel` | Cancel queued work and issue a stop command for each running attempt. |
| `OperationCloseWait` | Cancel queued work and pending retries. Let running attempts finish until the earlier of their child deadline and the absolute close deadline. Issue stop commands for attempts still running at expiry. |
| `OperationCloseTransfer` | Issue a handoff command for every unfinished child to `Owner`. The action includes the prior child state and existing attempt number, or zero for unstarted work. The recipient continues the work through the product's own command or workflow. |

Cancel and timeout settle Loom's responsibility and request a provider
stop. A remote termination receipt is separate. After transfer, the
original parent stops tracking the transferred children. `LookDone` leaves
a parent with any open operation scheduled. While work is open,
`loom workflow inspect` can show its `loom.operation:` wait, owner and next
retry or deadline. Use `LoadOperationRun` in a database-backed look or
`Client.OperationRun` for an authorized read, including after closure.
The run gives the current attempt and its finish for each child. Use the
[grouped view](#inspecting-grouped-operations) for earlier attempts and
evidence references. Finish writes for a parent serialize on its loop row
and update the run snapshot and history.
The limit and snapshot are scoped per operation. Deployments needing a
shared provider quota should enforce it in the execution provider.

**A child that waits for a person is a running child.** It uses one of the
`MaxConcurrent` slots until the person's answer finishes it. With a limit of 4, four
such children stop the plan. A child deadline is an absolute time, fixed when the plan
is frozen. So "72 hours from when the step starts" is a limit for your product to keep, not
a child deadline.

**An attempt runs once only if the command handler just records it.** The handler of a
start command runs in the look's transaction, which can roll back and run again. Do the step in
the process reaction to its event, under `OnceReconciled`, with a key of parent, operation, child
and attempt.

Synthetic candidate A for tenant north with three independent checks and a
limit of two:

| Point | Build | Quality | Parent |
| --- | --- | --- | --- |
| First turn | Compile and Unit running | Compatibility queued | Waiting on build-ops |
| Unit finishes first. Restart before the next look. | Compile running, Unit succeeded | Compatibility queued | Durable wake pending |
| Recovered look | Compile running, Unit succeeded | Compatibility starts | Waiting on build-ops |
| Compile reports a retryable failure. Its retry timer fires. | Compile attempt 2 running, Unit still succeeded | Compatibility succeeded | Waiting on build-ops |
| Compile succeeds. Its report is redelivered. | Both succeeded | Compatibility succeeded | One join and one committed parent transition |

### Reading group outcomes

Set `OperationGroup.OutcomeMode` when freezing the plan. The mode and each
child's required or advisory designation apply for the life of that plan.

| Mode | When the group passes |
| --- | --- |
| `OperationAllRequired` (default) | Every required child has a successful result. An advisory-only group can pass immediately. |
| `OperationAllSettled` | Every required child has a successful result and all advisory children have settled for the parent. |

Both modes block as soon as a required child settles without a successful
result. This includes failure, skip, cancellation, transfer, and deadline
expiry without a report. A result that has yet to arrive or a failure waiting
for retry leaves that gate pending. A duplicate or a result from a superseded
attempt or another operation ID cannot satisfy the current gate. A skip
report uses `loom.OperationFinish{SkipReason: "fixture unavailable"}`. Loom
records the reason, ends the child without retry, and keeps dependent work
from starting. Advisory children can still be prerequisites of required work.

Read `turn.Outcome` after `AdvanceOperation` to use the proposed verdict in
the look's commands. Outside a look, call
`Client.OperationOutcome(ctx, parentRef, operationID)` for the committed
verdict, including after the parent retires. It returns `found == false`
until the first advance commits. Read `Client.OperationRun` for child
states or accepted skip reasons. A blocked group makes the operation
blocked. Otherwise the operation passes once every group passes. Products
interpret result payloads, make release decisions, and choose whether to
request an early close.

Group settlement, the verdict, and the parent join are separate. All-required
can pass with advisory work in flight. Both modes can block while siblings
are running or cancellation is pending. The verdict itself issues no
stop commands and the existing `Joining` latch still governs the final
parent transition. A stop command records a request. The provider confirms
termination separately. Any, quorum, and automatic fail-fast are unavailable.

Synthetic candidate A with default **Build** and all-settled **Quality**:

| Point | Build | Quality | Operation |
| --- | --- | --- | --- |
| Starts | Compile required and Unit advisory running | Compatibility required and Benchmark advisory running | Pending |
| Compile succeeds, then the runner restarts | Passed while Unit runs | Pending | Pending |
| Compatibility reports a skip | Passed | Blocked while Benchmark runs | Blocked |
| The parent closes with a bounded wait that expires | Passed, Unit cancelled | Blocked, Benchmark cancelled | Blocked and joined. Stop commands are committed, with provider confirmation still pending. |

Group outcomes use the existing plan and run JSON. Earlier plans that omit
the mode use all-required, and earlier accepted results retain their meaning.
Use keyed Go literals for
`OperationGroup`, `OperationFinish`, and `OperationTurn` when updating a
caller because those structs have new fields. Upgrade writers before
enabling explicit skips. An older writer can discard the skip reason when
it rewrites a run snapshot.

### Repairing a rejected input

Run `Client.Migrate` before using the repair APIs. It adds
`loom_operation_repairs` on both stores. Existing plans and runs keep their
behavior, and the migration creates no repair obligations for old results.
Deploy versions of your look that use the repair journal before enabling
the new path for an item.

Freeze each candidate under its own operation ID and give identical inputs
the same canonical `InputDigest`. After the product rejects a committed
plan, call `RecordOperationRepair` in its look with the original operation ID
and the findings. When the decision uses child state, use the result of
`AdvanceOperation` in that look so a racing finish or intervention can
trigger a fresh decision. Use stable finding IDs and immutable evidence
references. On the first call that returns `opened`, return a durable work
command and record its owned wait in the same look.

```go
repair, opened, err := loom.RecordOperationRepair(ctx, rejectedID, findings)
if err != nil || !opened {
    return nil, err
}
err = loom.WaitFor(ctx, loom.Wait{
    Name: "replacement-input", Owner: "delivery", Deadline: repairBy,
})
if err != nil {
    return nil, err
}
return []loom.Command{requestRepair(repair)}, nil
```

Loom commits the obligation, command, wait, and handled inbox deliveries
under the same lease. Retrying after a rollback can propose the same command.
Replaying after commit returns `opened == false`. Keep external submission
in a process reaction and use a provider key stable across retries. Send
notifications from a separate reaction so a notification failure has its
own retry or hold. Use the same original operation ID to append late
findings in subsequent looks, including after a replacement starts.
An identical finding is idempotent. An existing finding ID with a different
reference returns `ErrOperationRepairConflict`.

When a fix arrives, authorize it and call
`StageOperationReplacement(ctx, rejectedID, replacementPlan)` in the look.
It freezes the new plan and reserves the replacement input for that item.
On `true`, record the new active candidate in product state, end the
repair wait, and advance the replacement or leave a durable next action.
These changes commit together. An unchanged digest returns
`ErrUnchangedOperationInput`. A conflicting replacement or reuse of a
previously rejected or reserved input returns `ErrOperationRepairConflict`.
An exact replay returns `false, nil`. Keep the same frozen plan on replay,
including its absolute deadlines.

Use a distinct approval name for each candidate and policy revision.
Validate reports against the namespace, item, candidate, policy and attempt
before accepting them. A valid signature can authenticate a failed check.
Track release eligibility, permissions and severity rules in product code.
Use a classified hold on missing evidence and require authorized resume.
Only retry the interrupted operation attempt once its prior termination is
established and its retry window and budget permit it.

`loom workflow inspect` shows the product wait or recovery hold, owner and
deadline. Use `Client.OperationRepair(ctx, parentRef, inputDigest)` to read
the committed obligation, findings and replacement after authorizing the
item. The read works after `LookDone`. Appending a finding requires a look,
so a product that accepts late findings after closure must arrange an
authorized way to schedule one. The repair APIs apply to workflows that call
them. Ordinary plan advances still follow their frozen dependencies and
deadlines.

The [store-backed loomtest fixture](../../loomtest/workflow_g04_test.go)
produced this synthetic SQLite timeline.

| Point | Observed state |
| --- | --- |
| Before restart | Two of three concurrent blocking deliveries for A were accepted. A had a durable wake and wait, with zero repair and integration decisions. |
| After restart | Build 3/3, Review 1/1, Quality 1/3 with two blocking findings, Evidence 1/1, Integration 0/1 and blocked. One repair carried F1 and F2. The comment went to a separate dead letter. |
| B starts | A late F3 appended to A's repair. A's late success and approval left B waiting. Reclaiming an expired lease exposed B's missing finalization and a `review_park` hold owned by delivery, with a review deadline. |
| With recovery | Fresh B evidence on attempt 2 reused seven other checks. The validation completed and one integration decision committed for B. |
| Without recovery | Restart and another wake left the hold visible, with eight starts for B and zero integration decisions. |
| Read-only investigation | The renamed groups produced one follow-up and one recorded case, with no repair build, comment, or integration decision. |

The fixture exercises local delivery, signature verification with a synthetic
key, and a failed comment reaction. Validate provider delivery, production
signing and GitHub access in the consuming product.

### Intervening in an operation child

Read `Client.OperationRunControl` for the child state, current controls, and
run version. Show the version with the state the operator reviews.
Authenticate the actor and authorize the action for the service, namespace,
parent, operation, and child in your product. Pass that reviewed version with
the actor and reason.

```go
record, err := client.InterveneOperationChild(ctx, parentRef, "candidate-A", "compile",
    loom.OperationIntervention{
        Action:          loom.OperationPauseChild,
        Actor:           actorID,
        Reason:          "Review worker configuration",
        ExpectedVersion: reviewedVersion,
    })
```

| Action | Effect |
| --- | --- |
| `OperationPauseChild` | Holds queued work and automatic retries. A running attempt keeps its slot, can finish, and can time out. If its failure schedules an automatic retry, that retry stays paused. |
| `OperationResumeChild` | Clears the hold. Dispatch still needs capacity, successful prerequisites, and any existing retry time to arrive. |
| `OperationCancelChild` | Settles an unfinished child as cancelled. A running attempt has the `stop_pending` control until the next successful `AdvanceOperation` commits its `OperationStopAttempt` command. Products handle provider termination and confirmation. |
| `OperationRetryChild` | Queues a failed child with an accepted failure report. The next dispatch allocates a new attempt within the existing budget and deadline. An expired or unconfirmed attempt, a skip, and a cancellation are ineligible. |

A paused child retains its frozen deadline and can settle if a prerequisite
fails or the parent closes. A paused required child is still unfinished. A
cancelled required child blocks. Retrying a reported failure makes that child's
gate pending again while the new attempt is outstanding. A retry affects only
the addressed child and never revives dependents that already settled.

Interventions are available on committed runs before the child deadline and
before close or join. A parent that wants time for human review can defer
`AdvanceOperation` on a failed run, with a bounded product review wait that
ends by the operation deadline. A successful advance can immediately join
when every child has settled. The normal loop parking hold has its own
resume action.

The version covers the whole run. A concurrent completion, timeout turn, or
action on another child can return `ErrOperationVersionConflict`. Refresh
the run and have the operator review the new state before submitting again.
`ErrOperationInterventionInactive` means the requested transition is
unavailable. Accepted actions append actor, reason, store timestamp, and
before and after child state in the same transaction as the change and
parent wake. After a lost response, read
`Client.OperationInterventions(ctx, parentRef, operationID, 0, 100)` and page
after the last returned `Version` to inspect history, including after join.
Rejected calls produce no intervention record. Access to this history and
redaction of audit fields are product responsibilities.

Synthetic timeline for candidate A, with Build and Quality both required:

| Point | Build | Quality | Operation |
| --- | --- | --- | --- |
| v1 | Compile attempt 1 running | Benchmark queued | Pending |
| v2 | Compile attempt 1 running | Operator pauses Benchmark while queued | Pending |
| v3 | Compile attempt 1 reports failure | Benchmark held | Blocked |
| v4 | Operator queues a retry for Compile, then the service restarts | Benchmark held | Pending. Audit retains the first attempt's failure. |
| v5 | Compile attempt 2 starts after restart | Benchmark held | Pending |
| v6 | Compile attempt 2 succeeds | Benchmark held | Pending |
| v7 | Compile passed | Operator cancels Benchmark before dispatch | Blocked |
| v8 | Compile passed | Benchmark cancelled | Parent joins once |

Run `Client.Migrate` to add the intervention journal on PostgreSQL and
SQLite. The intervention journal starts with newly accepted actions. Upgrade
all operation writers before enabling interventions. Older writers can discard
pause and pending-stop state, so resolve those states before rolling back.

### Inspecting grouped operations

Stop old workflow runners and finish handlers for each service, run
`Client.Migrate`, then start the upgraded writers. Migration creates
`loom_operation_history` on PostgreSQL and SQLite and records a baseline from
each existing run whose current revision is ahead of its recorded history.
If the shared table already exists, the first upgraded write to change such
a run records its prior snapshot and new revision together. A concurrent
or later migration leaves those rows intact. `MigrationPlan` checks the
database catalog. Run `Client.Migrate` on re-upgrade even if the catalog
reports `current`.

Keep the history and frozen plan tables alongside the run table in database
backups. An older writer can advance the snapshot without recording a history
revision after recording has begun. Until recovery, `OperationView` returns
`ErrOperationHistoryGap` and the CLI points to `Client.Migrate`. A rebuild can
still show the last recorded revision during this interval. On re-upgrade,
the baseline restores current states, active controls, and verdicts from the
run. Grouped inspection starts its timeline at that baseline, with older
history rows retained in storage. A missing delta after the latest baseline
is still a history error. The existing plan, run, finish and outcome APIs
keep their signatures. Finishes keep the indexed `joined` flag in sync with
the run snapshot.

Call `Client.OperationView(ctx, parentRef, operationID)` after authorizing
the parent and namespace. It returns the headings in frozen plan order,
group verdicts, child states, active controls, pending prerequisites,
blocking reasons and the recorded attempts. A pause appears as `paused`
while the child's execution status remains unchanged. Cancelling a running
child shows `stop_pending` until the parent turn commits the stop command.
An operator retry reopens the child's elapsed interval and retains the
failed attempt. The next dispatch starts a new attempt. The grouped views
show the effects of operator actions. Use `Client.OperationInterventions`
for the actor, reason, and before and after states.

For new runs, the view is available once the first advance commits. It remains
readable after `LookDone`. Use
`Client.RebuildOperationView(ctx, parentRef, operationID)` to reconstruct it
through the latest recorded history revision using the frozen plan. A rebuild
leaves the database untouched. Plan snapshots and operation history are
stored outside the aggregate event log. Each changed revision retains child
state and control changes and any accepted report. Each live read and rebuild
replays from the latest baseline or the first dispatch. Read work grows with
revision count, including retries and child completions on long-lived operations. The
[T03 scale baseline](workflow-backlog.md#p1--prove-recovery-and-measure-cost)
includes grouped status reads.

On a first upgrade, suppose another service has created the history table
while this service still has a legacy run at revision 2. The upgraded finish
handler can commit a baseline at revision 2 and the finish at revision 3 in
one transaction. Grouped inspection shows the new finish and its evidence,
with the start time unavailable and `history_complete=false`. A subsequent
restart and `Client.Migrate` preserve that view.

In a separate rollback example, an upgraded writer starts four checks at
revision 1. The service later rolls back to a writer that supports operator
actions and predates grouped history.

| Synthetic revision | Writer and action | Grouped inspection |
| --- | --- | --- |
| 2 | Upgraded writer accepts Compile's finish | Compile succeeded. Attempt timing and its evidence are visible. |
| 3 | Operator pauses Benchmark before rollback | Benchmark is running with `paused` control. The action is in the intervention journal. |
| 4–5 | Older writer accepts Unit and Compatibility finishes | Live inspection reports a history gap. Rebuild still shows revision 3. |
| 5 | Upgraded `Client.Migrate` records a baseline | All three finishes and Benchmark's pause are visible. Earlier timing and evidence are unavailable in the grouped view. `history_complete=false`. |
| 6–7 | Upgraded writer accepts Benchmark's finish, then the parent joins | The finish clears the pause. The new evidence and join are visible after restart, with the operator action still in the intervention journal. |

When the history table already exists, the revision 6 finish can also record
the revision 5 baseline atomically if the service has yet to run migration.

An authorized finish handler can record references with the accepted attempt:

```go
accepted, err := client.FinishOperationChildWithEvidence(
    ctx, parentRef, "candidate-a", "compile", 2,
    loom.OperationFinish{Result: json.RawMessage(`{"compiled":true}`)},
    []string{"artifact:compile-report-2"},
)
```

Use product-authorized reference IDs that are safe to display. Loom treats
them as opaque strings. The product controls their contents and access.
Duplicate or superseded finishes leave the original attempt and references
intact. A retry preserves the previous attempt and opens a new interval.
The grouped view shows reference IDs and outcome metadata. Full result
payloads remain in storage and can be read for the current attempt through
`Client.OperationRun`.

```sh
loom workflow inspect --service workflow --namespace north --aggregate Item \
  --id 40000000-0000-4000-8000-000000000008 --operation candidate-a --sqlite workflow.db
```

The summary uses a check list under each frozen heading. Add `--format json`
for the nested version of the summary, or use the existing
`--postgres` connection flag. Inspecting an operation is scoped and read-only.
The default inspect command still shows the loop lease, wait and next action.

Use `ElapsedAt(at)` in Go with the same observation time to compare views.
The JSON includes `observed_at` and the recorded start and end timestamps.
An open interval uses the inspection clock, so clock skew can affect the
display. Operation time spans first advance to parent join. Group time
spans first child dispatch to the last child's disposition. Child time
includes waits between attempts. An attempt starts at Loom dispatch and
ends at the committed finish or local stop or transfer disposition. Provider
execution and termination are observed separately. Baselines report
`history_complete=false`. Attempts before the baseline are available only
to the extent represented by the snapshot, which carries each child's
current state and attempt number. Evidence and timing recorded in later
revisions are visible. The CLI shows unavailable elapsed time where the
start cannot be established.

| Synthetic time | Build | Quality | Operation summary |
| --- | --- | --- | --- |
| 12:00:00 | Compile and Unit start in parallel | Compatibility starts | Pending |
| 12:00:20 | Compile attempt 1 fails and schedules retry. Unit succeeds. | Compatibility reports a required skip with a fixture reference | Blocked while Compile waits to retry |
| 12:00:30 | After restart, Compile attempt 2 starts | Skipped, reason and reference retained | Blocked |
| 12:00:45 | Compile succeeds with a report reference. Both attempts remain visible. | Skipped | Blocked and joined, 45s elapsed |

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
  Inspect the retry time and last error with `Client.Retries` or on
  `/retries`, the classified failure on `/timers`, or the parked failure in
  `DeadLetters`. Classified failures stop at the declared budget. After
  remedying the cause, an operator can redrive the letter, or
  [dismiss it](../../README.md#dismissing-a-dead-letter) if nobody will. An unresolved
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

### Bounding an agent operation

Run `Client.Migrate` before deploying timed readers and runners. It adds
nullable `loom_agents.timing` metadata on PostgreSQL and SQLite. Use upgraded
loop runners and Mesh hook handlers before enabling timed asks. Records
keep their stored deadlines. Unnumbered, untimed asks keep their existing
retry behavior.

Opt in from the look that opens a named agent using `AgentAsk.Timeouts`.
The SDL agent deadline still caps each attempt, starting at the ask.

```go
return nil, loom.AskAgent(ctx, "build", loom.AgentAsk{
    Timeouts: &loom.AgentTimeouts{
        Queue: time.Minute, Run: 2 * time.Minute,
        Heartbeat: 20 * time.Second, Progress: 30 * time.Second,
        Overall: 5 * time.Minute,
    },
})
```

For timed asks, Loom reads the store clock in the transaction that opens the
attempt. Queue age, the SDL cap and the first attempt's overall budget start
at that timestamp. They include provider offer delays. Retries start a new
queue clock and SDL cap within the original overall budget.
The first signed Mesh `job.taken` or authorized start observation starts
the runtime, heartbeat and progress clocks. Later takes and handbacks leave
these clocks running. A product can report its verified worker observations
through the bound client.

```go
accepted, err := client.ObserveAgent(ctx, "Item", namespace, id, "build", loom.AgentObservation{
    Attempt: attempt, JobID: jobID, Kind: loom.AgentProgress, Sequence: checkpoint,
})
```

Authorize the exact service, namespace, target and job before calling. A
scope mismatch returns `false` and leaves the request and wait intact. Use `AgentHeartbeat`
for liveness signals such as a lease renewal and `AgentProgress` when the
product accepts a meaningful advance. Each stream uses increasing positive
sequence numbers for the whole attempt, including worker restarts. Duplicate
and older messages leave the deadline in place. A heartbeat only moves its
own clock. Both streams require a recorded start. If the product observes
start itself, use `AgentStarted` with the known job ID. Clocks use the store's
recording time. After a backward clock step, Loom keeps a start at or after
the ask and observations at or after the prior timestamp for their stream.
Enable the signals your integration can deliver.

If a signed `job.taken` would change the deadline after the managed wait
is gone, Loom returns HTTP 200 and leaves the request unchanged. For example,
if a take at 12:00:10 would move a 12:01:00 queue deadline to a 12:00:30
runtime deadline, a missing wait leaves the start unset and the deadline at
12:01:00. Mesh can deliver a subsequent `job.ended` as usual. A direct
`ObserveAgent` call that needs the missing wait returns `ErrWorkflowInactive`.

`Overall` is required. Zero disables the other optional limits. A timed
operation keeps its original limits and absolute overall deadline across
failed attempts, missing finalizations and expiry. Changing or omitting
`Timeouts` on a timed retry leaves the budget in place. After a provider
finish with a valid, non-null JSON result, an unnumbered agent's next ask
can open a new operation. The product still validates the result and decides
whether and when to ask again.

A timed retry or numbered ask after expiry requires evidence that the original
job ended or the offer never went through. A matching signed `job.ended` with a nonempty
end value can establish termination even when Loom does not recognize the
value. Before the deadline an unfamiliar end settles as `failed` with an
`invalid_result` failure. After the deadline it confirms termination while
Loom retains the timeout and discards the result. A hook with no outcome or
an empty end leaves the attempt as it was. A retry within budget or a new
numbered operation with unresolved termination returns
`agent_termination_unconfirmed`. Returning it from a look parks the loop.
After provider evidence arrives, an authorized operator can resume the hold.

#### Starting distinct work on the same agent

Use a durable, increasing positive `AgentAsk.Operation` number from product
state, scoped to the instance and agent. Allocate a number when the product
accepts new work, such as a build of a new candidate. Keep it stable across
look callbacks, duplicate events and retries. For example, a look can use
the build operation number it loaded from the candidate's state.

```go
return nil, loom.AskAgent(ctx, "build", loom.AgentAsk{
    Operation: buildOperation,
    Timeouts:  &loom.AgentTimeouts{Overall: 5 * time.Minute},
})
```

A higher number opens a separate operation with its own limits, even after
`overall_timeout`. Omit `Timeouts` to make that operation untimed. An ask
while the last attempt is open leaves it in place, so the product should
keep the desired number in its state and ask again after settlement. A
successful cancellation request still requires terminal evidence. Once
termination is resolved, an authorized operator can end `loom.looks-failing`
to run the look again if it parked. If the original job may still be running
and terminal evidence is unavailable, the new operation remains blocked.

A lower positive number is stale. The same number, or zero after opting
into numbered operations, follows the active number and preserves its
original limits. After a valid provider finish, asks for that same operation
do nothing. Use a higher number if the product decides to start distinct work
after validating that result. On a row with no operation number, zero keeps
the existing implicit behavior, including `overall_timeout` when the budget
for a retry is exhausted. Attempt numbers keep increasing in either mode.
The operation number lives in the stored ask JSON and requires no additional
migration beyond `loom_agents.timing`. Use upgraded runners and hook handlers
throughout the deployment before writing numbered asks. Older runtimes
cannot enforce numbered replay behavior. Mesh continues to use `AgentAsk.Key`
as its path key and the attempt number for provider idempotency.

Read `AgentRecord.Timing` and `ElapsedAt` through `Client.Agent` or
`LookingAt(ctx).Agent`. `Deadline` is the earliest active limit and
`Failure()` gives its code and explanation when expiry is recorded. Ties
prefer overall, then queue or runtime, then heartbeat, progress and the
declared deadline. The SDL cap is reported as `declared_deadline` on timed
attempts. Untimed expirations keep their existing failure classification.
The loop timer delivers expiry on the next eligible turn. A parked loop,
backoff or a live Loom claim can delay the turn. Expired attempts report
elapsed durations through the deadline.
`EndedAt` records the store time sampled for the turn that expired the attempt.
Observations and finalizations use the stored deadline. A turn reconciles its
claimed agent waits with observations committed during preparation. If a
heartbeat moves a 12:00:20 deadline to 12:00:35 after claim, a look at 12:00:20
sees the same request still waiting until 12:00:35. If a worker start replaces
a 12:01:00 queue deadline with a 12:00:25 runtime deadline before a claimed
look at 12:00:25, that look sees `attempt_timeout` at 12:00:25. An extended
deadline can still cause an extra look at the earlier scheduled time.
Loom requests provider cancellation on expiry as a best-effort action.
Inspection shows the latest attempt and the operation number when supplied.
Use a store-backed test for the clocks
and provider observations. `loomtest.Loop` supports the look's decisions.
The runner samples the store clock at the start of each turn to determine
expiry. Finalization checks the store clock again when recording the outcome.
For an open attempt, CLI elapsed values use the inspection machine's current
time, so clock skew can affect the displayed durations.

```sh
loom workflow inspect --service workflow --namespace north --aggregate Item \
  --id 40000000-0000-4000-8000-000000000008 --agent build --sqlite workflow.db
```

| Synthetic time | Observation | Recorded result |
| --- | --- | --- |
| 12:00:00 | Operation 7, attempt 1 is requested | Queue deadline 12:01:00. Overall deadline 12:05:00. |
| 12:00:10 | Worker takes the job | Starts runtime and both silence clocks. |
| 12:00:20 and 12:00:30 | Worker renews its lease. The build step stays frozen. | Heartbeat stays current. Progress deadline stays 12:00:40. |
| 12:00:40 | The progress deadline passes | The result fence closes. If no worker had taken the job, the queue deadline would be 12:01:00. |
| 12:00:50 | A delayed look records expiry | `progress_timeout`, with 30 seconds of progress silence and `EndedAt` at 12:00:50. Only one job has been offered. |
| 12:00:55 | Signed termination arrives. | The expiry stays recorded and the loop can be resumed. |
| 12:04:50 | The product resumes and retries operation 7. | Attempt 2 keeps overall deadline 12:05:00. |
| 12:05:00 | Attempt 2 reaches the overall deadline. The look repeats operation 7. | `overall_timeout`. The loop parks with two jobs offered in total. |
| 12:05:10 | Product records a new candidate with operation 8. The look resumes before Mesh confirms termination. | `agent_termination_unconfirmed`. No third job is offered. |
| 12:06:00 | Signed termination arrives and the look resumes for operation 8. | Attempt 3 opens under a new provider key with overall deadline 12:11:00. |
| 12:06:20 | Attempt 3 finishes. A duplicate event asks for operation 8 again. | Operation 8 stays finished and the offer count stays at three. |

#### Rolling back after enabling timed or numbered asks

Pause new work on the affected workflows before deploying a pre-W08 build.
Settle outstanding attempts and confirm that any expired or uncertain jobs
ended or were never accepted before the older runners take over. Keep the
additive `loom_agents.timing` migration in place. Older builds use the stored
attempt deadline and legacy retry behavior. Timing observations, the overall
budget across retries and numbered replay protection require upgraded runners
and Mesh hook handlers.

When you upgrade again, the current attempt's stored ask determines whether
timing applies. An older write can omit the previous operation number, so
reconcile numbered work with product state before resuming it. Enable timed
or numbered asks again once all runners and hook handlers are upgraded.

| Synthetic time | Event | Result |
| --- | --- | --- |
| 12:01:00 | Timed attempt 1 reaches its queue deadline. Mesh confirms termination at 12:01:30. | The row retains attempt 1's queue limit and termination evidence. |
| 12:02:00 | A pre-W08 runner opens untimed attempt 2 with a declared deadline of 12:12:00. | The older write leaves attempt 1's timing in the row. After re-upgrade, `inspect --agent` shows attempt 2 with deadline 12:12:00 and omits timing. |
| 12:12:00 | The next look expires attempt 2. | Loom reports `finalization_timeout` for the accepted job and requests cancellation of attempt 2 with the reason `loom: the agent's deadline passed`. A numbered ask parks if this job's termination remains unconfirmed. |
| 12:12:30 | A matching signed `job.ended` arrives for attempt 2. | Loom records termination evidence and preserves expiry. The hook leaves the look schedule and any parking hold in place. Once an authorized operator resumes a parked look, the product's numbered ask can open attempt 3. |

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

## Marking an existing aggregate `@loop`

An instance gets its looks from its first event. Instances with events from
before the aggregate was marked `@loop` have none, and one that stays idle is
never looked at. `Migrate` does not change that. Give them their first look
with one call for the aggregate:

```go
adopted, err := client.AdoptLoop(ctx, "Order") // how many were made due
```

1. Run `Migrate`, then roll out the build with the `@loop`.
2. When no older build is running, call `AdoptLoop`, from a deploy job or an
   operator command. An older build notes no look for the instances it creates,
   so a pass made while one still runs can miss some. Run it again then.

The loop runner makes the looks, in every namespace of the service. The look
is told of pending input (`told.Event`), as for a new instance. The pass
commits one instance at a time, so after an error or a restart run it again.
A rerun leaves alone every instance that has its looks: its waits, its next
look and a parked loop's hold stay as they are. A wait that `Client.Wait`
started before the pass is kept too.

A loop that said `LookDone` is not started again, unless an older build
appended to its stream afterwards. Loom records ended loops in
`loom_loop_ended` since this release. Loops that ended before it look the same
as idle streams, so on an aggregate that was already `@loop` the first pass
gives each of those one more look.

The runner makes looks in the order they are due. After the adoption of very
many instances, other loops of the service can be looked at later than usual
until the backlog is done.

## Listing overdue waits

`client.ListWaits(aggregate)` reads the waits that instances of a `@loop`
aggregate hold, for `loom.Pages` and `loom.Every`. An empty aggregate reads
those of every loop. This walks the waits of one namespace that are overdue:

```go
overdue := loom.Query{
    Namespace: ns, OrderBy: "deadline",
    Filters: []loom.Filter{{Field: "deadline", Op: "lte", Value: time.Now().Format(time.RFC3339Nano)}},
}
for page, err := range loom.Pages(ctx, client.ListWaits("Order"), overdue) {
    if err != nil {
        return err
    }
    for _, row := range page {
        var w loom.LoopWait // Aggregate, Namespace, ID, Name, Owner, Deadline
        if err := json.Unmarshal(row.Data, &w); err != nil {
            return err
        }
    }
}
```

Fix the cutoff before the walk, as here, so every page uses the same one.
Waits that share a deadline are each read once. With no `OrderBy` the walk
goes by instance and wait name, so a wait that is given another deadline
meanwhile is still read once. An ordinary wait leaves the list when a look
that was told of its expiry succeeds. The list includes the waits Loom keeps itself, such as
approvals and parked loops; `loom.ManagedWait(w.Name)` tells those of
approvals, agents and operations. Authorize the scope before you share it.

## Diagnosing a stall

Run `Client.Migrate` before upgrading workflow readers and runners. On both
stores it adds two nullable worker attribution columns and an index on
service, namespace and next look. Existing records keep their schedules
and waits. Inspect a namespace with `client.NamespaceLoopsStatus(ctx, namespace)` or one instance
with `client.LoopDue(ctx, aggregate, namespace, id)`. `Ready` counts runnable
looks, `Leased` counts live claims, and `ExpiredLeases` counts ready looks
awaiting reclamation. `OldestDue` includes due looks with live claims.
`OldestReady` samples runnable looks. Both use the effective schedule after
retry and handoff pacing. Classified holds remain parked even after their
review deadlines. `Failing` and `Parked` can overlap other counts. The
status reads committed data and can change between the count and sample
queries. PostgreSQL may skip an otherwise ready row when a concurrent
transaction holds its lock. A status report includes up to 20 parked rows.

`EventPending` says that an event is waiting for a look, as the next look is
told in `Looking.Event`. It stays true while a look runs and after one that
fails, and clears when a look that saw the event succeeds. An event that
arrives during a look is pending for the next one. Use it instead of comparing
`Event` with `Looked`, which can be the same time. An explicit wake or an inbox
message alone does not set it.

`NextLook` includes effective automatic retry and handoff pacing floors.
A wake can move `NextLook` earlier on a classified hold. The action's
deadline remains the review target and the hold still requires explicit resume.
`NextAction` shows the immediate action and the associated owner and
deadline where available. For ordinary waits it shows the earliest recorded
wait deadline. Read `Waits` for the full set. `Worker` identifies the Loom
client that claimed the look, and an expired lease can show its last claimant.
The owner identifies who is accountable for the wait or recovery. Older
runners can leave the worker unavailable, and historical waits can lack
owners or deadlines. Malformed wait data causes inspection and resume
to return an error.

- `finish_look` means a runner holds the claim. `reclaim_lease` means an
  expired claim is ready for another runner.
  For example, a turn in a claimed batch can have a lease due at 12:00:10Z.
  If the callback starts at 12:00:04Z, the runner refreshes the lease to
  12:00:34Z. Inspection keeps the recorded worker and the wait's owner and
  deadline. If the old claim lacks matching worker metadata, its worker
  remains unavailable.
- `run_look` means a turn is ready. `retry_look` follows a failed turn.
  A classified retry shows its failure class, recovery owner and effective
  retry time, even if another wait is pending.
- `review_park` shows the parking hold and its review deadline.
  A legacy unclassified park can still retry
  on a wake or a deadline. `await_wait` identifies another recorded wait,
  and `scheduled_look` means a future look with no recorded wait.
  An ordinary answer event leaves its wait visible until a look commits
  `StopWaiting` or the application ends the wait through `Client.EndWait`.
  A look that runs after the deadline can see both the event and the
  expiry. The application decides how to handle them.
- `resolve_version` means that no look of the build fits the instance's version, or
  that the build has no loop of it.
  [It is held](#an-instance-that-no-handler-fits) until a build that has one is deployed.
- `retry_handoff` means a handoff turn will retry after lock contention.
  `probe_handoff` means Loom will check the blocked row after the full-turn
  budget is exhausted. The recovery deadline appears under the action.
  While a handoff is paced there is no worker or lease to reclaim.

An operator with database read access can use the CLI on either store.
Pass `--postgres` to use the PostgreSQL environment in read-only mode, or
`--sqlite FILE` to open an existing database read-only. For operation
children, use the [Go API](#intervening-in-an-operation-child) to read
controls and audit history or submit an intervention.

```sh
loom workflow status --service workflow --namespace north --sqlite workflow.db
loom workflow inspect --service workflow --namespace north --aggregate Item \
  --id 40000000-0000-4000-8000-000000000007 --sqlite workflow.db
loom workflow retries --service workflow --namespace north --sqlite workflow.db
loom workflow versions --service workflow --sqlite workflow.db
```

The store needs the migration of this Loom, also to be read. `Client.Migrate` adds what is missing.

`retries` lists the process reactions that wait to run again, one per line, with
what the last attempt answered. `inspect` ends with those of its instance, also
if that is no loop (`loop=none`). Narrow the list with `--process`, `--aggregate`
and `--id`. After a page of `--limit` reactions, pass the cursor it ends with as
`--after`. The reason is the application's own text, unlike the rest of this
output. The CLI has no list of dead letters: read those on `/dead_letters`.

The first `inspect` shows a synthetic item parked while its integration report
is unavailable. This example uses an unclassified failure with a limit of one.

```text
service="workflow" namespace="north" aggregate="Item" id=40000000-0000-4000-8000-000000000007
ready=false lease=none worker=none lease_until=none failures=1 parked=true
next_look=2026-12-23T11:23:13Z next_action=review_park wait="loom.looks-failing" owner="operators" deadline=2026-12-23T11:23:13Z
```

After an authorized operator ends the parking wait, the next look is runnable.

```text
service="workflow" namespace="north" aggregate="Item" id=40000000-0000-4000-8000-000000000007
ready=true lease=none worker=none lease_until=none failures=0 parked=false
next_look=2026-12-22T11:23:14.190793Z next_action=run_look wait=unavailable owner=unavailable deadline=unavailable
```

`unavailable` means there is no recorded value for that field. `run_look`
means a turn is ready to run. A loop inspection without an active loop row
reports that the outcome is unavailable. Use `--operation ID` for a retained
grouped run, or consult product state for other outcomes. The loop inspection
displays the failure class or lock-contention reason when available. A
classified capacity retry at 12:30 shows `reason=capacity` and a 12:30 action
deadline.
At 12:30 a worker can claim it and a separate lease deadline appears. If that
turn reaches the handoff contention limit, inspection shows `probe_handoff`,
`reason=lock_contention` and the probe deadline while the lease fields show
`none`. Raw failure text, provider codes and remedies, and the blocked row
are available through trusted Go inspection.

Keep `client.LoopsStatus(ctx)` and raw failure text in trusted service
contexts. In tenant-facing code, authorize the exact service, namespace and
target before calling the scoped methods, then return the fields the caller
may see. A GraphQL deployment can use a namespaced `graphql.Field` for that
read. To offer a resume mutation, grant it explicitly through product policy
or the field's `Roles` and call
`client.EndWait(ctx, aggregate, namespace, id, loom.LoopParkedWait)` after
authorization. This clears the parking hold and failure state, preserves
other waits, and schedules a fresh look. A live claim keeps its lease, and
the resume records a durable wake for settlement or restart. A pending handoff
backoff still paces the next claim.

The existing Mesh adapter checks signed callbacks and uses a deadline if a hook
never arrives. Expiry is **not** proof the provider never finished. Ordered feed
reconciliation, recovery of historical orphan rows and a durable remote cancel
receipt are separate work. Do not use retries as a substitute for reconciliation.

## An instance that no handler fits

[Upgrade, roll back and retire a workflow version](workflow-versions.md) is the guide to deploys. This and the
next sections have the details of each hold and migration.

A loop instance is looked at by the look of the version that it began with
(`@v` in the schema). A build that has no such look **holds** the instance and runs no
other. The same happens to the instances of a `@loop` that the build no longer
has, with versions or without. On PostgreSQL that needs a generation. Without one they are
rescheduled each minute, and logged, since a newer build may have the loop.

`inspect` names the version, those that this build carries, and the remedy (on one line, wrapped here):

```text
next_action=resolve_version wait="loom.looks-failing" owner="operators" deadline=2026-12-24T11:23:13Z reason=dependency
version=2 carries=[1] since=2026-12-23T11:23:13Z remedy="this build carries Item at [1]: deploy a build that carries version 2, or migrate the instance"
```

- **To resolve it, deploy a build that carries the version**, roll back to one, or
  [migrate the instance](#migrating-an-instance-to-another-version). A build that carries it
  releases the instance itself, within 30 seconds after it starts as the newest or becomes the newest again.
  A batch of slow looks can add a minute. That includes what an older build was still holding
  [when it was replaced](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#an-instance-in-progress).
  Without a generation on PostgreSQL it looks when it starts, and once a minute only if it declares a
  version. The failure count, retry time or park from before the hold are as they were.
- **A rollback to `v0.223.0` or older releases nothing**, also for a loop without a version that the newer
  build no longer had: that release sees a parked instance. Once the
  last instance of the service's newer build has stopped, find those of the service and call `Client.EndWait` for each one there
  ([the query](../../CHANGELOG.md#if-you-go-back-to-v02230)).
- `Client.EndWait` answers `loom.ErrWorkflowHeld` for the parking wait. `RestartChild` leaves the
  instance held, and its parent is told once that it is parked.
- Events, messages, answers of people and agents, and finishes of operation children are
  recorded, and the first look after the hold is told. The deadline action of an
  approval waits for that look. No operation child is started.
- Held resources stay up and are probed. An operator can release them, and an ending that
  had begun completes.

Before a build drops a version, count what is still open at it, over all namespaces:

```console
$ loom workflow versions --service workflow --sqlite workflow.db
service="workflow" open=5 held=1
loop name="Item" version=1 open=3 held=0
loop name="Item" version=2 open=1 held=1
operation name="Item" version=1 open=1
```

An `operation` is one that has not joined, also if its plan was frozen and no look has advanced it yet, or if its instance has ended. A loop version that is not listed
has no open work. A `delivery` line counts the unfinished deliveries to a process, with those that are dead letters
or wait for a retry. One from before versions, or of a process that declares no `@v`, counts at version 1 if it left
a dead letter, a retry or an effect. `Client.WorkflowVersions` gives the same. Both read all recorded effects of the
service: 2 to 3 seconds for a million, so do not poll them.

## Migrating an instance to another version

Declare the move in the schema, `migrate @from(1) @to(2)`, and write the generated function. It runs
only when an operator asks, for one instance. It must name everything that is open:

```go
func (Handlers) MigrateItemV1ToV2(ctx context.Context) ([]loom.Command, error) {
    loom.StopWaiting(ctx, "bill") // ends a wait; WaitFor replaces or adds one
    if err := loom.Release(ctx, "egress"); err != nil { // version 2 has no such resource
        return nil, err
    }
    return nil, loom.KeepOpen(ctx, loom.Keeping{
        Waits: []string{"ship"}, Approvals: []string{"spend"}, Agents: []string{"reviewer"},
        Resources: []string{"pod"}, Operations: []string{planID},
    })
}
```

The migration needs the application's code. Mount `workflow.Run` (`cli/workflow`) in its operator
binary, and let only trusted operators run that. The `loom` binary only prints the usage.

```console
$ shop-ops workflow migrate --namespace ns --aggregate Item --id "$ID" --to 2 --actor ada --reason "version 1 is gone" --dry-run
$ shop-ops workflow migrate --namespace ns --aggregate Item --id "$ID" --to 2 --actor ada --reason "version 1 is gone" --token "$TOKEN"
```

The dry run runs the function, prints the record with what is open before and after, and rolls all of it
back. Its `token` stands for the instance as it was: after any later event it is refused. `loom workflow inspect --open` prints the token and the
open work without the application. In Go these are `Client.MigrateWorkflow` and `Client.InspectWorkflow`.

- **One transaction** has the commands, the changed waits, the releases, the new version, the end of a hold, and the
  record. An operation that is kept goes on with the look of the new version. Its frozen plan stays. A plan that no look has
  advanced yet is open too, with the revision 0, and has to be named.
- **The function runs under the lease**, once for each call, a dry run too. So it only reads and
  says. Events, messages, notes and expired waits are left for the first look at the new version, which is due at
  once. It is told of an event also if a build without the loop had appended it, which notes none on the instance.
- **Refused, and nothing changes but the record of the refusal** (`ErrWorkflowMigrationRefused`): no actor, reason or
  token; a build without the migration or the target version; an instance that has changed (also
  `ErrWorkflowChanged`), is being looked at, or is ending; open work that was left out, which the error names; an
  error or panic of the function; a command that fails; a lost lease. A refused dry run leaves no record.
- **What can only be kept**: approvals, agent requests and operations. An agent request that the new version does not declare
  is refused, since no look would hear the answer. Wait for it to end. A resource that it does not declare must be
  released, and a declared deadline that it does not have must be stopped.
- Stored commands (timers, batches, planned commands) are not the instance's. The record lists them, and they stay as
  they are, unless the function returns `loom.CancelTimer`. Children keep their own version.

`Client.WorkflowRecords` reads the records of an instance, also after it has ended: holds, releases, migrations and
refusals. Each has both versions, the actor, reason, time, release and generation.

**Before a rollback, migrate down** (`migrate @from(2) @to(1)`) on the newer build, which has the function. The older
build then finds instances at its own version.

## An operation with a child that the build cannot run

A frozen plan can outlive the build that froze it. Only your product can read its policy, so
Loom asks. Set `OperationAdvance.Supports`:

```go
turn, err := loom.AdvanceOperation(ctx, planID, loom.OperationAdvance{
    Dispatch: dispatch,
    Supports: func(policy loom.OperationPolicy, child loom.OperationChild) error {
        if kind := kindOf(policy, child.ID); !canRun(kind) {
            return loom.UnsupportedChild(fmt.Sprintf("this build cannot run kind %q", kind))
        }
        return nil
    },
}, commandForAction)
```

Each look asks it about every unfinished child, before it computes a start, a stop or a
deadline. So an unknown kind is found at the first look after a deploy, and not when the child's
turn comes. The command builder may return `UnsupportedChild` too, and then nothing of that
turn is kept. Any other error fails the look, as before.

One unsupported child **holds the operation**. `turn.Held` says why, and `err` is nil. Nothing of
the operation is started, stopped, retried, failed, skipped or joined, and a `Close` passed to
that turn is not taken: pass it again. The instance's other operations go on.
`OperationView` and `RebuildOperationView` have the hold, and so does `inspect` (on one
line, wrapped here):

```text
hold=unsupported_child since=2026-12-26T10:04:00Z release=412 child="dns-7" reason="this build cannot run kind \"dns_record_v2\""
owner="build-ops" by=2026-12-27T10:04:00Z next="deploy a build that supports it, or migrate the policy"
```

- **To resolve it, deploy a build that supports the child.** Every look asks again, so the first
  that can clears the hold within a minute. Or [migrate the policy](#migrating-the-policy-of-an-operation)
  to one that this build can run.
- Finishes are accepted, so a person who answers during the hold is heard. Interventions are
  too: cancel the child if nobody will support it.
- **A hold does not stop the clock.** Deadlines are frozen in the plan. After the hold, a child past its
  deadline fails as `child_deadline`, and only then is its attempt told to stop.
- `by` is the earliest deadline of an unfinished child, or a day after the hold began if
  that is sooner. Nothing happens then, but a parent is told once that the wait expired. The wait
  `loom.operation:ID` has the same date, with the reason `unsupported_child`.
- The hold is one history revision, and its end another. Give the same reason at each look:
  a different one is a revision of its own.

If no look of the build fits the whole [instance](#an-instance-that-no-handler-fits), each of its
open operations shows a hold too, with the code `no_workflow_handler` and the owner
`operators`. It ends when the instance is released.

## Migrating the policy of an operation

A frozen plan never changes, but the policy that an open operation runs under can. Register the
move, and have the looks read the policy in use:

```go
cfg.OperationMigrations = []loom.OperationMigration{
    {Aggregate: "Item", From: "1", To: "2", Migrate: policyV1ToV2},
}

policy, found, err := loom.LoadOperationPolicy(ctx, planID) // not plan.Policy
turn, err := loom.AdvanceOperation(ctx, planID, loom.OperationAdvance{
    Dispatch: dispatch, Supports: supports,
    PolicyRevisions: []string{"2"}, // what this build reads besides the frozen revision
}, commandFor(policy))
```

`policyV1ToV2` gets the frozen plan and the policy in use, and returns the new policy. It only
computes. It cannot change children, order, deadlines, requirements or budgets: freeze a new
operation for that. Nothing runs it until somebody asks:

```go
run, _, err := client.OperationRunControl(ctx, parentRef, planID) // what the operator reviews
ctx = loom.WithMeta(ctx, loom.Metadata{Actor: actorID})
request := loom.OperationMigrationRequest{
    From: "1", To: "2", Reason: "script format 2", ExpectedVersion: run.Version,
    DryRun: true, Supports: supports,
}
preview, err := client.MigrateOperation(ctx, parentRef, planID, request)
request.DryRun = false
result, err := client.MigrateOperation(ctx, parentRef, planID, request)
```

A dry run makes the same checks, answers the new policy and the children that `Supports` refuses under
it (`Unsupported`), and writes nothing. To see what the new policy would have changed in an operation that has
finished, [compare the two revisions](instance-replay.md#compare-two-policy-revisions).

- **The record** has the actor, reason, time, both revisions, a digest of both policies, the new policy, the
  run's version and the build's release. It commits with the change and a wake.
  `Client.OperationMigrations` reads the records, also after the join.
- **A running attempt goes on under the revision that it began with.** Later starts, retries too, use the
  new one. `OperationChildRun.PolicyRevision` says which, and is empty for that of the plan. Look
  at it when you build a stop command.
- A look that races the migration is dropped and decides again.
- **Refused, and nothing changes** (`ErrOperationMigrationRefused`): no actor, no reason, another run version (also
  `ErrOperationVersionConflict`), another revision in use than `From`, a run that is closing or has joined,
  or no registered function. Authenticate the actor and authorize the parent in your product.

**After a rollback**, a build that does not list the revision in use holds the operation with the
code `policy_revision`. Finishes are still accepted. Either deploy the newer build again, and the
hold ends by itself, or return to the frozen revision: `MigrateOperation` with `To` set to it. That
needs no function, so the older build can do it. It is refused while an attempt that began
under another revision can still finish: wait for it, or cancel the child. What has finished stays finished.

**A Loom from before policy migrations ignores one**, and would start children under the frozen policy. So the
first migration to another revision writes a [release floor](../adr/0013-an-event-type-has-a-release-floor.md) named
`operation policy migrations` in its transaction, also in a service that declares no `@v`. Such a Loom
then refuses to start if it states an older release (`Config.Release` or `LOOM_RELEASE`), and names the release to start instead.
A Loom that knows policy migrations is not refused, whatever its release: it holds the operation, as above.
A build that states no release is not protected. It writes no floor when it migrates, and is not refused.

**To roll back that far, return to the frozen revision, then lift the floor.** The return does not lift it.
Return each open operation to its frozen revision, or let it join. This lists those that are left, here for the service `workflow`:

```sql
SELECT aggregate_type, namespace, aggregate_id, operation_id, policy_revision
FROM loom_operation_runs WHERE service='workflow' AND NOT joined AND policy_revision IS NOT NULL;
```

When it lists none, and nobody migrates any more, remove the floor of that service. The next migration writes it again:

```sql
DELETE FROM loom_event_floors
WHERE service='workflow' AND event_type='operation policy migrations';
```

Leave the other rows of that table. A newer event type or a declared `@v` still keeps the older build from starting, for its own reason.

## A delivery that no handler fits

A process that declares `@v` records the version of each delivery before the reaction. A
retry, a crash, a dead letter and a redrive go on with the reaction of that version, and
so with the names of its effects. A build that has no such reaction runs no other: the
delivery becomes a **dead letter** of its process, with the class `dependency`, the code
`no_workflow_handler` and the owner `operators`. This is so too if the build no longer
subscribes to the event, or no longer has the process. (If it has no such process, and neither a row, an effect nor the letter itself says at which version the delivery began, as without `@v`, nothing is held: a redrive answers
`dead letter belongs to unknown process ...`, and the letter [keeps its turns](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits) on the redrive ladder.) And it is so for an event of the service's own log that
the build now has as another service's, if a new leader or a fork comes to it: there the failure says to redrive the letter, which that build can do. A retry
that still waits for such an event is not held, and runs the reaction ([known limits](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits)).

- **To resolve it, deploy a build that carries the version, then redrive the letter.** Nothing
  redrives it by itself, and the redrive ladder leaves it alone, also if it had turns left there before a redrive put it on hold. (An instance of `v0.223.0` that still runs beside this release knows no hold, and can redrive a letter whose turn it read before. Finish the deploy first.) Another letter of the same
  delivery keeps its own turns until a redrive puts that one on hold too. On a build without the version a
  redrive is refused with the same failure. If the build has the version, and only the subscription is gone, the
  failure says so: deploy a build that subscribes again, or go on with one of the next two. This also goes for a process without `@v`.
- **Or redrive it as another version** that reacts to the event: `Client.RedriveDeadLetterAs`, or
  `workflow redrive --letter 7 --to 2 --actor ada --reason "version 1 is gone"` in the application's
  operator binary. It is a migration of the delivery, with a record. It is refused while an effect is in
  doubt: the new version may have another name for it, and would make the call again. Settle that with
  `ResolveEffect` first. **An effect that is done under a name that the new version does not use is
  not known to it either**: the record lists all of them (`Before.Effects`), so look before you do it.
  If the reaction then fails, the letter stays and the delivery is at the new version.
- **Or dismiss it.** Then no later build runs it, also if its process was gone and had not passed the event yet. Another letter or a retry of an event
  from the bus still runs if it, or the letter that you dismiss, says no time or no aggregate ID, as a letter of `v0.223.0` can: dismiss or cancel each of them.
  If a dismissed letter of `v0.223.0` says no time or no aggregate ID, or is of a retry that could not be read, the event also runs if the bus brings it again.
  The letter of a retry that could not be read ends no delivery at all: an attempt that is running goes on, and the answer names no effect in doubt.
- An effect in doubt stays as it was. `ResolveEffect` works meanwhile.
- A delivery can finish while it has a dead letter, since a bus may deliver an event again. A redrive
  of that letter runs nothing and removes it, and redriving it as another version is refused. The same holds for one
  that a redrive or a retry finished before the process had passed the event: no later step or leader runs it again.
  **For an event from the bus there are two exceptions, in which a redrive of the letter runs the reaction once more**, as in `v0.223.0`: the letter says no time or no
  aggregate ID, as one of `v0.223.0` can and one of a publisher that is no Loom, or no receipt says that it is of this event, as none of `v0.223.0` does. So does a redrive of a letter
  whose event has gone from the service's own log since, as with `DeleteStream`. If you know that the event was handled, dismiss the letter instead ([known limits](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits)).
- **Another attempt may be under way when you move or redrive a delivery**: from the log, the bus, a retry or
  another letter. **If it has made a call or a dispatch, the move is refused until it has ended**: wait for it. If its process
  has died, that counts for a minute after the last that it did, or until you resolve its only call with the call's result. For a minute after a process without
  versions has parked one of the service's own events, or an instance that had taken over less than a minute before, a move is refused too, and the error says when to try again. An attempt that has
  done nothing yet makes no call and no dispatch after a move. It gets
  `loom.ErrDeliveryLost`, which says why, and leaves no dead letter of its own
  ([rules](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#one-attempt-at-a-delivery-acts)).
  **Before you move a delivery back to a version that it was at, restart the instances that may still have an attempt from before the first move**: one
  that only stalled would go on ([known limits](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits)).
  An older letter or a retry of the delivery goes on at the version that you chose, also on a build without `@v`, which is
  version 1 and holds what is at another.
- [A fork](../adr/0018-a-run-is-forked-and-re-run-from-a-step.md) runs the reaction to a copied event at the
  version of the effects that it copied, and is held in the same way.
- A delivery that waits for a retry becomes a dead letter when its time comes. One from another
  service does when the bus delivers it again: only the bus has the event. Until then
  `loom workflow versions` counts it.
- Without a generation on PostgreSQL, a process that the build does not have may be a newer
  build's. Its deliveries are logged and left, except for a retry whose time has come.

**Deliveries from before versions** have none recorded. One that left an effect, a retry or a dead
letter is version 1. One that left nothing begins at the current version, also if a crash
cut it off. So declare `@v(1)` one deploy before `@v(2)`. After that, do not set the checkpoint of a
process back by hand: a delivery with an effect would run again at the version of that effect. Use
`Client.ReplayProcess`, which is a new pass at the current version.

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
[Scoped inspection](../../workflow_w07_test.go) covers legacy rows, reclaimed
leases, interrupted resumes, classified retry floors and handoff pacing. The
[CLI fixture](../../cmd/loom/workflow_test.go) exercises the same commands and
tenant role checks through the existing gateway.
[Lease and provider races](../../workflow_mesh_test.go) inject specific handoffs
against both stores. [Candidate rework](../../workflow_nft_test.go) exercises a
synthetic product policy. These use a fake provider, not a live Mesh node or
production verification service.

## Workflow scale baseline

Run the T03 benchmarks from the module root against file-backed SQLite or
a disposable PostgreSQL test server.
The two-worker case uses independent PostgreSQL clients and pools.
SQLite measures one claimant in its supported single-process configuration.
There is no application migration or runtime behavior change.
[The results](../measurements/workflow-scale.md) are kept with their raw output.

```sh
LOOM_TEST_STORE=sqlite go test . -run '^TestWorkflowT03' -count=1 -v
LOOM_TEST_STORE=sqlite go test . -run '^$' -bench '^BenchmarkWorkflowT03' -benchmem -benchtime=1x -count=1 -timeout=30m
go test . -run '^TestWorkflowT03/^postgres$' -count=1 -v
go test . -run '^$' -bench '^BenchmarkWorkflowT03/^postgres$' -benchmem -benchtime=1x -count=1 -timeout=30m -v
```

For the last two commands, unset `LOOM_TEST_STORE` and set `LOOM_TEST_PG`
to the disposable server's DSN.
Check for skips and the final `PASS`. Expect eleven SQLite results and twelve
PostgreSQL results, including four status reads per store and the additional
two-worker restart drain on PostgreSQL. Keep `-benchtime=1x` for the full run.
Restart drain runs a second full drain to count writes outside the timed
sample, so wall time can exceed twice the reported iteration time.
For more wake samples from smaller workloads, select
`^BenchmarkWorkflowT03(SingleTurn|DuplicateBurst|Grouped)$` and use
`-benchtime=20x` or more. Compare cases on the same machine, engine and store
settings. For each engine, use its `SingleTurn` line as the reference for
transition rate, wake latency and writes per transition. Compare status
reads separately in `reads/s` because they do not settle turns.

| Synthetic workload | Before | After |
| --- | --- | --- |
| Single turn | One active loop waiting for a wake | One wake, one settlement and an empty backlog |
| Grouped operations | Build and Quality have 5, 20 or 100 required children between them | Every child succeeds once. One parent join is recorded and grouped status remains readable after the loop closes. |
| Duplicate delivery | One report and 999 copies share a delivery ID | One durable wake makes one inbox receipt available. In the failure test, the first turn records a failure and leaves the receipt pending. A reopened claimant handles it at the durable retry time. |
| Restart drain | 10,000 loops are due. The first claimant settles one batch of 50 and closes. | Reopened claimants settle all 9,950 remaining loops exactly once. Status reports zero instances and no oldest due row. |
| Competing PostgreSQL workers | The focused test seeds 151 due loops. Each worker holds a disjoint 50-loop batch while 51 loops remain ready. | Releasing both workers settles all 151 loops once and leaves an empty backlog. |
| Plan of 300 children | 6 groups, chains of up to 10, 4 slots. 30 children fail once. | 330 attempts, 300 accepted successes and one join. No child starts before its dependencies finish and never more than 4 run. |
| Status reads | 10,000 due loops or a joined group | Reads return the same backlog or grouped revision without advancing either. |

`SingleTurn` is the storage-backed comparison point. It includes a public
`WakeLoop` and closes the loop. The existing `BenchmarkWorkflowStore`
single-look case re-arms and reschedules a reusable row. A transition is a
settled loop in the single-turn, duplicate and restart cases. For a grouped
operation the measured transitions are the dispatch revision, one revision
per accepted finish, and the join revision. Compare `transitions/s` and
`row_writes/transition` with that definition in mind. `children/s`,
`deliveries/s` and `reads/s` use the workload's own units. The Go benchmark
reports bytes and allocations per iteration, which is one full workload
at the named size or one read.

Wake p50, p95 and p99 measure from the persisted due timestamp to the
start of its look, using store time. Grouped and duplicate wakes coalesce
at the first due timestamp, so these samples include the time spent
submitting the remaining results or copies. Restart samples include the age
already accumulated before reopening. The backlog fixture seeds rows one
second overdue and restarts between settled batches. `oldest_due_us`
reports the maximum oldest due age observed before the measured polls or
drains, or the age at the end of the backlog status benchmark.
An observation earlier than the persisted due timestamp fails the workload.
A zero due age means the observed store timestamp equals the due timestamp.
At one iteration, the single-turn, duplicate and grouped percentiles
describe one wake each. The restart iteration contains 9,950 wake samples.

Fixture seeding, migrations, restart setup and the grouped loop's cleanup
look are outside timed regions. The single-turn, duplicate and grouped
benchmarks each run and verify an untimed warm-up. The grouped warm-up
also records the fixture's first-use event floors.
The timed wake workloads include inspection reads used to sample the
durable schedule. A separate untimed pass counts committed row inserts,
updates and deletes on the affected Loom tables. The count describes
logical row mutations, independent of SQL batching, index writes and disk I/O.
Except for the plan of 300 children, the benchmarks poll the embedded runtime
directly, so the numbers exclude background poll intervals, provider calls and network delivery to the service.

### A plan of 300 children

`BenchmarkWorkflowT03RiggerPlan` runs on a started client, so its times include the
runner's poll interval. It has no `SingleTurn` reference.

```sh
go test . -run '^$' -bench '^BenchmarkWorkflowT03RiggerPlan$' -benchtime=1x -count=1 -timeout=30m -v
```

| Metric | Meaning |
| --- | --- |
| `start_p50_us`, `p95`, `p99` | From a child's last dependency finishing to its start, for children that the next dispatching turn started: a slot was free. |
| `slot_wait_p50_us`, `p95`, `p99` | The same interval for children that such a turn passed over, because others took every free slot. |
| `row_writes/transition` | Rows written for each revision of the run. The log has them by table. |
| `rows_left`, `row_bytes_left`, `disk_bytes_left`, `compacted_bytes_left` | What one finished plan adds to the store. The log has them by table, and needs `-v` to show all of them. |

It checks the final counts first, and it does not fail on a slow time. Compare p95 with
the 1 s target yourself. `TestWorkflowT03RiggerPlan` runs the same plan on an injected
clock and replaces the process twice: by a clean close and reopen between turns, and by a
simulated kill, which takes the store from the client in the middle of a turn and leaves
its lease behind. Neither is a `SIGKILL` of a real process.
