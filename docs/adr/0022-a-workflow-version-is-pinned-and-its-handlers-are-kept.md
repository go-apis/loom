---
title: "ADR 0022 — a workflow's version is pinned, and its handlers are kept"
status: accepted
date: 2026-12-26
summary: "Accepted by the maintainer on 2026-12-26. A loop instance, a process delivery and a frozen plan keep the version they began with. One build carries the handlers of every version still in use, so election does not change. Work that no handler fits is held with an owner and a next action. A change of version or policy revision is a registered migration that somebody runs, with a record. Loom learns that a plan's child is unsupported from the product, before it advances the plan."
---

# ADR 0022 — a workflow's version is pinned, and its handlers are kept

**Moving events or instances between versions is not ready for production**: see the [known limits](#known-limits). They are to be
closed before a service declares a version.

**Accepted by the maintainer on 2026-12-26.** The [work items](#work-items) build
it one at a time. All of them, V01 to V10, are built: the isolated replay, what the schema
declares, the store's record of the versions of loops and plans, the choice of a loop's
handler with its [holds](../../workflow_hold.go), the
[versions of deliveries](../../workflow_delivery.go), the
[holds of operations](../../operation_hold.go), the
[migrations of a policy](../../operation_migration.go), and the
[migrations of an instance](../../workflow_migration.go) with the
[redrive as another version](../../workflow_redrive.go), the
[acceptance](../measurements/workflow-versions/README.md) with the
[operator guide](../notes/workflow-versions.md), and the
[comparison of policy revisions](../../operation_compare.go) on a finished operation.

This is W09 of the [workflow backlog](../notes/workflow-backlog.md). Its first
user is Rigger, which runs approved plans of 1 to 300 steps as
[operation plans](../../operation_plan.go). A plan may stay open for 7 days, and
one step may wait 72 hours for a person. Rigger is deployed meanwhile.

## Context

A deploy replaces the code that decides, and nothing records which code began a
piece of work:

- **A loop.** `runLook` ([looprun.go](../../looprun.go)) calls the one `Look` of
  this build, for an instance of any age.
- **A loop that a build no longer has.** The same function reschedules the row
  every minute for as long as it exists. No operator is told.
- **A process.** A retry, a redelivery or a redriven dead letter runs today's
  reaction. If that reaction renamed its effect from `charge` to `capture`, it
  does not find the `charge` that is in doubt, and pays twice.
- **A frozen plan.** The plan is safe: a different snapshot under its ID is
  refused. What is done with it is not. `AdvanceOperation`
  ([operation_run.go](../../operation_run.go)) asks today's `build` callback for
  each command. If `build` errs, the look fails, is retried and is parked after
  ten failures. The operation's view says nothing about it.

Three numbers exist already and none of them answers this. `OperationPlan.Version`
is the format of the snapshot. `PolicyRevision` names the product's policy. A
generation ([ADR 0010](0010-a-newer-generation-takes-the-process-lease.md))
orders deploys, and a rollback has the newest one.

## Decision

1. Work **keeps the version it began with**. New work begins at the version that
   the schema calls current.
2. **One build carries a handler for every version still in use** (design A
   below). The newest generation still does all the work.
3. **No handler, no change.** Work that no handler fits is held where an operator
   sees it, with an owner and a next action.
4. **Migration is explicit.** Somebody runs a registered migration, with a reason,
   and it leaves a record.
5. **A change that keeps the version claims to be compatible.** Loom cannot see
   that the body of a function changed. The recorded fixtures of V01 and V09 test
   that claim.

### What a version covers

| | Covers | Does not cover |
| --- | --- | --- |
| **A loop's look** | What `Look` decides, from an instance's first event to its `LookDone`. Also the `deadline`, `agent` and resource declarations it relies on. | State and events (upcasts, [release floors](0013-an-event-type-has-a-release-floor.md)), and command handlers. |
| **A process** | One delivery: the reaction to one event, with its effects, retries and dead letter. | The checkpoint. A process has no longer-lived state. |
| **A frozen plan** | Which look may advance it, and which policy revision `build` reads. | Its groups, children, order, deadlines and requirements. They never change. |

Loom's own dispatch rules (`dispatchReady`, `disposition`) are not versioned. A
change to them must pass the fixtures of every earlier release.

### What the schema declares

```
aggregate Item @loop @v(2) {        // new instances begin at 2
  look @v(1)                        // this build also carries 1
  migrate @from(1) @to(2)           // registered; run by an operator
  deadline stale after 1d while phase in ("review") @in(2)
  ...
}

process notify @v(2) @retry(5, 1s..1m) {
  on Paid -> RecordNotified
  effect capture
  react @v(1) {                     // for deliveries that began at 1
    on Paid -> RecordNotified
    effect charge
  }
}
```

- `@v(n)` already exists for events and commands. Without it, the version is 1.
- A carried version may be **higher** than the current one. That makes the safe
  rollout below possible.
- A declaration without `@in` belongs to every version.
- Once `@v` is declared, every generated method names its version: `LookItemV1`,
  `LookItemV2`, and no `LookItem`. Changing the current version can then never
  put old code behind the new number: it does not compile. The check of the
  schema refuses two loops that make one name, as `Item @v(2)` and an `ItemV2`
  without a version.
- `loom compat` reports a removed version, a changed declaration that a carried
  version uses, and a first `@v` above 1.
- A policy revision is the product's own string, so it is not in the schema.
  Its migrations are registered in `Config.OperationMigrations`.

### Where it is recorded

All of it is additive, and the same on PostgreSQL and SQLite.

| Where | What |
| --- | --- |
| `loom_loop_due.definition_version` | The instance's version, written by the insert that creates the row. No later write but a migration changes it. |
| `loom_loop_due.version_hold` | The hold, and the failure state from before it. A partial index covers held rows only. |
| `loom_delivery_versions` (new) | The version of a delivery, by process and event. Written before the reaction. Whoever settles the delivery changes it to its negative, and the row stays until the checkpoint has passed the event and [nothing names the delivery](#one-attempt-at-a-delivery-acts). For an event of another service the receipt says the same, so the row is deleted with it. For processes that declare `@v`, and for the retries, redrives and moves of any process. Version 0 is the mark of a [dismissal](#corrections-found-in-review) that came before the checkpoint. |
| `loom_delivery_attempts` (new), `loom_effects.ended` | Which attempts at a delivery have acted and have not ended, so that nobody moves it meanwhile ([rules](#one-attempt-at-a-delivery-acts)). |
| `loom_dedup.event`, `.dismissed` | Which event a receipt is of, and if only a dismissal left it ([rules](#one-attempt-at-a-delivery-acts)). `v0.223.0` beside this release writes neither: null and false. |
| `loom_effects.definition_version` | The version of the delivery that the effect is of, if the process declares `@v`. A fork copies it with the effect. |
| `loom_operation_plans.definition_version` | The look's version when it froze the plan, in the same insert. **Neither it nor `plan` is ever updated.** It is a column because an exact replay compares the bytes of `plan`. |
| `loom_operation_plans.advanced_by` | The version now in use, if a migration moved the plan before its first run. |
| `loom_operation_runs.advanced_by`, `.policy_revision` | The version and policy revision now in use, if a migration changed them. Null means those of the plan. |
| `loom_operation_history.delta` | Two more optional fields: a hold set or cleared, and a policy migration. `RebuildOperationView` reads only this table and the plan. |
| `loom_operation_migrations` (new) | One record for each migration of a policy. |
| `loom_workflow_audit` (new) | Holds, releases, migrations and refused migrations of instances and deliveries. Kept after `LookDone`. |

**Null means version 1**, as it does for commands stored before `@v`
([storedcommands.go](../../storedcommands.go)).

### An instance in progress

"Fits" means that this build carries the instance's version.

| | PostgreSQL | SQLite |
| --- | --- | --- |
| **Upgrade, version fits** | Old and new instances overlap. Only the newest generation looks ([instances.go](../../instances.go)). A look in flight keeps its lease or loses it, and then commits nothing. The new build calls the kept handler. | One process stops and the next opens the file. A claim that was not released is taken after its lease (30s). Then the same. |
| **Upgrade, version dropped** | The row is held at its next look, at most a minute later (`LoopEvery`), or at its retry time. | The same. |
| **Rollback, version fits** | The old image is deployed as a new revision, or the newer instances go. While a newer one lives, it keeps the work. | Start the old binary on the same file. Do not restore a backup. |
| **Rollback, began at a version only the newer build has** | Held. Released by itself, at its own version, when a build that carries it is the newest again. | Held, and released when that binary starts. |

**The rollout that a rollback cannot strand** takes two deploys. The first carries
version 2 but still begins work at 1. The second makes 2 current and carries 1.
Going back from the second to the first holds nothing.

**An older build that is still at work when a newer one takes over** leaves no hold behind,
wherever it was in a batch of up to 50 looks. With generations on PostgreSQL:

- **It holds nothing more.** The statement that holds asks `loom_instances` for a live newer
  generation, in the hold's own transaction. If there is one, the older build changes nothing, gives
  its claims back and stops looking. So it does not matter how long it stalled before.
- **A hold that it was just committing** cannot be seen yet by the newer build's first check. So that build
  checks every 5 seconds for 30 seconds after it took over, whether or not it declares a version. PostgreSQL ends a
  transaction that holds and then does nothing for 10 seconds, so none commits after that window.

So every hold that the newest build fits is **released within 30 seconds** of its takeover, by itself. Between
two checks a build may make a batch of looks, and slow ones can add up to a minute. "Takes over" means its first
beat as the newest generation alive: at `Start`, after a newer one has gone, or after its own
beats had stopped for so long that an older build could count as the newest.

A build may drop a version when `loom workflow versions` counts none of it. That
includes the deliveries from before versioning that left a trace, at version 1
([correction](#corrections-found-in-review)). For
Rigger that is at least 7 days after the last plan began at it.

**Without a generation**, PostgreSQL instances of two builds share the work, as
today. One may hold a row that the other could run, for up to a minute, until the
other's next check. A service with versions should set a generation. Without one, a
build that declares no versions checks only when it starts, so restart it after a
rollback once the other build is gone. SQLite refuses a generation, and needs none.

**A loop that the build no longer has** fits nothing either, whatever its version. Its
instances are held, where they are now rescheduled every minute unseen. This is the one
change for a service without versions. On PostgreSQL it needs a generation: without
one, a newer build may have the loop, so the row is rescheduled as now, and logged.

**Rolling back past this feature.** An older Loom does not read the new columns and
would run everything with its one handler. So the first build that declares a
version writes a row to `loom_event_floors` under a name no event can have, with
its release. An older build that states a release then refuses to start, with the
existing `FloorError`. A service that states no release gets no such protection,
and must finish or migrate its work first. The first migration of an operation's
policy writes [a floor of its own](#corrections-found-in-review).

### What each part of an instance does

| Part | Upgrade and rollback with a handler | While held | On an explicit migration |
| --- | --- | --- | --- |
| **From before versioning** | Null: version 1. The first build with versions must carry 1 to go on with it. | As any other. | As any other. |
| **`@supervised_by` parent and child** | Each has its own version. The parent is told the child's (`Child.Version`). | A held child leaves its parent one `ChildParked` note. `RestartChild` leaves it held. A held parent keeps the notes on its row. | One instance at a time. Migrating a parent does not touch its children. |
| **Open waits** | Kept, with name, owner and deadline. | Kept. One that expires is told at the first look after the hold. | Each must be named: keep or end. |
| **Approvals** | Kept. | Can be answered in time. The deadline action is taken after the hold, since a look takes it. | Can only be kept. Answer it first to be rid of it. |
| **Agent requests** | Same attempt and same key: the key never contains a version. | The answer is accepted in time. | Can only be kept. |
| **Held resources** | Same attempt. The resource runner does not depend on the look. | Stay up and are probed. An operator can release them. An ending that already began completes. | Kept if the new version declares it, else the migration must `Release` it. |
| **Stored commands** (timers, batches, plans of a command) | Not the workflow's: they have their own `@v` and upcasts. One newer than the build fails loudly, as today. | Still fire. Their events wait for the look. | Listed in the record. Unchanged, unless the migration returns `CancelTimer`. |
| **Effects in doubt** | Settled by the version of their delivery, so the same key is found. | In dead letters, unresolved. `ResolveEffect` works. | Not touched: they belong to the delivery. Redriving that as another version is refused until they are resolved. |
| **Open operations** | Continue: see below. | Finishes are accepted. Nothing starts. | Each must be named. Keeping one records `advanced_by`. |

**Deliveries from before versioning** have no row. One that left a trace (an effect,
a retry or a dead letter) is version 1, and is counted there. One without a trace runs at the current
version, and may have been cut off by a crash. So declare `@v(1)` one deploy before
`@v(2)`. `loom compat` warns otherwise.

A new leader reads the open rows of `loom_delivery_versions` when it takes the lease.
Those that no handler fits go to dead letters, also if the build has the version and its reaction no longer
subscribes to the event. `ReplayProcess` is a new pass, at the current version.

### Corrections found in review

Review of the finished work proved three cases, on both stores, in which an outside call
could be repeated under another version's name. The first three rules below correct this ADR
for them. The other two close gaps in what protects a rollback and in what is counted.

**A dismissed delivery stays finished.** A delivery can be held because its process is
gone, and be dismissed while the checkpoint of that process is still before the event. The
dismissal removed the version, so a later build that had the process again began the event
anew, at its current version. Now the dismissal leaves a mark in its own transaction: version 0 in
`loom_delivery_versions`. A build that has the process passes the event by, and the mark is
removed once the checkpoint has passed the event: at the leader's next step, or when the next leader takes
over. If the checkpoint is past the event already, there is no mark. It counts as no open work.

**A fork keeps the version of its effects.** A fork copies the settled effects of the
source, and its reactions ran at the current version. If the source settled `charge` at
version 1 and version 2 calls it `capture`, the fork did not find it, and paid again. Now:

- An effect records the version of its delivery, and a fork copies that. The fork's copy of the
  event **runs at that version**, whichever is current. If the build has no reaction of it,
  the copy is held as a dead letter, like any delivery.
- **A process effect without a version is version 1**, also one that a fork copied. That is the
  rule for the other deliveries that left a trace. It was not applied to forks before, on the ground that
  a copied effect is no trace of a delivery. But it is the trace of a call.
- A redrive as another version moves the effects of the delivery with it, so a fork
  goes on where the source ended.
- An event whose reaction settled no effect has nothing to repeat. The fork's copy of it
  runs at the current version, as a fork's steps past the fork point do.

**A dead letter names the version of its delivery.** The version is removed when the delivery
finished, but a dead letter of it could be left: the bus delivered the event again, or the checkpoint
was not written. A redrive then found no version, took the delivery for one from before versions, and
ran version 1. Now a redrive of a delivery that is settled [runs nothing](#one-attempt-at-a-delivery-acts), and
for one that is not, a letter has the version in its envelope (`delivery_version`), which an older
Loom ignores. The version of a delivery is that of its row, else of its effects, else what the letter or
the retry says, else 1. The effects come before the letter, because a redrive as another version moves
them, and not the other letters. For the same reason a build that holds a delivery writes no letter
if the row is gone, since another instance has finished it. But the row of an event from the bus can also have gone with another event that has its number.
If that number has a receipt, and none names this very event, the letter is written without a row ([more](#one-attempt-at-a-delivery-acts)).

A leader that adopts a delivery without a row takes the version of the letter too, if no effect names one.

**The first policy migration writes a floor.** The floor above needs a declared `@v`, but a policy can be
migrated in a service that has none. An older Loom then started there, and ran later children under the frozen
policy. Now the first `MigrateOperation` to another revision writes a row named `operation policy migrations` in
its own transaction, with its release, whether or not the service declares a version.

- It is for a Loom from before policy migrations. One that knows the name passes it by, whatever its
  release, since it [holds the operation](#rolling-back-from-b-to-a). So a rollback from B to A works as described there.
- Returning every operation to its frozen revision does not lift it. Loom cannot tell when nobody will migrate again.
  An operator [lifts it with a statement](../notes/workflow-recovery.md#migrating-the-policy-of-an-operation).
- A build that states no release writes none, and is not refused.

**What has no recorded version is counted.** `loom workflow versions` read only recorded versions
of deliveries, so a dead letter or a retry from before versioning was not in it, and version 1
could be dropped while they needed it. They count at version 1 now, and so does an effect of a delivery that
nothing finished: whatever the rule above for deliveries from before versioning calls a trace. A service that declares no
version sees its dead letters there too.

**A delivery is held if its version no longer subscribes to the event.** The rule above was applied only where the build
lacked the version. If it had the version, and the subscription was gone from it, the reaction answered nothing, and that counted as a success: what an older
build had begun was forgotten. Now "fits" means for a delivery that the reaction of its version is there **and subscribes to the event**. A new leader, a retry whose
time has come, a redrive, the bus and a fork's copy all ask that (`reactionTo`), with and without `@v`. For an event of the service's own log it must also be one that the walk over the log brings, and it brings none that the build has as another service's event.
Only a new leader and a fork's copy ask that (`reactsToLogged`). A retry and a redrive do not: see the [known limits](#known-limits). The dead letter says which version does not react to which event. Redrive it on a build in
which it does, or as another version, or dismiss it (`TestADroppedSubscriptionHoldsTheDelivery`).

**A frozen plan keeps its version from the moment it is frozen.** That was so only once it had a run. A plan that no look had advanced yet was in no count and no migration, and went on
under whichever look came next. After `LookDone`, the next event began the instance at the current version, and that look took the old plan. Now:

- A plan without a run counts as an open operation at its version, also after `LookDone`. `loom workflow versions` and the inspection show it, with the revision 0. **A migration must name it**, and records
  the new version in the plan's row (`advanced_by`).
- An instance that begins again after `LookDone` begins at the version of the plan that it left open, and not at the current one. If it left none, it begins at the current one.
- `AdvanceOperation` compares the two versions. If they differ, the operation is held with the code `no_workflow_handler`, and nothing of it is advanced. A look that freezes the same plan again and
  advances it in one turn fails instead. A migration of the instance ends both (`TestAFrozenPlanKeepsItsVersion`).

**A migration takes in the events that the row does not have.** A build without the loop appends events, and notes none on the instance's row. A release looked for them, and a
migration did not: the next look was not told of them, and the token of an inspection from before them was still good. Now the token has the version of the instance's last event, so **a token from before
an event is refused** (`ErrWorkflowChanged`). The transaction of the migration takes the log lock before it looks, so an event that is appended while the function runs is refused as well, and none can come between that and
the commit. If the last event is not on the row, the first look after the migration is told of an event, as after a release (`TestAMigrationSeesNewEvents`).

## Operations

### On a compatible build

Everything that decides what comes next is in the store: status, attempt number,
accepted finish and pause for each child, with the frozen dependencies, deadlines and
limits. Take 20 children, with 5 finished, 1 running and 1 paused by
`InterveneOperationChild`. Build B does this:

- **The 5** stay finished and satisfy their dependents.
- **The running one** keeps its attempt and its slot. It is not started again,
  because only a queued or retrying child is.
- **The paused one** stays paused until somebody resumes it.
- **The other 13** start in plan order as their dependencies succeed, within
  the same limits, with the deadlines and attempt budget frozen in the plan and run.

**"No attempt runs twice" has a condition on the product.** Loom commits one start
command for each attempt. That command is handled inside the look's own transaction,
which can roll back and run again. So its handler must only record the request. The
step itself belongs in the process reaction to that event, under `OnceReconciled`
with a key of parent, operation, child and attempt. `OnceReconciled` ends a
submission after 30 seconds (`effectSubmitLease` in
[effects_reconciled.go](../../effects_reconciled.go)). So a step must finish well
inside that, start work and check on it later, or run in a
[held resource](../notes/held-resources.md). Rigger's plan to run the
WebAssembly module in the command handler does not meet this. A module that a deploy
interrupts is then reconciled, not run blindly again.

### How Loom learns that a kind is unsupported

`Policy` is opaque, so only the product can say. It says so in two places:

1. **Before anything is advanced.** `OperationAdvance.Supports` is a function that
   gets the policy in use and one child, and returns nil or
   `loom.UnsupportedChild(reason)`. `AdvanceOperation` asks it about **every
   unfinished child**, before it computes a start, a stop or a deadline. An unknown
   kind is found at the first look after the deploy, not on day 5 when the child's
   turn comes.
2. **As a fallback**, `build` can return the same error. Nothing that the turn
   computed is kept.

Any other error from `build` fails the look, as today. Loom checks one thing without
asking: a policy revision that a migration introduced must be in
`OperationAdvance.PolicyRevisions`. If that list is empty, the build reads the frozen
revision only.

Rejected: a `Kind` on `OperationChild`, checked against a declared list. It would
add to the plan's format, would not help plans that are frozen already, and says
less: a kind may be known while its provider or script format is not.

### How an operation is held

The **operation** is held, not the whole loop, so an instance's other operations go on.

- `AdvanceOperation` returns `OperationTurn.Held` and no error. It starts, stops,
  retries, fails, skips and joins nothing.
- The settlement commits the hold as one history revision. `RebuildOperationView`
  and `OperationView` show it:

  ```text
  hold: unsupported_child   since 2026-12-26T10:04:00Z   build release 412
  child dns-7: this build cannot run kind "dns_record_v2"
  owner: build-ops   by: 2026-12-28T09:00:00Z
  next: deploy a build that supports it, or migrate the policy
  ```

- The child keeps its status, attempt and deadline. A running child can still
  finish, so a person who answers after 70 hours is heard on build C too.
- The owner is that of the operation's wait. The date is the earliest deadline of
  an unfinished child, or a day if that is sooner. `LoopDue` shows both, and the
  wait gets a `reason`.
- Every look asks again. The first build that supports all children clears the
  hold, with another revision.

**A hold does not stop the clock.** Deadlines are frozen. After the hold, a child
past its deadline fails as `child_deadline`, as its plan says, and only then is an
attempt that ran out of time told to stop. Child deadlines are
absolute times fixed when the plan is frozen, so "72 hours from when the step
starts" is a limit for Rigger to keep, not a child deadline. A child waiting for a
person also uses one of the `MaxConcurrent` slots, now as before: with 4, four such
children stop the plan.

If the **instance** has no handler at all, each of its open operations gets the same
history revision, with the code `no_workflow_handler`. The view explains both cases.

### Migrating a policy

```go
loom.OperationMigration{Aggregate: "Item", From: "1", To: "2", Migrate: policyV1ToV2}

client.MigrateOperation(ctx, parent, operationID, loom.OperationMigrationRequest{
    From: "1", To: "2", Reason: "script format 2", ExpectedVersion: reviewed,
}) // the actor is Metadata.Actor
```

- The function gets the frozen plan and the policy in use, and returns the new
  policy. It cannot change children, order, deadlines, requirements or budgets: that
  is a new operation.
- **The record** has the actor, reason, time, both revisions, a digest of both
  policies, the new policy itself, the run version and the build's release. It
  commits with the run's new `policy_revision`, a history revision and a wake. A look
  that raced it fails its revision check and decides again.
- **The frozen plan never changes.** `OperationPlan` still returns revision 1.
  `build` reads the policy in use from `LoadOperationPolicy`.
- Each attempt records the revision it started with. A running attempt goes on under
  its own, and only later starts use revision 2.
- `DryRun` answers the new policy and what `Supports` says of it, and writes nothing.
- No actor, no reason, another version, a closed or joined run, or no registered
  function: refused, and nothing changes.

### Rolling back from B to A

**No migration was applied.** B wrote only what A can read. Running children finish
once: the first valid finish of an attempt wins, whichever build receives it. A's
next commands are a function of the stored run, so they are what A would have given
after the same finishes.

**A migration was applied.** A does not list revision 2, so the operation is held
with `policy_revision`. A never applies its own reading of revision 1 by itself, and
never guesses at revision 2. Running children can still finish. The operator chooses:

1. **Roll forward** to B. The hold clears by itself.
2. **Return to the frozen revision**: `MigrateOperation` with `To: "1"`. That needs no
   function, because the frozen policy is still there, so A can do it. It is a second
   record; the first stays. It is refused while an attempt that began under revision 2
   can still finish. Afterwards A gives its own commands for the children that are
   left. What finished under revision 2 stays finished.

## Holding and migrating an instance

A hold is a **classified park** ([workflow_failure.go](../../workflow_failure.go)):
class `dependency`, code `no_workflow_handler`, no retry time. Existing status, CLI and
Loom releases since W06 already show and respect one.

- **Owner:** `operators`, as for any park. **Review:** within a day (`LoopParkFor`).
- **Next action:** `LoopDue.NextAction` is `resolve_version`, with the instance's
  version, the versions this build carries, and the remedy: deploy a build that has
  it, or migrate.
- `EndWait` and `RestartChild` refuse to clear it. An older Loom that does clear it
  meets the same check at the next look.
- Events, inbox messages, answers and finishes are still recorded.
- When a build that carries the version becomes the newest, it releases the row
  [within 30 seconds](#an-instance-in-progress), with
  its earlier failure count, and records that. The version did not change.

A **delivery** is held as a dead letter under its process, with the same code and
owner. The redrive ladder leaves classified letters alone. A letter that was parked for another failure leaves the ladder in the statement
that puts it on hold (`TestAHeldLetterIsOffTheLadder`). An operator redrives it on
a build that has the version, or redrives it as another version, which is a migration
with a record.

**`Client.MigrateWorkflow`** and `loom workflow migrate` move one instance:

1. The caller gives the target version, a reason and the token of the inspection they
   reviewed. A changed row is refused, and so is an event since then that is not on the row.
2. The generated `MigrateItemV1ToV2(ctx)` runs as a look under the lease. It can
   return commands and change waits. It must name every open wait, approval, agent
   request, resource and operation. One it leaves out is a refusal that names it.
3. The commands, waits, new version, cleared hold and audit record commit in one
   transaction. An error or a lost lease changes nothing but the record of the refusal.

The record has the instance, both versions, actor, reason, time, release and
generation, and what was open before and after. `-dry-run` prints it and rolls back.
A migration down (`@from(2) @to(1)`) must run on the newer build, **before** the
rollback. The CLI command is bound to the application, like the
[snapshot backfill](../../cli/snapshots/run.go), because it needs its code.

## Designs compared

| | **A. Old handlers in one build** (recommended) | **B. Old and new builds side by side** | **C. Markers inside one handler** |
| --- | --- | --- | --- |
| How | Pinned version, one function for each. | Each build claims only its own versions. | `if loom.Changed(ctx, "x")` records the branch taken. |
| **Election** | **Unchanged.** One leader, the newest generation, yields as in ADR 0010. | **Broken up.** See below. | Unchanged. |
| SQLite | Works. | Impossible: one process has the file. | Works. |
| Rollback | Holds only what began at a version the old build lacks. | Good while both run. | An old build ignores a marker it does not know: a silent change. |
| 7-day plans | Old functions stay in the code for a week or more. | Old instances must stay up for a week, on Cloud Run with no traffic to keep them. | Branches pile up in one function. |
| Fixes | Reach old work with the next deploy. | Old builds must be patched and redeployed too. | Reach all. |
| Main cost | Old code must still compile against today's types. | Operations, connections, and a new election. | A look reads state afresh each time and has no fixed sequence of steps to attach markers to. |

**What B does to election.** One session lock says who leads a service's processes, and
the newest generation asks an older leader to yield, then ends its session. `newest()`
also stops looks, timers, batches, projections and foreign events on every older
instance. B needs a lock and a connection for each version in use, a rule that spares
an old leader that still has work, and a `newest()` for each kind of work. Loom must
also know which live instance carries what. Projections must stay with the newest build
only. And an old build cannot restart once the new one has written a new event type,
because of its release floor.

**Migrating everything at deploy** was rejected as well: it is the silent change that
this ADR is to prevent.

**Recommendation: A.** It is the only one that works on both stores, leaves election
alone and fails visibly. Its real cost is old code in the build, for as long as the
longest work lasts. B remains possible later: the recorded versions are what it needs.

### What it costs a service that never uses it

- **No more statements** for a dispatch, look, settlement, reaction, effect or operation
  turn, but for the exceptions below. The new columns travel in statements that run already, as nulls, and a look
  compares one integer.
- **Seven queries** for held rows in the 30 seconds after an instance takes over: one at once, and one every
  5 seconds. Then none until it takes over again. Each reads an empty partial index. It is **one query**
  on SQLite, and on PostgreSQL without a generation, where no build takes over from another.
  `TestWorkflowVersionHoldIsReleasedByAFittingBuild` counts them over an hour.
- An instance's beat is one statement, as before. It now also reads how old its own last beat was.
- **One migration**: nullable columns, which on PostgreSQL rewrite nothing but take a
  short exclusive lock, and four empty tables.
- A read of a plan also reads its run, by primary key: 10 to 15 µs more, of 70 µs before on a local PostgreSQL and 13 µs on SQLite.
- An open row of `loom_delivery_versions` costs a takeover one more read, of its event.
- No generated code changes and no new setting. Only instances of a removed loop
  behave differently: they are held.

A loop that declares `@v` looks for an open plan of the instance in the statement that creates its row. An instance has few plans, and they are read by
the first columns of the primary key. With 20 plans that took 35 to 45 µs, on a local PostgreSQL and on SQLite. A loop without `@v` sends the statement of before.

A service that declares `@v` on a process pays one insert and one delete for each
delivery. One from the bus also reads the receipt again after the insert, and a dispatch that the reaction makes
itself costs another insert and delete. `TestDeliveryStatements` has the numbers, with and without versions.

A process without versions sends as many statements for an event as with `v0.223.0`, counted there in the same way: 6 to 10 for
one from the log, and for one from the bus as many, or one less if the process has a retry policy or an effect: 2 to 5 instead of 3 to 6. Its receipt and
its retry are read in one statement. But four of those that it sends, and that one,
[ask more](#one-attempt-at-a-delivery-acts): the look for a retry before the reaction to an event of the log, the claim of an effect,
the log lock of a dispatch that
the reaction makes itself, and the receipt of another service's event. Each looks into two or three primary
keys. That took 25 to 35 µs of a statement that takes 90 to 100 µs without it, and for the look 55 to 60 µs
of one that takes 75 to 95 µs without it, on a local PostgreSQL. These are the exceptions:

- **A reaction to an event of another service that dispatches by itself, and does not return its commands, costs two
  statements more**, and so 7 instead of 6 where the look for a retry is saved: the dispatch goes on record in its own transaction, and off it with the receipt. The bus can deliver
  an event twice at a time, and nothing else would tell an operator who moves the delivery that one of the two has
  dispatched. A reaction that returns its commands does not pay this.
- An attempt that fails after a call notes in one statement for each effect that it has ended. Whoever parks a letter or
  arms a retry sends one more, which locks the delivery or the checkpoint.
- A reaction that has called or dispatched is renewed every 15 seconds while it runs, with one statement.
- **The first event after an instance takes the lease costs 5 statements more than with `v0.223.0`, or 6 if the process has neither an effect
  nor a retry policy**, and with versions 2 or 3 more than its next event. The same goes for the event after a step whose checkpoint was not written, and for one where
  another leader left its mark. That one event may have been tried before, and still be under way elsewhere:
  - Before the reaction, one write marks the checkpoint, and one read asks what is left of the delivery. A process without an effect or a retry policy
    also looks for a retry, which the others do for each event. With versions the insert of the row asks what is left.
  - With the checkpoint, in one transaction, three statements, each also if there is no row: one settles a row that another attempt may have left, one
    writes a row if a letter or a retry is there that would run the event again, and one sweeps the settled rows that the checkpoint has passed. With
    versions the row is settled and swept, and not only deleted.
  - That is once for each process and takeover, however many events follow. If it is the first event of the instance, the two statements of
    the sweep that each instance sends once a minute (below) come on top. `TestDeliveryStatementsOfTheFirstEvent` counts all of it: 7 or 8, and with versions 4 or 5.
- **A reaction that failed asks once more before each further try**, whether the delivery is still its own: one statement for each of the two tries
  that can follow a failure at once. `v0.223.0` sends none there. They come after a pause of 100 or 200 ms, in which another attempt can settle the delivery.
- **An event that was in the log as an instance took the lease costs one read more, or two if the process has neither an effect nor a retry
  policy**, and with versions one read and one write:
  another build may have come to it first, if it subscribed to other events. One logged since costs no statement more, unless
  a leader that was only thought dead has [left its mark](#one-attempt-at-a-delivery-acts) there or further on. `TestDeliveryStatementsAfterATakeover` has the numbers.
- The takeover itself costs three statements for an instance, however many processes it has: the rows of open deliveries, up to 1000 lapsed rows of attempts to delete,
  and the end of the log. Each process with versions adds one. Rows that are there cost more, but a service without versions has few: those of redrives and retries.
- Whoever parks a letter or arms a retry of an event from the log without versions writes a marker in `loom_delivery_attempts`, which lapses
  after a minute, and deletes up to four that have lapsed. That is two statements, or up to two more if the minute's sweep is due. **So markers go faster than they come**, however many events
  one leader parks. With versions that is so in the first minute after a takeover only. A redrive or a retry that settles the delivery deletes its marker.
- Each instance deletes up to 100 lapsed rows of that table with one statement a minute, and looks with another one for up to 100 rows of deliveries
  that nobody has, once an attempt has ended or as it writes
  a row there. If there were 100, the next attempt goes on and does not wait for the minute, so they go faster than they come. That look takes 1 ms, 10 to 20 ms with 10,000 dead letters, and 65 ms with 30,000. Only one function writes one (`writeAttempt`), and it sweeps first, so no path is left out: a worker that only redrives, and dies
  each time, sweeps too.
- A dispatch whose transaction is open for more than 15 seconds goes on record once more, just before it commits.
- A reaction's own dispatch that appends no event reads once more, since it takes no log lock.
- An event that the bus brings again after it was settled is decoded before it is passed by, and so is one whose retry or redrive finds
  that nothing is left to run. That is no statement, unless the event has fields to decrypt. One from the bus that cannot be decoded sends none more either:
  the statement that looks for a receipt also says whether that is its own (`TestDeliveryStatementsOfAnEventThatCannotBeDecoded`).
- If the number of an event from the bus has a receipt already as the event is settled, that costs one statement more, or two if the receipt is of another event: this one then gets a receipt of its own.
  That takes two attempts at a time, or two events with one number.
- A redrive or a retry writes and settles a row at version 1. Without it nothing could tell an
  attempt under way that an operator moved the delivery.
- **An instance that starts or takes over while a process has an open row of another service's event asks once for each event of
  another service on the bus that this process does not react to**, with one statement. `v0.223.0` passes those by without one. The row may be of an event that only
  an older build reacted to. The same statement says whether any such row is left, so the cost ends with the first of those events after the last row was
  settled or removed, and does not wait for the next time that the rows are read. It lasts for as long as a retry waits, or a dead letter lies whose redrive has failed.
  An instance that finds no such row does not ask. `TestDeliveryStatementsOfUnrelatedEvents` counts them.

One that declares any version checks for held rows once a minute, besides those after a takeover.

## One attempt at a delivery acts

The log runner, a redrive, a durable retry and the bus can each run a delivery, at the same time and on
several builds. Two gaps let one event run under two versions, and charge twice:

- A redrive or a retry that succeeded removed the version **before the checkpoint had passed the event**. A
  leader that came to the event then began it anew, at its current version.
- An attempt that had begun **went on after the delivery was moved** to another version, or settled by another attempt.

**What says that a delivery is settled stays until nothing can run it again.** `n` in the row is a delivery
that is open at version n, `-n` is one that was settled at n, and 0 is one that was dismissed. A settled row goes with the
checkpoint that passes the event, unless a dead letter or a retry still names the delivery. Then it goes with the last
of those. Whoever settles one of the service's own events also sweeps the rows of that process that nobody needs, and so
does a new leader. A retry that an operator cancels (`CancelTimer`) takes the open row along, unless a dead letter has the delivery or the
process has yet to pass the event. If the bus brings such an event again it begins anew.
A retry that is canceled just before the checkpoint passes its event leaves an open row that nobody has. So each instance also
removes, once a minute, the rows whose event is passed and that no letter, retry or attempt under way names (`sweepDeliveries`), whatever left them.
`v0.223.0` beside this release takes only the timer as it cancels a retry. For an event of another service it leaves an open row and no receipt. If the
process declares no version, the same sweep removes such a row once no letter, retry or attempt under way names it: at version 1 it says nothing
that a delivery without a row does not, and an attempt from the bus does without it. An instance whose build declares versions leaves such a row, since the bus may
bring the event again. One without versions beside it cannot tell whose row it is ([limit](#known-limits)).
So there are never more rows than unfinished deliveries, events that the checkpoint has not passed, and what came to lie there since the last sweep.
A redrive or a retry of a settled delivery runs nothing and answers no error: its letter or timer just goes. It
cannot be moved. (There are two exceptions, both of an event from the bus: its letter or retry lacks the time or the instance, or no receipt says that it is of this event, [below](#known-limits).)
All of this also holds for an event whose envelope names no source service, which the bus takes: its key is `:<global_seq>`.

**An event from the bus can name the receiving service itself as its source**, though its type is another service's. The log can have an event with the same number, and
`loom_delivery_versions` has one name for both. So such a delivery has no row there, also with a declared version. It has a receipt, as in `v0.223.0`, and that alone says that it is settled or
dismissed. The log does not ask for receipts, and this delivery does not ask for the row or the checkpoint: neither ends the other
(`TestAnEventFromTheBusThatNamesItsReceiver`).
Which of the two a dead letter or a retry has is for the log to say, and not for what the build declares of the type, since another build may declare it otherwise. A dismissal, a redrive, a retry and a leader that takes over
read the event with that number and compare all that an envelope says of which event it has: its type, namespace, aggregate type, aggregate ID, aggregate version and time (`eventMembers`, `TestEveryMemberTellsTwoEventsApart`). If they are the letter's, the letter is of the log's event. If not, or if there is none, the bus brought it.
The log keeps microseconds, so the times are compared to the microsecond there. Those of two events from the bus are compared to the nanosecond.
Whoever holds a delivery compares the same members with each dead letter that has its number. Only a letter of the very event stands for it, and none that no redrive takes, unless the delivery could not be redriven either. Otherwise, and also if the type, the aggregate ID or the time is missing, it gets one of its own (`TestAHeldRetryKeepsItsOwnRecord`, `TestALetterThatCouldNotHoldItsEventStandsForNoOther`).
A receipt says in `loom_dedup.event` which event it is of, as a short hash of the same members. A redrive and a retry of an event from the bus go by the receipt of that very event alone.
**If a letter or a retry does not say the time or the instance of its event, [as some do](#known-limits), no receipt ends a dead letter or a retry of it**: nothing tells it apart from another one for certain, and each runs, as in `v0.223.0` (`TestALetterWithoutATimeEndsNoOther`). If the envelope of an event from the bus has no time or no aggregate ID that a letter can hold (it is missing, or no UUID, as `bill-17`), its letter and its retry have a hash of the envelope as it came, with those texts and the data, and without the trace and the number (`unkept_event`). Their receipt has that too, and it ends only an attempt that the bus has begun at an event with the same envelope (`TestAnUndecodableEventIsParkedBesideOneThatIsAlmostTheSame`).
If the number has another
receipt already, this one gets its own beside it (`TestAReceiptEndsOnlyItsOwnEvent`). The two events still share one row in `loom_delivery_versions`, and whoever is settled or dismissed first takes that along. An attempt at the other goes on without a row, as one that never had one, and if no reaction
of the build fits it, its dead letter is written without one too: the letter names the version (`TestAnAttemptOutlivesTheRowOfAnotherEvent`). A receipt does not say which event it is of if `v0.223.0` wrote it, if it was compacted, or if the letter that was dismissed did not say it.
**Such a one proves nothing about this event**: it ends no redrive, no retry and no attempt that the bus has begun, and one that fails is parked, as in `v0.223.0` (`TestAReceiptThatNamesNoEventEndsNoAttempt`). Only before the bus's attempt begins is any receipt with the number enough: then the event is a duplicate, as there. The receipt of a dismissal is not: `v0.223.0` has none, and would run another event with the number.
So that receipt has a mark (`loom_dedup.dismissed`), and the bus passes by the very event only. Once anything with the number is settled, the number is over, as there, and the mark goes.
There is one more difference between what settles an event. `v0.223.0` leaves a receipt if the bus's own attempt succeeds, but none if a retry or a redrive settles an event that names the receiving service as its source. So here such a retry, redrive or dismissal leaves its receipt under a key that has the event besides the number: it ends that very event, and no other, also for a `v0.223.0` beside this release ([all places](#where-a-delivery-from-the-bus-ends)).
That is not so for an event that cannot be decoded. `v0.223.0` parks it without a look at the receipts and the retries, so here only its own receipt keeps it from a dead letter (`TestAnEventThatCannotBeDecodedIsParkedWhateverHasItsNumber`), and no retry that waits under its number does (`TestAnEventThatCannotBeDecodedIsParkedWhileARetryOfAnotherWaits`). A letter that could not hold something else of its event has the hash of what the event had, in the same field, so its dismissal leaves a receipt that names the event. A dismissal does not keep such an event away for good: if `CompactDedup` has made a bit of that receipt, which it does only once something else with the number was settled, or the letter that was dismissed did not say its event, as one of `v0.223.0`, an event that cannot be decoded is parked again when the bus brings it again, as in `v0.223.0`.
If others take the row again and again, or write it anew, that settles nothing: a redrive and a retry answer `loom.ErrDeliveryLost` and are tried again later (`TestARowThatOthersTakeSettlesNothing`), and what a failed attempt leaves is written all the same (`TestAFailureIsRecordedHoweverOftenOthersAreInTheWay`, `TestAnAttemptOutlivesTheRowOfAnotherEvent`), unless an operator has moved the row meanwhile ([below](#known-limits)). `CompactDedup` leaves a receipt alone while a dead letter or a retry names its number, since a bit in a block cannot say which event it is of. The letter of a retry that could not be read [names none](#the-key-of-a-retry-and-its-record).

**An attempt acts only while the delivery is its own.** The claim of an effect asks for the row at the
attempt's version in its own statement, and a dispatch in its own transaction. For an event of another service both also ask
that there is no receipt of that very event: an attempt without versions has no row, and settles with that alone. Both lock the row, and so does a move. So
either the move comes first, and the attempt gets `loom.ErrDeliveryLost`, which says to which version the
delivery was moved, or that it was settled or dismissed, or that another leader has passed the event. Or the claim or the dispatch comes first, and **the move is refused until that
attempt has ended**. Otherwise both versions would act. Each effect says how many of its attempts belong to an attempt at the
delivery that has ended (`loom_effects.ended`). An attempt that has dispatched, or that goes on for 15 seconds after a call, has a
row of its own in `loom_delivery_attempts`, and renews it. The renewal starts with the dispatch and not after it, on another
connection and in a row apart, and each time is that of the statement, not of its transaction. So a dispatch whose transaction is open for minutes counts as under way
once it has committed. A leader without versions does not
record a dispatch in its first 15 seconds ([below](#one-attempt-at-a-delivery-acts)). The commands that a reaction *returns* settle
the delivery in the same transaction. An attempt that lost parks nothing and arms nothing. A reaction that failed
is tried again up to twice after a short pause, and **asks before each of these tries too**: if the delivery was settled or moved meanwhile, the reaction does not run again. An event is decoded *before* the store is asked, by all four: an upcast can take long, and
what is settled meanwhile does not run. A retry that finds its delivery
moved goes on at the new version, and spends no attempt on that.

An attempt whose process died says nothing. It counts as under way for a minute after its last call, dispatch or
renewal, and then the delivery can be moved. No redrive, by an operator or the ladder, shortens that: they know nothing of the
other attempts. A call in doubt has to be resolved besides. `ResolveEffect` with the call's result ends the wait for that call, if
nobody else has claimed the effect. Without a result it does not, since a caller that only stalled could still make the call.
An attempt that stalled for longer finds the delivery moved before its next effect.

**A redrive acts only while it has the letter.** Each of its claims of an effect and each of its dispatches also asks that the letter is there
with its claim, and so does the dispatch of the commands that a reaction returns, or of a timer's command. That locks the letter, before the row of
the delivery, so a dismissal comes before all of it or waits for it. If the letter was dismissed or is another redrive's, the attempt has lost: it leaves the
delivery, the receipt, the letter and the ladder as they are (`TestALostRedriveLeavesTheDismissal`). Three things are still written. The outcome of a call that it had
claimed while the letter was its own is recorded, since the call was made. An attempt notes that it has ended: in the effects that it claimed (`loom_effects.ended`), and
by taking away its own row in `loom_delivery_attempts`. And what it is just finding out about a call of an *earlier* attempt is recorded: that is a [known limit](#known-limits).
A dispatch that began while the letter was the redrive's own goes through, also if the claim lapses meanwhile and another redrive takes the letter. If it had
the commands that the reaction returned, the delivery is settled with it, and the other redrive cannot settle it a second time.
If a redrive fails and the store cannot say whether the letter was still its own, the ladder counts no step, and takes the same one again once the claim has lapsed.
A sweep of the ladder takes 50 letters, those that are due for the longest time first. **Each that it could not redrive gets another time or leaves the ladder**, so a page of them keeps no other letter from its turn
(`TestDismissedLettersStopNoRedrive`, `TestNoAnswerOfARedriveStopsTheLadder`). It leaves for good if it is on hold, or if its delivery was dismissed with another letter. If that is one of the service's own events, the letter stays, `Config.OnDeadLetter` is told of it then, and it can be dismissed too.
If it is another service's, all that is left of the dismissal is a receipt, as of a delivery that was settled: the letter is removed at its turn, and nobody is told of that one (if that letter or the dismissed one lacks the time or the instance, its reaction [runs](#known-limits)). If another redrive has the letter, or the delivery was
moved meanwhile, or the claim was lost, no step is counted, and it has another turn a second later, behind the others that are due. An answer that the store does not take as it is, such as one with a zero byte on PostgreSQL or a time to try again after the year 9999, is
stored without what is refused, and does not end the sweep.
The ladder claims a letter only if its turn is still the one that the sweep read. So one that was put on hold since is left alone, also if an operator's redrive did that a moment before (`TestAHeldLetterIsOffTheLadder`).

**A dismissal ends every attempt**, but for one from the bus if the letter does not say which event it has ([known limits](#known-limits)). Version 0 in the row, or the receipt for an event of another service, is what each attempt asks for, so none starts
a reaction after it, and none that is running makes a further call or dispatch, or settles the delivery (`TestADismissedDeliveryNeverRuns`). The operator is told of
a call that is being made: it is in `EffectsInDoubt`. If an attempt has settled the delivery just before, that stands, and the dismissal only takes the letter.

**An attempt may write the row of a delivery only while it owns what it runs from**: the log runner while the checkpoint has not passed
the event, a retry while its timer is as it claimed it, a redrive while it has the letter. A worker that stalled for longer
than its lease finds that another one has settled the delivery and that nothing is left of it. It cannot begin it anew.

**Nobody deletes a row because of what it read before.** The statement itself says what makes it right, under a lock on the
row, so it does not matter who commits just before it:

| Who | What the statement relies on |
| --- | --- |
| The log runner that wrote the row, with the checkpoint | The row is as it wrote it. Whoever parks a letter or arms a retry changes `began_at`. If it was changed, the row is settled and stays while a letter or a retry names it. |
| Whoever settles a delivery | The row is at the version of the attempt. For an event of another service, its receipt is the first: of two that write one, the second has lost, and its commands are rolled back. |
| The log runner without versions | No other leader has come to the event or further, and none has parked it or armed a retry: the checkpoint row says so (`failing_seq`), in the statement that moves it. |
| A log runner that cannot move the checkpoint | The delivery is still at its version. It is marked as settled, and the next leader passes the event by. |
| All others: a canceled retry, a new leader, a dismissal, an attempt that found the delivery settled | `dropDelivery` locks the row. It goes only with a receipt of its number, or if the event is passed and no letter or retry names it. For a canceled retry of another service's event, no letter names it. |
| The sweep of settled rows | The checkpoint has passed the event, and no letter or retry names it. Nobody adds one to a settled delivery. |
| The sweep of rows without an owner, once a minute | It finds a row whose event is passed, or that has a receipt, or that is at version 1 for another service's event and a process without versions, and that no letter, retry or live attempt names. Then it locks the row, and the statement that deletes it asks all of that again: a letter or a dispatch may have come. |
| An operator's move | No transaction is open that asked before the row was there. The row is at the version that was read, and the letter is still this redrive's. |
| An attempt that ends | Its own row in `loom_delivery_attempts`, and as many of an effect's attempts as it made. Anyone may delete a row that has lapsed. |

**A new leader asks the store about every event that was in the log as it took over**, and not only about the first one: whether it waits for its
retry, and then, in one statement, whether it is settled or has a letter. Whoever settles it deletes the letter or the retry in the same transaction,
so there is no moment at which the leader finds neither. Nothing else runs between that and the reaction. The build before may have subscribed to other events, and so have come to a later one first.
Its retries that wait are among what the leader reads at the takeover (`resumeDeliveries`).

**A leader that was only thought dead can also come to an event that was logged after the takeover.** Whatever it leaves there, it marks
in the checkpoint row (`failing_seq`), and the mark stays until the checkpoint has passed that event. The new leader finds it, and
what was settled, without a statement more: with versions, as it writes the row of the delivery. Without, as it looks for a retry before the
reaction, and as the flusher reads the checkpoints back every `Config.CheckpointEvery`.

**A process without versions** has no row for an event from the log or the bus. Its attempt asks that no row at
another version, no receipt of that very event and no checkpoint says that it is over. A move of a delivery without a row first writes one at version
1. Then **every move** locks `loom_delivery_versions` against writers, and waits for as long as the statements and dispatches that could have
missed the row take to end, at most `Config.LogLockWait`. Only after that, and under that lock, does it read the row, the receipt and what
other attempts did. A row that was there before is no reason to skip this: a redrive that failed can have written it while the
dispatch of a bus attempt was open. While a move waits, new claims and dispatches of reactions wait behind it, in all services of that store.
If something is open for longer, the move is refused and changes nothing. A move is an operator's act, and rare.

**The operator pays for what an attempt without versions does not record, not each event.** A leader that was only thought dead can have
dispatched for an event of the log while another one parks it. So **for a minute after an event of the log was parked by a process without
versions, `RedriveDeadLetterAs` refuses to move it**, and says when to try again. An instance *with* versions that took over less than a minute
ago leaves the same marker, since it cannot know who ran before it. A plain redrive is not
held up. That is enough for an attempt that had begun by then: a dispatch goes without a record only in an attempt's first 15 seconds, and 15 seconds later the
attempt is on record if it goes on. An attempt that is older records each dispatch at once. A letter's age alone would not be
enough, since an attempt can stall for longer and then dispatch. **It does not cover a leader that stalls before its attempt begins**, and begins it
when the marker is gone or was never left: that is a [known limit](#known-limits).

**A success counts also if the leader has lost its place.** If the checkpoint is not where it left it, or cannot be written, or `Close` cancels the
runner just then, the delivery is recorded as settled by itself, for at most 5 seconds. The next leader passes the event by, and a letter or retry that another one has left runs nothing.

### Where a delivery from the bus ends

These are all places where the bus is done with an event of another service and its reaction has not run to its end. Two events can have one number, so each says what it asks besides that.
In none of them does this release end an event that `v0.223.0` would have run or parked, but for the [known limits](#known-limits) that each names (`TestTheBusEndsNoEventForARetry`, `TestTheBusEndsNoEventForAReceipt`). What a client answers with an error, as one that a newer build has replaced, the bus brings again.

| The bus is done with the event, since | This release asks | `v0.223.0` asks |
| --- | --- | --- |
| the process does not react to its type | for the type, and if some version of the process has a delivery under way for that | for the type |
| it was settled by the bus's own attempt | before the attempt: for a receipt, or its bit, of that number. If it cannot be decoded: for the receipt of this very event | the same for the number. It parks what it cannot decode, without asking |
| it was settled by a retry or a redrive | the same. But if the event names this service as its source: only for the receipt of this very event | the same. But if the event names this service as its source: nothing, there is no receipt, and it runs again |
| its dead letter was dismissed | for the receipt of this very event. A letter that does not say which event it has leaves none that ends anything | nothing: it has no dismissal |
| a retry waits | if the process has `@retry` or effects, or its current version does not react to the event ([limit](#known-limits)): for a retry whose key has that number, whatever its record says. If not: for a retry that runs this very event as it fires: its key names a delivery by the [rule below](#the-key-of-a-retry-and-its-record), and its record has this event. If it cannot be decoded: nothing, it is parked | if the process has `@retry` or effects: for a retry with that number. If not: nothing, it runs also beside its own retry |
| it was settled or dismissed while the attempt began or ran | for the receipt of this very event | nothing: both run |
| the delivery was moved to another version, or no reaction fits its version | for the row of that number. What no reaction fits becomes a dead letter | nothing: it has no versions |
| its reaction failed, and a retry with its number is there | if that runs this very event as it fires, as above. If not, the event is parked | for the number: the event is lost |
| it is for a projection (`loom-projections`) | for the type, the source, and a receipt or bit of that number | the same |

The log asks for a retry in the same way: a process that has neither `@retry` nor effects passes an event of its own log by only for a retry that runs that very event as it fires, if its current version reacts to the event. A retry goes by its record then, and not by its key.
Loom writes the two alike. If they differ, as after a change by hand, the retry runs what its record says as it fires, and keeps no other event from its reaction, but where the key alone counts in the table (`TestARetryStandsOnlyForWhatItRuns`).
If nothing can run such a retry, as one of a process that the build does not have, its dead letter of the runner `retry` names no delivery: not that of the key, which can have a dead letter or an attempt of its own, and not that of the record. So its dismissal marks none as handled, and neither does a
cancellation of the retry end an attempt at one (`TestWhatIsLeftOfAnotherRetryEndsNothing`). `v0.223.0` does not write a key beside any letter.

#### The key of a retry and its record

**The key of a retry names a delivery if the retry can be decoded as it is when it fires, no member of its record or of its event comes twice, and it says the process, the service and the number of the key.** What a member says is what Go's decoder finds and is no null, so `Service` says the service, and `servıce`
with a dotless i does not (`TestARetryWithADotlessISaysNoService`). Of two members with the very same name PostgreSQL stores only the last.
As a retry fires, the members of its event get the names as Loom writes them, so a statement that reads its letter finds the same delivery and the same event (`TestTheLetterOfARetryHasTheNamesThatLoomWrites`). One other shape counts too, since `v0.223.0` has written it for an event that is no JSON: the process of the key, and an event that is its type and nothing else. Any other record names no delivery, whatever is wrong with it, as one with too many levels, one that is cut off, an event that is empty or null, or a member whose type is not that of the record or the event in Go (`TestARetryWhoseRecordDiffersFiresForNoOther`,
`TestTheLetterOfARetryWhoseRecordDiffersEndsNoOther`, `TestACanceledRetryWhoseRecordDiffersEndsNoOther`, `TestWhatIsCutOffNamesNoOtherDelivery`).
One function decodes the record and one its event (`decodeRetry`, `decodeEnvelope`), for the retry that fires and for all that ask which delivery it is of. They leave the event's data as it is, and look at nothing that a retry fires without, as when its fields were sealed. So a retry whose data a build cannot decode still stands for its event, and becomes its letter as it fires.
A dead letter of a process that is redriven or dismissed goes by the same function: if its event cannot be decoded, it names no delivery (`TestALetterNamesItsDeliveryAsItIsDecoded`).
The exception is a letter that is no JSON for Go: it has too many levels, or it is a text in SQLite that is broken, as `"data":[1,]`, which Loom does not write. Each object and each list in it is then read as an empty one, so what is wrong inside one is not seen, in the data or in `meta.actor`. If the rest can be decoded, the letter names its delivery, and still cannot be redriven.
All that goes by the key asks for that: the letter of a retry, its cancellation, and whether the bus or the log passes an event by for it, but where the key alone counts in the table. A retry that cannot be decoded, or has a member twice, does not run: it becomes a letter without a name. So does one that says another delivery than its key if
nothing in the build reacts to its event (`TestARetryWhoseRecordDiffersIsNotHeldForAnother`). Else it fires as any retry of the delivery that it says, as with `v0.223.0`.
A retry that says that it could not hold all of its event (`unkept`) names its delivery too, but cannot run it. So it keeps no event from its reaction, but where the key alone counts (`TestARetryStandsForWhatItCanRun`).
The cost: **the letter or the cancellation of a retry that cannot be read ends no delivery**, also if it was of the one that the key names. Its dismissal marks nothing as handled, stops no attempt, and names none of its calls that are in doubt. `v0.223.0` settles nothing there either.

What only asks if a retry waits goes by its key, whatever its record says: the count of open work, the removal of rows and `CompactDedup`. For the delivery of the key that can keep too much, and ends nothing. If the record says another one, these do not look for that.

### Known limits

**Moving events or instances between versions is not ready for production.** No service declares a version yet. The limits
of the second list are to be closed before one does.

**The general case for an event of the service's own log**: a delivery's row that is written or left open after the new leader has read the open deliveries, and whose event its walk over the log does not bring, is passed and removed.

**A service that declares no version, and moves nothing**, can meet these:

- **A reaction can start a second time just after a takeover.** It needs a process without versions, effects and a retry policy. Such a
  process sends no statement before a reaction, and one more for each event is what this avoids. If a leader that was only
  thought dead has settled an event that was logged *after* the takeover, and the new leader comes there before the flusher has read the mark
  (`Config.CheckpointEvery`, a second by default), its reaction starts. **Loom refuses each call, each dispatch and the commands that it
  returns** (`TestDeliveryRowsHaveOneOwner`, "asks for nothing"). What the reaction does without Loom, as a call outside
  `loom.Once`, Loom cannot refuse. The same goes for an event that such a leader has parked and an operator has dismissed by then.
- **A reaction can start in the moment in which its delivery is dismissed.** Each attempt asks the store last thing before its reaction. If it stalls
  between that answer and the reaction, or the dismissal commits just then, the reaction starts. Loom refuses each call, each dispatch and
  the returned commands of it, as above. `v0.223.0` refuses none of them.
- **A dismissal does not wait for a statement that an attempt without versions has just sent.** Such an attempt has no row to lock. If its claim of an
  effect, or its own `Dispatch`, began before the dismissal committed, it goes through, and the answer may not name it. So do the commands that the reaction
  to an event of the service's own log returns. That takes a second
  attempt at an event that is parked already: the bus brought it twice, or a leader that was only thought dead still has it. Its next step is refused. `v0.223.0` has the same two attempts, and refuses neither.
- **A reaction that a crash cut off is passed by if the next build no longer subscribes to the event**, or has it as another service's. A process without versions writes no row for a delivery, so the new build
  does not know that it was begun, and nobody is told. That needs a deploy that takes the subscription, or the process, away while the older build is in the middle of the reaction, and the older one must not finish it. If it had made a call with
  `loom.Once`, `loom workflow versions` counts that at version 1. A delivery with a retry or a dead letter is held. `v0.223.0` passes by all of them. End the open work of a process
  before you take a subscription away, or declare `@v(1)`: then each delivery has a row.
- **The look after a hold may not be told of an event.** The instances of a loop that a build no longer has are held also without versions, and that build notes no event on them. The release looks for such an event, and can
  miss one in the cases that the second list names: it was appended after the release, it was made before an answer and committed after it, a clock was behind, a fork brought it with its old time, or a look came between and `v0.223.0` had made the row for a wait. The look still comes and reads the state with the event in it, but `Looking.Event` is false.
  `v0.223.0` notes none of these events either.
- **The letter of a retry can lack the name of its delivery.** `v0.223.0` parked a retry that it could not read, or whose process it did not have, without its key. If it could not read
  anything of the retry, or nothing of an event of a process that it had, it wrote the key into the letter as its one member, `{"retry_key": "..."}`. Loom does not go by that: nothing is left there that says the same as the key. This release names the delivery beside the letter, but not if it cannot read the
  record of the retry ([above](#where-a-delivery-from-the-bus-ends)). Of an event that
  could not be written as JSON, as one from the bus with a time zone of 24 hours, the letter of `v0.223.0` has only the type. Dismissing a
  letter without a name marks no delivery as handled, ends no attempt that is running, and names none of its calls. If the bus brings the event again to a build that has the process, or that has yet to pass it in the log, it runs, as with `v0.223.0`. If the process
  declares a version by then, it runs at that, since such a letter does not say that the delivery began before.
- **A letter with more levels than Go reads can only be dismissed.** Go reads 10,000 levels of lists and objects, and an event whose data has as many has one more in its letter. Loom knows on both stores which
  delivery that letter names, and a dismissal by its ID ends the delivery. A redrive answers `exceeded max depth` and the letter stays, as in `v0.223.0`. `Client.DeadLetters` and `Client.DismissedDeadLetters` list it, but
  the same lists over HTTP, and so in the console, answer nothing for a page that has it. In `v0.223.0` `GET /dead_letters` fails for such a page too. What else a letter can hold, and what `v0.223.0` does with it, is
  [listed here](../measurements/release-candidate/results/letter-shapes-v0.223.0.txt).
- **On PostgreSQL, a letter whose publisher has a very long name can be neither redriven nor dismissed.** An entry of an index holds about 2,700 bytes there, and the name of the publisher is in the keys of `loom_dedup` and
  `loom_delivery_versions`. So Loom cannot write down that such a delivery began or is over, if the name is longer than that after compression. The letter stops nothing else. A redrive and a dismissal both answer `index row size ... exceeds`, and the
  letter stays until somebody deletes its row by hand. In `v0.223.0` the redrive fails too, but only after the reaction, which so runs again with each redrive; here it does not start. If no letter is there, the bus is given the error after each reaction and
  brings the event again, as with `v0.223.0`. SQLite has no such limit (`TestALetterOfAPublisherWithALongName`).
- **An event from the bus that names the receiving service itself as its source shares two names with the event of the log that has the same number**: that of its
  retry and those of its effects, as in `v0.223.0`. It takes a publisher that fills in the wrong name, or two services that share one. If a process reacts to both events, and one of the two waits for
  its retry as the other comes, that other one is passed by without a reaction if the process has `@retry` or effects, as in `v0.223.0`. If it has neither, as after a deploy that took them away, the other one runs, as there. One from the bus that cannot be decoded is parked. And if both make a call under the same name in `loom.Once`, the second gets the result of the first,
  as in `v0.223.0`. `ResolveEffectRedrive` finds the letter to redrive by those names. If both events have one, it redrives the older letter, as `v0.223.0` does, and the other stays: redrive that by its ID.
  Everything else is kept apart ([above](#one-attempt-at-a-delivery-acts)). A letter of such an event that names no type is taken for one of the log's event if there is one with the number. A dismissal then marks that event, and leaves no receipt: the event from the bus can run again, and an attempt at it that is running can finish. The letter of a retry that cannot be read names neither of the two (`TestALetterThatLosesItsEventIsNotOfTheLogs`).
  The same goes for one that says all that the log's event does, and whose time differs by less than a microsecond.
- **The bus tells two events with the same source and the same number apart by nothing**, as after a publisher's store was replaced and its numbers began again. Once one of them is settled, the bus brings the other to no reaction, as in `v0.223.0`.
  The exception is one that a retry or a redrive has settled and that names the receiving service as its source: then the other runs, as there. A dismissal of one does not end the other either.
  **If a dismissed letter does not say all of its event, the bus's next delivery of that event runs**, or is parked again if it cannot be decoded, as in `v0.223.0`, which has no dismissal: nothing tells the event from another one with the number, and that one must not be lost. That goes for a letter of `v0.223.0` whose event could not be decoded, whose publisher gave no time or no aggregate ID, or that has only the key of a retry, and for a letter of either release whose retry could not be read.
  The dismissal ends the letter all the same, and nothing in Loom starts the reaction. Only the bus can, if it brings the event once more.
  If both have a dead letter or a retry, each has its own turn. What they still share: the names of their effects, so if both make a call under the same name in `loom.Once`, the second gets the result of the first; and the name of the retry, so while one waits for its retry
  the bus passes the other by if the process has `@retry` or effects. `v0.223.0` does both too. If the process has neither, as after a deploy that took them away, the other one runs, as in `v0.223.0`. There the event whose retry waits runs too if the bus brings it again. Here it does so only if the record of the retry does not say all of its event, as one of `v0.223.0` can: then the reaction runs once more as the retry fires.
  If both fail at the same time and each would arm the retry, the second becomes a dead letter that says so. In `v0.223.0` it is lost. An event that cannot be decoded is not passed by: it is parked, whatever waits or has a receipt under its number, unless that receipt names it. If `CompactDedup` has made a bit of that receipt, which it does only once something else with the number was settled, or the letter that was dismissed did not say its event, as one of `v0.223.0`, an event that cannot be decoded is parked again when the bus brings it again, as in `v0.223.0`. An attempt that the bus has begun ends only with a receipt of that very event. One that does not say which event it is of proves nothing about this one: from `v0.223.0` beside this release, or from the dismissal of a letter that does not say all of its event, as one of `v0.223.0` can.
  The attempt goes on, and is parked if it fails, or arms its retry. So if that receipt was of the same event after all, its reaction runs to the end a second time, as in `v0.223.0`. A call that `loom.Once` has on record is not made again.
  If the bus brings one event twice at a time, and the receipt of the first attempt is compacted while the second still runs, the second goes on to its end, as in `v0.223.0`. A call that `loom.Once` has on record is not made again.
  And if an operator cancels a retry while it runs, and another event with its number has a receipt, the attempt is not told of it and goes on, as each does in `v0.223.0`. If an operator moves one of the two to another version (`RedriveDeadLetterAs`), that is the version of the row that both have. An attempt that the bus has begun at the other, and that has made no call and no dispatch yet, then loses as if it had been moved itself: its next call or dispatch gets `loom.ErrDeliveryLost`, the commands that it returns do not run, and if it fails it leaves neither a dead letter nor a retry. **That event is then lost**, since the bus is done with it. So see that no attempt at the other runs before you move one of two such events. `v0.223.0` has no versions, and no such move.
- **Each dead letter and each retry of an event without a time or without an instance runs, also if they are of the same event.** Letters and receipts of `v0.223.0` can lack what says which event they are of, also if a Loom published it: of an event from the bus that it could not decode, its letter has only the type, the service and the number.
  A publisher that is no Loom may leave out `at` or `aggregate_id` as well. If the bus brings such an event twice and both are parked,
  both letters run when they are redriven, by an operator or by the ladder. That also goes for a letter that is left after another one was redriven or dismissed, or after the bus's own attempt succeeded: dismiss each of them. And a letter that does say all of its event still runs after one of the same event that does not was redriven or dismissed. If a retry of it is held, it gets a letter beside one that is there. `v0.223.0` runs each letter and each retry too. A call that `loom.Once` has on record is not made again,
  and what the bus brings after the first receipt starts no reaction. The exceptions are a receipt that only the dismissal of such a letter of `v0.223.0` left, and a letter of `v0.223.0` that names the receiving service as its source: that leaves none, also if it is redriven. In both the event runs if the bus brings it again, as in `v0.223.0`.
  A letter of this release has a hash of the envelope as it came. So once that is dismissed, the event is passed by if the bus brings the same envelope again (`TestALetterWithoutATimeEndsNoOther`), and runs if the publisher sends it with other bytes. An attempt that the bus has begun ends with the receipt of an event whose envelope is the same but for the trace. If the publisher sends such an event again with other bytes in its data, it counts as another one there: the attempt goes on, and one that cannot be decoded is parked again.
- **A receipt from before this release ends no dead letter and no retry.** `v0.223.0` does not write which event a receipt is of. So if it handled an event, and a dead letter or a retry of the same event is still there, a redrive or the retry runs the reaction once more, as in `v0.223.0`. A call that `loom.Once` has on record is not made again.
  From then on there is a receipt that says it, and another letter of the event runs nothing, unless that letter lacks the time or the instance (above). Dismiss a letter whose event you know to be handled.
- **A letter of a process that the build does not have is not held if nothing says at which version its delivery began**: it names none, and there is no row and no effect, as in a service that declares no version. A redrive answers `dead letter belongs to unknown process ...`, and the letter keeps its turns on the redrive ladder. So it can run by itself
  once a build has the process again. A retry of such a process becomes a dead letter of the runner `retry` when its time comes, which can only be dismissed. `v0.223.0` does the same with both.
- **A pending local retry can run automatically against a same-named foreign subscription after the event changes service, without an operator redrive.** The retry asks whether the reaction subscribes to an event of that name, and not whether that
  is now another service's. So the reaction gets the event as the service's own log has it. A turn on the redrive ladder does the same with a dead letter, and so does an operator's redrive. `v0.223.0` does all three. Give the event of the other service another name,
  or see that no retry and no dead letter of the old one is left before you deploy the change. `Client.Retries` and `Client.DeadLetters` list them.
- **An event of the log that the bus brings back to its own service can run once more after a dismissal.** It takes a build that declares the type as another service's, though the log has the very event, as after the type
  went from one service to another. The letter is then one of the log's event, and its dismissal leaves no receipt. If the bus brings the event again, or an attempt that the bus began is running, that reaction goes through. `v0.223.0` reacts to it each time (`runner_process.go:185-216` there).
  **A delivery that has a row, and that the log began before the type went to another service, is held** as a dead letter, as if the subscription were gone: the log brings the process no event of another service.
  A redrive on that build runs the reaction. If the bus brings the event too, the reaction runs for that as well, since the two have no record in common. So dismiss the letter if the bus has brought it, and redrive it if not.
- **Once an event is gone from the log, Loom cannot tell where a letter of it came from.** `DeleteStream` removes the events of a stream and leaves their letters and retries. `Reset` and a
  restore of an older backup replace the letters too, so there it takes an attempt without versions that was running and parks its event afterwards. Loom then takes such a letter, or a retry, for one of an event from
  the bus: it goes by the receipt alone, and no longer by what the log's delivery had in its row. So **a redrive of a letter that is left, or a retry that still waits, runs the reaction again**, also if
  the delivery was settled, or dismissed with another letter of it, before the event went. A call that `loom.Once` has on record as done is not made again, but the commands that the reaction returns are dispatched again.
  A dismissal after the event went leaves a receipt, and its record says `handled`. That stops what begins later: a redrive of another letter of the delivery then runs nothing, removes that letter and
  answers no error. **It may not stop an attempt that began before the event went**, such as a redrive of that other letter: the attempt can go on to make calls and dispatches, and to finish with the
  commands that it returns. `EffectsInDoubt` names a call that is being made as the letter is dismissed, and none that the attempt makes after that. `v0.223.0` has no dismissal, and redrives a letter that is left
  each time, whatever became of its delivery or its event. Dismiss or redrive all letters of an instance before its stream is deleted, and see that no retry of its events waits and no reaction to them runs. Stop the
  service's instances before a `Reset` or a restore.
- **An attempt that loses its delivery while it asks what became of an earlier call still records the answer.** `loom.Once` finds a call that an earlier attempt has
  left running, and asks the hook in `Config.Reconcile`. If a redrive loses its letter meanwhile, as its claim lapses and the letter is dismissed or claimed by another redrive, and
  the hook then says that the call was made, the effect becomes `done` with the hook's result. So an effect that the dismissal named in `EffectsInDoubt` can be settled just after. The statement asks
  for nothing but the effect's name, so it also replaces what `ResolveEffect` or a newer attempt has recorded meanwhile. The same goes for any other attempt
  whose delivery is dismissed, settled or moved while the hook runs. If the hook says that the call was not made, nothing is written, and the call is not made. `v0.223.0` writes
  the hook's answer in the same way, and there the call is made again too if the hook says that it was not made. These are like it, also in `v0.223.0`:
  - The result of a call that the attempt itself made with `loom.Once` replaces in the same way what was recorded while the call ran.
  - If the hook fails or there is none, and `Config.OnEffectInDoubt` is set, the effect is marked as in doubt (`in_doubt_at`), if it is still running and has no mark.
  - `loom.OnceReconciled` marks an earlier submission without an outcome as in doubt, and records what its lookup says: the receipt, or that the provider could not tell. It does so only
    while the effect is still running at the same attempt, so it replaces neither an operator's answer nor a newer attempt.

  The delivery, its receipt and the letter stay as they are in all of these, and the attempt's next call or dispatch gets `loom.ErrDeliveryLost`.
- **`v0.223.0` knows none of this.** Beside it, or after a rollback to it, an event of the service's own log whose delivery was settled before the
  checkpoint passed it runs again there, as it always did. The effects that it finds under the same name are
  not repeated. Its receipt of an event from the bus does not say which event that is, and proves nothing about another one with the number: an attempt at that one which fails is parked, and a redrive of it runs.
  But if the bus brings an event only after there is a receipt with its number, that is a duplicate, as in `v0.223.0`. It does not see a dismissal either: it runs a dismissed event that its process has not passed, and a retry of a dismissed delivery that still
  waits. It redrives without a claim, so a letter can be dismissed under it. It takes the receipt of a dismissal of another service's event for one of its own, and passes any event with that number by. Dismiss once its last instance has gone. The rows that it leaves are removed by the next leader that knows them.
- **A success that the store takes no record of is known to nobody.** If it cannot be reached at all, or refuses the row of the
  delivery itself, the event runs again, at the same version. Effects and a dispatch with an idempotency key are not repeated.
- `ReplayProcess` is a new pass on purpose, and is not held back. A dispatch into another service's store is checked
  before its transaction, not in it.

**Only a declared version, or an operator's move, meets these:**

- **From no version straight to `@v(2)`, one event can run under both.** The new build begins the deliveries without a trace at 2, also
  one that the older build has under way, or whose dispatch or receipt is not committed yet. Deploy `@v(1)` first.
- **A delivery that a build without versions began keeps no row on the way to `@v(1)`.** If the first build with `@v(1)` also drops the subscription, it passes by what
  the older one was cut off in, as above. Drop a subscription one deploy after `@v(1)`.
- **An instance can begin at another version than its open plan, in two cases.** An event reopens the instance in the very moment in which the look that freezes the plan ends it with `LookDone`: the insert does not see the plan yet. Or `v0.223.0`
  creates the row, beside this release or after a rollback: it writes no version, which means 1. The plan is not run under the wrong look. The operation is held, or the look fails if it freezes the plan again,
  and stays so until an operator migrates the instance. For that the build needs a migration between the two versions. Until then the held operation is open, and
  `LookDone` does not end the instance.
- **A plan that is frozen and never advanced keeps its version open for ever.** `loom workflow versions` counts it, and the instance begins at that version each time that it begins again. That is
  so for a plan that the product gave up, too. Advance it to its end, or migrate the instance, before you drop the version. If the version is gone already, the instance is held at its next event.
- **Of several open plans at different versions, the instance takes the highest version** as it begins again. The operations at the others are held until the instance is migrated, which moves all of them.
- **`v0.223.0` knows no version of a plan.** Beside it, or after a rollback to it, its one look advances every plan, also one that was moved.
- **An event can miss the row of an instance whose loop another build does not have.** A release and a migration look for such an event once. One that an older build without the loop appends *after* that is not noted, and the
  next look is not told that there was an event. The look still comes, within a minute, and reads the state with the event in it. The same goes for an instance that is not held, as without a generation on PostgreSQL: a
  build that lacks the loop reschedules it and notes nothing. `v0.223.0` does that too. End the instances of a build without the loop first.
- **Clocks that differ can hide such an event.** Whether the row has it is told by its time, which is that of the instance that appended it, and the row has the time of the store. If the clock of that instance is behind, an event that came less than the difference after
  the last one noted is taken for noted. If it is ahead, the look after a hold can be told once more of an event that it knew (`Looking.Event` is true). The token does not depend on a clock.
- **On PostgreSQL such an event can also be committed later than its time says**, with clocks that agree and no fork. An event gets its time as its command makes it, before its dispatch waits for the log's lock and commits. Say a build without the loop dispatches to
  the instance and stalls between the two. Meanwhile an approval or an agent request is answered, or a child leaves a note, and the row notes the time of that. A look takes it in, and the instance is held. If the stalled dispatch then commits, its event has an earlier time than the row, and
  is taken for noted. A token from before the commit is refused. **But a migration with a new token, or a release, does not tell the next look of the event** (`Looking.Event` is false). That look comes at once and reads the state with the event in it. `v0.223.0` gives an event its time in the
  same way, and a build without the loop notes nothing there. End the instances of a build without the loop first, or see that the look goes by the state and not by `Looking.Event`. SQLite has one writer at a time, and does not meet this.
- **Of a row that a wait made in `v0.223.0`, a release or a migration goes by the last look.** `Client.Wait`, `AskApproval` and an agent request can begin the row of an instance that has events. This release notes the last of them there, `v0.223.0` noted none. Until the next event is noted, an event that a build
  without the loop appended before the last look counts as known to that look, which has read the state with it. `v0.223.0` does not tell a look of it either.
- **A fork can bring events that are older than what the instance has noted.** `ForkStream` keeps the times of the events that it copies. An instance can have a row and no event yet, as one that `AskApproval` began, and its row has the time of the answer. If the look has
  taken that answer in, the instance is then held, and a build without the loop forks a stream into it, the copied events have earlier times than the row, and are taken for noted. A token from before the fork is refused.
  **But a migration with a new token, or a release, does not tell the next look of them** (`Looking.Event` is false). That look comes at once and reads the state with the events in it. `v0.223.0` keeps the times too, and a build without the loop
  notes nothing there. Fork with a build that has the loop, or see that the look goes by the state and not by `Looking.Event`.
- **`v0.223.0` does not see a move.** Beside it, or after a rollback to it, it reacts to a delivery that was moved. Its receipt does not say which event it is of, so it ends no dead letter, no retry and no
  attempt of this release: each of those runs the reaction to its end, at the version that the delivery was moved to or, as follows, at the one before. What the bus brings after that receipt is a duplicate.
- **A move can be lost for another letter of the delivery, or for its retry**: they still name the version before, and begin at that if the delivery has no effect and its row has gone with a receipt of its number, also one that does not say which event it is of.
- **An event from the bus that names the receiving service itself has no version of its own.** It runs at the version of the effects that it left, or that its letter or retry
  names, else at the current one. If it had only dispatched and the bus brings it again to a newer build, it begins at the current version. `RedriveDeadLetterAs` refuses to move it.
  A dead letter of it also counts as a trace of the log's event with the same number, if the process has yet to pass that one: a new leader then begins that event at the version that the letter names, and not at the current one.
  `loom workflow versions` counts the two as one delivery.
- **A delivery whose dead letter records a version, but that has no row, no receipt and no effect, can be handled at version 1**, whatever the letter says: by a build without declared versions, and by any build if the bus brings the event again. A redrive of the letter goes by its version, and so does a new leader of a process with versions. `v0.223.0` knows no versions.
- **An event to which only another version than the current one reacts can be lost behind a retry of another event.** The bus and the log then pass it by for any retry whose key has its number, whatever the record of the retry says, also if the process has neither `@retry` nor effects.
  If the retry is of another event with that number, or its record was changed by hand, it runs that, and the reaction to the event that was passed by does not run. Nobody is told. `v0.223.0` has no versions, and carries no reaction of an older one.
- **A retry that is canceled while it runs can leave its delivery to another version.** The cancellation takes the version of another
  service's event along. If that retry had only dispatched, and the bus then brings the event again, it begins at the current version.
- **A build that no longer subscribes to an event of the service's own log can pass by a delivery that the leader before it began late.** A new leader reads the open deliveries once, as it takes the lease. Say the leader before it was only thought dead, wakes after
  that, and writes the row of a delivery before the new leader's checkpoint has passed the event. If no version of the process in the new build reacts to the event, or the build has it as another service's, the new leader passes it without a look at the row. If the older leader finishes the reaction, or parks it or arms
  a retry, nothing is lost. **If it dies in the middle of it, nobody is told**: there is no dead letter, and the next takeover, or the sweep once a minute, removes the row as one that is finished. A call that it made with `loom.Once` and that is still open is counted by
  `loom workflow versions`. `v0.223.0` passes by every such event. End the older instances before you deploy a build that drops a subscription.
- **A build without versions can pass by a delivery that an older build began late.** It looks for open rows of other services' events as it starts
  and as it takes over, and with each event only while it knows of one. If an instance that declares versions writes such a row after that and dies, and the new build does
  not react to the event, the bus's next delivery of it is passed by, as `v0.223.0` does with every such event. End the older instances first.
- **A client without versions can take away the version of another build's delivery.** Its sweep removes an open row at version 1 of another service's event
  once no letter, retry or live attempt names it. If a build with versions dispatched for that event and its process died, the attempt counts for a minute.
  If the bus brings the event again only after such a sweep, it begins at the current version, and has dispatched under both. A delivery with an effect goes on at
  the version of that. End the instances without versions before you deploy a build that declares `@v(2)`.
- **A move can miss the dispatch of a leader that began late.** A leader without versions is taken for dead just before it begins its attempt at an event of the
  log, and wakes most of a minute later or after that. The attempt is new, so its first dispatch goes without a record for up to 15 seconds. The leader that
  replaced it leaves no marker if it declares a version and has led for more than a minute, and one without versions leaves a marker that may lapse in those
  15 seconds. If it parks the event, and an operator moves the letter to another version within them, the move is allowed, and the event has
  acted under both versions. From then on the first attempt gets `loom.ErrDeliveryLost`. Before you move an event that was parked soon after a takeover, be sure that
  the instance that led before has ended.
- **A call that an operator resolves as not made can still be made.** A caller that stalled between its claim and the call goes on when it wakes, and a
  move may have been allowed by then. Resolve a call only once you know that its process has ended.
- **An attempt that stalls while its delivery is moved away and back does not learn of it.** An attempt asks for its version, and not how often the
  delivery was moved. Say one at version 1 stalls before it has made any call. An operator moves the delivery to 2, whose reaction dispatches and then fails, and moves it back
  to 1, whose redrive fails too. If the first attempt then wakes, the delivery is at 1 again: its calls, its dispatches and its commands go
  through, without `ErrDeliveryLost`, beside what version 2 did. The same goes for an attempt without versions, which counts as version 1. Before you move a delivery back, be sure that no
  attempt from before the first move is left: restart the instances that had it.
- **The new version does not know an effect that is done under a name that only the old one uses**, and would make that call again.
  A move after an attempt that has *ended* made a call is allowed. The record says which effects are done.
- **A move waits for every dispatch of a reaction that is open in the store**, of all its services, and holds up new ones and new claims of effects meanwhile,
  for up to `Config.LogLockWait` (15 seconds). It is refused if one takes longer.
- A letter that is *held*, since the build has no reaction of its version, has the marker only if the delivery had no row before that
  takeover. If it had one, a build with versions had begun it, and from then on every dispatch is on record. One that a leader without
  versions made just before that is on record 15 seconds later, if its attempt goes on.

## T04: which part comes first

The backlog made W09 wait for T04. Rigger's spec puts T04 after W09. Both are right
about a part of it:

- **T04a, before W09: isolated replay.** Capture an instance as a fixture and load it
  into an empty store: events, loop row, waits, approvals, agent requests, inbox,
  resources, plans, runs, history, repairs, effects and stored commands. Run a build on
  it with every live call refused and counted: `Once`, `OnceReconciled`, Mesh offers,
  resource drivers, bus and hooks. Record commands, deadlines, effects and repair IDs in
  one comparable form. W09 cannot show that an upgrade is compatible without this.
- **T04b, after W09: comparing policy revisions.** Replay a finished operation with
  revision 2 against its history, and list each child whose next command differs. It
  needs what W09 adds: registered policy migrations and `Supports`.

[ADR 0018](0018-a-run-is-forked-and-re-run-from-a-step.md) is not enough for T04a. A
fork copies events and settled effects, but none of the loop's own rows, and a step past
the fork point calls the outside world. Loom cannot intercept a callback that opens its
own connection. The harness has to run it with fakes.

## Work items

These replace O09 once this ADR is accepted. Every test runs as `postgres` and
`sqlite`, except those marked otherwise, on the simulated clock.

| Item | Needs | Work | Tests |
| --- | --- | --- | --- |
| **V01** (T04a) | — | Fixture capture and load, refusal of live calls, the comparable record. Commit fixtures made by the release **before** this work. | `TestReplayFixtureRoundTrip`, `TestReplayRefusesLiveCalls` |
| **V02** | V01 | `@v`, `look`, `react`, `migrate` and `@in` in SDL, generated names, `loom compat`. | `TestWorkflowVersionSchema`, `TestWorkflowVersionStubsNameTheirVersion`, `TestCompatReportsADroppedWorkflowVersion` (no store) |
| **V03** | V02 | Columns, tables, pins on loops and plans, the floor row. | `TestWorkflowVersionMigration`, `TestWorkflowVersionLegacyInstanceIsVersionOne`, `TestWorkflowVersionFloorRefusesAnOlderLoom`, `TestWorkflowVersionUndeclaredAddsNoStatements` |
| **V04** | V03 | Choice of handler, holds, release, inspection, supervision. | `TestAnIncompatibleWorkflowIsHeld`, `TestWorkflowVersionHoldIsReleasedByAFittingBuild`, `TestWorkflowVersionHoldKeepsInput`, `TestWorkflowVersionRemovedLoopIsHeld`, `TestWorkflowVersionParentAndChild`, `TestWorkflowVersionKeepsHeldResources`, `TestWorkflowVersionElectionIsUnchanged` (PostgreSQL), `TestAnOldBuildCannotLeaveAHold` (PostgreSQL) |
| **V05** | V03 | Versions of deliveries, through retry, crash, dead letter and redrive. | `TestWorkflowVersionDeliveryKeepsItsVersion`, `TestWorkflowVersionEffectInDoubtIsNotRepeated`, `TestWorkflowVersionLegacyDelivery`, `TestADismissedDeliveryStaysFinished`, `TestAForkKeepsTheVersionOfItsEffects`, `TestWorkflowVersionsCountsOldLetters` |
| **V06** | V04 | `Supports`, `UnsupportedChild`, holds in history and view. | `TestWorkflowVersionOperationResumesOnACompatibleBuild` (Rigger 1), `TestWorkflowVersionUnsupportedChildHoldsTheOperation` (Rigger 2), `TestWorkflowVersionPersonAnswersAfterDeploys` (72h step, 7-day plan) |
| **V07** | V06 | Policy migrations, their records, return to the frozen revision. | `TestWorkflowVersionPolicyMigrationIsRecorded` (Rigger 3), `TestWorkflowVersionPolicyMigrationRacesALook`, `TestWorkflowVersionOperationRollback` (Rigger 4), `TestWorkflowVersionRollbackAfterPolicyMigration` (Rigger 4, migrated), `TestAPolicyMigrationWritesTheFloor` |
| **V08** | V04, V05, V07 | `MigrateWorkflow`, redrive as another version, audit, CLI. | `TestWorkflowVersionMigrationIsAudited`, `TestWorkflowVersionMigrationNamesWhatIsOpen`, `TestWorkflowVersionMigrationLosesItsLease` |
| **V09** | V05, V07, V08 | Acceptance on the fixtures, guide, cost benchmarks. | `TestWorkflowVersionUpgrade`, `TestWorkflowVersionRollback`, `BenchmarkWorkflowVersionUndeclared` |
| **V10** (T04b) | V07 | Comparing policy revisions on a finished operation. | `TestReplayComparesPolicyRevisions`, `TestReplayComparisonDispatchesNothing` |

What the main tests must show:

- **`TestWorkflowVersionUpgrade`** is the old fixture on the new build. V01's fixture has
  null versions, an open wait, an approval, a timer, a supervised child, an effect in
  doubt, an open plan and a repair. It is resumed on the old handler and on the new
  build. Commands, deadlines, effects with their keys, and repair IDs (operation, input
  digest and replacement) are equal, and the count of live calls is zero.
- **`TestWorkflowVersionRollback`** does the same from the new build back to the old
  handler, with one instance that began at version 2 and is held.
- **Rigger 1:** 20 children with dependencies, 5 finished, 1 running, 1 paused. Order,
  deadlines and attempt numbers equal those of a control run that never left build A.
  Each attempt has one start command and one run, also if the process dies between them.
- **Rigger 2:** build C lacks one kind. The first look holds, `RebuildOperationView`
  has the child and the reason, and no child has changed. The running child finishes
  during the hold. Build B then continues.
- **Rigger 3:** the record has actor, reason and both revisions. The bytes of the plan
  are the same before and after. A request without an actor or reason is refused.
- **Rigger 4:** A, then B, then A, against a control that ran only A with the same
  finishes: the same next commands, and one finish for the child that was running. With
  a migration applied: held, then once rolled forward and once returned to revision 1.
- **`TestReplayComparesPolicyRevisions`:** the report lists exactly the children whose
  command differs, with both commands, and nothing is dispatched.

## Consequences

- An upgrade that forgets old work stops it visibly, where it now changes it silently.
- A team keeps old handlers for as long as its longest work. For Rigger, a week and more.
- A rollback can hold work that began at the newer version. Two deploys avoid it.
- Forgetting to raise a version is still possible. Only fixtures find it.
- `Supports` is as good as the product's answer. A build that wrongly says yes runs the
  step.
- A hold uses up a plan's time. It needs somebody to act before the date it shows.

## For the maintainer to decide

1. Accept design A, and V01 as the first item.
2. A service that states no release is not protected from a rollback to an older Loom.
   This ADR documents that. The alternative is to refuse `@v` without a release.
3. Rigger must run its modules in a process reaction, not in a command handler.
