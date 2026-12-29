---
title: "ADR 0022 — a workflow's version is pinned, and its handlers are kept"
status: accepted
date: 2026-12-26
summary: "Accepted by the maintainer on 2026-12-26. A loop instance, a process delivery and a frozen plan keep the version they began with. One build carries the handlers of every version still in use, so election does not change. Work that no handler fits is held with an owner and a next action. A change of version or policy revision is a registered migration that somebody runs, with a record. Loom learns that a plan's child is unsupported from the product, before it advances the plan."
---

# ADR 0022 — a workflow's version is pinned, and its handlers are kept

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
| `loom_delivery_versions` (new) | The version of an unfinished delivery, by process and event. Written before the reaction, and deleted with the checkpoint, receipt, retry, redrive or dismissal that finishes it. Only for processes that declare `@v`. Version 0 is the mark of a [dismissal](#corrections-found-in-review) that came before the checkpoint. |
| `loom_effects.definition_version` | The version of the delivery that the effect is of, if the process declares `@v`. A fork copies it with the effect. |
| `loom_operation_plans.definition_version` | The look's version when it froze the plan, in the same insert. **The row is never updated.** It is a column because an exact replay compares the bytes of `plan`. |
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
Those that no handler fits go to dead letters, even if the new version no longer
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
finishes, but a dead letter of it can be left: the bus delivered the event again, or the checkpoint
was not written. A redrive then found no version, took the delivery for one from before versions, and
ran version 1. Now a letter has the version in its envelope (`delivery_version`), which an older
Loom ignores. The version of a delivery is that of its row, else of its effects, else what the letter or
the retry says, else 1. The effects come before the letter, because a redrive as another version moves
them, and not the other letters. For the same reason a build that holds a delivery writes no letter
if the row is gone: another instance has finished it.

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
owner. The redrive ladder leaves classified letters alone. An operator redrives it on
a build that has the version, or redrives it as another version, which is a migration
with a record.

**`Client.MigrateWorkflow`** and `loom workflow migrate` move one instance:

1. The caller gives the target version, a reason and the token of the inspection they
   reviewed. A changed row is refused.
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
  turn. The new columns travel in statements that run already, as nulls, and a look
  compares one integer.
- **Seven queries** for held rows in the 30 seconds after an instance takes over: one at once, and one every
  5 seconds. Then none until it takes over again. Each reads an empty partial index. It is **one query**
  on SQLite, and on PostgreSQL without a generation, where no build takes over from another.
  `TestWorkflowVersionHoldIsReleasedByAFittingBuild` counts them over an hour.
- An instance's beat is one statement, as before. It now also reads how old its own last beat was.
- **One migration**: nullable columns, which on PostgreSQL rewrite nothing but take a
  short exclusive lock, and three empty tables.
- No generated code changes and no new setting. Only instances of a removed loop
  behave differently: they are held.

A service that declares `@v` on a process pays one insert and one delete for each
delivery. One that declares any version checks for held rows once a minute, besides those after a takeover.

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
