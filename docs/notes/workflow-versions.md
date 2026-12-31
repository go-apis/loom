# Upgrade, roll back and retire a workflow version

This is the guide for whoever deploys a service with a `@loop` aggregate or a process whose rules
change while work is open. The design is
[ADR 0022](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md).

**This is not ready for production yet.** Do not declare a version in a service before the
[known limits](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits) are closed.

- **Work keeps the version that it began with.** An instance keeps it until it ends, a delivery through its
  retries, and an operation plan with the look that froze it.
- **One build carries the code of every version still in use.** Nothing runs beside it, and the newest
  generation still does all the work.
- **Work that no code fits is held, not changed.** You resolve it with a deploy or a migration.

Raise the version when open work must go on under the old rules. Keep it when the change is
right for open work as well. **Loom cannot see that a function's body changed**: to keep the version is to
claim that the change is compatible. [Test that claim](#before-you-deploy).

## Roll out a version in two deploys

| Deploy | The build | New work begins at | If you roll back from it |
| --- | --- | --- | --- |
| 1 | carries 1 and 2 | 1 | Nothing is held: nothing began at 2. See [the first version](#the-first-version-of-a-service). |
| 2 | carries 2 and 1 | 2 | To deploy 1: nothing is held, since it carries 2. |
| 3, [later](#drop-a-version) | carries 2 | 2 | To deploy 2: nothing is held. |

**Deploy 1** says that the current version is still 1:

```
aggregate Item @loop @v(1) {
  look @v(2)
  ...
}

process notify @v(1) {
  on Paid -> RecordNotified
  effect charge
  react @v(2) {
    on Paid -> RecordNotified
    effect capture
  }
}
```

**Deploy 2** swaps the numbers, and the two reactions:

```
aggregate Item @loop @v(2) {
  look @v(1)
  migrate @from(1) @to(2)     // optional: see Migrate
  migrate @from(2) @to(1)
  ...
}

process notify @v(2) {
  on Paid -> RecordNotified
  effect capture
  react @v(1) {
    on Paid -> RecordNotified
    effect charge
  }
}
```

For each deploy:

1. Run `loom compat --old PATH --new PATH`. It reports a version that is gone, a changed declaration that a
   carried version uses, and a first `@v` above 1 ([rules](schema-compatibility.md)).
2. Run `Client.Migrate` before the new build starts. It only adds columns and tables.
3. On PostgreSQL give the deploy a higher generation than the last, **a rollback too**
   (`LOOM_GENERATION`, [Cloud Run](../cloud-run.md)). On SQLite stop the old process, then start the new one on the same file.
4. Wait until all instances of the previous build have gone before you make deploy 2. Until then one
   can still begin work at its own current version.
5. Check that nothing is [held](#find-and-resolve-what-is-held).

With one deploy instead of two, the upgrade works as well. But a rollback then holds everything that
began at 2 meanwhile.

### The first version of a service

A service without `@v` is at version 1. Its open work has no recorded version, and counts as 1. So the first
build with `@v` must carry 1. Never begin at `@v(2)` directly: a delivery that was cut off without leaving
an effect, a retry or a dead letter would run at 2. Deploy 1 above does it right.

**State a release** (`Config.Release` or `LOOM_RELEASE`: a number of the code, the same each time that build is
deployed). The first build that declares a version records its release in the store. From then on
an older build that states one refuses to start, with a `FloorError`. That matters, since a Loom
from before versions runs all work with its one handler. It also means that **you cannot roll back past
deploy 1**, only to it. A build that states no release is not refused, and not protected: finish or migrate
all work at 2 before you go back that far.

### Without a generation on PostgreSQL

Old and new instances then share the work, and one may hold a row that the other could run, for up to a
minute. After a rollback, restart a build that declares no versions once the other build is gone: it looks for
what it can release only when it starts. Set a generation to avoid both. SQLite needs none.

## Drop a version

Count the open work of the whole service, in every namespace:

```console
$ loom workflow versions --service workflow --sqlite workflow.db
service="workflow" open=5 held=1
loop name="Item" version=1 open=3 held=0
loop name="Item" version=2 open=1 held=1
operation name="Item" version=1 open=1
```

You may remove the code of a version when **all three** hold:

- it is not the current one, and no instance of a build where it was is still running;
- no line of that name has it: neither `loop`, nor `operation`, nor `delivery`. An `operation` line also counts a plan that was
  frozen and never advanced, also after `LookDone`: advance it to its end, or [migrate](#migrate) the instance;
- you will not roll back to a build at which work would begin at it again.

A `delivery` line counts dead letters and waiting retries too, also those from before the process declared `@v`: they have no
recorded version, and are at 1. Redrive or dismiss the letters first, on a build that still carries the version, and wait for the retries.
It also counts a call that a crash cut off, until the log or the bus hands its event to the process again. If a line
stays although that name has no dead letter and no retry (`loom workflow retries`), the bus may have given up on
the event. Then nothing needs the version, and if the event does come, it is held as a dead letter.

A fork of an old instance begins work at the old version again. A plan that may stay open for 7 days keeps its
version for at least 7 days after the last one began. Migrating the last instances is quicker.

If you drop one too early, nothing is lost: the work is held, and the build that carries it releases it.

**End the older instances before you deploy a build that no longer subscribes to an event.** A delivery that one of them begins just after
the new build took over, and dies in, is held by nobody
([known limits](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits)).

## Find and resolve what is held

`loom workflow versions` counts held instances. `loom workflow status` and `inspect` name them.

| What | How it shows | Who ends the hold |
| --- | --- | --- |
| [An instance](workflow-recovery.md#an-instance-that-no-handler-fits), its version or its loop is not in the build | `next_action=resolve_version`, owner `operators`, a review date | Loom, within 30 seconds after a build that carries the version becomes the newest, or you, by [migrating](#migrate) it |
| [An operation](workflow-recovery.md#an-operation-with-a-child-that-the-build-cannot-run) with a child that the build cannot run | `hold=unsupported_child` and the child, owner of the operation | Loom, at the next look of a build that supports it, or you, by migrating the policy |
| [An operation](workflow-recovery.md#migrating-the-policy-of-an-operation) under a policy revision that the build does not list | `hold=policy_revision` | The same, or you, by going back to the frozen revision |
| [An operation](workflow-recovery.md#migrating-an-instance-to-another-version) whose plan is at another version than its instance ([when](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits)) | `hold=no_workflow_handler` on the operation, and not on the instance | You, by [migrating](#migrate) the instance |
| [A delivery](workflow-recovery.md#a-delivery-that-no-handler-fits), its version is not in the build or does not subscribe to the event there | a dead letter with the code `no_workflow_handler` | **You**: redrive it on a build that carries the version and subscribes. Nothing does that by itself. |

Three rules for deliveries were corrected in review, since an outside call could be repeated under the name that
another version has for it ([ADR 0022](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#corrections-found-in-review)):

- **A dismissed delivery stays finished.** If its process was gone and never passed the event, a later build that
  has the process again does not run it. Loom keeps a mark until the process has passed the event.
  `loom workflow versions` does not count it.
- **A finished delivery stays finished, and a moved one stays moved.** Of several attempts at one delivery, by the log, the
  bus, a retry or a redrive, only those at its present version make calls or dispatch. The others get
  [`loom.ErrDeliveryLost`](workflow-recovery.md#a-delivery-that-no-handler-fits).
- **A fork keeps the version of its effects.** `ForkStream` copies the settled effects of the source with their
  version, and the reaction to the copied event runs at that version, so it finds them. An effect from before
  versions counts as version 1. If the build carries no reaction of the version, the copy is held as a dead
  letter, as in the table. So **to try a new version on a fork, fork before the event** whose reaction made the call.

Meanwhile events, messages, answers and finishes are recorded, and held resources stay up. **Deadlines
run on.** Act before the date that the hold shows. `EndWait` and `RestartChild` do not end a hold.

## Migrate

A migration moves one piece of work to other rules. It needs a function that the build registers, an actor and a reason, and
it leaves a record. It is the exception: carrying the old code needs no decision for each instance.

| Move | With | Record |
| --- | --- | --- |
| [An instance to another version](workflow-recovery.md#migrating-an-instance-to-another-version) | `workflow migrate`, or `Client.MigrateWorkflow`. Begin with `--dry-run`. | `Client.WorkflowRecords` |
| [A dead letter to another version](workflow-recovery.md#a-delivery-that-no-handler-fits) | `workflow redrive`, or `Client.RedriveDeadLetterAs`. Refused while an effect is in doubt, or another attempt that made a call or a dispatch has not ended. | `Client.WorkflowRecords` |
| [An operation's policy to another revision](workflow-recovery.md#migrating-the-policy-of-an-operation) | `Client.MigrateOperation`. Begin with `DryRun`. | `Client.OperationMigrations` |

The two commands need your code, so they are in your own operator binary (`cli/workflow`), not in `loom`.

## Roll back

1. **Migrate down first, on the newer build**, if the older one does not carry a version or a policy revision that
   is in use. Only the newer build has the functions. Skip this after the two deploys above: the build you go back to
   carries both.
2. Deploy the older build with a **new, higher generation**. On SQLite stop the newer process and start the older binary on
   the same file. **Do not restore a backup**: that loses work, and the effects in it would be made again.
3. Look at `loom workflow versions` and at the dead letters. What began at a version that this build lacks is held, and
   everything else goes on as if the newer build had never been there.
   What this build can run is released within 30 seconds after it took over, also what the newer build held
   while it was being replaced. It needs no restart. A batch of slow looks can add a minute.
4. To go forward again, deploy the newer build. It releases the instances itself. Redrive the dead letters.

A policy that was migrated is an exception to "migrate down first": the older build can go back to the frozen
revision itself, once no attempt that began under the other one can still finish. **That does not hold for a Loom from before
policy migrations.** It would run on under the frozen policy, so the first migration leaves a release floor that refuses it, also in a
service without `@v`. Go back to the frozen revision on the newer build, then
[lift the floor](workflow-recovery.md#migrating-the-policy-of-an-operation).

## Before you deploy

Run the new build on what a real run left behind, with no live call, and compare. **This replay is a trial**: it may change, and
[some things do not hold yet](instance-replay.md#what-does-not-hold-yet). Use a store of its own for it, never one that holds real data.

```go
was, err := loomtest.ReplayFixture(ctx, oldConfig, fixture, 10*time.Minute)
is, err := loomtest.ReplayFixture(ctx, newConfig, fixture, 10*time.Minute) // on another empty store
found, err := was.Compare(is) // commands, deadlines, effects with their keys, repairs
```

An empty `found` says that open work went on in the replay as before. What a replay leaves undone is missing from both records, so it does not show. Set `fixture.At` shortly before a deadline to see what
happens there. [Replay a captured instance](instance-replay.md) says how to take a fixture, and that it can
hold customer data.

Loom is tested in this way with an instance that v0.223.0 left, from before versions:
[`TestWorkflowVersionUpgrade` and `TestWorkflowVersionRollback`](../../internal/e2e/workflow_version_fixture_test.go).
The [measurements](../measurements/workflow-versions/README.md) have those runs, and what versions cost a
service that declares none.
