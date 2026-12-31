# Held resources: guide and operator runbook

A `@loop` aggregate can hold long-running things outside the process: a
container, an OS process, a rented VM. The loop says what it wants. Loom
commits that intent with the look's commands, then starts, watches and stops
the instance through a **driver**.

The design is [ADR 0021](../adr/0021-a-loop-holds-its-resources.md) and its
[spec](../../specs/loom-held-resources.md). It is accepted for implementation.
The [release gate](#what-is-not-proven-yet) is still open, and no Mesh adoption
is claimed.

- [Declare and hold](#declare-and-hold)
- [Turn it on](#turn-it-on)
- [What a driver must guarantee](#what-a-driver-must-guarantee)
- [States and recovery](#states-and-recovery)
- [Limits](#limits)
- [Operator runbook](#operator-runbook)
- [Test a service that holds resources](#test-a-service-that-holds-resources)
- [Tests and measurements](#tests-and-measurements)
- [What is not proven yet](#what-is-not-proven-yet)
- [Not in this version](#not-in-this-version)

## Declare and hold

```
aggregate Lease @loop {
  state { status: string }
  resource pod    { driver: "podman", start_timeout: 2m, stop_timeout: 30s }
  resource egress { driver: "process" }
}
```

| Key | Meaning | Default |
| --- | --- | --- |
| `driver` | A key of `Config.ResourceDrivers`. Required | none |
| `start_timeout` | The time all tries of one start share | `5m` |
| `stop_timeout` | The time of one stop. After three of them the loop is told `stop_failed` | `1m` |

Names match `[a-z][a-z0-9_]*` and have at most 128 characters, because the name
is part of each instance's outside name. The parser, the generator and `loom.New`
all refuse a longer one. They also refuse a driver key, or the name of a service
with resources, that is not UTF-8 or contains a NUL: an instance's labels could
not hold it. The parser also refuses, with file and line, a resource outside a `@loop` aggregate, a repeated name, a clash with an agent, a
missing driver, an unknown or repeated key and a timeout that is not positive.
`loom generate` writes `AggregateDef.Resources` (`loom.ResourceDef`) and a
constant for each name, such as `LeaseResourcePod`. Events and upcasts do not
change.

A look says what it wants with three calls:

| Call | Effect |
| --- | --- |
| `loom.Hold(ctx, name, spec)` | Opens the first attempt, or the next one once every earlier one is released. Does nothing for an attempt that is not released, also if that one exited |
| `loom.Restart(ctx, name, spec)` | Releases the current attempt and queues the next. Refused while an earlier start or cleanup is unresolved |
| `loom.Release(ctx, name)` | Stops it, or cancels it if it never started |

`loom.LookDone(ctx)` releases everything, the last opened first, and ends the
loop with the last confirmed release. It cannot be combined with a `Hold` or
`Restart`. Until then the loop is not looked at and its parent is not told.

[A complete look](#a-complete-look) puts them together.

`Looking.Resources` has the current attempts (`ResourceRecord`), a queued
successor included. `Looking.ResourceNotes` has what happened since the last
**successful** look: `started`, `start_failed`, `unknown`, `recovered`,
`exited`, `gone`, `released` or `stop_failed`. A failed look sees its notes
again, and neither its intents nor its commands take effect.

A record has two identities. `Outside` is the name Loom gave the attempt. `Ref`
is the `ResourceHandle.Ref` that the driver gave its instance, such as a container
ID, and is what to address the backend by. `Ref` is nil until an instance is on
record. From then on it is the same in every look, also after a restart of the
runner. An attempt that replaces another gets its own. Compare it as JSON, not
byte by byte: PostgreSQL does not keep its spacing or field order. Only the look
gets it: `Client.Resources`, `list` and `GET /resources` do not show it, and the
JSON of a record leaves it out. Printing a record with `%+v` does show it, so do
not log one that way if the driver's references are sensitive.

A spec is a JSON object of at most 64 KiB in the driver's own closed schema.
Name a trusted template in it. A secret is only ever a reference
(`loom.ResourceSecretRef`) whose alias is in `Config.ResourceSecretRefs`. Loom
refuses unknown fields and its own secret and PII markers, but cannot recognize
every secret in free text.

Test a look without a store or driver with `loomtest.LoopScenario`, and the
runtime with `loomtest.FakeDriver`. [Test it](#test-a-service-that-holds-resources) has the setup.

### A complete look

`Lease`, `MarkLeaseRunning`, `MarkLeaseUnproven`, `CloseLease` and
`LeaseResourcePod` are what `loom generate` writes, without the `loomgen.` prefix. `TestHeldLeaseLook` in
[`held_lease_test.go`](../../loomtest/held_lease_test.go) runs exactly this code
for each case, and fails if the two differ.

```go
var job = podman.Spec{Template: "job"}

// unprovenLimit is how long an attempt may stay without proof that it ever
// ran. It must exceed the start_timeout of the schema, here 2m.
const unprovenLimit = 5 * time.Minute

type Look struct {
	// Repeatable says that the job may run twice, even if the first run did
	// part of its work or all of it. Leave it false if you are not sure.
	Repeatable bool
}

// LookLease runs one job in a pod, and closes the lease when it has ended.
func (l *Look) LookLease(ctx context.Context) ([]loom.Command, error) {
	told := loom.LookingAt(ctx)
	state, _, err := loom.Load(ctx, told.Aggregate, told.Namespace, told.ID)
	if err != nil {
		return nil, err
	}
	lease, this := state.(*Lease), loom.CommandBase{Namespace: told.Namespace, AggregateID: told.ID}

	// 1. Nothing is wanted any more: release the pod and end the loop.
	if lease.Closed {
		loom.LookDone(ctx)
		return nil, nil
	}

	// 2. The attempt has ended. Decide, because Hold never starts it again.
	pod, _ := told.Resource(LeaseResourcePod)
	unproven := pod.StartedAt == nil && lease.Unproven == pod.Attempt // see 3
	switch pod.Status {
	case loom.ResourceExited, loom.ResourceGone, loom.ResourceStartFailed, loom.ResourceReleased:
		if pod.Status == loom.ResourceReleased && !unproven {
			break // an operator took it away: 4 asks for it again
		}
		if l.mayRunAgain(pod) {
			return nil, loom.Restart(ctx, LeaseResourcePod, job)
		}
		return []loom.Command{&CloseLease{CommandBase: this}}, nil // the next look is at 1
	}

	// 3. There is an instance, and no proof that it ever ran: it may have been
	// created and never started. Give it up after a time, and decide at 2 once
	// Loom confirms that it is gone. One that has run has a StartedAt, and is
	// waited for.
	if pod.Status == loom.ResourceUnknown && pod.Error == loom.ResourceDriverError && pod.StartedAt == nil {
		if !unproven {
			return []loom.Command{&MarkLeaseUnproven{CommandBase: this, Attempt: pod.Attempt, At: told.At}}, nil
		}
		if told.At.Sub(lease.UnprovenAt) >= unprovenLimit {
			return nil, loom.Release(ctx, LeaseResourcePod)
		}
	}

	// 4. Say on every look that it is wanted. Only the first one opens it.
	if err := loom.Hold(ctx, LeaseResourcePod, job); err != nil {
		return nil, err
	}

	// 5. Wait. Loom looks again when the pod's state changes.
	if pod.Status != loom.ResourceRunning {
		return nil, nil
	}

	// 6. It runs. Act on that once for each attempt.
	if lease.Running != pod.Attempt {
		return []loom.Command{&MarkLeaseRunning{CommandBase: this, Attempt: pod.Attempt}}, nil
	}
	return nil, nil
}

// mayRunAgain is this job's own rule: three attempts, and none after one that
// may have done its work.
func (l *Look) mayRunAgain(pod loom.ResourceRecord) bool {
	if pod.Attempt >= 3 {
		return false
	}
	switch pod.Status {
	case loom.ResourceStartFailed:
		return true // proved never to have run
	case loom.ResourceExited:
		return pod.Last != nil && pod.Last.ExitCode != nil && *pod.Last.ExitCode != 0
	case loom.ResourceReleased:
		return l.Repeatable // given up at 3, and it may have run after all
	}
	return false // gone: how it ended is not known
}
```

Why in this order:

- **The end comes first.** `LookDone` cannot be combined with a `Hold` in one
  look. The lease records that it is closed, so an event that wakes the loop
  later does not hold the pod again.
- **An ended attempt is decided on before the `Hold`.** `Hold` does nothing for
  an attempt that exited, is gone or failed to start, so the loop would wait for
  ever. `Restart` only if the work may run again: `start_failed` proves that
  nothing ran, a nonzero exit code is the job's own word, and `gone` says nothing
  of how it ended.
- **If the job leaves a result, read it in this look, before you decide.** Loom can
  report `exited` or `gone` before whatever else collects the job's output has seen
  the last of it. A look that takes "no result yet" for "no result" runs a finished
  job again. So read the output where the job wrote it, not a copy that is
  brought up to date now and then.
- **An attempt without proof that it ran is given up after a time.** See
  [below](#created-and-never-started).
- **Then `Hold`, on every look.** It opens the first attempt and changes nothing
  after that.
- **Then wait until it runs.** `requested`, `starting`, `unknown` and `stopping`
  are not ends. Loom works on them, and a change brings a note and a look. An
  `unknown` that needs a person is the [runbook's](#manual-resolution).

`Restart` is refused, and the look fails, while an attempt of that name is
unresolved: `starting`, `unknown`, `stopping`, or with a successor queued. It
could otherwise run twice. After a `Restart` there are two attempts, the old one
`stopping` and the next one `requested`. `Looking.Resource` returns the oldest
attempt not released, so the look sees the old one until that is confirmed gone.
Only when none is left does it return the last released one. `Looking.Resources`
has them all.

While an operator bars the resource, `Hold` and `Restart` fail the look
([parked release](#parked-release)).

#### Created and never started

A controller that is killed between a container's create and its start leaves a
container that nobody starts. `providers/podman` reports it as an error, never as
an end, because a start that was already sent may still arrive. So the attempt
stays `unknown`, for ever if nobody releases it. Step 3 does:

1. The first look that sees it puts the time on record (`MarkLeaseUnproven`).
2. After `unprovenLimit` the look calls `Release`. Loom removes that container by
   its ID, so a start that arrives later has no target.
3. Once the attempt is `released`, step 2 restarts the job if it may run again, or
   closes the lease. If the backend does not confirm the removal, the look goes on
   waiting, and starts nothing.

**How the look knows.** All three must hold:

| Field | Value | Otherwise |
| --- | --- | --- |
| `Status` | `unknown` | |
| `StartedAt` | nil: it was never confirmed to run | The attempt **ran** and cannot be reached now. It may still run, so the look waits, however long it takes |
| `Error` | `driver_error`: the driver answered with an error | With `start_unresolved` no instance is found. A release could not be confirmed either: that is for Loom, and then for an [operator](#manual-resolution) |

**What it cannot know.** The record does not say that the container never ran.
It is the same for a container that was started, if the controller died before it
recorded that and no probe has succeeded since, or if the store was restored from
a backup. A start can also arrive just before the removal. Releasing it is safe in
each case, because it ends whatever is there. Running the job again is not. So
the look treats a given-up attempt as one that **may have run**: it restarts only a
job that may run twice (`Repeatable`), and otherwise ends.

**The limit must exceed `start_timeout`.** Until that is over, the start may still
be under way, and a new controller may still be waiting for the [dead one's
claim](#stale-claim). A shorter limit would take back starts that are only slow.
Loom looks at least every `LoopEvery` (a minute), so the limit is kept to about
that.

## Turn it on

Nothing here runs unless it is configured. A service that never had resources
needs none of it. One whose schema no longer declares any may still hold some
([Change the schema, a driver or the build](#change-the-schema-a-driver-or-the-build)).
Before a service holds its first resource, read [the first rollout](#the-first-rollout).

**What it costs a service without resources:** a client whose schema declares none
asks the store at `Start` whether it was ever bound, and then once a minute, in case
a newer build binds it. That is one `SELECT` of one row by its primary key, in a table
with one row for each service, or one look into the catalog if `Migrate` has not made the
tables yet. It uses a pooled connection for that moment and no goroutine of its own.
A query that fails is asked again a minute later, and logged at most every ten. Nothing
is asked per look (but once at each `LookDone`) or per tick of any runner, and nothing
is logged. Once a binding is found the question stops, and the client does what one
that knew at `Start` does.

| `loom.Config` field | Meaning | Default |
| --- | --- | --- |
| `ResourcesDisabled` | This client [manages no resources](#a-client-that-manages-none), and needs none of the fields below. `New` refuses it with `ResourceRunner` | off |
| `ResourceDrivers` | Drivers by the name the schema uses. `New` refuses a missing one. It warns of one no resource names, which only serves [what is still held](#change-the-schema-a-driver-or-the-build) | required with resources |
| `ResourceInstallationID` | A UUID that is this installation's alone and never changes. `New` refuses `ResourceRunner` with a driver and without it, also if the schema declares no resource | required with resources, and with `ResourceRunner` and a driver |
| `ResourceRunner` | Lets this client call the drivers. At least one running client needs it ([which replicas](#which-replicas-need-resourcerunner)). Without any, intents are only recorded, and a loop that holds a started resource cannot end | off |
| `ResourceStateDir` | Absolute, persistent directory on this host with the controller's lock, held until [`Client.Close`](shutdown.md) returns `nil` | required with a local driver |
| `ResourceHostID` | This host's name, stable and unique | required with a local driver on PostgreSQL |
| `ResourceSecretRefs` | Aliases that specs may name | none |
| `ResourceFreshness` | How old an observation may be at a look before it is refreshed | `LoopSoon` (1s) |
| `ResourceSweepCleanup` | Lets the sweep stop orphans. Off, it only reports them | off |
| `ResourceOrphanGrace` | How long every sweep must suspect an orphan, and at least two sweeps | `2*LoopEvery` (2m) |
| `ResourceSweepMax` | With more orphans of one driver than this, none of that driver is stopped | 50 |

Call `Client.Migrate`, then bind and trust the store ([First
binding](#first-binding)). `Client.Start` refuses a store that is not bound, or
is bound to another installation or host. A store that is bound and not trusted
starts **quarantined**: loops run, and no resource starts or stops. A client with
`ResourceRunner` also refuses a store that holds attempts of a driver it does not
have.

### The first rollout

**Every client on a Loom without held resources must have stopped before the first
look that holds anything.** Such a client looks at the same loops. If it is the one
that makes a look, and the look says `LookDone`, it deletes the loop's row and tells
the parent that the child is done. It does not know that anything is held, so
nothing is released, and what runs has no loop any more. Neither safeguard helps:

- **The controller lock** in `ResourceStateDir` is taken only by a Loom that knows
  of it, and only with a local driver. An older client neither takes it nor
  checks it, so both run side by side.
- **Generations** make an older build leave the looks to a newer one, but only from
  its next beat, up to five seconds later. A look that it has claimed by then goes
  on. When no newer instance is alive, after a crash or if traffic is
  moved back, the older one looks again. Without generations, as with a local
  driver or on SQLite, every client makes looks.

So do it in two deployments:

1. Deploy the new Loom, with the drivers and a schema that declares the resources,
   but with looks that hold nothing yet. `Client.Migrate`, bind and trust.
2. Check that no client of the older build is left, on any host: no old revision that
   still has a traffic tag, no idle instance, no worker or operator job. Ask the
   platform that runs them. `Client.Status` lists only instances with a generation.
3. Deploy the looks that `Hold`.
4. Check that no attempt is listed with `next="operator_release"`, and that
   `loom.resource.loopless` stays at 0. If one is, an older client was still there:
   stop it, and [release the attempt](#a-held-resource-without-a-loop).

**If you take the first rollout back** to a build on this Loom that has no resources
yet, what was held is not forgotten. The old replicas may just have gone on running:
each finds the binding within a minute. Then one that has the driver and
`ResourceRunner` probes and stops what is held. Without the driver, the one that
leads the processes, or each if none does, logs the error
`resources are held by drivers this client does not register`
([what to do](#change-the-schema-a-driver-or-the-build)). There are two things that
such a replica cannot do without a restart, and both are logged as an error:

- With a **local** driver and `ResourceRunner` it does not have the controller lock,
  which is taken only by `Start`. It calls no driver.
- If its `ResourceInstallationID` or `ResourceHostID` is not the store's, it neither
  works on what is held nor reports it. `Start` would have refused.

Going back to such a Loom is a [rollback](#roll-back-a-build) that needs an empty list.

### Which replicas need `ResourceRunner`

Those that are to call the drivers, and only those. The others record intents and
run looks as usual.

- **On PostgreSQL with remote drivers** set it on any replicas, best on two or more
  so that one can take over. They elect one of themselves to do all the resource
  work, under a lease apart from the process lease. A replica without it never has
  that lease, so it does no harm that it leads the processes or has hooks. If the
  leader stops or loses its session, another takes over within about a poll.
- **Generations count among the runners only.** A newer runner takes the lead from
  an older one. A newer replica *without* `ResourceRunner` does not, and the older
  runner goes on with the resource work, although it leaves timers, batches,
  projections and looks to the newer build. So web and worker may be deployed
  apart, in any order.
- **With SQLite or a local driver** there is one client. Set it there. Every client
  with a local driver takes the controller's lock, also one without
  `ResourceRunner`, and then a second one cannot start.
- **Give every runner every driver.** One that lacks some offers the lead to the
  others now and then ([add a driver key](#add-a-driver-key)), which is meant for
  the length of a rollout.

A runner logs `resource lease acquired` when it takes the lead. `Client.Leading`
and the lease in `Client.Status` are about the processes only.

### A client that manages none

A client that shares the registry but has nothing to do with the resources, such as an
API beside the service's workers, sets `Config.ResourcesDisabled`. `New` then accepts a
schema that declares resources without their drivers and without an installation ID, and
`Start` accepts a store that nobody has bound. Without this field both stay required.

- Commands, queries, processes, projections and looks work as usual.
- `Hold`, `Restart` and `Release` in a look fail with `loom.ErrResourcesDisabled`, and
  nothing is recorded. So do the operator methods that change resources, bind or trust.
  A look that answers with that error has failed and is tried again like any other.
  **The client also makes looks:** if some of them hold, do not `Start` it beside the
  clients that manage the resources, or it takes looks from them and fails these.
- It never starts, probes, stops or sweeps a resource, and does not log what the others
  hold or leave undone. `Looking.Resources`, `Client.Resources` and `HeldResources` still
  read the store.
- `LookDone` ends the loop. If other clients hold something for it, that is recorded as to
  be released, and the loop ends once their runner has confirmed it.

It is not for a service that means to hold resources: some client needs the drivers and
`ResourceRunner`.

### Connections

On PostgreSQL a client keeps these connections of its pool, and works with the rest:

| Kept | When |
| --- | --- |
| One to `LISTEN` | always |
| One for the process lease | while it leads the processes. It can if the service has a process of its own events, or the client has `RedriveLadder`, `OnDeadLetter`, `OnRunnerLag` or `OnEffectInDoubt`, or if an earlier build left an unfinished delivery of such an event |
| One for the resource lease | while it leads the resource work. It can with `ResourceRunner` and no local driver in use |

If a pool has no more than that, everything in the client waits for ever. Each timer
that fires and each process that reacts may hold one too. So `Start` refuses a pool without
room for these, the timers and process steps that are set, and one more, and names the smallest
`MaxConns` that works. With the default settings that is **5** for a runner that can hold both leases, and **4** for one that can hold
one of them ([the count](../cloud-run.md#postgres-connections)). A runner whose service
has no resources yet is counted as if it had. This is the least that works, not a good
size, because all other work then takes turns on one connection. The check knows of one
client: if several share a pool, add up what each needs.

**If no runner is there,** a client without `ResourceRunner` logs
`resource work is due and no client does it` as a warning, one to two minutes
after the work became due, and once until somebody does it or nothing is due. If
the service has processes or hooks, only the leader of the processes warns, and a
new leader warns again. Otherwise each such client does. It does not warn while
the store is quarantined. If no client runs at all nobody can warn, so also alert
if `loom.resource.sweeps` is not counted ([refused sweep](#refused-sweep)).

The operator commands need the service's own client, for its registry and
drivers. Link [`cli/resources`](../../cli/resources/run.go) into a binary of the
service, as [`cli/migrate`](migrations.md#bind-apply-to-the-deployment-build) is:

```go
// newClient builds the client exactly as the service does. Do not call Start.
client, err := newClient(ctx)
if err != nil {
    return err
}
if len(os.Args) > 1 && os.Args[1] == "resources" {
    return resources.Run(ctx, client, os.Args[2:], os.Stdout)
}
```

The command authorizes nobody, and neither do the `Client` methods under it.
Ship them to trusted operators only. The standalone `loom` tool can only list
what a running service answers. The console's Resources tab is read only too.

**On SQLite** a store belongs to one process. Stop the service before running
the operator binary, or call `resources.Run` inside the service. The same holds
for `providers/proc`, whose state directory takes one controller.

A service with a **local** driver holds a lock in `ResourceStateDir` while it runs.
On SQLite the operator binary respects it, if its client has the same
`ResourceStateDir`, installation and service:

- `release`, `resolve`, `reauthorize`, `settle-grant` and `reconcile` with `--bind`,
  `--trust` or `--reset-trust` are refused with `refused_controller_running` while another
  process holds the lock. Nothing is written, and so nothing is audited.
- Such an action holds the lock itself until it is done. A service that is started
  in the middle fails to start, and has to be started again.
- `list` and `reconcile` alone still work, and say that a controller is running:
  `controller=running in another process` in the table, and
  `"controller": "running"` as one more field of the JSON. It is `unknown` if the
  lock could not be read. Another operator's action holds the lock too, and looks
  the same.
- Inside the service that holds the lock everything works.

**Without a `ResourceStateDir` there is no lock to check, and nothing protects the
store.** Nor is there one if no driver of the service is local: it takes no lock
then, even with a `ResourceStateDir`. Make sure yourself that the service is
stopped. On PostgreSQL an operator may work beside a running service, and none of
this applies.

## Change the schema, a driver or the build

The store decides what a loop holds, and not the schema. An attempt keeps the
aggregate, the name, the driver key and the spec it was opened with until it is
released, and no loop ends before that. So a build may meet attempts it does not
know. If what it lacks is the **loop**, see
[below](#rename-or-remove-an-aggregate-or-its-loop). Otherwise:

| The attempt's resource | Its driver | What happens |
| --- | --- | --- |
| not declared | registered | It is probed as before and told to the looks. It is released when its loop ends, with a `stop_timeout` of one minute, since the declared one is gone |
| either | **not registered** | Nobody can probe or stop it. A client with `ResourceRunner` refuses to start, and names each driver and how many attempts it holds. Any other client logs that as an error and starts. Both log it again every ten minutes, also if it appears later. `next` is `driver` |

An attempt nobody probes becomes `unknown` after about three minutes, with one
note and the error `driver_missing`. While its driver is quarantined it keeps its last
state until that is trusted, which needs the driver registered too. The log goes on.
`Restart` is refused for such an attempt. If its loop ends, the ending stays open
and the loop hears `stop_failed` when its time is over. Resources opened before it
in the same loop wait as well: releases go one at a time, the last opened first.
`waits_for` in the list names the attempt they
wait for. **To repair any of this register the driver again.** It then goes on
from where it was.

The check before each step below is the list of what a driver key still holds. Set
`DRIVER` to the key:

```sh
leasectl resources list --driver "$DRIVER"
```

It is done when that says `resources=0 of 0`. `loom.resource.held` has the same
number by driver. Use a binary that can open the store. It need not have the
driver.

### Remove a resource from the schema

1. Check that the driver works: nothing of it is listed with the error
   `driver_error` or `stop_failed`. A stop has to succeed below.
2. Deploy looks that no longer `Hold` it and that `Release` it. The schema still
   declares it: without that the generated name is gone, and `Release` refuses an
   undeclared one.
3. Check that the list shows no attempt of that resource. One in a parked loop
   stays: [release it](#parked-release) as an operator.
4. Remove it from the schema, generate and deploy. **Leave the driver
   registered.** If you did this before step 2, nothing is lost: what is held is
   released when its loop ends, or by an operator.
5. If no other resource names the driver, check that the list is empty for its key
   and that `resources reconcile` reports no `orphaned` instance of it. Only then
   remove its registration. The sweep looks only at registered drivers.

### Rename or remove an aggregate, or its loop

An attempt belongs to the loop of the aggregate it was opened under, by name. A build
that renames or removes that aggregate, or takes `@loop` off it, has no loop that
could release the attempt. It is still probed and goes on running, **for ever**, and
Loom does not release it by itself, because another build may still have the loop.
A new name does not take over what the old one holds.

1. **Check first** what the aggregate holds. Set `AGGREGATE` to its present name:

   ```sh
   leasectl resources list --json --limit 10000 |
     jq --arg a "$AGGREGATE" '[.items[] | select(.aggregate == $a)] | length'
   ```

   If `total` in that JSON is above 10000, the list is cut: go by namespace, with
   `--namespace`. If the answer is `0` and no look can hold anything until step 4, go
   to step 4.
2. Deploy looks that end: `LookDone`, or `Release` for each resource if the loop is to
   go on until then. The aggregate keeps its name and its loop. For a new name add the
   new aggregate beside it, and have only that one `Hold`.
3. Repeat the check until it says `0`. One in a parked loop stays:
   [release it](#parked-release) as an operator.
4. Rename or remove the aggregate or its loop, generate and deploy.
5. When the last older client has stopped, repeat the check with the **old** name. An
   older one may have opened something in the meantime.

### A held resource without a loop

This is what is left if that was not done, or if a client on a
[Loom without held resources](#the-first-rollout) ended the loop. The client that
leads the resource work, or the processes, looks for it every minute. It logs the
error `resources are held and no loop will release them`, with at most ten of the
attempts by name, at once for a new one and otherwise every ten minutes, and says
once when there are none any more. `next` is `operator_release`, and
`loom.resource.loopless` counts them.

1. See why, in the log. `its loop has ended` means that the loop has no row: no build
   looks at it, unless a new event for the instance starts it again. `this build has
   no loop of ...` is said of this build only. **Another build may still have the
   loop**, during a rollout for instance, and then releases the attempt itself. Make
   sure that none runs any more, or wait until the rollout is over.
2. To have the loop decide, deploy a build that has it under the old name. That
   helps only if the loop still has its row.
3. Otherwise release each attempt as in [Parked release](#parked-release), with the
   aggregate's **old** name, as the list shows it. Any build that registers the driver
   can do that. If `next` is `driver`, register it first.

### Add a driver key

During a rolling deployment the older runners do not have the new driver, and one of
them may lead. It cannot work on attempts of the new key. When it finds some, which it
looks for every minute, it gives up the lead for two polls of `Start` (ten seconds by
default), and logs `resource lease given up for a while`. Any other runner may take it,
also one that lacks the driver too, and keeps it for about a minute. So the new
driver's first attempts can take a minute or two for each older runner still up:

- A runner that has every driver takes the lead and keeps it. A newer generation that
  lacks a driver does not ask an older one for the lead for ten minutes.
- If nobody takes it, the same one leads again after the two polls. It offers the lead
  again after one or two minutes, then after about twice as long each time, up to
  ten minutes. Its own attempts wait for those two polls only, and calls under way go on.
  A runner with the driver that comes later gets the lead at the next offer, or at once
  if it has a newer generation.
- Runners that lack different drivers take turns of half a minute to a minute and a half.
  Each probes what it can at the beginning of its turn. That keeps two of them going,
  and is no way to run a service: meanwhile no sweep looks for orphans of the driver that the leader lacks.

To avoid all of this, register before you use:

1. Register the driver under the new key on every client with `ResourceRunner`, and
   leave the schema as it is. Deploy.
   A driver that the store never trusted is quarantined, alone: nothing of it starts
   until its inventory is accounted for. Trust it as in step 4 of
   [first binding](#first-binding). What is trusted already is not checked again.
2. Check that no runner of the older build is left. One that restarts after step 3
   refuses to start.
3. Declare the resource that uses the key, generate and deploy.

### Upgrade from trust of a whole store

An earlier Loom trusted a store as a whole, and did not record which drivers it had
accounted for. This one trusts each driver by itself, so it finds such a store
**quarantined**: loops run, but nothing starts, is probed or stops, until each driver's
inventory was checked once. What runs goes on running.

1. If the store may have been restored since it was last trusted, do a
   [trust reset](#backup-restore-and-trust-reset) instead of the steps below.
2. While the older build still runs, look at `resources reconcile`. An instance under
   `orphaned` or `conflicting` keeps its driver quarantined: settle it first.
3. Run `Client.Migrate`, and deploy.
4. Trust the store at once, as in step 4 of [first binding](#first-binding), with the
   `incarnation` that `reconcile` prints. **Do not reset the trust before it.** On
   SQLite stop the service for this, as for every such command.

An older build still goes by the whole store: it goes on as before if every driver was
trusted, and is quarantined while one is refused. What it trusts itself does not count
here, so repeat step 4 if `reconcile` then says `"trusted": false`.

### Rename a driver key

The key is part of every instance's identity, so a held instance cannot move to
another one. Both keys have to be registered for a while.

1. Check that no attempt of the old key has the `next` action `resolve` or the
   error `stop_failed`. Those need a person first.
2. Register the driver under **both** keys, each configured for its own key where a
   driver takes one. Leave the schema as it is. Deploy that to every client.
3. Check that every client runs that build. An older one with `ResourceRunner`
   refuses to start on what the next step opens.
4. Change the key in the schema, generate and deploy. New attempts use the new key.
   What is held stays with the old one until its loop ends or calls `Restart`,
   which stops the old instance and then starts one under the new key.
5. Check that the list is empty for the old key, and that `resources reconcile`
   reports no `orphaned` instance of it. Then remove the old registration.

### Roll back a build

1. Find out what the older build has: the keys in its `ResourceDrivers`, and
   whether its version of Loom knows of undeclared resources. One from before
   `next` could be `driver` does not. **It ends loops that hold resources its schema
   does not declare, and leaves the instances running.** One without held resources
   at all does so with every loop that holds something, so for it the whole list has
   to be empty, and [each of its clients](#the-first-rollout) counts. Find out as well which
   aggregates the older build has a loop for.
2. List each driver key that the older build does not register, and for such an old
   Loom also each resource that its schema does not declare. List too what is held
   by an [aggregate it has no loop for](#rename-or-remove-an-aggregate-or-its-loop).
3. If the list is empty, roll back.
4. If it is not, there are two ways. Best add the registration to the older build,
   which needs no change of its schema. That is not enough for such an old Loom, nor
   for a loop that the older build lacks.
   Otherwise release what is listed, while the **newer** build still runs: deploy
   looks that `Release` it, or [release each attempt](#parked-release) as an
   operator, which also bars new holds. Then check the list again.
5. Roll back the clients with `ResourceRunner` first. One that lacks a driver
   refuses to start and says which, before anything else has changed.
6. Check the list for each key once more after the last newer client has stopped.
   It may have opened something in the meantime. The older clients log it within
   a minute or so.

A rollback of the store itself is a [restore](#backup-restore-and-trust-reset).

## What a driver must guarantee

`loom.ResourceDriver` is implemented outside the core. Loom relies on this:

| Method | Must hold |
| --- | --- |
| `ValidateSpec` | Pure, with a closed schema (`loom.DecodeResourceSpec`) |
| `Start` | `*loom.ResourceNotStarted` only as proof that nothing started and nothing is pending. Any other error leaves the start uncertain. Its `Detail` can say why, in words meant for the loop and its operators ([below](#operations)) |
| `ReplaySafe` | True only if a start is atomic create-or-adopt and deduplicated for the whole attempt, also after exit and removal |
| `Find` | An exact owned match, authoritative absence, or an error. Another owner is an error |
| `Alive` | `running`, `exited` or `gone` only when confirmed. A timeout is an error, not a death |
| `Stop` | By immutable identity, repeatable. Nil only for confirmed removal or verified absence |
| `List` | The whole scope or an error, never a part. If one object is the reason, the error can name it with a `*loom.ResourceInventoryRefused`: only its kind and the immutable ID the backend gave it, whose form the driver has checked |
| `Local` | True if only this host can manage the instances |

`loom.ResourceWatcher` is optional. Its events are hints: they cause a probe and
change no state.

In return, Loom puts a possible start on record before it calls `Start`, looks
for the instance before it repeats an uncertain one, and repeats it only for a
`ReplaySafe` driver. The aim is one owned instance per attempt, not exactly one
driver call and not exactly-once execution of a job.

| Driver | Holds | `Local` | `ReplaySafe` | Watcher |
| --- | --- | --- | --- | --- |
| [`providers/proc`](../../providers/proc/README.md) | Process groups, on Linux and macOS | yes | no | no |
| [`providers/podman`](../../providers/podman/README.md) | Containers and pods, over a Unix socket | yes | no | yes |
| `loomtest.FakeDriver` | Nothing real, in memory | either | either | yes |

Each README lists that driver's own guarantees and limits. No driver for a
remote backend ships.

## States and recovery

`status` and `next` are what `resources list`, the console, `Client.Resources`
and `Client.HeldResources` show. Loom does the work unless the last column says
otherwise.

| Status | Means | `next` | Who acts |
| --- | --- | --- | --- |
| `requested` | Committed, not started. Also a start proved not to have happened, before its next try | `start`, or `wait` if queued or barred | Loom |
| `starting` | A start may be under way | `reconcile` | Loom |
| `running` | Confirmed by a start or probe | `observe` | Loom |
| `unknown`, no deadline shown | A probe failed. The last confirmed state stands. If there is none, it may never have started | `reconcile` | Loom probes again. [Repair the backend](#unknown-outcome), or have the loop [give it up](#created-and-never-started) |
| `unknown`, before its deadline | A start got no usable answer, and no instance is found | `reconcile` | Loom looks again |
| `unknown`, past its deadline | The same, and the driver cannot tell | `resolve` | **An operator**: [manual resolution](#manual-resolution) |
| `exited`, `gone` | Confirmed end | `decide` | The loop restarts or releases it |
| `start_failed` | Proved not to have started within `start_timeout` | `decide` | The loop |
| `stopping` | To be released | `release` | Loom |
| `stopping`, error `stop_failed` | Not confirmed gone after three `stop_timeout`s | `release` | Loom retries every minute. The loop is told. **Repair the backend** |
| any but `released`, its driver not registered | Nobody can say. What ran is `unknown` after about three minutes, error `driver_missing` | `driver` | **An operator**: [register it](#change-the-schema-a-driver-or-the-build) |
| held, in any status, and no loop will release it | Its loop has ended, or this build has none of that aggregate. It runs on | `operator_release` | **An operator**: [release it](#a-held-resource-without-a-loop), unless another build still has the loop |
| `released` | Confirmed gone, or never started | none | nobody |

- **A crash of the controller** loses nothing committed. The next controller
  finds and adopts what runs, under the same outside name.
- **Parking** a loop stops its looks, not its resources. Probes and releases go
  on, and its notes wait.
- **An ending that takes too long** is left: the loop is looked at with a
  `stop_failed` note while the release goes on. `LookDone` again opens a new one.
- **Retention** moves settled attempts to `loom_resource_archive`. `DeleteStream`
  and `Reset` are refused while anything is not released. Attempt numbers and
  barriers survive both.
- **Orphans** are instances no attempt accounts for. They are compared at startup
  and every `LoopEvery`, and reported. A stop needs `ResourceSweepCleanup`, the
  lead for resource work, the trust and the complete inventory of its driver, and the
  whole grace. What is in doubt about one driver keeps no other from being swept. A stop that
  hangs lasts one `stop_timeout`. The least recently tried orphan is always next,
  so one that hangs is tried again but does not keep the others waiting. The time
  such stops take does not count as a gap in the sweeps. Any other gap of more
  than three `LoopEvery` starts every grace over, and so does a restart or a trust
  reset. Trusting one driver changes nothing for the others.

- **A step back of the store's clock** delays nothing for longer than a minute or
  two. The runner corrects times that lie further ahead than Loom writes them. The
  holder of a claim keeps it for the longest time a claim can have.
- **An answer that cannot be recorded** is tried again for five seconds. If a proof
  that nothing started is still not on record, the same process uses it when it
  looks into the attempt. Another process cannot, and the attempt is `unknown`.

`Error` on records and notes is one of `not_started`, `start_unresolved`,
`stop_failed`, `driver_error` and `driver_missing`. The text of a driver's error
is never shown or stored.

A driver that refuses a start can say why on purpose, apart from its error:

```go
return loom.ResourceHandle{}, errors.Join(err, // stays private
	&loom.ResourceNotStarted{Detail: "the template needs a GPU, and this host has none"})
```

Loom stores `Detail` with the attempt, cut to 512 bytes on one line, and shows it
as `ErrorDetail` (`error_detail` in JSON, `detail` in `list`) beside the
`Error` `not_started`. It stays on record for a `start_failed` attempt. The next
try of the start clears it, and a new attempt begins without one. Put no secret
and no raw backend text in it.

Alert on these metrics. Their labels are the service, driver, operation and
outcome only:

| Metric | Watch for |
| --- | --- |
| `loom.resource.held` | Attempts by driver and status. `unknown` that stays needs a person |
| `loom.resource.loopless` | Anything above 0 for longer than a rollout takes: attempts by driver that [no loop will release](#a-held-resource-without-a-loop). Each client counts by its own registry, so during a rollout one build can count what another still has a loop for |
| `loom.resource.transitions` | `stop_failed`, `unknown`, `start_failed` |
| `loom.resource.sweeps` | Any outcome but `complete` that lasts, above all `over_limit`, `refused_ownership` and `refused_inventory` ([refused sweep](#refused-sweep)) |
| `loom.resource.orphans` | Decisions about suspected orphans |
| `loom.resource.claims.stale` | A steady rate: controllers compete, or calls outlast their claims |
| `loom.resource.retries`, `loom.resource.driver.duration` | A slow or refusing backend |

## Limits

- **One controller per host for local drivers.** `Start` takes an exclusive lock
  in `ResourceStateDir`, which needs a Unix host, and refuses generation
  handover. On PostgreSQL it also requires `ResourceHostID` and
  refuses another host than the bound one. A negative `Config.Generation` alone
  proves none of this.
- **Remote drivers on PostgreSQL** are worked on by one client at a time, which the
  clients with `ResourceRunner` elect
  ([which replicas](#which-replicas-need-resourcerunner)).
- At most eight probes run at once per controller, each for five seconds.
  Launches and releases have eight workers each. One loop's resources are
  stopped one after another.
- **At 10,000 held attempts SQLite does not keep up.** A probe round is due every
  60 s (`LoopEvery`) and took **87 s**. Each attempt needs two commits, one after
  another, and each waits for the disk, so this depends on the disk. At 1,000 a
  round took 9 to 10 s. Nothing in between was measured.
- **On PostgreSQL a round of 10,000 took 8 to 11 s**, and one of 1,000 took 0.8 to 0.9 s,
  on one machine with fsync off and no network in between. More than 10,000 was not
  measured, nor a round spread over the minute. See
  [the measurements](../measurements/held-resources.md#findings-since-the-due-query-is-indexed--2026-12-25).
- Those figures use a driver that answers from memory at once. A real backend is
  slower. No real launch, probe or stop was timed.
- Releasing a resource does not revoke credentials the instance already has.
- `running` does not mean ready.

## Operator runbook

The examples are for a service called `lease`, whose operator binary is
`leasectl`. Set these first, and never put a credential in any of them: actors,
reasons and evidence are stored in the audit.

| Variable | Value |
| --- | --- |
| `INSTALLATION`, `HOST_ID` | From a record kept **apart** from the store and the service's configuration. `HOST_ID` is empty if `ResourceHostID` is not set. `list`, `reconcile` and `GET /resources` leave the installation out on purpose, also from their JSON |
| `ACTOR`, `EVIDENCE` | Who decides, and a reference such as a ticket number |
| `BINDING` | `incarnation` as `reconcile` prints it. A trust reset changes it |
| `AGGREGATE`, `NAMESPACE`, `ID`, `RESOURCE` | The loop instance and the resource's name, from `list` |
| `INCARNATION`, `ATTEMPT`, `EPOCH`, `OUTSIDE` | The attempt's own `incarnation`, `attempt`, `epoch` and `outside`, from `list` |

Rules for all of it:

- `list` and a bare `reconcile` change nothing. Run them first.
- A refusal prints a code such as `refused_stale`, has changed nothing and is
  audited. A command stopped earlier, by a missing flag, a wrong `--confirm`,
  `refused_request` or `refused_controller_running`, is not on record. Read again
  before you repeat either.
- On SQLite stop the service before you change something, or run the command
  inside it ([Turn it on](#turn-it-on)).
- White space around an actor, a reason or an evidence reference is dropped before
  it is stored or compared.
- "The outcome is unknown" means just that. Read the state before repeating.
- Never edit or delete rows of the `loom_resource*` tables.
- Decisions write intent. A client with `ResourceRunner` has to run for anything
  to start or stop. Other replicas do not replace it, nor keep it from working.

**What was tested:** `TestResourceRunbook` in
[`runbook_test.go`](../../cli/resources/runbook_test.go) reads the commands and
queries below from this file and runs every one of them, on **SQLite only** and
with a backend in memory. The runbook was not run on PostgreSQL. The queries use
no syntax of either store's own, but on PostgreSQL they are untested too. What a
restore has to repeat before `--trust` is tested on both stores, by
`TestRestoreReappliesRevocations` and `TestResourceCLIAfterARestore`, and what
becomes of an attempt with a proven successor by `TestARestoreKeepsAProvenSuccessor`. Blocks
of a backend's own commands (`podman`) are not run by the test. They were run by
hand on Podman 4.9.3, on objects made for that.

### First binding

Once for each new store, after `Client.Migrate` and before the service starts.

1. Look at what the drivers have. On a new installation expect `"bound": false`
   and nothing listed. Anything listed is somebody's work: find out whose before
   you go on.

   ```sh
   leasectl resources reconcile
   ```

2. Bind the store. Put the printed `incarnation` in `BINDING`.

   ```sh
   leasectl resources reconcile --bind --installation "$INSTALLATION" --host "$HOST_ID" \
     --actor "$ACTOR" --reason "first binding" --evidence "$EVIDENCE"
   ```

3. Only for a service that held resources before. If this store replaces one that was lost,
   restored from a backup (also one from before its first binding) or begun without
   any backup, **release everything that the exported audit shows as revoked since
   that backup, or ever if there is none, and `settle-grant` every grant used
   since**. The store cannot tell what it has forgotten.
   Do it now, between `--bind` and `--trust`: nothing checks later whether it was
   done. The commands are those of a restore,
   [step 5](#backup-restore-and-trust-reset). Without the exported audit go through
   [without a complete record](#without-a-complete-record).
4. Trust it. This goes by driver. Each needs its whole inventory, and is refused
   (`refused_unaccounted`) while it lists an instance that the store does not know.

   ```sh
   leasectl resources reconcile --trust --installation "$INSTALLATION" --host "$HOST_ID" \
     --binding-incarnation "$BINDING" --actor "$ACTOR" --reason "inventory checked" --evidence "$EVIDENCE"
   ```

   If some drivers are refused, the command fails and names each with the reason. The
   others, under `trusted_drivers`, are trusted and work. Correct what it says and
   repeat the command: it is about the refused ones alone.

   `refused_trusted` means that every driver is trusted already. No driver was asked,
   and the evidence was not looked at. On a store you just made that is wrong: it
   is not the store you think, or it was restored. Go to
   [trust reset](#backup-restore-and-trust-reset).

5. Start the service, and check what it holds.

   ```sh
   leasectl resources list
   ```

A binding cannot be moved to another installation or host.
`refused_confirmation` means that the flags differ from the client's
configuration: check which of the two is wrong, do not just copy one.

### Dry-run inventory

At any time. It calls `List` on every driver and changes nothing.

```sh
leasectl resources reconcile
```

| Field | Means |
| --- | --- |
| `matched` | Instances whose attempt is on record |
| `missing` | Attempts that should have an instance, and none is listed. That proves no end: Loom probes them |
| `orphaned` | Instances with no attempt, or a released one |
| `conflicting` | Incomplete metadata, or another owner, spec or instance than on record. `unrecognized` hides a name Loom did not write. With `"status": "gone"`, the instance of an attempt that was [resolved as gone](#instance-after-a-resolution) |

Work in progress can show up as a difference, so repeat it before you act.
`refused_inventory` means that a driver could not list everything, or refused to:
see [refused sweep](#refused-sweep). `refused` names each, and the fields above are
about the drivers under `compared` alone. If there is none, nothing is compared. `bound`,
`trusted` and `incarnation` are always printed beside the refusal, for `--reset-trust`
and `reauthorize`. `trusted` is true if every driver is; `quarantined` names those that
are not, if others are.

Without the operator binary, list what a running service holds. `URL` is where
its API is mounted, which must stay private:

```sh
loom resources list --url "$URL/resources"
```

The sweep's own findings are in the audit. `would_stop` is what cleanup would
have stopped. Review these before you set `ResourceSweepCleanup`:

```sql
SELECT at, outcome, reason, evidence, aggregate_type, aggregate_id, name, attempt
FROM loom_resource_audit
WHERE service = 'lease' AND action = 'sweep'
ORDER BY id DESC
LIMIT 50
```

### Audit export

**Do this regularly, from the first day.** The barrier of a released resource and
the record of a used grant are in the store. A backup restored later has lost all
of them since it was made, so a revoked resource could be held again, and a grant
used twice. The store cannot detect that. Only a copy of its audit that is kept
**outside the store and its backups** can put it right.

1. Export every release and every used grant. Run this with every backup and at
   short intervals between them, best after each `release` and `reauthorize`:
   whatever is newer than the last export is in doubt after a loss.

   ```sql
   SELECT id, at, action, aggregate_type, namespace, aggregate_id, name, incarnation, attempt, evidence, actor, reason
   FROM loom_resource_audit
   WHERE service = 'lease' AND outcome = 'applied' AND action IN ('release', 'reauthorize', 'settle_grant')
   ORDER BY id
   ```

2. Export what is held beside it. It proves whose an instance is that the backup
   does not know. The spec is not in it, so keep that with your own records.

   ```sh
   leasectl resources list --json --limit 10000
   ```

3. Store both with the time of the export, where nobody who can write to the store
   can change them. Keep the earlier files: after a restore the table is shorter,
   and its `id` starts again from an older number.

A restore without this record is still possible, but then
[every resource in doubt counts as revoked](#without-a-complete-record).

### Backup restore and trust reset

A restored store cannot know that it was restored. Until its trust is reset,
everything started since the backup looks orphaned, `reconcile --trust` is
`refused_trusted`, and what was revoked since can be held again. A backup from a Loom that
trusted [whole stores](#upgrade-from-trust-of-a-whole-store) is quarantined, and is not
refused: reset it all the same. Have the
[audit export](#audit-export) at hand. If the old store can still be read, export
it once more before you replace it.

1. Stop every controller of the service ([`Client.Close`](shutdown.md) says when one
   has stopped). Set `ResourceSweepCleanup` to false.
   Wait until no start that they sent can still take effect. One that lands after
   `--trust` runs beside the attempt that its loop then opens, and is only
   reported as a suspected orphan.
2. Restore the store. Run `Client.Migrate`. **Do not start the service.**
3. Read the binding. It still says `"trusted": true`, from before the backup, unless an
   earlier Loom [trusted it as a whole](#upgrade-from-trust-of-a-whole-store). Put
   its `incarnation` in `BINDING`, and keep the report. While a driver refuses its
   inventory this fails with `refused_inventory`, and still prints `bound`,
   `trusted` and `incarnation`, which is all that step 4 needs.

   ```sh
   leasectl resources reconcile
   ```

   `"bound": false` means that the backup is from before the first binding. There is
   no trust to reset: do step 2 of the [first binding](#first-binding), and go on
   with step 5 here. Do the same if there is no backup at all.

4. Reset the trust. This quarantines the store and mints a new incarnation, so
   that later attempts cannot repeat an identity the backup has forgotten. Put
   the **new** `incarnation` in `BINDING`.

   ```sh
   leasectl resources reconcile --reset-trust --installation "$INSTALLATION" --host "$HOST_ID" \
     --binding-incarnation "$BINDING" --actor "$ACTOR" --reason "restored from backup" --evidence "$EVIDENCE"
   ```

   Its `next` names the step that follows. **Do not skip it**: nothing checks later
   whether it was done.
5. Repeat what the backup has forgotten. If this store replaces one that was lost,
   restored from a backup (also one from before its first binding) or begun without
   any backup, **release everything that the exported audit shows as revoked since
   that backup, or ever if there is none, and `settle-grant` every grant used
   since**. The store cannot tell what it has forgotten.

   Take every row of the export whose `at` is later than the start of the backup,
   and some from before it if you are not sure. Repeating too much never allows
   anything, but a repeated release can **cost a running instance**: one that was
   started after a later `reauthorize`, and whose authority the audit proves, is
   then not adopted and has to be ended.

   **You may leave out a `release`** only if the exported audit has a later
   `reauthorize` of the same resource: the same `aggregate_type`, `namespace`,
   `aggregate_id` and `name`, further down in the same export. Still settle the
   grant of that `reauthorize` as used, as below. A `release` that follows the last
   `reauthorize` is always repeated. If in doubt, repeat the release. It is in doubt
   if the export ends before the store was lost, since a later release may be
   missing from it. If the backup itself has the resource barred, leaving out the
   release does not help: the barrier stays, and the instance is not adopted.

   For each other `release`, revoke the resource again. `AGGREGATE`, `NAMESPACE`, `ID`,
   `RESOURCE`, `INCARNATION` and `ATTEMPT` are the row's `aggregate_type`,
   `namespace`, `aggregate_id`, `name`, `incarnation` and `attempt`. On a quarantined
   store this works also if the backup has no such attempt, or none at all of that
   resource, and `--confirm` takes the resource in place of the `outside` name:

   ```sh
   leasectl resources release --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE" \
     --incarnation "$INCARNATION" --attempt "$ATTEMPT" --actor "$ACTOR" --reason "revoked since the backup" --confirm "$ID/$RESOURCE"
   ```

   For each `reauthorize` and `settle_grant`, without exception, record that its
   grant is used.
   `EVIDENCE` is the row's `evidence`:

   ```sh
   leasectl resources settle-grant --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE" \
     --installation "$INSTALLATION" --host "$HOST_ID" --binding-incarnation "$BINDING" \
     --actor "$ACTOR" --reason "used since the backup" --evidence "$EVIDENCE" --confirm "$ID/$RESOURCE"
   ```

   Then check each resource you released: `barred=true`.

   ```sh
   leasectl resources list --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE"
   ```

   - `refused_stale_target`: the schema has no such resource, or the store has a
     later attempt of it, or this number under another incarnation. For a row from
     after the backup, release the attempt that `list` shows instead.
   - A resource that was reauthorized since the backup is barred again as well, if
     you repeated its release or the backup has it barred. That is meant: allow it
     with a **new** grant once the store is trusted
     ([parked release](#parked-release), step 4).
   - If the record is missing, or ends before the store was lost, go through
     [without a complete record](#without-a-complete-record) before you go on.
6. Trust it again. `EVIDENCE` is your own reference once more, not a grant.

   ```sh
   leasectl resources reconcile --trust --installation "$INSTALLATION" --host "$HOST_ID" \
     --binding-incarnation "$BINDING" --actor "$ACTOR" --reason "inventory reconciled" --evidence "$EVIDENCE"
   ```

   `refused_unaccounted` lists the instances started since the backup, and adopts
   nothing of their driver, which stays quarantined. The drivers under
   `trusted_drivers` are trusted. Settle each of them, then repeat this step:

   - **Keep it**, if you can prove whose it is. The command line cannot take that
     proof, so call `TrustResources` from the service's binary, with every such
     instance in one call. It is believed only if the digests match.

     ```go
     report, err := client.TrustResources(ctx, authority, loom.ResourceOwnership{
         Driver: "podman", Aggregate: "Lease", Namespace: namespace, InstanceID: id,
         Resource: "pod", Attempt: 1, Incarnation: incarnation, // the attempt's own
         Spec: spec, // exactly the JSON that was held
     })
     ```

     The `resources list --json` of the [audit export](#audit-export) has all of
     this but the spec: `scope.driver`, `aggregate`, `namespace`, `instance_id`,
     `name`, `attempt` and `incarnation`. The installation is not in it: that comes
     from your separate record. An instance of a resource that is barred is not
     adopted, whatever the proof.
   - **End it** with the backend's own tools, by its immutable ID.
   - **Two attempts of one resource** are both listed, although you gave proof or the
     store has them. Loom starts an attempt only after every earlier one was
     released, so one of them should not be there, and it does not guess which. Find
     out, and end that one. Evidence of an attempt is refused in the same way if the
     store has a later one of that resource, or another of that number.

   `superseded` lists the attempts that the backup still shows as held, although an
   adopted later one proves that they were released. Their hold is withdrawn, so the
   loop is told of the adopted one alone, and nothing is started in their place. The
   driver still confirms the release of each. One whose start was uncertain in the
   backup stays `unknown` until its deadline, and then says `next="resolve"`: go
   through [manual resolution](#manual-resolution), where the adopted successor is
   your evidence that it had ended. Until then a `Restart` of that resource is refused.

7. Start the service. `adopted` instances keep their names and are not started
   again. `missing` attempts are looked for, not declared dead. A request
   that the backup shows as not started is looked for before any start. If there is
   no instance and the driver is not `ReplaySafe`, it ends up as `resolve`.
8. An adopted instance whose loop is not in the backup has nobody to release it. The
   list shows it with `next="operator_release"`. Do it for them:

   ```sh
   leasectl resources release --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE" \
     --incarnation "$INCARNATION" --attempt "$ATTEMPT" --actor "$ACTOR" --reason "its loop was not restored" --confirm "$OUTSIDE"
   ```

9. Set `ResourceSweepCleanup` again only after `reconcile` shows no orphans you
   cannot explain.

#### Without a complete record

If the exported audit is missing, or ends before the store was lost, **treat every
resource whose authority is in doubt as revoked**. In step 5, before `--trust`,
release:

- every attempt that `leasectl resources list --json --limit 10000` shows;
- every other resource that a loop of this service could hold again, by your own
  records of its instances. For one with released attempts give the last one that
  `list` shows for its instance. For one without any give `--attempt 1`, and
  `BINDING` as the incarnation.

Take every grant issued before the restore as used: `settle-grant` each one you know
of, and accept only grants issued after it. Then go on with step 6, and allow each
resource again with a new grant once its authority is established.

### Late start

A start got no answer and the resource is no longer wanted, but its instance may
still appear. Loom releases nothing and starts no successor until that is
settled.

1. Look at the attempt. `next="reconcile"` and a `deadline` mean that Loom is
   still looking.

   ```sh
   leasectl resources list --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID"
   ```

2. If the loop has not released it, and you want it gone, release it. Do not
   resolve it: that is `refused_pending` before the deadline.

   ```sh
   leasectl resources release --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE" \
     --incarnation "$INCARNATION" --attempt "$ATTEMPT" --actor "$ACTOR" --reason "no longer wanted" --confirm "$OUTSIDE"
   ```

3. Wait. When the instance appears, Loom records it, stops exactly that instance
   and releases the attempt. If it never appears, `next` becomes `resolve` at the
   deadline: go on with [manual resolution](#manual-resolution).

   ```sh
   leasectl resources list --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE"
   ```

The release also bars new holds. [Parked release](#parked-release) says how to
allow them again.

### Unknown outcome

`unknown` is not a death, and Loom starts nothing because of it.

1. List what is unknown.

   ```sh
   leasectl resources list --status unknown
   ```

2. Decide by what it shows:

   | Shown | Do |
   | --- | --- |
   | `next="reconcile"`, no `deadline` | A probe failed. Check the backend: its service, socket and permissions. `last` and `confirmed` say what was last known. For `providers/proc` also see below |
   | `next="reconcile"` with a `deadline` | A start is unsettled. Repair the backend if it is down, and wait |
   | `next="resolve"` | Go on with [manual resolution](#manual-resolution) |

3. Check that it recovered. The loop gets a `recovered` note, and the instance is
   the same one.

   ```sh
   leasectl resources list --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID"
   ```

To give the resource up instead, release it as in [Late start](#late-start).

**A process of another PID namespace** (`providers/proc`) does not recover by
itself. After the service's container was replaced, with `StateDir` on a volume, a
PID says nothing any more, so every probe and stop fails until the host restarts.
A release does not help either, and `resolve` is `refused_live`. First **prove that
nothing of the attempt runs**, neither its process nor another of its group. That the
container which ran it was removed is such a proof, but not if it shared the PID
namespace of the host or of another container: then look for the processes there,
and end them. Only then call `Driver.AbandonProcess(outsideName, proof)` in the
service. The next probe answers `gone`, or the pending stop succeeds. The
[README](../../providers/proc/README.md#settling-a-process-of-another-pid-namespace)
has the steps, and how to tell that it is this case.

### Parked release

Parking a loop leaves its resources running. This revokes one, whatever state
the loop is in. Revoke its credentials separately.

1. Read the exact attempt.

   ```sh
   leasectl resources list --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE"
   ```

2. Release it. The loop stays parked. New holds are barred, also after
   `RestartChild`, a restart of the service and retention.

   ```sh
   leasectl resources release --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE" \
     --incarnation "$INCARNATION" --attempt "$ATTEMPT" --actor "$ACTOR" --reason "authority revoked" --confirm "$OUTSIDE"
   ```

3. Check that it says `released`. The `barrier` line has the generation: put it
   in `GENERATION`.

   ```sh
   leasectl resources list --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE"
   ```

4. Only when the resource may be held again: clear the barrier. `EVIDENCE` must
   name a **new** grant. One that cleared a barrier before is refused
   (`refused_grant`).

   ```sh
   leasectl resources reauthorize --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE" \
     --generation "$GENERATION" --installation "$INSTALLATION" --host "$HOST_ID" --binding-incarnation "$BINDING" \
     --actor "$ACTOR" --reason "access restored" --evidence "$EVIDENCE" --confirm "$ID/$RESOURCE"
   ```

This starts nothing. The loop holds the resource again from its next successful
look, so a parked loop has to be resumed as well
([workflow recovery](workflow-recovery.md)).

### Stale claim

A controller died during a driver call. Its claim keeps others out until it
expires. Then the next controller looks for the instance and adopts it. No command
clears a claim, and none is needed.

**How long that takes after a crash during a start.** The claim covers the time
the start has left, plus a margin of **5 seconds**. It never covers more than **one
minute** plus the margin at once: a longer start renews its claim about every 22
seconds, while its controller lives. A new controller looks for due work every
second. So it waits, from the crash:

| `start_timeout` | At most |
| --- | --- |
| Not set: the default of `5m` | **65 s**, not 5 minutes |
| `2m` | **65 s**, not 2 minutes |
| `30s` | **35 s** |

Add up to a second or two. It is the full time for a crash just after the start
began, less if the last renewal is some time ago, and never later than
`start_timeout` plus 5 seconds after the first try. Until then `list` shows
`starting`, and that is no fault. `TestACrashDuringStartWaitsForItsClaim` checks
these numbers.

1. Find attempts that do not move on.

   ```sh
   leasectl resources list --status starting
   ```

2. See who has the claims, and until when.

   ```sql
   SELECT aggregate_type, namespace, aggregate_id, name, attempt, status, claim_epoch, claimed_by, lease_until
   FROM loom_resources
   WHERE service = 'lease' AND claim_id IS NOT NULL
   ORDER BY lease_until
   ```

3. Make sure that a controller with `ResourceRunner` runs. For a local driver it
   has to be on the same host. If `lease_until` has passed and nothing takes over,
   that is what is missing, or the store is quarantined. Without a runner another
   client [warns](#which-replicas-need-resourcerunner).
4. Check that the epoch rose and the outside name did not change.

   ```sh
   leasectl resources list --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID"
   ```

An answer that still arrives from the old claim is refused and counted in
`loom.resource.claims.stale`.

### Over-limit sweep

One driver has more orphans than `ResourceSweepMax`. The sweep logs an error and stops
**none** of them, because so many usually mean a wrong or restored store. The limit is
counted for each driver, and those within it are swept.

1. Confirm it. `evidence` has the number of orphans, the limit and the driver, and `reason`
   whether cleanup is on.

   ```sql
   SELECT at, outcome, reason, evidence
   FROM loom_resource_audit
   WHERE service = 'lease' AND action = 'sweep'
   ORDER BY id DESC
   LIMIT 10
   ```

2. Set `ResourceSweepCleanup` to false, and list the orphans.

   ```sh
   leasectl resources reconcile
   ```

3. Find out why. If the store was restored or replaced, do not remove anything:
   go to [backup restore and trust reset](#backup-restore-and-trust-reset).
4. If they are orphans indeed, end them with the backend's own tools, by
   immutable ID, until the count is within the limit. Or raise `ResourceSweepMax`
   to the number you reviewed, for this once. Every orphan then has to be
   suspected for the whole grace before it is stopped.
5. Check what is left before you turn cleanup on again. The first sweep within
   the limit also writes a `complete` row, as [below](#refused-sweep).

   ```sh
   leasectl resources reconcile
   ```

### Refused sweep

One instance whose identity is in doubt stops the sweep of its driver: if one is not
what it seems, the others may not be either. While it is there, or while the driver
cannot list everything, **no orphan of that driver is stopped**, and the grace of its
suspects starts over. This is deliberate, and no setting turns it off. The other drivers
are swept all the same, and may stop orphans under this outcome. What is held goes on: it is still probed, released
and started.

| Outcome | Means | `reconcile` says |
| --- | --- | --- |
| `refused_ownership` | A driver lists an instance with incomplete metadata, or metadata that contradicts the store: another owner, spec or instance than its attempt's, or one listed twice | It lists it under `conflicting`. One [with `"status": "gone"`](#instance-after-a-resolution) is not the reason |
| `refused_inventory` | A driver refused to list. `providers/podman` does so for a container or pod of this installation whose labels it cannot trust, and names it. A backend that does not answer is refused too, and names nothing | `refused_inventory` as well, with the driver's name and, if the driver gave them, the kind and ID of the object |

A **trusted** driver stays trusted. For a quarantined one `TrustResources`
(`reconcile --trust`) is refused as well, with `refused_unaccounted` for the first
form and `refused_inventory` for the second. Until it succeeds, no resource of that
driver starts or stops. Once every driver is trusted it is `refused_trusted`, and looks
at nothing.

**Where it shows.** The metric `loom.resource.sweeps` counts **every** sweep, with
its outcome in `loom.resource.outcome`. The warning `resource sweep refused for one driver` names
the driver and its `decision`; without a driver, `resource sweep refused` is about all. The
audit row's `evidence` names each driver with its outcome, as in
`refused_inventory driver=podman`. If several are in doubt, `outcome` is that of the first by
name. The warning and the row are written only when that **changes**, or a new controller
takes over. One old row can therefore mean that sweeps are still refused.

The end shows without metrics. The first complete sweep after a refused one, or
after one over the limit, writes **one** row with the outcome `complete`, whether
the same controller or a new one makes it. So the last row about a whole sweep says
how things stand. No row at all means that none was ever refused. The log has
`resource sweep complete again` from the controller that saw the refusal, and
`resource sweep complete` once from every controller that starts. Further complete
sweeps write neither.

Alert on the metric, if one of these lasts for more than a few sweeps:

| Outcome | Go to |
| --- | --- |
| `refused_ownership`, `refused_inventory` | This section |
| `over_limit` | [Over-limit sweep](#over-limit-sweep) |
| `refused_quarantined`, `refused_unbound`, `refused_installation_mismatch`, `refused_host_mismatch` | [First binding](#first-binding), or [trust reset](#backup-restore-and-trust-reset) after a restore, or [the upgrade](#upgrade-from-trust-of-a-whole-store) |
| `sweep_failed` | The store does not answer |

Alert also if no sweep is counted for some minutes: then no controller sweeps,
perhaps because [none has `ResourceRunner`](#which-replicas-need-resourcerunner). A
single `refused_leadership`, `refused_stale` or `refused_claimed` is normal when
the lead or an attempt changes hands.

1. See since when, and whether cleanup is on (`reason`). This leaves out decisions
   about single orphans, whose `reason` also names a driver.

   ```sql
   SELECT at, outcome, reason, evidence, actor
   FROM loom_resource_audit
   WHERE service = 'lease' AND action = 'sweep' AND reason IN ('cleanup', 'report_only')
   ORDER BY id DESC
   LIMIT 10
   ```

   The warning's `error` in the controller's log names the driver and, for
   `refused_inventory`, the object's kind and ID if the driver gave them:

   ```text
   loom: the resource inventory is incomplete: driver "podman": driver_error: container 3f0c…
   ```

2. Find the instance. This changes nothing.

   ```sh
   leasectl resources reconcile
   ```

   - With `conflicting`, `outside` is the attempt that it contradicts. Leave out
     what has `"status": "gone"`: that refuses no sweep.
     `unrecognized` hides a name that Loom did not write, so look for it at that
     driver's backend.
   - With `refused_inventory`, the refusal names the object as the warning does:
     its kind and full immutable ID, and never its name or labels, which can be
     anybody's text. `providers/podman` names **one** object at a time, or **two**
     if either may be the wrong one: two that claim one identity, or a container
     and the pod it should not be in.
   - If it names none, first check that the backend answers. If it does, look
     there for an instance that breaks the driver's rules.

   For Podman, set `SOCKET` to the path in `podman.Config.Socket`. List what
   the driver reads, also if you have an ID already: step 3 needs the pod that a
   container is in, its state, and the names beside it.

   ```console
   podman --url "unix://$SOCKET" ps --all --no-trunc \
     --filter "label=io.github.go-apis.loom.installation=$INSTALLATION" \
     --format '{{.ID}} {{.Names}} pod={{.Pod}} infra={{.IsInfra}} {{.State}} {{.CreatedAt}}'
   podman --url "unix://$SOCKET" pod ps --no-trunc \
     --filter "label=io.github.go-apis.loom.installation=$INSTALLATION" \
     --format '{{.ID}} {{.Name}} {{.Status}} {{.Created}}'
   ```

   Put the named or the suspect object's full ID in `CONTAINER`, and read its
   labels (for a pod, `podman pod inspect` and `.Labels`):

   ```console
   podman --url "unix://$SOCKET" inspect --type container \
     --format '{{.Name}} {{.Created}} {{.ImageName}} {{json .Config.Labels}}' "$CONTAINER"
   ```

   All labels below start with `io.github.go-apis.loom.`. The driver trusts an
   object only if `version` is `1`, `service` and `driver` are set, `name` is a
   name Loom wrote, `owner` and `spec` have 64 hex digits, `part` fits its kind,
   and its **own** name is the `name` label, with `-main` or `-sidecar-N` added
   inside a pod. Ignore `infra=true`. A copy made with `podman container clone`,
   or run from an image made with `podman commit`, has all the labels under
   another name. A clone is made by the local `podman` command on that host, because
   Podman's remote client cannot clone a container.

3. Check whose it is. Find the held attempts, those that are not `released`, and
   their `outside`:

   ```sh
   leasectl resources list --json
   ```

   First work out the **expected name**, the one Loom gave the original:

   | The object's `part` label | Expected name |
   | --- | --- |
   | `pod` or `container` | Its `name` label, as it is |
   | `main` or `sidecar-N`: a container inside a pod | Its `name` label with `-main` or `-sidecar-N` added, as `part` says |

   So `loom-pod-3f0c…-main` in the pod `loom-pod-3f0c…` is a genuine member, though
   its name is not its `name` label. `loom-pod-3f0c…-main-clone` is a copy of it. Then
   compare the object's own name. The **held pod** is the one whose own name is the
   `outside` of a held attempt.

   | The instance | Is |
   | --- | --- |
   | Its `name` label is the `outside` of a held attempt, its own name is the expected one, and its other labels agree | That attempt's: the held container or pod, or, inside the held pod, a **genuine member**. **Do not remove it**, and do not stop it by itself. If it has to go, release the attempt ([parked release](#parked-release)), which removes the whole pod |
   | Its own name is such an expected name, and its labels are missing or differ | Not proven to be anybody's. Loom does not touch it. Leave it, and ask who made it |
   | Its `name` label is the `outside` of a held attempt, its own name is **not** the expected one | A **copy**, inside the held pod or outside. `podman container clone` puts it into the pod of its original by default. Ask who made it, and go on to step 4 with this container alone. The original, the pod and the attempt stay. Until the copy is gone, an uncertain start of that attempt cannot be settled either |
   | It is inside a held pod, and neither a genuine member nor a copy | Somebody added it. Without Loom's labels it refuses no sweep, and Loom ignores it. Ask who made it. If it has to go, remove that container alone, as in step 4. It is removed with the pod when the attempt is released, so its owner should move it |
   | None of these | Of no attempt held now. Ask who made it, by image, labels and time of creation. If the store was restored or replaced, remove nothing: go to [backup restore and trust reset](#backup-restore-and-trust-reset) |

   Before you call something a copy, see that the original is there: another
   object of the same kind, with another ID, that has the expected name. If there
   is none, this may be the original under a new name. Do not remove it. Its
   attempt is `unknown` meanwhile, since Loom cannot tell that the job ended. Give
   it the expected name again with `podman rename`, by its full ID, and go to
   step 5.

   If you cannot tell, leave it. All that waits is the removal of orphans, and an
   uncertain start of an attempt that has a copy.

4. Clear it. Keep the output of the inspection as evidence. Stop and remove it
   by the **full immutable ID** that you inspected, never by a name or a label:
   another instance can have those by now, and a copy shares its labels with the
   original. Whoever needs its work starts it again without Loom's labels.

   ```console
   podman --url "unix://$SOCKET" stop "$CONTAINER"
   podman --url "unix://$SOCKET" rm "$CONTAINER"
   ```

   **For a copy, this one container is all you remove**, also inside a held pod.
   Never release the attempt or stop the pod because of a copy: that ends a
   healthy job. The original runs on, and Loom goes on probing it.

   **Then check the job's output.** A copy has the mounts of its original. If it ever
   ran, it may have written to them, beside the job or after it, and Loom cannot
   see that. Only one whose state was still `created` has not run. Tell the job's
   owner before the output is used.

   For a pod that is no held attempt's, use `podman pod stop` and `podman pod rm`.
   They end every container in it, so never use them on a held pod.

5. Confirm that nothing is in doubt any more. `conflicting` is empty, and the
   command is not refused. There can be more than one, so repeat from step 2
   until it is so.

   ```sh
   leasectl resources reconcile
   ```

6. Confirm that sweeps are complete again: within `LoopEvery` (a minute), or as
   soon as the service has started if you restart it, the **first** row here is
   `complete`.

   ```sql
   SELECT at, outcome, actor
   FROM loom_resource_audit
   WHERE service = 'lease' AND action = 'sweep' AND reason IN ('cleanup', 'report_only')
   ORDER BY id DESC
   LIMIT 1
   ```

   The controller's log says the same: `resource sweep complete again`, or
   `resource sweep complete` after a restart. Either one is enough. If
   the row stays as it was, no controller sweeps, or it is still refused.
   Orphans are stopped only after a whole new `ResourceOrphanGrace`, and only with
   `ResourceSweepCleanup`.

### Manual resolution

Only for `next="resolve"`: the start's deadline passed and the driver cannot tell
what became of it. You state that whatever it created has ended, **and** that it
can no longer take effect. If you cannot prove both, leave it: nothing is lost by
waiting.

1. Find it, and read its `epoch`.

   ```sh
   leasectl resources list --status unknown
   ```

2. Establish the proof at the backend. For `providers/proc`, also settle its
   reservation with `Driver.Abandon`
   ([steps](../../providers/proc/README.md#resolving-an-unresolved-start)). Until
   then its `Find` fails, and the resolution is `refused_unverified`.

   `Abandon` is for a start without a recorded process. If the driver has recorded one,
   and it is of another PID namespace, that is refused, and so is this resolution
   (`refused_live`): the call is `Driver.AbandonProcess`. First prove that nothing of
   the attempt runs, neither its process nor another of its group
   ([steps](../../providers/proc/README.md#settling-a-process-of-another-pid-namespace)).
   The next probe or stop then settles the attempt. Go on with step 3 only if it
   still says `next="resolve"`.
3. Resolve it. Every lookup by Loom raises the epoch. On `refused_stale_target`
   read the attempt again and repeat.

   ```sh
   leasectl resources resolve --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE" \
     --incarnation "$INCARNATION" --attempt "$ATTEMPT" --epoch "$EPOCH" --terminated --no-pending-launch \
     --installation "$INSTALLATION" --host "$HOST_ID" --binding-incarnation "$BINDING" \
     --actor "$ACTOR" --reason "host was rebuilt" --evidence "$EVIDENCE" --confirm "$OUTSIDE"
   ```

4. Check it. An attempt that was still held is `gone`, and its loop decides what
   follows. One that was to be released is `released`, which can end its loop.

   ```sh
   leasectl resources list --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID"
   ```

| Refusal | Means |
| --- | --- |
| `refused_live` | There is an instance. Release it, and Loom stops it |
| `refused_pending` | The deadline has not passed, or a driver call is under way |
| `refused_unverified` | The driver could not confirm that it finds none |
| `refused_settled` | The start is not uncertain any more |
| `refused_proof` | `--evidence`, `--terminated` or `--no-pending-launch` is missing |
| `refused_quarantined` | The attempt's driver is not trusted |
| `refused_controller_running` | On SQLite, the service runs in another process. Stop it, or run this inside it |

### Instance after a resolution

An attempt was resolved as gone, and then its instance appears after all: the
resolution was wrong. `reconcile` lists it under `conflicting` with
`"status": "gone"`. Each controller warns once of it: `resource instance exists
although its attempt was resolved as gone`, with its `outside` name. Loom does
**not** stop it by itself, and other orphans are still stopped.

1. Find it. The entry has everything that names the attempt but its incarnation,
   which `list` shows.

   ```sh
   leasectl resources reconcile
   ```

2. If it is not wanted, release the attempt. Loom looks for the instance again and
   stops it, and only then is the attempt released.

   ```sh
   leasectl resources release --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE" \
     --incarnation "$INCARNATION" --attempt "$ATTEMPT" --actor "$ACTOR" --reason "resolved by mistake" --confirm "$OUTSIDE"
   ```

3. Check that it is gone.

   ```sh
   leasectl resources reconcile
   ```

4. The release bars the resource. Let the loop hold it again, with evidence of a
   new grant and the `barrier_generation` that step 2 printed.

   ```sh
   leasectl resources reauthorize --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE" \
     --generation "$GENERATION" --installation "$INSTALLATION" --host "$HOST_ID" --binding-incarnation "$BINDING" \
     --actor "$ACTOR" --reason "granted again" --evidence "$EVIDENCE" --confirm "$ID/$RESOURCE"
   ```

- **The loop may be faster.** Its `Restart`, `Release` and `LookDone` also stop the
  instance first, and set no barrier. A successor starts only once the driver has
  confirmed the stop. While the driver cannot be asked, the attempt stays
  `stopping` and nothing starts in its place.
- **If the work is wanted**, do not release it. A
  [trust reset](#backup-restore-and-trust-reset) and `reconcile --trust` adopt the
  instance under its old name. Until then no
  resource of the service starts or stops. It is too late once the loop has
  restarted or released the attempt.
- **An attempt that was to be released** when it was resolved is `released`, not
  `gone`. Its instance is an ordinary orphan, and is reported and swept as one.
- Find out why the evidence was wrong before you resolve another attempt with
  the same kind of proof.

## Test a service that holds resources

`loomtest.TrustFreshResourceStore` does the [first binding](#first-binding) for a
test, so that a client can start on an empty store:

```go
func TestLeaseService(t *testing.T) {
	installation := uuid.New()
	driver := loomtest.NewFakeDriver(loomtest.FakeDriverConfig{Scope: loom.ResourceScope{
		InstallationID: installation.String(), Service: "lease", Driver: "podman",
	}})
	client, err := loom.New(loom.Config{
		Registry: registry, SQLitePath: loomtest.SQLitePath(t), Generation: -1,
		ResourceDrivers:        map[string]loom.ResourceDriver{"podman": driver},
		ResourceInstallationID: installation, ResourceRunner: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	loomtest.TrustFreshResourceStore(t, client, installation, "") // "" is Config.ResourceHostID
	if err := client.Start(t.Context(), time.Second); err != nil {
		t.Fatal(err)
	}
	// dispatch, and read client.Resources until the pod is loom.ResourceRunning
}
```

It is for tests alone: it needs a `testing.TB` and panics outside a test binary.
It fails the test if the store is bound already or if a driver lists anything, and
adopts nothing. In a service an operator decides both steps.

`FakeDriver.PlantOrphan("pod")` makes an instance that a sweep recognizes as an
orphan. `Plant` makes one with incomplete metadata, which
[suppresses the sweep](#refused-sweep). `Kill` and `Lose` end one, `FailStarts`
refuses starts, and `Wedge` makes probes and stops time out. A sweep runs at the
start and then every `LoopEvery`, on real time.

## Tests and measurements

Each acceptance row of [spec §11](../../specs/loom-held-resources.md) names its
test. Run named tests, on SQLite alone or on both stores:

```sh
# the runbook above, SQLite only
go test ./cli/resources -run '^TestResourceRunbook$' -count=1
# the operator command, SQLite only
LOOM_TEST_STORE=sqlite go test ./cli/resources -count=1
# both stores: LOOM_TEST_PG names a disposable PostgreSQL server
sh specs/loom-held-resources-check.sh '+TestResourceBinding +TestResourceOperator +TestTheSweepStopsAtItsLimit +TestResourceCLI' . ./internal/e2e ./cli/resources
# the drivers
go test ./providers/proc ./providers/podman -count=1
```

The check script fails on a skipped test or a missing store. The command for the
whole fault matrix is under R15 in the [backlog](../../specs/loom-held-resources.harn.md).

| Subject | Tests |
| --- | --- |
| Schema and generation | [`sdl/resource_test.go`](../../sdl/resource_test.go), [`cmd/loom/resources_test.go`](../../cmd/loom/resources_test.go) |
| Binding, restore, trust | [`resource_trust_test.go`](../../resource_trust_test.go), [`resource_restore_test.go`](../../resource_restore_test.go), [`resource_superseded_test.go`](../../resource_superseded_test.go), [`restore_test.go`](../../cli/resources/restore_test.go), [`resource_binding_test.go`](../../resource_binding_test.go) |
| Claims and starts | [`resource_claim_test.go`](../../resource_claim_test.go), [`resource_plan_test.go`](../../resource_plan_test.go), [`resources_start_test.go`](../../internal/e2e/resources_start_test.go) |
| Release and endings | [`resource_release_test.go`](../../resource_release_test.go), [`resources_release_test.go`](../../internal/e2e/resources_release_test.go) |
| Undeclared resources, missing drivers, lost answers, a store clock that steps back | [`resource_undeclared_test.go`](../../resource_undeclared_test.go), [`resources_undeclared_test.go`](../../internal/e2e/resources_undeclared_test.go) |
| Held resources without a loop | [`resource_loopless_test.go`](../../resource_loopless_test.go), [`resources_loopless_test.go`](../../internal/e2e/resources_loopless_test.go) |
| Observation, parking | [`resources_watch_test.go`](../../internal/e2e/resources_watch_test.go) |
| Sweeps, their limit and refusals | [`resource_sweep_test.go`](../../resource_sweep_test.go), [`resources_sweep_test.go`](../../internal/e2e/resources_sweep_test.go) |
| The complete look, and what `loomtest` offers | [`held_lease_test.go`](../../loomtest/held_lease_test.go), [`resource_store_test.go`](../../loomtest/resource_store_test.go) |
| Operator decisions | [`resource_operate_test.go`](../../resource_operate_test.go), [`cli/resources`](../../cli/resources/run_test.go) |
| An operator beside a running service | [`operator_test.go`](../../cli/resources/operator_test.go) |
| What Podman's refusals and unstarted containers look like to Loom | [`service_test.go`](../../providers/podman/service_test.go) |
| Replayable fault schedules | [`resource_faults_test.go`](../../resource_faults_test.go) |
| Redaction | [`resources_redaction_test.go`](../../internal/e2e/resources_redaction_test.go) |

The tests in `internal/e2e` run whole controllers on a simulated clock
([`clock.go`](../../internal/faultschedule/clock.go)), and so does their store.
It moves to the next tick, retry or deadline, and only once every runner has
finished with the last one. A test that nothing happens uses `pass`, which moves
the clock past the moment and fails unless each running controller acted on every
tick up to it. Only code inside this module can set such a clock: a client from
`loom.New` runs on real time.

| Still on real time | Why |
| --- | --- |
| `TestAWatchedExitWakesTheLoop` | It measures how soon an exit reaches a look |
| `TestResourcesOnRealTime` | It proves that the real timers fire: a retried start, an observed exit and a retried stop on each store |

One pass of these tests with `-race`, on one machine (32 threads, WSL2, shared
with other work, 2026-12-24):

| | Wall | CPU (user + system) |
| --- | --- | --- |
| On real time | 138.8 s | 299.3 s |
| On the simulated clock, with `TestResourcesOnRealTime` added | 63.1 s | 191.6 s |

Without `-race` a pass on the simulated clock took 28 s, and 12 s of CPU.

[The measurements](../measurements/held-resources.md) have the commands, the
environment, the raw output and what is missing. They simulate the backend.

## What is not proven yet

These are open until the release gate, R18 in the
[backlog](../../specs/loom-held-resources.harn.md), is passed:

| Gate | Evidence so far | Outstanding |
| --- | --- | --- |
| Processes on Linux | `TestResourceProcessLifecycle` passed with real processes on one host (WSL2) | A run on the release candidate |
| Processes on macOS | The package's tests passed on macOS 27.2.1, arm64, on commit 74cfd06 ([README](../../providers/proc/README.md#tests)) | A run on the release candidate |
| Podman | `TestPodmanIntegration` passed once, on a disposable rootless Podman 4.9.3. Everything else used a fake server | A run on the release candidate. Podman 5 and rootful Podman were not run |
| Mesh | **None.** Its spike has not been ported, so no saving in phases or time is claimed | The port on a Mesh branch, its ten scenarios, and a controller killed with `SIGKILL` and upgraded during a running job |
| Scale | See [Limits](#limits) | 10,000 held attempts within one interval on SQLite, and on PostgreSQL with fsync on |
| Runbook on PostgreSQL | None | A run |
| Both full test suites | Not claimed here | A run of each on the release candidate |

## Not in this version

[Spec §13](../../specs/loom-held-resources.md) defers these. None exists, and no
setting turns one on:

- readiness apart from liveness;
- declared dependencies between resources, and starts or releases in their
  order. Releases go in reverse order of opening, and starts have no order;
- a maximum lifetime of a resource, or of one whose loop is parked;
- handing a live resource to another loop;
- quotas and capacity summaries for supervisors;
- slow starts of remote VMs, or allocating cloud resources.
