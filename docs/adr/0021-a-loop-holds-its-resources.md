---
title: "ADR 0021 — a loop holds its resources"
status: proposed
date: 2026-12-24
summary: "An @loop aggregate declares the long-running things outside the process it owns (`resource pod { driver: \"podman\" }`). In a look, loom.Hold, loom.Restart and loom.Release record intent as AskAgent does. The turn writes the row, and after commit the runtime starts the resource under a name derived from the instance, so a crash never starts a second one. Loom checks held resources before each look and tells the loop what died (Looking.Resources, ResourceNotes). It stops orphans its table does not account for, and releases whatever a finished loop still holds in reverse order. Drivers are a small Go interface; Loom ships proc and podman drivers under providers/, and its core imports neither."
---

# ADR 0021 — a loop holds its resources

## Context

A `@loop` aggregate ([ADR 0012](0012-a-loop-is-declared-per-aggregate-and-a-wait-is-built-in.md))
often looks after something that runs outside the process and outlives
it. Examples are a container a job runs in, a helper process beside it,
or a VM rented for burst capacity. Supervision (`@supervised_by`,
`RestartChild`, `ChildNote`) lets the loop itself be restarted. Nothing
in Loom knows about what the loop started.

A supervision spike for Mesh's node had a `Lease` loop supervised by a
`Node` loop, each lease owning a pod, on the SQLite store
([ADR 0020](0020-a-sqlite-store-for-one-process.md)). It passed every
scenario, including a controller restart that must neither restart live
work nor start a pod twice. About half of its look code, though, was
bookkeeping that every loop owning an outside process would write again:

1. **Intent before action.** The lease recorded `IntendPod("lease-<id>")`
   as an event before starting anything. A crash between "started it" and
   "recorded it" would otherwise leave a pod nobody knows about.
2. **Start or find.** Starting had to look up the pod by name first, so a
   restarted controller found the running pod instead of starting another.
3. **Confirm.** A second event, `PodConfirmed`, recorded that it was up.
4. **Liveness.** Every look asked whether the pod was alive, and failed
   the look if it was not.
5. **Orphans.** The parent `Node` loop listed every pod on the machine and
   removed those whose lease was missing, finished, or named another pod.
6. **Release.** The lease removed its pod in a `stopping` phase before
   ending.

Two of the lease's six phases, `preparing` and `stopping`, existed only
for this. Each phase costs at least one look, roughly a second apart
(`LoopSoon`). Each step is also a place to get the order subtly wrong,
such as recording the pod after starting it, or removing an orphan that
was merely between intent and start.

The effects journal (`Once`, `Config.Reconcile`) settles a call that
happens once. A held resource is different: it stays out there, it can
die on its own, and someone has to stop it.

## Decision

The detailed design is [the spec](../../specs/loom-held-resources.md).

1. **A `@loop` aggregate declares the resources it holds**, as it declares an agent
   ([ADR 0017](0017-a-loop-asks-an-agent-through-mesh.md)):

   ```
   aggregate Lease @loop @supervised_by(Node, node_id) {
     resource pod    { driver: "podman", start_timeout: 2m, stop_timeout: 30s }
     resource egress { driver: "proc" }
     state { ... }
   }
   ```

   A resource is valid only on a `@loop` aggregate, because only a loop has a look to hold it
   from. "Process" already means a reactor in Loom, so the noun is resource, and what talks to
   the outside world is a **driver**.

2. **A driver is a small Go interface that the service registers.**

   ```go
   type ResourceDriver interface {
       Start(ctx context.Context, name string, spec json.RawMessage) (ResourceHandle, error) // safe to repeat for a name
       Find(ctx context.Context, name string) (ResourceHandle, bool, error)
       Alive(ctx context.Context, h ResourceHandle) (ResourceStatus, error) // running, exited(code), gone
       Stop(ctx context.Context, h ResourceHandle) error                    // nil if already gone
       List(ctx context.Context, prefix string) ([]ResourceHandle, error)
       Local() bool
   }
   ```

   Registration is `Config.ResourceDrivers["podman"] = ...`. `New` refuses a schema whose
   driver is not registered. Loom's core imports no driver. `providers/proc` and
   `providers/podman` sit beside the existing providers, and `loomtest` ships a fake one that
   tests can kill, wedge or lose a resource in.

3. **A look says what it wants; the runtime acts after the turn commits.** `loom.Hold(ctx,
   "pod", spec)`, `loom.Restart` and `loom.Release` work as `AskAgent` does: they record intent,
   and no driver call happens inside a look.

   The turn's transaction writes the row (`loom_resources`: instance, name, attempt, driver,
   spec, status `requested`) along with the look's commands. After commit, the runtime claims
   the row and calls `Start` under a name derived from the instance, not chosen by the look:
   `loom-<service>-<aggregate>-<id>-<resource>-<attempt>`.

   **Why nothing starts twice:**
   - the row exists before any `Start`;
   - one claim at a time;
   - `Start` is idempotent by name.

   A crash at any point ends in another `Start` for the same name, which returns the existing
   resource. No call is ever "in doubt" the way an effect can be.

   The spec is stored in that table, never in the event log, so a crash between the turn and
   `Start` can still start it. A spec names secrets and never holds them. Hold does nothing
   while the current attempt is requested, starting or running.

4. **Loom checks held resources before each look and tells the loop
   what died.** Before running a look, the runner calls `Alive` on each
   of the instance's held resources. `Looking` gains:
   - `Resources`: each held resource as it stands;
   - `ResourceNotes`: what changed since the last successful look
     (`exited` with a code, or `gone`).

   A driver may also implement `Watch`. Its exits
   then wake the loop as an event does (`LoopSoon`) instead of waiting
   for the next look.

   Loom does not restart a dead resource by itself. The loop decides,
   just as a parent decides about a parked child:
   - report the result, as a finished job does;
   - give up;
   - start it again with `Restart`, which stops the old attempt before
     starting the next. The new attempt gets a new name, so it never
     collides with a dead one still being removed.

5. **`loom.Release` stops a resource, and a finished loop releases what
   it still holds.** `Release(ctx, "pod")` marks the row `stopping`,
   calls `Stop`, and then marks it `released`. When a look calls
   `LookDone`, Loom releases every resource the instance still holds,
   in the reverse of the order they were taken. The loop is not looked
   at while that happens, and is done once the last resource is released.
   A `Stop` that keeps failing brings the loop back with a `stop_failed`
   note, so it can retry or let failures park it where a person sees it.

6. **Loom stops orphans.** On `Start`, and then every `LoopEvery`, the
   runner calls `List` on each driver with the service's prefix. It
   stops anything that matches either case:
   - no row in `loom_resources` has that name;
   - the row's instance is done, or the row was released.

   It never touches names outside its own prefix. Because the row is
   written before `Start`, a resource between intent and start always has
   a row and is never mistaken for an orphan.

7. **Supervision keeps resources where they are.** A parked loop keeps
   holding what it holds: parking stops the looks, not the work. Liveness
   is still checked, and its notes wait for the next successful look.
   `RestartChild` therefore finds the child's resources running. This is
   the property a job runner needs: the controller can die, be upgraded or
   be parked, and the job keeps going.

8. **A local driver needs a single process.** A driver declares
   `Local() bool`. A pod on one machine cannot be found from another, so
   `Client.Start` refuses a local driver when a generation election is
   on. That leaves the SQLite store, or Postgres with a negative
   `Config.Generation`. Remote drivers, such as a cloud VM, have no
   such limit.

## Consequences

- The spike's lease goes from six phases to four: taken, running,
  reporting, done. `IntendPod`, `ConfirmPod`, the `stopping` phase and
  the parent's orphan sweep are deleted. Each lease saves two `LoopSoon`
  hops.
- The crash-safety tests now test Loom rather than each service. These
  are: a new controller carries on without restarting live work, never
  starts a pod twice, and removes an orphan while keeping an owned one.
  Loom's own suite runs them against the `loomtest` fake driver, on
  both stores.
- One new table, `loom_resources`. It has a column per field of the record and
  an index on (service prefix, name) for the orphan sweep. Released rows
  are archived with the instance under the retention notes.
- A look must not start outside resources by itself if it wants these
  guarantees. Nothing stops it doing so, just as nothing stops a reaction
  calling out without `Once`.
- Liveness costs one `Alive` call per held resource per look. Drivers
  that can push exits, as podman's event stream can, should implement
  `Watch`. Polling is the floor, not the plan.

## Open questions

- **Holding across instances.** Can a resource move from one loop to
  another, such as a warm pod handed to the next lease? Not in this
  decision. A hand-over would need the row to change owner in
  one transaction with an event on each side.
- **Children's resources in `Looking`.** Should a supervisor see its
  children's resources in `Children`? It would let a node report
  capacity without its own bookkeeping, but it widens what a parent's
  look reads.
- **Slow starts.** Starting a VM takes minutes. `Start` could return a
  pending handle that `Alive` later reports as running. Settle this with
  the first remote driver.
