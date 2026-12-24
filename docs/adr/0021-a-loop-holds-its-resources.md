---
title: "ADR 0021 — a loop holds its resources"
status: proposed
date: 2026-12-24
summary: "An @loop aggregate declares the long-running things outside the process it owns (`holds pod: Pod`, with `resource Pod @provider(podman)`). In a look, loom.Hold starts one or finds the one already running, and loom.Release stops it. Loom journals the intent before Start under a name derived from the instance, so a crash never starts a second one. It checks the held resources before each look and tells the loop what died (Looking.Resources, ResourceNotes). It stops orphans its journal does not account for, and releases whatever a finished loop still holds in reverse order. Providers are a small Go interface that the service supplies; Loom's core gains no podman or process code."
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

1. **The schema declares a resource kind and who holds one.**

   ```
   resource Pod @provider(podman)
   resource Process @provider(process)

   aggregate Lease @loop @supervised_by(Node, node_id) {
     holds pod: Pod
     holds egress: Process
     state { ... }
   }
   ```

   `holds` is valid only on a `@loop` aggregate, because only a loop has
   a look to hold from. A resource's spec (an image, a command, limits) is
   a Go value the provider defines and the look passes in. The event log
   never stores it: what to run is the look's business, and whether it is
   running is the journal's.

2. **A provider is a small Go interface that the service registers.**

   ```go
   type Provider interface {
       // Start starts the named resource. It must be safe to call again
       // for a name already started: it returns that one.
       Start(ctx context.Context, name string, spec any) (Handle, error)
       Find(ctx context.Context, name string) (Handle, bool, error)
       Alive(ctx context.Context, h Handle) (Status, error) // Running, Exited{Code}, Gone
       Stop(ctx context.Context, h Handle) error            // nil if already gone
       List(ctx context.Context, prefix string) ([]Handle, error)
   }
   ```

   Registration is `Config.Providers["podman"] = ...`. `loom generate`
   checks that every `@provider` named in the schema is a key the
   generated registry expects. `Client.Start` refuses a schema whose
   provider is not registered. Loom's core ships no provider. `loomtest`
   ships a fake one that tests can kill, wedge or lose a resource in.

3. **`loom.Hold` starts or finds, and never starts twice.**

   ```go
   pod, err := loom.Hold(ctx, "pod", podSpec)
   ```

   The name is derived from the instance, not chosen by the look:
   `<service>-<aggregate>-<id>-<field>-<incarnation>`. Hold writes the
   journal row (`loom_resources`: instance, field, provider, name,
   incarnation, state `starting`) in its own transaction **before**
   calling `Start`. When `Start` returns, it settles the row to `held`
   with the handle. After a crash a row can be left `starting`. The next
   Hold calls `Find` for that name: found means held, not found means
   start it.

   No call is ever "in doubt" the way an effect can be, because the
   provider can always be asked about the name. A look that calls Hold
   for a field already held gets the handle back without calling the
   provider.

4. **Loom checks held resources before each look and tells the loop
   what died.** Before running a look, the runner calls `Alive` on each
   of the instance's held resources. `Looking` gains:
   - `Resources`: each held resource as it stands;
   - `ResourceNotes`: what changed since the last successful look
     (`exited` with a code, or `gone`).

   A provider may also implement `Watch(ctx) <-chan Handle`. Its exits
   then wake the loop as an event does (`LoopSoon`) instead of waiting
   for the next look.

   Loom does not restart a dead resource by itself. The loop decides,
   just as a parent decides about a parked child:
   - report the result, as a finished job does;
   - give up;
   - start it again with `Release` then `Hold`. The new incarnation gets
     a new name, so it never collides with a dead one still being
     removed.

5. **`loom.Release` stops a resource, and a finished loop releases what
   it still holds.** `Release(ctx, "pod")` marks the row `stopping`,
   calls `Stop`, and then marks it `released`. When a look calls
   `LookDone`, Loom releases every resource the instance still holds,
   in the reverse of the order they were taken. A failed `Stop` fails
   the look, which counts towards parking like any other failure. An
   instance is not done while it still holds something.

6. **Loom stops orphans.** On `Start`, and then every `LoopEvery`, the
   runner calls `List` on each provider with the service's prefix. It
   stops anything that matches either case:
   - no journal row has that name;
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

8. **A local provider needs a single process.** A provider declares
   `Local() bool`. A pod on one machine cannot be found from another, so
   `Client.Start` refuses a local provider when a generation election is
   on. That leaves the SQLite store, or Postgres with a negative
   `Config.Generation`. Remote providers, such as a cloud VM, have no
   such limit.

## Consequences

- The spike's lease goes from six phases to four: taken, running,
  reporting, done. `IntendPod`, `ConfirmPod`, the `stopping` phase and
  the parent's orphan sweep are deleted. Each lease saves two `LoopSoon`
  hops.
- The crash-safety tests now test Loom rather than each service. These
  are: a new controller carries on without restarting live work, never
  starts a pod twice, and removes an orphan while keeping an owned one.
  Loom's own suite runs them against the `loomtest` fake provider, on
  both stores.
- One new table, `loom_resources`. It has a column per journal field and
  an index on (service prefix, name) for the orphan sweep. Released rows
  are archived with the instance under the retention notes.
- A look must not start outside resources by itself if it wants these
  guarantees. Nothing stops it doing so, just as nothing stops a reaction
  calling out without `Once`.
- Liveness costs one `Alive` call per held resource per look. Providers
  that can push exits, as podman's event stream can, should implement
  `Watch`. Polling is the floor, not the plan.

## Open questions

- **Holding across instances.** Can a resource move from one loop to
  another, such as a warm pod handed to the next lease? Not in this
  decision. A hand-over would need the journal row to change owner in
  one transaction with an event on each side.
- **Children's resources in `Looking`.** Should a supervisor see its
  children's resources in `Children`? It would let a node report
  capacity without its own bookkeeping, but it widens what a parent's
  look reads.
- **Slow starts.** Starting a VM takes minutes. `Start` could return a
  pending handle that `Alive` later reports as running, rather than
  blocking a look. Settle this with the first remote provider.
- **Shipping a process provider.** An OS-process provider is small and
  generic: start under a process group, find by a name in a pidfile,
  stop with a signal then a kill. It may belong in a `loom/providers`
  module, outside the core.
