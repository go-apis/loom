---
title: "ADR 0021 — a loop holds its resources"
status: accepted
date: 2026-12-24
summary: "A loop commits intent to hold, restart or release a named external resource. Loom reconciles it after commit. Only a driver that can prove ownership and safe replay may retry an uncertain start. A lost observation is not a death."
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

The [spec](../../specs/loom-held-resources.md) defines the protocol and tests;
the [Harn backlog](../../specs/loom-held-resources.harn.md) orders the work.
The design is accepted for implementation, not released. The goal is **one owned resource per
attempt**, not exactly one driver call or exactly-once execution of a job.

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

2. **The loop decides; Loom records and reconciles.** `Hold`, `Restart` and
   `Release` record intent during a look, like `AskAgent`. Commit each intent
   with the turn's commands. On rollback nothing starts or stops. Only after
   commit does a runner claim the row and call a driver, outside the database
   transaction. A sweep resumes unfinished work after a crash. A repeated
   `Hold` is not an instruction to replace a dead or uncertain resource.

3. **An attempt has one identity across controller restarts.** Derive its
   external name from the installation, service, aggregate, **namespace**,
   full instance UUID, resource, attempt and store incarnation. Keep ownership metadata and a
   spec digest with the external object. A display prefix, PID or resource
   name alone never proves ownership. An independent installation sharing a
   backend must not adopt or remove this one's work. A restore must reconcile
   the inventory before resuming writes.

4. **Recovery depends on the driver.** `Config.ResourceDrivers` registers
   drivers implementing `Start`, `Find`, `Alive`, `Stop`, `List`, `Local`
   and an explicit replay capability (spec §3). Core imports none. A driver
   that atomically creates or adopts by durable identity may retry the same
   attempt. A process spawn followed by a PID file is **not** atomic. If a
   launch may have happened and the driver cannot settle that outcome, mark
   it `unknown`, notify the owner and reconcile; never start a replacement on
   a guess. An exited job must not run again just because its handle vanished.

   Claims have an owner, unique token, increasing epoch and deadline. A
   stale completion cannot change the current row. Database fencing cannot
   cancel external work: reconcile a late start against the latest intent.
   Release and restart must wait for proof that the old attempt is stopped
   and cannot appear later. A new name alone does not provide that proof.

5. **Observations aren't decisions.** `Looking.Resources` reports current
   attempts. `ResourceNotes` survive failed turns. Watchers wake the loop;
   periodic reconciliation covers missed notifications, including while
   parked. Probe stale observations with bounded concurrency. A driver error
   or incomplete listing means `unknown`, not `gone`. Confirmed exits carry
   exit codes when available. The loop chooses whether to report, give up or
   explicitly restart. Running does not imply application readiness.

6. **End only after cleanup.** `Release` requests a stop. `LookDone` enters
   a durable ending phase: stop in reverse acquisition order, then complete
   and send `ChildDone` once. A failed stop wakes the loop with `stop_failed`;
   an unresolved attempt remains visible and blocks completion. Parking or
   `RestartChild` does not restart or destroy external work. Parking does not
   extend an execution lease: revocation and expiry can still demand release
   outside a look. A durable barrier prevents fresh holds after administrative
   release until a trusted authority explicitly reauthorizes them. The product
   sets that policy, not the driver.

7. **Orphan cleanup is conservative.** Start in report-only mode. Even when
   explicitly enabled, require verified installation ownership, a trusted
   store, complete inventories, repeated observations and a grace period.
   Preflight the entire candidate set: above the limit stop **none**. Recheck
   each candidate before acting. An unknown installation, missing database
   history or mismatched handle calls for investigation, not bulk deletion.

8. **Local resources require one controller on their host.** SQLite is the
   first deployment. For Postgres, disabling generation handover alone does
   not establish exclusive access or host affinity. Require an explicit
   single-host deployment with an exclusive controller lock; refuse local
   drivers where this cannot be guaranteed. A remote driver can support
   handover subject to the same claim and recovery rules.

9. **Persist references, not secrets.** Validate typed driver specs before
   recording intent. Resolve credential references only at execution. Do not
   expose raw specs, handles, environment values or backend errors through
   events, notes, telemetry or the console.

## Consequences

- Mesh's lease can go from six phases to four: taken, running, reporting,
  done. The proposed saving is two `LoopSoon` hops; measure it in the port.
- Resource state and controller identity are durable, not reconstructed
  from domain events. Deletion, retention and disaster recovery must account
  for live attempts. An operator may have to resolve an uncertain launch.
- Test the protocol on both stores with `loomtest.FakeDriver`. Prove driver
  claims separately using actual processes, Podman and a Mesh controller
  killed while work continues. A fake can't establish those guarantees.
- Direct calls from a look to an external provider do not get this protocol.
  The effects journal remains the solution for one-off calls.

## Deferred decisions

Optional readiness probes, explicit dependency ordering, resource and parked
lifetimes, slow remote starts, warm handover between instances and supervisor
capacity summaries are follow-ups (spec §13). None weakens the recovery
requirements above. Release requires review of the evidence in §11 (R18);
accepting the design does not waive those checks.
