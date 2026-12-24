---
title: "ADR 0017 — a loop asks an agent through Mesh"
status: accepted
date: 2026-11-17
summary: A @loop aggregate declares `agent <name> { kind, deadline }`; its look asks, loom records the request in loom_agents, offers one Mesh job under an idempotency key, waits on mesh until the deadline, and settles the request from Mesh's signed job.ended hook or expires it, so the look reads the outcome with LookingAt(ctx).Agent(name).
---

# ADR 0017 — a loop asks an agent through Mesh

## Context

Mesh runs AI agent sessions as jobs. A product offers a job of a kind it
publishes (`POST /v1/jobs`, with an idempotency key), and Mesh reports
each change to the job on a hook signed with the product's secret
(`X-Mesh-Signature: sha256=<hex HMAC-SHA256 of the body>`), each body a
feed entry with a `seq`, an `event` and, on `job.ended`, an `outcome`.
runsheet does this by hand: a client, a hook handler that verifies and
dedupes, an aggregate per job, and a sweeper for jobs that never come
back. A loom service whose loop wants an agent's judgement would write
all of it again.

A `@loop` aggregate already has what the step needs: a look that
decides, waits with an owner and a deadline (ADR 0012), and approvals,
which are the same shape for a person (a record plus a wait).

## Decision

- **The schema declares the step on the aggregate**, beside `deadline`
  and `upload`:

  ```
  aggregate Ticket @loop {
    ...
    agent triage { kind: "triage", deadline: 30m }
  }
  ```

  Inside the aggregate block, not a top-level `agent triage on Ticket`,
  because the step belongs to one aggregate's look and the other
  per-aggregate loop declarations (`deadline`, `@supervised_by`) live
  there. `{ key: value }` is the form `kind` and `deadline` read best in,
  and leaves room for more keys. Both are required; an agent on an
  aggregate that is not `@loop` is refused, as is an unknown key, an
  empty kind, a deadline that is not a duration, and a name declared
  twice.
- **A look asks; loom records, offers and waits.** The generated
  `Ask<Aggregate><Agent>(ctx, loom.AgentAsk)` (or `loom.AskAgent`)
  notes the ask. After a look that did not fail, the runner writes the
  request to `loom_agents` (one row per instance and agent: status
  `requested`, attempt, the ask, the effective deadline), starts the
  wait `agent:<name>` owned by `mesh`, and offers the job. The record is
  the recorded fact, as `loom_approvals` is for approvals; no domain
  event is invented on the service's aggregate.
- **Exactly one job, by the idempotency key.** The key is
  `loom/<service>/<aggregate>/<namespace>/<id>/<agent>/<attempt>`
  (hashed past Mesh's 200 characters). An ask while the request is open
  changes nothing, so a level-triggered look may ask on every look. An
  open request with no job id is eligible for another offer when its
  recorded retry time arrives. After three attempts the loop probes every
  30 seconds when runnable, up to the original deadline. Every offer uses
  the same key, so a lost answer converges on the same job. The request
  row is the journal and Mesh's idempotency is the guarantee across the
  network. See [workflow recovery](../notes/workflow-recovery.md) for
  failure classes and inspection.
- **The hook settles; the deadline expires.** `Client.MeshHook`
  verifies the signature under `Config.MeshHookSecret` (401), requires a
  feed entry (400), and reads `job.refs.loom`, which loom put on the
  offer, to find the request. `job.ended` with end `finished` records
  `finished`, any other nonempty end `failed`, with Mesh's outcome. The wait ends
  and the next look is now. Only an open request of the same attempt is
  settled, so a retried or replayed hook settles once. A late result
  cannot settle an expired request. `job.confirm` asks are answered `run` while
  the request is open and `cancel` after. At the deadline the runner
  marks an open request `expired` and cancels its job before the look
  that is told the wait expired. `graphql.MeshHooks` routes hooks among
  several services by `refs.loom.service`, so services stay private.
- **Timed requests add independent operation limits.** With
  `AgentAsk.Timeouts`, the store clock at opening anchors the ask, queue and
  SDL deadlines, and the first attempt's overall budget. Retries inherit the
  absolute overall deadline. The first signed `job.taken` records start.
  If the new deadline needs a wait that is gone, the hook returns HTTP 200
  and rolls back the start so Mesh can deliver later hooks.
  The product can also report start, heartbeat and meaningful progress
  through `Client.ObserveAgent`. The earliest limit owns the managed wait.
  The look reconciles updated agent deadlines after the claim.
  The SDL deadline reports `declared_deadline`. Elapsed durations on expiry
  stop at the deadline. A late `job.ended` with a nonempty end can confirm
  termination while retaining the recorded timeout, including unfamiliar end
  values. After a rollback, an older runner's ask can leave prior timing in
  the row. An ask without timeouts uses its stored deadline and untimed
  cancellation behavior. A late signed end records proof of termination for
  that attempt without advancing the look schedule.
  See [operation timing](../notes/workflow-recovery.md#bounding-an-agent-operation).
- **The product identifies distinct operations.** A higher `AgentAsk.Operation`
  starts a separate operation after the current attempt has settled and any
  expired job's termination is resolved. This applies when the earlier timing
  budget is exhausted. On a numbered operation, the same number or zero
  follows the current operation. A valid finish closes it, and a later ask
  with the same number, zero or an older number does nothing. Zero on an
  unnumbered agent keeps the original ask behavior. Loom stores the number
  in the ask on the existing row. Mesh refs, path keys and attempt-based
  idempotency keys retain their original format.
- **Mesh is an interface.** `loom.Mesh` (`OfferJob`, `CancelJob`) is
  `mesh.HTTPClient` against Mesh, following its API as the mesh-api project
  declares it, and runsheet's client implements it (`external/meshv1`), or
  `mesh.Fake` in tests, which converges on the key as Mesh does and posts
  signed hooks. `loomtest.LoopScenario.Mesh` and `AgentAnswered` test a
  look's agent decisions with no database. Clock-driven scenarios compare
  the fake's recorded end time with the request deadline, even when the
  next look is at the deadline. The fake outcome is read at that look and
  does not schedule an earlier turn. Explicit `Look(at)` uses its supplied
  time for delivery. The runtime's hook can wake a look and checks the
  store clock at settlement.

## Consequences

- A service that asks agents sets `Config.Mesh`, `Config.MeshTenant`
  (or a tenant per ask) and `Config.MeshHookSecret`, and mounts the
  hook at its catalogue's `hooks.jobs` URL. Publishing the catalogue and
  setting the hook secret stay the product's own steps.
- The feed (`GET /v1/jobs/changes`) is not read: a hook Mesh gives up on
  leaves the request open until its deadline expires it. A catch-up
  reader is the next step if that proves too slow.
- One open request per agent per instance: a look that wants two
  answers of one kind at once declares two agents.
- Asking a settled agent again can start a new attempt and job. Read the
  outcome before asking again. Timed retries share the original overall
  deadline and require terminal evidence or definite non-acceptance after
  expiry. After a provider finish with a valid non-null JSON result, the
  next ask can start new work with its own limits or run untimed. Products
  still validate the result and decide when to ask.
- `TestALoopAsksAnAgentThroughMesh`, `TestAnAgentThatNeverAnswersExpires`
  and `TestTheMeshHookRefusesWhatIsNotAFeedEntry` (internal/e2e),
  `TestALookAsksAnAgentAndDecidesOnItsAnswer` and
  `TestALookDecidesFromARecordedAgentOutcome` (loomtest), and the
  `sdl`, `gen` and `mesh` tests hold this.
