# Loom backlog: workflows, check groups and signed evidence

Unchecked items are proposals, not shipped APIs. Start with W01–W03. The first
milestone is a repair that survives a restart, not a new workflow engine.
Use the IDs in PRs. Tick a box only after the change lands; link the PR and
its test or measurement here. Dependencies below are prerequisites, not a
requirement to finish a whole priority level before starting the next one.

**Boundary:** Loom owns durable state, deadlines, delivery, evidence contracts
and verification primitives. Products own the workflow, required checks,
severity, permissions and release decision. Execution providers own scheduling
and job delivery. A group is a set of operations, not a worker or a job.
A single job can supply several results; one group can span many jobs.

**Implementation choice:** extend Loom's existing event log, `@loop` turns,
waits, effects and timers. Temporal was a research reference only. Do not add
its SDK, service or workflow programming model. Every unfinished transition
must leave a durable next action or a visible hold with an owner and deadline.

## First acceptance scenario

Use synthetic data. Pin a plan to a tenant, item, candidate A and policy revision.
Show **Build** as a heading just like **Quality**, never as a single opaque job.

```text
Build          3/3 passed
  Compile                  passed
  Unit tests               passed
  Integration tests        passed
Review         1/1 passed
  Independent review       passed
Quality        1/3 passed · 2 blocking findings
  Compatibility            passed
  Performance              high
  Reliability              critical
Evidence       1/1 passed
  Verify signed results    passed
Integration    0/1 waiting
  Validate merge candidate  blocked
```

1. Deliver the two blocking results concurrently, duplicate one, drop the
   completion notification and fail the PR comment. Restart after persisting
   a result but before acting. Expect **one** repair for A with both findings,
   zero integrations and no lost wait. A verified result can describe a failure.
2. Start B. A late success for A, a missing final report for B and an expired
   lease must not make B eligible. Recover just the interrupted work. After
   fresh required evidence for B, expect one integration decision for B.
3. Repeat without recovery. Expect a visible hold with an owner, reason and
   next action, never an endless retry. Repeat with non-build group names and
   a read-only investigation to prove the runtime has no delivery policy.

Run this as a `loomtest` fixture. Separately prove the real delivery, signing
and GitHub boundaries in the consuming products; a fake cannot prove those.

## P0 — keep unfinished work recoverable

Build on [loops and waits](../adr/0012-a-loop-is-declared-per-aggregate-and-a-wait-is-built-in.md),
[effects](../../effects.go) and [agent requests](../../agent.go). See [workflow recovery](workflow-recovery.md) for the current guarantees.

- [x] **W01 — Fence loop completion and bound claims.** Reclaim a lease during a
  batch. The old worker cannot delete a wait, overwrite a deadline or record a
  failure. Claim at most the batch limit. Drain the remainder after restart.
- [x] **W02 — Commit requests with their waits** (W01). Lose ownership between
  asking and saving. Agent and approval requests have a deadline in the same
  transaction or neither survives. No offer before commit. Race reply vs expiry.
- [x] **W03 — Bound slow turns** (W01). Exercise a stalled callback and ownership
  transfer. Cancel ahead of expiry, fence late writes even if cancellation is
  ignored, and move long work outside the lease. Demonstrate progress or parking.
- [x] **W04 — Durable wake and inbox** (W01). Persist before acknowledging;
  deduplicate by namespace, source and delivery ID. Coalesce 1,000 wakes, keep
  one arriving mid-turn, never defer an earlier deadline. Drop all notifications
  and show timer recovery. Test early delivery, reordering and cursor replay.
  [Child-to-parent handoff](temporal-lessons.md): [regressions](../../workflow_handoff_test.go)
  cover both stores. See the W04 PR below for the reverse handoff and inbox tests.
- [x] **W05 — Reconcile uncertain external effects.** Document where `Once`
  suffices. Persist intent and a stable provider key. Lose an acceptance reply,
  restart and reconcile by key before retrying. If remote state is unknowable,
  surface uncertainty, not a blind resubmission. Isolate notification retries.
- [x] **W06 — Classify failures and bound retries** (W05). Separate work,
  infrastructure, capacity, dependency, permission, cancellation and invalid
  results. Carry code, retry time and remedy. Test hung jobs, malformed or absent
  finalization, rejection, cancellation races and exhausted budgets. The product
  decides which failures count as repair attempts.
- [x] **W07 — Make stalled work inspectable** (W01–W03). Finish loop status and
  scoped inspection: ready, leased, expired, failing, parked, oldest due, next
  action, owner and deadline. Distinguish worker from accountable owner. Test
  missing metadata, authorised resume, restart, tenant isolation and CLI output.
- [x] **W08 — Operation timeouts and progress** (W06, W07). Track queue age,
  attempt runtime, heartbeat silence, time since meaningful progress and an
  overall deadline across retries. Expose which limit fired and why. Simulate
  no eligible worker and a worker renewing a lease on a frozen step. Neither
  may duplicate the job or reset the overall deadline. Products define progress.

## P1 — durable operations and grouped checks

- [x] **G01 — Freeze an operation plan** (W02). Version group and child IDs,
  dependencies, required/advisory flags, input digest, deadlines and policy.
  Reject cycles, duplicate IDs and accidental empty requirements. Renaming a
  heading or changing tomorrow's policy cannot change an active plan.
- [x] **G02 — Dispatch and join children** (G01, W04–W06). Limit concurrency,
  recover unstarted work, deduplicate finishes by operation and attempt and
  commit one parent transition. Run 100 children out of order across a restart.
  Give unfinished children an explicit policy when the parent closes: cancel,
  wait within a deadline or transfer to a named owner. Test each across restart
  and prove a failed child can retry alone.
- [x] **G03 — Define group outcomes** (G02). Start with all-required and
  all-settled. Test optional, cancelled, missing, skipped and superseded results.
  A skipped required check is not success. Add any, quorum and fail-fast only
  with explicit late-result and cancellation tests; never waive a required gate.
  A blocking verdict must stand even while sibling cancellation is pending.
- [x] **G04 — Repair once per rejected candidate** (G03). Implement the first
  scenario as a product policy fixture, not a severity enum in Loom. Persist a
  unique repair obligation per item and revision. Append late findings to it;
  prevent duplicate builds, unchanged fixes and stale approvals.
- [x] **G05 — Grouped read model** (G03, W07). Expose headings, child progress,
  outcomes, attempts, elapsed wall time, evidence references and blocking reasons.
  Rebuild from history and compare with live reads after concurrent completions.
  A GitHub-style summary and a nested view must agree. Don't sum parallel durations.
- [x] **G06 — Human intervention** (G03, W02). Pause, resume, cancel or retry a
  child with actor, reason and expected version. Race an operator action against
  timeout and completion. Keep one outcome and an audit trail; never edit history.
- [x] **G07 — Incremental reads for typed projections** (independent). Extend
  [projection paging](projection-paging.md) to eligible [typed entities](typed.md).
  Prove full-read parity for inserts, updates, deletes, concurrent windows and
  rebuilds, including stale cursors, namespace isolation and policy changes.
  Keep aggregate mirrors separate. G05 must work without this optimisation.

## P1 — workflow evolution, messaging and operations

- [x] **W09 — Workflow definition versioning and migration** (G01, T04a). Record
  the decision version with the frozen plan. Resume a pre-upgrade fixture on
  compatible code, or require a versioned migration with an audit trail. Compare
  next commands, deadlines and repair IDs on upgrade and rollback. If no handler
  is compatible, hold visibly rather than silently changing the plan.
  [ADR 0022](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md)
  has the design, accepted on 2026-12-26. V01–V10 are built, and V10 is T04b.
  See the [guide](workflow-versions.md) and the
  [acceptance](../measurements/workflow-versions/README.md).
- [ ] **W10 — Signals and authorised start on signal** (W04). Route a durable
  observation to a running instance. Only explicitly authorised signal types
  may create an instance atomically with its first observation. Race two initial
  alerts for one incident: start once and retain both distinct observations.
  Reject cross-tenant delivery; a late callback must not revive closed work.
- [ ] **W11 — Durable cross-product operations** (W05, W08). Build on `Once`
  and reconciliation. Persist the operation ID, remote reference, status and
  receipt. Distinguish cancellation requested from confirmed. Test a lost
  acceptance reply, missed completion and cancellation racing completion across
  restart. Require one logical outcome without a shared product database.
- [ ] **W13 — Workflow timeline and operator console** (W07, G05, G06). Show
  grouped attempts, elapsed times, current wait, last progress, next action and
  evidence links in Loom's existing console. Explain a stalled operation from
  recorded state without a model or live provider. Verify tenant scoping, read-only
  inspection, redaction and audited, version-checked operator actions.

## P1 — prove recovery and measure cost

- [x] **T01 — Reproducible fault schedules** (W01–W06). Extend [loomtest](../../loomtest/)
  with controlled time, competing claimants, restart points and dropped, delayed,
  duplicated or reordered messages. Print the seed and trace; replay a failing
  schedule with the same outcome. Run the existing single-stage cases first.
- [x] **T02 — Group and provider conformance** (G04, T01). Exercise crash before
  send, accepted-but-unacknowledged, stuck job, lost finish, conflicting finish,
  old lease, version skew and feed replay. Test multiple groups on both stores.
  Count expected vs executed cases. Assert no orphan, duplicate decision or
  cross-namespace effect. Keep real provider compatibility tests separate.
- [x] **T03 — Workflow scale baseline** (G05, T01). Measure 5/20/100 children,
  10,000 active instances, duplicate bursts, competing PostgreSQL workers,
  backlog drain after restart and status reads. Compare with the single-turn
  baseline. Report throughput, p50/p95/p99 wake latency, allocations, database
  writes per transition and oldest due age. Assert final counts before timing claims.
- [x] **T04a — Isolated replay** (W05, T01). The first part of T04, before W09.
  Extend [fork and compare](../adr/0018-a-run-is-forked-and-re-run-from-a-step.md)
  with explicit isolation for unrecorded calls. Load a recorded instance into an
  empty store and prove zero live submits, notifications or deployments.
  See [replay a captured instance](instance-replay.md).
- [x] **T04b — Compare policy revisions** (T04a, W09). The rest of T04, which is
  done with it. Replay a finished operation with another policy revision on the
  same permitted fixture. List each child whose next command differs, and
  dispatch nothing. See
  [compare two policy revisions](instance-replay.md#compare-two-policy-revisions).

## P2 — recurring workflows

- [ ] **W12 — Schedule overlap, catch-up and backfill** (G02, T01). Keep
  [current tick behaviour](../../schedules.go) by default. For long operations
  support skipping overlap or buffering one run, a bounded catch-up window and
  explicit backfill. Advance the clock through three missed ticks and a restart;
  verify exact run counts per policy and deduplicate repeated backfill requests.

## P2 — evidence and optional signing

- [ ] **E01 — Versioned evidence record** (G01). Bind immutable subjects, check,
  attempt, policy, producer, execution environment, outcome and artifact digests.
  Reference tests, benchmark samples, screenshots, traces and independent verdicts
  rather than embedding them. Reject wrong tenant, candidate, producer or revision;
  distinguish no checks run from passed. Preserve failed and interrupted attempts.
- [ ] **E02 — Attestation contracts** (E01). Separate signed statements, bundles
  and verification results from the [audit export signer](../../export.go).
  Define expected identity, issuer, subject and statement type. Keep existing
  Ed25519 exports readable. Show verification does not imply a passing verdict.
- [ ] **E03 — Optional Sigstore provider** (E02). Use maintained libraries and
  injected identity and trust sources. Test approved short-lived identities,
  offline bundles, pinned trust, cache expiry, root rotation and wrong identities.
  No long-lived key distribution, token persistence or core provider dependency.
  Require issuer support for each workload; ordinary service login is not approval.
- [ ] **E04 — Recover signing outages** (E03, W06). Preserve original evidence;
  distinguish unavailable, pending, invalid, untrusted and verified. Test outage,
  restart and identity expiry. Never silently upgrade local-only evidence or sign
  as a different producer. Measure local verification separately from network time.
- [ ] **E05 — Interoperability and acceptance** (E04, G04). Verify permitted
  existing producer fixtures and round-trip new bundles through the consumer.
  Test mismatched subjects and unavailable trust. Repeat the first scenario with
  real verification. Keep legacy paths until compatibility is demonstrated.
- [ ] **E06 — Signed archive receipts** (E03). Extend [archive verification](archive-verification.md)
  with opt-in batch manifests, remote read-back and a durable receipt before
  retiring hot data. Fail signing, interrupt offload and restore on a fresh store.
  Compare counts, digests and replayed state. Exercise local storage and an
  isolated object-store drill; zero checked records is not a successful restore.

## P2 — reusable agent and learning interfaces

- [ ] **A01 — Provider-independent agent contract** (W05, T01). Separate durable
  agent lifecycle from [Mesh transport](../../mesh/), including webhook handling.
  Prove submit, reconcile, cancel, expiry and replay with two implementations.
  Publish migration instructions and an import-boundary test before moving callers.
- [ ] **A02 — Bounded tool discovery** (independent). Benchmark the existing
  [MCP catalogue](../../internal/gateway/catalogue.go) before adding profiles or lazy lookup.
  Compare small and large registries for initial tokens, calls and task success.
  Enforce authorisation at discovery and execution. Session protocols stay outside Loom.
- [ ] **A03 — Purpose-scoped evidence export** (E01). Link outcomes, corrections,
  costs and source revisions. Test separate permissions for replay, reviewed
  learning, evaluation and training. Unknown provenance, withdrawn permission,
  held-out examples and ineligible derived content cannot enter training exports.
  Provide references and lineage, not automatic transcript collection or training.

## How to close an item

- Start fixes with a failing regression. Include the scenario, exact revisions,
  executed and skipped counts, result and independent review in the PR. Follow
  [repository validation rules](../../AGENTS.md). Check PostgreSQL is reachable;
  a skipped database suite is not evidence. SQLite covers one-process operation.
- Compare like-for-like samples with fixed fixtures, toolchain, resources and
  cache state. Report variance and raw results, not just the best run. Include a
  timeline or before/after view for visible behaviour. Redact sensitive evidence.
- Product work stays outside this list: UI and GitHub rules, scheduling and
  durable result delivery, identity grants, deployment policy, reviewed knowledge
  and model training. Prove those integrations separately. No proposed gate here
  changes Loom's own merge policy.

<!-- shipped:W01 -->
W01: [#280 — implementation, tests and review](https://github.com/go-apis/loom/pull/280).

<!-- shipped:W02 -->
W02: [#280 — implementation, tests and review](https://github.com/go-apis/loom/pull/280).

<!-- shipped:W03 -->
W03: [#280 — implementation, tests and review](https://github.com/go-apis/loom/pull/280).

<!-- shipped:W04 -->
W04: [#281 — implementation, tests and review](https://github.com/go-apis/loom/pull/281).

<!-- shipped:W05 -->
W05: [#282 — implementation, tests and review](https://github.com/go-apis/loom/pull/282).

<!-- shipped:W06 -->
W06: [#284 — implementation, tests and review](https://github.com/go-apis/loom/pull/284).

<!-- shipped:W07 -->
W07: [#285 — implementation, tests and review](https://github.com/go-apis/loom/pull/285).

<!-- shipped:W08 -->
W08: [#286 — implementation, tests and review](https://github.com/go-apis/loom/pull/286).

<!-- shipped:G01 -->
G01: [#287 — implementation, tests and review](https://github.com/go-apis/loom/pull/287).

<!-- shipped:G02 -->
G02: [#288 — implementation, tests and review](https://github.com/go-apis/loom/pull/288).

<!-- shipped:G03 -->
G03: [#289 — implementation, tests and review](https://github.com/go-apis/loom/pull/289).

<!-- shipped:G04 -->
G04: [#290 — implementation, tests and review](https://github.com/go-apis/loom/pull/290).

<!-- shipped:G06 -->
G06: [#292 — implementation, tests and review](https://github.com/go-apis/loom/pull/292).

<!-- shipped:G07 -->
G07: [#293 — implementation, tests and review](https://github.com/go-apis/loom/pull/293).

<!-- shipped:G05 -->
G05: [#291 — implementation, tests and review](https://github.com/go-apis/loom/pull/291).

<!-- shipped:T01 -->
T01: [#295 — implementation, tests and review](https://github.com/go-apis/loom/pull/295).

<!-- shipped:T02 -->
T02: [#297 — implementation, tests and review](https://github.com/go-apis/loom/pull/297).

<!-- shipped:T03 -->
T03: [results](../measurements/workflow-scale.md), [tests](../../workflow_t03_test.go) and
[benchmarks](../../workflow_t03_bench_test.go), with a plan of 300 children. Its target is met:
p95 from a dependency finishing to the next child starting, when a slot is free, is under 1 s on PostgreSQL.
