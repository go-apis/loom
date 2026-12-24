---
title: Spec — A loop holds its resources
kind: spec
status: approved
decision: docs/adr/0021-a-loop-holds-its-resources.md
---

# Spec — A loop holds its resources

This spec builds [ADR 0021](../docs/adr/0021-a-loop-holds-its-resources.md). A `@loop`
aggregate declares the long-running things outside the process that it owns: a container, an
OS process, a rented VM. Loom then does the following for it:

- commits intent before touching a driver;
- adopts verified work after a crash, or reports uncertainty rather than duplicating it;
- reports confirmed exits and lost observations separately;
- quarantines suspected orphans before any approved cleanup;
- finishes the loop only after confirmed release.

This contract is approved for implementation. The [Harn backlog](loom-held-resources.harn.md) is a
runnable template, not a record of shipped functionality.

"Process" already means a reactor in Loom, so the noun here is **resource**, and what talks to
the outside world is a **driver**.

The first user is Mesh's node. Its supervision spike (a `Lease` loop supervised by a `Node`
loop, one pod per lease, on SQLite) hand-wrote everything this spec moves into Loom.

## 1. What changes for a service

Before, the spike's lease looked like this:

```
phase: taken → preparing → running → reporting → stopping → done
events: IntendPod, PodConfirmed, … , LeaseEnded
look:   start-or-find the pod by name; check it is alive; remove it; Node lists and removes orphans
```

After:

```
resource pod { driver: "podman", start_timeout: 2m, stop_timeout: 30s }

phase: taken → running → reporting → done
look:  loom.Hold(ctx, "pod", spec); read LookingAt(ctx).Resource("pod"); LookDone releases it
```

## 2. Schema

A resource is declared inside a `@loop` aggregate, as an agent is
([ADR 0017](../docs/adr/0017-a-loop-asks-an-agent-through-mesh.md)):

```
aggregate Lease @loop @supervised_by(Node, node_id) {
  resource pod    { driver: "podman", start_timeout: 2m, stop_timeout: 30s }
  resource egress { driver: "proc" }
  state { ... }
  ...
}
```

- `driver` is required: a key in `Config.ResourceDrivers`.
- `start_timeout` defaults to 5m and `stop_timeout` to 1m. Both are durations as the schema
  already writes them elsewhere.
- Commas are optional, as in `agent`.
- **Refusals, each naming the file and line:**
  - a resource on an aggregate without `@loop` or on a record;
  - a name declared twice in one aggregate;
  - a name that clashes with an agent of the same aggregate;
  - a missing or empty `driver`, repeated key or non-positive timeout;
  - an unknown key.
- Names are lowercase `[a-z][a-z0-9_]*`, since they become part of a resource's outside name
  (section 5).

**Code:**
- `sdl/parse.go` parses it into `schema.Aggregate.Resources []schema.Resource{Name, Driver,
  StartTimeout, StopTimeout}`.
- `gen` writes `AggregateDef.Resources []loom.ResourceDef` into the generated registry, plus a
  constant per resource (`LeaseResourcePod = "pod"`).
- `loom generate --check` covers the output as usual.
- A schema's resources change neither its events nor their upcasts.

## 3. Drivers

```go
package loom

// All calls are bounded by ctx. ValidateSpec is pure, not a backend call.
type ResourceDriver interface {
    ValidateSpec(spec json.RawMessage) error
    ReplaySafe() bool
    Start(ctx context.Context, key ResourceKey, spec json.RawMessage) (ResourceHandle, error)
    Find(ctx context.Context, key ResourceKey) (ResourceHandle, bool, error)
    Alive(ctx context.Context, h ResourceHandle) (ResourceStatus, error)
    Stop(ctx context.Context, h ResourceHandle) error
    List(ctx context.Context, scope ResourceScope) ([]ResourceHandle, error)
    Local() bool
}

type ResourceScope struct { InstallationID, Service, Driver string }
type ResourceKey struct {
    Scope ResourceScope
    Name, OwnerDigest, SpecDigest string
}
type ResourceHandle struct {
    Key ResourceKey
    Ref json.RawMessage // immutable backend instance identity, private to the runner
}

// Optional; events hint that an observation needs refreshing.
type ResourceWatcher interface {
    Watch(ctx context.Context, scope ResourceScope) (<-chan ResourceHandle, error)
}

type ResourceStatus struct {
    State    string `json:"state"` // ResourceRunning, ResourceExited, ResourceGone
    ExitCode *int   `json:"exit_code,omitempty"`
    Reason   string `json:"reason,omitempty"` // allowlisted code; never backend text
}
```

**Registration.** Register `Config.ResourceDrivers map[string]ResourceDriver`.
`New` rejects unknown drivers and invalid installation IDs for services with
resources. An unused driver warns; do not sweep it. No registration, identity or
background I/O is required from existing services without resources.

**Locality.** Check the resolved generation (positive value or pending Cloud Run
lookup, as in `refuseMultiInstanceSQLite`), not `Generation >= 0`: zero is the
default. Refuse a local driver with handover. Require a host-local exclusive
lock on the installation/service state directory for the controller lifetime.
Local Postgres additionally needs an explicit single-host binding checked against
the stored host ID. Negative `Generation` alone only disables generation ordering.
Refuse takeover on another host. For remote drivers only the current Postgres
leader runs reconciliation; per-call claims still fence competing workers.

**Driver obligations.** `Find` returns an exact owned match, authoritative absence
or error. A mismatched identity is an error, never a match. A successful `List`
means a complete inventory of the scope, including all pages; a partial response
is an error. `Stop` targets the immutable backend instance, is repeatable, and
returns success only for confirmed removal or verified absence of that instance.
Do not act on a reused name or PID. `ReplaySafe` requires atomic create-or-adopt
and durable deduplication for the **whole attempt**, including after exit or
removal. A name uniqueness check on live objects alone does not qualify. If false,
never replay an ambiguous start. Timeout and transport errors are ambiguous unless
the driver proves nothing started and no request is still pending. Use a typed
`ResourceNotStarted` error only for that proof. See §6.3.

**Stored specs.** Limit encoded JSON to 64 KiB. Use closed, typed schemas with
allowlisted fields and secret references, not arbitrary environment maps, raw
manifests or inline credentials. Reject unknown fields, inline secret fields and
Loom secret/PII markers before persistence. Reference resolution belongs at launch;
allowlist the references the service can resolve. Validation cannot detect every
secret in free text: use trusted templates, not user-supplied command lines. Cap
public diagnostics at 1 KiB and use safe reason codes, not raw driver errors.

## 4. The look's API

These calls follow `AskAgent`. A look only **says** what it wants. The runtime writes the
intent in the same transaction as the look's commands, and calls the driver after that
transaction commits. No backend call happens inside a look. Only pure validation is allowed.

```go
// Hold requests the first attempt or one after confirmed release. For any
// unreleased attempt it does nothing; changing the spec requires Restart.
func Hold(ctx context.Context, name string, spec any) error

// Restart ends the current attempt (stopping it if it still runs) and opens
// the next attempt from spec. This is how a loop starts a dead resource again.
func Restart(ctx context.Context, name string, spec any) error

// Release wants the named resource stopped. Releasing what is not held does nothing.
func Release(ctx context.Context, name string) error
```

`Looking` gains the following:

```go
type Looking struct {
    ...
    // Include the current and any queued successor, ordered by name and attempt.
    Resources []ResourceRecord
    // ResourceNotes is what happened to them since the last successful look:
    // started, start_failed, unknown, recovered, exited, gone, released, stop_failed. A failed turn
    // sees them again, as ChildNotes are.
    ResourceNotes []ResourceNote
}

func (l Looking) Resource(name string) (ResourceRecord, bool)

type ResourceRecord struct {
    Name      string         `json:"name"`
    Attempt   int            `json:"attempt"`
    Outside   string         `json:"outside"` // the name the driver knows it by (section 5)
    Queued    bool           `json:"queued"`
    Blocked   bool           `json:"blocked"` // an administrative hold barrier is set
    Status    string         `json:"status"`  // requested, starting, running, unknown, exited, gone, start_failed, stopping, released
    Last      *ResourceStatus `json:"last,omitempty"`
    Error     string         `json:"error,omitempty"`
    OpenedAt  time.Time      `json:"opened_at"`
    StartedAt *time.Time     `json:"started_at,omitempty"`
    EndedAt   *time.Time     `json:"ended_at,omitempty"`
}

type ResourceNote struct {
    ID       string    `json:"id"`
    Name     string    `json:"name"`
    Attempt  int       `json:"attempt"`
    What     string    `json:"what"`
    ExitCode *int      `json:"exit_code,omitempty"`
    Error    string    `json:"error,omitempty"`
    At       time.Time `json:"at"`
}
```

`Resource(name)` returns the oldest unreleased attempt (or last released if
none remain). During restart, `Resources` also contains the queued successor.
The predecessor and its stop failures stay visible until release. All public
`Error` strings are safe codes, including on notes.

**Errors** follow `AskAgent`'s:
- `Hold`, `Restart` or `Release` outside a look;
- a name the aggregate does not declare;
- invalid or oversized specs, or conflicting intents for one name in a turn.

Exact repeated intents coalesce. Reject restart while outcome or cleanup is unresolved.
`LookDone` overrides new holds: reject a simultaneous hold/restart rather than starting work.

**`LookDone`** with resources still held is allowed. It means "release everything, then end"
(section 6.5).

## 5. Outside names

Set `Config.ResourceInstallationID` to a stable, nonzero UUID per installation,
shared across its controllers but never across independent installations. Persist
it with the service and verify it **before** operating on any resource. Bind it
explicitly on initial provisioning, never infer ownership from an empty database.

Use a versioned, length-prefixed encoding of the original identity components,
not lossy lowercasing or delimiter concatenation:

```
scope = (installation UUID, service, driver registration key)
owner = (scope, incarnation UUID, aggregate type, namespace, full aggregate UUID, resource, attempt)
outside = loom-<readable prefix>-<digest of owner>
```

Use SHA-256 for the owner and canonical validated spec digests. A backend may
shorten the display name to fit; always persist and compare both full digests,
scope and immutable backend identity in driver metadata. Verify before adoption,
observation and stop. Keep namespace and spec contents out of labels. A collision,
foreign owner or changed spec is a visible hold, not permission to overwrite.
Retain attempt high-water marks across deletion and retention. On provisioning
and each trust reset, mint and persist a fresh random incarnation for **future**
attempts; a restored counter alone can repeat. Existing rows retain their original
incarnation. Before resuming, explicitly reconcile pre-restore handles against
stored keys and independent ownership evidence. Adopt verified matches under
their original keys. Advance high-water marks past all verified attempts before
resuming. Quarantine missing history, unaccounted work or revoked
authority. Block new launches for unresolved owners. Never re-key live work.

## 6. Lifecycle

### 6.1 Storage

Use equivalent migrations for `internal/postgres/schema.go` and
`internal/sqlite/schema.go`. The following is the logical attempt table; also
persist the service binding (installation ID, optional host ID, inventory trust),
current incarnation, per-owner attempt high-water marks, durable hold barriers
and loop ending generation/deadline. Persist cleanup claims independently of
attempt rows, keyed by scope, outside name and immutable backend ID (a no-row
orphan has no attempt to lock). Adoption and cleanup take the same exclusion
key. Maintain an append-only operator audit with the fields in §9. Allocate attempt and
instance-wide acquisition sequence numbers under the turn's transaction. Use
store time for leases. Internal timestamps and names below are not the public API.

```sql
CREATE TABLE IF NOT EXISTS loom_resources (
    installation   uuid NOT NULL,
    incarnation    uuid NOT NULL,
    service        text NOT NULL,
    aggregate_type text NOT NULL,
    namespace      text NOT NULL,
    aggregate_id   uuid NOT NULL,
    name           text NOT NULL,
    attempt        int  NOT NULL,
    seq            bigint NOT NULL,          -- opening order, for reverse release
    driver         text NOT NULL,
    outside        text NOT NULL,
    owner_digest   text NOT NULL,
    spec_digest    text NOT NULL,
    spec           jsonb NOT NULL,
    desired        text NOT NULL,            -- hold or release
    status         text NOT NULL,            -- section 4's statuses
    handle         jsonb,
    last           jsonb,                    -- last ResourceStatus seen
    error          text NOT NULL DEFAULT '',
    start_tries    int  NOT NULL DEFAULT 0,
    stop_tries     int  NOT NULL DEFAULT 0,
    retry_at       timestamptz,
    first_start_at timestamptz,
    first_stop_at  timestamptz,
    observed_at    timestamptz,
    observation_rev bigint NOT NULL DEFAULT 0,
    uncertain_start boolean NOT NULL DEFAULT false,
    claim_id       uuid,
    claim_epoch    bigint NOT NULL DEFAULT 0,
    claimed_by     text,
    lease_until    timestamptz,
    opened_at      timestamptz NOT NULL DEFAULT now(),
    started_at     timestamptz,
    ended_at       timestamptz,
    notes          jsonb NOT NULL DEFAULT '[]', -- ResourceNotes not yet seen by a successful look
    PRIMARY KEY (installation, incarnation, service, aggregate_type, namespace, aggregate_id, name, attempt)
);
CREATE UNIQUE INDEX IF NOT EXISTS loom_resources_outside ON loom_resources (installation, service, driver, outside);
CREATE INDEX IF NOT EXISTS loom_resources_work ON loom_resources (service, status, retry_at);
```

Use §4 for current versus queued attempts. Keep earlier rows through cleanup and retention.
`desired` is independent of observed status; observation never cancels a release.
A `stop_failed` note is not a terminal status.

### 6.2 Opening and claims

`prepareLookRequests` opens resources beside `openAgents`, **before** the final
lease check in `settleLookTx`. Use both the command and no-command settlement
paths. A failed turn rolls back requests and note acknowledgements together.

- Recheck the hold barrier and its generation in the turn transaction, including
  immediately before a new launch claim. Reject stale or barred holds and restarts.
- `Hold`: if absent or released, allocate a new `requested` attempt. Otherwise
  preserve the original spec and attempt. No implicit retry of a terminal exit.
- `Restart`: request release of the old attempt, including `exited`, `gone` or
  `start_failed`. Insert one successor as `requested`. No successor may start
  while **any** predecessor is unreleased. Expose it as queued until then.
  Reject a second pending restart.
- `Release`: cancel a never-claimed request immediately. Otherwise set desired
  release and reconcile until stopped. Also cancel any unstarted successor.
- Claims use a short compare-and-set transaction. Match exact owner including incarnation, attempt,
  status, desired state, due time and no live lease. Issue a fresh token, owner,
  incremented epoch and deadline. Do not hold a database transaction during I/O.
  Apply an answer, append its note and wake the loop atomically only if the
  token, epoch, attempt, expected intent and unexpired lease still match. A
  timeout, supersession or release invalidates the old result. A stale result
  can request reconciliation, never publish success or blindly stop by name.

### 6.3 Starting and recovery

After commit, and every `LoopSoon` for missed work, claim due rows. Persist
`starting`, `first_start_at` and possible in-flight start **before** `Start`.
Use the remaining `start_timeout` budget. A confirmed matching handle records
`running`, clears uncertainty and queues `started` once. Record confirmed exits
as exits, not a reason to replay. Wake via `noteLoopAnswer`.

| Outcome | Required action |
| --- | --- |
| Definitely not started | Clear uncertainty, back off with `LoopBackoff` and retry within the original budget. On exhaustion record `start_failed`, notify, await explicit policy. |
| Crash, expired claim, timeout or ambiguous response | Reconcile with `Find` first. Adopt a verified match under a fresh claim if still wanted; otherwise stop that exact instance. |
| No match after ambiguous launch | Absence now does not exclude a late start or completed job. Retry the **same** key only with `ReplaySafe`, remaining budget and a live hold intent. Otherwise enter `unknown`; preserve the unresolved-start flag. |
| Ownership conflict or unresolved outcome | No replacement or automatic release. Emit one actionable note per transition, retain a bounded next probe with backoff and operator escalation deadline. Never turn ambiguity into `start_failed` merely because time passed. |

For release during launch, invalidate the start claim, keep reconciling even
when `Find` initially returns nothing, and stop a verified late arrival. Require
proof no start can still take effect before final release. When the backend
cannot settle this, require explicit, audited operator resolution (§9).

### 6.4 Watching

A `ResourceWatcher` event is a wake-up hint, not a state transition. Subscribe
once per scope; on disconnect, closure or startup reconcile immediately, poll
while disconnected and reconnect with backoff. Periodically reconcile **all**
held attempts, including parked loops and healthy watchers, every `LoopEvery`.
Before a look refresh observations older than `Config.ResourceFreshness`
(default `LoopSoon`). Bound concurrent probes to eight per controller and each
call to five seconds. Reuse fresh observations; avoid a call per hot turn.

Only confirmed `Alive` results establish `running`, `exited` (retain exit code)
or `gone` (authoritative absence). Timeout, communication error or incomplete
inventory is not death. On failed probe enter `unknown`, keep the last confirmed
observation and probe again. Report `recovered` on return to running. Never start
work merely because a probe failed. Use conditional writes against the same
attempt and observation revision so old probes cannot undo release or newer
observations. Acknowledge only note IDs delivered to a **successful** turn.

### 6.5 Stopping and ending

For desired release, claim in descending `seq`, **one stop at a time per
instance**. Resolve missing handles by §6.3. Stop only verified backend instances.
An exited resource may still need removal. Confirm removal and settle outstanding
starts before marking `released`. Retry failures with backoff. After three
`stop_timeout` intervals from the first stop, report `stop_failed`, continue
reconciling every `LoopEvery` and let the loop handle or park the failure.

`LookDone` atomically requests release of all attempts and enters durable
`ending`. Suppress normal looks; remain live to the parent. On the last confirmed
release, complete and send `ChildDone` once in the same transaction. Recover this
step after restart, including a crash after backend stop but before recording it.
On `stop_failed` or unresolved cleanup past its deadline, leave ending, keep the
release intent and wake the loop with the reason. A later explicit `LookDone`
opens a fresh ending generation and escalation window; emit at most one escalation
per generation. Retain cumulative retry history. Never report false completion.

## 7. Orphans

Inventory at startup and every `LoopEvery` (§3). The default is **report only**.
Explicitly enable `Config.ResourceSweepCleanup` only on a trusted binding. On
first boot, replacement, restoration or ownership uncertainty, quarantine the
inventory. Require operator verification against an independent installation
record before trusting it. A restore procedure must explicitly reset trust;
a restored database cannot detect its own rollback from its contents alone.
Do not launch or delete against an unreconciled store.

1. Collect complete inventories and read consistent ownership rows for the
   service. Errors, partial pages, scope conflicts, unknown ownership or lost
   leadership abort destructive work. Never use a name prefix as authority.
2. Report only verified, in-scope immutable instances with **no row** or a
   confirmed `released` row as candidates. A done loop with live rows needs
   normal cleanup; requested, starting, unknown, running, parked and stopping
   work is never an orphan. Missing list entries trigger `Find`/`Alive`, not death.
3. Require at least two consecutive successful observations of the same identity
   spanning `ResourceOrphanGrace` (default two `LoopEvery` intervals); every
   intermediate observation must agree. Reset eligibility on inconsistency or restart.
4. Preflight the **whole** candidate set across drivers before the first stop.
   Above `ResourceSweepMax` (default 50) stop **zero**, alert and require review.
   Recheck trust, leadership, ownership and row eligibility immediately before
   each stop under a cleanup claim. Exclude concurrent adoption. Stop by immutable
   handle only. Record decisions and outcomes for report-only and cleanup modes.

## 8. Supervision, parking and restarts

- Parking stops looks, not resources or reconciliation. Retain notes for the next
  successful look. `RestartChild` clears failures without restarting resources.
- Parking never extends authority. A trusted supervisor can durably request
  release by exact instance and attempt even while parked (§9); release wins
  over a stale hold. Applications must revoke execution authority independently
  and must not rely on resource shutdown to revoke credentials.
- Refuse deletion while anything is unreleased, including unknown and ending
  attempts. Retain the current live attempt, pending notes, barriers and identity counters.
  Archive only settled history older than the retention window.

## 9. Reading and operating

`Client.Resources(ctx, aggregate, namespace, id)` returns all retained attempts;
`Client.HeldResources(ctx, driver)` returns all unreleased attempts for a driver.
Both return `([]ResourceInspection, error)` to trusted operators:

```go
type ResourceInspection struct {
    ResourceRecord
    Scope ResourceScope
    Incarnation, Aggregate, Namespace, InstanceID string
    Notes []ResourceNote
    ClaimEpoch, BarrierGeneration uint64
    NextAction string
    LastConfirmedAt, Deadline *time.Time
}
```

- `loom resources [--driver d] [--status s] [--namespace ns]` and the console
  display redacted attempts, notes, last confirmation, next action and deadline.
  Never display specs or raw handles. Restrict operations to authorised operators.
- `loom resources release` writes a durable request, not a direct backend call.
  Require incarnation, namespace, aggregate, ID, resource, expected attempt and reason; reject
  stale targets. Reconciliation runs even when parked. A supervisor uses the same
  path. Unlike a loop's voluntary `Release`, administrative release atomically
  sets a durable barrier for the owner and resource across all attempts, invalidates
  in-flight claims and cancels queued starts. It survives release, `RestartChild`,
  controller restart and retention. Only a trusted authority with a fresh grant
  and matching barrier generation can clear it after cleanup via an audited
  `reauthorize` operation. Increment generation on set and clear; never replay a
  pre-barrier hold. Clearing permits a new look, not an automatic launch.
- `loom resources reconcile` reports inventory differences by default. Initial
  binding or restoring trust requires explicit confirmation of the installation
  and host against independent configuration and a complete verified inventory.
  `resolve` records operator proof of termination and no pending launch for an
  uncertain attempt. Require exact ownership, expected epoch, evidence reference,
  reason and confirmation. Refuse a known live match. Never just forget a row.
- Record actor, time, outcome and safe reason for each administrative action.
  Trace driver calls and measure latency, retry counts, unknowns, stale claims,
  suppressed sweeps, cleanup failures, exits and held counts. Bound metric labels
  to driver, operation and outcome. Never log raw specs, handles or errors.

## 10. Drivers shipped with Loom

Keep providers opt-in; neither is imported by core. Both are local and initially
return `ReplaySafe() == false`. A durable launch record and a stable backend ID
permit adoption, not necessarily replay.

- **`providers/proc`**: trusted executable template, working directory and named
  environment references only. Reserve identity in a private durable state
  directory **before** spawn. Run in its own process group. Atomically persist
  PID, process start time, group and ownership metadata after launch. An
  incomplete reservation after a crash is `unknown`, not permission to spawn.
  Match process identity and group before signalling; on mismatch do nothing.
  Stop the verified group with a bounded graceful period and verify cleanup.
  Process exit alone does not prove all members of the group are gone.
- **`providers/podman`**: REST over a configured Unix socket using `net/http`.
  Trusted pod/container templates and validated references only. Create with a
  unique name and labels for exact scope, owner and spec digests. Adopt by
  verifying labels **and** immutable ID; never re-run an exited container. Handle
  partial pod creation explicitly. List all states, inspect by ID, watch scoped
  events, and stop/remove by verified ID, never by name alone. An unavailable
  socket or an ambiguous create is not proof of absence.

## 11. Testing

`loomtest.FakeDriver` is in memory, with switches a test can flip:
- `Kill(outside, code)`: the next `Alive` says exited;
- `Lose(outside)`: it vanishes, and `Alive` says gone;
- `Wedge(outside)`: `Stop` and `Alive` hang until ctx ends;
- `FailStarts(n)`: the next n starts definitely do not run;
- `Plant(outside)`: a resource with no row, for orphan tests.

Expose call counts **and actual creations** per key. Configure locality and replay
capability independently. Support barriers before and after creation, delayed
completion past cancellation, partial inventories, a controllable clock and a
watch channel that can disconnect, drop, duplicate or reorder notifications.

**Acceptance tests** exercise the runtime on both stores. Use `internal/e2e/resources*_test.go`
for integration, package tests for parser/driver specifics and Postgres for competing
controllers. Count creations, not just calls. Give every test marked `+` in the
[queue](loom-held-resources.harn.md) explicit `postgres` and `sqlite` subtests.
Use a shared fixture that pings the disposable Postgres server and fails on
unreachability. `TestResourceStore` runs it before later integration gates. The
[check helper](loom-held-resources-check.sh) verifies the required names and
store subtests in Go JSON output, rejecting skips and no-match results.

| Test | Requires |
| --- | --- |
| `TestAHeldResourceStartsOnce` | A look holding `pod` every turn calls `Start` once; `Looking.Resource("pod")` reports running without exposing the private handle. |
| `TestACrashAfterTheTurnStillStarts` | Kill the client after the turn commits but before any claim; a new client on the same store starts it once. |
| `TestACrashDuringStartDoesNotStartTwice` | Kill during `Start` (the fake blocks); after restart, adopt the existing resource with `Find`; no second creation. |
| `TestANewControllerAdoptsLiveResources` | Stop the client with resources running; a new client's looks see them running and call no `Start`. |
| `TestAnExitReachesTheLook` | `Kill` → the next look has an `exited` note with the code; no restart happens. |
| `TestAWatchedExitWakesTheLoop` | With a watcher driver, an exit is in a look within `LoopSoon` with no redundant probe of a fresh observation. |
| `TestRestartStopsThenStartsTheNextAttempt` | `Restart` stops attempt 1 before `Start` of attempt 2, under a different outside name. |
| `TestStartFailuresRetryThenFail` | `FailStarts(2)` → running on the third try; `FailStarts(∞)` → `start_failed` note after `start_timeout`. |
| `TestLookDoneReleasesInReverse` | Hold egress then pod; `LookDone` stops pod before egress, then the loop is done, and its look is not called while ending. |
| `TestAStopThatFailsComesBackToTheLoop` | `Wedge` on `Stop` → the loop is looked at again with `stop_failed`, then parks after its failure limit. |
| `TestAParkedLoopKeepsItsResources` | Park the loop; `Kill` its pod; `RestartChild`; the first look has the `exited` note, and an un-killed sibling was never restarted. |
| `TestAnOrphanIsStoppedAndAnOwnedOneKept` | `Plant` a name with no row and one with a released row: only verified candidates stopped after opt-in and grace; a requested and a running one kept. |
| `TestTheSweepStopsAtItsLimit` | 60 eligible orphans across two drivers with limit 50 → zero stops and an alert. |
| `TestALocalDriverRefusesAnElection` | `Client.Start` rejects handover, host mismatch and competing controller; negative generation alone is insufficient. |
| `TestTheSchemaRefusesBadResources` | sdl: on a non-loop aggregate, on a record, twice, clashing with an agent, no driver, unknown key. |
| `TestASpecIsLimited` | A 65 KiB spec → `Hold` returns an error; nothing is written. |
| `TestResourceScope` | Same UUID across namespaces, installations, drivers, case and punctuation variants; no collisions, adoption or cleanup across owners, even with shortened backend names. |
| `TestResourceRollback` | Failed command or lost loop claim leaves no durable request, no external call and no acknowledged note. |
| `TestResourceClaimFence` | Two claimants, expired lease, delayed result and competing stop: only the current epoch changes state or emits a note. |
| `TestResourceUncertainStart` | Lose a start response with and without a surviving handle. Reconcile before replay. Non-replayable attempts remain unknown until resolved. |
| `TestResourceReleaseDuringStart` | A late start is stopped by verified identity. Neither release nor a successor completes early. |
| `TestResourceRestartStates` | Exercise exited, gone, start_failed, unknown and repeated restart while stopping. Show the retiring attempt and queued successor; never overlap live work. |
| `TestResourceObservationLoss` | Repeated timeouts, missed exit, watcher disconnect, reconnect and out-of-order probes. No false death or implicit restart; polling eventually reports actual exit. |
| `TestResourceEndingRecovery` | Crash mid-cleanup and after stop. Retry `LookDone` after escalation with a fresh deadline. Parent receives exactly one `ChildDone`, only after confirmed release. |
| `TestResourceSweepQuarantine` | Empty, wrong or restored store, incomplete list, interrupted grace, scope mismatch, ownership change and dry run: zero destructive actions. |
| `TestResourceParkedRelease` | Revoke while parked; after cleanup, controller restart and `RestartChild`, reject holds until fresh reauthorization. |
| `TestResourceOperator` | Enforce expected identity, epoch and evidence, audit successful and refused actions and refuse stale reauthorization. |
| `TestResourceBinding` | Trust reset rotates incarnation even with restored counters; old verified work is adopted without re-keying, ambiguous work stays quarantined. |
| `TestResourceRetention` | No deletion with unresolved work, no lost live notes, no identity reuse after archive or recreation. |
| `TestResourceRedaction` | Reject inline credentials, unknown fields and unsafe public records. |
| `TestResourceSurfaceRedaction` | Sentinel values in refs, handles and backend errors never appear in public records, traces, metrics, notes or logs. |

**Real driver proof:** run process-group tests on Linux and macOS. Exercise
controller death between spawn and PID persistence, PID reuse and group cleanup.
Use only a dedicated disposable `LOOM_TEST_PODMAN_SOCKET` for real Podman tests;
include partial starts, a dropped reply and a second installation on that backend.
Fixture-only runs are not proof of the real drivers.

**Consumer gate:** port Mesh's supervision spike on a separate Mesh branch. Its
ten scenarios must pass without `IntendPod`, `PodConfirmed`, the `preparing`
and `stopping` phases or the Node orphan sweep. Kill only the disposable test
controller with `SIGKILL` during a running Harn job, then start a new build on the
same store. Capture before/after attempt, external ID, work progress, one result,
creation count and cleanup. A context cancellation is not this experiment.

**Measurements:** benchmark hold/lookup, startup adoption, orphan inventory,
probe vs watcher overhead, claim contention and release. Use geometrically
increasing sizes up to 100,000 inventory entries, 10,000 active attempts and
128 claimants where supported. Report store, hardware, concurrency, throughput,
latency distribution, allocations, idle CPU/memory and backend call counts.
Separate fake-driver runtime costs from real launch latency. Compare the Mesh
phase count and elapsed time against the original spike. Report unavailable
sizes or platforms explicitly; no invented baseline.

## 12. Implementation order and evidence

Use the [Harn task template](loom-held-resources.harn.md). R01–R04 establish
schemas, drivers, ownership and storage. R05–R09 implement intent, claims,
reconciliation, observation and ending. R10–R12 add guarded sweeps, supervision
and operations. R13–R14 build the providers independently. R15–R17 cover fault
schedules, benchmarks and documentation. R18 is the external evidence gate.

Use a clean Loom feature checkout containing this PR. Put a writable copy of
the template **outside** it; Harn adds run history and commits approved items.
Run from the repository root with Harn, Codex and Claude configured. Checks
require Go with race support, `sh`, `jq` and, from R04, `LOOM_TEST_PG` for an
isolated disposable server accessible inside the runner. Do not use production
credentials. For a read-only planning check run `harn coordinate` with `--plan`
on a separate copy: `outcome: planned` can return exit 6 with items pending.
Leave `LOOM_TEST_STORE` unset for checks requiring both stores.

```sh
run=$(mktemp -d)
cp specs/loom-held-resources.harn.md "$run/resources.md"
harn coordinate "$run/resources.md" --only 1 --result "$run/first.json"
# After reviewing R01 and provisioning the disposable test stores:
harn coordinate "$run/resources.md" --result "$run/result.json"
```

Keep the copy and its `.d` directory to resume. The default is sequential;
`needs` encodes prerequisites. Use scoped test commands for iteration. Before
merging, follow [AGENTS.md](../AGENTS.md) on the exact head including the two
full suites, verified live Postgres, vet, build, race, diff and benchmark evidence.
Never infer coverage from a skipped test or no match. Do not grant unattended
workers a host socket or production credentials. R18 is intentionally held until
an operator supplies the independent evidence (§11) and permits review. A Harn
commit is neither a PR merge nor evidence that the runtime is ready to release.

## 13. Follow-ups outside v1

- Readiness distinct from liveness; explicit dependency order for parallel
  starts and reverse topological release. V1 uses acquisition order only.
- Optional maximum lifetime and parked TTL, with product-defined expiry action.
  These are not a substitute for revocation in §8.
- Warm handover between loops, supervisor capacity summaries, quotas and slow
  remote VM starts. V1 does not transfer ownership or allocate cloud resources.
