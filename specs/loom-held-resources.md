---
title: Spec — A loop holds its resources
kind: spec
status: draft
decision: docs/adr/0021-a-loop-holds-its-resources.md
---

# Spec — A loop holds its resources

This spec builds [ADR 0021](../docs/adr/0021-a-loop-holds-its-resources.md). A `@loop`
aggregate declares the long-running things outside the process that it owns: a container, an
OS process, a rented VM. Loom then does the following for it:

- starts each resource exactly once;
- finds it again after a crash;
- tells the loop when it dies;
- stops orphans;
- releases everything when the loop ends.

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
  - a missing `driver`;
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

// A ResourceDriver starts and stops one kind of resource outside the process.
// Every method must be safe to call again with the same arguments.
type ResourceDriver interface {
    // Start starts the named resource from spec. Called again for a name it
    // already started, it returns that one and starts nothing.
    Start(ctx context.Context, name string, spec json.RawMessage) (ResourceHandle, error)
    // Find reports the named resource, if it exists in any state.
    Find(ctx context.Context, name string) (ResourceHandle, bool, error)
    // Alive reports how the resource stands now.
    Alive(ctx context.Context, h ResourceHandle) (ResourceStatus, error)
    // Stop ends it and frees what it held. It returns nil when it is already gone.
    // It must return within ctx; the runtime gives it stop_timeout.
    Stop(ctx context.Context, h ResourceHandle) error
    // List returns every resource whose name starts with prefix.
    List(ctx context.Context, prefix string) ([]ResourceHandle, error)
    // Local reports whether a resource can only be reached from this machine.
    Local() bool
}

// Optional: a driver that can push exits implements it, and the runtime
// stops polling Alive for its resources between looks.
type ResourceWatcher interface {
    Watch(ctx context.Context, prefix string) (<-chan ResourceHandle, error)
}

type ResourceHandle struct {
    Name string          `json:"name"`
    Ref  json.RawMessage `json:"ref,omitempty"` // the driver's own id: container id, pid and start time, VM id
}

type ResourceStatus struct {
    State    string `json:"state"` // ResourceRunning, ResourceExited, ResourceGone
    ExitCode *int   `json:"exit_code,omitempty"`
    Detail   string `json:"detail,omitempty"` // the driver's words, clipped to 1 KiB
}
```

- **Registration** is `Config.ResourceDrivers map[string]ResourceDriver`.
- **What `New` refuses:**
  - a schema resource whose driver is not registered;
  - a registered driver no resource names. This is a warning, not a refusal.
- **What `Client.Start` refuses:** a `Local()` driver when a generation election is on, that is
  `Config.Generation` ≥ 0, `LOOM_GENERATION`, or a pending Cloud Run lookup. It uses the same
  path and message shape as `sqliteGenerationRefused` (`election.go`). A local resource cannot
  be found from the next instance, so a handover would orphan it.
- **Specs are stored, so they hold no secrets.** A spec is the JSON of a Go value the look
  passes to `Hold`. It is kept in `loom_resources` so that a crash between the look and `Start`
  can still start it. It names secrets (a Latchkey reference, a file path, an env var name) and
  never contains them. `Hold` refuses a spec over 64 KiB.

## 4. The look's API

These calls follow `AskAgent`. A look only **says** what it wants. The runtime writes the
intent in the same transaction as the look's commands, and calls the driver after that
transaction commits. No driver call happens inside a look.

```go
// Hold wants the named resource running from spec. While the current attempt
// is requested, starting or running, it does nothing: the spec is not compared
// and not changed. It never starts a new attempt over one that has ended.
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
    // Resources is each declared resource's current attempt, as it stands.
    Resources []ResourceRecord
    // ResourceNotes is what happened to them since the last successful look:
    // started, start_failed, exited, gone, released, stop_failed. A failed turn
    // sees them again, as ChildNotes are.
    ResourceNotes []ResourceNote
}

func (l Looking) Resource(name string) (ResourceRecord, bool)

type ResourceRecord struct {
    Name      string         `json:"name"`
    Attempt   int            `json:"attempt"`
    Outside   string         `json:"outside"` // the name the driver knows it by (section 5)
    Status    string         `json:"status"`  // requested, starting, running, exited, gone, start_failed, stopping, released
    Handle    *ResourceHandle `json:"handle,omitempty"`
    Last      *ResourceStatus `json:"last,omitempty"`
    Error     string         `json:"error,omitempty"`
    OpenedAt  time.Time      `json:"opened_at"`
    StartedAt *time.Time     `json:"started_at,omitempty"`
    EndedAt   *time.Time     `json:"ended_at,omitempty"`
}

type ResourceNote struct {
    Name     string    `json:"name"`
    Attempt  int       `json:"attempt"`
    What     string    `json:"what"`
    ExitCode *int      `json:"exit_code,omitempty"`
    Error    string    `json:"error,omitempty"`
    At       time.Time `json:"at"`
}
```

**Errors** follow `AskAgent`'s:
- `Hold`, `Restart` or `Release` outside a look;
- a name the aggregate does not declare;
- a spec that is not JSON-encodable or is over the limit.

**`LookDone`** with resources still held is allowed. It means "release everything, then end"
(section 6.5).

## 5. Outside names

The name a driver sees is derived, never chosen by the look:

```
loom-<service>-<aggregate>-<id>-<resource>-<attempt>
e.g. loom-node-lease-6f1c…e2-pod-1
```

- It is lowercased, and every character outside `[a-z0-9-]` becomes `-`. The service and
  aggregate are already identifier-safe, so the mapping cannot collide.
- `<id>` is the full UUID, with no truncation.
- A driver whose backend limits name length maps the name to a legal one by hashing, keeping a
  readable prefix. It must use the same mapping in `Find` and `List`, and must stay injective.
- The service prefix `loom-<service>-` is what the orphan sweep lists (section 7). A service
  touches no name outside it.

## 6. Lifecycle

### 6.1 Storage

There is one new table, in `internal/postgres/schema.go` and folded flat into
`internal/sqlite/schema.go`:

```sql
CREATE TABLE IF NOT EXISTS loom_resources (
    service        text NOT NULL,
    aggregate_type text NOT NULL,
    namespace      text NOT NULL,
    aggregate_id   uuid NOT NULL,
    name           text NOT NULL,
    attempt        int  NOT NULL,
    seq            bigint NOT NULL,          -- opening order, for reverse release
    driver         text NOT NULL,
    outside        text NOT NULL,
    spec           jsonb NOT NULL,
    status         text NOT NULL,            -- section 4's statuses
    handle         jsonb,
    last           jsonb,                    -- last ResourceStatus seen
    error          text NOT NULL DEFAULT '',
    start_tries    int  NOT NULL DEFAULT 0,
    stop_tries     int  NOT NULL DEFAULT 0,
    retry_at       timestamptz,
    claimed_at     timestamptz,              -- a driver call in flight
    opened_at      timestamptz NOT NULL DEFAULT now(),
    started_at     timestamptz,
    ended_at       timestamptz,
    notes          jsonb NOT NULL DEFAULT '[]', -- ResourceNotes not yet seen by a successful look
    PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, name, attempt)
);
CREATE UNIQUE INDEX IF NOT EXISTS loom_resources_outside ON loom_resources (service, outside);
CREATE INDEX IF NOT EXISTS loom_resources_work ON loom_resources (service, status, retry_at);
```

A resource's current attempt is its highest `attempt`. Earlier attempts stay as history until
retention removes them.

### 6.2 Opening (in the look's transaction)

`settleLookTx` → `prepareLookRequests` gains `openResources`, beside `openAgents`.

- **`Hold` with no current attempt, or a `released` one:** insert attempt n+1 as `requested`,
  with its spec, outside name and the next `seq`.
- **`Restart`:** the current attempt is moved to `stopping` if it is `requested`, `starting` or
  `running`, and attempt n+1 is inserted as `requested`. The runtime will not start n+1 until n
  is `released`. Outside names differ by attempt, so the two never collide in the backend.
- **`Release`:** a `requested` attempt goes straight to `released`, since nothing was started.
  `starting` and `running` go to `stopping`.

All of this commits with the look's commands or not at all. A crash before commit leaves no
intent, and nothing outside was touched.

### 6.3 Starting (after commit)

After the turn commits, the runtime calls `startResources(instance)`, as it calls `offerAgents`.
The resource runner also sweeps for due rows every `LoopSoon`, which covers a process that died
after the commit.

1. **Claim:** compare-and-set `requested` (or `starting` with `claimed_at` older than
   `start_timeout`) to `starting`, setting `claimed_at`, in its own transaction.
2. Call `driver.Start(outside, spec)` under `start_timeout`.
3. **Success:** set `running`, the handle, `started_at`, and add a `started` note. Wake the loop
   (`noteLoopAnswer`, within `LoopSoon`).
4. **Error:**
   - increment `start_tries`, record `error`, set `retry_at` with `LoopBackoff(start_tries)` and
     clear the claim;
   - when the time since the first try exceeds `start_timeout`, set `start_failed` with a
     `start_failed` note and wake the loop.
   - The loop decides what to do: hand back, `Restart`, or give up.

**Why this never starts twice:**
- the row exists before any `Start`;
- one claim at a time;
- `Start` is idempotent by outside name.

A crash anywhere between steps 1 and 3 ends in another `Start` for the same name, which returns
the existing resource.

### 6.4 Watching

**Before each look**, `runLook` loads the instance's rows into `told.Resources`, in
`prepareLookResources` beside `prepareLookAgents`. For each `running` row whose driver is not a
`ResourceWatcher`, it calls `Alive`.
- The calls run in parallel, bounded at 8, with 5 s each.
- **A changed state:** set `exited` or `gone` with `last` and `ended_at`, add the note, and put
  the row in `told` as updated. This is in its own transaction, before the look runs.
- **An `Alive` error** is not a death. It is recorded in `last.Detail` and the row stays
  `running`. Three consecutive errors make it `gone`, with the errors in the note.

**A `ResourceWatcher` driver:**
- the runner holds one `Watch` per driver for the client's life;
- each handle it yields is checked with `Alive`, its row updated as above, and its loop woken;
- if `Watch` fails, the runner falls back to polling and retries `Watch` with backoff.

**Exits only.** Loom never starts a resource again because it ended. The note goes to the
loop's next look.

### 6.5 Stopping

- **After a turn** that moved rows to `stopping`, `stopResources(instance)` claims each row and
  calls `driver.Stop(handle)` under `stop_timeout`. Rows not yet started have no handle; for
  those it uses `Find(outside)` first.
- **Success:** set `released` with `ended_at`, and add a `released` note.
- **Error:** retry with backoff. After `stop_timeout` × 3, set the note `stop_failed` and wake
  the loop. The row stays `stopping` and is retried every `LoopEvery`.
- **Order:** an instance's rows are stopped one at a time, in descending `seq`, last taken first.

**`LookDone` with resources held:**
- the turn moves every unreleased row to `stopping`, and records the loop as **ending**;
- an ending loop is not looked at again while its resources stop;
- when the last row is `released`, the runtime records the loop done, as `LookDone` does today;
- **if a row reaches `stop_failed`**, the loop leaves ending and is looked at again with that
  note. It can then retry (`Release` again) or let failures park it, so a person sees it.

**`Restart`** stops attempt n as above, and only then claims attempt n+1 for starting.

## 7. Orphans

At `Client.Start`, and then every `LoopEvery`, the resource runner sweeps each driver.

1. `List(ctx, "loom-<service>-")`.
2. For each handle, look up `outside`. **Stop** it if either case holds:
   - no row has that name;
   - its row is `released`.
3. Leave every other handle alone. A row in `requested`/`starting` is mid-start, and the row
   was written first, so a resource never runs without a row.
4. A `running` row whose outside name is missing from the list is set `gone`, with a note, as
   in 6.4. This is how a parked loop, which is not looked at, still has its deaths recorded.

**Guards:**
- Each stop is logged with the name and the reason (`no_row`, `released`).
- The sweep refuses to stop more than `Config.ResourceSweepMax` (default 50) in one pass. Past
  it, the sweep stops and logs an error, since that many orphans more likely means the wrong
  database than real orphans.
- **SQLite / single process:** the sweep runs in the one process.
- **Postgres:** the sweep runs only on the instance that leads the election. Local drivers are
  refused under election anyway, so this matters only for remote drivers.

## 8. Supervision, parking and restarts

- **Parking stops looks, not resources.** A parked instance keeps its rows as they are. The
  sweep and any watcher still record deaths, and the notes wait for the next successful look.
- **`RestartChild`** clears the child's failures. Its next look sees its resources as they
  stand, still running. Nothing is restarted.
- **A done or deleted instance holds nothing.** Before an instance can be deleted
  (`delete.go`), its unreleased rows are stopped, or deletion is refused naming them.
- **Retention:** `released` rows older than the loop retention window are archived with the
  instance (`retention.go`). The current attempt of a live instance is never archived.

## 9. Reading and operating

- **`Client.Resources(ctx, aggregate, namespace, id) ([]ResourceRecord, error)`** returns all
  attempts. `Client.HeldResources(ctx, driver)` returns every unreleased row for one driver,
  for capacity views.
- **`loom resources [--driver d] [--status s] [--instance agg/id]`** lists them in the CLI.
  - `loom resources release <agg/id> <name>` asks for a release the next turn applies, through
    the stored-commands path.
  - `loom resources forget <outside>` marks a row `released` without calling the driver, for a
    resource a person removed by hand. It needs `--yes`, and the fact is recorded.
- **Console:** the instance page shows its resources and notes.
- **Telemetry:**
  - a span per driver call (`loom.resource.start|alive|stop|list`), with driver, name and
    attempt;
  - counters for starts, start failures, exits, orphans stopped and stop failures;
  - a gauge of held resources per driver.

## 10. Drivers shipped with Loom

These live under `providers/`, beside gcs, s3 and pubsub. They're imported only by a service
that wants them, and add no module dependency to the core.

- **`providers/proc`** runs an OS process.
  - **Spec:** `{argv, env_names, dir, stdout, stderr}`. Environment values come from the
    service's own environment by name.
  - **`Start`:** starts it in its own process group (`Setpgid`) and writes
    `<state dir>/<outside>.json` with the pid and the process's start time. The start time
    guards against pid reuse.
  - **`Find` / `Alive`:** read that file and check the pid exists with the same start time
    (`/proc/<pid>/stat` on Linux, `sysctl kern.proc` on macOS).
  - **`Stop`:** SIGTERM to the group, then SIGKILL after `grace` (default 10 s), then remove the
    file.
  - **`List`:** reads the state directory.
  - `Local()` is true. Pure Go standard library.
- **`providers/podman`** runs a podman pod or container.
  - **Transport:** podman's REST API over its unix socket, with `net/http`. It does not use
    podman's Go bindings, which bring a large dependency tree.
  - **Spec:** either `{kube: "<kube YAML>"}`, played as a pod, or `{container: <create body>}`.
    Every object gets the labels `io.loom.name=<outside>` and `io.loom.service=<service>`.
  - **`Find` / `List`** filter by those labels. **`Alive`** inspects. **`Stop`** stops with a
    timeout, then removes with force.
  - **`Watch`** reads `/events` filtered by `io.loom.service`.
  - `Local()` is true.

A remote driver, such as a cloud VM for burst, is not shipped here. Section 12 has the
question it raises.

## 11. Testing

`loomtest.FakeDriver` is in memory, with switches a test can flip:
- `Kill(outside, code)`: the next `Alive` says exited;
- `Lose(outside)`: it vanishes, and `Alive` says gone;
- `Wedge(outside)`: `Stop` and `Alive` hang until ctx ends;
- `FailStarts(n)`: the next n `Start`s error;
- `Plant(outside)`: a resource with no row, for orphan tests.

It also exposes call counts per method and name, and `Local()` is configurable.

**Acceptance tests** run on both stores, unless noted. Each is in `internal/e2e/resources_test.go`:

| Test | Requires |
| --- | --- |
| `TestAHeldResourceStartsOnce` | A look holding `pod` every turn calls `Start` once; `Looking.Resource("pod")` is running with its handle. |
| `TestACrashAfterTheTurnStillStarts` | Kill the client after the turn commits, before `Start`; a new client on the same store starts it exactly once. |
| `TestACrashDuringStartDoesNotStartTwice` | Kill during `Start` (the fake blocks); after restart, one resource exists and `Start`'s second call returned it. |
| `TestANewControllerAdoptsLiveResources` | Stop the client with resources running; a new client's looks see them running and call no `Start`. |
| `TestAnExitReachesTheLook` | `Kill` → the next look has an `exited` note with the code; no restart happens. |
| `TestAWatchedExitWakesTheLoop` | With a watcher driver, an exit is in a look within `LoopSoon` and `Alive` is not polled between looks. |
| `TestRestartStopsThenStartsTheNextAttempt` | `Restart` stops attempt 1 before `Start` of attempt 2, under a different outside name. |
| `TestStartFailuresRetryThenFail` | `FailStarts(2)` → running on the third try; `FailStarts(∞)` → `start_failed` note after `start_timeout`. |
| `TestLookDoneReleasesInReverse` | Hold egress then pod; `LookDone` stops pod before egress, then the loop is done, and its look is not called while ending. |
| `TestAStopThatFailsComesBackToTheLoop` | `Wedge` on `Stop` → the loop is looked at again with `stop_failed`, then parks after its failure limit. |
| `TestAParkedLoopKeepsItsResources` | Park the loop; `Kill` its pod; `RestartChild`; the first look has the `exited` note, and an un-killed sibling was never restarted. |
| `TestAnOrphanIsStoppedAndAnOwnedOneKept` | `Plant` a name with no row and one with a released row: both stopped; a requested and a running one kept. |
| `TestTheSweepStopsAtItsLimit` | 60 planted orphans → none stopped beyond the limit, and an error logged. |
| `TestALocalDriverRefusesAnElection` | `Client.Start` with a local driver and a generation set fails, naming the driver; Generation −1 runs. |
| `TestTheSchemaRefusesBadResources` | sdl: on a non-loop aggregate, on a record, twice, clashing with an agent, no driver, unknown key. |
| `TestASpecIsLimited` | A 65 KiB spec → `Hold` returns an error; nothing is written. |

Driver tests:
- `providers/proc` has its own tests with real processes: start, find after the test's client
  restarts, pid reuse refused, group stop.
- `providers/podman` tests run only when `LOOM_TEST_PODMAN_SOCKET` is set.

**Proof on a real consumer:** port Mesh's supervision spike to resources. Its ten scenarios
must pass with `IntendPod`, `PodConfirmed`, the `preparing` and `stopping` phases and the
Node's orphan sweep deleted. Add a real `kill -9` of the process, not an in-process cancel.

## 12. Items

| Seq | Item | Done when |
| --- | --- | --- |
| 1 | Schema and generator: `resource` in `sdl`, `schema.Resource`, `AggregateDef.Resources`, constants | `TestTheSchemaRefusesBadResources`; `loom generate --check` clean on a fixture |
| 2 | Table, `ResourceDriver`, `Config.ResourceDrivers`, `New` and `Start` refusals, `loomtest.FakeDriver` | `TestALocalDriverRefusesAnElection`; DDL runs on both stores (`gen/sqlite_ddl_test.go` style) |
| 3 | `Hold`/`Release`/`Restart`, opening in the turn, starting after commit, `Looking.Resources` | the start-once, crash and adopt tests; `TestRestart…`; `TestStartFailures…`; `TestASpecIsLimited` |
| 4 | Watching: `Alive` before looks, notes, `ResourceWatcher` | `TestAnExitReachesTheLook`, `TestAWatchedExitWakesTheLoop` |
| 5 | Stopping and ending: reverse release, the ending state, `stop_failed` | `TestLookDoneReleasesInReverse`, `TestAStopThatFails…` |
| 6 | Orphan sweep and supervision | `TestAnOrphan…`, `TestTheSweepStops…`, `TestAParkedLoop…` |
| 7 | Reading and operating: `Client.Resources`, CLI, console, telemetry, delete and retention | CLI tests; `delete` refuses or stops; retention keeps current attempts |
| 8 | `providers/proc` | its tests on Linux and macOS |
| 9 | `providers/podman` | its tests against a real socket |
| 10 | Docs: DESIGN.md grammar and runtime sections, README, `docs/features.md`, the agent skill; ADR 0021 accepted | `loom` docs checks; the Mesh spike ported (section 11) |

Items 1–7 are the feature. Items 8–9 can run in parallel once item 3 lands.

## 13. Not in this spec

- Moving a resource from one loop to another, such as a warm pod handed to the next lease.
- A supervisor seeing its children's resources in `Looking.Children`.
- Starts that take minutes and resume, as a cloud VM would. `start_timeout` caps a start today;
  a remote driver may need `Start` to return a pending handle that `Alive` later reports as
  running.
- Resource limits or quotas across loops (how many pods a node may hold). That is the service's
  own logic, which `Client.HeldResources` makes cheap to write.

## 14. Open questions

1. **`Alive` before every look.** Is that the right floor, or should a non-watcher's liveness
   come only from the sweep, every `LoopEvery`? Polling before looks gives fresher notes at one
   call per resource per look.
2. **Ending.** Should an ending loop count as live for `@supervised_by` parents, which today
   get `ChildDone` at `LookDone`? Proposed: `ChildDone` is sent when ending finishes, not when
   it starts.
3. **Secrets in specs.** Is "names, never values" enough, or should `Hold` reject a spec that
   holds anything matching Loom's PII and secret markers (`pii.go`)?
