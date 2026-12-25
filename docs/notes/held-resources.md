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

Names match `[a-z][a-z0-9_]*`. The parser refuses, with file and line, a
resource outside a `@loop` aggregate, a repeated name, a clash with an agent, a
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

A spec is a JSON object of at most 64 KiB in the driver's own closed schema.
Name a trusted template in it. A secret is only ever a reference
(`loom.ResourceSecretRef`) whose alias is in `Config.ResourceSecretRefs`. Loom
refuses unknown fields and its own secret and PII markers, but cannot recognize
every secret in free text.

Test a look without a store or driver with `loomtest.LoopScenario`, and the
runtime with `loomtest.FakeDriver`. [Test it](#test-a-service-that-holds-resources) has the setup.

### A complete look

`Lease`, `MarkLeaseRunning`, `CloseLease` and `LeaseResourcePod` are what
`loom generate` writes, without the `loomgen.` prefix. `TestHeldLeaseLook` in
[`held_lease_test.go`](../../loomtest/held_lease_test.go) runs exactly this code
for each case, and fails if the two differ.

```go
var job = podman.Spec{Template: "job"}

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
	switch pod.Status {
	case loom.ResourceExited, loom.ResourceGone, loom.ResourceStartFailed:
		if mayRunAgain(pod) {
			return nil, loom.Restart(ctx, LeaseResourcePod, job)
		}
		return []loom.Command{&CloseLease{CommandBase: this}}, nil // the next look is at 1
	}

	// 3. Say on every look that it is wanted. Only the first one opens it.
	if err := loom.Hold(ctx, LeaseResourcePod, job); err != nil {
		return nil, err
	}

	// 4. Wait. Loom looks again when the pod's state changes.
	if pod.Status != loom.ResourceRunning {
		return nil, nil
	}

	// 5. It runs. Act on that once for each attempt.
	if lease.Running != pod.Attempt {
		return []loom.Command{&MarkLeaseRunning{CommandBase: this, Attempt: pod.Attempt}}, nil
	}
	return nil, nil
}

// mayRunAgain is this job's own rule: three attempts, and none after one that
// may have done its work.
func mayRunAgain(pod loom.ResourceRecord) bool {
	if pod.Attempt >= 3 {
		return false
	}
	switch pod.Status {
	case loom.ResourceStartFailed:
		return true // proved never to have run
	case loom.ResourceExited:
		return pod.Last != nil && pod.Last.ExitCode != nil && *pod.Last.ExitCode != 0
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

## Turn it on

Nothing here runs unless it is configured. A service whose schema declares no
resource needs none of it.

| `loom.Config` field | Meaning | Default |
| --- | --- | --- |
| `ResourceDrivers` | Drivers by the name the schema uses. `New` refuses a missing one and warns of an unused one | required with resources |
| `ResourceInstallationID` | A UUID that is this installation's alone and never changes | required with resources |
| `ResourceRunner` | Lets this client call the drivers. Without it intents are only recorded, and a loop that holds a started resource cannot end | off |
| `ResourceStateDir` | Absolute, persistent directory on this host with the controller's lock | required with a local driver |
| `ResourceHostID` | This host's name, stable and unique | required with a local driver on PostgreSQL |
| `ResourceSecretRefs` | Aliases that specs may name | none |
| `ResourceFreshness` | How old an observation may be at a look before it is refreshed | `LoopSoon` (1s) |
| `ResourceSweepCleanup` | Lets the sweep stop orphans. Off, it only reports them | off |
| `ResourceOrphanGrace` | How long every sweep must suspect an orphan, and at least two sweeps | `2*LoopEvery` (2m) |
| `ResourceSweepMax` | With more orphans than this, none is stopped | 50 |

Call `Client.Migrate`, then bind and trust the store ([First
binding](#first-binding)). `Client.Start` refuses a store that is not bound, or
is bound to another installation or host. A store that is bound and not trusted
starts **quarantined**: loops run, and no resource starts or stops.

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

## What a driver must guarantee

`loom.ResourceDriver` is implemented outside the core. Loom relies on this:

| Method | Must hold |
| --- | --- |
| `ValidateSpec` | Pure, with a closed schema (`loom.DecodeResourceSpec`) |
| `Start` | `*loom.ResourceNotStarted` only as proof that nothing started and nothing is pending. Any other error leaves the start uncertain |
| `ReplaySafe` | True only if a start is atomic create-or-adopt and deduplicated for the whole attempt, also after exit and removal |
| `Find` | An exact owned match, authoritative absence, or an error. Another owner is an error |
| `Alive` | `running`, `exited` or `gone` only when confirmed. A timeout is an error, not a death |
| `Stop` | By immutable identity, repeatable. Nil only for confirmed removal or verified absence |
| `List` | The whole scope or an error, never a part |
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
| `unknown`, no deadline shown | A probe failed. The last confirmed state stands | `reconcile` | Loom probes again. [Repair the backend](#unknown-outcome) |
| `unknown`, before its deadline | A start got no usable answer, and no instance is found | `reconcile` | Loom looks again |
| `unknown`, past its deadline | The same, and the driver cannot tell | `resolve` | **An operator**: [manual resolution](#manual-resolution) |
| `exited`, `gone` | Confirmed end | `decide` | The loop restarts or releases it |
| `start_failed` | Proved not to have started within `start_timeout` | `decide` | The loop |
| `stopping` | To be released | `release` | Loom |
| `stopping`, error `stop_failed` | Not confirmed gone after three `stop_timeout`s | `release` | Loom retries every minute. The loop is told. **Repair the backend** |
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
  and every `LoopEvery`, and reported. A stop needs `ResourceSweepCleanup`, a
  trusted store, the lead, complete inventories and the whole grace.

`Error` on records and notes is one of `not_started`, `start_unresolved`,
`stop_failed` and `driver_error`. A driver's own text is never shown.

Alert on these metrics. Their labels are the service, driver, operation and
outcome only:

| Metric | Watch for |
| --- | --- |
| `loom.resource.held` | Attempts by driver and status. `unknown` that stays needs a person |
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
- **Remote drivers on PostgreSQL** are worked on by the elected leader alone.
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
| `INSTALLATION`, `HOST_ID` | From a record kept **apart** from the store and the service's configuration. `HOST_ID` is empty if `ResourceHostID` is not set |
| `ACTOR`, `EVIDENCE` | Who decides, and a reference such as a ticket number |
| `BINDING` | `incarnation` as `reconcile` prints it. A trust reset changes it |
| `AGGREGATE`, `NAMESPACE`, `ID`, `RESOURCE` | The loop instance and the resource's name, from `list` |
| `INCARNATION`, `ATTEMPT`, `EPOCH`, `OUTSIDE` | The attempt's own `incarnation`, `attempt`, `epoch` and `outside`, from `list` |

Rules for all of it:

- `list` and a bare `reconcile` change nothing. Run them first.
- A refusal prints a code such as `refused_stale`, has changed nothing and is
  audited. A command stopped earlier, by a missing flag, a wrong `--confirm` or
  `refused_request`, is not on record. Read again before you repeat either.
- "The outcome is unknown" means just that. Read the state before repeating.
- Never edit or delete rows of the `loom_resource*` tables.
- Decisions write intent. A client with `ResourceRunner` has to run for anything
  to start or stop.

**What was tested:** `TestResourceRunbook` in
[`runbook_test.go`](../../cli/resources/runbook_test.go) reads the commands and
queries below from this file and runs every one of them, on **SQLite only** and
with a backend in memory. The runbook was not run on PostgreSQL. The queries use
no syntax of either store's own, but on PostgreSQL they are untested too. Blocks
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

3. Trust it. This needs every driver's whole inventory, and is refused
   (`refused_unaccounted`) while an instance is listed that the store does not know.

   ```sh
   leasectl resources reconcile --trust --installation "$INSTALLATION" --host "$HOST_ID" \
     --binding-incarnation "$BINDING" --actor "$ACTOR" --reason "inventory checked" --evidence "$EVIDENCE"
   ```

4. Start the service, and check what it holds.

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
| `conflicting` | Incomplete metadata, or another owner, spec or instance than on record. `unrecognized` hides a name Loom did not write |

Work in progress can show up as a difference, so repeat it before you act.
`refused_inventory` means that a driver could not list everything, or refused to:
see [refused sweep](#refused-sweep).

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

### Backup restore and trust reset

A restored store cannot know that it was restored. Until its trust is reset,
everything started since the backup looks orphaned.

1. Stop every controller of the service. Set `ResourceSweepCleanup` to false.
2. Restore the store. Run `Client.Migrate`. **Do not start the service.**
3. Read the binding. It still says `"trusted": true`, from before the backup. Put
   its `incarnation` in `BINDING`, and keep the report.

   ```sh
   leasectl resources reconcile
   ```

4. Reset the trust. This quarantines the store and mints a new incarnation, so
   that later attempts cannot repeat an identity the backup has forgotten. Put
   the **new** `incarnation` in `BINDING`.

   ```sh
   leasectl resources reconcile --reset-trust --installation "$INSTALLATION" --host "$HOST_ID" \
     --binding-incarnation "$BINDING" --actor "$ACTOR" --reason "restored from backup" --evidence "$EVIDENCE"
   ```

5. Trust it again.

   ```sh
   leasectl resources reconcile --trust --installation "$INSTALLATION" --host "$HOST_ID" \
     --binding-incarnation "$BINDING" --actor "$ACTOR" --reason "inventory reconciled" --evidence "$EVIDENCE"
   ```

   `refused_unaccounted` lists the instances started since the backup, and adopts
   nothing. Settle each of them, then repeat this step:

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

     A regular `resources list --json`, kept apart from the store, has all of
     this but the spec.
   - **End it** with the backend's own tools, by its immutable ID.

6. Start the service. `adopted` instances keep their names and are not started
   again. `missing` attempts are looked for, not declared dead. A request
   that the backup shows as not started is looked for before any start. If there is
   no instance and the driver is not `ReplaySafe`, it ends up as `resolve`.
7. An adopted instance whose loop is not in the backup has nobody to release it.
   Do it for them:

   ```sh
   leasectl resources release --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID" --resource "$RESOURCE" \
     --incarnation "$INCARNATION" --attempt "$ATTEMPT" --actor "$ACTOR" --reason "its loop was not restored" --confirm "$OUTSIDE"
   ```

8. Set `ResourceSweepCleanup` again only after `reconcile` shows no orphans you
   cannot explain.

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
   | `next="reconcile"`, no `deadline` | A probe failed. Check the backend: its service, socket and permissions. `last` and `confirmed` say what was last known |
   | `next="reconcile"` with a `deadline` | A start is unsettled. Repair the backend if it is down, and wait |
   | `next="resolve"` | Go on with [manual resolution](#manual-resolution) |

3. Check that it recovered. The loop gets a `recovered` note, and the instance is
   the same one.

   ```sh
   leasectl resources list --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID"
   ```

To give the resource up instead, release it as in [Late start](#late-start).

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
expires: a minute and a few seconds at most after the last renewal. Then the next
controller looks for the instance and adopts it. No command clears a claim, and
none is needed.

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
   that is what is missing, or the store is quarantined.
4. Check that the epoch rose and the outside name did not change.

   ```sh
   leasectl resources list --aggregate "$AGGREGATE" --namespace "$NAMESPACE" --id "$ID"
   ```

An answer that still arrives from the old claim is refused and counted in
`loom.resource.claims.stale`.

### Over-limit sweep

The sweep logs an error and stops **none**, because so many orphans usually mean
a wrong or restored store.

1. Confirm it. `evidence` has the number of orphans and the limit, and `reason`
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
5. Check what is left before you turn cleanup on again.

   ```sh
   leasectl resources reconcile
   ```

### Refused sweep

One instance whose identity is in doubt stops the whole sweep: if one is not what
it seems, the others may not be either. While it is there, **no orphan of any
driver is stopped**, and every suspect's grace starts over. This is deliberate,
and no setting turns it off. What is held goes on: it is still probed, released
and started.

| Outcome | Means | `reconcile` says |
| --- | --- | --- |
| `refused_ownership` | A driver lists an instance with incomplete metadata, or metadata that contradicts the store: another owner, spec or instance than its attempt's, or one listed twice | It lists it under `conflicting` |
| `refused_inventory` | A driver refused to list. `providers/podman` does so for a container or pod of this installation whose labels it cannot trust. A backend that does not answer looks the same | `refused_inventory` as well, with the driver's name |

A **trusted** store stays trusted. On a quarantined one `TrustResources`
(`reconcile --trust`) is refused as well, with `refused_unaccounted` for the first
form and `refused_inventory` for the second. Until it succeeds, no resource
starts or stops.

**Where it shows.** The metric `loom.resource.sweeps` counts **every** sweep, with
its outcome in `loom.resource.outcome`. The warning `resource sweep refused` and
the audit row are written only when the outcome **changes**, or a new controller
takes over. One old row can therefore mean that sweeps are still refused. A sweep
that is complete again writes no row.

Alert on the metric, if one of these lasts for more than a few sweeps:

| Outcome | Go to |
| --- | --- |
| `refused_ownership`, `refused_inventory` | This section |
| `over_limit` | [Over-limit sweep](#over-limit-sweep) |
| `refused_quarantined`, `refused_unbound`, `refused_installation_mismatch`, `refused_host_mismatch` | [First binding](#first-binding), or [trust reset](#backup-restore-and-trust-reset) after a restore |
| `sweep_failed` | The store does not answer |

Alert also if no sweep is counted for some minutes: then no controller sweeps. A
single `refused_leadership`, `refused_stale` or `refused_claimed` is normal when
the lead or an attempt changes hands.

1. See since when, and whether cleanup is on (`reason`). The warning's `error` in
   the controller's log names the driver.

   ```sql
   SELECT at, outcome, reason, actor
   FROM loom_resource_audit
   WHERE service = 'lease' AND action = 'sweep' AND evidence = ''
   ORDER BY id DESC
   LIMIT 10
   ```

2. Find the instance. This changes nothing.

   ```sh
   leasectl resources reconcile
   ```

   - With `conflicting`, `outside` is the attempt that it contradicts.
     `unrecognized` hides a name that Loom did not write, so look for it at that
     driver's backend.
   - With `refused_inventory`, first check that the backend answers. If it does,
     look there for an instance that breaks the driver's rules.

   For Podman, list what the driver reads. Set `SOCKET` to the path in
   `podman.Config.Socket`:

   ```console
   podman --url "unix://$SOCKET" ps --all --no-trunc \
     --filter "label=io.github.go-apis.loom.installation=$INSTALLATION" \
     --format '{{.ID}} {{.Names}} pod={{.Pod}} infra={{.IsInfra}} {{.State}} {{.CreatedAt}}'
   podman --url "unix://$SOCKET" pod ps --no-trunc \
     --filter "label=io.github.go-apis.loom.installation=$INSTALLATION" \
     --format '{{.ID}} {{.Name}} {{.Status}} {{.Created}}'
   ```

   Put a suspect's full ID in `CONTAINER`, and read its labels (for a pod,
   `podman pod inspect` and `.Labels`):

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
   another name.

3. Check whose it is. Compare the backend's name and the `name` label with
   `outside` here:

   ```sh
   leasectl resources list --json
   ```

   | The instance | Is |
   | --- | --- |
   | Its own name is the `outside` of an attempt, and its labels agree | That attempt's. **Do not remove it.** Release the attempt if it has to go ([parked release](#parked-release)) |
   | Its own name is such an `outside`, and its labels are missing or differ | Not proven to be anybody's. Loom does not touch it. Ask who made it |
   | Its `name` label is such an `outside`, its own name is not | A copy. Ask who made it. The original stays. Until the copy is gone, an uncertain start of that attempt cannot be settled either |
   | Neither | Of no attempt held now. Ask who made it, by image, labels and time of creation. If the store was restored or replaced, remove nothing: go to [backup restore and trust reset](#backup-restore-and-trust-reset) |

   If you cannot tell, leave it. All that waits is the removal of orphans.

4. Clear it. Keep the output of the inspection as evidence. Stop and remove it
   by the **full immutable ID** that you inspected, never by a name or a label:
   another instance can have those by now, and a copy shares its labels with the
   original. Whoever needs its work starts it again without Loom's labels.

   ```console
   podman --url "unix://$SOCKET" stop "$CONTAINER"
   podman --url "unix://$SOCKET" rm "$CONTAINER"
   ```

   For a pod, use `podman pod stop` and `podman pod rm`. A container inside a
   held pod belongs to that attempt: release the attempt instead.

5. Confirm that nothing is in doubt any more. `conflicting` is empty, and the
   command is not refused. There can be more than one, so repeat from step 2
   until it is so.

   ```sh
   leasectl resources reconcile
   ```

6. Confirm that sweeps are complete again: within `LoopEvery` (a minute)
   `loom.resource.sweeps` counts the outcome `complete`, and goes on doing so.
   The controller logs `resource sweep complete again` once. Orphans are stopped
   only after a whole new `ResourceOrphanGrace`, and only with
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
| `refused_quarantined` | The store is not trusted |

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
| Binding, restore, trust | [`resource_trust_test.go`](../../resource_trust_test.go), [`resource_binding_test.go`](../../resource_binding_test.go) |
| Claims and starts | [`resource_claim_test.go`](../../resource_claim_test.go), [`resource_plan_test.go`](../../resource_plan_test.go), [`resources_start_test.go`](../../internal/e2e/resources_start_test.go) |
| Release and endings | [`resource_release_test.go`](../../resource_release_test.go), [`resources_release_test.go`](../../internal/e2e/resources_release_test.go) |
| Observation, parking | [`resources_watch_test.go`](../../internal/e2e/resources_watch_test.go) |
| Sweeps, their limit and refusals | [`resource_sweep_test.go`](../../resource_sweep_test.go), [`resources_sweep_test.go`](../../internal/e2e/resources_sweep_test.go) |
| The complete look, and what `loomtest` offers | [`held_lease_test.go`](../../loomtest/held_lease_test.go), [`resource_store_test.go`](../../loomtest/resource_store_test.go) |
| Operator decisions | [`resource_operate_test.go`](../../resource_operate_test.go), [`cli/resources`](../../cli/resources/run_test.go) |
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
| Processes on macOS | None. The code type-checks | A run on a Mac |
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
