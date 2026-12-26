# Replay a captured instance

Capture one workflow instance from a store, load it into an empty one, and run a
build on it to see what that build does next. No live call that goes through Loom
is made. Use it to try a change on what a real run left behind.

## A fixture can hold customer data

**Treat a fixture as a copy of the store.** It holds event payloads, messages,
agent asks and answers, effect results and stored commands.

- Most `@pii` fields are sealed in it, but their wrapped data key is in it too:
  whoever has the fixture and the master key can read them.
- Events not yet published hold their `@pii` fields **in plain text**, as the
  outbox does.
- `Shred` does not reach a fixture. Delete the fixtures of a subject who must be
  forgotten.
- The record of a replay holds commands and results in plain text.

Loom captures only when you call `CaptureFixture`. No runner, hook, endpoint or
command calls it. Capture one only when you need it, keep it where that data may
be, and do not commit one of production to a repository.

## Capture

```go
f, err := client.CaptureFixture(ctx, loom.CaptureOptions{
    Aggregate: "Release", Namespace: "north", ID: id,
})
raw, err := json.Marshal(f) // the file format
```

It reads in one transaction and writes nothing. The instances that this one
supervises come with it while their loops run. Name others in `Also`, such as a
child that has ended, or an instance that this one sends commands to. A replay
treats an instance that is not in the fixture as one with no events.

`At` is the time of the capture, where a replay starts. It is now unless you set
it, for example when you capture from a backup.

An aggregate with `@table` cannot be captured. The capture reads all timers of
the namespace and the whole effect journal of the service to find the instance's
rows, so on a large store prefer a copy.

### What is not kept

Everything else about the instance is in the fixture, and it loads into either
kind of store. `loom.FixtureOmissions()` gives this list to a program.

| Left out | Why |
| --- | --- |
| `loom_events.archive_state`, `loom_event_archive` | an archived payload is captured in its event |
| `loom_checkpoints` of projections | a replay folds the events again |
| `loom_effects` of other events | they are not of this instance |
| `loom_delivery_versions` of other events | they are not of this instance |
| `loom_batch_items` of other instances | `loom_batches` still counts them |
| `loom_resource_audit` entries that name no instance | who bound and trusted the installation |
| `loom_entities` | projections fold them again |
| `loom_records` | not part of a workflow instance |
| `loom_dedup`, `loom_dedup_blocks` | receipts of other services' events |
| `loom_idempotency` | callers' keys, linked to no instance |
| `loom_event_floors`, `loom_instances` | facts of the store and its processes |
| `loom_setting_changes` | the current settings are captured |
| `loom_entity_revisions`, `loom_page_scopes`, `loom_page_keys`, `loom_shred_epochs` | bookkeeping of caches and lists |

## Replay

```go
cfg := serviceConfig()              // the build to try
cfg.SQLitePath = t.TempDir() + "/replay.db"
r, err := loomtest.OpenReplay(ctx, cfg, f)
defer r.Close(ctx)
err = r.Run(ctx, 10*time.Minute)    // of the replay's own time
rec, err := r.Record(ctx)
```

Use an empty store made for it. `loomtest.ReplayFixture` does all four steps.

`Run` does what is due, moves the clock to what is due next, and stops after the
span you give. It does one thing at a time, always in the same order. Each
instance looks once a minute, so four hours of two instances took 6 seconds on
SQLite and 21 on PostgreSQL. To see a deadline that is days away, set `f.At`
shortly before it.

### What is refused

Each refused call is counted in `Record.Refused` by kind, name and key.

| Call | What happens |
| --- | --- |
| `Once`, `Do`, `OnceReconciled` | a settled effect returns its **recorded result**; any other is refused, and the reaction ends there |
| Mesh | an offer is refused, and the request stays open |
| Resource drivers | every call to the backend is refused, and the attempt stays as it was; specs are still checked |
| Bus | publishing and subscribing are refused |
| Hooks of `Config` | counted and not called, `Reconcile` too |
| Blob store, and key wrappers other than `LocalKeys` | refused |

Archive stores and caches are not used, and nothing is archived. `Client.Every`
functions and schedules do not run. The replay's client reads the store, but
`Start` refuses.

### What Loom cannot refuse

**Loom cannot stop a callback that opens its own connection.** A look, a command
handler, a policy, a reaction or a projection that calls an HTTP API, a database
or a client it was built with reaches it for real, as often as the replay runs
that code. Give such code a substitute, or run the replay where it has no network
and no credentials.

## Compare two builds

A record holds the commands, the deadlines, the effects with their keys, the
repairs with their digests, the refused calls and the failures, in a fixed order.
The same build on the same fixture for the same span gives an equal record.

```go
found, err := before.Compare(after, "commands.data.run_id")
// commands[0].data.text: "yes", then "no"
```

`Compare` ignores the paths you name, written without indexes. Use that for what
your code makes up on every run. A handler that calls `uuid.New` or `time.Now`
gives a new value each time. In a look, `loom.LookingAt(ctx).At` is the replay's
time.

The fixtures that Loom tests itself with, and how they were made, are in
[testdata](../../internal/e2e/replayfixture/testdata/README.md).
[ADR 0018](../adr/0018-a-run-is-forked-and-re-run-from-a-step.md) describes a fork,
which re-runs an instance inside the live service and does make new calls.
