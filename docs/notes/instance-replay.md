# Replay a captured instance (a trial)

**This is a trial. The API, the file format and what a replay does may change, and [some things do not hold yet](#what-does-not-hold-yet).** Use a fixture
for debugging, in a store of its own, never in one that holds real data.

Capture one workflow instance from a store, load it into an empty one, and run a
build on it to see what that build does next. No live call that goes through Loom
is made. Use it to try a change on what a real run left behind.

It is an API only: `Client.CaptureFixture`, `Client.LoadFixture`, and `OpenReplay`, `Run` and `ReplayFixture` in `loomtest`. No command does it. The command
`verify-replay` is [something else](replay-verification.md), and not part of the trial.

## What does not hold yet

These are gaps of the trial. **What a replay leaves undone is missing from the record of every build**, so two equal records do not show it. Look for these before you trust one.

**A process can pass over new events in silence.**

- When: the newest events of the store were deleted, as with `DeleteStream`, after a process had passed them. The fixture's `head` is then below the checkpoint of that process,
  and new events get numbers that it has passed.
- You see: its reactions to the first new events are missing from the record. There is no failure.
- Instead: before you load the fixture, raise `f.Head` to the highest `global_seq` in `f.Tables["loom_checkpoints"]`.

**Instances that share a data key do not load together.**

- When: a stream with `@pii` data and its fork are both in the fixture, or two forks of one stream, or two instances of different aggregates with the same ID in one namespace.
- You see: `LoadFixture` and `OpenReplay` fail with `load fixture: loom_keys` and a broken unique constraint. Nothing is loaded.
- Instead: capture them one at a time. If you need them together, keep only one of each repeated row in `f.Tables["loom_keys"]` and `f.Tables["loom_key_aliases"]`.

**A new dead letter can get the ID of a dismissed one.**

- When: the fixture holds a dismissed letter with a higher ID than each open one, or no open one.
- You see: `DismissDeadLetter` on the new letter fails with a broken unique constraint. `Run` dismisses nothing, so it is not affected.
- Instead: do not dismiss letters in a replay. `DeadLetters` and `RedriveDeadLetter` work.

**On PostgreSQL an erased field can fail to open.**

- When: `v0.223.0` or older gave the stream a new key after a `Shred`, and an event from before it is less than 5 seconds older than that key. PostgreSQL tells the two apart by the
  transactions that wrote them, and a load writes everything in one.
- You see: what loads that instance fails with `message authentication failed`, although the service that it was captured from reads the field as erased.
- Instead: set `minted_after` of the key's row in `f.Tables["loom_keys"]` to the `global_seq` of the last event from before the `Shred`. The erased values stay erased.

**The release of a resource that never started can stay undone.**

- When: the start of an attempt was tried and certainly made nothing, as after a `ResourceNotStarted`, and the attempt is then to be released. It is `requested`, or `start_failed` without a handle.
  The live service releases it without a call.
- You see: `Client.Resources` of the replay goes on saying `stopping` for it. What is to replace it does not start, so its refused `resource.start` is missing from the
  record. For a failed start there is a refused `resource.find` that the live service does not make.
- Instead: capture the instance once `Client.Resources` of the service says `released`. Otherwise draw no conclusion about that resource and what replaces it.

**Items of a batch can stay pending.**

- When: a batch has more than 100 items due, and the store fails twice in a row to note how an item ended. Each time the replay leaves that chunk of 50, and after the second it stops asking.
- You see: `Run` returns with items beyond the first 100 `pending`, and `Record.Failures` has one failure of `batches` for that time.
- Instead: call `Run` again. It does the pending ones at once, and those that were under way 2 minutes later, as after a crash. `Client.GetBatch` says how many are done.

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

Stored commands (timers, batch items and the dead letters of timers) are asked for their `CommandTarget`, as they are when they run.
Capture with a build that can read them: of one that it cannot, only the fields `namespace` and
`aggregate_id` of its JSON are looked at, and if they do not name the instance it is left out.

An aggregate with `@table` cannot be captured. The capture reads all timers of
the namespace and the whole effect journal of the service to find the instance's
rows, so on a large store prefer a copy.

### What is not kept

Everything else about the instance is in the fixture, and it loads into either
kind of store, but for [what does not hold yet](#what-does-not-hold-yet). `loom.FixtureOmissions()` gives this list to a program.

| Left out | Why |
| --- | --- |
| `loom_events.archive_state`, `loom_event_archive` | an archived payload is captured in its event |
| `loom_checkpoints` of projections | a replay folds the events again |
| `loom_effects` of other events | they are not of this instance |
| `loom_delivery_versions` of other events | they are not of this instance |
| `loom_delivery_attempts` | it is of attempts that are under way in the store, and a loaded instance has none |
| `loom_batch_items` of other instances | `loom_batches` still counts them, so a batch with unfinished ones among them never completes in a replay |
| `loom_resource_audit` entries that name no instance | who bound and trusted the installation |
| `loom_entities` | projections fold them again |
| `loom_records` | not part of a workflow instance |
| `loom_ledgers`, `loom_ledger_accounts`, `loom_ledger_transfers`, `loom_ledger_entries`, `loom_ledger_balances`, `loom_ledger_pending`, `loom_ledger_batch_refusals`, `loom_ledger_total_rules`, `loom_ledger_total_steps`, `loom_ledger_totals` | not part of a workflow instance |
| `loom_dedup`, `loom_dedup_blocks` | receipts of other services' events |
| `loom_idempotency` | callers' keys, linked to no instance |
| `loom_event_floors`, `loom_instances`, `loom_timer_files` | facts of the store and its processes |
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

**A store that is in use is refused before anything in it changes.** If `cfg` still names a live store,
`OpenReplay` fails when it finds a row in any `loom_` table, of any service. It has only read by then: no table,
column, index, row or SQLite side file is added. A store that was migrated and has no rows works,
and what `Migrate` itself writes, such as what a ledger declares, does not count. On
PostgreSQL, the tables of every schema on the connection's search path count. To replay in a schema beside a live
one, name only that schema in the search path. A SQLite store that a crash left with a rollback journal cannot be
read without a change, and is refused as well. `Client.LoadFixture` has no such check: it needs a store
that you migrated already.

`Run` does what is due, moves the clock to what is due next, and stops after the
span you give. It does one thing at a time, always in the same order. Each
instance looks once a minute, so four hours of two instances took 6 seconds on
SQLite and 21 on PostgreSQL. To see a deadline that is days away, set `f.At`
shortly before it.

- **It ends at that time**, once everything due by then is done, also what the last step led to, but for [what does not hold yet](#what-does-not-hold-yet). `Run(ctx, 0)` does
  what is due now.
- **The span is cut to whole microseconds**, as the stores keep times: 1 second and 1 nanosecond is 1 second, and
  999 nanoseconds are 0, however often you ask for them. `r.Now()` is the time it came to.
- All runs of a replay together can go 292 years from the capture. A run that would end later, and a negative
  span, is an error and changes nothing.
- **What was under way at the capture goes on when its claim lapses**, as after a crash of the live process: a batch item
  2 minutes after it was claimed, a look, a timer or a redrive at the end of its lease. Batches that an
  older release left with every item done complete at once.
- What a resource driver or the watchdog's hooks (`OnDeadLetter`, `OnRunnerLag`, `OnEffectInDoubt`) are due to be asked is refused at the
  next time that something else is due, or at the end of the run. The clock does not stop for these calls alone, as nothing comes of them. All that are due by the end
  of the run are refused and counted, however many.
- A runner that fails is in `Record.Failures`, once for each time of the replay. It is tried again while others still have work at
  that time, and then when something else is due or at the end of the run. What only fails is still
  undone when `Run` returns.
- A build that keeps making work for itself with no delay ends the run with an error, after 10,000 rounds at one time.

### What is refused

Each refused call is counted in `Record.Refused` by kind, name and key. The refusal stands where the call
would be made, or in place of what would be called, so nothing that changes in the replay's store meanwhile lets one through.

| Call | What happens |
| --- | --- |
| `Once`, `Do`, `OnceReconciled` | a settled effect returns its **recorded result**; any other is refused, and the reaction ends there, whatever it does with the error. Calls that it makes side by side are all refused and counted |
| Mesh | an offer is refused, and the request stays open |
| Resource drivers | every call to the backend is refused, and the attempt stays as it was; specs are still checked |
| Bus | publishing and subscribing are refused |
| Hooks of `Config` | counted and not called, `Reconcile` too |
| Blob store, and key wrappers other than `LocalKeys` | refused; of `MultiKeys` only its `LocalKeys` answer |

Archive stores and caches are not used, and nothing is archived. `Client.Every`
functions and schedules do not run. The replay's client reads the store, but
`Start` refuses.

A replay writes nothing to the journal for a call that it refuses. A reaction that
does not wait for a call it makes in a goroutine can answer before that is refused. Its commands are then dispatched, as
they are in the live service, and the call is refused and counted all the same.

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

## Compare two policy revisions

What would a finished [operation](workflow-recovery.md#migrating-the-policy-of-an-operation) have
asked for under another policy revision? `CompareOperationPolicy` goes through its recorded history and
lists each child whose commands differ, with both commands. It needs the migration to that
revision in `Config.OperationMigrations`:

```go
got, err := r.Client.CompareOperationPolicy(ctx, parentRef, planID, loom.OperationPolicyTrial{
    To:       "2",
    Build:    commandFor, // func(loom.OperationPolicy, loom.OperationAction) (loom.Command, error)
    Supports: supports,   // as the looks pass it to AdvanceOperation
})
for _, child := range got.Children {
    for _, c := range child.Commands {
        // child.Child, c.Action, c.Attempt, c.Recorded, c.Compared
    }
}
```

`r` is a replay as above, with the gaps of the trial. The service's own client works too, without them: the comparison only reads.

- **The history gives the actions**: every start, stop and hand-off, with its attempt. A policy cannot
  change those, since order, deadlines and limits are frozen in the plan and the finishes are those that
  were reported. A child that never got a command is not in the list.
- **`Build` makes both commands**, since Loom does not store those of the past: one under the policy that was in use
  then, also after a migration, and one under the policy tried. So the build must still read the old
  policy. A change of the code of `Build` itself does not show here: use
  [Compare two builds](#compare-two-builds) for that.
- **Nothing is dispatched or written.** As in a replay, Loom cannot stop a `Build`, a `Supports` or a migration
  that makes a call of its own. They must only compute. Each call gets a copy of the policy and the action, so one
  that works in place hides no difference.
- `Unsupported` names every child that `Supports` refuses under the new policy. In a live run
  one such child holds the whole operation while it is unfinished. Here only its own commands are missing.
- `Ignore` takes paths as `Compare` does, such as `"commands.data.run_id"`. A command that contains the
  policy's revision differs for every child unless you name that field.
- Refused: an operation that has not finished, and one whose history does not go back to its first turn
  (`ErrOperationHistoryGap`), as from a Loom before operation history. For an open operation, use the `DryRun` of
  `MigrateOperation`.

The report holds commands in plain text.

## Loom's own fixtures

The fixtures that Loom tests itself with, and how they were made, are in
[testdata](../../internal/e2e/replayfixture/testdata/README.md).
[ADR 0018](../adr/0018-a-run-is-forked-and-re-run-from-a-step.md) describes a fork,
which re-runs an instance inside the live service and does make new calls.
