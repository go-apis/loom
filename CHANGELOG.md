---
summary: Notable changes to loom by release, newest first; starts at v0.54.0, the timer-lock incident fix.
---

# Changelog

Notable changes to loom, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Every merge to
`main` is tagged automatically ([ADR 0001](docs/adr/0001-ci-and-release-tagging.md)):
the next MINOR by default, or the next PATCH for a PR labelled `patch`. This
file starts at v0.54.0. For earlier releases, see the git history and tags.

## [Unreleased]

### Before you upgrade

From `v0.223.0`, in this order. If several services share the database, each goes through these steps with its own build, and `orders` stands for its name. What
concerns all of them says so.

1. **Check the size of the pool (PostgreSQL).** `Start` now refuses one that is too small. **A `MaxConns` of 5 is always enough for it, or 5 + `StepConcurrency` if you set
   that.** This is for each client: if several share a pool, add them up. Some can do with less, and a busy one needs more ([the exact rule](docs/cloud-run.md#postgres-connections)).
2. **Build with this release and run `loom generate`**, in one change. Do not declare a version (`@v`) yet ([why](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits)).

   **First look for code that waits, inside an open transaction, for something that a timer or a process has to do**, in a handler, a reaction or anywhere
   else, and commit before the wait ([why, and what to do](docs/cloud-run.md#waits-inside-a-transaction)). This holds for every setting, also for one timer
   at a time: the store cannot see such a wait, and it can last for ever. `v0.223.0` got through these two on PostgreSQL, and this release does not:
   - The transaction holds the row of a timer that another timer cancels too. That one then takes the only slot and waits for the row, and what
     the transaction waits for never fires.
   - The transaction cancels more than 500 earlier timers of one instance, and waits for a later one.

   See also what `Start` refuses now, under [Changed](#changed).
3. **Rehearse steps 4 to 6 on a copy of production size, and choose a quiet time (PostgreSQL).** On these tables `Migrate` builds five indexes, and the writes
   of all services on the database to a table wait until its own are done. Only the first service that migrates builds them ([more](docs/notes/migrations.md#beside-a-running-service)):

   | Table | New indexes |
   | --- | --- |
   | `loom_timers` | `loom_timers_order`, `loom_timers_claimed`, `loom_timers_lane` |
   | `loom_loop_due` | `loom_loop_due_held` |
   | `loom_batches` | `loom_batches_running` |
4. **Back up the database, which holds all its services, and run `Migrate` of the new build** of each service that you upgrade. On PostgreSQL `v0.223.0` can go on serving meanwhile. On SQLite stop every
   service that uses the file before [the backup](docs/notes/shutdown.md#back-up-a-sqlite-store): `v0.223.0` has no `Client.Close`, so cancel the context of `Start` and wait until the process has ended. Then
   `migrate verify` of the new build has to pass, for each service that you upgrade. For a service that stays on `v0.223.0`, `migrate verify` and `migrate apply` fail from now on
   ([take them out of its deploy](#if-you-go-back-to-v02230), step 3).
5. **Give the role that serves its rights on the new tables (PostgreSQL)**, if it is not the role that migrates. All services use these tables, so do it for the role of each
   that you upgrade:

   ```sql
   GRANT SELECT, INSERT, UPDATE, DELETE ON loom_delivery_versions, loom_delivery_attempts,
     loom_operation_migrations, loom_workflow_audit, loom_dismissed_letters TO serving_role;
   ```
6. **Check the streams of each aggregate with `@snapshot`.** This release folds a stream from its events where `v0.223.0` loaded its snapshot, and can so
   come upon an event that is missing or cannot be read. Run [`backfill-snapshots`](docs/notes/snapshot-backfill.md) of the new build, which
   sees to the streams of its own service only:

   ```sh
   ./orders-ops backfill-snapshots --apply > backfill.jsonl
   tail -n 1 backfill.jsonl | jq .done
   jq -c '.batch[]? | select(.outcome == "failed")' backfill.jsonl
   ```

   - `.done` is not `true`: run it again from the start, without `--after`. An interrupted run does not list every stream that failed.
   - A stream failed as `unreadable`: load it with `Client.Load` of the new build. If that works, it loads as in `v0.223.0`: keep its row in `loom_snapshots`.
   - That load fails, or the `reason` is another one: do [what the reason asks for](docs/notes/snapshot-backfill.md#streams-that-get-none) before you start the new build.

   This does not find [a snapshot whose events are all missing](docs/notes/snapshot-backfill.md#what-it-does-not-find), nor a stream that is shredded and gets `@pii` data
   again, which [`v0.223.0` may not be able to read after you go back](docs/notes/shredded-streams.md#going-back-to-v02230).
7. **Start the new build.** On PostgreSQL it can run beside `v0.223.0`, with a higher generation if you use them. Dismiss no dead letter of the
   service until its last `v0.223.0` has stopped.

### If you go back to `v0.223.0`

In this order, for the service that goes back: here `orders`, so put its name into each query. Other services on the database can stay on the new release. The store is kept.

1. **While the new build still runs**, [move back each operation](docs/notes/workflow-recovery.md#migrating-the-policy-of-an-operation) of the service that you moved with `Client.MigrateOperation`,
   and remove its floor `operation policy migrations` as described there.
2. **Before you stop anything, look if the old build can start.** This lists every type of event that the service has stored, with
   [the oldest release that may start](docs/adr/0013-an-event-type-has-a-release-floor.md) on it:

   ```sql
   SELECT event_type, release FROM loom_event_floors WHERE service = 'orders' ORDER BY release DESC;
   ```

   - The old build does not declare one of them: do not go back to it.
   - It declares them all, but one has a higher release than the old build states (`Config.Release` or `LOOM_RELEASE`): its `Start` would refuse. Give
     each such type the release of the old build, here 41. A build that states none is not refused.

     ```sql
     UPDATE loom_event_floors SET release = 41 WHERE service = 'orders' AND event_type = 'OrderPlaced';
     ```
   - **Keep the `@pii` declarations that you have added since `v0.223.0`, in the schema of the old build too**, with the same `Config.Keys`. The new build seals such a field, also in
     the dead letter of a command that `v0.223.0` had scheduled before. With the declaration the old build reads the value. Without it, it takes the sealed text (`pii:v1:…`) for
     the value of a string: a redrive gives that to your code, and removes the letter if your code accepts it. If you cannot keep one, redrive or dismiss the letters
     with that field, let the retries, timers and batches with it end, and let each command plan with it (`loom_plans`) expire or run it, before you stop the new build. [That is not always enough](docs/notes/shredded-streams.md#a-field-that-is-pii-only-in-the-newer-build).
3. **Take `migrate verify` and `migrate apply` of `v0.223.0` out of the deploy.** Both fail for every service on the database, because of 16 columns that this release has added to
   the tables that all share (`extra column; Migrate does not remove it`). **Leave the columns in place**: services on this release use them, and so does the next upgrade:

   | Table | Added columns |
   | --- | --- |
   | `loom_snapshots` | `shape`, `shape_version` |
   | `loom_dedup` | `event`, `dismissed` |
   | `loom_keys` | `minted_after` |
   | `loom_loop_due` | `definition_version`, `version_hold` |
   | `loom_operation_plans` | `definition_version`, `advanced_by` |
   | `loom_operation_runs` | `advanced_by`, `policy_revision` |
   | `loom_effects` | `definition_version`, `ended` |
   | `loom_dead_letters` | `redrive_claim`, `redriving_until`, `retry_key` |
4. **Stop the new build and start the old one**, with its generated code from `v0.223.0`, made from a schema with the `@pii` declarations of step 2:
   - End the requests to the new build. Wait until this lists, as caught up, each projection of the old build and each of its processes that reacts to the
     service's own events. `v0.223.0` [cannot read every event](docs/notes/shredded-streams.md#going-back-to-v02230) that they have yet to pass:

     ```sql
     SELECT runner, NOT EXISTS (SELECT 1 FROM loom_events e WHERE e.service = c.service AND e.global_seq > c.global_seq) AS caught_up
     FROM loom_checkpoints c WHERE service = 'orders';
     ```

     If one is missing or stays behind, the log of the new build names it (`runner step failed`, `log reader failed` or `runner never checkpointed`):
     correct that first. If the reason is `message authentication failed`,
     [shred the stream that it names again](docs/notes/shredded-streams.md#when-it-is-too-close-to-tell), which also erases its new data. If the new build
     does not declare the projection or process any more, deploy the new build with it once more, and let it catch up.

     This check is not complete, since the service can still write by itself after it. If a projection or process of the old build logs
     `message authentication failed`, start the new build again and let it catch up.
   - Stop the new build and repeat step 2, since it could store another type until then. If the old build does not declare that one, start the new build again.
   - Start the old build. On PostgreSQL it can also start before the new one stops, with a higher generation if you use them, but only if it declares every
     type of event that the new one does. If its `Start` refuses, repeat step 2 while the new one serves.
5. **Once the last instance of the service's new build has stopped**, end the [holds](docs/notes/workflow-recovery.md#an-instance-that-no-handler-fits) that it left, and no other
   service's. This lists them:

   ```sql
   SELECT aggregate_type, namespace, aggregate_id FROM loom_loop_due
   WHERE service = 'orders' AND version_hold IS NOT NULL AND parked AND workflow_failure->>'code' = 'no_workflow_handler';
   ```

   For each call `Client.EndWait` of the service's old build, for the wait `loom.looks-failing`. Then see to
   [its streams that were shredded and written again](docs/notes/shredded-streams.md#going-back-to-v02230).
6. To upgrade again, begin at step 4 of the upgrade.

### Withdrawn

- `v0.222.0` is retracted in `go.mod`. It was tagged by mistake on an old design
  commit, and has neither held resources nor the changes of `v0.220.0`. Use
  `v0.223.0` or later. `v0.221.0` is not affected.

### Verified

- Both suites pass on PostgreSQL and SQLite, with and without `-race`, a store of `v0.223.0` migrates
  on both, and both builds work on one PostgreSQL database at the same time. Dispatch and
  snapshots cost what they did ([report](docs/measurements/release-candidate/README.md)). By default
  timers on PostgreSQL are a little slower than in `v0.223.0` (under Changed). With `TimerConcurrency: 4`, a pool of 10 and no processes, timers
  fire 1.9 times as fast as there, and 4.2 times with a 5 ms wait in each ([measurements](docs/measurements/timers.md)).

- **A workflow that v0.223.0 left open goes on after the upgrade as it would have**, on a build with new
  versions too, and after a rollback: the same commands, deadlines, effects with their keys, and repairs. A service that
  declares no version runs as fast as in v0.223.0 ([report](docs/measurements/workflow-versions/README.md)). To deploy
  a new version, follow the [guide](docs/notes/workflow-versions.md): two deploys, so that a rollback holds nothing.

### Changed

- A stream is loaded without the times of its events if no event has `@pii` data, which
  alone needs them. That makes a long stream load faster.
- **Due timers, schedules, `Client.Every` functions and `@retry` reactions still fire one at a time, for every client, on every pool and on both stores.
  The new `Config.TimerConcurrency` fires them side by side**, if a service sets it above 1. Then one call that hangs no longer holds up all the
  others. Functions and reactions that run at once must guard what they share. As many processes react at once as before, whatever it says. If it asks for more than the pool has room for
  beside them, `Start` lowers it, and one warning says to what and which `MaxConns` would do ([the rule](docs/cloud-run.md#postgres-connections)). Reactions to another service's
  events, redrives of `Config.RedriveLadder` and looks of loops are not in that count, so add 2 to `MaxConns` for each that can run at once
  ([why](docs/cloud-run.md#what-reacts-outside-the-count)). If it is not set, `Start` logs that a slow timer delays the rest.
- **A timer is claimed only once it can start**, so one that waits no longer uses up its lease and
  is not fired twice for it. Commands to the same aggregate instance keep their due
  order, also among several clients and when a key is armed again for another instance or namespace, and instances take turns.
  While `v0.223.0` runs beside this release, that order holds only among the clients of this one. If a command type has a `CommandTarget` or JSON methods written by hand,
  the timers of its whole aggregate fire one at a time, whatever `TimerConcurrency` says. On PostgreSQL a timer whose row another transaction
  holds locked holds up later commands to the same instance for 30 seconds at most. Then they fire before it, as they do at once in `v0.223.0`, and one warning names its key.
  That, and a timer whose key is armed again or cancelled after it was claimed, are among the [known limits](docs/adr/0002-no-transaction-across-a-dispatch.md). Due rows are read a page at a time beside the fires. `Migrate` adds three indexes to
  `loom_timers` for it, and keeps the old one ([timers](README.md#timers)).
- **A service on PostgreSQL with nothing set fires timers about 6 to 7 percent slower than `v0.223.0`**, 0.03 to 0.05 ms for each, and about 9 percent slower
  on a pool of 4 beside 8 processes. Each claim now checks that no earlier timer of the same instance is still to fire. For a timer that calls another service the share is smaller. With `TimerConcurrency: 4` and
  20,000 or 100,000 due to as many instances they fire about twice as fast as in `v0.223.0`, and those to a single instance about 6% slower
  ([measurements](docs/measurements/timers.md#one-at-a-time-by-default)).
- **`Start` refuses a PostgreSQL pool in which timers and process steps could block each
  other or a lease for ever**, for every client and not only with `Config.ResourceRunner`. With the
  default settings the least `MaxConns` is 3 to 5 ([which](docs/cloud-run.md#postgres-connections)). The error names the number.
- **`Start` warns of a pool on which handlers can stop each other.** With the default settings and processes, a pool of 4, 5 or 6 can stop for ever
  under handlers that read through the client in their transaction, as in `v0.223.0`. The warning names the
  `MaxConns` that ends this, 7 at most for a client that keeps two connections ([limits of a small pool](docs/cloud-run.md#limits-of-a-small-pool)).

- On SQLite, timers, schedules, `Client.Every` functions and `@retry` reactions that a
  killed process was firing are fired again at the next process's first poll, at their
  old place in the order. They waited up to 5 minutes before. A timer that a living
  client still fires is no longer taken when its 5 minutes are over, by another process
  or by another client of the same one. Loom locks a file for each timer that fires, in
  a new directory `<database>-timers` beside the database, and **fires no timer if it
  cannot**, so every process that opens the file needs to read and write there. If the rights of such a file
  keep another user's process from reading it, that process goes by the 5 minutes alone, as before, and logs it. If you already have a
  folder of that name, Loom puts its files beside yours, logs a warning, and leaves yours alone
  ([what it does](docs/notes/shutdown.md#back-up-a-sqlite-store)). `Migrate` adds the small table
  `loom_timer_files` on SQLite, and no timer fires there without it. Rows that an older release claimed fire when their lease ends, as they
  would have. PostgreSQL keeps its lease ([timers](README.md#timers)).
- **A snapshot is loaded only if it was saved with the present shape of the state**: the
  names and types of its fields, and which are sealed. An old one left an added field
  empty, although events before it held the value. Any other snapshot is ignored, the
  stream is folded from its events, and the next due write replaces the snapshot.
  **Snapshots from before this release have no shape and are not loaded**, but for [one case](#before-you-upgrade). So after the upgrade each stream of an aggregate with `@snapshot`
  folds from its first event until its next due snapshot: 8 to 11 ms for 1,000 events,
  0.5 to 0.8 s for 100,000 ([measurements](docs/measurements/snapshot-shape.md)).
  An older build may go on writing beside it.
  `loom generate` adds `AggregateDef.StateShape`. Code generated before compiles and runs,
  and is checked by the Go type of its state. A fold that changes while the state's
  fields stay the same is **not** detected ([guide](docs/notes/snapshot-shape.md)).
- One redrive of a dead letter runs at a time. A second one is refused with
  `loom.ErrDeadLetterRedriving` (HTTP 409); both ran before. After a process died in a
  redrive its letter is free again within 2 minutes.
- A foreign event that cannot be decoded is looked up among the handled deliveries
  first, so it does not park again once its dead letter was dismissed, for as long as the
  receipt of that is there: once `CompactDedup` has packed it, it parks again, as before. The receipt of
  another event with its number does not count, nor one that does not say of which event it is,
  as after the dismissal of a letter that `v0.223.0` parked.

### Fixed

- A plan notes every outside call that a reaction makes side by side, as with `loom.Once` in goroutines. Before, it could miss some of
  them, and the race detector reported it.
- **A panic in a timer's work no longer ends the process**, which then came to the same timer again at its next start. The command is parked as a dead letter with the
  panic as its reason (in a service with `@pii` fields the Go type of the panic, as its text can quote a value: the log has it), a schedule or a `Client.Every` function has its next tick, a batch's command is a failed item, and a reaction that panics in a `@retry` has used one
  attempt. If that was the last one, `Config.RedriveLadder` leaves its dead letter to an operator ([what counts](docs/adr/0002-no-transaction-across-a-dispatch.md)).
- **An ordinary timer is never taken for a durable retry.** If `WithKey` gave it the key that the retry of an event would have (`loom:retry:process:...`), a process with
  `@retry` or effects passed that event without reacting. And a retry that found its key taken was not armed, and the event was lost. Now the process reacts, and an event
  whose retry cannot be armed becomes a dead letter that names the key, also if the retry of another event with the same source and number has it ([more](docs/adr/0002-no-transaction-across-a-dispatch.md#durable-retry-rows)).
- **An instance that lost the process lease while it waited starts no reaction.** It could wait for its turn beside other processes, or
  between two attempts, and then react to an event that the next leader reacts to as well. The same goes for what `Config.RedriveLadder` redrives.
- **An event from the bus that cannot be decoded keeps its envelope in its dead letter**, with its schema version and data and all else but the trace, so a redrive decodes it as it came. The
  letter had only the type, the service and the number, and a redrive had the reaction see an empty event. One that came without data stays parked. If the letter cannot
  hold something, as data that is not JSON, its field `unkept` says what, and a redrive is refused with that. It has the Go type of the data and not the text of the
  encoder's error, which can quote a value. After a rollback `v0.223.0` reads a letter without data as it reads its own, with `data: null`.
- **On SQLite, `DeleteStream` and `ResolveEffectRedrive` no longer fail with `malformed JSON`** because some event of the service, or some dead letter, has more than 1,000 levels of lists and
  objects. On PostgreSQL, `DeadLetters` and `Config.OnDeadLetter` no longer fail because of a letter with more than 10,000 ([what is left](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits)).
- **An event without data never comes to an upcast.** One that fills in defaults made up an event of it, and one that expects data could panic. The event is
  parked now, as without upcasts.
- **An upcast runs once on an event that is retried or redriven.** A durable `@retry` and a dead letter stored the data as upcast with the version from before, so the
  next attempt upcast it again, and one that does not leave its own result alone changed the data. What `v0.223.0` stored that way is still upcast once more
  ([limits](README.md#storage-schema-v2)).
- **A stream that was shredded and then got new `@pii` data can be read and dispatched to.** The new data
  made a new key, and the older events failed under it (`message authentication failed`). `v0.223.0` hid this
  while a snapshot from after the shred existed. What was sealed before
  the shred now reads as the zero value and what came after it opens, in every read and rebuild, also for
  streams that `v0.223.0` shredded. A rebuild keeps the newer values, and dead letters of such a stream can be
  dismissed. Damaged data and a missing key still fail, unless there is
  [a snapshot of `v0.223.0` that hides them](docs/notes/snapshot-shape.md#snapshots-from-before-this-change), as there. `Migrate` adds the column `minted_after` to
  `loom_keys` ([how it is told, and when it cannot be](docs/notes/shredded-streams.md)).
- **`Rewrap` and `loom rewrap` no longer bring back a key that was shredded while they ran.** If the stream had new
  `@pii` data by then, the old key replaced the new one: the erased values opened again, and the new ones
  could not be read any more. Now neither writes an older key over it. `Rewrap` looks again and wraps the new key too. The command no longer uses `Rewrap` ([what each does](README.md#what-a-rewrap-does)): it goes over the keys once,
  and leaves a key that was replaced meanwhile for its next run. `v0.223.0` and older releases do this: do not run
  `Rewrap` or `loom rewrap` there while streams are being shredded.
- **When `Rewrap` answers without an error, no key needs the old master, as of its last look.** A stream that was shredded and written again
  while it ran could keep a key under the old one, and retiring that made the new data unreadable. It now looks again
  until it has wrapped every key itself, 30 times at most. Then it answers an error. Several at once take turns, and one that has waited a minute for its turn answers an error too: run it again. An instance that still wraps with the old master can make
  a key right after, so the README says [when it is safe to retire it](README.md#move-to-another-master).
- **Loom replaces the `@pii` values that it recognises in the error of a dead letter**, of a failed batch item and of a halted projection, in the reason of a retry
  and in the texts of the `WorkflowFailure` of a reaction (not of a look), by `[protected]`, before it stores the text. A `Shred` cannot reach a text. Loom looks for
  [the usual forms](docs/notes/shredded-streams.md#which-forms-loom-looks-for) of the event's or the command's values, also in a list and as the key of a map. A search cannot recognise every form, so
  a text can still hold a value, also after a `Shred`, as every text in `v0.223.0` can: do not write personal data into a reason or an error. What is sealed as data is not affected.
  When a letter is dismissed or a halted event is skipped, its texts are looked through again, and all withheld if the values cannot be read any more. `RedriveDeadLetter`, the log and traces still give the whole
  error ([what a shred does not reach](docs/notes/shredded-streams.md#what-a-shred-does-not-reach)).
- **Loom replaces the text of the decoder where it recognises it in what it stores of an event with `@pii` fields that cannot be decoded**, since that can quote a value. What it puts there names the type of the event and the Go type of
  the decoder's error, or [less](docs/notes/shredded-streams.md#what-is-stored-after-a-shred), and no field or value. It does not
  recognise every such text: [these](docs/notes/shredded-streams.md#what-the-decoder-says-of-an-event) are stored as they came.
  Of an event without `@pii` fields the decoder's text is stored as in `v0.223.0`, but for the `@pii` values of the point above, and for what an event with such fields, which failed beside it, says too: [the whole text or a part of it](docs/notes/shredded-streams.md#what-the-decoder-says-of-an-event). A caller still gets the decoder's error, and `errors.As` finds it. A command that has no such value itself could fail with it, and the value was stored with the failure.
- After the store's clock steps back, a held resource that a look was busy with at that moment is probed or stopped a
  second later. It waited another minute each time, in `v0.223.0` too.
- `Rewrap` can run again after one that stopped halfway, and beside another. It failed at the first key that was
  wrapped already.
- The `log reader failed` error names the event and the stream that does not open. It stops all projections and
  processes of the service, and did not say which stream was to be repaired.
- **`Migrate` beside a running service on PostgreSQL no longer fails with a deadlock** (SQLSTATE 40P01). It tries
  the step again by itself, up to 10 times, so a deploy need not repeat the call. It also locks one table
  at a time now, and leaves out what is there already, so that it no longer brings the service's dispatches into
  deadlocks: 23% of them before in a busy test, and none after ([measurements](docs/measurements/migrate-deadlocks.md)).
  Loom's own schema is therefore no longer applied in one transaction. If `Migrate` is stopped, the next call
  completes it. Loom does not repeat a dispatch that ends in a deadlock.
- A service that stops no longer leaves a timer claimed that it did not fire. On PostgreSQL that one, and what waits behind
  it for the same instance, then waited for the end of the claim, up to 5 minutes. `v0.223.0` could leave a whole batch.
  A timer whose command has committed is now removed also if the service stops at that moment. On SQLite a stop in the middle
  of the commit itself can still have the command run once more, as before.
- **After `Client.Close`, or once the context of `Start` has ended, no `Client.Every` function, look, `@retry` reaction or stored command starts.**
  One that was running and then returns without an error is recorded, however long the store takes for that, and does not run again because of the
  stop. Nor does a process repeat the commands that it returned for an event: its checkpoint is written also after the stop, and on
  PostgreSQL it keeps the lead of the processes until then, for at most 30 seconds, so that no other instance repeats them meanwhile. A process or a connection that dies
  before that is still a crash, after which they are repeated ([limits](docs/adr/0002-no-transaction-across-a-dispatch.md)).
  `Close` waits for it for as long as its context allows. `v0.223.0` repeated it later. One that returns an error after the stop still runs again, since the stop may have caused it.
- `GET /timers` and the open work of a workflow show a timer in the namespace of its present command, also if its key was first
  armed for another one.
- A timer whose key is armed again for the very microsecond at which the lease of its claim ends, with a command that reads the same,
  is no longer lost. In `v0.223.0` the end of the earlier firing removed it.
- **A batch now completes when the service was stopped in the middle of a chunk.** `v0.223.0` looked for
  completion only at the end of a chunk, so such a batch could stay `running` for ever with every item done. The last item
  now completes its batch in its own transaction. Batches that an older build left like that are
  completed after the upgrade, also those that a `v0.223.0` still running beside this release leaves.
  `Migrate` adds an index to `loom_batches` for it.
- **A batch on SQLite now runs all of its commands, and completes.** In `v0.223.0` no item could be marked done
  there: each poll dispatched the first command of a chunk again and then failed, and the others never ran. Such a
  batch goes on within about 2 minutes of the upgrade, and its first command runs once more. As on PostgreSQL, each command runs at
  least once: again if the service stops after it and before its outcome is recorded.
- **`loom generate` writes Go that compiles for a process, a policy, a `@fold` projection without an `on`, and for an
  aggregate or a record without a command.** The schema was accepted, and the build failed.
- **A process, a policy or a `@fold` projection may have a name that is taken**: `look`, `upcasts` or `commandUpcasts`
  in a schema with a `@loop` or an `upcast`, for a projection that of a process or a policy, and in the flat layout that of an aggregate or a
  record. The generated Go did not compile. The method that binds it now ends in its kind, as `impl.LookProcess(…)`,
  and in a number if that is taken too. No name changes in code that compiled.
- **A panic with a value that panics too when it is asked for its text no longer ends the process.** A look, a migration, a schedule, a hook and the work of a timer fail with the
  Go type of such a value.
- **A `KeyWrapper` or an `ArchiveStore` that panics no longer ends the process** when Loom seals or reads a value: the work that needed it fails, as if it had answered an error, with the
  Go type of the panic. The log has its text and the stack. [What is still not caught](docs/notes/shredded-streams.md).
- **A new `@pii` value that itself begins with `pii:v1:` is sealed.** It was taken for a sealed one, so it rested in plain text, and the stream could not be read any more.
- **A new dead letter or retry no longer has a `@pii` field in plain text because its key could not be had.** Without the key nothing is written, and the event comes again. What an encoder of yours
  writes under another name than the field's is still not sealed ([more](docs/notes/shredded-streams.md#in-a-dead-letter)).
- **An error whose text has a zero byte or invalid UTF-8 no longer keeps a failure from being recorded** on PostgreSQL, which refused it: the command of a batch, a timer or a retry then ran again and again.
- **A `@pii` field that an encoder writes twice, and last as `null`, is no longer written to SQLite in plain text.** The first value was. A timer, a process letter or a retry that `v0.223.0` wrote so can keep it, also in
  the dead letter and the dismissal that this release makes of it ([the limit](docs/notes/shredded-streams.md#what-a-shred-does-not-reach)).
- **An error of your own type that panics when it is asked what it is no longer keeps Loom from recording a failure**: that of a timer, a schedule, a batch's command, a retry, a reaction, a stored event, a fold, a look or a migration,
  also if the error panics with itself. What a call returns still holds your error itself.
- **`loom generate` refuses two reactors whose names are too alike**: `process shipOrder` beside `process ship_order`, a policy and a process of one name, or
  `process lookProcess` beside `process look` and a `@loop`. After one of the two was removed from the schema, its code could have run as the other. The Go that
  `v0.223.0` generated for such a pair did not compile. Rename one ([which pairs](docs/adr/0006-a-reactor-named-after-an-aggregate.md#pairs-that-are-refused)).
- **Two implementations no longer get one file.** `process shipOrder` beside `process shiporder`, and in the flat layout
  a `process registry` or an aggregate and a reactor whose names differ only in case, wrote one file over the other, and
  the generated Go did not compile. The second one now has a file of its own, as `shiporder_2.go`. No other file
  changes its name.
- **A known limit**, as in `v0.223.0`: the check of the schema does not prove that Go accepts every name and type in it.
  Two processes of one name, or a type that holds itself, pass the check, and `go build` refuses the generated Go. A
  declaration whose name starts with an underscore can be missing from a service that builds
  ([the limit](docs/adr/0006-a-reactor-named-after-an-aggregate.md#names-and-types-that-go-refuses)).
- An event that a process, a policy, a `@fold` projection or one with a `key(…)` names twice is now an error of the
  schema. The code for it never compiled.

### Added

- `loom.Serve(ctx, client, handler, loom.ServeOptions{...})` runs a service: it starts the client's runners, serves the
  handler, and at SIGINT, SIGTERM or the end of `ctx` drains the requests in progress, for 30 seconds by default, and
  then stops the runners and closes the client. A second signal ends the process at once
  ([guide](README.md#serving-until-a-signal)).
- A subscription that selects a field of a joined record sends the row again when that field alone changes, with its new
  value: `{x}Changed`, `{x}sChanged`, `{x}sPaged` and `{x}sDelta`, for declared and hand-written joins. Such a
  subscription resolves its joins at every look, and so at least every two seconds
  ([guide](README.md#the-gateway)). `Follower.Again` reads a followed list whole once more.
- `{x}sDelta(namespace, where, limit)`, beside every `{x}sChanged`, sends the list once and then only what changed:
  each added, changed or removed row, once, as `{ changes { change namespace id row } more }`. Commits to one row that
  follow each other quickly are each sent, and so are commits to related rows that let a row in or out.
  `{x}sChanged` still sends the whole list again
  ([guide](README.md#the-gateway)). The first subscription to a list installs triggers on its table; where the
  service's database role may not, run `Client.EnableFollowing` as the owner at deployment.
- `Client.Follow` reads a list and then every change committed to its rows or to the rows its conditions relate them to
  ([guide](docs/notes/following.md)).
- `{x}sPaged(namespace, where, order, limit)`, beside every `{x}sChanged`, follows a list longer than its `limit`. It
  sends every page as `{ page rows more }`, then each page that a changed, added or removed row alters, on any page.
  `{x}sChanged` still sends the first `limit` rows ([guide](README.md#the-gateway)).
- With `Config.Issuer` or `Config.Issuers`, a GraphQL request refused with a 401 carries the `WWW-Authenticate`
  challenge the gateway's MCP endpoint answers with: its `resource_metadata` names the same sign-in document
  ([guide](README.md#agents-the-gateway-over-mcp)).
- An `upload` takes `max_bytes: N` and `media_types: ["application/pdf", ...]`. Loom checks the stored object's size and
  the type its first bytes show before it dispatches `on uploaded`. A file outside the limits is deleted and answered
  with `loom.ErrUploadRejected`, whatever `size` and `content_type` the client gave
  ([guide](README.md#limits-on-size-and-type)).
- `Config.Mutations` completes a command's generated mutation. `Mutation.Prepare` runs once a request, after the
  caller is authorized and outside any transaction: it fills in the values the server supplies, and `Write.Also`
  adds commands that commit with the caller's or not at all. A conflict in any of them runs all the handlers again.
  The mutation answers a `{Command}Result`: `status` (`ok`, `unchanged` or `duplicate`), `id`, `version`, `state`
  under the type's own read rules, and what `Mutation.Returns` names, which `Write.Return` tells the caller and
  nothing stores ([guide](README.md#what-the-server-supplies-and-a-typed-result)).
- `@server` on a command's field: no GraphQL, REST or MCP input has it, and a request that gives it is refused.
  Each service of a gateway that serves a command with a required one needs a `Prepare` for it, or
  `graphql.New` fails. `loom compat` reports a field that becomes `@server` as breaking.
- `Client.DispatchResults` is `Dispatch` that answers what each command left its aggregate or record as, read in
  the transaction that wrote it: id, version, state, and whether anything changed.
- A hand-written `Field` takes lists, enums and input objects, nested ones too, as arguments (`"[Priority!]"`,
  `"[OrderLineInput!]!"`). `Config.Inputs` adds the input objects of types no command takes
  ([guide](README.md#arguments-of-a-hand-written-field)).
- The schema type `json` (Go `loom.JSON`, GraphQL `JSON`) holds any JSON value as it was written: a whole number of
  any length and a decimal of any precision come back digit for digit, from the log, a state and every transport.
  Only a number longer than PostgreSQL's `jsonb` stores is refused, before anything runs. The MCP SDK takes none
  past the range of a `float64` in a call's arguments.
- `loomtest.OpenStepper` runs a service's processes and timers when the test polls them (`PollProcesses`, `PollTimers`),
  by a clock that the test moves (`Advance`), on a real PostgreSQL or SQLite store. Retries, checkpoints, the effect
  journal and `loom.After` are the real ones. `Reopen` stands for a restart. `Close` cancels a poll under way and
  returns once no goroutine of the stepper is left.
- `Client.Begin` opens a transaction of the caller's own. Its `Dispatch` runs commands in it, beside the caller's
  SQL, and loads and writes aggregates and records up to 256 commands at a time. Command order, conflict checks,
  policies and idempotency keys are those of `Client.Dispatch`, but a conflict is returned and not retried. A
  rollback leaves nothing behind, and log followers and the relay are woken only after the commit.
  `Client.LoadMany` folds many aggregates by id in batches, and `Client.Records` reads many records
  ([guide](README.md#many-commands-in-your-own-transaction)).
- `loom.ErrApprovalMissing`, `loom.ErrApprovalSettled` and `loom.ErrApprovalExpired` say with `errors.Is` why an
  approval could not be answered or withdrawn, beside `loom.ErrNotYourApproval`. An approval that took its
  deadline action is expired, whatever it became. The messages now start with those errors' text
  ([guide](README.md#loops-waits-and-approvals)).
- `Client.AnswerApprovalWith` answers an approval in one transaction with commands: the answer, the end of its
  wait and what the commands did are committed together, and a command that fails leaves the approval open.
  `ApprovalAnswer.Evidence` is an optional reference to what an answer rests on, kept in `ApprovalRecord.Evidence`
  and served by the gateway as `evidence`. `Migrate` adds a column to `loom_approvals`
  ([guide](README.md#loops-waits-and-approvals)).
- `Client.QueryDeadLetters` lists dead letters by a `loom.DeadLetterQuery`: one `Runner`'s or all, those after
  `AfterID`, at most `Limit`. `GET /dead_letters` takes the same as `runner`, `after_id` and `limit`
  ([guide](README.md#effects-calling-the-outside-world)).
- `schedule name every 1d at 06:30 -> Command` and `Client.Daily(name, at, fn)` run at a UTC time of day. The first
  tick is at the next such time, a late one does not move the ones after it, and a missed day is ticked when the
  service is back. One instance claims each and renews its claim while the work runs. `loom.TickTime(ctx)` tells the
  function, or the command's handler, when its tick was due, for interval schedules too
  ([guide](README.md#schedules-a-command-on-an-interval)).
- `Client.Entities` reads the rows of a `@table` aggregate by id in one batch, with no projection, and
  `Client.Entity` and `loom.GetEntity` read one. An id with no row in the namespace is absent from the
  batch, as for an entity ([guide](README.md#execution-semantics-there-are-exactly-three)).
- `Migrate` resumes an interrupted fill of a new aggregate `@table`. It fills existing streams in batches and
  keeps the progress in the new table `loom_table_fills`, marked complete only after the last batch. A rerun
  loads only streams whose row is missing or behind, and never replaces a newer row. The first `Migrate` on
  this version checks each existing aggregate table once, which repairs a fill that an older version left
  unfinished ([guide](docs/notes/migrations.md#filling-a-new-aggregate-table)).
- `read name @of(T) { args } -> Out` (or `-> [Out]`) declares a query that answers a type nothing stores.
  Loom finds the rows of `T` under its rules and the read's own, and a generated stub makes the output,
  reading other sources as it needs. It is served over GraphQL, REST and MCP and is in the OpenAPI document.
  `@alias` gives it more names, `@max` refuses a larger page, `@retain` keeps a page to a window and answers
  an expired cursor with one to restart from, and `@missing(error)` answers `NOT_FOUND` for `null`. A page
  takes `anyOf`, groups of `EQ`, `IN` and `HAS` conditions ([guide](README.md#declared-reads)).
- `graphql.SDL` writes the composed schema of a gateway, with its joins and `Config.Fields`. A
  `graphql.Join` may return a scalar ([guide](README.md#the-composed-schema-as-a-file)).
- `@key(site, door_number)` on a record or a `@table` aggregate declares a natural key, of one part or
  several. Its get, its `{x}Changed` subscription and its commands then take `key` as well as `id` (or
  `aggregateId`), over GraphQL, REST and MCP, and the server finds the id. An id and a key of different
  things are refused, and a key of something the caller may not see is answered as a key nothing has.
  `Client.ResolveKey` and `HasKey` are the same lookup in Go. Such a command's `aggregateId` is no longer
  required by the schema ([guide](README.md#addressing-by-a-natural-key)).
- `graphql.Config.Issuers` names more than one authorization server in the MCP sign-in document. `Issuer`
  still works alone, and comes first when both are set. `graphql.MCPOptions.MetadataURL` (and
  `mcp.SignIn.DocumentURL`) places that document at a public address of its own, as under a path prefix;
  the 401 names it and the gateway answers it there
  ([guide](README.md#agents-the-gateway-over-mcp)).
- `graphql.MCPOptions.Operations` (and `mcp.Config.Operations`) gives the commands and reads it names an
  MCP tool each, with typed arguments, beside the five generic tools. The same rules decide a call.
- A refused MCP tool call carries its errors as structured content, `{"errors": [{message, extensions}]}`,
  with the `extensions` a GraphQL client is sent: a code, `retryAfter`, or what a `Policy` error adds. The
  text is unchanged.
- `graphql.MCPOptions.TrustedHosts` (and `mcp.Config.TrustedHosts`) lists the public hosts a proxy on
  the same machine may pass on to `/mcp`. A request over loopback with any other public `Host` is still
  answered 403 ([guide](README.md#agents-the-gateway-over-mcp)).
- `loom.QueryRecords(ctx, …)` and `loom.QueryEntities(ctx, …)` list from inside a handler or reaction,
  as `loom.GetRecord` and `loom.Load` read one. In a command handler or policy they run on the dispatch's
  own transaction, so they need no second pooled connection and see what its earlier commands wrote. A
  `StateReader` of your own must implement `loom.QueryReader` to answer them; `loomtest.Reader` does,
  through its `Query` field ([guide](README.md#the-loop)).
- `@allow` can compare the stored row: `this.region in caller.regions`, `this.status in [open, moving]`,
  `this.tags contains urgent`, `this.closed_at blank`, `exists Grant(depot_id: this.depot_id, …)` and
  their negations, with `kind in [a, b]` for the caller. `scope name(…)` names conditions for rules to
  share. `Access.Lists` is the caller's lists by namespace. Gets, lists and subscriptions apply the same
  rules, before paging, and a grant that is missing fails closed
  ([guide](README.md#rules-that-compare-the-row)).
- A field's `@allow` can depend on the row. The field is null with `FIELD_HIDDEN` on the rows it is
  hidden on, a filter by it matches only rows where it is shown, and ordering by it is refused.
- `{x}sAdded` and `Client.QueryAdded` count a page's `limit` after rules and filters. A row the caller
  may not see, or the filter leaves out, no longer takes a place in the page.
- A gateway `Policy` can narrow an operation to some rows with `Decision.Narrow` and `NarrowAny`,
  related rows included.
- A list returns the rows that any of the caller's `@allow` rules lets it read, as a get does. It
  returned those of the first rule alone.
- The gateway answers whole numbers of 2^53 and more as they are stored. It rounded them to the nearest
  float64, and a rule now tells such a number from its neighbours in every read.
- `graphql.REST(gateway)` serves a gateway as a REST API: `GET /parcels?label=box`, `GET /parcel/{id}`,
  `POST /registerParcel`. Each request runs as one operation of the gateway, so it answers to the same
  `Auth`, `Policy`, `@role` and `@allow` as GraphQL and shows the same rows and fields. Hand-written
  `Field`s, settings and approvals are on it; `X-Actor` is not read, and the gateway's administration
  (`Config.Status`, `Config.Fork`) is not served ([guide](README.md#rest-the-gateway-without-graphql)).
- `graphql.OpenAPI(api, options)` writes the OpenAPI 3.1 document of that REST API, from the routes it
  serves. Roles and `@allow` rules are in `x-loom-roles` and `x-loom-allow`, settings and subscriptions
  in `x-loom-settings` and `x-loom-streams`, and `For` writes it for one kind of caller, without what
  that caller never sees ([guide](README.md#the-public-openapi-document)).
- `graphql.REST(gateway, graphql.Internal("reindexParcel"))` keeps an operation off REST and out of its
  document. GraphQL still has it.
- A hand-written `Field` and a `Join` take a `Doc`, and a `Field` takes `ArgDocs`. They are descriptions
  in GraphQL and OpenAPI. Subscriptions and the arguments of lists, settings and approvals are
  described too.
- `Client.OperatorHandler` is the operator routes of `HTTPHandler` alone, to mount behind the
  operators' own authentication. `HTTPHandler` keeps every route it had.
- Series rows can be appended in the same transaction as events: pass a `loom.SeriesAppend` to
  `Dispatch` beside other commands. If any command rejects, neither the events nor the rows stay,
  and a retry stores each row once. It can also be put in a timer, a batch or a plan ([guide](README.md#series-time-series-observations)).
- `Config.SeriesRetention` overrides how long a series keeps its rows, by series name and to the
  second. `MaintainSeries` deletes what is older on SQLite, PostgreSQL and TimescaleDB; series it
  does not name keep the schema's `@retain`. Run `Migrate` with the same map after a change. It
  now also reconciles what the database holds: on TimescaleDB an existing retention policy moves
  to the configured age, where an edited `@retain` used to leave the old one in force, and
  **a policy on a series with no retention is removed**, also one added by hand; name such a
  series in the map instead. On plain PostgreSQL the partition functions of a schema with no
  `@retain` series left are dropped ([guide](README.md#series-time-series-observations)).
  Day partitions now begin at UTC midnight whatever the session's time zone, where `Migrate`
  used the session's own, and expire by the rows they hold instead of the day in their name.
  Partitions that exist stay as they are, and new ones join them without a gap.
- A setting's change can be conditional on its revision. `SetSetting` and `ResetSetting` take
  `loom.ExpectRevision(revision)`, and `loom.NoSettingHistory` as the revision asks that the
  setting was never changed in the namespace. A stale one is `loom.ErrSettingConflict` and
  writes nothing. `SettingValue` and `SettingHistory` show the `Revision`. `SettingUpdate` and
  `SettingReset` take an `ExpectedRevision` in a `Dispatch`, REST answers with the revision or a
  409, and the gateway has `revision`, `expectedRevision` and the code `SETTING_CONFLICT`.
  The new `SetSettingRevision` and `ResetSettingRevision` take the option and return the
  revision; `SetSetting` and `ResetSetting` still return only an error, as before
  ([guide](README.md#settings)).
- `Client.SeedSetting` imports a setting's value from the system that kept it before, with its
  original effective time, actor and reason. `SettingHistory` and the gateway's
  `settingHistory` show those, and beside them when the value was imported and by whom
  (`ImportedAt`, `ImportedBy`). A seed never replaces a newer value, so an import can be run
  again. Only Go code holding the client can seed: REST, the gateway and MCP do not offer it.
  Run `Migrate` before this build, which adds two columns to `loom_setting_changes`
  ([guide](README.md#settings)).
- A setting can change in the same `Dispatch` as other commands: pass a `loom.SettingUpdate`
  or `loom.SettingReset` beside them. If any command rejects, the value, its history and its
  event are all rolled back and no watcher is woken. Every change, also by `SetSetting`,
  `ResetSetting` and the gateway, now appends a `loom.SettingChanged` event
  (`loom:setting_changed`) to the log, which wakes `Watch` and `WatchChanges`. `SetSetting` and
  `ResetSetting` are now a `Dispatch`, so they honour an idempotency key in the context.
  Upgrade every replica before you change a setting: an older build does not know the event
  type, and its `Migrate` refuses a log that holds one
  ([guide](README.md#settings)).
- An approval can say more about who answers it, and how. `Approval.Command` names a command
  of the asking aggregate whose `@role` and `@allow` the answerer must satisfy, in place of
  `Role` or beside it. Access to every namespace, or an open gateway, does not satisfy them:
  the caller needs the role or attributes themselves. `Approval.Transports` limits what an
  answer may come over (`graphql`, `mcp`, `client`, or a name you give with
  `loom.WithTransport`), and `Approval.NoGateway` refuses answers through the gateway. An
  approval with only a `Role` is answered as before. The gateway also asks your `Policy`
  about the command, at the new stage `StageAnswer`. In Go, pass `ApprovalAnswer.Attrs` for
  `@allow` rules. Run `Migrate` before this build, which adds three columns to
  `loom_approvals`. Upgrade every replica and gateway before you ask for a restricted
  approval: an older build does not see the restriction.
- The gateway's `approvals` shows a caller only the approvals of instances it may read, by
  the asking aggregate's `@role` and `@allow` and your `Policy`, which is asked about each
  instance under the aggregate's own get field. Before, namespace access showed them all. The
  rest are left out before `limit` is counted. A new `approval` query reads one by the same
  rules, and is null for one the caller may not see. If approvers may not read the
  aggregate, set `Config.ApprovalVisible`, which replaces those rules. A gateway with a
  hand-written `approval` query must rename it. In Go, `Client.VisibleApproval` and
  `ApprovalQuery.Visible` take the same predicate, and `ApprovalQuery.After` reads the next
  page ([guide](README.md#loops-waits-and-approvals)).
- `loom.WithdrawApproval` in a look, and `Client.WithdrawApproval` outside one, withdraw an
  open approval before its deadline, with a reason. Its status becomes `withdrawn`
  (`ApprovalWithdrawn`) and its wait ends in the same transaction. A later answer is
  refused, and when an answer and a withdrawal race, one of them succeeds
  ([guide](README.md#loops-waits-and-approvals)). `loomtest`'s `LoopScenario.Withdraw`
  does the same in a test.
- `AggregateDef.FormerRecord` declares that an aggregate was a `record`, and a mapping from
  the record's state to its own. `Client.MigrateRecords` then gives each stream a baseline:
  the mapped state, at the version of the record's row. Loads and rebuilds start there, so
  fields that the record's events never carried are kept, and fold later events once. The
  pass can be interrupted and run again, and never writes over a migrated stream
  ([guide](docs/notes/migrations.md#turning-a-record-into-an-aggregate)). Run `Migrate`
  before this build: it adds `loom_baselines`.
- `LoopDue.EventPending` reports whether an event is waiting for a look of the instance:
  what the next look is told in `Looking.Event`. It holds when the event and the last look
  have the same time, and until a look succeeds
  ([guide](docs/notes/workflow-recovery.md#diagnosing-a-stall)).
- `Client.AdoptLoop` gives a first look to every existing instance of an aggregate that
  was newly marked `@loop`, without an event for it. It can be run again: waits and
  schedules stay as they are, and loops that ended stay ended
  ([guide](docs/notes/workflow-recovery.md#marking-an-existing-aggregate-loop)). Run
  `Migrate` before this build: it adds `loom_loop_ended`, which a look that says
  `LookDone` now writes to.
- `Client.QueryWaits` lists the waits that loops hold, by aggregate, namespace and
  deadline, and `Client.ListWaits` reads them through `Pages` and `Every`. Waits that
  share a deadline are each read once ([guide](docs/notes/workflow-recovery.md#listing-overdue-waits)).
- `Client.WatchChanges` is `Watch` with a filter: a channel of the committed events of the
  given event types, aggregate types, aggregate IDs and namespaces, by any instance, with
  their sequence, version, time and metadata. A dispatch that appends nothing, fails or
  appends only other events does not wake it. `Watch` is as before
  ([guide](docs/cloud-run.md#watch-and-streaming-behavior)).
- Each tick of a schedule or `Client.Every` runs in a `loom.schedule.tick` span, marked
  failed when the tick returns an error or panics. The commands it dispatches and the log
  of its failure share its trace. The context given to `OnDeadLetter`, `OnRunnerLag`,
  `OnEffectInDoubt` and `OnLoopActing` carries the span of the work the hook is told
  about; each loop look has a `loom.loop.look` span for that. Run `Migrate`: it adds
  `loom_dead_letters.trace`, `loom_effects.trace`, `loom_checkpoints.step_trace` and
  `loom_checkpoints.step_seq`.
  Rows from before have no span to give.
- Effect status `superseded`: when a delivery of an event succeeds without calling an
  effect that failed on an earlier try, such as after a redrive, that failure no longer
  counts in health, status or the `loom.effects.failed` gauge. The journal keeps its
  error, attempts and times (`GET /effects?status=superseded`). Effects in doubt, and
  those of other events, processes and replays, stay as they were. A failure left by a
  delivery that ended before the upgrade stays too, until the event is delivered again.
  An earlier build that is handed the event again and calls a superseded effect
  refuses the call and parks the event; redrive it on this build.
- `Client.Readiness` and `GET /readiness` (200 or 503) tell whether this instance can
  serve, apart from health advice. It is unready when it cannot read Loom's own tables. Lag, a
  stalled runner or a failed storage scan leave it ready. `HealthReport` has the same
  `Ready`, `Stalled` and `Checks`, and each failed check keeps its error. `HealthRunner`
  adds `BehindSince`, `StalledSince` and `LastError`. **`State` is now `ready`, no longer
  `unknown`, for a healthy service whose storage scan is off**, and the action that asked
  to enable it is gone ([guide](docs/notes/storage-health.md#readiness)).
- `Client.Close` stops a client's background work, waits until none is running, hands
  back the timers, batch items, loops, resources, cleanups and effect submissions that
  it still had claimed, and closes the SQLite database that `New` opened. `Config.DB`
  stays open. It can be called again if its context ends first; `Start` on a closed
  client returns `ErrClosed` ([guide](README.md#shutting-down)).
- `Client.Claims` and `Status.Claims` list the live claims with their owner, which
  is the `Client.WorkerID` of the client that made them. Run `Migrate` before this build
  serves: it adds owner columns to `loom_timers`, `loom_batch_items` and `loom_effects`.
- Trust, failed inventories and sweep decisions of held resources go by driver. A driver
  that cannot list everything, or lists what the store does not account for, is reported
  and left out, and nothing is stopped on what it listed. Its peers are trusted and swept
  all the same ([guide](docs/notes/held-resources.md#refused-sweep)).
  `ResourceBinding.Trusts` tells for one driver, and `Trusted` for all that the client
  registers. `TrustResources` can now trust some drivers
  (`ResourceReconciliation.Trusted`) and return an error that names the others.
  `ResourceInventory` has `Quarantined`, `Refused` and `Compared`. Three things change
  for a running service: `ResourceSweepMax` limits the orphans of each driver, no longer
  of all together; a driver registered after its store was trusted is quarantined until
  `TrustResources`; and the audit row of a refused sweep names the drivers in `evidence`.
  **A store that an earlier build trusted is quarantined after the upgrade**, since
  that build did not record which drivers were accounted for. No resource on it starts, is
  probed or stops until an operator runs `TrustResources` (`reconcile --trust`) once, with no
  reset before it ([steps](docs/notes/held-resources.md#upgrade-from-trust-of-a-whole-store)).
  Run `Migrate` first: it adds `trusted_drivers` to `loom_resource_bindings`.
- `ResourceRecord.Ref`: a look reads the immutable backend reference that the
  driver gave an attempt's instance, from `Looking.Resource(name)` and
  `Looking.Resources`. It is the same after a restart of the runner. Operator
  reads and JSON leave it out ([guide](docs/notes/held-resources.md#declare-and-hold)).
  A `ResourceRecord` can no longer be compared with `==`.
- `ResourceNotStarted.Detail`: a driver that refuses a start can say why in public
  words, kept with the attempt as `ResourceRecord.ErrorDetail`. The driver's error
  itself stays private, and the next try clears the detail. Run `Migrate` before
  this build serves: it adds `error_detail` to `loom_resources` and
  `loom_resource_archive` ([guide](docs/notes/held-resources.md#operations)).
- `LogQuery.Types`, and a repeated `type` on `GET /events` and `GET /events/stream`:
  log pages of several event types under one sequence cursor. The limit counts
  only matching events. `LogQuery.Type` still filters by one type; with both set,
  an event of any of them matches. A `LogQuery` can no longer be compared with `==`.
- `LogQuery.BeforeSeq`, and `before_seq` on `GET /events`: an exclusive upper
  bound on the global sequence, to page the log newest first without losing or
  repeating events of one timestamp.
- `Config.ResourcesDisabled`: a client that shares a registry with held resources
  opens it without their drivers or an installation ID. Ordinary work goes on,
  `Hold`, `Restart` and `Release` fail with `ErrResourcesDisabled`, and the client
  never starts, probes, stops or sweeps a resource. Without it `New` is as strict
  as before ([guide](docs/notes/held-resources.md#a-client-that-manages-none)).
- Subscriptions that resume and finish. `{x}sAdded(namespace, where, limit,
  after)` on every `@table` aggregate delivers each row once, in pages, and
  resumes from a row's `cursor` (`Client.QueryAdded` is the read under it).
  `graphql.Config.Final` says when what a subscription follows is finished:
  the last page is delivered, then `complete`.
- `graphql.Field` takes `On: "Subscription"` with a `Subscribe` function, and
  `graphql.Config.Operations` adds `{x}Operation` and `{x}OperationChanged`
  for the operations of a `@loop` aggregate.
- `graphql.Access.ExpiresAt`: past it the gateway answers `401`, and ends
  open subscriptions and raw watches without `complete`.
- GraphQL errors carry the `extensions` of an error that a policy, resolver
  or subscription wrapped. The gateway's own codes are `ACCESS_EXPIRED`,
  `NOT_ACCEPTABLE`, `SUBSCRIPTION_UNSUPPORTED` and `RATE_LIMITED`.
- **A service can open data keys with more than one master key**, to move from one to another while it runs. `loom.MultiKeys(primary, older...)`
  wraps with the primary and opens with each in order, whatever kind they are, and `gkms.NewMulti` does it for names of Cloud KMS
  keys. A refusal goes on to the next one. A failure that passes, such as an outage or a quota, is returned as it is, with the new `loom.ErrKeysUnavailable`,
  which a `KeyWrapper` of your own can add too ([how](README.md#more-than-one-master)). `gkms.Keys` now adds it to such errors, and the status of
  Cloud KMS is still in them. An error that panics when it is asked what it is is no refusal: the other keys are asked, and if none opens the data key a dead letter stays as it is. In a replay the `LocalKeys` among several still answer.
- **`loom rewrap` can run again, only count, and work on a SQLite file**, with `--dry-run` and `--sqlite FILE`. It passes over a data key that is
  under the new master already, reads the keys in pages, and reports how many it has rewrapped, were done already, were gone meanwhile, or failed. It stops at the first
  failure and names the stream. The new `loom.RewrapKeys` does this for a program. It goes over the keys once, so a key that is made or replaced
  meanwhile may be left for the next run, and [a dry run tells when the old master can go](README.md#what-a-rewrap-does). The
  command no longer uses `loom.Rewrap`, which works as above and looks again for such keys on PostgreSQL. It now refuses an argument that is not a flag, and its errors repeat no value that it was given.
  Nor do they repeat the text of a `KeyWrapper` or of the database driver, which can have a key or a part of the connection string: they say the step that failed, the status of
  Cloud KMS, and the code of the store or why it cannot be reached.
- **A [runbook](docs/notes/key-move.md) says how to go to another key-encryption key without downtime**: five steps, how to go back from each, and what the calls to KMS
  cost. A rewrap alone is not safe while services run, and the README, `loom rewrap --help` and the comment on `Rewrap` now say so and give the same steps.
  A test walks through them on both stores, there and back, with instances of two steps at the same time.
- **Moving events or instances between workflow versions is not ready for production.** That is `@v`, `migrate`,
  `Client.MigrateWorkflow` and `Client.RedriveDeadLetterAs` below. Do not declare a version in a service yet: the
  [known limits](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits) are to be closed first. A service without `@v` is
  not affected.
- A `@loop` aggregate and a process can declare their version in the schema: `@v(2)`, with
  `look @v(1)` or `react @v(1) { ... }` for another version that the build carries, `migrate
  @from(1) @to(2)`, and `@in(2)` on a deadline, agent or resource. Generated methods then name
  their version (`LookItemV2`), and `loom compat` reports a removed version, a changed
  declaration that a carried version uses, and a first `@v` above 1. Without `@v` the
  generated code is the same as before
  ([ADR 0022](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md)).
- Loom looks at a loop instance with the look of the version that it began with. **An instance that no
  look of the build fits is held**, and no other look runs: a park with the code
  `no_workflow_handler`, the owner `operators`, a review time and the next action
  `resolve_version`, which names its version, those that the build carries and the remedy. Events,
  answers, finishes and messages are still recorded. The hold ends by itself, with the
  earlier failure count, within 30 seconds after a build that carries the version becomes the newest (slow looks
  can add a minute). That build needs no `@v` and no restart, also if the build it replaced was still
  holding instances: with generations, that one holds none once a newer one is alive. **After a rollback to
  `v0.223.0` or older, end each hold yourself** with `Client.EndWait`: that release does not know them, and leaves the instances parked. `Client.EndWait`
  answers `loom.ErrWorkflowHeld`, and `RestartChild` leaves it held. `Child.Version` tells a parent the
  version of a child. `loom workflow versions` and `Client.WorkflowVersions` count the open
  work at each version, so that you know when a build may drop one. Dead letters, waiting retries and cut off
  calls from before versions count at version 1, also in a service that declares none
  ([guide](docs/notes/workflow-recovery.md#an-instance-that-no-handler-fits)).
- A delivery to a process that declares `@v` keeps its version through a retry, a crash, a dead
  letter and a redrive. An effect in doubt is settled by the version that began it, under the
  same key, so it is not submitted again when a newer version renames it. **A delivery that no reaction
  of the build fits becomes a dead letter** with the code `no_workflow_handler`, also when the
  build no longer subscribes to the event: redrive it on a build that has the version. Each
  delivery of such a process costs one insert and one delete more, one from the bus a read too, and one that
  dispatches by itself another of each. A process without `@v` sends no statement more for an event, with these exceptions: two if its reaction to
  another service's event calls `Dispatch` and does not return its commands, five or six for the first event after a takeover, one or two for each that was in
  the log by then, one before each further try of a reaction that failed, and some for an event that is parked or retried
  ([costs](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#one-attempt-at-a-delivery-acts)). **Declare `@v(1)` one deploy before `@v(2)`**: a delivery from before
  versions that left no effect, retry or dead letter runs at the current one
  ([guide](docs/notes/workflow-recovery.md#a-delivery-that-no-handler-fits)).
  A delivery that was held because its process is gone, and then dismissed, stays finished when
  a later build has the process again. A dead letter names the version too (`delivery_version` in its
  envelope).
- **A retry or a dead letter of an event that its process no longer subscribes to is kept**, also in a service without `@v`. Before, the
  reaction answered nothing, that counted as a success, and the retry or the letter was gone. Now the retry becomes a dead letter with the code
  `no_workflow_handler`, and `RedriveDeadLetter` refuses. Such a letter leaves `Config.RedriveLadder`: only an operator redrives it. Subscribe again and redrive it, or dismiss it
  ([guide](docs/notes/workflow-recovery.md#a-delivery-that-no-handler-fits)).
- **One event no longer runs twice because several attempts at it meet**: the log runner, a redrive, a `@retry` and
  the bus. Redriving a dead letter whose delivery has finished meanwhile now runs nothing and only removes the letter, also for a
  process without `@v`, and a process does not run an event again that a redrive or a retry finished
  before the checkpoint had passed it. An attempt whose delivery was finished, dismissed, moved to another version or passed by another leader while it ran
  gets the new `loom.ErrDeliveryLost` from its next `loom.Once`, `loom.OnceReconciled` or `Dispatch`. **Return it like any
  error**: nothing is parked or retried for it. `RedriveDeadLetterAs` refuses to move an event of the service's own log for a
  minute after a process without `@v` has parked it, or an instance that had taken over less than a minute before, and says when to try again. A canceled retry (`CancelTimer`) that is running gets it too. A `v0.223.0` beside this release does not take part, and runs such an event
  again as before
  ([rules](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#one-attempt-at-a-delivery-acts)). `Migrate` adds the columns `event` and `dismissed` to `loom_dedup`: a receipt says which event it is of, so two dead letters
  of different events that another service sent under one number still run once each.
  A receipt from before this release does not say it, and ends no dead letter, no retry and no attempt that the bus has begun: those run, and what fails is parked, as in `v0.223.0`.
  A dead letter or a retry that says no time or no aggregate ID, as a letter of `v0.223.0` can and one of a publisher that is no Loom, runs each time, as in `v0.223.0`: dismiss each that must not.
- **`ForkStream` keeps the version of the effects that it copies**, and the reaction to the copied event runs
  at that version, not at the current one. Before, a version that renames an effect did not find
  the recorded one, and made the call again. An effect without a version counts as version 1. If the build
  has no reaction of the version, the copy becomes a dead letter with the code `no_workflow_handler`
  ([rules](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#corrections-found-in-review)).
- **An operation with a child that this build cannot run is held**, where a look failed until it was parked.
  Say so in the new `OperationAdvance.Supports`, which each look asks about every unfinished child
  before it advances anything, or return `loom.UnsupportedChild(reason)` from the command builder.
  `OperationTurn.Held`, `OperationView`, `RebuildOperationView` and `loom workflow inspect --operation`
  give the child, the reason, the owner and a date. Finishes are still accepted, and the first build that
  supports every child goes on. Deadlines run on meanwhile. The operations of an instance that no handler
  fits show that hold as well. `Wait` has a new field `Reason`
  ([guide](docs/notes/workflow-recovery.md#an-operation-with-a-child-that-the-build-cannot-run)).
- **An operator can move one loop instance to another version, with a record**: `Client.MigrateWorkflow`, or
  `workflow migrate` in the application's operator binary (`cli/workflow`). It runs the
  `migrate @from(1) @to(2)` of the schema under the instance's lease. That must name every open wait, approval,
  agent request, resource and operation (`loom.KeepOpen`, `StopWaiting`, `WaitFor`, `Release`), and one that it leaves out is a
  refusal that names it. The commands, waits, version, end of a hold and record commit together. It takes the
  token of the inspection that was reviewed (`Client.InspectWorkflow`, `loom workflow inspect --open`), refuses it after any later event, and
  `--dry-run` prints the record and rolls back. `Client.WorkflowRecords` reads the records, with the refusals.
  **Migrate down on the newer build before you roll back**
  ([guide](docs/notes/workflow-recovery.md#migrating-an-instance-to-another-version)).
- A dead letter can be redriven as another version of its process: `Client.RedriveDeadLetterAs` or `workflow
  redrive`. That is recorded, and refused while an effect is in doubt
  ([guide](docs/notes/workflow-recovery.md#a-delivery-that-no-handler-fits)).
- **The policy of an open operation can be migrated, with a record.** Register the function in
  `Config.OperationMigrations` and call `Client.MigrateOperation` with an actor (`loom.WithMeta`), a reason
  and the run version that was reviewed. `DryRun` answers the new policy and writes nothing.
  The frozen plan and its children stay as they are. Looks read the policy in use with
  `loom.LoadOperationPolicy`, and list the revisions that they read besides the frozen one in
  `OperationAdvance.PolicyRevisions`: **a build that does not list the revision in use holds the operation**
  with the code `policy_revision`. So after a rollback, deploy the newer build again, or migrate back to
  the frozen revision, which needs no function. `Client.OperationMigrations` reads the
  records. `OperationView.PolicyRevision` and `loom workflow inspect --operation` show the revision in use,
  and each attempt the one that it began with. **An older Loom ignores a migration** and uses the
  frozen policy, so the first migration writes a release floor in its transaction, also in a service without `@v`: an older Loom
  that states a release then refuses to start. Before you roll back past this release, migrate back and
  lift the floor. A build with no release is not protected
  ([guide](docs/notes/workflow-recovery.md#migrating-the-policy-of-an-operation)).
- **Instances of a `@loop` that the build no longer has are held too**, also in a service without
  versions. Before, they were rescheduled every minute unseen. On PostgreSQL this
  needs a generation. Without one they are still rescheduled, and logged.
- The store records versions. A loop instance keeps the version that was current when its
  row was created, and an operation plan that of the look that froze it, also before its first run and after
  `LookDone`: an instance that begins again goes on at the version of a plan that it left open. `loom workflow versions` counts such a plan. No version means 1,
  as for all rows from before. `Migrate` adds eight nullable columns, to `loom_loop_due`,
  `loom_operation_plans`, `loom_operation_runs` and `loom_effects`, one partial index and four empty tables:
  `loom_delivery_versions`, `loom_delivery_attempts`, `loom_operation_migrations` and `loom_workflow_audit`. A service that
  declares no version sends no more statements than before, but for the cases named above.
  **The first release that declares a version cannot be rolled back past**: it writes a floor, and an
  older build that states a release refuses to start with a `*loom.FloorError`. A build
  with no release (`Config.Release` or `LOOM_RELEASE`) is not protected
  ([README](README.md#execution-semantics-there-are-exactly-three),
  [ADR 0022](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md)).
- **A trial, which may change:** replay a captured workflow instance with no live call. Use it for debugging, in a store of its own, never in one that holds
  real data. These do not hold yet ([what you see, and what to do instead](docs/notes/instance-replay.md#what-does-not-hold-yet)):
  - After the newest events of the store were deleted, a process can pass over new events in silence.
  - Instances that share a data key, such as a stream and its fork, do not load together.
  - A new dead letter can get the ID of a dismissed one, and then cannot be dismissed.
  - On PostgreSQL, an erased field of a stream that was shredded under `v0.223.0` or older can fail to open.
  - The release of a resource that never started can stay undone, and then its replacement does not start.
  - Items of a batch can stay pending if the store fails twice in a row.

  `Client.CaptureFixture` reads one
  instance, `Client.LoadFixture` writes it into an empty store of either kind, and
  `loomtest.OpenReplay` runs a build on it. Effects, Mesh, resource drivers, the bus and hooks
  are refused and counted, a settled effect returns its recorded result, and two records can be
  compared. **A fixture can hold customer data**, and Loom cannot stop a callback that opens
  its own connection ([guide](docs/notes/instance-replay.md)). A store that has any Loom data is
  refused before the replay writes or creates anything in it.
- Try a policy revision on a finished operation. `Client.CompareOperationPolicy` replays its recorded
  history under a revision that `Config.OperationMigrations` leads to, and lists each child whose
  commands would differ, with both commands. It dispatches and writes nothing, on the service's client or on a
  replayed fixture, which is a trial ([guide](docs/notes/instance-replay.md#compare-two-policy-revisions)).
- `Client.BackfillSnapshots` and the command `backfill-snapshots`
  (`cli/snapshots`, mounted in the application's operator binary) find the streams
  whose snapshot is missing, too old or of another shape: after `@snapshot` was
  added to long streams, after the state changed, and after this upgrade. They print the
  plan with counts, and save the snapshots only with `Apply` (`--apply`). `Rebuild`
  (`--rebuild`) replaces current ones too, after a fold changed. They work in batches
  beside running dispatches, without the append lock, keep any newer
  snapshot, and can be interrupted and repeated. A stream that cannot be folded is
  reported and passed over. No change of the schema
  ([guide](docs/notes/snapshot-backfill.md)).
- `Client.DismissDeadLetter(ctx, id, reason)` takes a dead letter that nobody will
  redrive off the list, `loom.dead_letters.depth`, the redrive ladder and
  `OnDeadLetter`. `Client.DismissedDeadLetters` lists the records: the letter, who
  dismissed it, when and why. They are kept until `Reset`. `POST
  /dead_letters/{id}/dismiss` and `GET /dead_letters/dismissed` serve it with the
  access of a redrive, and so does the console. A running redrive is never
  dismissed. A delivery from another service is marked as handled. That ends only the very event, and no other one with its number. If a letter does not say which event it has, as one of `v0.223.0` can and one of a retry that could not be read, its dismissal marks none, and the
  event runs if the bus brings it again. That of such a retry ends no attempt either. Otherwise **nothing starts the reaction to a dismissed delivery again**, also not a retry that waits or another letter of it, unless the delivery is
  another service's and that retry or letter says no time or no aggregate ID, as one of `v0.223.0` can: such a one still runs, so cancel or dismiss it too. The same goes for each of them if the dismissed letter is such a one. An attempt
  that is running gets `loom.ErrDeliveryLost` from what it does next, but not one from the bus if the dismissed letter does not say which event it has. Another letter of it leaves the redrive ladder at its next turn. If the event is one of the service's own, that letter stays and `OnDeadLetter` is told; if it is another service's, the letter is removed, as of a delivery that was settled, unless it says no time or no aggregate ID: then that letter keeps its turns. A redrive that lost its claim on
  the letter changes nothing any more ([limits](docs/adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md#known-limits)). **An effect in doubt is
  not settled**: the answer names it. `Migrate` adds the table
  `loom_dismissed_letters` and three columns to `loom_dead_letters`. An older release
  does not claim a letter that it redrives, and runs what was dismissed if a retry or its process comes to it, so finish the deploy before you
  dismiss one ([usage](README.md#dismissing-a-dead-letter)).
- `Client.Retries` lists the process reactions that wait to run again, and why: the
  last `loom.NotYet` reason or error, the attempts made and allowed, and the next
  time, or that it is being run now. It is paged and filtered by namespace, process
  and aggregate instance. `GET /retries` serves it beside `/dead_letters`, the
  console's Issues tab shows it, and `loom workflow retries` and `loom workflow
  inspect` print it. **A reason is shown to operators, as errors are**: put no secret
  in one. Event payloads are never listed, and values of the event's `@pii` fields
  are replaced in the reason when it is stored. A reason that an older release stored
  for an event with `@pii` fields is withheld until the next attempt. While an older
  release runs beside this one on PostgreSQL, a reaction that it runs shows as due in 5 minutes.
  No change of the schema ([usage](README.md#seeing-why-a-reaction-waits)).
- `Client.Close(ctx)` stops a client's background work, waits until all of it has
  ended, closes the SQLite file that Loom opened, and then gives up the controller
  lock of a local resource driver. If `ctx` ends first it returns a
  `*loom.CloseError` that names what still runs, keeps the store and the lock, and
  can be called again. It waits for calls under way too, such as `RedriveDeadLetter`,
  so whatever they do outside is recorded. Every call that writes then returns
  `loom.ErrClosed` and writes nothing, on both stores
  ([all of them](docs/notes/shutdown.md#what-a-closed-client-refuses)), and so does a
  `Start` that was under way when `Close` was called. A pool
  in `Config.DB` is never closed. Services that only cancel the context of `Start`
  behave as before. See [shutdown and backup](docs/notes/shutdown.md).
- Storage for held resources ([spec](specs/loom-held-resources.md)):
  `Client.Migrate` adds `loom_resources` and seven `loom_resource_*` tables on
  PostgreSQL and SQLite. A service that declares resources must call
  `BindResources` and then `TrustResources` before it can hold any, and
  `ResetResourceTrust` after a restore. `Start` refuses an unbound store or
  one bound to another installation or host. Services without resources need
  no change in their code. On a store that `Migrate` has not given these tables yet
  `DeleteStream`, `PreviewDeleteStream` and `ArchiveEvents` work as before.
- A look can call `loom.Hold`, `loom.Restart` and `loom.Release`, and reads
  `Looking.Resources`, `Looking.Resource(name)` and `Looking.ResourceNotes`.
  Intents and note acknowledgements commit with the look's commands or not at
  all. By default intents are only recorded.
  `loomtest.LoopScenario` takes resource records and notes and answers what
  the look asked for (`ResourceIntents`).
- `providers/proc`, a resource driver for processes on this host, on Linux
  and macOS. It starts trusted templates in process groups of their own,
  adopts them after a restart of the controller, and never repeats a start
  whose outcome is not known ([README](providers/proc/README.md)).
- `providers/podman`, a resource driver for containers and pods of a local
  Podman service, over a configured Unix socket. It adopts and removes only what
  its labels and immutable ID prove to be the resource, and never repeats a
  start ([README](providers/podman/README.md)). A held pod whose main container was
  renamed is `unknown`, not ended. If that container was removed after it had
  started, the pod is `exited` without a reason.
- `Config.ResourceRunner`, off by default, starts held resources after the
  look commits. It retries a start the driver proves did not happen within
  `start_timeout`, then reports `start_failed`. After a crash, timeout or lost
  reply it looks for the instance first, and repeats the start only if the
  driver is `ReplaySafe`. Otherwise the attempt stays `unknown` with the error
  `start_unresolved`. `Client.Resources` gives operators each attempt's next
  action and deadline.
- Operator calls for held resources, for trusted callers only.
  `Client.HeldResources` lists every attempt not yet released.
  `ReleaseResource` stops one exact attempt, also while its loop is parked,
  and bars new holds of that resource until `ReauthorizeResource` clears the
  barrier with its current generation (`ResourceBarrier`) and a new grant.
  `ResolveResource` settles a start that stays unknown, on evidence that it
  ended and nothing is pending. It is refused if the driver finds an instance
  or cannot answer. Refusals are audited too, in `loom_resource_audit`.
- A restored store has forgotten every revocation and used grant since the backup.
  Before `TrustResources`, repeat them from an exported audit: `ReleaseResource` on
  a quarantined store also bars a resource whose attempt the backup does not
  hold, and `Client.SettleResourceGrant` (`resources settle-grant`) records a
  grant as used. The [guide](docs/notes/held-resources.md#audit-export) says how
  to export the audit, and `reconcile --reset-trust` names the step.
- `TrustResources` refuses a store that is trusted already (`refused_trusted`)
  and points to the trust reset. It used to answer success without asking any
  driver.
- After a restore, an instance that evidence proves is no longer stopped because of
  an earlier attempt of the same resource that the backup still shows as held.
  `TrustResources` withdraws those attempts, reports them as `Superseded`
  (`superseded` in the command), and a look is told of the adopted one alone. If
  two attempts of one resource are both listed, or the store has a later attempt
  than the evidence is for, it is refused (`refused_unaccounted`).
- `resources reconcile` prints `bound`, `trusted` and `incarnation` also while a
  driver refuses its inventory, and still fails. `reconcile --bind` names in
  `next` what has to be repeated before `--trust` if an earlier store was lost.
- No build abandons a resource it does not know. A loop ends only when the store
  holds nothing of it, whatever the schema declares. An attempt whose resource is
  no longer declared is probed and released through its registered driver. If the
  driver is not registered, a client with `ResourceRunner` refuses to start and
  names the drivers and their attempts. Others log it. The attempt becomes
  `unknown` with the new error `driver_missing`, its next action is `driver`, and
  what waits behind it shows `waits_for`. The [guide](docs/notes/held-resources.md#change-the-schema-a-driver-or-the-build)
  says how to remove a resource, rename a driver key and roll back a build.
- A held attempt that no loop will release is reported: a build renamed or removed
  its aggregate, or its loop, or a client on a Loom without held resources ended the
  loop. It is logged as an error, has the next action `operator_release` and is
  counted in `loom.resource.loopless`. Loom never releases it by itself. Before the
  first look that holds, every client on such a Loom must have stopped
  ([guide](docs/notes/held-resources.md#the-first-rollout)).
- A client that was started before its service had resources learns of them within a
  minute, whatever its loops do, and from then on reports, probes and stops what is held like
  one that knew at `Start`. It matters if a first rollout is taken back while the old
  replicas go on. A service that never has resources pays one indexed query a minute
  ([guide](docs/notes/held-resources.md#turn-it-on)).
- `Start` counts the connection that a leading resource runner keeps, and refuses a
  PostgreSQL pool that has no room for it
  ([connections](docs/notes/held-resources.md#connections)).
- A leading resource runner that finds held attempts of a driver it does not register
  gives up the lead for two polls, so that one with the driver can take it. If none
  does, it leads again and offers it less and less often
  ([add a driver key](docs/notes/held-resources.md#add-a-driver-key)).
- Every driver in `Config.ResourceDrivers` is now in use, also one that no
  resource names: `TrustResources` and the sweep ask for its inventory too.
  `New` still warns of it. Remove a registration that serves nothing.
- `New` refuses a client with `Config.ResourceRunner` and a registered driver but no
  `Config.ResourceInstallationID`, also when the schema declares no resource. It
  used to drop the drivers and start without a runner.
- A runner tries for five seconds to record what a driver answered, and uses a kept
  proof that nothing started when it reconciles a held attempt. A driver that
  panics in `Find` counts as a failed lookup. After the store's clock steps back,
  retries and abandoned claims wait no longer than about two minutes.
- Operator calls trim white space around the actor, reason and evidence, so a
  grant with a space added is still the same, used grant.
- The JSON of a `ResourceInspection`, and so of `GET /resources` and
  `resources list --json`, leaves out the installation ID, which operators confirm
  from a separate record. `Scope.InstallationID` is still set in Go.
- `cli/resources` is an operator command to link into a service's own binary,
  as `cli/migrate` is. It lists held resources, releases, resolves and
  reauthorizes one exactly confirmed target, and compares the drivers'
  inventories with the store (`reconcile`), which only reports unless `--bind`,
  `--trust` or `--reset-trust` is given. `loom resources list --url URL` reads
  a running service. New for it: `Client.ListResources`,
  `Client.InspectResourceInventory`, `ResourceRefusal` and `GET /resources`.
- A [guide to held resources](docs/notes/held-resources.md) with setup, driver
  guarantees, recovery states, measured limits, what is not proven yet, and an
  operator runbook whose commands a test runs on SQLite.
- `loom.ResourceRequested`, `ResourceStarting`, `ResourceUnknown`,
  `ResourceStartFailed`, `ResourceStopping` and `ResourceReleased` name the
  remaining statuses of a held resource. The values are unchanged.
- `loomtest.TrustFreshResourceStore` binds and trusts the empty store of a test's
  client, and `FakeDriver.PlantOrphan` plants an instance that a sweep recognizes
  as an orphan.
- On PostgreSQL the clients with `Config.ResourceRunner` elect the one that works
  on held resources among themselves, under a lease and a connection apart from the
  process lease. A replica without it can no longer keep resources from being
  worked on by leading the processes, or by being of a newer generation. If
  resource work is due and no client does it, a client without it warns once
  ([which replicas need it](docs/notes/held-resources.md#which-replicas-need-resourcerunner)).
- The end of a refused orphan sweep is recorded: the first complete sweep after
  one that was refused or over the limit writes a `complete` row to
  `loom_resource_audit`, also from a new controller. Each controller logs its
  first complete sweep.
- On SQLite, `release`, `resolve`, `reauthorize`, `settle-grant` and `reconcile` with `--bind`,
  `--trust` or `--reset-trust`, and the `Client` methods under them, are refused
  with `refused_controller_running` while another process holds the controller
  lock in `Config.ResourceStateDir`. They hold it while they work. `list` and
  `reconcile` alone say that a controller is running
  (`Client.ResourceControllerElsewhere`).
- A resource driver can name the object because of which it refuses its inventory,
  by kind and immutable ID (`loom.ResourceInventoryRefused`). The sweep's warning
  and `reconcile` show it. `providers/podman` does so.
- The console's Resources tab shows each held attempt's status, waiting notes,
  deadlines and next action. It is read only.
- Resource driver calls are traced (`loom.resource.start`, `find`, `alive`,
  `stop`, `list`, `watch`), and `loom.resource.*` metrics count retries,
  transitions, stale claims, sweeps, orphans and held attempts. Labels are the
  service, driver, operation and outcome only. None holds a spec, a backend
  identity or a driver's error.
- An aggregate's archive policy also moves its settled resource attempts to
  `loom_resource_archive`, without spec or backend identity. A live loop keeps
  what it holds, its last attempts and undelivered notes. `DeleteStream` and
  `Reset` are refused while a resource is not released, and `DeleteStream`
  also removes the loop of an aggregate that declares resources. Attempt
  numbers, barriers and the audit survive both, so a recreated instance never
  repeats an outside name.
- With `Config.ResourceRunner`, the drivers' inventories are compared with the
  store at startup and every `LoopEvery`. An instance that no attempt, or only
  a released one, accounts for is logged and audited as an orphan.
  `Config.ResourceSweepCleanup`, off by default, also stops it once every sweep
  for `Config.ResourceOrphanGrace` (default two `LoopEvery`) suspected it.
  With more than `Config.ResourceSweepMax` orphans (default 50), an incomplete
  inventory, doubtful ownership, an untrusted store or a lost lead, nothing is
  stopped. Disable cleanup before restoring a store, and call
  `ResetResourceTrust` after it: until then, work started since the backup
  looks orphaned.
- With `Config.ResourceRunner`, released resources are stopped one at a time
  per loop, the last opened first, and a restarted one starts again only after
  the earlier attempt is confirmed gone. A start still under way blocks both:
  its instance is stopped when it arrives. `LookDone` releases everything and
  ends the loop with the last release. Until then the loop is not looked at.
  After three `stop_timeout`s of failed stops the loop gets a `stop_failed`
  note and a look, and the stop is retried every `LoopEvery`. The same happens
  when an ending as a whole takes longer than its resources' stops may.
- With `Config.ResourceRunner`, running resources are probed every `LoopEvery`,
  also while their loop is parked, and before a look when the last observation
  is older than `Config.ResourceFreshness` (default `LoopSoon`). A driver that
  implements `ResourceWatcher` has a resource probed as soon as it hints at a
  change. The loop gets a note and a look when its resource exits, is gone,
  becomes `unknown` because a probe failed, or recovers. A failed probe keeps
  the last confirmed state and never starts anything.
- [Workflow scale benchmarks](docs/notes/workflow-recovery.md#workflow-scale-baseline)
  measure single turns, grouped operations, duplicate delivery, restart drain,
  status reads and a plan of 300 children on SQLite and PostgreSQL. In that plan a child
  started within 0.44 s (p95) of its last dependency on PostgreSQL when a slot was free
  ([results](docs/measurements/workflow-scale.md)). Tests and docs only.
- [Incremental projection reads](docs/notes/projection-paging.md) support
  eligible public `@table` entities on SQLite and PostgreSQL. Enable each
  scope after normal migration and read it through the Go API with the
  application registry.
- `loomtest.NewFaultSchedule` scripts logical-time checkpoints and dropped,
  delayed, duplicated or reordered messages. Its workflow claimants can
  compete, cross lease and retry boundaries, and restart on SQLite or
  PostgreSQL. Each PostgreSQL claimant owns a pool and opens fresh sessions
  on restart. Replay uses the seed and delivery results in the trace.
  No schema migration is required. [Fault schedule guide](docs/features.md#reproducible-workflow-faults)
- Grouped workflow conformance covers eight provider and restart faults on
  SQLite and PostgreSQL. Durable process retries follow the schedule clock
  in conformance fixtures. No migration is required.
  [Run the cases](docs/features.md#group-and-provider-conformance)
- [December feature set](docs/notes/implemented-features.md): durable foreign
  projection inbox, online rebuild with progress and cancellation, exact
  receipt compaction, legacy replay parity gate, and console Performance tab.
- SQLite batched reads and folds, typed tables, series, optional list indexes
  and projection waits. GraphQL single and list joins now batch across parents;
  gateway work budgets and per-tenant throttling are optional.
- Range downloads and optional short-lived signed GET redirects for GCS/S3.
- [`loom.OnceReconciled`](README.md#recovering-uncertain-provider-acceptance)
  journals provider intent and acceptance for process effects. An interrupted
  submission is looked up by key after its lease expires. `Client.Migrate`
  adds nullable `provider_key`, `intent`, and `submit_until` columns to
  `loom_effects` on PostgreSQL and SQLite.
- Workflow inspection includes failure class, code, retry time, remedy and
  owner. Mesh retries offers on a durable schedule under the original key
  until the request deadline. Uncertain acceptance stays visible until
  provider evidence resolves it. [Workflow failure recovery](docs/notes/workflow-recovery.md)
- `FreezeOperationPlan` pins a loop operation's checks, dependencies,
  requirements, input digest, deadlines and policy across retries and restart.
  Run `Client.Migrate` to add `loom_operation_plans` on PostgreSQL and SQLite.
  [Operation plans](docs/notes/workflow-recovery.md#freezing-an-operation-plan)
- `AdvanceOperation` dispatches frozen plan children with bounded concurrency
  and per-child retries, and commits one parent join. Early close supports
  cancellation, bounded wait or transfer to a named owner. Run `Client.Migrate`
  to create `loom_operation_runs` on PostgreSQL and SQLite before deployment.
  [Dispatch and join](docs/notes/workflow-recovery.md#dispatching-and-joining-operation-children)
- Frozen groups support all-required and all-settled verdicts and explicit
  skip reports. A required check that settles without success blocks even
  while siblings are still running. The existing schema supports both modes.
  [Group outcomes](docs/notes/workflow-recovery.md#reading-group-outcomes)
- Workflow looks can record one repair per rejected input, append late findings,
  and freeze a changed replacement with the product transition. Run
  `Client.Migrate` to create `loom_operation_repairs` on PostgreSQL and SQLite
  before using the repair APIs. [Candidate repair](docs/notes/workflow-recovery.md#repairing-a-rejected-input)
- Authorized Go callers can pause, resume, cancel, or retry operation children
  with an expected run version, actor, and reason. The audit trail and parent
  wake commit with the action. Run `Client.Migrate` to add the journal on
  PostgreSQL and SQLite.
  [Child interventions](docs/notes/workflow-recovery.md#intervening-in-an-operation-child)
- `Client.OperationView` and `loom workflow inspect --operation ID` show
  grouped progress, verdicts, active child controls, attempt history, elapsed
  wall time and evidence references. Run `Client.Migrate` to add
  `loom_operation_history` and baseline existing runs on PostgreSQL and SQLite.
  Re-run it after a writer rollback to recover grouped views with incomplete
  history. If the table already
  exists, the first upgraded change can also record the baseline. Finishes
  preserve the run's joined state in its indexed flag.
  [Grouped inspection](docs/notes/workflow-recovery.md#inspecting-grouped-operations)
- `loom workflow status`, `loom workflow inspect`, and
  `Client.NamespaceLoopsStatus` show scoped workflow backlog and recovery.
  Lease workers are tracked separately from recovery owners. Run
  `Client.Migrate` for the additive worker columns and namespace schedule
  index on PostgreSQL and SQLite. [Inspection guide](docs/notes/workflow-recovery.md#diagnosing-a-stall)
- Opt-in agent timing tracks queue age, runtime, heartbeat silence and
  product progress using the store clock. Retries keep one overall deadline
  until a successful finish with a non-null JSON result closes the budget.
  Products can start distinct work on the same agent with a higher
  `AgentAsk.Operation` once prior termination is resolved. Inspection shows
  the operation number when set. The number uses the existing ask JSON.
  Claimed turns reconcile newer deadlines. When a timed deadline update
  finds the managed wait gone, the signed Mesh `job.taken` hook acknowledges
  it with HTTP 200 and leaves the request untouched. Signed `job.ended` hooks
  with unfamiliar end values can settle an attempt or confirm late
  termination. `loom workflow inspect --agent NAME` shows the limit and
  reason, reports the SDL cap as `declared_deadline`, and measures expired
  attempts through their deadline. Run `Client.Migrate` to add nullable
  `loom_agents.timing` metadata on PostgreSQL and SQLite.
  After a rollback, untimed attempts written by older runners keep their
  stored deadlines, legacy cancellation reason and late termination handling
  even when the row retains timing from a prior attempt.
  [Operation timing](docs/notes/workflow-recovery.md#bounding-an-agent-operation)

- `pubsub.Bus.Shutdown(ctx)` stops new deliveries, waits for the bounded
  push/pull delivery drain and accepted publishes, and closes resources.
  `Close` remains the abort-and-wait path; `Shutdown` returns at its caller's
  deadline even if a handler ignores cancellation.
- Background status now exposes `here_generation_stale` and
  `here_last_beat` (and their GraphQL counterparts), distinguishing a
  paused generation check from a known newer deployment.
- The gateway returns the stream version with every aggregate it serves:
  `version` on `{x}`, on each item of `{x}s` and its groups, and on
  `{x}Changed` and `{x}sChanged`. It is always the version of the state
  beside it. A state field or a join named `version` keeps the name, and the
  stream version is `aggregateVersion`. `loom.Row.Version` carries it for
  `QueryEntities` and `QueryEntityGroups` on an aggregate mirror. Run
  `Client.Migrate`: it adds a nullable `loom_version` column and two triggers
  to each mirror, on PostgreSQL and SQLite, and gives each row already there
  the version whose fold is the state it holds. It fails, naming them, on
  mirror rows whose stream has no events, which only a hand edit leaves: delete
  those rows or restore their events. An instance of the previous release may keep
  writing meanwhile; the triggers version its rows. An aggregate `@table`
  state field can no longer be named `loom_version`.
  [How it is stored](docs/notes/typed.md#aggregate-versions)

### Changed

- A second SIGINT or SIGTERM ends `loom archive` and `loom verify-archives` at once, as it does `loom.Serve`.
- The gateway refuses a variable of another type than its declaration, as it does a literal: a list or a number
  for a `String`, `1.9` for an `Int`, text for a `Boolean`, a number for a `UUID` or `Time`. Such a value was turned
  into text or cut short, and dispatched. The refusal comes before any resolver runs.
- A `Map` written in the query is now the plain value that the same `Map` in a variable is, not a syntax tree. Its
  whole numbers above 2^53 reach the resolver whole, as `int64`. A `Field` argument of type `Map` must be an object,
  and so must a `map` field of an input object it takes.
- `null` can be written in a query. It was a syntax error, though the same value in a variable was not. In a `Map` or
  `JSON` value it is a null; for an argument or an input field it is the same as leaving that out.
- A character escaped as a surrogate pair in a query's string is that character, not two broken ones.
- An enum that a type requires (`handling: Handling!`) can no longer be left out or null when the type is inside a
  command or a `Field`'s argument. The served schema has it nullable, and it reached the handler or `Resolve` empty.
  The gateway now refuses it, before `Prepare` too, and a generated `Validate()` checks the enums of the types a
  command takes, for a dispatch in the service's own process: run `loom generate`. A process or policy that
  dispatches such a value is refused from then on.
- An `Int` written in the query must fit 32 bits, as one in a variable must. A larger one reached the resolver.
- The operation picks the gateway's transport, not the `Accept` header. A
  query that accepts `text/event-stream` beside JSON is answered as JSON. A
  query whose `Accept` leaves out `application/json`, and a subscription whose
  `Accept` leaves out `text/event-stream`, get `406`. A client that accepts only
  `application/graphql-response+json` must add `application/json`. Both are
  UTF-8: a media range with another `charset`, or any other parameter but `q`,
  does not match. A subscription with no `Accept` header streams. One with
  more than one root field gets `400`: only one of them was ever followed.
- `{x}Changed` is nullable in the schema, and its first payload is `null`
  while the object does not exist; before, nothing was sent. Regenerate typed
  clients.
- A subscription that ends with an error sends no `complete` after it. A
  read that fails while a stream is open now sends its error; before, the
  stream ended with `complete`, as if it had finished. A stream whose results
  had errors beside their data, such as a hidden field, delivers them all and
  then ends with those errors instead of `complete`.
- Returning an `AgentRecord.Result` decoding error from a look now parks it
  immediately. Previous releases applied ordinary backoff to these errors.
  Classified failures still park with a negative `Config.LoopFailureLimit`.
  Use `EndWait` on `loom.looks-failing` or `RestartChild` to resume a
  classified hold.
- Commands from supervised turns now commit atomically with their parent
  or child handoff. Lock contention has a separate budget for full turns
  and a visible recovery deadline.
- Run `Client.Migrate` before starting upgraded agent loops. The additive
  migration adds eight columns across `loom_loop_due`, `loom_dead_letters`
  and `loom_agents` on PostgreSQL and SQLite.
- **Breaking:** `gblob`, `gkms`, `gpub` and `s3blob` moved to `providers/gcs`,
  `providers/gkms`, `providers/pubsub` and `providers/s3`, respectively. The old
  import paths are removed. See the [provider migration guide](docs/migrations/provider-imports.md)
  for alias examples and upgrade checks. No storage migration is required.
- MemoryBus publishes no longer copy a stable subscriber list. SQLite
  reuses translations of repeated parameterized statements in a bounded
  cache. Both stores build wide document selections without per-field
  temporary strings. See [benchmarks and tradeoffs](docs/measurements/runtime-performance.md).
- Codex runs and reports tests/checks locally before merging. Signed node
  attestations are optional; no replacement GitHub PR CI gate is required.
  Existing push-to-main CI and automatic release tagging are unchanged.

### Fixed

- A GraphQL `Long` is read the same from a literal as from a variable: `900.0` and `"900"` written in the query are
  taken too. It no longer goes by a `float64`: `-9223372036854776000`, which is out of range, was taken as the lowest
  `Long`, and `1152921504606847000.0` as another number. The error that refuses an `Int` or a `Long` with a fraction
  or out of range names the argument for a variable, a variable's default and an `Int` literal past 32 bits too, with
  the field of an input object: `Variable "$n" got invalid value 900.5 for argument "input.amount"`
  ([guide](README.md#the-gateway)).
- A nil list in a nested stored value no longer nulls the object around it.
  In GraphQL results a required list is `[]`, also inside another list, and an
  optional one (`[T]?` or `[T]`) is null and served nullable, as `loom graphql`
  already published it. Go cannot tell the two apart, so the type's required
  list (`loom.TypeDef`) decides, as it does for nested inputs. A type without a
  `TypeDef` serves every plain slice as required. A `?!` field of a `type` is
  now nullable in the served nested input too: regenerate to get that part.
- A failed `Client.RedriveDeadLetter` (and `POST /dead_letters/{id}/redrive`) updates the letter's error and
  `Failure` to the latest failure, as a redrive by `Config.RedriveLadder` does. They stayed those it was parked
  with. A held or `Persistent` failure takes the letter off the ladder and is reported to `OnDeadLetter`, if the
  letter was not reported before; another failure puts a held letter back on the ladder's current step. A manual
  redrive spends no step ([guide](README.md#effects-calling-the-outside-world)).
- A projection's `@table` row on PostgreSQL holds a timestamp truncated to the microsecond, as an
  aggregate's `@table` row and rows from before the batched fold do. The batch rounded it, so an
  instant 900 ns past a microsecond was stored one microsecond late. Rows it already wrote keep the
  rounded time until they are folded again: `Rebuild` the projection to correct them.
- On SQLite an idempotency key was forgotten at once, so a repeat under it ran again. It is
  now kept for seven days there too.
- `POST /commands/{Command}` and `POST /batches` hold a command body to the command's
  generated type. A property it does not declare, at any depth, is a 400 that names the
  path of each one (`unknown field "items[1].colour"`), and nothing is dispatched or
  stored. It was dropped in silence before, so **a client that sends extra properties must
  stop**. What is inside a `map` or `any` field is not checked. Commands already stored in
  timers, batches and plans run as before. The OpenAPI document lists the 400.
- A `Dispatch` whose transaction PostgreSQL aborts to break a deadlock (SQLSTATE `40P01`)
  runs again, whole, within `Config.ConflictRetries`, the budget it shares with optimistic
  conflicts, and commits once. It failed with the database's error before. A commit whose
  outcome is unknown, such as a lost connection, is still returned and never retried.
  `loom.dispatch.conflicts` counts these attempts too.
- `Client.Status`, `OutboxDepth` and the instance list work on SQLite. `Status` asked
  PostgreSQL's `pg_locks` for the lease, and times that SQLite computes could not be read.
- Batches complete on SQLite. How an item ended was never recorded there, and its claim
  counted as stale at once, so its command ran again and again.
- A batch item that a shutdown interrupts is no longer recorded as failed.
- On SQLite a schedule or `Client.Every` keeps the fraction of a second in its
  interval. 1.5 s came round every second, and an interval below a second was due
  again at once, so the runner fired it without a pause. On both stores an interval
  shorter than the poll now fires at most twice a poll, no longer without end.
- `MaintainSeries` does all its work on the connection that holds its lock. On
  a PostgreSQL pool of one connection it waited for a second one forever. A run
  that fails now undoes its partition changes; the next one starts over.
- An orphan whose stop hangs no longer keeps others from being stopped. The sweep
  tries the least recently tried orphan first, and does not take the time of its
  own stops for a gap in its watch.
- An instance that appears after `ResolveResource` settled its attempt as gone is
  reported as `conflicting`, with the status `gone`, and warned of once by each
  controller. It was counted as matched. `Restart`, `Release`, `LookDone` and
  `ReleaseResource` now look for such an instance and stop it before the attempt
  is released. Before, a restart started the next one beside it.
- A resource name of more than 128 characters is refused by the schema, the
  generator and `New`. Loom did not recognize the instances of one, and refused
  every sweep and trust of the service. A driver key or service name that is not
  UTF-8 or contains a NUL is refused too.
- `loomtest` clock-driven loops settle fake Mesh completions recorded before
  the deadline even when first observed at the deadline. Explicit looks use
  the supplied delivery time. No migration is required.
- A canceled process lease heartbeat releases the PostgreSQL session lock
  so a restarted client can resume its local event processes.
- Ending a parking wait clears the recorded failure and durably schedules
  another look. Inspection and resume report malformed wait metadata.
- PostgreSQL runners can refresh a still-live lease before starting a delayed
  turn in a claimed batch. Inspection retains the worker recorded for that lease.
- SQLite document-backed entity/record queries now bind timestamp cursors
  using the stored time representation, keep custom scalar pagination and
  NULL ordering consistent, support Unicode case-insensitive LIKE filters,
  and preserve JSON types in selected fields. Selected JSON is constructed
  after LIMIT, avoiding per-candidate work on wide list reads. PostgreSQL
  query shapes and the public cursor format are unchanged.
- SQLite constraint errors retain their diagnostics and distinguish unique,
  NOT NULL, CHECK, and foreign-key violations. Only the exact event stream
  unique key becomes an optimistic `ConflictError`.
- LISTEN reconnects refresh watchers and invalidate key/alias/decrypted-log
  caches. Listener sessions close before returning to the request pool and
  idle sessions have bounded probes. In-flight reads cannot refill caches
  invalidated while those reads were running.
- Failed startup no longer leaves local workers or partially registered
  subscriptions running; startup readiness is safe to read concurrently.
  REST/GraphQL streams release subscriptions after disconnects, including
  pending graphql-go forwarding sends, without holding HTTP shutdown open.
- The shared log tail avoids a full-window copy per append, covers gaps in
  global sequence numbers, and capacity-limits borrowed slices.
- Pub/Sub push reconciliation preserves server/operator-owned settings and
  existing authentication when Loom does not configure an identity. Push
  validation checks the configured verified service account as well as the
  audience. Cancelled subscriptions stop accepting work; active Pub/Sub
  deliveries can finish within a five-second drain, and graceful publisher
  shutdown does not manufacture an avoidable retry.
- Clean loop cancellation makes a best-effort release of its known active
  and remaining batch claims, conditional on the original lease token, so
  a restart need not wait for those leases to expire and newer claims are
  not cleared. The cleanup is shared by Postgres and SQLite.

- **An append resolves its DEK before taking the log lock, not while
  holding it.** `appendEvents` sealed each event's `@pii` fields (minting
  or unwrapping its stream's data key through `KeyWrapper`) after taking
  the service-wide log lock, so a `KeyWrapper.Wrap` or `.Unwrap` that
  reached a real KMS over the network — the latchkey symptom: a slow or
  stuck KMS call — held the lock for as long as the call took, hanging
  every other dispatch to the service behind it. Every event's PII is now
  sealed before the lock is taken. The same gap existed one step later for
  an aggregate's snapshot: `handleCommand` called `saveSnapshot` right
  after `appendEvents`, in the same transaction, so a due snapshot's
  `StatePII` was still sealed while the log lock — transaction-scoped and
  so impossible to release early — was held. `handleCommand` now seals a
  due snapshot (`sealSnapshot`) before calling `appendEvents`, and only
  writes the already-sealed bytes (`writeSnapshot`) after.

### Changed

- `Client.Start` is one successful call per client; concurrent or repeated
  calls return `ErrStarted`. Failed initialization is retryable. Create a
  new client to restart workers after cancelling their lifetime context.
- Generation-aware workers require a successful recent beat, using a 5s
  query budget independent of the poll and a minimum 30s freshness/peer
  liveness window. Stale episodes are logged once at ERROR. An older build
  can consequently wait at least 30s after an unclean newer-instance crash
  before resuming; clean shutdown removes the instance row immediately.
- Quick reaction/timer attempts wait only between attempts (100/200ms),
  not after the final failure. MemoryBus explicitly remains non-durable:
  cancelled/no subscribers do not retain messages for future delivery.

- **Two unused indexes on loom's own tables are gone.** `Migrate` no
  longer makes them, and drops them where an older release did, with
  `DROP INDEX CONCURRENTLY IF EXISTS` (no lock on writes).
  - `loom_entities_data`, the GIN `jsonb_path_ops` index on
    `loom_entities.data`. No loom query filters by containment, and
    keeping it made bulk upserts about 20% slower.
  - `loom_events_correlation`, the btree on `(service, correlation_id)`.
    Every event has a correlation id, so it grew with the log (172 MB on
    runsheet, 260 MB on Latchkey), and production never scanned it there.
    `QueryLog`'s correlation filter now walks `loom_events_by_service_seq`:
    bound it with `AfterSeq` or `Since` on a large log.
- **A runner writes its checkpoint only when it matters**
  ([ADR 0019](docs/adr/0019-a-runner-writes-its-checkpoint-only-when-it-matters.md)).
  Projection and process runners keep the position they reach over
  events they do not subscribe to in memory, and write their row with
  every event they apply.
  - Every `Config.CheckpointEvery` (new, default 1s), the client writes
    every runner's passed position in one statement, and reads every
    row back in the same statement.
  - Every checkpoint write is conditional on the row the runner last
    knew. A rebuild, skip, reset, rewind or another instance's step is
    never overwritten.
  - An idle step sends nothing, or one statement with no transaction
    when the runner does not know where it is.
  - `AwaitProjection` now counts only the events the projection folds.
    The new `Client.RunnersBehind(seq)` names the runners with an event
    they subscribe to between their row and `seq`.
  - On runsheet's e2e, checkpoints were about 46 writes an event and 89%
    of all statements.
  - Readers of `loom_checkpoints` see a running runner's row at most
    `CheckpointEvery` (plus a step) behind it, lagging only over events
    it ignores. A harness that waited for every row to reach the head
    should ask `RunnersBehind` instead.

### Added

- **A run is forked and re-run from a step** ([ADR 0018](docs/adr/0018-a-run-is-forked-and-re-run-from-a-step.md)).
  `Client.ForkStream` copies an instance's events up to a version into
  another namespace with the settled effects of reactions to them, so
  the service carries on from that step on today's code and `loom.Once`
  replays the recorded results. A stream with `@pii` fields forks: the
  fork shares its source's data key, so shredding the source redacts the
  fork too. `Client.CompareFork` lists the commands and events where the
  re-run parts from its source. `graphql.Config.Fork` serves
  `forkStream` and `compareFork` on the gateway and MCP to All access
  only. Schema: `loom_events` gains `command` (the command that wrote
  the event, `Event.Command`), and `loom_key_aliases` is new.

- **A stored command carries its schema version and is upcast when it
  runs.** A command takes `@v(n)`, and `upcast X @from(n)` — the event
  syntax — declares a hop for it; `loom generate` emits a
  `CommandUpcasts` interface (in `upcasts_gen.go`), an
  `Impl.CommandUpcasts` field and a once-only `command_upcasts.go` stub.
  Timers, batch items and plans are written with the command's version
  and lifted to the current shape before the handler sees them; a timer
  parked in the dead letters keeps its version for the redrive.
  `Migrate` refuses, naming the command, the version and how many stored
  rows, while any stored command holds a version no declared hop brings
  forward. Schema: `loom_timers`, `loom_batch_items` and `loom_plans`
  gain `command_version` (default 1, so rows already stored read as
  version 1, the only version a command had).
- **Every gateway serves its MCP server.** `graphql.New` serves the
  generated MCP server (search, describe, dispatch, get, list) at any
  path ending in `/mcp`, and with `graphql.Config.Issuer` set, the RFC
  9728 protected-resource document naming that issuer at
  `/.well-known/oauth-protected-resource` (and `…/mcp`), which a 401
  from `/mcp` names. Each call is one gateway operation under the
  caller's Auth, Policy, `@role` and `@allow` gates. Mount the gateway
  at the root to reach it; `graphql.Config.MCP` (`MCPOptions`) names
  the server, sets its public `Resource` and `Scopes`, or opts out with
  `Off`. `mcp.SignIn.Challenge` is exported.
- **The MCP server speaks MCP 2026-07-28.** Stateless: no `initialize`,
  no `Mcp-Session-Id`, `server/discover`, `resultType` on every result
  (go-sdk v1.8.0). Clients on 2025-11-25 with `initialize` and a session
  id are still served, with the same tools, inputs and results. The
  server advertises tools only: no `listChanged`, and no `logging`.
- **A loop asks an agent through Mesh.** `agent <name> { kind: "<kind>",
  deadline: <d> }` on a `@loop` aggregate declares an agent step; the
  generator writes `AggregateDef.Agents`, `Ask<Aggregate><Agent>` and
  `<Aggregate><Agent>Agent`. A look's ask is recorded (`loom_agents`),
  offers exactly one Mesh job of the kind under an idempotency key (a
  restart or a lost answer offers no second job), and waits on `mesh`
  until the deadline. `Client.MeshHook` / `graphql.MeshHooks` verify
  Mesh's signed hook and record the job's end as `finished` or `failed`,
  ending the wait and looking at once; an agent that never answers is
  `expired`, its job cancelled, and the look told. New package
  `loom/mesh`: Mesh's offer, hook and outcome shapes, `Sign`/`Verify`,
  `HTTPClient` and `Fake`. `loomtest.LoopScenario` gains `Mesh`,
  `AgentAnswered`, `Agents` and `Asked` (on a named `Instance`), and
  `loom.LookTurn` gains `Mesh` and `Agents`. Config: `Mesh`, `MeshTenant`, `MeshHookSecret`. Schema:
  `loom_agents`.
  ([ADR 0017](docs/adr/0017-a-loop-asks-an-agent-through-mesh.md))
- **loom tells a service when its background work goes wrong.**
  `Config.OnDeadLetter`, `Config.OnRunnerLag` (with
  `RunnerLagThreshold`, default 1m: the oldest unhandled subscribed event
  is older than that) and `Config.OnEffectInDoubt`, each called once per
  occurrence on the instance holding the process lease.
  `Config.RedriveLadder` redrives a process or timer dead letter on a list
  of delays before `OnDeadLetter` is called, so a passing failure heals
  itself. `loom.Persistent(err)` marks an error that will not pass: the
  reaction is dead-lettered at once, with no retries. Effects already
  settle through `Config.Reconcile`; `OnEffectInDoubt` reports the ones it
  cannot. Schema (additive): `loom_dead_letters` gains `redrives`,
  `redrive_at`, `notified_at`; `loom_checkpoints` gains `lag_notified_at`;
  `loom_effects` gains `in_doubt_at`, `doubt_notified_at`. `DeadLetter`
  gains `Redrives`.
- **loomtest runs time in a bubble.** `LoopScenario.RunFor` /
  `RunUntil` make each look as the runtime's rule makes it due, and
  fire each timer at its time, sleeping in between: inside
  `synctest.Test` a test of a loop's backoff and parking, a wait a day
  out or an approval a week out runs in no real time and the same way
  every run. `loomtest.LoopOf(t, reg, aggregate, ns, id)` looks with the
  registry's own look and keeps the aggregate's declared deadlines;
  `FailureLimit`, `Dispatch`, `EndWait`, `Answer`, `Approval`, `Looks`,
  `State`, `Parked` and `Done` round it out. `loomtest.Timers` holds
  what `loom.At` / `loom.After` / `loom.CancelTimer` schedule and fires
  it at its time; `ReactorScenario.Commands` hands a reaction's
  commands to it. The scenario now ends a look as the runner does:
  parked past the failure limit, `WaitFor` / `StopWaiting` /
  `LookAgain` / `LookDone` / `AskApproval` honoured, a panic counted as
  a failure. Underneath, the runner's pure part of a look is one
  exported `loom.LookTurn` (`StartLook`), with `LoopState.Waited` /
  `WaitEnded`, `ApprovalRecord.PastDeadline` / `Answer`,
  `loom.ApprovalWait`, `loom.Scheduled` and `loom.CancelsTimer`, so the
  harness and the runner share one rule. Two e2e tests drop 8.5s of
  sleeps now walked in a bubble.

- **A loop supervises its children.** `@supervised_by(Parent, field)` on
  a `@loop` aggregate: a child that is parked, reaches its end or has a
  wait run out brings its parent's look to within a second, and the
  parent is told `Looking.Children` and `Looking.ChildNotes` (each note
  once). `loom.RestartChild` clears a child's failures and parking and
  looks at it at once. Schema: `loom_loop_due` gains `parent_type`,
  `parent_id`, `child_notes`, `restarted_at` and `restarted_by`.

### Fixed

- **A runner's checkpoint probe reads the index, not the whole log**
  (v0.132.1). v0.132.0's one-statement probe asked `EXISTS` for an
  event past a position read from the runner's own row. The planner
  cannot see that position, guesses a third of the log lies past it,
  and with real parameters chose a sequential scan of `loom_events`
  expecting an early match. For a caught-up runner nothing matches, so
  every look read the whole log: in runsheet's production database
  (3.6 GB heap) the probe went from 118 to 9,819 seconds of query time
  an hour. The probe now asks for the first event past the position in
  `global_seq` order with `LIMIT 1`, which only the
  `(service, global_seq)` index serves cheaply; it reads three pages.
  (Postgres strips `ORDER BY` and `LIMIT` from inside an `EXISTS`, so
  that form does not help.) Still one statement with no transaction.
  `TestCheckpointProbeUsesTheIndex` fails if the probe plans a
  sequential scan of a seeded 200,000-event log, custom or generic.

- **A process passes a run of ignored events in one checkpoint write.**
  A process wrote its checkpoint after every event it read, including
  the types it does not subscribe to: on 2026-11-18 a loop in runsheet
  wrote 84,000 events of one type and each of its 205 processes spent
  hours writing 84,000 checkpoints to get past them. A step now writes
  after each subscribed event, as before, and once for each run of
  ignored ones, and where a batch read ends inside a run it looks up to
  10,000 events ahead for the run's end (a projection step does the
  same). Delivery is unchanged: subscribed events in order, at least
  once, a failed reaction's checkpoint just short of its event. The
  write that passes a run moves the checkpoint only from where the step
  left it, so it never overwrites a reset or another leader's progress
  ([ADR 0010](docs/adr/0010-a-newer-generation-takes-the-process-lease.md)).

### Changed

- **An aggregate folds every event it declares, emitted or not.** The
  generated `Fold` has a case for every event the aggregate's commands
  emit and for every event declared in its block that is not
  `@retired`. Before, a case lasted only while some command emitted the
  event: deleting the last emitter silently dropped it, and stored rows
  of the event replayed as if they were not there. To stop producing an
  event, delete its emitter and keep the declaration; its rows fold as
  before. `@retired` is still the only way to take a fold away. No new
  annotation.
  ([ADR 0016](docs/adr/0016-an-aggregate-folds-every-event-it-declares.md))

  **Migration:** regenerate `loomgen/`. An aggregate that declares an
  event no command emits gets that event's fold case back. runsheet
  gets the `KindProbe*` cases on `KindBreaker` and `KindFailureRecorded`
  on `KindFailureWindow`. If its state should no longer take the
  event's fields, mark the event `@retired`. A snapshot taken while a
  fold was missing does not refold the earlier rows; a replay from
  version 0 does.
- **An append no longer sends its NOTIFY inside its transaction.** A
  transaction that has queued a `pg_notify` takes a cluster-wide lock at
  commit, so every append was serialised on it as well as on the log
  lock. The notify now goes after commit, coalesced (one pending at a
  time, so a burst of appends shares one), and a lost one is recovered
  by the other instances' poll. On a local Postgres,
  `BenchmarkDispatchConcurrent` (internal/e2e) went from about 940 to
  1,310 appends/s at 8 concurrent dispatchers and from 890 to 1,320 at
  32.
- **Projections fold a batch with one read and one write.** A projection
  step read (and locked) its row and wrote it back for every event: two
  round trips each. It now reads every row a batch touches at once, folds
  the batch in memory in order, and writes each changed row once. A
  backlog of 2,000 events folds at ~7,800 events/s, up from ~1,470
  (`BenchmarkPerfProjectionCatchUp`). `@table` projections keep the
  per-event fold.
- **A load reads no snapshot for an aggregate without `@snapshot`.** One
  round trip fewer on every load and dispatch: a dispatch to a new stream
  ~1.69 ms from ~2.14 ms, a load of a 500-event stream ~1.03 ms from
  ~1.38 ms (`internal/e2e/perf_bench_test.go`, local Postgres).
- **A loop that keeps acting without progress is backed off, and the
  service is told** ([ADR 0012](docs/adr/0012-a-loop-is-declared-per-aggregate-and-a-wait-is-built-in.md)).
  A look's own commands emit events on its instance, and every event
  brought the next look to within a second, so a look that sent a
  command on every call ran flat out: on 2026-11-18 runsheet's item loop
  polled a deploy every 1.4s on 18 items for three hours. Once two looks
  in a row have sent the same commands (types and payloads) and nothing
  loom records about the instance has changed between them (its waits,
  their owners and deadlines, its outcome), the next look is 2s after,
  then 4s, doubling to `LoopEvery`; `LookAgain` is held to the same
  floor. A look that sends something else than the one before is a loop
  taking its steps and is not held back. An event the loop's own look
  did not cause is looked at within the second as before and ends the
  run, as does a look that changes what is recorded, sends nothing or
  fails. `Config.OnLoopActing` is called once per
  spell with a `LoopActing` naming the service, aggregate, namespace
  and id, and the spell is logged at WARN. `LoopState` gains `Acting`,
  `Sent` and `Outside` (read with `Client.LoopDue`), and `LookTurn.Sent`
  tells a turn the commands its look answered with, so `loomtest`
  scenarios back off as the runner does. Schema: `loom_loop_due` gains
  `outside_at`, `acting` and `acting_sent`.

### Added

- **`docs/features.md` and `loom adopt`: what a service is missing.**
  The guide says, for each feature, what it makes unnecessary and the
  release that brought it; `go tool loom adopt` lists the places a
  service still writes that code by hand (rules `ticker-goroutine`,
  `self-rearming-timer`, `timer-policy`). From here on, a release that
  adds a feature adds its entry to the guide and, where it can, an adopt
  rule, and names the rule here.
- **A @loop declares a deadline on its own state.** `deadline <name>
  after <d> while <field> in (<values>)` on a string or enum field: loom
  starts the wait when the field enters the values, ends it when it
  leaves, tells the look once when it expires and starts it again only
  after the field has left. It does what a `policy <name>Timer` with its
  list of arming and cancelling events did (adopt rule `timer-policy`).
  Schema: `loom_loop_due` gains `deadlines_fired`.
- **A failing look backs off, a panicking look is a failure, and a
  look that keeps failing is parked.** The loop runner counts each
  instance's failed looks in a row (`LoopState.Failures`,
  `LastError`) and looks again after `LoopBackoff(failures)` — 1s,
  doubling, never past `LoopEvery` — instead of every minute. A look
  that panics is recovered and counted, not a crash. Past
  `Config.LoopFailureLimit` (default 10) the instance is parked with
  the wait `loom.looks-failing` on its `operators`; an event, the wait
  ended with `Client.EndWait`, or its day-long deadline brings it back.
  `Client.LoopDue` and the new `Status.Loops` report it. Schema:
  `loom_loop_due` gains `failures`, `last_error` and `parked`.
- **`loomgen.NewPartialRegistry`: the registry a test builds.** It is
  the whole registry from an `Impl` that need not bind everything: a
  declaration nothing is bound to is there with its definition and no
  implementation, and panics only when loom calls it, where
  `NewRegistry` panics at once naming the first it misses. A test binds
  the one handler it tests, or none to read the schema's definitions; a
  service starts on `NewRegistry`. (v0.116.0 left an unbound declaration
  out.) **Migration:** regenerate `loomgen/`.

- **Bindings chain, and are read back.** A binding method answers its
  `Impl`, so one expression builds one —
  `*new(loomgen.Impl).Order(h).ShipOnPayment(p)` — where a composite
  literal did before `Impl` lost its fields. `loomgen.BoundBy(&impl)`
  reads what is bound, by the binding methods' own names, nil when
  nothing is: a caller wraps a handler before the `Impl` becomes a
  registry with `impl.Order(logged{loomgen.BoundBy(&impl).Order()})`.
  **Migration:** regenerate `loomgen/`; calls that ignore the result are
  unchanged.

- **`loomtest.Page`: a fake list read that pages as the store does.**
  `loomtest.Page(rows, q)` answers the page of `rows` after the row
  `q.After` names, at most `q.Limit` of them. It stands where a test's
  fake sliced by `Query.Offset`, so code that walks a list with
  `loom.Every` or `loom.Pages` is tested through the same cursor.

- **`loom.Every` and `loom.Pages`: a list read walked to its end.**
  `Every(ctx, read, q)` answers every row of a list however many pages
  that takes, or an error and no rows; `Pages` yields a page at a time.
  Both page by cursor, so they replace the `Offset` loops the keyset
  read ended. `Client.ListEntities(name)` and `Client.ListRecords(name)`
  are the reads to hand them, and `loom.MaxPage` (500) names the most
  rows one read answers. With no `OrderBy`, `Every` reads ascending by
  `updated_at`, so a row written to while the pages are read is met
  again and answered once (`every.go`).

- **Approvals: what is asked, who may answer, until when, and what then.**
  A loop asks a person with `loom.AskApproval(ctx, loom.Approval{Name,
  What, Role, Deadline, AtDeadline})` (or `Client.AskApproval`). The
  approval is a record that `Client.Approvals` lists as waiting on its
  role. `Client.AnswerApproval` takes a yes or no from someone holding
  the role, before the deadline; with no answer by then the approval
  becomes what it declared — `approve`, `reject` or `expire` — by
  `deadline`. Either way its instance's look is called and reads the
  outcome with `loom.LookingAt(ctx).Approval(name)`. The gateway serves
  `approvals` and `answerApproval` for a service with a `@loop`
  aggregate, and checks the caller's role. New table `loom_approvals`.
  ([ADR 0012](docs/adr/0012-a-loop-is-declared-per-aggregate-and-a-wait-is-built-in.md))

- **A wait: an owner, a deadline, and a loop it calls.** A loop that is
  waiting on someone says so: `loom.WaitFor(ctx, loom.Wait{Name, Owner,
  Deadline})` in a look, or `Client.Wait` from outside one. The wait is
  kept with its instance's looks. When the deadline passes with the
  wait still open, the instance's look is called and told the wait has
  expired and who was to answer (`loom.LookingAt(ctx).ExpiredWait`),
  once. `loom.StopWaiting(ctx, name)` and `Client.EndWait` end a wait
  that has been answered. A wait with no name, owner or deadline is
  refused.
  ([ADR 0012](docs/adr/0012-a-loop-is-declared-per-aggregate-and-a-wait-is-built-in.md))

- **A `@loop` aggregate's look runs, for every live instance.** Each
  instance has a row in the new `loom_loop_due` table. Its first event
  makes it due at once, every later event brings its next look to
  within a second, and with no event it is looked at again within a
  minute. The look learns which instance it is from
  `loom.LookingAt(ctx)` (`Aggregate`, `Namespace`, `ID`) and returns the
  commands for the next step, which run as one unit of work.
  `loom.LookDone(ctx)` ends an instance's looks until an event arrives
  for it; `loom.LookAgain(ctx, d)` asks for the next one sooner.
  `Client.LoopDue` reads when an instance is next looked at. Looks run
  on every instance of the newest generation, one runner per instance
  at a time. Regenerate `loomgen/`: an aggregate's definition now
  carries its look.
  ([ADR 0012](docs/adr/0012-a-loop-is-declared-per-aggregate-and-a-wait-is-built-in.md))

- **A loop's scheduling rule, and `loomtest.Loop`.** When a `@loop`
  aggregate's look is next made is one rule that reads no clock and no
  store, `loom.LoopState.NextLook`: no later than a minute after the last
  look (`LoopEvery`), within a second of an event that has arrived since
  (`LoopSoon`), and at the first deadline among the loop's waits. A
  `loom.Wait` has a name, an owner and a deadline, and a look reads why
  it was called with `loom.LookingAt(ctx)`: whether an event arrived and
  which waits have expired. `loomtest.Loop` runs a look under that rule
  with no database, handling the commands it dispatches so a second look
  sees what the first did. Nothing calls a look in a running service
  yet.
  ([ADR 0012](docs/adr/0012-a-loop-is-declared-per-aggregate-and-a-wait-is-built-in.md))

- **`loomtest.Postgres`: a database of its own for a test.** For what
  the given/when/then harness cannot show because it needs the store — a
  client's `Migrate` and `Start`, dispatches that commit, runners —
  `loomtest.Postgres(t)` creates a fresh database on the server
  `LOOM_TEST_PG` names, answers a pool on it sized for a test, and drops
  it when the test ends. With no server to reach the test is skipped.
  loom's own end-to-end tests use it.

- **Settings: declared, typed, and every change with a reason.**
  `setting build_cap: int @default(2)` declares a value a person may
  change while the service runs (`string`, `int`, `bool`, `float` or an
  enum). `loom generate` writes a typed reader, `loomgen.SettingBuildCap`.
  A namespace reads its own value, else the one set for every namespace
  (`loom.EveryNamespace`), else the default. `Client.SetSetting` and
  `ResetSetting` refuse an empty reason (`loom.ErrNoReason`) and a value
  of the wrong type, and keep every change: who, when, why, and the
  value before and after (`Client.SettingHistory`). The gateway serves
  `settings`, `settingHistory`, `setSetting` and `resetSetting` for any
  service that declares a setting, under its own rules. New tables
  `loom_settings` and `loom_setting_changes`. Regenerate `loomgen/`.

- **A signed export of a service's events, for audit.**
  `Client.ExportEvents(ctx, w, ExportOptions{Signer})` writes the log,
  or one namespace or a range of it, as lines of JSON: each event
  carries a hash chained from the one before, and the footer — the
  count and the last chain — is signed. `loom.VerifyExport`, and
  `loom verify-export --key <public key> <file>` on the command line,
  check an export away from the service and name the first event that
  does not check: a changed, dropped, added or moved event, a file cut
  short, or another key's signature all fail. `Ed25519Signer` and
  `Ed25519Verifier` cover a key in hand; a product signs with the key
  its identity service issued by implementing `Signer`. Events are
  exported as stored: a `@pii` field leaves sealed.

- **A build older than a stored event type refuses to start.** The store
  records, with each event type's first event, the release that wrote it
  (`loom_event_floors`; first write wins). `Start` returns a
  `*loom.FloorError` for a build whose release is older than any of
  them, naming the event type and the release to start instead: the
  rule "never roll back past new event types", enforced.
  `Config.Release` (else `LOOM_RELEASE`) states the build's release — a
  number of the code, the same on every deploy of one build, unlike
  `Config.Generation`. `Client.EventFloors` lists the floors. A build
  that states no release writes floors of zero and is never refused,
  and the first `Migrate` seeds a floor of zero for every type already
  in the log, with one pass over it.
  ([ADR 0013](docs/adr/0013-an-event-type-has-a-release-floor.md))

- **Package `contract`: every operation, as every principal.**
  `contract.Run(t, Suite{Gateway, Principals, Namespaces, Golden})` reads
  the gateway's own schema and, for each kind of principal the service
  names, records who may run each query and mutation, which rows each
  list shows it in each namespace, and which fields are hidden from it.
  The record is a JSON file committed beside the code; `Run` fails for
  every operation and principal that differs from it, naming both, until
  it is recorded again with `LOOM_CONTRACT_UPDATE=1`. A policy that skips
  a rule for one kind of principal changes that principal's rows and
  fails. With `Suite.Asks` (`contract.ReadAsks`, the shape of a client's
  published `gateway-asks.json`) every query, mutation and field the
  client asks must be served to every principal it serves; a refusal
  names the ask and the principal. Mutations and reads that take more
  than a namespace are probed, not run.

- **`wire:` in loom.yml: implementations wired by convention.** With
  `layout: folders`, `wire: wire` has `loom generate` write one wiring
  file per declaration into a generated package —
  `wire/order_aggregate_gen.go`, `wire/notify_process_gen.go` — each
  binding its implementation: the constructor `New<Name>` in its kind's
  package when there is one, taking nothing or the one dependency type
  the service's constructors share (`wire.Deps`), otherwise the type
  `<Name>`. `registry.go` only builds the registry from `wire.Impl(deps)`
  and no declaration edits it, so two branches that each add an
  aggregate touch disjoint files. `wire.Configure(func(*aggregates.Goal,
  wire.Deps))` in a hand-written file of the package is the wiring no
  convention says. A removed declaration's wiring file is removed, and
  `--check` covers the package.
- **`Client.Every`: a function on an interval.** The schedule for
  recurring work that is not a command. It is called at the start and
  every interval after, on one instance of the newest generation alive,
  and again at the next interval whatever came of the last call: an
  error or a panic is logged. `Status.Schedules` lists it. It is for
  work the service does once wherever it runs, not for a cache each
  instance keeps in its own memory.
- **Idempotency keys.** `loom.WithIdempotencyKey(ctx, key)` makes the
  next `Dispatch` run only if no dispatch of the same command to the
  same stream has committed under the key; a repeat does nothing and
  says so. The key is recorded in the dispatch's own transaction, so a
  dispatch that failed left none and runs when sent again, and two sent
  at once resolve to one. The gateway reads the `Idempotency-Key`
  header and answers a repeat `status: duplicate`; the MCP `dispatch`
  tool takes `key`. New table `loom_idempotency`; keys are kept seven
  days.

### Changed

- **`loom.Every` keeps every row of a newest-first read.** With
  `OrderBy: "-updated_at"` it reads oldest first and answers in reverse:
  walked from the newest down, a row written to while the pages were
  read moved behind the walk and was lost.

- **List reads page by cursor, with an id tie-breaker.** Every list
  read orders by its column and then by id, so rows that tie on the
  column have one order, and pages past a row with a keyset in place of
  `OFFSET`: a page walk visits every row once however many tie (a tie of
  113 rows stalled runsheet's merge queue on 17 Oct). `loom.Query.Offset`
  is replaced by `Query.After *Cursor`, built from a page's last row
  with `Row.Cursor(orderBy)`. Through the gateway, each row of a list
  carries a `cursor` and the list takes `after: String`; over HTTP, the
  list endpoints take `after_id` with `after_value` or `after_null=1`.
  ([ADR 0014](docs/adr/0014-list-reads-page-by-cursor.md))

  **Migration:** a caller that pages with `offset` moves to the cursor.
  The gateway's lists no longer accept `offset`, so a query that passes
  it fails validation; one that passes only `limit` is unaffected.
  Series lists keep `offset`.

- **No generated file lists the whole registry.** `loomgen/registry_gen.go`
  is no longer written. Every declaration registers itself from the
  file that holds it: enums, types, shared events, `@table` entities
  and series from their schema file's `_types_gen.go`; a projection loom
  folds itself from `<snake name>_projection_gen.go`; a schedule from
  `<snake name>_schedule_gen.go`. What is left is fixed: `loom_gen.go`
  holds `Impl` and `NewRegistry` and names nothing the schema declares.
  The `EventUpcasts` and `Look` interfaces move to `upcasts_gen.go` and
  `look_gen.go`, each written once the schema has an upcast or a
  `@loop`. So a change to a schema edits no file that another,
  unrelated change also edits, bar those two lists.
  `NewRegistry` puts every list of the registry in name order.

  **Migration:** regenerate `loomgen/`; `generate` removes the old
  `registry_gen.go`. `Impl`, `NewRegistry`, `EventUpcasts` and `Look`
  keep their names, so `registry.go` needs nothing beyond the binding
  calls described in the entry below.

- **Policies, processes and `@fold` projections register themselves.**
  Each gets its own generated file, `loomgen/<snake name>_<kind>_gen.go`
  (`shipOnPayment` → `ship_on_payment_process_gen.go`), holding its
  `Reactions` or `Folds` interface, a binding method on `Impl` and its
  definition, as aggregates and records already had. `registry_gen.go`
  no longer names any of them, so adding a policy or a process adds one
  generated file and changes none. One never bound panics when the
  registry is built, naming the call to add, where a nil field used to
  fail at its first event.

  **Migration:** regenerate `loomgen/`. `Impl` loses its field for each
  policy, process and `@fold` projection: in `registry.go`, move each
  out of the literal into a call of the same name —
  `impl.ShipOnPayment(&ShipOnPayment{})` for
  `Impl{ShipOnPayment: &ShipOnPayment{}}`. `Upcasts` stays a field. A
  service using `wire:` only regenerates. Policies that react to the
  same event now run in name order, where they ran in schema order.

- **Each schema file's types are generated into their own file.**
  `loom generate` writes the enums, named types, entities and series a
  `.loom` file declares, and the events it declares that no single
  aggregate or record owns, into `loomgen/<schema file>_types_gen.go`
  (`goal.loom` → `goal_types_gen.go`) instead of the shared
  `models_gen.go`. Two changes to types in different schema files no
  longer touch the same generated file. `models_gen.go` stays, holding
  only what no schema file declares: nothing, for a schema read from
  files. An event one aggregate or record emits still lives in that
  owner's file. The package, the type names and the events' wire format
  are unchanged, so callers need no edits. `schema.Enum`, `NamedType`,
  `Event`, `Entity` and `Series` gain `File`, the path of the schema
  file that declares each.

  **Migration:** regenerate `loomgen/` and commit the new
  `_types_gen.go` files with the emptied `models_gen.go`.
  `registry_gen.go` still lists every enum's values and every type's
  required fields, so two changes to those can still meet there.

- **A plan says what its reactions decide.** `Client.Plan` now runs the
  command, its policies and its processes on a transaction it rolls
  back, where it used to run the handler alone and list who reacts from
  the schema. `Plan.Events` is every event the run would lead to, in
  order — the command's own, then those of the commands its reactions
  dispatch — each with the command that emits it, the reaction that
  caused it (`Cause`) and the stream it is written to. Each
  `PlannedReaction` carries an `Outcome`: `decided`, with the
  `Commands` it dispatches (run, timer with its time, cancelled timer,
  batch); `calls`, for a process that reached a `loom.Once` call, which
  a plan does not make; `fails`; `not_yet`; or `not_followed`, past ten
  processes deep or two seconds. A policy that fails now fails the
  plan, as it fails the command. The gateway's `Plan` type and the MCP
  `dispatch` answer carry the same. A plan takes no log lock, so it
  holds up no dispatch but one to a stream it has written to.

  On upgrade: a plan now runs reaction code for something that has not
  happened. A reaction that reaches outside its transaction other than
  through `loom.Once` checks the new `loom.Planning(ctx)`;
  `Client.Dispatch` under a plan's context is refused. `runPlan` still
  checks only the command's own target, so what reactions decide at the
  run may differ from the plan.

- **The newest build alive publishes the outbox and consumes the bus.**
  On an in-process bus a relay delivers to its own instance's
  consumers, so an older build's relay handed every event to the older
  build's code; the relay now runs on the newest generation alive. A
  consumer of another service's events on a superseded instance hands
  the event back (`loom.ErrSuperseded`) before it looks at it, where it
  used to ack a type only the newer build subscribes to, park one it
  could not decode, or react with old code. `gpub` nacks it without a
  warning and stops pulling for three seconds, so an older instance
  does not slow delivery to the newer one by pulling and handing back.
  This closes the gap left open when timers, batches and projections
  moved to the newest generation.

- **A plan names what reacts.** Each event of a `Plan` now carries
  `Reactions`: this service's policies with the commands they may
  dispatch, its processes with the outside calls they declare, its
  projections with the read model they update — and `Published`, for
  an event that goes to the bus. Through a gateway, the other composed
  services' processes that consume the event are listed too, by
  service. It is read from the schema and nothing is run: a plan says
  who reacts, not what each would decide. `Client.Reactions` and
  `Client.ConsumedReactions` answer the same for any event.

- **`@allow` on a field: who is shown it.** A state or entity field
  takes `@allow(kind: admin)`. A caller no rule holds for still reads
  the record; that field resolves to null, and the response carries an
  error at the field's path with `extensions.code` `FIELD_HIDDEN`, so
  "hidden from you" is never read as "not set". The caller may not
  filter or order a list by a field hidden from it. A field's rule
  compares the caller alone, so what is hidden is the same on every
  record: the MCP tools mark it in `describe`, leave it out of a
  default `get` and `list` with a note beside the data saying so, and
  refuse it by name. `graphql.Executor.Hidden` answers a type's hidden
  fields for a caller. This is the one case in which the gateway
  answers in part; a `Policy` that forbids a field still denies the
  operation. **Migration:** regenerate `loomgen/`.

- **`PreviewDeleteStream`: what a stream delete would remove.** The
  same counts `DeleteStream` reports — events, snapshots, outbox rows,
  read-model rows, the projections left to rebuild — with nothing
  removed: it runs the delete's own statements in a transaction it
  rolls back, and shreds no key. `POST /streams/delete` takes
  `dry_run: true`.

### Fixed

- **`loom generate` writes no root `registry.go` when the registry is
  built elsewhere.** A service that keeps its registry in a package of
  its own (Tripline's `store/registry.go`) got a second `registry.go` at
  the root on every regenerate. A non-test file anywhere in the module
  that calls the generated package's `NewRegistry` is now reported kept
  in its place.

- **`loom generate` writes no stub for a type implemented in a file named
  otherwise.** A stub is named after its declaration (`order.go` for
  `Order`); an implementation the owner keeps in `model.go` got a second
  `order.go` declaring `Order` on every regenerate, which did not
  compile. The generator now reads the stub's directory first, and a
  file there that declares the stub's type or function is reported kept.

- **Two processes migrating one database no longer collide.** `Migrate`
  holds a lock for the database while it runs. `CREATE ... IF NOT EXISTS`
  does not stop two sessions creating the same table, or the same day's
  partition of a `@retain` series, from colliding in the catalog
  (`relation ... already exists`, or a duplicate key in
  `pg_type_typname_nsp_index`), so a rollout's instances or a test
  suite's packages migrating one empty database at once could fail.

- **An upload answers to its commands' gates.** `create<Name>Upload`
  was decided on the namespace alone, so a caller a command's `@role`
  or `@allow` refuses could still have the command run by opening an
  upload: the store dispatches it when the bytes land. The upload
  mutation now asks each of its commands' gates of the caller, with
  `@allow` own-fields read from the stored state. A schema whose
  upload dispatches a `@plan` command is refused: there is no caller
  at that point to show a plan to.

- **`schedule`: a command on an interval, with loom owning the clock.**
  `schedule flowWatch every 5m -> TickFlowWatch @in(platform)`
  dispatches the command at the deploy and every interval after, to one
  stream: `@in` names its namespace, `@id("uuid")` its id, or one is
  derived from the service and the schedule's name. It rides the timer
  table, on the newest generation alive, and its row is moved on after
  every tick whether the command succeeded or not, so a tick that fails
  does not end the series — which a command re-arming itself with
  `loom.After` cannot promise. A failed tick is logged, not parked.
  Missed ticks are not made up. `Status.Schedules` lists each with its
  next time. **Migration:** regenerate `loomgen/`.
- **`loom.NotYet`: look again until it is done.** A reaction that
  returns `loom.NotYet(reason)` is not a failure: it is looked at again
  later under its process's `@retry`, without the three immediate
  attempts and without failure logs. When the attempts run out the
  event is parked, saying how many times it looked. A process with no
  `@retry` that answers `NotYet` is parked at once, saying so.
- **`Client.ReplayProcess`: hand a process events it has been past.**
  For a process added after the things it is about exist, or whose
  outside call was down while they went by. Narrow it by event type,
  namespace or stream; `LatestPerAggregate` reacts once per existing
  thing; `DryRun` counts. The process's checkpoint does not move, and
  the replay's effects run again under its own id rather than being
  answered from the journal. Also `POST /processes/{name}/replay`.
- **The gateway records who ran a command.** `Access.Actor`, set by the
  `Auth` hook, is stamped on the metadata of every command a request
  dispatches, over GraphQL and through the MCP tools, so its events
  name the caller. A planned command's events name whoever ran the
  plan, with `plan:<id>` as their cause.
- **MCP sign-in discovery.** `mcp.Config.SignIn` names the endpoint and
  the authorization servers whose tokens it takes. A request with no
  usable token is answered 401 naming the sign-in document (RFC 9728),
  and `mcp.Mount` serves both the endpoint and that document. loom
  issues no token: the gateway's `Auth` hook still decides who a
  bearer is.
- **`loom access`: who may run what, as a document.** Every command
  and generated read under the name the gateway serves, with its
  `@role` names, its `@allow` rules read aloud and whether it is
  planned first. `--check` fails when the checked-in file is missing or
  stale; `loom graphql` and `loom openapi` take `--check` too.

- **The gateway serves agents over MCP.** `mcp.New(mcp.Config{Gateway: h})`
  mounts five tools over the handler `graphql.New` returned: `search`,
  `describe`, `dispatch`, `get` and `list`. They are the same for every
  schema, so a service with hundreds of commands gives an agent five
  tools, and they reach every command and read the composed schema has,
  hand-written `Field`s included. Each call is one GraphQL operation run
  in-process through the new `graphql.Executor` (`graphql.AsExecutor`),
  so it meets the gateway's `Auth`, `Policy`, `@role` gates, depth limit
  and redaction as an HTTP caller's does; the package holds no rules of
  its own. Streamable HTTP, stateless.
- **Doc comments.** A `///` block directly above an aggregate, record,
  entity, type, enum, command or field is its doc. The generator carries
  it into the registry (`Doc`, `FieldDocs`, `EntityDoc`,
  `EntityFieldDocs`), the gateway serves it as the GraphQL description,
  and the MCP tools search and show it. Plain `//` comments are notes
  and are never published. A schema with no `///` generates what it did
  before; the JSON artifacts (`loom openapi`, `loom graphql`) do not
  carry docs.
- **`@allow`: rules by what the caller is.** Beside `@role`, an
  aggregate, record, entity or command takes `@allow(...)` rules:
  `@allow(kind: admin) @allow(kind: session, project_id: caller.project)`.
  `attr: value` compares one of the caller's new `Access.Attrs`;
  `field: caller.attr` demands that a field of the thing operated on
  equals a caller attribute. The gateway checks the field against the
  stored state (a command's payload counts only where the state has
  none, so a caller cannot claim another owner's thing), refuses a get
  the caller does not own, and narrows a list and its subscription to
  the rows it does. Rules ride `Decision.Rules`, `Decision.List` and
  `Decision.Target`; `DefaultPolicy` enforces them, and a scoped caller
  with no `Attrs` meets no rule, so adding `@allow` fails closed.
- **A caller is shown what it could run.** The MCP tools' `search` and
  `describe` list an operation only when the caller could run it in
  some namespace it has. Each is asked of the gateway's own Policy as a
  probe (`Decision.Probe`, `graphql.Executor.Allowed`): no arguments,
  no target, nothing run. It is a listing aid — the call itself is
  decided again in full.
- **`@plan`: see a command's effect before causing it.** A command
  marked `@plan` is not run by its gateway mutation: the mutation
  answers a `Plan` — the events the command's handler decided it would
  emit, with nothing written — and `runPlan(namespace, id)` runs that
  plan: the same command, once, and only while its target is at the
  version it was planned against. A stale, spent or expired plan is
  refused. Both steps answer to the command's own gate, each as its own
  `Decision` (`Stage` plan, then run), so a `Policy` can let an agent
  plan what only a person may run. In core: `Client.Plan`,
  `Client.RunPlan`, `Client.PlannedCommand`, the `loom_plans` table
  (created by `Migrate`). In-process `Dispatch` is never held back. The
  MCP `dispatch` tool returns a command's whole answer, so a plan
  arrives with its events.
- **`Client.Status`: what the background work is doing.** One read of
  which instance holds the process lease (its generation and revision,
  whether it is yielding, whether the service needs a leader at all),
  every projection and process with its lag and — new — `BehindSince`,
  when the oldest event it has not handled was written, and what is
  waiting: timers pending and overdue, effects running and failed, the
  outbox, dead letters, held plans. It is read from the database, so
  any instance answers for the whole service. `graphql.Config.Status`
  serves it as the `serviceStatus` query (`runners(onlyBehind: true)`
  for what needs attention), to All access under `DefaultPolicy`, and
  so to the MCP tools. `GET /runners` is the same read and gains
  `behind_since`.
- **Idle runners back off: `Config.RunnerIdlePoll`.** A projection or
  process runner with nothing to do stepped every `Start` poll, and
  each idle step is a transaction. Runners are woken at once by new
  events through the log fan-out, so the unwoken step is a safety net:
  with `RunnerIdlePoll` set it stays at the poll after a round with
  work or an error and doubles on each idle round up to
  `RunnerIdlePoll`. Zero (the default) keeps today's behaviour.
  runsheet's e2e rig measured one settled rig at 1,277 transactions/s
  before and 202 after (5s, poll 200ms).

### Changed

- **Timers fire on the newest generation alive.** They fired on every
  instance, so after a deploy the previous revision's instances — idled
  with CPU allocated, kept for a traffic tag — went on firing timers
  and running the commands they hold with the old code. Every instance
  with a generation now keeps a row in `loom_instances`, refreshed each
  beat (the poll interval, between 0.1 s and 5 s), and fires timers
  only while no instance seen in the last four beats is of a newer
  generation. It is liveness, not a high-water mark: shift traffic back
  to an older revision and, once the newer one's instances are gone,
  the older ones fire again. `Status.Instances` (`serviceStatus {
  instances }`) lists the live builds. With no generation nothing
  changes: every instance fires.
- **Batches and projections follow the same rule.** Batch items hold
  commands, as timers do. A projection is folded by whichever instance
  takes its step lock, and an instance of an older build stepped over
  events only the newer build's projection subscribes to, moving the
  checkpoint past them: the read model stayed short of those events
  until rebuilt. Both now run only on the newest generation alive. A
  new instance announces itself on the service's channel after its
  first beat, so an older build stands down at once rather than at its
  next beat. `Status.HereNewest` says whether the answering instance
  is of the newest generation alive. Not covered: bus consumers, which
  still run on every instance (see the pull request).

### Fixed

- **A generation comes from the deploy, not the revision name.** v0.85.0
  ordered builds by the sequence in Cloud Run's `K_REVISION`, and Cloud
  Run does not number revisions in deploy order: on 2026-11-01
  `latchkey-00355-7rg` was deployed hours after `latchkey-00380-xih`,
  and 380 kept the process lease. A generation is now
  `Config.Generation`, else `LOOM_GENERATION` (set by the deploy, by
  convention `$(date +%s)`, on every deploy), else on Cloud Run the
  revision's `createTime` from the Cloud Run Admin API (needs
  `run.revisions.get`; any failure is no generation). The lease is named
  `loom lease g<generation> <revision>` and asked for with
  `<service> g<generation>`, so a v0.85.0 instance never takes it or
  is yielded to, and a deploy generation takes the lease from a v0.85.0
  leader, asking in its terms so it yields cooperatively. Deploy recipes
  should add `--update-env-vars LOOM_GENERATION=$(date +%s)`.
  `RevisionSequence` is deprecated. ADR 0010, amendment 2026-11-01.

### Fixed

- **A deploy moves the process lease to the new build.** The lease is a
  session advisory lock, and an instance of the previous revision that
  stayed alive (a traffic tag, CPU always allocated, a deleted revision
  running on) kept it, so the processes ran the old code for up to ~15
  minutes after a deploy, or indefinitely. An instance now has a
  generation, `Config.Generation`, defaulting to the sequence of Cloud
  Run's `K_REVISION` (`Config.Revision`), and names it on its lease
  session (`application_name` `loom lease <generation> <revision>`). A
  follower of a strictly newer generation asks the leader to yield
  (`NOTIFY loom.process_lease`); the leader stops between events, waits
  for the reaction in flight (at most 30s) and releases, and the
  follower, trying every poll/20, leads within milliseconds. A leader
  that does not answer within two polls has its session ended
  (`pg_terminate_backend`), a hand-over as at-least-once as a crash.
  Equal or older generations, and leaders whose session names none (an
  older loom), are never preempted; with no generation (no K_REVISION,
  or a negative Generation) nothing changes. No migration. See
  [ADR 0010](docs/adr/0010-a-newer-generation-takes-the-process-lease.md).

### Fixed

- **A handler's or policy's reads run on the dispatch's transaction.**
  `loom.Load`, `GetRecord` and `GetEntity` from inside a command handler
  or a policy went to the pool while the dispatch's transaction was open.
  That transaction holds the service's log lock from its first append to
  its commit, and every other dispatch waits on the lock holding a pooled
  connection of its own: once those waiters held every free connection,
  the holder's read never got one and nothing moved. mesh-api hung that
  way on 2026-10-30 (a hand-back's policy read the Lease record with the
  lock held; 20 minutes, every database route). The reads now run on the
  unit's own transaction, so they also see what the unit has written so
  far (a policy reacting to `InvoicePaid` loads the invoice as paid). A
  process reacts outside any transaction and still reads on the pool.

### Added

- **`Config.LogLockWait` bounds the wait for the log lock (default
  15s).** Past it, the dispatch fails with a `*LogLockError` naming the
  session that holds the lock (pid, state, transaction start, last
  statement), logs it at ERROR, and gives its connection back. A unit of
  work stuck while it holds the lock now shows as errors within seconds
  instead of a silent hang, and the connections the waiters return let a
  holder that waits on the pool go on.

### Fixed

- **Opening or sealing @pii fields no longer deadlocks a full pool.**
  The data-key read ran on the pool while the caller still held a
  connection: `readLog` and `Load` opened each event with the log rows
  still open, `Entities` did the same over its rows, and every write
  (dispatch, record, projection fold, timer, batch, dead letter) sealed
  through the pool from inside its transaction. A projection step also
  read the log on the pool from inside its own transaction. Each of these
  held one connection while waiting for a second, so once every pooled
  connection was held that way nothing returned. Now rows are read in
  full and closed before anything is opened, and the key is read (and
  minted) on the connection or transaction the caller already holds. A
  key minted inside a transaction commits or rolls back with the writes
  it seals, and is cached only after it is committed. Nothing about the
  stored data changes.

### Added

- **@retain series upkeep works for a DML-only serving role.** Migrate,
  run as the schema owner, creates `loom_series_partition_<service>` and
  `loom_series_maintain_<service>` (`SECURITY DEFINER`, search path and
  UTC pinned, tables and retention written into the body), and
  `MaintainSeries` and the append-path repair use them when they exist.
  Before, a serving role without CREATE on the schema failed every
  hourly maintenance pass (Postgres checks CREATE even for `CREATE TABLE
  IF NOT EXISTS` on an existing partition), so partitions ran out and
  appends past the last day failed. `Config.SeriesPartitionAhead` sets
  the days kept ahead (default 7, the old constant).

- **A `@table` projection declares its indexes.** Inside
  `entity X @table { ... }`, `index (col [desc] [nulls first|last], ...)`
  declares a secondary index over state fields and the meta columns
  (`service`, `namespace`, `id`, `updated_at`). The name defaults to
  `idx_<entity>_<columns>`. An unknown column, an index on an entity
  without `@table` and a duplicate column list are validation errors.
  `loom generate` emits the indexes as `TableDef.Indexes`
  (`loom.TableIndex{Name, DDL}`) and into `loomgen/tables_gen.sql`.
  `generate --check` reports an index-only mismatch. `Migrate` builds each
  index with `CREATE INDEX CONCURRENTLY` on its own connection, outside
  any transaction. It drops and retries an invalid index left by a failed
  build (up to 3 attempts, then an error naming the index), and running it
  twice is a no-op. On runsheet production, an index on
  `(service, namespace, org_id, updated_at DESC NULLS LAST)` took page reads
  of `loom_t_platform_work_item_index` from 79,390 to 1,282 buffers per call
  ([ADR 0009](docs/adr/0009-a-projection-declares-its-indexes.md)).
  **Migration:** regenerate `loomgen/`.

- **A declared query generates its index.** Inside the same
  `entity X @table { ... }` block, `query (filter_col, ..., order_col
  [desc] [nulls first|last])` declares the index a filtered, ordered,
  paginated list read needs, without working out the index by hand.
  All columns but the last are equality filters; the last carries the
  order and a trailing `id` column, appended automatically in the same
  direction as the stable tie-breaker a list page needs so no row is
  split or repeated across pages. `query (status, updated_at desc
  nulls last)` desugars at parse time into the same `schema.Index`
  `index (status, updated_at desc nulls last, id desc)` would, so it
  rides ADR 0009's generator and `Migrate` pipeline unchanged. Restricted
  to entity `@table`, like `index`
  ([ADR 0011](docs/adr/0011-a-declared-query-generates-its-index.md)).
  **Migration:** regenerate `loomgen/`.

- **A list read can ask for only the fields it needs.** `Query.Fields
  []string` is opt-in on `QueryEntities`/`QueryRecords`; nil or empty
  keeps the existing whole-row read, byte-identical. Named, a `@table`
  list read's SELECT narrows to those columns, so an unasked TOASTed
  column is never read — measured at a 0.0060 buffer ratio for a page of
  50 rows against an 8192-byte column
  (`docs/measurements/list-read-buffers.md`). The GraphQL list fields
  (`{x}s`, `{x}sChanged`) opt in automatically from the query's own
  selection set
  ([ADR 0009](docs/adr/0009-a-list-read-selects-only-asked-fields.md)).

### Changed

- **`Reset` empties tables with `DELETE` instead of `TRUNCATE`**, as
  `Rebuild` already did. Indexes survive either way, and `Reset` no longer
  takes an `ACCESS EXCLUSIVE` lock. On a very large store it is slower and
  leaves dead tuples for autovacuum.

- **`loom generate` writes one file per aggregate and record, and adding
  one changes no existing generated file.** Each aggregate and record has
  its own `loomgen/<snake name>_gen.go`, holding its commands, the events
  only it emits, its state and fold, its `Handlers` interface, its def
  function and its binding method on `Impl`. It registers itself with
  `NewRegistry`, which adds aggregates, then records, in name order.
  `models_gen.go` and `registry_gen.go` keep only what is shared and name
  no aggregate or record, so two branches that each add an aggregate no
  longer conflict in `loomgen/`. Output is byte-for-byte deterministic
  ([ADR 0008](docs/adr/0008-one-generated-file-per-aggregate.md)).
  **Migration:** `Impl` no longer has a field per aggregate and record.
  A `registry.go` that sets them stops compiling after you regenerate.
  Bind each aggregate and record with its method, and keep the reactor
  fields in the literal:

  ```go
  impl := loomgen.Impl{ShipOnPayment: &ShipOnPayment{}}
  impl.Order(&Order{})
  return loomgen.NewRegistry(impl)
  ```

  Alternatively, delete `registry.go` and regenerate for a new stub. An
  aggregate or record left unbound panics at `NewRegistry`, naming the
  call to add. No type or `Handlers` interface is renamed. Commit the
  regenerated `loomgen/`, and `generate --check` passes.
- **`loom generate` removes orphaned generated files.** A `_gen.go` or
  `_gen.sql` that has loom's header but that the schema no longer
  produces is deleted and reported as `removed <path>`. A renamed or
  deleted aggregate's file is the usual case. `generate --check` names
  such a file stale. Files without the header, and stubs, are never
  touched.

### Added

- The agent skill (`loom skill`) gains "When a rebase or merge conflicts in loomgen": resolve only the `.loom` sources, take either side of the generated files, regenerate with `go tool loom generate`, check, and commit the generator's output. Never hand-merge a loomgen conflict.
- **`loom skill` writes a Claude Code skill for loom into the repository.**
  `.claude/skills/loom/SKILL.md` at the repository root, stamped with the
  loom version: the loop, the pinned generator, the naming and effect rules,
  reading after a dispatch. `loom init` writes it too; `loom skill --check`
  fails when it is missing or stale ([ADR 0007](docs/adr/0007-loom-writes-its-agent-skill.md)).

### Fixed

- **A process, policy or `@fold` projection named after an aggregate
  compiles.** `aggregate FleetStall` beside `process fleetStall` used to
  generate two `Impl` fields called `FleetStall`. The reactor's field now
  takes its kind (`FleetStallProcess`, `…Policy`, `…Projection`); its
  interface, stub type and runner name are unchanged. Name reactors for what
  they do, not for their aggregate ([ADR 0006](docs/adr/0006-a-reactor-named-after-an-aggregate.md)).

### Added

- **`loom generate --check`.** Renders every loomgen file in memory, writes
  nothing, and exits non-zero naming each file that differs from disk or is
  missing. Stubs are never compared. Run `go tool loom generate --check` in
  CI ([ADR 0005](docs/adr/0005-generator-is-pinned-and-checked.md)).
- **`loom init` pins the generator.** If the current directory has a go.mod
  (go 1.24 or newer), init adds `tool github.com/go-apis/loom/cmd/loom`,
  idempotently, so a loom bump's require line moves the generator.
- **Enums extend across files: `enum X += { … }`.** A feature can add a
  member to an enum declared in another file. Values keep declaration order
  (home first, then extensions in path order). An extension with no home,
  a second home declaration, a value declared twice, and an empty extension
  are refused with `path:line` positions. Schemas without `+=` parse as
  before ([ADR 0003](docs/adr/0003-schema-is-a-directory.md)).
- **A schema is a directory of files, so a new aggregate is a new file.**
  `schema:` in loom.yml may name a directory (every `*.loom` under it, at any
  depth), a single file, or a glob, and `loom check` takes directories. The
  files are joined in path order and parsed once, so a file may refer to an
  event, type, or enum declared in another. Errors name `path:line:`. The
  first file by path opens with `service X`; later files may repeat the
  same name or omit it, and a different name is refused. Since "first" is
  by path, the README's layout opens every file with the header. A
  declaration that runs past the end of its file is refused. The old per-file merge (which
  dropped enums and series from every file after the first, and could not
  resolve cross-file references) is gone. Library: `sdl.ParseFiles`,
  `sdl.ParseDir`, `sdl.ParseFS`, `sdl.ParsePaths`; `sdl.Parse` is unchanged.
  `loom init` now writes `schema: schema/`
  ([ADR 0003](docs/adr/0003-schema-is-a-directory.md)).

### Fixed

- **A nested type's optional list is nullable in GraphQL, as the schema
  says.** A schema `type` used inside a command, such as runsheet's
  `type NodeScaling { accounts: [NodeScalingAccount]? }`, was served as
  `accounts: [NodeScalingAccountInput!]!`. A client that omitted the list
  was refused with `got invalid value`. The generator now writes each
  type's required list to `Registry.Types` (`loom.TypeDef`), and the
  gateway makes a nested input field NonNull only when the schema requires
  it, as it already did for top-level command fields. An omitted optional
  list reaches the command as a nil slice. Regenerate to pick this up: a
  registry without `Types` keeps the old pointer-based rule
  ([ADR 0004](docs/adr/0004-nested-input-nullability-follows-the-schema.md)).
- e2e proof of the fix above: `TestGraphQLNestedOptionalList` drives the
  e2e orders schema's `Fulfilment` type (`windows: [FulfilmentWindow]!`,
  `gifts: [GiftNote]?`) through `PlaceOrder` on the live gateway. It checks
  introspection, the emitted SDL, and that an omitted or null `gifts`
  arrives as a nil slice.

## [v0.54.0] — 2026-09-25

### Fixed

- **Timer firing no longer deadlocks against event appends. This was the
  runsheet incident of 2026-09-25, 13:14–13:55Z, on loom v0.50.0.** For 41
  minutes, every event append in runsheet's `runsheet` namespace hung until
  Cloud Run cut the request at 60s. That took down the node's reports,
  `setGoal` and GitHub webhooks. One poller transaction sat idle in
  transaction for 1,533s.

  The cause was `fireDueTimers`. It selected a batch of due timers
  `FOR UPDATE SKIP LOCKED` and then fired each one, a command dispatch on
  another connection, while the claiming transaction still held the row locks.
  runsheet's integrator re-arms the same key on every look
  (`loom.After(PollIntegration)`). The re-arm's upsert waited on the poller's
  row lock while it held the namespace append lock
  (`pg_advisory_xact_lock(hashtext('loom_log_'||ns))`). The poller's next fire
  then waited on that append lock. One edge of the cycle is an
  application-level wait, so Postgres's deadlock detector could not see it,
  and the cycle lasted until a transaction was killed.

  The fix is **claim → commit → fire**:
  - Due timers are claimed by a 5-minute **lease** in one autocommitted
    statement that pushes `fire_at` forward. No lock is held while a timer
    fires.
  - After the fire, the row is deleted **conditionally**, only if its
    `fire_at` and `command` still match the claim. A same-key re-arm made by
    the fired command's reactions is therefore kept as the next firing.
  - Durable `@retry` rows (`loom:retry`) get the same fix. `fireRetry` runs
    the reaction with no transaction open, then records success, re-arm or
    park in one short conditional transaction.
  - A fire that keeps failing is **parked** to dead letters (runner `timer`)
    in the same transaction as its delete, so nothing is lost. A claim that
    is never completed, for example after a crash, comes due again when its
    lease expires. Delivery stays at-least-once, as before. A runner that
    stops mid-batch hands its unfired claims back.

  Regression tests with a real Postgres are in
  `internal/e2e/timer_rearm_test.go` and `internal/e2e/retry_test.go`. They
  fire, re-arm the same key in the reaction, and must complete within 5s.

### Changed

- New rule: **no runner holds a claim transaction open across a dispatch**.
  See [ADR 0002](docs/adr/0002-no-transaction-across-a-dispatch.md). Audit
  of the other runners:
  - The batch runner (`batch.go`) already claims, commits and then
    dispatches, so it is safe.
  - The process runners (`runner.go`) wrap no reaction in a transaction, so
    they are safe.
  - The outbox relay (`relay.go`) still holds its transaction across
    `bus.Publish`. This is a **documented exception**: publishing is not a
    command dispatch, and it takes none of the locks the relay holds.
- A leased timer appears on `GET /timers` with its lease expiry as
  `fire_at`.

### Upgrading

- No schema or API change. Consumers on v0.50.0–v0.53.0 should bump to
  v0.54.0 or later (`go get github.com/go-apis/loom@v0.54.0`). runsheet
  takes this release through its loom bump.

[v0.54.0]: https://github.com/go-apis/loom/releases/tag/v0.54.0
