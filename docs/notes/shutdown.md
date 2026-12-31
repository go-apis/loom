# Shutdown and backup

`Client.Close(ctx)` stops a client and says when it has stopped. It refuses new
work, cancels what `Start` runs and waits until all of it has ended: loops,
resource calls, timers, batches, the relay, projections, processes, bus
deliveries, elections, the watchdog, the listener, retention and series
maintenance. A call that writes and that a caller has under way, such as `Dispatch`
or `RedriveDeadLetter`, is waited for too, and is not canceled. So whatever it does
outside is still recorded. So is a timer, a look, a batch item, a process's reaction or a `Client.Every` function that was
running and ended without an error, however long the store takes for that. The instance that leads the service's processes gives
the lead up only after that, or after 30 seconds, so no other instance reacts to the same event meanwhile. Then it closes the SQLite file that `Config.SQLitePath` named, and
last gives up the controller lock of a local resource driver.

## Order for a server

1. Stop taking requests and wait for those under way: `http.Server.Shutdown`.
   Streams (`/events/stream`, GraphQL subscriptions) end with their request, not
   with `Shutdown`, so give their requests a context you can cancel.
2. `client.Close(ctx)`, with a deadline shorter than what the platform allows.
   Leave the context of `Start` alone until it returns.
3. Shut down the bus, such as `pubsub.Bus.Shutdown(ctx)`. A delivery that arrives
   after step 2 began is refused, so the bus delivers it again to another instance.
4. Close the pool passed as `Config.DB`. Loom never does.
5. Cancel the context of `Start`, and flush telemetry.

```go
appCtx, cancel := context.WithCancel(context.Background()) // not the signal's
defer cancel()
if err := client.Start(appCtx, 5*time.Second); err != nil {
	return err
}
go server.ListenAndServe()

<-signals.Done() // signal.NotifyContext(context.Background(), syscall.SIGTERM)
ctx, stop := context.WithTimeout(context.Background(), 25*time.Second)
defer stop()
err := errors.Join(server.Shutdown(ctx), client.Close(ctx))
var still *loom.CloseError
if errors.As(err, &still) {
	log.Error("not stopped in time", "running", still.Running)
	return err // the process ends with that work under way, as in a crash
}
pool.Close()
```

## What Close answers

- `nil`: nothing of the client runs any more, and its store is closed.
- A `*loom.CloseError`: `ctx` ended first. `Running` names what still runs, such
  as `timers`, `loops`, `redrive` or `process:billing` (and `process lease` with that, which it still holds for it), and `errors.Is` finds the context's
  error. The store is still open and the controller lock is held, so no second
  controller with a local driver can start. On SQLite no other client takes a timer
  that this one still fires. Call `Close` again to go on waiting.
- Any other error came from closing the SQLite file or the lock. The client is
  closed all the same, and every later `Close` answers the same.

`Close` can be called more than once, by several goroutines, before `Start` and
after a `Start` that failed. A `Start` that was under way returns `loom.ErrClosed`,
and `Close` waits for whatever it launched.

`Close` cannot end code that ignores its context. Pass the context of a look, a
reaction or a `Client.Every` function on to whatever it calls. A bus delivery has
the context of its transport, which `Close` does not cancel. Never call `Close`
from the client's own work, such as a reaction, a hook or the `Progress` function of
`RebuildOnline`: it would wait for itself.

A long call, such as `RebuildOnline`, `ReplayProcess` or `ArchiveEvents`, holds up
`Close` until it ends. Cancel the context you called it with to end it sooner. Only
`BackfillSnapshots` stops by itself, between two streams: it returns `loom.ErrClosed`
with its report so far, and what it had saved stays.

## What a closed client refuses

If it begins after `Close` was called, also if that timed out, each of these returns
`loom.ErrClosed` before it has written anything or called anything outside:

| For | Calls |
| --- | --- |
| Commands | `Dispatch`, `DispatchResults`, `Begin`, `Schedule`, `EnqueueBatch`, `Plan`, `RunPlan` |
| Reactions and dead letters | `RedriveDeadLetter`, `RedriveDeadLetterAs`, `DismissDeadLetter`, `ReplayProcess`, `ResolveEffect`, `ResolveEffectRedrive` |
| Effects in a reaction | `Once`, `Do`, `OnceReconciled` |
| Workflows | `Wait`, `EndWait`, `WakeLoop`, `DeliverWorkflowMessage`, `AskApproval`, `AnswerApproval`, `AnswerApprovalWith`, `WithdrawApproval`, `ObserveAgent`, `MigrateWorkflow`, `AdoptLoop` |
| Operations | `FinishOperationChild`, `FinishOperationChildWithEvidence`, `InterveneOperationChild`, `MigrateOperation` |
| Settings, series and files | `SetSetting`, `ResetSetting`, `SetSettingRevision`, `ResetSettingRevision`, `SeedSetting`, `AppendSeries`, `RetractSeries`, `MaintainSeries`, `CreateUpload`, `FinalizeUpload` |
| Held resources | `BindResources`, `TrustResources`, `ResetResourceTrust`, `ReleaseResource`, `ReauthorizeResource`, `SettleResourceGrant`, `ResolveResource` |
| Streams and archives | `DeleteStream`, `Shred`, `ForkStream`, `ArchiveEvents`, `OffloadArchives`, `RestoreStream`, `ClearArchiveDisk` |
| Projections and upkeep | `Rebuild`, `RebuildOnline`, `SkipStalled`, `EnableProjectionPaging`, `BackfillSnapshots`, `CompactDedup`, `EnableFollowing`, `Follow` |
| The store and the client | `Migrate`, `MigrateRecords`, `LoadFixture`, `Reset`, `Start` |

A `Transaction` that `Begin` opened is counted until its `Commit` or `Rollback`, so `Close`
waits for it. A `Follower` is counted while `Follow` sets it up and in each `Read` and
`Close`, and a closed client refuses those too.

These have no error to return. `StartRelay` does nothing. `HTTPHandler` and `OperatorHandler` answer every
`POST` with status 503, and `MeshHook` each change of a job, which Mesh sends again.

The client's own work is the exception: until it has ended it may still write what it
decided, if it passes on the context it was given. A reaction that calls `Schedule`
with another context is refused.

Whatever only reads is not refused. On SQLite it returns `loom.ErrClosed` once the file
is closed. On PostgreSQL it goes on working for as long as your pool is open. A read of
archived events may still fill the cache in `Config.Cache.ArchiveDisk`. `Rewrap` takes
a pool and `RewrapKeys` a pool or a file, and neither a client, so no `Close` concerns them.

## Only canceling the context

A service that cancels the context of `Start` and never calls `Close` behaves as it
did before `Close` existed. Its work stops, but nothing says when, and the SQLite file
stays open until the process exits. The controller lock is given up as soon as its
loops and driver calls have ended, while a timer or a reaction may still run. `Close`
after the cancellation still waits for all work, but it cannot hold a lock that
is gone. That is why step 2 comes before step 5.

## Back up a SQLite store

The file holds every service that uses it. With all of them stopped:

1. Stop everything else that has the file open: other clients, a `sqlite3` shell.
   SQLite folds its log into the main file only when the last connection closes.
2. Call `Close`, and go on only if it returned `nil`. After a `CloseError` the newest
   events may be in `loom.db-wal` alone. **`v0.223.0` has no `Close`**: cancel the context of
   `Start`, and wait until the process has ended. It leaves events in `loom.db-wal`, so fold them in:

   ```sh
   sqlite3 loom.db 'PRAGMA wal_checkpoint(TRUNCATE);'
   ```

3. Check that there is no `loom.db-wal` beside the file. If there is one, something
   still has the file open, or did when it crashed.
4. Copy `loom.db`. It alone holds every event up to the newest.
5. Copy what is not in the file: the blob store, any remote archive, and the keys of
   `@pii` fields, which belong somewhere else than the backup.
6. Start a new client. A closed one cannot be started again.

The directory `loom.db-timers` says which timers fire at this moment. After `Close`
returned `nil` it has only claims to give back, if any, and one small file that says that
Loom made the folder. It is not part of a backup. Without it those wait for their lease, 5 minutes.

If a folder of that name was there before, or a link to one, Loom uses it as it is, and puts
its own files beside what is there. It leaves every file there alone that it did not make for this
database, unless it is an exact copy of one of Loom's own, or takes the name of a file in the moment in which
Loom removes that. After a crash a stray file of Loom's may stay ([known limits](../adr/0002-no-transaction-across-a-dispatch.md)). Each client logs once `Loom did not make the folder for timer claims`,
when it fires its first timer, also if the folder was put in the place of Loom's own, and once `the folder for timer claims has files that Loom did not make`
if it finds one, also in a folder of its own. Loom's files have `.loom-` in their names.

If Loom may not write or read there, or a file has the folder's name, the client starts and
does everything else, but **fires no timer**. Until that is put right it logs, at each poll
that is held up, `its claim cannot be locked` or `cannot see which ones others fire`.
If it may use the folder but not read the claim of another user's process, it logs `may not open a timer claim`,
and that timer has only its lease of 5 minutes. If it may not remove the file of a killed process, as in a folder with
the sticky bit, the timer fires all the same, the file stays, and it logs `cannot be removed`
([why](../adr/0002-no-transaction-across-a-dispatch.md)).

While the service runs, never copy `loom.db` by itself. Use SQLite's own backup, which
includes the log: `sqlite3 loom.db "VACUUM INTO 'backup.db'"`.

A service that holds resources also needs its
[audit export](held-resources.md#audit-export) with each backup, and a
[trust reset](held-resources.md#backup-restore-and-trust-reset) after a restore. The
lock file in `ResourceStateDir` is not part of a backup. Do not delete it either.

PostgreSQL is backed up with its own tools, and no client has to be closed for it.
