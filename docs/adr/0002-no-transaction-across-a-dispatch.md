---
title: "ADR 0002 — No runner holds a claim transaction open across a dispatch"
status: accepted
date: 2026-09-25
summary: Timer, retry, batch and process runners claim work, commit, and only then dispatch; due timers are claimed by a 5-minute lease and deleted conditionally so a same-key re-arm survives; the outbox relay's transaction across bus.Publish is a documented exception.
---

# ADR 0002 — No runner holds a claim transaction open across a dispatch

## Context

On 2026-09-25, from 13:14 to 13:55Z, every event append in runsheet's
`runsheet` namespace hung (loom v0.50.0). Cloud Run cut the requests at 60s,
including the node's reports, setGoal and GitHub webhooks. One poller
transaction sat idle in transaction for 1,533s.

The cause was `fireDueTimers`. It opened a transaction, selected a batch of
due `loom_timers` rows `FOR UPDATE SKIP LOCKED`, and then fired each timer.
Firing a timer is a `Dispatch`, which runs its own unit of work on another
connection. The runner deleted each fired row, and the claiming transaction
kept holding the row locks until the whole batch had fired. runsheet's
integrator re-arms `loom.After(PollIntegration)` on every look, so the fired
command's reaction re-armed the same key. That produced this cycle:

- The re-arm's `INSERT … ON CONFLICT (service, key) DO UPDATE` waited on the
  poller's row lock. It did so while holding the namespace append lock
  (`pg_advisory_xact_lock(hashtext('loom_log_'||ns))`, taken in
  `appendEvents`).
- The poller waited on the dispatch. For a process re-arm, the poller's next
  fire waited on the append lock.

One edge of that cycle is a Go call waiting for another Go call, not a lock
wait. Postgres's deadlock detector cannot see it, so nothing broke the cycle
until a transaction was killed. `retry.go`'s `fireRetry` had the same shape:
durable `@retry` rows were claimed in the same batch, and `c.react`, which
dispatches, ran inside the claim transaction.

## Decision

**No runner holds a transaction that claimed work open while it dispatches a
command.** A runner claims its work, commits the claim, and only then
dispatches. Whatever it records afterwards (a delete, a re-arm, a park) goes
in a new short transaction. Any lock a dispatch might need is then held by
nobody who is waiting on that dispatch.

### Timers: claim by lease, delete conditionally

`fireDueTimers` claims a batch with one autocommitted statement:

```sql
UPDATE loom_timers t SET fire_at = now() + interval '5 minutes'
FROM (SELECT service, key, fire_at FROM loom_timers
      WHERE service = $1 AND fire_at <= now()
      ORDER BY fire_at LIMIT $2 FOR UPDATE SKIP LOCKED) due
WHERE t.service = due.service AND t.key = due.key
RETURNING t.key, t.command_type, t.command, t.meta, t.fire_at, due.fire_at
```

SKIP LOCKED keeps concurrent pollers apart only while this statement runs.
After it commits, the pushed-out `fire_at` (the lease) keeps them apart and no
lock is held. The runner then fires each timer. When a fire fails its
in-process attempts, the timer is parked to dead letters (runner `timer`), as
before. In both cases the row is then deleted conditionally:

```sql
DELETE FROM loom_timers
WHERE service = $1 AND key = $2 AND fire_at = <leased fire_at> AND command = <claimed command>
```

A reaction that re-armed the same key has already changed `fire_at` and
`command` through `writeTimer`'s upsert. That row is the next firing, so the
delete leaves it alone. The park and the delete for a failed fire commit
together.

We chose the lease over the goal statement's `DELETE … RETURNING` claim,
which would delete the rows and commit before firing. With that claim, a
process that died after the commit and before the fire would lose those
timers. The lease keeps at-least-once delivery: a claimed row that is never
deleted comes due again when its lease expires. The costs are:

- A crash delays the re-fire by up to the lease (5 minutes).
- A fire that runs longer than the lease can be fired a second time by
  another poller. That is the same duplicate a crash could always cause,
  which is why the fired commands already have to converge.

When the runner stops mid-batch, it releases its unfired claims back to their
original `fire_at`, conditional on the lease, so a deploy does not hold them
for the full lease. A leased row shows on `GET /timers` with its lease expiry
as `fire_at`.

**Changed 2026-12-26:** timers now fire side by side (`timer_runner.go`), so there is
no batch. A row is read without a lock, and claimed by the same kind of statement, for
one key and only if `fire_at` is still what was read, once a slot is free for it. What
waits for a slot is not leased. The claim also writes the lease into the row's `meta`
(`claimed_until`), so that another instance can tell a claimed row from one that is due
in a few minutes, and leaves later commands to the same aggregate instance alone until
it has fired. The rest of this decision stands.

**Changed 2026-12-27, for PostgreSQL:** when a command has run and no other instance's timer
waits for the slot, one statement deletes its row, on the same condition as above, and
claims the next row of the same aggregate instance. It is autocommitted too, so no transaction is
open during a fire. If it fails, both rows are due again, and the first goes first.

**Changed 2026-12-26, for SQLite:** the lease is only the fallback there. All clients
of a SQLite file are on one host, so the kernel can say whether the holder of a claim
still exists. Each fire holds an exclusive `flock` on a file of its own in
`<database>-timers`, from before the claim until its outcome is recorded, and the
claim writes that file's name into the row's `meta` (`claimed_by`). The file says
which row it is for and when that was due. Every pass over the due rows first tries
to lock the files it finds (`timer_hold.go`):

- It succeeds: nobody fires the timer. The row gets its due time back, if it still
  has that claim, and the file is removed.
- It fails: somebody does. The row and its lane are left alone, also after the lease.
- The process may read the file but not write it, as when another user made it: reading is
  enough for the lock, so all is as above.
- The process has no right to open the file at all: that says nothing, so the lease decides,
  and it is logged once for each claim.
- It cannot be tried for any other reason, such as for want of file descriptors: that counts as
  a failure, and is logged. If the directory cannot be read, no timer is fired.
- The row names a file that is missing, or none, or something else is in the place of the
  file: that proves nothing, and the lease decides. So it is for the claims of older releases, and after a power failure that
  lost the file.

The folder may hold files that Loom did not make, from before it or put there later, and a
link may have two databases use one folder. Loom locks, moves and removes a file there only
if it is known to be one that it made for this database (`timer_files.go`), but for the known limits below. The first claim on a database writes a random secret
into its table `loom_timer_files`. A file is Loom's if it is a regular file, not a link, and

- its name ends in a code of the name and the secret, and
- its content is a claim that says this name, and ends in a code of the content and the secret.

So when in doubt a file stays. A link or a folder under a claim's name stays too, and so does a
claim whose content is damaged, as after a power failure. Each counts as
missing: the lease decides. No more than 1 MiB of a file is read, so a claim whose key is longer than
about that has only the lease as well, and its file stays after a kill. So it is for a claim with text that is
not valid UTF-8 (a known limit, below).

- A file is made under its claim's name, only if there is nothing of that name, and locked before it is written. The row
  is claimed after that. So no row waits for an empty file, and it always stays: nothing in it says whose it is.
- No system removes a file on the condition that it is still the one that was looked at. So a file
  is first renamed to a new name, `.loom-old-`, which nobody else knows, and looked at
  again there. If there is a file of the new name already, both stay, and the next pass takes another name. If somebody had put another file in its place, that one goes back, but never over a third one.
  What takes the new name in the moment between that second look and the removal would be removed
  (a known limit, below). All of that is done while Loom has the file open, since the system may give the
  number of a closed one to somebody else's. Windows removes no open file, so there it is done again after
  that; NTFS gives no number twice.
- We did not record each claim's file in a table. That would be proof as good, but takes two more
  commits for each timer, and commits are what a fire on SQLite costs.
- A copy of a database has its secret as well, and maybe the claimed row. So the file says the path
  of its database, and only a client that has the database under that path removes it. A client
  that has it under another one gives its own row the due time back, and leaves the file. So if a
  database is moved after a process was killed, with its folder, the timer still fires at once, but the file of the claim stays.
- A claim on another database that shares the folder holds up nothing here, whoever fires it and also
  in the same process. If its name does not have this database's code, or its file says a path where another file
  is, it is on another one. If there is nothing to be seen at that path, it may be this database under the path that it has in
  another container, so then it counts. Where a copy of a database has the claimed row as well, the lease decides there.

A folder that Loom did not make is used all the same, with the claims beside what is in it. Each
client logs that once when it makes its first claim, and once if it finds a file of others there.
In a folder that it makes, Loom leaves a small file that says so, with `.loom-folder-` in its name and the same
codes as a claim, and never removes it. A folder without that file, such as one that was put in the place of
Loom's, is not Loom's, also if something else in it has the name. We did not move to a second folder:
every client on the file has to look in the same one.

**Known limits.**

- Loom may lock and delete an exact copy of one of its own files: one with the same bytes, in this
  folder, and under the name that the claim had, or under that of a `.loom-old-` file of Loom's.
  The names have a random UUID and a code that nobody can guess without the secret, so this does not
  come about by chance.
- A file that another program puts under the new `.loom-old-` name of a file, in the moment between
  Loom's last look at it and its removal, is removed. No system checks and removes in one step. The name is
  random and new for each removal.
- Linux and macOS can rename a file so that it replaces nothing. On other systems, Windows among them, and on file systems that
  cannot do that, Loom looks whether the new `.loom-old-` name is free and then renames. A file that another
  program puts there in the moment between is replaced.
- If a process may not even read the claim files of another, as when two users share a database and the
  file mode of one keeps the other out, it has only the lease to go by: a timer that fires for more than 5 minutes may
  be fired a second time, and one whose process died waits for up to 5 minutes. The log says so.
- A claim is written as JSON, which cannot hold bytes that are not valid UTF-8. If a timer's key (`WithKey`) or the name
  of its service has such bytes, Loom does not know the file of its claim again. The timer has only its lease: if it
  fires for more than 5 minutes it may be fired a second time, and if its process was killed it waits for up to 5 minutes. After a
  kill the file stays for good. If the path of the database has such bytes, that holds for every timer on it, and Loom does not know its own
  folder either. The log then says that Loom did not make the file, or the folder. A key of more than about 1 MiB has the same effect as
  one with such bytes. A fire that ends as it should removes its file in all these cases.
- Where only the owner of a file may remove it, as in a folder with the sticky bit, the client of another user
  gives the timer of a killed process back at once, but cannot remove the file. It stays until a client of the
  user who made it, or of one who may remove it, next looks, and for good if none does. It holds up no timer. Each client that
  cannot remove it logs that once.
- A folder with an exact copy of the file that marks Loom's, under its name, passes for Loom's, and there is no warning.
- A crash or a move at a bad moment can leave a stray file behind, which no pass removes. It holds up no timer,
  and may be deleted by hand while the service is stopped:
  - an empty file, or one written in part, if a process was killed while it made
    the file or removed one that it could not write;
  - what is in the folder if a process was killed while it made the folder, before the secret was
    committed. The folder then counts as one that Loom did not make, with the warning;
  - the file of a claim, if the database was moved with its folder after a process was killed;
  - the file of a claim with text that is not valid UTF-8, or with a key of more than about 1 MiB, if its process was killed;
  - a file of somebody else's under a `.loom-old-` name, if it was put in the place of a claim just as that
    ended, and the process was killed before it had moved it back, or could not. If it could not, the log says so.

A client that cannot create and lock its file does not claim the row, and tries again
at the next poll. Firing without the lock would leave another process nothing but the
lease, which may end while the timer still fires. Every platform that SQLite's driver
runs on has such a lock: `flock`, and `LockFileEx` on Windows.

We did not record a process ID, since IDs are reused and containers that share a
volume each have their own, nor one lock for each client or for the store, since a
second client that lives would then hide that the first has died. The lock is per
fire, so a client that is canceled, or whose `Close` timed out, keeps a timer for
just as long as it fires it. PostgreSQL keeps the lease alone.

### Durable retry rows

`@retry` rows (`command_type = 'loom:retry'`) are claimed by the same lease.
`fireRetry` runs `c.react` with no transaction open. It then records the
outcome in one short transaction, and every write in it is conditional on the
leased `fire_at` and `command`:

- On success: mark a foreign event processed and delete the row.
- On failure: re-arm the row (update `command` and `fire_at` with the next
  backoff).
- On the `max`-th failure, or a row that cannot be fired at all: park the
  event and delete the row.

### Audit of the other runners

- **Batches** (`batch.go` `batchStep`): the step already claims items in a
  transaction, commits, and then dispatches each one. An item's outcome is
  a short transaction of its own after the dispatch (`markBatchItem`). It also
  counts the item, and completes the batch with its last one. No change.
- **Process runners** (`runner_process.go` `processStep` and `subscribeForeign`): no
  transaction surrounds a reaction. The checkpoint read, the dedup check,
  `markProcessed` and `writeCheckpoint` are single statements that run before
  or after `react`. No change.
- **Outbox relay** (`relay.go` `drainBatch`): **the exception.** The relay
  holds its transaction (the per-service `loom_relay_` advisory lock, plus
  `FOR UPDATE SKIP LOCKED` on the service's outbox rows) across
  `bus.Publish`. Publishing is not a command dispatch and takes no append
  lock. Holding the rows until `published_at` is written keeps the outbox
  ordered and exactly-claimed.

  With the in-process `MemoryBus`, `Publish` calls subscribers inline, so in
  that case a consuming service's reaction does dispatch inside the relay's
  transaction. It still cannot close the cycle. The consumer is another
  service (`subscribeForeign` takes only foreign events), so its dispatch
  takes its own service's append lock and writes its own outbox and timer
  rows. None of that is something the relay holds. Network buses return from
  `Publish` on the broker's ack. This case is documented, not changed. If the
  relay ever comes to dispatch commands, or the bus comes to share a service's
  locks, this exception has to be revisited.

## Consequences

- Timers keep at-least-once delivery. A crash between the claim and the
  delete delays the re-fire by up to 5 minutes instead of re-firing on the
  next poll. (On PostgreSQL. On SQLite it re-fires on the next poll again.)
- A same-key re-arm by the fired command's reactions, whether from a policy
  inside the fire's transaction or a process after it, completes and
  survives. `internal/e2e/timer_rearm_test.go` pins this. On the old claim,
  the policy case hangs until the test's 5s deadline, and the lock probes in
  that file and in `retry_test.go` fail with `55P03`.
- New runners follow the same rule: claim, commit, then dispatch. A lock taken
  to claim work is never held across a call that can wait on another
  connection.
