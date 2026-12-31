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
  AND meta->>'claimed_until' IS NOT NULL
```

A reaction that re-armed the same key has already changed `fire_at` and
`command` through `writeTimer`'s upsert. That row is the next firing, so the
delete leaves it alone. A key can also be armed again for the very microsecond at which the lease ends, with a
command that reads the same. The upsert takes the mark of the claim out of `meta`, so that row stays too. (Changed 2026-12-29:
up to v0.223.0 the delete did not look at the mark, and such a timer was lost.) The park and the delete for a failed fire commit
together.

A panic is a failure too, in a handler, in a reaction, or in what decodes a command or an event. (Changed 2026-12-29: up to v0.223.0
it ended the process, and the next one came to the same row and the same panic.) A command is parked with it, a schedule or a
`Client.Every` function has its next tick, and a reaction that panics has used one attempt of its `@retry`. The log has the stack, and in a service
with `@pii` fields only the log has the text of the panic. This holds for the work of
timers and for the commands of a batch, where it is a failed item. A reaction whose last attempt panicked is parked, and `Config.RedriveLadder` leaves it to an operator: in a redrive nothing catches the panic. A panic in the first attempts at a reaction, or in a projection, still ends the process.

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

**Changed 2026-12-26:** timers can fire side by side (`timer_runner.go`), if `Config.TimerConcurrency` is set above 1, so there is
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

**Changed 2026-12-28:** the claim itself keeps the order of an aggregate instance
(`timer_lane.go`). It takes a row only if nothing for that instance goes before it, by the
command that each row has at that moment. What a runner read before may be out of date: another
instance has given a row back, or a key was armed again, for another instance or namespace too. The
index `loom_timers_lane` answers this with one short look, however many rows are due.

- An entry of an index on PostgreSQL has room for about 2,700 bytes, and v0.223.0 stores any namespace beside a key that
  fits in the primary key. So there the new indexes have a hash for the instance and its namespace, and of a key its first 100 characters and a
  hash. The statement asks for the whole values too. `loom_timers_order` has the service too, and leaves out one whose name has 1,000 bytes or
  more: the pages of that one are read by `loom_timers_due`. Timers that are due at the same time, with keys that begin with the
  same 100 characters, fire in the order of that hash.
- On PostgreSQL a statement sees what was committed when it began, and so not a claim that is
  being made. So the claims for one instance take turns, by an advisory lock that lasts as long as the
  claim. The lock is taken by a statement of its own, before the claim, in the same transaction and
  the same round trip. That statement also deletes the row that has fired, if there is one. The
  claim of a row that has just moved to the instance waits for the one that is being made there,
  and then sees it. SQLite has one writer.
- The lease counts from when the row is locked, and no lock is waited for after that. If
  somebody holds the row that has fired, its delete waits before the claim begins.
- The statement reads from the command's JSON where it goes, as `CommandBase` stores it. That is
  certain only if the command embeds `CommandBase`, has `CommandTarget` from there and has no JSON
  methods of its own, as each generated one does. The Go type shows that (`targetInJSON`), and examples could not: a
  command may look elsewhere for one value and not for another. For any other command
  all timers of its aggregate, or its record, are one lane: they fire one at a time in due
  order, as all timers of a client did in v0.223.0. The console, the open work of a workflow, fixtures and
  replays ask such a command itself (`storedTarget`). An `upcast` of a command has to keep
  `aggregate_id` and `namespace`, since the lane is read before it runs. A claim in such a lane also passes over what is due
  earlier in other lanes: with 20,000 of those it took 4 ms on SQLite and 10 ms on PostgreSQL.
- A command type may have been written by hand when an older build stored a command of it, with a name such as `Namespace`
  in its JSON, or an ID without hyphens, in capitals, in braces or as a URN. Go reads each of those, and the statement finds
  something else or nothing. So a client asks once, before it reads any timer, whether a command is stored that does not have
  both names once and an ID as `CommandBase` writes it. The timers of its aggregate then share one lane too (`widenLanes`), and
  the console, the open work of a workflow, fixtures and replays ask each command of that type itself (`askedCommands`). That reads the service's
  timers once: with 100,000 of them it took 0.2 s on PostgreSQL and 0.3 s on SQLite.
- SQLite cannot parse each command that it stores: it gives up at 1,000 levels of lists and objects, where Go reads 10,000. So the claim, the
  index and whatever else reads a command there ask first whether SQLite can (`json_valid`). If it cannot, or if the command has no ID, nobody knows for
  which instance it is. Then all timers of its aggregate are one lane, or all retries if it is one, from when a client first
  reads such a row, and that client begins its reads again. Whatever `v0.223.0` can have stored as a command or as metadata, on either
  store, can be migrated, and fires or is parked as there ([each kind](../measurements/release-candidate/results/timer-shapes-v0.223.0.txt)). A row
  with an empty text as its command stayed due for ever on SQLite, and is parked now.
- When a client is closed, nothing more starts. What had begun and then ends well is recorded, however
  long the store takes for that, and does not run again: a command that has committed, an `Every`
  function, a reaction, a look. So is an event that a process has handled, by its checkpoint, and the client keeps the lead of the processes until that is written, for at most 30 seconds, so that no other
  client reacts to the event meanwhile ([ADR 0010](0010-a-newer-generation-takes-the-process-lease.md)). `Close` waits for it for as long as its own context allows. A process that
  ends before is a crash, after which it runs again. A commit under way has 5 seconds from the
  close. If it is given up then, the command runs again. That holds only for the end of the client: if whoever called `Dispatch` ends its
  context before the commit, nothing is committed. What ends with an error after the close may have
  been cut off by it, so it runs again. SQLite rolls a transaction back that is cut off
  before its commit, and that command runs again too.
  A look that answers with commands after the close is made again, since none of them may start any more. v0.223.0 makes each look
  again that has not returned, or is not recorded, when the close comes, also one without commands.

Known limits of when a timer fires, and of the order. v0.223.0 has each of them too, or keeps no such order at all
([what it does](../measurements/release-candidate/results/timer-limits-v0.223.0.txt)):

- On PostgreSQL a due row that another transaction holds locked, with any row lock (also `FOR SHARE` or `FOR KEY SHARE`), such as one that arms or cancels the same key and does not
  end, cannot fire until that transaction ends. Later commands to the same instance wait for it for 30 seconds, to keep the order, counted from when the runner
  first found the row locked. At the next poll after that it passes over that row, logs one warning with its key, and fires what is behind it. So a transaction that itself waits for one of
  those, such as one that cancels a due timer and whose next command waits until a later one has fired, goes on after that time. If the lock ends
  first, the order is kept. If it ends later without a commit, the row that was passed over fires after those behind it. v0.223.0 passes over such a row at once, and fires those behind it.
  The runner keeps the count in memory. It ends when the row is found unlocked, claimed, gone or armed anew, and another client, or this one after a restart, counts from the start.
  It counts 500 locked rows at most. What is behind one that it does not count waits until the lock ends (`timer_locked.go`).
- So a transaction whose own code waits for something that a timer or a process has to do first can still wait for ever, with every setting: if it cancels more
  than 500 due timers of one instance and waits for a later one, or if another timer cancels the same timer meanwhile, which then waits for the row in the only slot.
  v0.223.0 got through both. Code must commit first and then wait ([what to do](../cloud-run.md#waits-inside-a-transaction)).
- A row that is claimed is not passed over, since its command may be under way. If a transaction cancels that timer, or arms it again, and does not end, the
  client that fired it cannot delete the row, and that fire keeps its slot until the transaction ends. With one timer at a time nothing else fires in that client
  meanwhile, as in v0.223.0. Other clients fire later commands to the same instance once the lease of 5 minutes and then the 30 seconds are over. In v0.223.0 they do not wait.
- The row of a claimed timer is what tells other clients that its command is under way. If the key is armed again
  after the claim, the row is that of a new firing, and if it is cancelled (`CancelTimer`), the row is gone. The claimed command still
  runs. So another client can start the next command to that instance beside it, or even before it has begun. In one client they keep
  their order. v0.223.0 does the same: it runs the claimed command as well, and keeps no order between clients.
- A command commits first, and the row of its timer is deleted after that. If the store refuses the delete, the timer is due again and its command
  runs once more, also in a client that goes on. On SQLite that happens when other writers keep the database locked for more than 5 seconds. v0.223.0 does
  the same ([shown here](../measurements/release-candidate/results/timer-again-v0.223.0.txt)).
- v0.223.0 claims rows without looking at the order. While it runs beside this release on the same
  database, the order holds only among the clients of this one.
- Each client asks for itself, when its timers start, whether commands with another spelling are stored, as above, and keeps the
  lanes that follow from the answer for as long as it lives. So while such commands are stored, or were when some client
  started, two clients can see different lanes. The same goes for a command whose instance is not known, until each client has read it. Then the order holds within each client only: commands to one instance can
  fire beside each other in two clients, or the later one first. A client that started before a command with another spelling was stored, by v0.223.0 beside
  it, does not know of that one at all, and may misplace it on its own too. It ends when all clients have been started again
  once no such command is stored. v0.223.0 keeps no order between clients.
- If several clients fire from one lane, one of them can find each row that it claims already fired by another. It then reads for that lane
  again after the next poll. All of them fire, and the pages that are read for it have a bound (`timer_backlog.go`), but it grows
  with the claims that are lost. v0.223.0 claims up to 50 rows in one statement and does not read them before.
- If a client is stopped while a process of it has handled an event, and its checkpoint takes longer than 30 seconds or the connection that has
  the lead breaks, another client reacts to that event too. v0.223.0 gives the lead up as soon as it is stopped, so
  there it can happen at each stop, also of one that runs beside this release.
- SQLite stores a text with bytes that are not valid UTF-8, and a timer whose key has some fires as any other. But a command, and the event of
  a retry, are stored as JSON, which has U+FFFD in the place of each such byte. So a command to a namespace with one goes to the namespace
  with U+FFFD, and the retry of a process whose own name has one is parked as a dead letter, since no process has the name that was stored.
  v0.223.0 does the same ([shown here](../measurements/release-candidate/results/timer-names-v0.223.0.txt)). PostgreSQL refuses to store such a text, in either release.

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
- A claim is written as JSON, which cannot hold bytes that are not valid UTF-8. If a timer's key (`WithKey`), or the name
  of its service, its aggregate or its command type, has such bytes, Loom does not know the file of its claim again. The timer has only its lease: if it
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

A row is a retry by its `command_type`, never by its key alone: `WithKey` can give an ordinary timer the key
of a retry, `loom:retry:process:<name>/<service>:<global_seq>`. Such a timer settles no delivery. If a retry then
has to be armed under that key, the timer stays and the event is parked, as a dead letter that names the timer's command and the key. The same goes for a key that a retry has whose record is not of this event and process, as that of another event with the same source and number.
v0.223.0 armed nothing there and passed the event, and a process with `@retry` or effects did not even react to it.

Known limit: a command that is armed with the key of a retry that waits already replaces it, as any timer replaces the one
that had its key, and `CancelTimer` with that key cancels it. The reaction does not run again then. v0.223.0 does the same.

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
