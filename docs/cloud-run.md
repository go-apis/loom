# Running Loom background work on Cloud Run

Loom's local processes, projections, timers, loops, outbox relay and
watchdog are **background workers**, even when they live inside an HTTP
API binary. `Start` does not turn them into Cloud Run requests.

## Choose a deployment model explicitly

For the current co-located API/worker model, use **instance-based CPU
allocation and at least one live instance**. For example, include these
settings in the deployment of the service that calls `Client.Start`:

```sh
gcloud run deploy "$SERVICE" \
  --no-cpu-throttling \
  --min-instances=1 \
  --update-env-vars "LOOM_GENERATION=$(date +%s)"
```

Apply the settings to every revision that can run workers, including
traffic-tagged revisions. Verify the effective Cloud Run configuration;
a minimum instance alone does not make request-based CPU continuously
available. Budget for rolling revisions and autoscaling, not just the
minimum instance count.

With request-based CPU, an instance can hold the Postgres process lease
while its goroutines are throttled between requests. Followers of the
same generation do not preempt that lease. Lower poll intervals, more
watch goroutines, HTTP health checks, and SSE heartbeats are not a
replacement for continuously available worker CPU.

With scale-to-zero, no in-process timer, outbox relay or local process
can wake the service from zero. `pubsub.Config.PushEndpoint` makes
**foreign Pub/Sub deliveries** arrive as HTTP traffic, but does not wake
a local timer or publish an outbox row that has not reached Pub/Sub yet.
For true scale-to-zero, those paths need an external durable scheduler /
request-driven drain protocol. That protocol is not supplied by `Start`.

A dedicated always-on worker deployment is a useful direction when APIs
need request-based billing. Avoid also starting all workers in the
request-throttled API fleet. Loom currently has no independent
listener-only/worker-role `Start` option: splitting the roles requires
application wiring and attention to startup release-floor checks and
watch delivery. Do not assume it is a transparent configuration switch.

## Startup and lifetime

- Call `Start` once per client, with an **application-lifetime context**.
  Do not use a request context or a short startup-check deadline as its
  worker lifetime. A second successful start returns `loom.ErrStarted`;
  after cancellation create a new client rather than restarting it.
- Initialization errors return before local workers launch. A failed
  start can be retried; any partially registered bus subscriptions from
  that attempt are cancelled.
- `Start` returning means initialization succeeded and workers were
  launched, not that LISTEN is connected, a leader has been elected or
  every projection is caught up. `Leading()` reports the process lease,
  not readiness for every kind of work. A healthy follower is not a
  failed instance just because it does not lead.
- On SIGTERM, stop accepting requests, then call `Client.Close(ctx)` and only
  after it shut down the bus and close the pool
  ([the order, with an example](notes/shutdown.md#order-for-a-server)). `Close`
  cancels the client's work, waits for all of it, and names what still runs if
  its context ends first. Pub/Sub rejects new deliveries once the client's
  work is canceled, and gives active push/pull handlers
  five seconds after that to finish and record dedup. `Close` waits for those too.
  Then use `pubsub.Bus.Shutdown(ctx)` to stop pulling/accepting and await that drain
  (including active push handlers); a shorter shutdown-context deadline
  aborts remaining deliveries. The bus's own `Close` is an immediate abort, not the graceful
  path and waits for handlers to return, so an uncooperative handler can
  block it; `Shutdown(ctx)` still returns at its deadline. Request/transport failures still abort deliveries. Give every
  external API call its own deadline and pass its context through: no
  shutdown can end a call that ignores it. `pgxpool.Close` itself has no timeout
  and waits for borrowed connections.
  Keep shutdown within Cloud Run's termination window.

When generations are enabled, background work requires a successful
instance beat no older than 30s (or four beat intervals, if longer). The
beat interval is Start's poll clamped to 100ms–5s, but its database timeout
is independently 5s, including pool acquisition. Freshness is measured from
the query's start, not a delayed response's completion. A failed first beat
does not enable work; an
expired beat pauses new work until a refresh succeeds. This is intentional
fail-closed behavior under database/pool pressure or after a CPU pause,
not a substitute for instance-based CPU. The same minimum window applies
when deciding whether peer instances are alive: an older revision may wait
at least 30s after a newer instance crashes without its goodbye delete before
resuming work (peer-row cleanup uses ten liveness windows). Status exposes `here_generation_stale`
and `here_last_beat`; stale episodes are logged once at ERROR. Work already
in flight is not fenced by this check, but local processes recheck before
starting another event in a batch.

Set `LOOM_GENERATION` consistently for every instance of one worker
revision, and increase it for every deployment, including rollbacks.
Keep `LOOM_RELEASE` tied to the build, not the deployment. Explicit
generations avoid startup dependence on the Cloud Run Admin API and its
`run.revisions.get` permission.

## Postgres connections

Use a direct connection or **session pooling** for LISTEN and process
leases. Transaction-pooling proxies cannot preserve these session-scoped
semantics.

Each started client reserves:

- one pooled connection for LISTEN;
- one more while holding the local-process/watchdog lease;
- one more while leading the work on
  [held resources](notes/held-resources.md#connections), only with
  `Config.ResourceRunner` and remote drivers;
- one for each timer that fires and each process that reacts, and working connections
  for projection steps, instance beats, the relay, HTTP requests and notifications.

So a client keeps up to three connections for as long as it runs or leads.

**Do not wait, inside an open transaction, for something that a timer or a process has to do first.** This holds for a handler, a
reaction, a `Client.Every` function and any other code, and for every setting, also for one timer at a time. The store cannot see such
a wait, and it can last for ever. `v0.223.0` got through some that this release does not, so look for such code before you upgrade.
Commit first, then wait ([two examples, and what to do](#waits-inside-a-transaction)).

**One timer fires at a time**, for every client, on every pool and on both stores, as in `v0.223.0`, unless
`Config.TimerConcurrency` is set above 1. Timers are commands that are due, schedules, `Client.Every` functions
and `@retry` reactions together. A slow one delays all the rest, and `Start` logs a line that says so and how to change it.

**Side by side is what a service asks for by setting `TimerConcurrency`, and it takes something on with it**: functions and
reactions that run at once must guard what they share, and more of them can meet in a [wait inside a transaction](#waits-inside-a-transaction).

Timers and process steps can keep more connections, and need a second one meanwhile. A command's
handler runs in its transaction, and may read through the client (`Client.Load`, where
`loom.Load` reads in the transaction). A `Client.Every` function may open a transaction on
the pool, then `Dispatch`. If as many do that at once as there are connections, each
waits for the others for ever. So their number goes by these rules:

- **As many processes react at once as in `v0.223.0`**: `StepConcurrency`, or half of `MaxConns` and at least 2 if it is not
  set, and no more than there are processes of the service's own events.
- **Beside them one timer fires**. A timer and a reaction never wait for each other's place, so
  either may wait for what the other does. The writing of the schedules to the timer table, at the start and once a minute, counts as a timer and takes
  turns with them.
- **More fire at once only if `TimerConcurrency` is above 1 and the pool has room for all of it.** Each timer and each process step then counts as two connections: a function
  or a reaction can hold two at once, a transaction of its own and that of a command that it dispatches. The one more is for whoever
  the others wait for, so one of them can always go on. That is from this size on:

```
MaxConns = kept (1 to 3) + 2 x (process steps + timers) + 1
```

This is what each client needs. The last two columns count only if `TimerConcurrency` is set to 2 and to 8:

| The client | Kept | Least that `Start` accepts | No [limit](#limits-of-a-small-pool) from | Room for 2 timers from | Room for 8 timers from |
| --- | --- | --- | --- | --- | --- |
| has no local process, hook or resource runner | 1 | 3 | 3 | 6 | 18 |
| has hooks (`RedriveLadder`, `OnDeadLetter`, `OnRunnerLag`, `OnEffectInDoubt`), and no local process | 2 | 4 | 4 | 7 | 19 |
| has one local process | 2 | 4 | 5 | 9 | 21 |
| has two local processes | 2 | 4 | 6 | 11 | 23 |
| has three local processes | 2 | 4 | 7 | 13 | 25 |
| has eight local processes | 2 | 4 | 7 | 23 | 35 |
| has 20 local processes | 2 | 4 | 7 | 47 | 59 |

With many processes a lower `StepConcurrency` leaves room for two timers on a smaller pool: with 2 from 11 on.

A client without a local process or hook counts as one with hooks if an earlier build left an unfinished delivery of one of the service's own events, as when the process was
taken out of the build: it then takes the process lease to see to it. `Start` looks for that in the store, so the least can be 4 on one start and 3 on another.

A client that can also take the lease for held resources keeps one more, so the least that `Start` accepts is one higher.

**To set a size without counting: 5 is always enough for `Start`, or 5 + `StepConcurrency` if that is set.** That is three kept connections, one for a timer, and one to work with
or for a reaction, and one for each further reaction.

A `TimerConcurrency` that does not fit is lowered to what does, and never takes a place from the processes: a reaction may wait for a timer that waits for
another reaction. `Start` then logs one warning with the number that was asked for, the one that fires, and the `MaxConns` that has room
(`enough_for_asked`). With `MaxConns: 8`, `TimerConcurrency: 2` and eight processes, four processes react and one timer fires at a time, and 23 would do for two.

`Start` refuses a pool that is below the least in the table, or too small for a `StepConcurrency` above 1 in a client with two or more processes, and names the smallest one that
works. With one process it is the least in the table, whatever `StepConcurrency` says. With two or more it is kept + process steps + 1 for the timer + 1, as each counts as one connection beside a single timer. These are the least at which nothing hangs,
not recommended sizes.

### Waits inside a transaction

A transaction that is open holds something: the rows that it has changed, and a connection. If its code waits for a timer or a process
that needs one of these first, neither goes on. PostgreSQL ends a deadlock only between transactions that wait for each other's locks. This
one waits in its own code, so nothing ends it. A larger pool or a higher `TimerConcurrency` does not rule it out.

Two examples on PostgreSQL, with one timer at a time:

- **Another timer cancels the same timer.** A transaction cancels timer A, which is due, and so holds its row. Then it waits until timer B has fired, a
  later one of the same instance. B waits for A for 30 seconds, to keep the order of the instance. Meanwhile timer C of another instance, due after B, starts, and
  its command cancels A too. It waits for the row and has the only slot, so B never fires.
- **More than 500 cancelled timers.** A transaction cancels more than 500 due timers of one instance, and waits for a later one of that instance. Loom counts
  the 30 seconds for 500 such rows at most, so the later one waits for the end of the transaction, which never comes.

**`v0.223.0` got through both.** It kept no order for an instance, so it passed over the locked rows and fired the later timer at once. Other such waits last for ever there
too, such as a function that waits in its transaction until `Client.RunnersBehind` has nothing left, while what is behind waits for a row of that
transaction. On SQLite, which has one writer, nothing else can write until the transaction ends, in either release.

**Before you upgrade, look for code that waits between the begin and the commit of a transaction**: a poll, a sleep, a channel, or `Client.RunnersBehind`. A command's
handler and a policy always run in one. The commands of one `Dispatch` share one, and so do those that a reaction returns, so none of them may wait for what an earlier
one holds up.

**What to do in place of it: commit first, then wait.**

- End the transaction that cancels, arms or writes. Wait after that, with a deadline.
- Or do not wait: have the timer's command, or the process, record an event, and do the rest in a reaction to it.

### Limits of a small pool

**On a pool of 4, 5 or 6 handlers can still take every connection and wait for each other for ever**, with the default settings, as in `v0.223.0`. There is no room there for all that
reacts, one timer, and one connection to work with. It takes handlers that read through the client in their transaction, or a reaction that cancels a timer
just as that has fired and then reads. `Start` logs a warning that names the `MaxConns` that ends this: for a client with the process lease 7 with
three processes or more, 6 with two and 5 with one. With the lease for held resources as well it is one or two more. `StepConcurrency: 1` is enough on a pool of 5, but then a reaction must not wait for another one.
Reading with `loom.Load` in handlers needs no second connection.

**Where one timer fires at a time, it and each reaction count as one connection, and can need more.** Say a `Client.Every` function has a transaction open on the
pool and dispatches a command that arms or cancels a timer. Meanwhile a reaction has just cancelled the same timer, and a later command of
that reaction reads through the client. The function then waits for the reaction's lock, and the reaction for a connection. If the pool has none left, both wait for
ever. This is rare, and it is so in `v0.223.0` too. It cannot happen where two timers fire at once and nothing reacts outside the count. Elsewhere give the function a deadline, let it dispatch after its transaction has ended, or read with
`loom.Load` in handlers.

### What reacts outside the count

**The count is of timers and process steps only.** A projection step needs one
connection and no second one, so it ends by itself. These react or dispatch as well, take from what is left, and wait for nobody's place:

- **deliveries from the bus**, to processes that react to events of another service. The bus says how many come at once, so no pool is large enough for all;
- **redrives of `Config.RedriveLadder`**, one at a time;
- **the looks of loops**, one at a time.

With one timer at a time they have the connections that they had in `v0.223.0`. If you set `TimerConcurrency` above 1, as many
timers fire as the formula has room for, and these come on top: **add 2 to `MaxConns` for each that can run at the same
time**, one for each delivery at once and one each for the ladder and for loops, or all can
wait for each other for ever. `Start` logs a line that names them and the number (`add_for_each`).

Your own requests, the items of a batch (one at a time) and redrives by hand are not in the count either, and `Start` does not name them, since nothing tells it that they will come. Where more than one timer fires
they have fewer connections left than in `v0.223.0`. If their handlers also read through the client, add one connection for
each that can run at the same time, give them a deadline, read with `loom.Load`, which needs no second one, or leave `TimerConcurrency` unset. The check knows of
one client. If several share a pool, add up what each needs. It cannot know what your
code does either: a timer or a reaction that holds more than two connections while it waits needs more.

`StepConcurrency` limits projection and process steps only. It is not a
reservation for HTTP traffic and does not limit all background loops.
The default pool size of `max(NumCPU, 4)` is often too small, above all for a
client that keeps three of them, or for multiple clients sharing one pool. Conversely, allocating a large
pool on every autoscaled API instance can exhaust Postgres. Budget both
per-pool headroom and approximately `instance count × MaxConns` across
all active revisions, plus other database users. Measure pool acquire
waits rather than choosing a pool size from CPU count alone.

## Watch and streaming behavior

`Watch()` is a **coalesced hint**, not an event queue. Register the watch,
then load the current data; after a wake reload/diff. Always unregister.
Consumers must tolerate duplicate hints and need a bounded polling
fallback if progress cannot depend on a notification. A client that
never calls `Start` has no cross-instance LISTEN session.

`WatchChanges(ctx, loom.ChangeFilter{...})` wakes only for what the caller
asks for: event types, aggregate types, aggregate IDs and namespaces.

```go
changes, err := cli.WatchChanges(ctx, loom.ChangeFilter{
    Types:      []string{"OrderPlaced"},
    Namespaces: []string{"tenant-1"},
})
if err != nil {
    return err
}
for change := range changes { // until ctx ends or the client closes
    refresh(change.AggregateID, change.Version)
}
```

Each matching event that commits after the call arrives once, in log order,
with its sequence, version, time and metadata, and without its payload. It
is read back from the log, so nothing is sent before its commit, and a slow
receiver loses nothing. Every watch reads the log at each wake and every 2s;
the poll finds other instances' writes when a notify is lost, before `Start`,
and on SQLite. To resume in a new process, page `QueryLog` from the last
`GlobalSeq`.

LISTEN now probes idle sessions after 30s with a 5s probe deadline. On
reconnection it clears cached data keys/key aliases and decrypted log
tails, wakes watchers/readers, and nudges generation checking. The probe
bounds apply while the process is scheduled: they are not wall-clock
availability guarantees for a throttled instance. There is still a 2s
retry delay after a failed listen attempt, plus connection acquisition.

The built-in REST and GraphQL streams poll every 2s if no hint arrives,
and send a heartbeat every 15s. Disconnected write/flush failures end the
stream and release its watch. Clients must reconnect after Cloud Run's
request timeout. The event-log SSE endpoint resumes with `Last-Event-ID`;
document/list subscriptions reload their current result instead.

MemoryBus is deliberately non-durable: publishing with no active subscribers
succeeds without retaining the message for future subscribers. Do not use it
as a durable integration-event queue across service deployments.

A 2s fallback per subscription can be expensive: 500 idle subscriptions
can cause roughly 250 reloads/second before any events. Prefer narrow
queries and measure query rates. Faster channel delivery does not remove
this database fan-out.

## Production checks

Monitor at least:

- subscribed-event runner lag and last successful checkpoint;
- outbox depth and oldest row age;
- timer lateness, due-loop age and expired leases;
- dead letters, durable retries and effects in doubt;
- leadership/generation changes and instance-beat failures;
- LISTEN reconnects and pool acquire timeouts;
- external API duration/error rates and active stream count.

Do not alert on sequence distance alone: sequences are shared across
services, and runners ignore types they do not subscribe to. Exercise
rolling deploys, same-generation leader termination, database restart,
idle periods with no HTTP traffic, and SIGTERM under load in staging.

See [the runtime review and measurements](measurements/background-runtime-review.md)
for fixed issues, remaining limits, and test/benchmark commands.
