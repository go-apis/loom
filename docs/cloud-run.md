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

Timers and process steps can keep more, and need a second one meanwhile. A command's
handler runs in its transaction, and may read through the client (`Client.Load`, where
`loom.Load` reads in the transaction). A `Client.Every` function may open a transaction on
the pool, then `Dispatch`. If as many do that at once as there are connections, each
waits for the others for ever. So commands that are due, schedules, `Client.Every` functions, `@retry`
reactions and the reactions of processes to the service's own events all **share the
pool**: each takes a share before its first connection, and waits its turn for one while it
holds none. The smallest pool for a number of them is

```
MaxConns = kept (1 to 3) + timers + process steps + 1
```

With that, every lease gets its connection even while all of them hang, and of those
that wait for a second connection one always gets it. `timers` is `TimerConcurrency`, and
`process steps` is `StepConcurrency` or the number of processes that react to the service's own events,
whichever is less, since a process reacts to one event at a time. One that is not set
counts as 1. Without such processes, only the timers count. **One timer and one process
step can also take turns**, and then count as 1 together:

| The client | Kept | 1 timer and 1 step in turn | 1 and 1 side by side | 4 timers, 3 steps |
| --- | --- | --- | --- | --- |
| has no local process, hook or resource runner | 1 | 3 (it has no steps) | no steps | no steps |
| can take the process lease, or the resource lease | 2 | 4 | 5 | 10 |
| can take both | 3 | 5 | 6 | 11 |

`Start` refuses a pool that is too small for what is set, and names the smallest one that
works. What is not set is made to fit, so with the default settings only a pool below the column "in turn"
is refused. By default there are half of `MaxConns` + 1 shares, as many as timers and process
steps could hold before timers fired side by side, or fewer if the pool has no
room for them. Timers can take half of `MaxConns` of them, at most 8, and process
steps half of `MaxConns`, but each leaves one for the other if there are two. For a client that
keeps two connections and has eight processes:

| `MaxConns` | Shares | Timers at most | Process steps at most | Left for other work |
| --- | --- | --- | --- | --- |
| 4 | 1 | 1 | 1 | 1 |
| 5 | 2 | 1 | 1 | 1 |
| 6 | 3 | 2 | 2 | 1 |
| 7 | 4 | 3 | 3 | 1 |
| 10 | 6 | 5 | 5 | 2 |
| 16 | 9 | 8 | 8 | 5 |

With one share, a slow timer delays the other timers and every reaction, and a slow
reaction delays every timer. **A `Client.Every` function or a timer's command that waits for a reaction then
waits for ever**, since the reaction cannot start before it ends: give it a deadline, or the pool one more connection. `Start` then logs a warning that names the `MaxConns` at which they run side by
side, and it also warns if only one timer can fire at a time. These are the least at which nothing hangs,
not recommended sizes.

**The count is of timers and process steps only.** A projection step needs one
connection and no second one, so it ends by itself. What else dispatches takes from
what is left, and is not bounded: your own requests, deliveries from the bus, the items of a batch
and the looks of a loop. If their handlers also read through the client, add one connection for
each that can run at the same time, or read with `loom.Load`, which needs no second one. The check knows of
one client. If several share a pool, add up what each needs. It cannot know what your
code does either: a timer that holds two connections and waits for a third needs more.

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
