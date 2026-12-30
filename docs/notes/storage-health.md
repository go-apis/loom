# Storage health

Open the console’s **Health** tab, call `client.Health(ctx)`, or read
`GET /health` on the running service. Each reports actions for runner lag,
checkpoint failures, failed effects, storage warnings and cold replay.
HTTP 200 means the report was returned. Its `state` (`warning`, `unknown` or
`ready`) and `actions` are advice. A known warning takes priority over unknown
checks. The actions include both. A check that is off adds no action and leaves
`state` alone.

## Readiness

`ready` tells whether this instance can serve, apart from the advice. For a
probe, call `client.Readiness(ctx)` or read `GET /readiness`, which answers 200
or, when the instance is not ready, 503. Neither scans storage. Give the call
a deadline, since a store that does not answer holds it up.

| Case | `ready` | `state` | `stalled` |
| --- | --- | --- | --- |
| Healthy, storage scan off | true | `ready` | empty |
| A runner is behind | true | `warning` | empty |
| A runner is stalled | true | `warning` | its name |
| The storage scan failed | true | `unknown` | as read |
| The store is unreachable or not migrated | false | `unknown` | null |

- `checks` lists `runners`, `effects` and `storage`, each `ok`, `failed`,
  `pending` or `off`. A failed check has its `error`. In Go, `Err` is the error
  itself, for `errors.Is` and `errors.As`. Only a failed `required` check makes
  the instance unready: `runners` and `effects`, which read Loom's own tables.
- A stalled runner halted on an event that it cannot handle, and stays there
  until its cause is fixed or the event is skipped. Its row in the full report
  has `stalled_since`, `failing_seq` and `last_error`. A runner that is only
  behind has `behind_since`. A stall is recorded in the store, so it is the same
  for every instance: were it to make them unready, one bad event would take
  the whole service out. An application that cannot serve with a stalled
  read model can add `len(r.Stalled) == 0` to its own probe.
- The checks only read. They do not show that the store accepts writes.
- Error texts can name database hosts, users and files. Keep these endpoints
  behind the application's operator access controls. An open probe can call
  `client.Readiness` and answer with `Ready` alone.

## Failed effects

`failed_effects` tells whether the journal holds a failed effect. It clears
when a retry or a redrive makes the call, or succeeds without it. In the second
case the row becomes `superseded` and keeps its error, attempts and times: read
it with `client.Effects(ctx, "superseded", 0)` or `GET /effects?status=superseded`.
Only effects of the same process and event are superseded. One in doubt is not:
it needs an answer.

## Enable historical measurements

Set limits in bytes on the service’s existing client configuration before
calling `loom.New`. An omitted or zero limit disables warnings for that scope.

```go
cfg.StorageHealth = loom.StorageHealthConfig{
    Interval:            30 * time.Minute,
    ServiceWarningBytes: 4 << 30,
    AggregateWarningBytes: map[string]int64{
        "Order": 1 << 30,
    },
}
```

By default no storage scan runs. With an interval of at least one minute,
a health request takes the first sample, and subsequent requests sample
when due. An enabled scan groups all event rows for this service across
all namespaces and joins SQL archive records. Its cost grows with the log.
The database query has a 30-second timeout. Concurrent readers share one
scan per interval. There is no background polling, migration or persistent
history. Each client keeps the last 24 successful observations, so direct
successive requests to the same instance for a continuous history.

```sh
loom health --url http://localhost:8080/health
loom health --url http://localhost:8080/health --json
```

The CLI reads the instance’s report without opening a database. Text output
includes failed checks with their errors, actions, measured bytes, growth and days to warning. JSON includes
timestamped history, per-scope limit states (off, unknown, below, approaching or reached), cold event counts and runner details.
An advisory warning or unknown state is a successful CLI read.

## Interpret a measurement

- **Estimated logical bytes** sum the encoded hot or restored event JSON and
  the lengths of local packed archives or SQL references for cold events.
  Service totals include historical aggregate types absent from the current
  registry. Aggregate estimates cover registered aggregates only. Database
  formatting of JSON can differ between SQLite and PostgreSQL. The estimate
  excludes indexes, row overhead, snapshots, other tables, free space, remote
  objects and caches. Measure disk capacity separately.
- **Bytes/day** uses the difference between the oldest and newest retained
  observations divided by elapsed days. One observation yields JSON null.
  If usage moves from 2 GiB to 3 GiB in two days, the estimated rate is
  0.5 GiB/day. A 4 GiB warning lies two days away at that rate. Reaching
  the limit (including equality) or projecting a crossing within one day
  produces a warning. Flat or declining usage below the limit gives no
  crossing estimate. Compaction, offload and workload changes can invalidate
  linear forecasts.
- Disabled, pending and failed scans yield null current measurements. Failed
  attempts are rate-limited and never become samples. Previously successful
  measurements remain timestamped in history. An empty measured scope has
  zero bytes. Missing or unrecognized archive records trigger an inspection
  action. Only bytes actually present in SQL contribute to the total.
- Cold event counts recognize SQL reference version and size. A missing
  archive store warns that cold replay requires one on each reader. Even a
  configured store has unknown availability until separately verified. This
  endpoint reads no objects or keys and does not check integrity or access.
- Runner lag measures global sequence positions since a persisted checkpoint.
  This can include unrelated events. Bus-only consumers have null lag.
  Runner and effect checks read current SQL state separately from the
  interval-based storage sample. A failed check yields null for its signal.
