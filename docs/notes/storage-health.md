# Storage health

Open the console’s **Health** tab, call `client.Health(ctx)`, or read
`GET /health` on the running service. Each reports actions for runner lag,
checkpoint failures, failed effects, storage warnings and cold replay.
The report is advisory. HTTP 200 means the report was returned. Inspect its
`state` for `warning`, `unknown` or `ready`. A known warning takes priority
over unknown checks. The actions include both. Readiness covers the checks
listed here only.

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
includes actions, measured bytes, growth and days to warning. JSON includes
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
