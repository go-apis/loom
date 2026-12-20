# Console Performance tab

`/console#perf` charts throughput, runner fold/step duration and lag over
the last 5 minutes, 15 minutes or hour, with a per-runner table (current
lag, lag sparkline, steps, events, fold avg/max, failed steps). Click a row
to see that runner's charts. The data comes from `GET /perf?window=5m|15m|1h`
(or a number of seconds, capped at 3600). The window is split into
60 buckets, each at least 10s wide. `&runner=<name>` limits the response
to one runner.

## Where the numbers come from

| series | source | coverage |
|---|---|---|
| appended here | `telemetry.count(appended)`, the same call site as `loom.events.appended` | this instance, continuous |
| events handled, failed steps, fold avg/max | `telemetry.step`, the same call site as `loom.runner.step.duration`, once per runner step (batch), not per event | this instance, continuous |
| log rate (all instances) | difference between log-head samples | sampled |
| lag, oldest unhandled age | `Client.runners` (the `/runners` query) | sampled |

Samples are taken when `/perf` is served (the open tab polls every 5s), when
`/runners` is served, and in the OTel gauge callback. Samples are at least
5s apart. A sample is a few indexed reads and works the same on
PostgreSQL and SQLite. Nothing is written to the store.

## Missing data vs. zero

- Counted fields are `null` for buckets before this instance started
  (`since` in the response). After that, `0` means the instance was idle.
- Sampled fields are `null` in buckets with no observation. A log rate is
  also `null` when the two samples it would compare span a gap.
- The UI hatches `null` buckets and labels them "no telemetry". A fold
  bucket with no steps reads "idle".

## Limitations

- History lives in memory for one hour and is lost on restart. Counted
  series cover only the instance that serves the page. For durable or
  fleet-wide history, export the OTel instruments listed above.
- Lag is only as dense as its observations. If nobody watches and no OTel
  collector scrapes, lag has gaps.
- Bus-fed (`process(bus)`) runners have no checkpoint, so they have no lag
  series.
