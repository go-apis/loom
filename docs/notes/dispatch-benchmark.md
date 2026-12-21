# Measuring Client.Dispatch

`BenchmarkCommandPathDispatch` measures one public, in-process registration command per operation on a freshly migrated database. Each command targets its own deterministic stream and synthetic email address. Run the same number of operations for each case to compare equal numbers of registrations.

| Case | Work committed by each dispatch | Work in projection catch-up |
| --- | --- | --- |
| Baseline | One registration event with a plaintext email | Fold the event into one profile view |
| PII | One registration event with a sealed email, including creation of the stream key | Decrypt the event and seal the view's email |
| PIIPolicy | A synchronous policy issues a confirmation command, whose handler reads the registration in the same transaction and emits a second encrypted event | Fold both events into one confirmed view with a sealed email |

## Running locally

From the repository root, use the root Go test binary. The default focused tests cover all three cases with four writers sharing five registrations. They also exercise a rejected policy followup, checking for zero persisted events, entities and stream keys before retrying the same stream with a valid address.

```sh
export GOCACHE=/tmp/loom-size-gocache GOPROXY=off GOSUMDB=off GOTELEMETRY=off
export TMPDIR="$(mktemp -d /tmp/loom-dispatch.XXXXXXXX)"
go test . -run '^TestRoadmapDispatch' -count=1 -v
go test . -run '^$' -bench '^BenchmarkCommandPathDispatch$' -benchtime=128x -count=3 -benchmem -v
```

SQLite uses a new temporary file. For PostgreSQL, set `LOOM_TEST_PG` to the DSN of a local test server on which the test role can create databases. The existing `checkpointPG` helper creates and cleans up a separate database per case. Check verbose output for skips if the DSN is absent or the server is unreachable. To select just the four-writer encrypted SQLite cases, use:

```sh
go test . -run '^$' -bench '^BenchmarkCommandPathDispatch$/^SQLite$/^PII/^writers=4$' -benchtime=128x -benchmem
```

## Reading the results

- `ns/op`, `dispatches/s`, `B/op` and `allocs/op` cover writer launch, public dispatch calls through commit and writer completion. With four writers, `ns/op` is concurrent wall time divided by completed registrations. Each writer owns a disjoint set of streams.
- `events/op` counts persisted events per registration. Expect one for Baseline and PII and two for PIIPolicy.
- After all writers finish, the benchmark captures the log head and drives the production projection step to that head. `projection-events/s` divides the verified event count by elapsed catch-up time. `projection-steps` counts committed processing batches for the whole run.
- Outside both timers, the benchmark checks the durable projection checkpoint, every raw event and entity email, and every stream's independently loaded aggregate version, aggregate state and typed projection state. The typed reads recover the input email in every case.

The workload measures new streams, local key wrapping and a finite projection backlog. Results depend on filesystem sync latency, database configuration and writer scheduling. It excludes network clients, remote key management, hot-stream contention, background polling and concurrent projection lag. For comparisons, keep the store, filesystem, iteration count and writer count fixed and repeat the run.
