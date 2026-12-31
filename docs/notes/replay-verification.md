# Continuous aggregate replay verification

Use the verifier to check whether the current application can still derive the same aggregate state twice from retained events and whether its saved snapshot agrees. It runs on demand, with no startup hook, migration, checkpoint or repair step.

## Opt in and run

Set `VerifyReplay` on each eligible aggregate definition in the application's generated registry **before** passing it to `loom.New`. For example:

```go
reg := orders.NewRegistry()
for _, a := range reg.Aggregates {
    if a.Name == "Order" {
        a.VerifyReplay = true
    }
}
```

Opt in only factories that allocate fresh state and folds, upcasters and JSON codecs that are trusted, side-effect-free and expected to be deterministic. Loom invokes these functions in process. It does not invoke command handlers, reactors, effects or runners. Use an operator-authorized client configured for the exact service, with access to the already migrated database, archive store and key wrapper. A read-only PostgreSQL role or SQLite file URI with `?mode=ro` is sufficient. Service startup is unnecessary.

Mount the in-process command from `github.com/go-apis/loom/cli/replay` in the application's operator binary, which links its generated registry:

```go
case "verify-replay":
    return replay.Run(ctx, client, os.Args[2:], os.Stdout)
```

```sh
./orders-ops verify-replay --namespace west --aggregate Order --limit 4
./orders-ops verify-replay --namespace west --aggregate Order --limit 4 --interval 30s
```

The first invocation emits one JSON page. The second emits one page per line until the caller cancels the context. Supply a signal-aware context for interruptible commands. A successful invocation can report drift or another finding. Inspect each stream's status. Discovery, cancellation and output errors return to the caller.

```json
{"streams":[{"first":27,"head":104,"snapshot_version":5,"status":"verified"}],"next":{"after":27,"through":308}}
```

To continue a single page, pass both numbers from `next`, e.g. `--after 27 --through 308`, with the same service, namespace and aggregate. Two zeros mean the round is complete. The API exposes the same operations:

```go
opts := loom.ReplaySampleOptions{Namespace: "west", Aggregate: "Order", Limit: 4}
return client.WatchReplay(ctx, opts, 30*time.Second, func(page loom.ReplaySample) error {
    return json.NewEncoder(out).Encode(page)
})
```

Use `client.VerifyReplaySample(ctx, opts)` for one page and assign its `Next` to `opts.Cursor` to resume. Retry a failed page with its original cursor. A watch waits for the synchronous report callback and then waits the full interval before starting the next page, including between rounds. It never queues work for missed ticks. A callback error stops it. Callbacks and application folds must return for cancellation to take effect.

## What the report establishes

Sampling orders streams by their first retained global sequence. Each round captures a sequence ceiling for discovery so newly created streams wait for the following round. Each selected stream is checked at its own current head. Both origin replays read a single committed database snapshot with fresh state and freshly decoded inputs. They compare the persisted JSON representation at the head and, when present and enabled, at the saved snapshot's version. Comparing at that earlier version detects bad snapshots even if a later assignment overwrites the affected field.

| Status | Observation |
| --- | --- |
| `verified` | The two replays agreed and matched the active saved snapshot at its version. |
| `replay_only` | Both replays agreed. Snapshotting was disabled, no snapshot row existed, or no load takes the one there is because it has [another shape](snapshot-shape.md). |
| `drift` | The replays agreed with each other and disagreed with the decoded stored snapshot. A [rebuild](snapshot-backfill.md#rebuild-after-a-changed-fold) replaces it. |
| `nondeterminism` | The independent replays produced different documents at one of the comparison points. |
| `changed_head` | The sampled stream disappeared or its latest sequence changed before the final read. Retry on a later round. |
| `incomplete_history` | The stream's retained versions did not start at one and remain consecutive, or its snapshot referred to a later version than the last event. For an aggregate that [was a record](migrations.md#turning-a-record-into-an-aggregate), the versions after its baseline are checked, and a record that is not migrated yet is reported here. |
| `unavailable` | A required stream read, archive, key operation, decode, fold or state serialization failed. |
| `over_budget` | The replay reached the configured event limit before the head. |

The final head check takes precedence over a comparison result. An append after that check belongs to a later observation. A shred or archive transition is observed according to the database snapshot used by the two passes. The verifier uses isolated key and archive caches, reads hot, packed and offloaded events through Loom's normal payload path, and never restores events. Reports contain only sample positions, snapshot versions and status. Private fields participate in comparisons in memory. No state values, identifiers from payloads, fingerprints or underlying exception messages are emitted. After shredding, encrypted fields have their usual zero-value semantics.

## Limits

- Each page checks up to 8 streams by default (maximum 128), serially. Each origin replay reads at most 10,000 events by default, in batches of up to 500. Adjust `--max-events` for large streams. Event size, archive latency and index work to discover candidate streams can still vary. Use a context deadline to bound elapsed time.
- Verification covers opted-in aggregate streams with retained events. It does not verify projections, record rows or process behavior. An entirely erased stream is invisible to event-based discovery. A missing suffix without evidence in a surviving snapshot is indistinguishable from a shorter stream.
- Comparison uses the current generated state's JSON fields, including its current decoding defaults. Object member order is ignored. Custom raw JSON numbers retain their spelling and precision. Transient fields outside the persisted representation are outside the comparison. Two matching executions cannot prove determinism for every execution or reveal a consistently wrong fold without independent stored state.
