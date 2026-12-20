# Evaluate a shadow projection

Use a shadow fold to answer “which rows would this change in the current read model?” Loom replays retained events into fresh, in-memory entity states and compares them with the live rows at the projection's **durable checkpoint**. Evaluation is an explicit operator call. It needs only read access to the migrated store and any keys or archived payloads needed for replay.

## Register the candidate

Set `ProjectionDef.ShadowFold` in the application's registry before constructing the client. For example, to measure a proposed change to currency normalization in the orders example:

```go
reg := orders.NewRegistry()
for _, p := range reg.Projections {
    if p.Name == "orderSummary" {
        p.ShadowFold = func(state loom.EntityState, event *loom.Event) error {
            if err := state.Fold(event.Type, event.Data); err != nil {
                return err
            }
            row := state.(*loomgen.OrderSummary)
            row.Currency = strings.ToUpper(row.Currency)
            return nil
        }
    }
}
```

The candidate uses the projection's existing event subscriptions, key selector and state type. Register trusted, deterministic folds and codecs. The state factory must allocate independent instances. Keep all fold state in the entity document, and keep the candidate free of I/O, dispatch, effects and shared mutable state. Application callbacks run in process. Normal runners and online rebuilds continue using the live fold.

## Run a comparison

```go
report, err := client.EvaluateShadow(ctx, loom.ShadowOptions{
    Namespace: "west", Projection: "orderSummary", SampleLimit: 4,
})
```

Mount the application-bound CLI in an operator binary linked with that registry:

```go
case "shadow-projection":
    return shadowcli.Run(ctx, client, os.Args[2:], os.Stdout)
```

Import `github.com/go-apis/loom/shadowcli`. The command needs neither service startup nor a running projection worker.

```sh
./orders-ops shadow-projection --namespace west --projection orderSummary --sample-limit 4 --max-events 20000
```

An example report:

```json
{"checkpoint":72,"head":78,"lag":6,"events":15,"matched":4,"changed":1,"candidate_only":0,"live_only":1,"failed":0,"samples":[{"first":38,"kind":"changed"}]}
```

- **Checkpoint, head and lag.** The checkpoint belongs to the projection and the head to its service. Lag is their nonnegative difference in global sequence positions. Gaps and events in other namespaces can contribute to this distance. An absent checkpoint means zero. A zero-event report can therefore mean the live projection has yet to process its first event.
- **Events and rows.** Events counts subscribed events in the requested namespace through the checkpoint, inclusive. Each distinct row key contributes to one of the five row counts. A returned fold error or panic marks that row failed and suppresses subsequent folds for the same key. Its failure takes precedence over missing or changed state. Other rows are still evaluated.
- **Samples.** Up to eight differing or failed candidate rows are sampled by default, ordered by first contributing sequence. Set `--sample-limit` between 1 and 128. Live-only rows contribute to the count and have no candidate sequence to sample. Samples contain only the sequence and a fixed category. Identifiers, field names, values, fingerprints and underlying exceptions stay out of the report.
- **Errors.** Findings, including fold failures, produce a successful command with counts. Exceeding the event budget, detecting a history gap, failing to read or decode required state, or cancellation fails the call without a partial comparison.

## Scope and cost

PostgreSQL uses one read-only repeatable-read transaction. SQLite uses one read snapshot on the WAL database. The checkpoint, service head, retained events, keys and live rows all come from that snapshot. A concurrent append, rebuild or checkpoint advance can appear on the next invocation. Evaluation does not create staging rows, change checkpoints or enqueue work.

Document and typed-table entity projections are supported, including keyed and custom live folds. Only single-producer, unrestricted projections over local declared events are eligible. Foreign subscriptions, multiple projections writing an entity, role- or rule-protected entities, and changes to subscriptions, row routing or storage schema are outside this comparison. Aggregates, records, processes and effects cannot be selected as shadow projections.

Replay uses Loom's normal archive, decryption, upcast and event decoding paths with isolated key and archive caches. Shredded values have their usual zero-value semantics. Comparison covers JSON fields visible through the current entity type, with object member order normalized and integer precision preserved. A difference can reflect a candidate change, existing live drift, or lost history. The history check detects version gaps in retained participating aggregate streams. Entirely removed streams and missing suffixes can leave no evidence in the log.

The default budget is 10,000 subscribed events. Replay reads bounded batches and keeps one candidate state per affected key. Comparison counts live rows and performs one indexed lookup per candidate key. Event size, row size, history checks and archive reads also affect cost. Use a context deadline to bound a run, and ensure application callbacks return promptly. Repeated invocations start fresh at the then-current checkpoint.
