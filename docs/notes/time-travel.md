# Inspect state at a log position

`Client.InspectHistory` reconstructs one aggregate instance or one projection row from retained events. Supply the service's current generated registry, an explicit namespace (including `default` when appropriate), the row UUID, and an inclusive boundary. The client determines the service. On a shared database, another service can use the same namespace and UUID independently.

```go
result, err := client.InspectHistory(ctx, loom.HistoryRequest{
    Namespace: "west",
    Aggregate: "Order",
    ID:        orderID,
    Sequence:  180,
})
if errors.Is(err, loom.ErrNoRows) {
    // No retained event had created this row by sequence 180.
    return nil
}
if err != nil {
    return err
}
fmt.Printf("version %d at sequence %d: %s\n", result.Version, result.Sequence, result.State)
```

For a projection, set `Projection` to the **projection name** and `ID` to its **entity key**. Keyed subscriptions may route events from several aggregate instances to that row. Results contain the last contributing sequence, a JSON state document and, for aggregates, the stream version. Replaying uses the current registry's upcasters and folds. It describes what that model derives from the surviving log, independently of any runner lag at the time.

## Choosing a boundary

- Sequence alone includes every event through that global sequence. Zero selects the empty prefix. A hole or a sequence beyond the head includes the available prefix.
- Setting `At` selects every event earlier than that instant plus events at that instant whose global sequence is at most `Sequence`. For example, if sequences 41 and 43 share a timestamp, a tie breaker of 42 includes 41. A tie breaker of zero excludes every event at the timestamp. PostgreSQL and SQLite store microseconds.
- Replay always runs in global sequence order. If a timestamp selection would include a later sequence while excluding an earlier sequence in the same service and namespace, inspection returns an error. Use a sequence boundary for that history. Clock reversals entirely on one side of the cut do not affect replay.

## Application-bound CLI

Wire the command into the service's operator binary so it has the same registry, upcasts, key wrapper, and archive reader as the application. For example, in the binary's existing subcommand switch, with `client` from `loom.New` and `ctx` carrying the operator's deadline:

```go
case "time-travel":
    return timetravel.Run(ctx, client, os.Args[2:], os.Stdout)
```

Import `github.com/go-apis/loom/cli/timetravel`. Use an already migrated database. A PostgreSQL read-only role or an existing SQLite file URI with `?mode=ro` can be used. Invoke this command before service startup so that the operator binary starts no runners. The standalone schema compiler lacks the application's Go registry.

```sh
./orders-ops time-travel --namespace west --aggregate Order \
  --id 32bf0372-148c-42d8-9d4c-e9c633c7fcc8 --seq 180

./orders-ops time-travel --namespace west --projection orderSummary \
  --id 32bf0372-148c-42d8-9d4c-e9c633c7fcc8 \
  --at 2026-10-30T12:00:00.123456Z --seq 190
```

## Coverage and limitations

- Each call reads one committed database snapshot. It reads event bodies in batches of 500 and folds in memory from the origin, ignoring all aggregate snapshots and live entity tables. A projection scans its subscribed events in the namespace to determine the destination key. Timestamp cuts also inspect namespace-wide event headers. Long histories can take time and hold a database snapshot for the duration.
- Generated assignment projections backed by documents or typed tables are supported. The projection must be its entity's sole declared producer and subscribe only to local events. Custom `@fold` callbacks, foreign subscriptions, records, series, and live joins are outside this replay model. The result contains the projected state fields. Registries and upcasts must be trusted application code and deterministic.
- Role- or rule-restricted state is rejected. Declared PII fields and same-named private event fields are omitted from output. Aggregate `@secret` fields use Loom's normal fingerprint representation. Event decryption observes the keys and fork aliases in the inspection snapshot. A shred committed before inspection leaves encrypted input fields at their zero values even when the requested log position predates the shred. Authorize access to the service and namespace before exposing this operator command.
- Hot, locally packed, and remotely archived events use the normal payload reader. Offloaded events require the configured archive store. An unreadable required block, unknown type, decode failure, or fold error fails the request without returning a partial state. Reads leave archives in place.
- Missing input yields `loom.ErrNoRows` when no surviving event contributed to the row. Visible aggregate version gaps cause an error. Projection input checks include unsubscribed headers for participating declared aggregate streams. Record versions can advance without an event. The log cannot prove that an entire stream or its trailing events were physically deleted. Inspection cannot recover those events or distinguish a completely erased stream from one that never existed.
- An aggregate that [was a record](migrations.md#turning-a-record-into-an-aggregate) starts at its baseline, the state it took over. A position among the record's own writes is refused. The record's `FormerRecord.StatePII` fields are omitted from output as well.
- Inspection issues no commands, executes no effects or reactors, and writes no checkpoints, snapshots, keys, or read-model rows.
