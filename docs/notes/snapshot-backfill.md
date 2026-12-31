# Backfilling and rebuilding snapshots

A dispatch saves a snapshot when its stream crosses the next multiple of `@snapshot`'s `n`, and nothing else does. A stream that was long when `@snapshot` was added has none until then, and one whose state has [another shape](snapshot-shape.md) folds from its first event on every load. `backfill-snapshots` finds these streams and saves a snapshot of each one's last event.

## Run it

Folding needs the application's registry, so mount the command in the operator binary that links it:

```go
import "github.com/go-apis/loom/cli/snapshots"

case "backfill-snapshots":
    return snapshots.Run(ctx, client, os.Args[2:], os.Stdout)
```

```sh
./orders-ops backfill-snapshots                              # print the plan, write nothing
./orders-ops backfill-snapshots --apply                      # save the snapshots
./orders-ops backfill-snapshots --aggregate Order --namespace west --apply
./orders-ops backfill-snapshots --aggregate Order --rebuild --apply
```

It sees to the streams of the service whose registry the client has, and to no other's on the same database. Give it a context that ends on an interrupt. The client needs the keys and the archive store of the service, and `Migrate` must have run. The plan only reads. `--apply` writes `loom_snapshots`, a row in `loom_shred_epochs`, and a key in `loom_keys` if a state has a sealed field and nothing of its stream was ever sealed.

It prints a JSON line after each batch of streams (`--batch`, 100 unless set), with the streams it found and the counts so far, and a last line for the run:

```json
{"apply":true,"rebuild":false,"done":true,"aggregates":[{"aggregate":"Order","streams":812,"short":640,"current":131,"missing":38,"stale":0,"other_shape":3,"ahead":0,"planned":41,"saved":40,"unchanged":0,"overtaken":0,"gone":0,"failed":1}],"failures":[{"aggregate":"Order","namespace":"west","id":"0b7c…","version":730,"found":"missing","outcome":"failed","reason":"undecodable_event","event_version":12,"event_type":"OrderPlaced"}]}
```

| Found | Meaning | Saved |
| --- | --- | --- |
| `missing` | `n` events or more, and no snapshot | yes |
| `stale` | A multiple of `n` was crossed after the snapshot | yes |
| `other_shape` | Not of this build's state, or from before shapes. No load takes it, but for [one from before shapes](snapshot-shape.md#snapshots-from-before-this-change) if a sealed value or the key does not open | yes |
| `current` | What a dispatch would have left. Counted only | with `--rebuild` |
| `short` | Fewer than `n` events and no snapshot. Counted only | no |
| `ahead` | Of a later version than the stream's last event | no, it fails |

`planned` is the sum of those to save. The plan does not fold, so it cannot say which will fail.

In Go it is `client.BackfillSnapshots(ctx, loom.SnapshotBackfillOptions{Apply: true, Progress: …})`.

## Rebuild after a changed fold

Loom does not see a fold that changed [while the state's fields stayed the same](snapshot-shape.md#a-changed-fold-is-not-detected). `--rebuild` folds every stream that has a snapshot, or should have one. If the state is the one saved for the last event it writes nothing (`unchanged`).

1. Wait until no instance of the build before is running. It would go on saving what the old fold gives.
2. Run it with `--rebuild --apply`.
3. Run it a second time. A command that had loaded the old snapshot just before it was replaced can still save a later one made from it, and nothing marks that one. The second run replaces it, and writes nothing where nothing was wrong.

## Interrupt and repeat

What is saved stays saved. If the context ends, also within a stream, the last line has `"done":false` and `next`, the last stream it finished with. Go on there with the same flags, or begin again without `--after`: finished streams are `current` by then, and looking at one is a few index reads. **To have every stream that failed, begin again**: what an interrupted run did since its last full batch is in no batch line, and `next` is already past it. A stream that failed is tried and listed again.

```sh
./orders-ops backfill-snapshots --apply --after Order/0b7c…/west
```

A process that was killed prints no last line. Use the `next` of its last batch, or begin again. A repeat of a finished run writes nothing, apart from streams that got events since.

## Beside a running service

- **It does not hold up dispatches.** Streams are folded one at a time, in a read-only transaction, 500 events in memory at once. The save is a short transaction of its own. Neither takes the service's append lock. On SQLite only the save needs the one writer. A long fold does keep one database snapshot open for as long as it takes.
- **It never replaces a newer snapshot by an older one**, whichever build saved the newer one. If a dispatch was first, a backfill leaves its snapshot (`overtaken`), and a rebuild folds the stream again.
- **It always folds from the first event**, never from a snapshot, so it needs every event of the stream. Archived events are read through a cache of its own and stay archived.
- **`@pii` fields are sealed** as in any snapshot. In a shredded stream they are empty, and no new key is made. If the stream got new `@pii` data after the shred, the newer values are kept, under the key that was made for them, and [only the older ones are empty](shredded-streams.md). After a shred during a fold, by any instance, that stream is folded again.
- **A stream that is deleted meanwhile** gets no snapshot (`gone`).

## Streams that get none

Such a stream is reported and the run goes on. Its snapshot stays as it was. When the run is done the command returns an error, so that a script notices. The last line lists the first 100, and the batches of a finished run list all.

| Reason | What to do |
| --- | --- |
| `undecodable_event`, `fold_failed`, `panicked` | Correct the upcast or the fold of the event at `event_version`. Loads without a snapshot fail there too. The error is not printed, since it can quote the event. Without an `event_version` the finished state cannot be written as JSON: correct its type. Loads work, but a dispatch that is due for a snapshot fails until then |
| `unreadable` | Restore the event, the archive block or the key that `detail` names ([archive verification](archive-verification.md)). If it is a sealed value that was erased, [shred the stream again](shredded-streams.md#when-it-is-too-close-to-tell), which erases its newer `@pii` data too. If a value does not open or the key does not unwrap, a load can still succeed [from a snapshot of `v0.223.0`](snapshot-shape.md#snapshots-from-before-this-change) |
| `incomplete_history` | Restore the missing events. `event_version` is the first of them. A load without a snapshot folds the events that are left, and can give a wrong state without an error |
| `unsealable` | Leave it. Loads work, from the events, and the next dispatch that is due saves a snapshot. The stream is shredded and has no key, and a sealed field of the state gets a value from an event field without `@pii`. The backfill makes no key for it |
| `not_saved` | The state could not be sealed or written. Correct what `detail` names, and run it again |
| `ahead` | The snapshot is of a later version than the last event, as after a partial restore. Restore the missing events, and do not rely on a load until then: its state can lack them. Delete the snapshot only if they are lost for good |
| `busy` | Dispatches or shreds overtook five attempts. Run it again |

The run ends if the database no longer answers.

## What it does not find

It goes through the streams that have events. A snapshot whose events are all missing is not reported. If the aggregate has `@snapshot`, `v0.223.0` loads such a snapshot. This release does not load one of `v0.223.0`: it answers the initial state at version 0. This lists them for the service `orders`:

```sql
SELECT aggregate_type, namespace, aggregate_id FROM loom_snapshots s
WHERE s.service = 'orders' AND NOT EXISTS (SELECT 1 FROM loom_events e WHERE e.service = s.service AND e.namespace = s.namespace
  AND e.aggregate_type = s.aggregate_type AND e.aggregate_id = s.aggregate_id);
```

Restore the events, or delete the snapshot if the stream is not needed any more.
