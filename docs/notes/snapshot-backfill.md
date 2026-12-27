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

Give it a context that ends on an interrupt. The client needs the keys and the archive store of the service, and `Migrate` must have run. The plan only reads. `--apply` writes `loom_snapshots`, a row in `loom_shred_epochs`, and a key in `loom_keys` if a state has a sealed field and nothing of its stream was ever sealed.

It prints a JSON line after each batch of streams (`--batch`, 100 unless set), with the streams it found and the counts so far, and a last line for the run:

```json
{"apply":true,"rebuild":false,"done":true,"aggregates":[{"aggregate":"Order","streams":812,"short":640,"current":131,"missing":38,"stale":0,"other_shape":3,"ahead":0,"planned":41,"saved":40,"unchanged":0,"overtaken":0,"gone":0,"failed":1}],"failures":[{"aggregate":"Order","namespace":"west","id":"0b7c…","version":730,"found":"missing","outcome":"failed","reason":"undecodable_event","event_version":12,"event_type":"OrderPlaced"}]}
```

| Found | Meaning | Saved |
| --- | --- | --- |
| `missing` | `n` events or more, and no snapshot | yes |
| `stale` | A multiple of `n` was crossed after the snapshot | yes |
| `other_shape` | Not of this build's state, or from before shapes. No load takes it | yes |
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

What is saved stays saved. If the context ends, also within a stream, the last line has `"done":false` and `next`, the last stream it finished with. Go on there with the same flags, or begin again without `--after`: finished streams are `current` by then, and looking at one is a few index reads.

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

Such a stream is reported and the run goes on. Its snapshot stays as it was. When the run is done the command returns an error, so that a script notices. The last line lists the first 100, and the batches list all.

| Reason | What to do |
| --- | --- |
| `undecodable_event`, `fold_failed`, `panicked` | The build cannot fold the event at `event_version`. Loads without a snapshot fail there too. Correct the event's upcast or the fold. The error is not printed, since it can quote the event |
| `unreadable` | An event, an archive block or the key cannot be read. See `detail`, and [archive verification](archive-verification.md). A sealed event that does not open is among them, unless it is [known to be erased](shredded-streams.md) |
| `incomplete_history` | The events do not start at version 1, or `event_version` is not there |
| `unsealable` | The stream is shredded and has no key, and a sealed field of the state still gets a value, from an event field without `@pii` |
| `not_saved` | The state could not be sealed or written. See `detail` |
| `ahead` | The snapshot is of a later version than the last event, as after a partial restore. Find out why before you delete it |
| `busy` | Dispatches or shreds overtook five attempts. Run it again |

An error of the database itself ends the run.
