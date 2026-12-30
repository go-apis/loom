# Snapshots and the shape of a state

`@snapshot(n)` saves an aggregate's state every `n` events, so a load folds only the events after it. When the state's fields change, a saved state is no longer what the events would give: a field added today is empty in it, although events before the snapshot hold its value. Loom therefore saves the shape of the state beside it, and loads a snapshot only if its shape is the one this build has. Otherwise it folds the stream from its first event.

```
aggregate Order @snapshot(100) {
  state {
    status: string
    placed_by: string   // new: OrderPlaced has always had it
  }
```

After this change is deployed, an order at event 730 whose snapshot is of event 700 is folded from event 1, with archived events and upcasts as in any replay, and `placed_by` is filled. The snapshot of event 700 stays in place, unused, until event 800 replaces it.

## What the shape is

`loom generate` writes `AggregateDef.StateShape` for each aggregate with `@snapshot`: a hash of the state's field names and their types, whether each can be null, the fields of the named types it reaches, and whether a field is sealed (`@pii` or `@secret`). It does not depend on the order in which they are declared.

| Change to the state | Folds again |
| --- | --- |
| A field is added, removed, renamed or gets another type | yes |
| The same in a type that a field uses | yes |
| `@pii` or `@secret` is put on a field, or taken off | yes: the saved one is readable, or is ciphertext |
| Fields change places; `!`, docs and `@allow` change; `@secret` instead of `@pii` | no |
| A value is added to an enum or removed from it | no |
| The fold does something else with the same fields | **no, see below** |

Code generated before this, and a definition written by hand, have no `StateShape`. They compile and run as they are. Loom hashes the Go type of the state and its `StatePII` instead, so their snapshots are checked too. The two hashes differ, so the first `loom generate` after an upgrade also makes the snapshots fold again once. Generate in the same change as the upgrade to pay for it once.

## A changed fold is not detected

Some changes give another state in the same shape, and Loom cannot see them. **It goes on loading the old state.** Examples:

- an event gets a field that the state already had, and so a new line in the generated fold;
- an event is declared in the aggregate's block, or marked `@retired`, which adds or removes its fold ([ADR 0016](../adr/0016-an-aggregate-folds-every-event-it-declares.md));
- an upcast is corrected, or a fold written by hand is.

After such a change, and once no instance of the build before is running, [rebuild the aggregate's snapshots](snapshot-backfill.md#rebuild-after-a-changed-fold). It folds every stream from its events and replaces current snapshots too:

```sh
./orders-ops backfill-snapshots --aggregate Order --rebuild --apply
```

[Replay verification](replay-verification.md) finds a snapshot that its events do not give, as `drift`.

## Older builds

The shape is in two columns that `Migrate` adds to `loom_snapshots`: `shape`, and `shape_version`, the version of the stream it was written for. A build from before them may write during a deploy or after a rollback. It replaces `version` and `state` and leaves both columns, so the shape of the snapshot before stands beside a state it does not describe. That is why a snapshot counts only while `shape_version` equals `version`. The next due write of a newer build sets all four.

Two builds that both have this, with different shapes, ignore each other's snapshots. While both run, a stream folds from its events whenever the other one wrote last.

An older build does not check anything. After a rollback to one, it loads what a newer build saved, as it always has.

A tool of your own that writes `loom_snapshots` must set `shape` and `shape_version` to NULL. If it leaves them, its state passes for the one it replaced when both are of the same version.

## Snapshots from before this change

They have no shape, and **are not loaded**, with one exception below. Nothing says which fields their build had, so one written before a field was added looks like any other, and to accept them would be to load a wrong state without a word. To accept them once and mark them would make that permanent.

The price is one deploy after which every stream of an aggregate with `@snapshot` folds from its first event. This lasts for each stream until its next due write, up to `n` events later, and not for one load. A stream that gets no more events is folded on each load for as long as it is so, since a read never writes. The same holds after each change of the shape. A fold from the first event takes, for small events that are not archived ([measurements](../measurements/snapshot-shape.md)):

| Events in the stream | From a snapshot | From the events | Memory allocated |
| --- | --- | --- | --- |
| 100 | below 0.5 ms | 1 to 2 ms | 0.1 MB |
| 1,000 | below 1 ms | 8 to 11 ms | 0.9 MB |
| 10,000 | below 1 ms | 70 to 90 ms | 10 MB |
| 100,000 | below 1 ms | 500 to 780 ms | 107 MB |

A command does this inside its transaction. Before you deploy, find the streams where this matters:

```sql
SELECT s.aggregate_type, s.namespace, s.aggregate_id, s.version
FROM loom_snapshots s WHERE s.service = 'orders' ORDER BY s.version DESC LIMIT 20;
```

[`backfill-snapshots`](snapshot-backfill.md) saves the missing snapshots ahead of their next due write, beside the running service. Without `--apply` it only counts them.

A fold from the first event also needs every event of the stream. If an archived one cannot be read, or an old one no longer decodes, the load fails with that error, where a snapshot used to hide it. If one is missing, the load can give a wrong state without an error: the backfill finds such a stream, unless [all of its events are missing](snapshot-backfill.md#what-it-does-not-find). After a shred, what was sealed before it is empty, as in any replay. If the stream got new `@pii` data since, [the newer values open](shredded-streams.md). v0.223.0 cannot fold such a stream from its first event, and reads it only through a snapshot from after the shred.

**The exception is a stream with a sealed value that does not open**, if [it is too close to tell](shredded-streams.md#when-it-is-too-close-to-tell) whether that was erased, or the value is damaged. So is a stream whose key the `KeyWrapper` does not unwrap, because it is damaged or while the `KeyWrapper` cannot be reached. Neither can be folded from its events. If a snapshot from before this change is there, Loom loads that and the events after it, as v0.223.0 does. If these cannot be read either, the load fails, as there: a snapshot with a sealed field needs the key too. A field that the state got since is empty then. Nothing marks that, so Loom saves no snapshot from such a state: the old one stays, and the backfill reports the stream as `unreadable`. A snapshot that has another shape is not taken.
