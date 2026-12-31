# Online projection rebuild

`Client.RebuildOnline(ctx, projection, *RebuildOnlineOptions)` rebuilds a
projection's read model without readers ever seeing it empty or partly
rebuilt. `Client.Rebuild` is unchanged: it still empties the view and
resets the checkpoint to zero.

```go
err := c.RebuildOnline(ctx, "OrderSummaries", &loom.RebuildOnlineOptions{
	BatchSize: 500, // events per staging transaction (default logBatch)
	Progress: func(p loom.RebuildProgress) {
		// p.Phase: loom.RebuildStaging, loom.RebuildSwitching, loom.RebuildDone
		log.Printf("%s %s %d/%d (restarts %d)", p.Projection, p.Phase, p.Seq, p.Head, p.Restarts)
	},
})
```

How it works (`rebuild_online.go`):

- **Shadow staging.** The whole log is folded with the runner's own fold
  into shadow rows. These sit in the same table (`loom_entities` or the
  `@table`) under the service key `<service>#rebuild:<id>`. Every reader
  filters by service, so readers never see shadow rows. Each batch is
  its own short transaction. A marker row in `loom_checkpoints`, under
  the shadow service, gets a heartbeat on every batch.
- **Atomic switch.** One transaction takes the runner's advisory lock and
  folds whatever was appended since the last batch. It then deletes the
  live rows, moves the shadow rows in, and sets the checkpoint to the
  last folded event.
- **Progress and cancel.** `Progress` is called after each batch and at
  the switch. Cancelling `ctx`, or a fold error, leaves the live view and
  checkpoint unchanged and removes the shadow rows.
- **Live runners.** A runner that keeps stepping during the build still
  holds a stale position when the switch happens. Its conditional
  checkpoint write misses, so its folds roll back. On this instance it
  is also kicked to re-read its row.
- **Shred.** Events are read and decrypted from the log, never from the
  fan-out buffer. Each batch checks the durable service shred epoch while
  holding a shared lock (SQLite already has the writer). `Shred` changes
  that epoch in the transaction deleting the keys. A change restarts the
  build even when no notification arrives. `MaxRestarts` (default 3) caps
  retries, then `ErrRebuildAborted` is returned. A rebuild makes no key for a
  shredded stream. If the stream has a new one, the values from after the shred
  are kept ([shredded streams](shredded-streams.md)).
- **Crash.** A crashed build's shadow is dropped by the next
  `RebuildOnline` of that projection once its heartbeat is more than
  10 minutes old.

## HTTP and console

The Issues tab calls `POST /projections/{name}/rebuild?online=true` and
shows progress. Each NDJSON record carries `Phase`, `Seq`, `Head`, `Events`
and `Restarts`. Expect a final `Phase: "done"`; after streaming starts a
failure is a final `error` record. A broken connection is not proof of
success. Cancelling the request cancels staging but cannot undo a committed
switch. The endpoint without `online=true` retains its old behavior.

## Limitations

Both document and typed projections are supported on both stores. A custom
unique index without `service` can conflict with shadow rows. The build
then fails without replacing the live view. Plan for space for the second
copy and the cost of a transactional delete and update at cutover.
