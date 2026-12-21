# Native PostgreSQL batch allocations

The native append builder allocates the pgx query list at its final length.
Each insert owns its query and its 13 argument slots together, so a tracer
can retain one row's arguments without retaining the other rows' payloads.
Within a batch, consecutive inserts into the same stream share the boxed
service, namespace, aggregate type and aggregate ID. Each batch gets fresh
storage.

To measure construction with prepared event payloads, run:

```sh
go test . -run '^$' -bench '^BenchmarkBuildAppendBatch$' -benchmem -count=3
```

On Linux/amd64 with 128 events for one stream, incremental pgx queueing
used 1,673 allocations and 61,584 bytes per batch. The sized builder used
1,030 allocations and 54,488 bytes. This benchmark excludes sealing,
driver encoding, network access and commit time. Use `BenchmarkPGAppend`
in the [scale harness](scale-harness.md) for transaction-level measurements.
