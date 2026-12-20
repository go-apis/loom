# Compressing and rolling up a series

Ported from Chris Kolenko’s design and implementation in go-apis/loom #105,
commit `682e6524ecefea375067476b351f89a5d31405b1`. The original workload
was product price history. A single product can have only a few observations
in a chunk. Segmenting compression by service and namespace keeps batches
large, while ordering by the dimensions and then descending time keeps a
product’s observations together. Hourly and daily summaries let a monthly
price chart reuse work across queries.

```loom
service shop

series Price @time(at) @dim(sku, market) @compress(7d) @retain(365d) @rollup(hour, day) {
  sku: string!
  market: string!
  at: timestamp!
  cents: int!
}
```

Run `loom generate --dir .` and check the result with
`loom generate --dir . --check`. Apply the generated registry with
`client.Migrate(ctx)`. On TimescaleDB this installs a compression job and
two real-time continuous aggregates. Ordinary PostgreSQL and SQLite accept
the same declarations and continue to query the series table directly.

```go
q := loom.SeriesBucketQuery{
    Namespace: "catalog", Value: "cents", Bucket: "month", By: []string{"sku"},
}
buckets, err := client.QuerySeriesBuckets(ctx, "Price", q)
```

- Compression accepts positive whole day counts, days, weeks, and hours
  rounded up to days. The age must be strictly less than retention.
  Editing the age moves the existing job. Removing the directive leaves
  compression and its job in place. Backfills into compressed chunks may
  decompress batches to check for duplicates.
- Both directives require dimension-based identity. Compression orders rows
  by the dimensions and time, and rollups rely on those columns to identify
  a single closing observation. A series with an explicit `@key` can use
  `@retain` and raw bucket queries. Schema validation rejects `@compress`
  and `@rollup` on that series.
- Each rollup groups by service, namespace, bucket, and every dimension.
  It stores counts, time bounds, and per-value sums, non-null counts,
  extrema, and closing values. A coarser average is weighted by the number
  of non-null values. Floating-point sums can differ by rounding.
- A UTC session uses the coarsest declared, available hour or day rollup
  that fits the requested bucket and both range boundaries. Percentiles,
  non-dimension filters, and numeric dimension values read raw rows. Equal
  closing timestamps break ties on dimensions in declaration order, then namespace.
- Real-time aggregates include appends beyond the materialization watermark.
  Historical inserts, corrections and retractions behind it become visible
  after refresh. Set `q.Raw = true` for immediate source values. Each
  refresh job runs hourly, covers invalidations throughout retained history,
  and leaves the newest unit open.
- Migration creates aggregates without an initial backfill, replaces a
  changed Loom aggregate, and removes an undeclared unit. Serving roles
  need SELECT on the views. Rebuilding uses only the remaining raw history.
  The application-bound `migrate apply --confirm` preserves existing
  relations. Use regular `Client.Migrate` for replacements or removal.
  Migration plan and verify report Timescale policies and aggregates as
  unverified.
