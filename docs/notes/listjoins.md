# Batched GraphQL list joins

Declared list joins (children whose `Via` field equals the parent id) are
batched the same way as single joins: within one execution the resolver
enqueues the parent id and returns a thunk; the first forced thunk reads
every pending parent of its (client, entity, namespace, via) group with
one `Client.QueryEntityGroups` call.

## `Client.QueryEntityGroups`

```go
groups, err := cli.QueryEntityGroups(ctx, "Item", "order_id", orderIDs, loom.Query{Namespace: ns})
// groups[orderID] == rows QueryEntities would return with
// Filter{Field: "order_id", Value: orderID} appended to the query
```

- Same semantics as one `QueryEntities` per value: namespace (or
  `AllNamespaces`), filters, `OrderBy`/`OrderNotNull`, `Fields`, and the
  limit, which applies **per value** (default 100, capped at `MaxPage`).
  `@pii` fields stay sealed exactly as in a list read. `After` is rejected.
- Every distinct requested value is a key in the result (nil slice when
  nothing matched). Two spellings of one uuid on a typed `uuid` column
  share the same rows.
- One statement per chunk of 500 values: `IN (...)` on the via field plus
  `row_number() OVER (PARTITION BY via ORDER BY <list order>)` for the
  per-value limit. Document entities and typed tables are supported on
  PostgreSQL and SQLite (SQLite typed tables build the row document with
  `sqliteTableDoc` and narrow `Fields` after the read).
- Values whose filter would not be a text comparison fall back to their own
  `QueryEntities` call, preserving the typed comparison: numeric or boolean
  literals on document entities, malformed uuids, and typed via columns
  other than `text`/`uuid`.

## Loader behavior

- Groups never cross clients, entities, namespaces or via fields; repeated
  parents are read once and memoized for the execution.
- If the grouped read fails, each parent is retried alone with
  `QueryEntities`, so only failing parents' fields error (skipped when the
  context is cancelled). Errors are never memoized.
- Subscriptions run without a loader and read directly every tick.

Typed tables and document entities are compared with individual reads on
both stores in `TestQueryEntityGroupsMatchesQueryEntities`.
