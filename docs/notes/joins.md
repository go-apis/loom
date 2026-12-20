# Batched GraphQL join keys

Declared single joins (`Via` foreign key → target row id) no longer read
one row per parent. Within one execution (`ServeHTTP` or `Exec`, which
install a per-execution loader) the join resolver enqueues its key and
returns a graphql-go thunk. graphql-go resolves all sibling fields before
forcing thunks, so the first forced thunk reads every distinct pending key
in one `Client.Entities` call.

- Batches are grouped by target client, entity and the parent row's
  namespace; keys never cross namespaces or services.
- Missing rows and null/malformed foreign keys stay null edges; found and
  missing keys are memoized for the rest of the execution.
- If a batched read fails, each key is retried alone with `Client.Entity`,
  so only the failing keys' fields carry errors (skipped when the context is
  cancelled). Errors are never memoized.
- Subscriptions run without a loader and read directly on every tick, so
  they never see memoized rows.
- `BenchmarkJoinLoader` reports 1 read per 100-parent page for 1, 10 and
  100 distinct keys (previously 1, 10 and 100).

[List joins](listjoins.md) use a grouped query with a per-parent limit.
