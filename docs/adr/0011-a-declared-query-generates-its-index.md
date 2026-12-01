---
title: "ADR 0011 — a declared query generates its index"
status: accepted
date: 2026-11-14
summary: Inside entity X @table, a line `query (filter_col, ..., order_col [desc] [nulls first|last])` desugars at parse time into a schema.Index — the named filter columns, then the order column with its declared direction, then a trailing id column in the same direction for stable pagination — so it rides ADR 0009's generator/Migrate pipeline unchanged; restricted to entity @table, like index itself. Amended 2026-12-01: `query` prepends `service, namespace` to the filters automatically, and every @table entity gets a default paging index (service, namespace, updated_at desc nulls last, id desc) whether or not it declares one itself. Further amended 2026-12-01: an auto-prefixed index's pre-prefix default name is recorded as Index.Supersedes and rendered as a comment in tables_gen.sql, so generate --check flags an on-disk tables_gen.sql that predates the prefix as stale. Further amended 2026-12-01: `generate --check` ([ADR 0005](0005-generator-is-pinned-and-checked.md)) now also scans hand-written source for a literal list read naming a filter/order combination no index declared here covers.
---

# ADR 0011 — a declared query generates its index

## Context

[ADR 0009 — a projection declares its indexes](0009-a-projection-declares-its-indexes.md)
let a `@table` entity declare `index (col [desc] [nulls first|last], ...)`
lines, so the index a list read needs ships with the schema instead of
living outside it, unknown to `Migrate` or `generate --check`.

That still asks the author to work out the index by hand from the read
they actually want: a filtered, ordered, paginated list — "orders with
this status, newest first" — needs not just the filter and order columns
but a trailing tie-breaker (here, `id`) in the order column's own
direction, or two rows with the same `updated_at` can be split across
pages or repeated. Getting the tie-breaker's direction wrong, or leaving
it out, is a silent correctness bug that only shows up as a flaky list
page under concurrent writes — exactly the kind of mistake a generator
should make impossible instead of a reviewer catching by hand.

## Decision

**The query is declared as itself, not translated into an index by
hand.**

- **SDL.** Inside `entity X @table { ... }`, a line
  `query (col, ..., order_col [desc] [nulls first|last])` declares a list
  query. All columns but the last are equality filters, named plain, in
  declared order. The last column is the order column, carrying whatever
  `desc`/`nulls first|last` it declares — the same per-column grammar
  `index` already parses (`sdl/parse.go`'s `indexColumns`, now shared by
  both). Columns are the entity's state fields or the meta columns
  `service`, `namespace`, `id`, `updated_at`, checked in
  `schema.Validate`, not at parse time, exactly as `index` is.
- **Desugars into an Index at parse time, nothing else.** `query` builds
  the same `schema.Index` a hand-written `index (...)` line would, with
  one addition: a trailing column named `id`, in the order column's own
  `Desc` direction, appended automatically as the stable tie-breaker. A
  `query (status, updated_at desc nulls last)` line produces exactly the
  `Index` that `index (status, updated_at desc nulls last, id desc)`
  would have, indistinguishable once parsed — same `Columns`, same
  default name (`defaultIndexName`, ADR 0009's `idx_<entity>_<col>_...`).
  It is appended straight into `Entity.Indexes`; no new field, no new
  runtime type.
- **The generator, `tables_gen.sql`, and `Migrate` need no change.**
  Because `query` only ever produces a `schema.Index`, ADR 0009's whole
  pipeline — `loom.TableDef.Indexes`, the `tables_gen.sql` `CREATE INDEX
  CONCURRENTLY IF NOT EXISTS`, `Migrate`'s build-outside-a-transaction and
  invalid-index replacement — runs over a declared query's index exactly
  as it runs over a hand-written one, unmodified.
- **Restricted to entity `@table`, like `index`.** `query` is only wired
  into the entity block's parser (`entityBlock`), not the aggregate
  block's, so it is unreachable on an aggregate `@table` the same way
  `index` is. `schema.Validate`'s existing index checks (only meaningful
  on `@table`, every column must be real, no two indexes naming the same
  columns the same way) cover a query-declared index for free, since by
  the time `Validate` runs it is just another `*schema.Index`.
- **`query` prepends `service, namespace` automatically** (amended
  2026-12-01). Every `@table` row's primary key is `(service, namespace,
  id)`, so every list read it supports is already scoped to one service
  and namespace — `sdl/parse.go`'s `query` now puts `service, namespace`
  ahead of the author's own filter columns, before the order column and
  the trailing `id`, instead of asking them to type it on every line.
  `query (status, updated_at desc nulls last)` desugars into the same
  `Index` that `index (service, namespace, status, updated_at desc nulls
  last, id desc)` would.
- **Every `@table` entity gets a default paging index** (amended
  2026-12-01). `Schema.Sort` appends `(service, namespace, updated_at desc
  nulls last, id desc)` — the shape `query (updated_at desc nulls last)`
  would desugar into — to every `@table` entity's `Indexes`, unless an
  identical index is already declared, by hand or desugared from a
  `query`, in which case the declared one is left as the only one. A read
  model other than the one a hand-written `index` or `query` line was
  written for still gets a correct newest-first page instead of a
  sequential scan.
- **An auto-prefixed index records the name it superseded** (amended
  2026-12-01). `schema.Index` carries `AutoPrefix` — how many of its
  leading columns `query` prepended rather than the author naming them
  (2, for `service, namespace`; 0 for a hand-written `index` line, which
  never sets it). `Schema.Sort` uses it to compute `Supersedes`: the
  default name the same columns would produce without that prefix, when
  it differs from the index's actual name. `gen.go`'s `tablesSQL` renders
  `Supersedes` as a comment directly above the index's `CREATE INDEX
  CONCURRENTLY` line, naming the pre-prefix index as superseded by the
  current one. `Migrate` only ever creates what is declared and drops
  nothing it doesn't recognize, so a database migrated before the prefix
  existed keeps the pre-prefix index, orphaned; the comment is how a
  reviewer learns it is safe to drop by hand.

## Consequences

- A consumer declares the read it wants — filter columns, then an order
  column and its direction — and gets a correct, deterministically-named,
  pagination-safe index without working out the tie-breaker by hand.
- A `query` line and a hand-written `index` line naming the same columns
  (filters, order column, and `id` in the matching direction) collide
  under `schema.Validate`'s "declared twice" check, same as two
  hand-written `index` lines would — the declared columns are the only
  thing either kind of line is remembered by.
- `query` is sugar at the `schema.Index` level `Migrate` executes
  against: it builds the same `CREATE INDEX CONCURRENTLY` DDL a
  hand-written `index` line naming the same columns would, so the
  database itself never tells the two apart. But (amended 2026-12-01)
  `tables_gen.sql` and `generate --check` now do: `AutoPrefix` is set
  only by `query`, never by `index`, and drives whether `Schema.Sort`
  computes a `Supersedes` name and whether `gen.go` renders a
  superseded-index comment — so a query-declared index's generated SQL
  can differ, by design, from what a hand-written `index` line naming
  the same columns would render, and `generate --check`'s byte compare
  treats a tables_gen.sql that predates this comment as stale.
- A query with only filter columns and no real order column (e.g.
  `query (status)`) still appends an ascending `id`, which is a legal
  index but not yet validated against any particular read pattern;
  nothing in this change recommends or rejects that shape.
- (amended 2026-12-01) A consumer no longer names `service, namespace` on
  a `query` line — they are prepended automatically — and every `@table`
  entity carries a default paging index even with no `index`/`query` line
  at all, so a read model gains an extra index it did not ask for; this
  is the same tradeoff ADR 0009 already made for the primary key and the
  typed columns themselves, extended to the one list every `@table`
  entity can answer.
- (amended 2026-12-01) A declared index is no longer only a schema-side
  concern: [ADR 0005](0005-generator-is-pinned-and-checked.md)'s
  `generate --check` now reads the consumer's own hand-written source for
  a literal list read and fails when no index declared here covers it,
  naming the `query (...)` line that would — so the index a read needs
  is enforced from the read's own call site, not just reviewed by hand
  against the schema.
