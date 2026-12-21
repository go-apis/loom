---
title: "ADR 0014 — list reads page by cursor with an id tie-breaker"
status: accepted
date: 2026-11-14
summary: tableListSQL and docsListSQL drop OFFSET and page by keyset instead — ORDER BY now always tie-breaks on id, and Query gains After *Cursor (built from the previous page's last Row via Row.Cursor); a client walks pages by feeding each page's last row's cursor into the next Query, which visits every row exactly once no matter how many rows tie on the order column, a guarantee OFFSET pagination never had; the gateway's lists take `after` (a row's opaque `cursor`) in place of `offset`, which they no longer accept.
---

# ADR 0014 — list reads page by cursor with an id tie-breaker

## Context

`QueryEntities` and `QueryRecords` paged with `ORDER BY <col> LIMIT
<n> OFFSET <m>` (`docsListSQL` in `query.go`, `tableListSQL` in
`table.go`). `<col>` defaults to `updated_at` and is not unique: many
rows can share the same value, most easily right after a bulk write that
touches them all in the same instant (a backfill, a migration, a batch
import) or simply by landing in the same wall-clock millisecond under
load.

`OFFSET` only counts rows past the start of the result set; it does not
remember which rows a previous page already returned. When two
separately-planned queries (page 1 and page 2) order a tied column, the
server is free to break the tie differently each time — nothing commits
it to one order across two queries, only within a single query's plan.
A row that lands on the losing side of that coin flip twice is skipped
forever; one that lands on the winning side twice is returned twice. An
incident on 2026-10-17 traced exactly this: an admin list view's pages,
read with `OFFSET`, disagreed with the total row count after a bulk
update left a block of rows with identical `updated_at` values straddling
a page boundary — some never appeared on any page, others appeared on
two.

## Decision

- **`ORDER BY` always tie-breaks on `id`.** Both builders now emit
  `ORDER BY <col> <dir>, id <dir>` — `id` is the primary key of every
  table either path reads (`loom_t_<service>_<entity>`, `loom_entities`,
  `loom_records`), so pairing it with `<col>` makes the order total: two
  rows are never interchangeable, tied or not. A NOT-NULL order column
  (the default `updated_at`, or a custom field with `Query.OrderNotNull`
  set) carries no `NULLS` clause at all — there is no `NULL` to place.
  A nullable column without `OrderNotNull` adds `NULLS LAST` only when
  `<dir>` is `DESC`, to override Postgres's default `NULLS FIRST` for a
  descending sort; ascending already defaults to `NULLS LAST`, so that
  direction needs no explicit clause.
- **`Query.Offset` is gone; `Query.After *Cursor` replaces it.** A
  `Cursor` is `{Value string, Null bool, ID string}` — the order
  column's value (as text, bound the same untyped way a `Filter`'s value
  already is, so the column's own type drives the comparison) and `id`
  of a page's boundary row. `Row` gained a `Cursor(orderBy string)
  (Cursor, error)` method that builds one from a returned row for the
  same `OrderBy` the page was read with (`""` and `"updated_at"` both
  mean the `updated_at` column; a custom field reads its value out of
  `Row.Data`, so it needs a `Fields` that did not narrow the field out).
  Setting `q.After` to the previous page's last row's cursor and
  re-running the same query (same `Namespace`/`Filters`/`OrderBy`) reads
  the next page.
- **The keyset `WHERE` predicate (`keysetFilter`, `query.go`) replaces
  `OFFSET` entirely — no list read emits `OFFSET` any more.** Its shape
  depends on whether the order column can hold `NULL`:
  - **A NOT-NULL order column** — the default `updated_at` (every row
    carries one), or a custom `OrderBy` field with `Query.OrderNotNull`
    set — gets the plain row-value comparison
    `(<col>, id) <cmp> ($v, $id)`, `<cmp>` being `<` for a descending
    order and `>` for ascending. There is no `IS NULL OR` arm and the
    paired `ORDER BY` carries no `NULLS LAST`: with no `NULL` ever in
    play, both would be dead weight, and the row-value form lets a
    matching `(filter columns…, <col>, id)` index serve the whole
    predicate as an `Index Cond` instead of a `Filter` — the plan no
    longer rescans and re-filters every row the index already placed
    in order, so a late page costs the same buffer reads as an early
    one instead of growing with the offset the old plan had to walk
    past. Setting `OrderNotNull` on a column that can in fact be `NULL`
    silently drops those rows past the first page, since a `NULL`
    neither sorts nor compares the way this predicate assumes.
  - **A nullable order column without `OrderNotNull`** keeps the
    original form: for a non-null cursor value it is
    `(<col> IS NULL OR <col> <cmp> $v OR (<col> = $v AND id <cmp> $id))`;
    the `<col> IS NULL` arm keeps every page landing the NULLS-LAST rows
    after every non-null one, matching the `NULLS LAST` `ORDER BY` this
    pairs with. A cursor whose own value was `NULL` (`Cursor.Null`)
    compares only `id`, since it is already within the trailing NULL
    group.

  Either form names the exact row set that sorts strictly after the
  cursor in the same total order the query's own `ORDER BY` produces, so
  it can never skip or repeat a row regardless of how many rows tie —
  proven by `TestQueryEntitiesCursorPagesEveryRowOnce`
  (`internal/e2e/pagination_test.go`): 250 rows forced to one identical
  `updated_at`, read back over three `Limit=100` pages by feeding each
  page's last cursor into the next, union exactly the 250 ids, each
  exactly once; and by `keyset_rowcmp_pg_test.go`, which pages 10,000
  rows with repeated `updated_at` 100 at a time over a matching
  `(status, updated_at, id)` index and checks a late page's `EXPLAIN
  (ANALYZE, BUFFERS)` plan directly.
- **The HTTP list endpoints (`GET /entities/{name}`, `GET
  /records/{name}`) take `after_id` (plus `after_value`, or
  `after_null=1` for a NULL-valued boundary) instead of `offset`**
  (`queryFromURL`, `api_codec.go`) — the same three fields a `Cursor` carries,
  since URL query params have no natural way to carry a struct.
- **The gateway's lists take `after` and each row carries its
  `cursor`** (`listArgs`, `queryFromArgs`, `rowDocs` in
  `graphql/lists.go`). `after: String` is the `cursor` of the last row
  of the previous page of the same list, with the same order and filters.
  A cursor is opaque: the order column's value, whether it was null, and
  the id, encoded. Every row type has a nullable `cursor` field, set on
  the rows of a list for the order it was read in and null on a single
  read. A narrowed read keeps the order column among the fields it
  fetches, since the cursor is built from it. `offset` is gone from the
  list arguments: a query that passes it is refused by the schema, where
  silently answering page 1 would have looked like a short list.
  Series lists, which are ordered by time and ranged with `since` and
  `until`, keep `offset`.

## Consequences

- A list read page is read exactly once per row across however many
  pages a caller walks, even when the order column ties across a page
  boundary — the OFFSET-era failure mode this ADR fixes is now
  structurally impossible, not just less likely.
- Paging a NOT-NULL order column (the default `updated_at`, or a custom
  field with `OrderNotNull` set) against a matching
  `(filter columns…, <col>, id)` index costs about the same shared
  buffer reads on a late page as on an early one: the row-value
  predicate is served entirely as an `Index Cond`, instead of an
  `Index Cond` (or scan) followed by a `Filter` that re-walks and
  discards every row the index already placed before the cursor.
- `tableListSQL`'s and `docsListSQL`'s unit tests
  (`table_unit_test.go`) assert the new shape directly: no `OFFSET` in
  any emitted SQL, `ORDER BY` always carrying the `id` tie-break, the
  keyset predicate appearing only once `Query.After` is set, and — for
  the default order column, or a custom one with `OrderNotNull` — the
  row-value comparison shape with no `IS NULL OR` and no `NULLS`
  clause.
- A caller that only ever reads page 1 (`After` nil) sees no behavior
  change beyond the `ORDER BY` clause itself now naming `id` — the
  `LIMIT` and row contents are identical to before.
- A GraphQL query that passes `offset` to a list no longer validates:
  the client moves to `after`. Queries that only pass `limit` are
  unaffected. The emitted SDL and OpenAPI say the same.
- A caller building its own `Cursor` for a custom `OrderBy` field needs
  that field in the page's `Fields` (or `Fields` left nil) — `Row.Cursor`
  reads the value out of `Row.Data`, which a narrowed read that left the
  field out does not carry; it returns an error rather than a wrong
  cursor in that case.
