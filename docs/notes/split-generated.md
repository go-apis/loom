# Reducing generated merge conflicts

If two branches add `Cart @table` and `Order @table` in different parts of
`shop.loom`, Git can merge the schema but still conflict on the shared
`shop_types_gen.go` and `tables_gen.sql`. To isolate those additions, set:

```yaml
# loom.yml
split_generated: true
```

The Go equivalent is `gen.Config{SplitGenerated: true, ...}` (supply the
usual project fields). Use the same configuration for `gen.Generate`,
`gen.Render` and `gen.Check`.

| Addition | Generated files under `loomgen/` |
| --- | --- |
| `entity Cart @table` | `entity_cart_types_gen.go`, `table_cart_gen.sql` |
| `entity Order @table` | `entity_order_types_gen.go`, `table_order_gen.sql` |
| `series Visit` | `series_visit_types_gen.go`, `series_visit_gen.sql` |

Each enum, named type, shared or unowned event, entity, series and setting
gets its own `<kind>_<snake_name>_types_gen.go`, including its registrations.
Events owned by one aggregate or record stay with their owner. Each table
(including an aggregate mirror) keeps its indexes together. Series keep
partition and policy notes. Only the organization changes: `Client.Migrate`
uses the compiled registry, not these SQL review artifacts.

## Two features extending one enum

Use Loom's existing `+=` syntax in separate feature files. For example,
with `schema: schema/` and `split_generated: true`:

```text
// schema/00-shop.loom
service shop
enum Status { pending approved }
setting status: Status @default(pending)

// schema/archive.loom (first branch)
enum Status += { archived }

// schema/reject.loom (second branch)
enum Status += { rejected }
```

Each branch adds just its schema file and an extension Go file named like
`enum_status_ext_archive_<id>_gen.go`. The stable suffix distinguishes
matching basenames in different subdirectories. Blocks for one enum in
one file share an output. Its home, validators and settings do not need to
be rewritten. `StatusArchived` and `StatusRejected` are typed constants;
`Status.Valid()` recognizes both. The registry and the setting list the
home values first and then the extension values in source order. Combined
schema exports such as OpenAPI and GraphQL still describe the whole enum.

Pin the updated generator and regenerate **once before branching**, even
if already on split output. This updates the shared `loom_gen.go` support,
enum homes and enum-backed settings. The default grouped layout is unchanged.
Schema artifacts without source metadata have the combined values only.

Two edits to the same source file can still overlap. Reusing a value is a
schema error and two names mapping to the same Go constant are rejected in
split mode. Always run `go tool loom generate --check` and the service tests
after merging, even if Git reports no conflicts. For existing conflicts,
see [the generated conflict resolver](merge-generated.md).

## Roll out in one mechanical commit

1. Pin a Loom generator that supports the option in development and CI.
   Older binaries can ignore unknown YAML keys and regroup output.
2. Update scripts that expect `tables_gen.sql` to review `*_gen.sql` instead.
   Start with a clean working tree. Set the option and run `loom generate`
   from the service root, then `loom generate --check` and `go test ./...`.
3. Review additions **and deletions**. Loom removes obsolete generated files
   with its header, not user stubs. A destination without the Loom header
   blocks generation; relocate handwritten content rather than deleting it.
   Commit the configuration and regenerated output together. Rebase open
   branches on that commit and regenerate from the merged schema.
4. To revert, remove the option and regenerate. The default still groups
   shared models by source file and uses one SQL file.

This trades more files for smaller diffs. Edits to the same declaration,
changes to shared interfaces, event ownership changes, dependencies such as
folds, and names that normalize alike can still overlap. Colliding stems
receive deterministic numeric suffixes. Resolve source and handwritten
conflicts first, then regenerate and check; do not configure Git to silently
discard one branch's generated changes.

For a shared schema (for example `schema: ../shared`), the extension key
is relative to the service directory, not the shell's working directory.
Run `loom generate` once after upgrading if you use shared extensions;
commit the renamed outputs and removals together. Generating from a parent
with `--dir service` and checking from inside the service now agree.
