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
