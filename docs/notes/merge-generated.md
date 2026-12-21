# Resolve generated Git conflicts

Use the project's pinned Loom tool in a trusted Git checkout, from the
service root (or pass `--dir SERVICE` to both commands). This works during
merges, rebases and cherry-picks. Nothing is installed as a merge driver.

```sh
go tool loom merge --check
# Resolve the .loom, loom.yml and handwritten conflicts yourself.
# Keep both intended additions, then stage the resolved sources, for example:
git add -- schema/status.loom
go tool loom merge --resolve-generated
git diff --cached
go tool loom merge --check
go tool loom generate --check
go test ./...
```

`--check` is read-only. It lists unmerged paths under this service and exits
nonzero if any remain. With no conflicts it checks for stale or missing
generated outputs. It does not replace the unindexed-read checks in
`generate --check`, a build, or tests.

`--resolve-generated` is explicit permission to **replace and stage** the
conflicting generated files, not a request to combine lines. It uses the
working tree's schema and normal generation settings. Stage generation inputs
first, including Go constructors used by wire. Repair requires service-local
schema inputs and rejects symlinked inputs, ignored or unstaged `.loom` files
and untracked or modified wire constructors. Keep the checkout
idle during repair. The command does not commit, continue a rebase, edit
stubs, or run database migrations.

Only paths unmerged in Git, present in the current render, and carrying
Loom's header both on disk and in every available Git stage are eligible.
This includes generated Go, wire and SQL outputs. Handwritten conflicts,
invalid schemas (including duplicate enum values), missing targets, obsolete
paths, symlinks or drift outside the conflicts require manual attention.
Review any local edits before regenerating. If a file is no longer supposed
to exist, resolve its deletion explicitly in Git. The command never deletes
orphan files. For conflicts outside this service, run from the corresponding
service directory.

Validation runs before writing. Files are replaced individually, then
checked against a fresh render before a single path-limited `git add`.
A filesystem or Git failure can leave unstaged work; inspect `git status`
and retry after correcting the problem. With no conflicts and a current
render, both commands succeed without writing.
