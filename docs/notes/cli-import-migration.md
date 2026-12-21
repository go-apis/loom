# AI migration guide: Loom operator CLI imports

**Breaking change:** in this tree the old top-level `*cli` packages have
moved under `cli/` without compatibility wrappers. Applications pinned to
v0.185.0 still use the old paths. This guide does not authorize a dependency
upgrade. [Package layout](package-layout.md).

## For agents updating an application

1. Work from the application's Go module. Check `go list -m -json github.com/go-apis/loom`
   for its version and any local replacement. Check the selected module's
   `Dir` (or vendored source) for the **destination packages** below. If it
   still has only the old paths, **stop**. Do not guess a release, add a local
   `replace`, or run `go get ...@latest` to force the change.
2. Find exact Go imports, including tests, build-tagged files, tools and other
   modules in the workspace. If there are none, no Go edits are needed. Check
   project-owned generator templates, documentation and CI package selectors
   separately. Do not edit a module cache or generated files by hand.
3. Change just the import paths. Keep existing explicit aliases. For imports
   that were unaliased, use the old local name as an explicit alias as shown
   below. This avoids rewriting selectors and avoids namespace collisions.
   Only include packages already in use.

| Old import under `github.com/go-apis/loom/` | New suffix and package name | Command name (unchanged) |
| --- | --- | --- |
| `diagnosticscli` | `cli/diagnostics` → `diagnostics` | `diagnostics` |
| `migratecli` | `cli/migrate` → `migrate` | `migrate` |
| `recoverycli` | `cli/recovery` → `recovery` | `check-recovery` |
| `replayverifycli` | `cli/replay` → `replay` | `verify-replay` |
| `shadowcli` | `cli/shadow` → `shadow` | `shadow-projection` |
| `timetravelcli` | `cli/timetravel` → `timetravel` | `time-travel` |

```go
import (
    diagnosticscli "github.com/go-apis/loom/cli/diagnostics"
    migratecli "github.com/go-apis/loom/cli/migrate"
    recoverycli "github.com/go-apis/loom/cli/recovery"
    replayverifycli "github.com/go-apis/loom/cli/replay"
    shadowcli "github.com/go-apis/loom/cli/shadow"
    timetravelcli "github.com/go-apis/loom/cli/timetravel"
)
```

For example, `migratecli.Run(ctx, client, args, out)` remains unchanged.
`recoverycli.Run(ctx, cfg, args, in, out)` still returns an **integer exit
code**; do not convert it to an error or supply the application's live client.
All other runners take a `*loom.Client` and return `error`. Keep existing
command registration, flags, output handling and confirmation requirements.
The module root, `github.com/go-apis/loom/cmd/loom`, generated registries and
`Client.Migrate` do not move. There is no umbrella `cli.Run` in this tree.

Check for old **paths**, not old aliases:

```sh
git grep -nE 'github\.com/go-apis/loom/(diagnosticscli|migratecli|recoverycli|replayverifycli|shadowcli|timetravelcli)([^[:alnum:]_]|$)' -- '*.go' '*.tmpl' '*.sh' '*.yml' '*.yaml'
```

No matches is expected after migration (`git grep` exits 1). Format only
changed Go files, then run `go build ./...`, `go test -run '^$' ./...` and the
application's normal tests with its test configuration. Include any operator
build tags used in CI. Repeat per Go module. Confirm help and read-only
inspection still work. **Never run migration apply or restore against a live
database to verify an import change.** Review the diff for unrelated dependency
updates. Report the selected Loom version, files changed and tests skipped.

## Why alias the imports?

In Loom's own `internal/e2e/series_rollup_test.go`, a bare `migrate` import
collides with `func migrate` in `generation_test.go` in the same test package.
The explicit `migratecli` alias in the example avoids this; keeping the old
identifier does not depend on an old package being available.
