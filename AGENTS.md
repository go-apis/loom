# Agent instructions for go-apis/loom

Start with the [architecture map](docs/architecture/overview.md) for lifecycle and package boundaries.

- Smoke-testing a new `cmd/<name>` with `go run ./cmd/<name>` or
  `go build ./cmd/<name>` (no `-o`) leaves a compiled binary named
  `<name>` sitting in the repo root or the package directory; this repo
  has no `.gitignore`, so a stray binary lands in the next commit. Build
  with `go build -o /dev/null ./cmd/...` when smoke-testing, or add a
  `.gitignore` entry for the binary's name, before committing.

## Read-only diagnostics

Use a trusted installed `loom diagnostics --dir PROJECT` for offline schema
inspection. Use the bound client's report for live evidence. Check the report
version and each required measurement before claiming readiness. Treat next
steps as suggestions for an operator. See [the diagnostics contract](docs/notes/diagnostics.md).

## Tests

- Do not wait on the real clock without a reason: use `testing/synctest`, or hand the code a clock.
- Wait for a condition, with a limit and a message, and not for a while.
- Keep a test under 5 seconds. Split a longer one, with every case it had.
- Do not do the same work twice for two stores.
- Repeat a test that depends on timing or order, with `-race` too.
- See a new test fail on broken code.
- Never loosen a limit only to make a test pass.
- Two checks catch new sleeps and slow tests: [how they work](docs/notes/test-suites.md#checks-against-slow-tests).

## Validation and merging

- Codex (or the coding agent making the change) runs tests and checks
  locally and reports the commands and results in the PR. Signed node
  attestations and GitHub PR CI are not merge prerequisites.
- For fixes, add and run a failing regression before changing production
  code. Validate the final implementation with both declared suites:
  `go test ./... -count=1` against a live PostgreSQL test database, and
  `LOOM_TEST_STORE=sqlite go test ./... -count=1` for SQLite. Set
  `LOOM_TEST_PG` to the test server's DSN and verify it is reachable so
  PostgreSQL coverage does not silently skip.
- Run `go vet ./...`, `go build -o /dev/null ./cmd/...`, and
  `git diff --check`. Run relevant `-race` checks for concurrency/storage
  changes and benchmarks for performance changes.
- Report failed, skipped, or unavailable checks honestly; do not invent
  passing check statuses or attestations. If a needed check cannot run,
  explain the blocker and get the maintainer's approval before merging.
- Merge only with maintainer authorization. Do not add a GitHub PR CI gate
  as a replacement for node validation. Existing push-to-main CI and
  automatic release tagging stay unchanged unless explicitly requested.
