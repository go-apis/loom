# Loom — move to another key-encryption key without downtime
worker: claude
model: claude-opus-5-6
reviewer: codex
reviewer-model: gpt-6.3-astra
check-models: off
parallel: 1
rounds: 3
worker-minutes: 90
check-timeout-s: 1200
checks-first: no
worker-mcp: none
reviewer-mcp: none
protected: specs/loom-key-move*, specs/loom-ledger*, specs/loom-operability*, specs/loom-held-resources*, specs/loom-mesh*, docs/adr/0021-*, .github/**
protected-strict: true

Template only. Starts after v0.224.0 is released, on a branch of its own from `main`. Harn commits
locally; no publishing, merging, tagging or production infrastructure. Follow AGENTS.md and
docs/architecture/overview.md.

Why: a service wraps its data keys with one key, and wants another, such as a KMS key in the region
where it now runs. `loom rewrap` changes the rows, but a running service holds one key only.
So after a rewrap it cannot open a stream that it has not cached.

The safe sequence. No instance may meet a data key that it cannot open, and each step can be taken back:
1. Make the new key and give the service the right to encrypt and decrypt with it.
2. Deploy with the old key first and the new one second. New data keys still go under the old
   one, and every instance can now open both.
3. When no instance of before step 2 is left: deploy with the new key first and the old one second.
4. When no instance of before step 3 is left: `loom rewrap`, with `--dry-run` first. Then `--dry-run`
   once more: it must find nothing under the old key.
5. Deploy with the new key alone. After some time disable the old key, and do not destroy it yet.
Step 2 is needed: if the new key went first at once, an instance that still has the old one alone
could not open what its neighbour just wrote, nor could any after a rollback. To go back from step 4
or 5, deploy with both keys again.

Out of scope: sealing fields again (data keys stay), versions within one KMS key (KMS does that), a
column that says which key wrapped a row (a trial tells it), and any service's own wiring.

Write the failing test first. Checks use specs/loom-held-resources-check.sh: a + prefix requires
`postgres` and `sqlite` subtests, and LOOM_TEST_PG must be a disposable PostgreSQL. It runs only the
tests it names, so run the full suites on both stores yourself before you finish, with
docs/measurements/release-candidate/suite.sh. No test calls a real KMS or waits for the real
clock. Nothing that works with v0.224.0 may stop working. Each item updates CHANGELOG.md
under "Unreleased" and the docs that it changes.

## K01 Open data keys with more than one key
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestMultiKeys' . && go test ./providers/gkms/... -count=1 && go vet ./... && git diff --check
files: *.go, providers/gkms/**, docs/**, README.md, CHANGELOG.md
pass-env: LOOM_TEST_PG

### Requirements
1. `loom.MultiKeys(primary, older...)` is a `KeyWrapper` over any mix of wrappers, `LocalKeys` and `gkms.Keys` among them. It wraps with the primary only.
2. It unwraps with the primary, then with each older one in order, and answers the first success. If none opens the data key, the error joins what each said.
3. A refusal because the key is the wrong one goes on to the next wrapper. A passing failure (unavailable, deadline, quota, a canceled context) does not: it is returned as it is, so that the caller tries again and nothing takes it for damaged data. How a wrapper tells the two apart is documented for wrappers that others write, and one that does not tell still works.
4. `gkms.NewMulti(ctx, primary, older...)` does this for KMS key names, so that a service can fill it from a list in its settings. It refuses an empty name and one given twice, and closes every client that it opened, also when a later one fails. Its tests use a fake KMS that answers with the status codes that Cloud KMS documents.
5. A caller's slice is never changed, and each older wrapper is given the bytes as they were stored.

## K02 Rewrap in pages, again and dry
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestRewrap' . ./internal/e2e && go test ./cmd/loom/... -count=1 && go vet ./... && git diff --check
needs: K01
files: *.go, cmd/loom/**, internal/**, docs/**, README.md, CHANGELOG.md
pass-env: LOOM_TEST_PG

### Requirements
1. A row that the target already opens as its own is passed over and not written, so that a second run changes only what came since. When both wrappers open a row, such as a `MultiKeys` on either side, the row counts as under the old key; say in the docs which wrappers to give.
2. Rows are read in pages by primary key, and memory does not grow with their number. A page always moves on, also when its rows are erased meanwhile. A row that is made behind the page during the run is found by the next run, and the docs say so.
3. `--dry-run` counts the rows under each wrapper and changes nothing. The answer and the command report: rewrapped, already on the target, gone meanwhile, failed.
4. It stops at the first failure, says which row by its IDs and keeps the rows that are done. It never prints a key.
5. A write happens only over the key that was read: a stream that was shredded is not brought back, and a key made since is not overwritten. What F07 of the release fixes promises still holds.
6. It works on both stores, and the command takes a SQLite file too. The existing `loom.Rewrap` keeps its signature.

## K03 Prove the move and explain it
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestKeyMove' ./internal/e2e && go vet ./... && git diff --check
needs: K02
files: *.go, cmd/loom/**, internal/**, docs/**, README.md, DESIGN.md, CHANGELOG.md
pass-env: LOOM_TEST_PG

### Requirements
1. A test on both stores walks the whole sequence with two clients at a time, the one of the step before and the one of this step. Each writes new sealed streams and reads those that the other wrote and has not cached. No read fails at any step, nor after a step is taken back.
2. During the rewrap a client keeps reading streams it has not cached and makes new ones. A second run reports only the rows made since. Then a client with the new key alone reads everything.
3. A test shows why step 2 is there: without it a client with the old key alone fails on a stream that its neighbour made.
4. The README, the command's help, the comment on `Rewrap` and a runbook in `docs/notes` give the sequence above, with how to go back at each step, and what the calls to KMS cost. Nothing says any more that a rewrap alone is safe while services run.
