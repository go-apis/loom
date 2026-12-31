# The committed replay fixtures

The first three files were made by the code of **v0.223.0**, the release before replay
existed. The first two hold the same moment of the same workflow:

- `release.v0.223.0.sqlite.gz` is the whole SQLite store that v0.223.0 left.
- `release.v0.223.0.json` is the instance fixture of `Release`, captured from
  that store. v0.223.0 cannot capture: this repository's `CaptureFixture` read
  it, without migrating the store. `TestReplayFixtureMadeByV0223` captures it
  again and fails if the file differs.
- `release.v0.223.0.postgres.sql.gz` is a PostgreSQL store that v0.223.0 left
  after another run of that workflow, as SQL: the DDL that its `Migrate` ran, then
  every row. `TestReplayLeavesAUsedStoreAlone` uses it.

The data is invented. There is no customer in it.

`release.v0.225.1.sqlite.gz` and `release.v0.225.1.postgres.sql.gz` are the stores that **v0.225.1** left after the same workflow.
`TestMigrateApplyBringsALedger` upgrades them, and those of v0.223.0. Nothing replays them.

## How they were made

From the root of the repository, with the tag `v0.223.0` present:

```sh
sh internal/e2e/replayfixture/testdata/make/make.sh
```

It extracts v0.223.0 with `git archive` into a temporary directory, copies the
workflow (`../scenario.go`) and `make/*_test.go` beside it, and runs the workflow
there. Then it captures the store with this checkout.

All times come from a simulated clock, that of a `testing/synctest` bubble. It
is set to 2026-03-02T09:00:00Z before the client is made, and the work is done at
09:00:00.9. The capture is dated 09:05:00.

Event IDs, tokens and the nonces of sealed fields are random, so a new run gives
equal content but not equal bytes. Commit the first two files together.

The PostgreSQL store is made on its own, on the server that `LOOM_TEST_PG` names:

```sh
sh internal/e2e/replayfixture/testdata/make/make.sh postgres
```

PostgreSQL has its own clock, so the times in it are those of the run.

The stores of a later release are made by its tag. Their times are those of the run too:

```sh
LOOM_FIXTURE_OF=v0.225.1 sh internal/e2e/replayfixture/testdata/make/make.sh
LOOM_FIXTURE_OF=v0.225.1 sh internal/e2e/replayfixture/testdata/make/make.sh postgres
```

`../scenario.go` must keep compiling against v0.223.0: use no newer API in it. A
fixture of a later release belongs beside these, not in their place.

## v0.223.0 against this checkout

`sh internal/e2e/replayfixture/testdata/resume/resume.sh` resumes the store in v0.223.0 itself and in this
checkout, and fails if what they leave differs
([results](../../../../docs/measurements/workflow-versions/README.md)). It takes under a minute, and is not part of
the tests, since it needs the tag.

## What is in them

| | |
| --- | --- |
| Open wait | `customer`, until 5 March 09:00; `bake` of the child, until 4 March 21:00 |
| Open approval | `ship`, until 4 March 09:00 |
| Timers | the command `Note` at 3 March 21:00, and the durable retry of `invoicing` |
| Supervised child | `Step`, with its own loop row |
| Effects in doubt | `audit` (`Do`, the process died in the call) and `announce` (`OnceReconciled`, the answer was lost), which is also a dead letter |
| Settled effects | `charge` and `hold` |
| Open operation plan | `B`: `compile` finished, `unit` running, `soak` paused by an operator |
| Repair | of the rejected plan `A`, with finding `F1`, replaced by `B` |
| Also | an open agent request, a running held resource, an unhandled message, a stored plan, a pending batch, unpublished events, a snapshot, a setting, a sealed field and its wrapped key |

The store also holds a second `Release`, which the fixture must not contain.
