# Workflow versions: upgrade, rollback and cost

The acceptance of [ADR 0022](../../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md)
(V09), run on 2026-12-26. The [guide](../../notes/workflow-versions.md) says how to deploy a version.

**Result:** what v0.223.0 left goes on under the new build as under the old handler, and after a rollback too. All
acceptance tests and both full suites pass, plain and with `-race`. A service that declares no version pays nothing that
can be measured in time, and up to 17 more allocations for each step.

**The code** is commit `d80853f55e1fd381bbc838d142784478a374fa75` with the change that adds this directory. That was not
committed yet, so each run names the git tree of all files but prose (`*.md`) and results:
`51b196e729e4d9062b4e508ffee6bf53d5fbc76c`. It was the same before and after all runs below. To compare a checkout:

```sh
sh docs/measurements/release-candidate/suite.sh --code-tree
```

## Old fixtures on the new build

[`workflow_version_fixture_test.go`](../../../internal/e2e/workflow_version_fixture_test.go) resumes the
[instance that v0.223.0 left](../../../internal/e2e/replayfixture/testdata/README.md) in an
[isolated replay](../../notes/instance-replay.md), on both stores. The old handler is the workflow as it ran in v0.223.0. The
new build carries it as version 1, beside a version 2 that decides otherwise in every look and reaction.

| Test | Shows |
| --- | --- |
| `TestWorkflowVersionUpgrade` | Equal records of commands, deadlines, effects with their keys, repairs and refused calls: while an operator redrives, resumes and finishes until the operation joins, and around each of the 7 deadlines of the fixture. For the first deploy (begins at 1) and the second (begins at 2). |
| `TestWorkflowVersionRollback` | The same over three stages, new build, old handler, new build, against a control that never left the old handler. An instance that began at 2 is held in the middle, with its version, owner and wait, gets no command, and goes on afterwards. If the middle is the first deploy, nothing is held. |

No live call was made: each replay checks that no fake was reached, and that calls were asked for and refused.
If every process begins at 2 as well, only the deliveries of new events differ, by the names of their effects.

**The tests can fail.** Each of these faults, put into a copy of the source, was found by one of them: looks
always at the current version, reactions always at the current version, deliveries from before versions not
taken for version 1, and holds never released.

**Against v0.223.0 itself.** Both sides above run on this Loom, so they do not show a change in Loom's own
dispatch rules. [`resume.sh`](../../../internal/e2e/replayfixture/testdata/resume/resume.sh) starts a client of the real
v0.223.0, one of this checkout with the old handler, and one with versions, each on a copy of the store that v0.223.0
left. They work for 5 minutes of a simulated clock from each of 7 times, with fakes that answer.

```console
$ sh internal/e2e/replayfixture/testdata/resume/resume.sh
equal: 7 times, 280 lines in each build
```

The lines are the commands, waits, approvals, agent requests, timers, effects with their keys, dead letters, repairs
and operation children that each left ([those of v0.223.0](results/resumed.txt)). This is on SQLite only, and these are not compared:

- the place in the log of new events, the provider keys that follow from it, the time of the next look, and that of a retry
  armed again: they depend on the order of goroutines or on chance;
- the pending batch: v0.223.0 never finished one on SQLite and ran it at each poll, which has been fixed since.

## Suites

A Go program connected to the server that `LOOM_TEST_PG` names just before the runs and was answered
`Live PostgreSQL 18.6`.

| Suite | Tests passed | Failed | Skipped | With subtests, passed | Skipped | Time |
| --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL | 1,071 | 0 | 7 | 4,573 | 7 | 2:49 |
| PostgreSQL, `-race` | 1,071 | 0 | 7 | 4,573 | 7 | 4:19 and 5:01 |
| SQLite | 1,071 | 0 | 7 | 3,451 | 7 | 2:12 |
| SQLite, `-race` | 1,071 | 0 | 7 | 3,451 | 7 | 4:33 |

Each is `./...`, 38 packages with tests ([counts by package](results/suites.tsv)), and its first run: none was repeated. No data race
was reported. The PostgreSQL suites also run the SQLite subtests.

```sh
export LOOM_TEST_PG=... TMPDIR=/dev/shm/...
suite=docs/measurements/release-candidate/suite.sh
sh $suite OUT/pg
LOOM_TEST_STORE=sqlite sh $suite OUT/sqlite
JOBS="root-0 root-1 root-2 root-3 root-4" sh $suite OUT/pg-race -race
JOBS="e2e-0 e2e-1 e2e-2 rest" sh $suite OUT/pg-race -race
LOOM_TEST_STORE=sqlite sh $suite OUT/sqlite-race -race
```

`suite.sh` runs what `go test ./... -count=1` runs, with the two long packages in shards, and checks that every
listed test gave a result. Its `-race` leaves out the compiler's pointer checks (`-d=checkptr=0`), which are not part of the
race detector.

The same 7 tests are skipped in each, for want of what they need. So these were **not** tested:

| Test | What it needs |
| --- | --- |
| `TestPubSubBus`, `TestPubSubPush`, `TestPubSubRedeliversWhatAnOlderBuildHandsBack` | `PUBSUB_EMULATOR_HOST` |
| `TestSeriesHypertable`, `TestSeriesCompressAndRollup` | TimescaleDB |
| `TestPodmanIntegration` | a disposable Podman service |
| `TestContainerScale` | its container harness |

### Acceptance tests of V01 to V08

Run again by name, with the command that accepted each item: `specs/loom-held-resources-check.sh`, which uses `-race` with
the pointer checks, and fails if a named test is missing or skipped, or lacks a store marked `+`. 29 of 29 passed, with
none failed or skipped ([output](results/acceptance.txt)).

| Item | Tests | On |
| --- | --- | --- |
| V01 (O12) | `TestReplayFixtureRoundTrip`, `TestReplayRefusesLiveCalls` | both stores |
| V02 (O13) | `TestWorkflowVersionSchema`, `TestWorkflowVersionStubsNameTheirVersion`, `TestCompatReportsADroppedWorkflowVersion` | no store |
| V03 (O14) | `TestWorkflowVersionMigration`, `TestWorkflowVersionLegacyInstanceIsVersionOne`, `TestWorkflowVersionFloorRefusesAnOlderLoom`, `TestWorkflowVersionUndeclaredAddsNoStatements` | both |
| V04 (O15) | `TestAnIncompatibleWorkflowIsHeld`, `TestWorkflowVersionHoldIsReleasedByAFittingBuild`, `TestWorkflowVersionHoldKeepsInput`, `TestWorkflowVersionRemovedLoopIsHeld`, `TestWorkflowVersionParentAndChild`, `TestWorkflowVersionKeepsHeldResources` | both |
| | `TestWorkflowVersionElectionIsUnchanged` | PostgreSQL |
| V05 (O16) | `TestWorkflowVersionDeliveryKeepsItsVersion`, `TestWorkflowVersionEffectInDoubtIsNotRepeated`, `TestWorkflowVersionLegacyDelivery` | both |
| V06 (O17) | `TestWorkflowVersionOperationResumesOnACompatibleBuild`, `TestWorkflowVersionUnsupportedChildHoldsTheOperation`, `TestWorkflowVersionPersonAnswersAfterDeploys` | both |
| V07 (O18) | `TestWorkflowVersionPolicyMigrationIsRecorded`, `TestWorkflowVersionPolicyMigrationRacesALook`, `TestWorkflowVersionOperationRollback`, `TestWorkflowVersionRollbackAfterPolicyMigration` | both |
| V08 (O19) | `TestWorkflowVersionMigrationIsAudited`, `TestWorkflowVersionMigrationNamesWhatIsOpen`, `TestWorkflowVersionMigrationLosesItsLease` | both |

`go vet ./...` and `go build -o /dev/null ./cmd/...` pass too.

## Cost for a service that declares no version

[`BenchmarkWorkflowVersionUndeclared`](../../../workflow_version_bench_test.go), copied into v0.223.0 and run there and here. Median
of 10 rounds of 200 iterations (lowest to highest, standard deviation as a share of the mean). The two builds took turns,
and the order changed each round.

| Benchmark | Unit | v0.223.0 | This build | Change of the median |
| --- | --- | --- | --- | --- |
| postgres/dispatch-twice | ms | 0.92 (0.87 to 0.95, 3%) | 0.91 (0.88 to 0.94, 2%) | -1% |
| postgres/look | ms | 0.64 (0.62 to 0.67, 3%) | 0.65 (0.61 to 0.69, 3%) | +1% |
| postgres/operation | ms | 4.65 (4.45 to 4.92, 3%) | 4.68 (4.59 to 4.94, 3%) | +1% |
| postgres/reaction-with-an-effect | ms | 0.53 (0.48 to 0.55, 4%) | 0.52 (0.48 to 0.60, 6%) | -1% |
| sqlite/dispatch-twice | ms | 6.73 (6.05 to 7.93, 9%) | 6.90 (5.99 to 7.57, 8%) | +2% |
| sqlite/look | ms | 6.61 (6.14 to 7.27, 5%) | 6.73 (6.06 to 7.62, 8%) | +2% |
| sqlite/operation | ms | 20.10 (19.56 to 22.45, 5%) | 20.17 (18.16 to 21.91, 5%) | +0% |
| sqlite/reaction-with-an-effect | ms | 9.02 (8.49 to 10.21, 6%) | 9.21 (8.48 to 10.03, 6%) | +2% |

**No difference in time can be seen**: each median is within 2% of the other, and each step varies by 2 to 9%. This
compares all changes since v0.223.0, not those for versions alone.
`TestWorkflowVersionUndeclaredAddsNoStatements` shows that versions add no statement.

A step allocates a little more. Medians for each iteration:

| Benchmark | v0.223.0 | This build |
| --- | --- | --- |
| postgres/dispatch-twice | 398.5 allocations, 18.4 kB | 408, 18.8 kB |
| postgres/look | 294, 15.0 kB | 296, 15.9 kB |
| postgres/operation | 2,194, 116.1 kB | 2,211, 119.1 kB |
| postgres/reaction-with-an-effect | 144, 8.9 kB | 148, 9.0 kB |
| sqlite/dispatch-twice | 435, 19.3 kB | 442, 19.6 kB |
| sqlite/look | 491, 21.7 kB | 493, 21.8 kB |
| sqlite/operation | 3,051, 189.8 kB | 3,016, 162.0 kB |
| sqlite/reaction-with-an-effect | 239, 10.8 kB | 243, 10.9 kB |

- `dispatch-twice`: the first dispatch to an instance writes its loop's row, and the second wakes it.
- `look`: one claimed look that leaves a wait.
- `operation`: a plan of two children is frozen and started, both finish, and it joins.
- `reaction-with-an-effect`: one event, with a `Once` that settles.

**Hardware:** Intel Core i9-14900HX (32 threads), 46 GiB of memory, Linux 6.18.33.1 under WSL2, Go 1.26.11. PostgreSQL 18.6 on the
same host over a Unix socket, **with `fsync` off**. SQLite on ext4, with its syncs. The load was 2 to 4
during the rounds ([each](results/bench-load.txt)).

```sh
sh docs/measurements/workflow-versions/bench.sh OUT 10
python3 docs/measurements/release-candidate/compare.py OUT
```

Raw output: [v0.223.0](results/bench-v0.223.0.txt), [this build](results/bench-candidate.txt).
