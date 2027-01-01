# The full test runs

`go test ./... -count=1`, once with `LOOM_TEST_PG` and once with `LOOM_TEST_STORE=sqlite`, is the full
run. [`suite.sh`](../measurements/release-candidate/suite.sh) runs the same tests with the two long
packages in shards, and fails if a listed test gave no result or [took far too long](#checks-against-slow-tests).

## The PostgreSQL run without the SQLite halves

Most tests have a subtest for each store, `postgres` and `sqlite`. The run with
`LOOM_TEST_STORE=sqlite` has the `sqlite` ones, and the PostgreSQL run has both. `WITHOUT_SQLITE=1`
has `suite.sh` leave them out there, with `-skip '/^(?i:sqlite)$'`:

```sh
WITHOUT_SQLITE=1 sh docs/measurements/release-candidate/suite.sh OUT/pg
LOOM_TEST_STORE=sqlite sh docs/measurements/release-candidate/suite.sh OUT/sqlite
```

Only the two together are a full run. Without the setting nothing is left out. The pattern takes the
second level of names, `sqlite` and `SQLite`. The one SQLite case that it does not reach is
`TestALocalDriverRefusesAnElection/persisted_host_mismatch/sqlite`, 0.08 s.

[`compare.sh`](../measurements/release-candidate/compare.sh) `FULL WITHOUT_SQLITE SQLITE` compares the names of
all tests and subtests that the two passed with those of a full run, and fails if one is missing. None is, against
the full run of the same code and against that of the code before: [the result](../measurements/release-candidate/results/without-sqlite.txt).

## Checks against slow tests

### No new sleep on the real clock

`TestNoNewSleepsAndNoStaleSlowTests` in `internal/architecture` fails when a test gets a new `time.Sleep`. It names the file
and line. It looks at test files, at everything in a `testdata` directory, and at packages that only tests use: those that import
`testing`, those that only such code imports, wherever they are, and internal ones that nothing imports. `graphql`, `providers/podman`
and `providers/pubsub` are for services, but only tests import them here, so the test names them in `products`. A new package
like these goes there too. A sleep in a function handed to `synctest.Test`, written there or
declared in the same file, is on the simulated clock and is fine. For any other, in this order:

1. Run the test in `synctest.Test`, or hand the code a clock.
2. Wait for a condition, with a limit and a message. Use the helper that the package has for it.
3. If it has to be real, say why, on its line or the line above:

```go
time.Sleep(50 * time.Millisecond) // real time: PostgreSQL's own timeout ends the transaction
```

A helper that is called from a simulated test but declared elsewhere is counted too, as the check cannot see that. Its comment
says so: `// real time: no, only called in a synctest bubble`.

[`sleeps.txt`](../../internal/architecture/sleeps.txt) has the sleeps that were there when the check began, by file with their number.
It only gets shorter. A number that is higher than what the file has fails too, so whoever takes out a sleep lowers it, and
takes out the line at 0. Nobody raises a number: a new sleep has a reason in the code or is not there. The check cannot see
a number and a sleep that are added together, so a reviewer looks for that.

Only `time.Sleep` is counted, and not other real waits, such as `time.After` or a ticker. Nor does the check see a sleep that
runs while the argument of `synctest.Test` is being made, in a function that is called on the spot: `synctest.Test(t, func() func(*testing.T) { time.Sleep(d); return run }())`.

### No test over 5 seconds

A top-level test may take 5 seconds. [`slow-tests.txt`](../measurements/release-candidate/slow-tests.txt) has the known slow ones,
each with a limit of its own. By its time, only a test that takes more than twice its limit fails the run. Many are slower beside the others, and
but for chance none is quicker there than on its own. So `suite.sh` runs one again on its own, after all shards, only if it took more than twice
its limit beside the others, and then only the second time counts ([`times.sh`](../measurements/release-candidate/times.sh)).
It prints a line for each test that was over its limit beside the others:

| Line | Beside the others it took | On its own it took | The run |
|---|---|---|---|
| `WARNING`, with one time | more than its limit, up to twice that | it was not run again, and the line says so | goes on, and ends with 0 if nothing else is wrong |
| `in time` | more than twice its limit | no more than its limit | goes on |
| `WARNING`, with both times | more than twice its limit | more than its limit, up to twice that | goes on, and ends with 0 if nothing else is wrong |
| `TOO SLOW` | more than twice its limit, so more than 10 s without an entry | the same | fails |
| `FAILED` | more than twice its limit | it did not pass | fails |

```
WARNING: TestWorkflowT03RiggerPlan in . took 7.88 s beside the others and was not run again on its own; its limit is 5 s
WARNING: TestResourceFaultSchedules in . took 16.9 s beside the others and 11.18 s on its own; its limit is 8 s
```

A warning is no failure, as it can be the load of the machine: other work on the server put unchanged tests up to 83 percent over
their limits on their own. The same test in the warnings of several runs has become slower: look at it. So a new test of 6 s only
warns, and whoever adds it has to see that.

A test that is skipped is judged by its time as well. One that fails beside the others fails the run anyway.

With `-race` the times are not judged, nor by a plain `go test ./...`. `TestTheTimeCheck` in `internal/architecture` tests how they are.

`go test` leaves parallel subtests out of the time of their test, and often gives it 0. So the time here is what passed from the start of
a test to its end, without the time in which it was paused itself, or the time of `go test` if that is more. Beside the others that includes
waits of its subtests for a free slot. On its own it has all slots. Times are rounded to a hundredth of a second
before they are compared, so one that is over a limit, or over twice the limit, by less than that can round down to it and pass as not over.

The limits are 1.25 times the slowest time seen, rounded up: on its own where the test was run so, else beside the others. They are
from six full runs on each store on 29 December 2026, the last two of them with this check. A test has one limit for
both stores, from the slower one. A full run on dl360, the server of the [times below](#times), on 29 December 2026, both stores at once and with a
load of 60 to 70 from other work too, took 5 min 45 s on PostgreSQL and 4 min 34 s on SQLite, of which 2 min 23 s and 1 min 37 s went to running
tests again: 20 of the 49 over their limit, and 11 of the 20.

An entry whose test no longer exists fails, in the same test in `internal/architecture`.

### Taking an entry off a list

- `sleeps.txt`: replace the sleep, then lower the number, or take out the line if it was the last one.
- `slow-tests.txt`: make the test faster, or split it with every case that it had. Run it on its own on both stores, three times. If it
  stays under 5 seconds, take out its line. If it is only faster than it was, lower the limit.

Never raise a limit so that a test passes. Find out first why it takes longer.

## Connections

Before its first test `suite.sh` asks the server how many connections it has to spare, and stops with both numbers if its
shards may open more. It holds what it needs with an advisory lock until it ends (`internal/e2e/pgroom`). To spare is what
the server allows, less all connections that are open, less all that other runs hold. What a run under way has open counts
twice, as nothing tells whose a connection is. Start two runs together, with the same database in `LOOM_TEST_PG`, before either
has opened many: a later one can be refused although there is room.

A known limit: only runs that use the same database of a server are sure to be counted together. The lock that lets one run
decide at a time is of one database. A run in another database is counted once it holds its connections, but two that start at the
same moment in different databases can both be let in, though there is room for only one. Give them the same database, or a
server with room for both. v0.223.0 has no such check at all.

`-parallel=8` keeps the need the same on every machine. The allowance is what was seen on a server that logged every connection,
and some more:

| | PostgreSQL run: seen | allowed | `LOOM_TEST_STORE=sqlite`: seen | allowed |
|---|---|---|---|---|
| root shards, the widest first | 67, 40, 20, 14, 10 | 70, 43, 23, 17, 13 | 43, the others 21 or fewer | 47, the others 25 |
| `e2e-0` to `e2e-2`, the widest first | 41, 38, 30 | 65, 49, 42 | 20, 20, 14 | 38, 25, 25 |
| `e2e-3` and `e2e-4`, which begin later | 50, 37 | 54, 45 | 49, 16 | 53, 20 |
| rest | 16 | 20 | 10 | 12 |
| all at once, when e2e had three shards | 173 | 342 | 54 | 247 |

e2e has five shards. All five beside the root shards would need more than the 600, so `e2e-3` and `e2e-4` begin when the
root shards are over, and have the connections that those held. What a full run holds is the same as with three.

Which shard is the widest changes with the tests. So with `JOBS` the first of a package, whichever it is, is allowed what the
widest is, the second what the next one is, and so on: any two root shards are allowed 113, and the two widest opened 107.

Both runs at once had 175 open, and hold 589 of the 597 that a server with `max_connections=600` has to give. The two that
hold them have a connection each, which leaves 6.

`JOBS=again` looks first which tests are left. It runs those of the root package in up to three processes, and when they are
over those of e2e, up to three at once with one test each. Any test can be in any of them, so each is allowed what the widest
shard is: together 210 at most on PostgreSQL and 141 on SQLite.

These are allowances, not a limit that is enforced on each test: one that opens far more has to raise them. A server with the
default of 100 can run one shard at a time (`JOBS`).

## Times

Seconds for each shard, both stores at once. Before is commit `cf79adab`. The server is shared and never idle, so the runs
were taken in turn, one before and one after, three times within 35 minutes. The comparison is between those,
and the times alone say little. Its 96 processors had the load in the last row; the tests use 8 for each process.

| Shard | PostgreSQL, before | after | SQLite, before | after |
|---|---|---|---|---|
| root-0 | 239 / 229 / 237 | 78 / 80 / 80 | 155 / 143 / 140 | 35 / 37 / 39 |
| root-1 | 77 / 74 / 75 | 96 / 100 / 98 | 37 / 36 / 38 | 53 / 55 / 57 |
| root-2 | 95 / 90 / 93 | 89 / 95 / 91 | 44 / 43 / 44 | 41 / 43 / 45 |
| root-3 | 100 / 96 / 99 | 87 / 91 / 88 | 62 / 60 / 61 | 52 / 54 / 56 |
| root-4 | 94 / 91 / 93 | 80 / 86 / 82 | 45 / 43 / 44 | 36 / 39 / 40 |
| e2e-0 | 106 / 103 / 106 | 98 / 103 / 98 | 86 / 84 / 85 | 91 / 95 / 92 |
| e2e-1 | 127 / 126 / 127 | 100 / 106 / 102 | 113 / 119 / 120 | 82 / 88 / 82 |
| e2e-2 | 101 / 108 / 107 | 90 / 102 / 89 | 108 / 109 / 109 | 84 / 85 / 88 |
| rest | 64 / 64 / 64 | 34 / 36 / 35 | 43 / 43 / 43 | 34 / 36 / 36 |
| all, with the build | 265 / 253 / 262 | 143 / 146 / 145 | 181 / 167 / 165 | 131 / 134 / 134 |
| load of the server | 14 to 31 / 8 to 22 / 15 to 39 | 12 to 28 / 15 to 45 / 18 to 44 | the same runs | the same runs |

After these runs only the limits in four tests of resources, and a comment, were changed. A run since then took no longer in any shard.

The ten slowest tests of the root package are dealt out over its shards first, by the list `slow` in `suite.sh`.

The table is from when e2e had three shards. With the tests of the ledger two of them did not end within the 9 minutes of a
shard under `-race`, so there are five now, and `slow_e2e` deals out their ten longest tests first.

## Tests that waited

Each checks what it did, and where the clock is simulated, at the exact time. The limit on a wait of the loop tests is
15 s, as it was, now simulated: a look that only the minute's poll brings is too late. Before the clock moves to just before a
deadline or the end of a backoff, the test checks how far ahead that is by its own number, and after it the look has 1 s.

| Test | Before | Now |
|---|---|---|
| `TestResourceFaultSchedules`, `TestResourceFaultSchedulesReplaySafe` (were in `TestResourceEndingRecovery`) | After each simulated kill the dead controller went on trying to record its answer for 5 s of real time. | Its error is one that ends those tries at once. The schedules and their names are the same. |
| `TestResourceEndingRecovery`, "a crash after the stop" and "a crash before the last release lands"; `TestResourceReleaseDuringStart`, "a crash after the late arrival was stopped" | As above. | As above. |
| `TestAProvenRefusalSurvivesALostCommit`, "only for the try it is of" | The commit was lost for 5 s. | The answer is refused once, by the same kill. |
| `TestResourceObservationLoss`, "subscriptions" | A call that hangs ended within 7 s of real time. | It has not ended a millisecond before the limit of 5 s on the simulated clock, and has at it. Each of the four calls still has to end within 7 s of real time from its start, the steps of the clock included. |
| The same, "shutdown while reconnecting" and "superseded" | Three tries came within 20 s. The controller was watched for 2 s. | Exactly three tries in 3 s of simulated time. The same 2 s, simulated. |
| `TestABackwardStoreClockDoesNotStallResources`, "an abandoned claim" | With the lease shortened to 0.2 s, taken over after at least 4 s and within 20 s. | With the same lease, not taken over a millisecond before 5.2 s of simulated time, and taken over within a second after it. |
| The same, "a holder that still works" | The claim was bounded to between a minute and two. A hint at the runner's start could arrive after the answer and fail the test. | It is bounded to exactly 65 s, a number of the test's own. The runner's start is over before the answer. |
| `TestALoopThatKeepsActingWithoutProgressIsBackedOff`, `TestALoopThatTakesADifferentStepEachLookIsNotBackedOff`, `TestLoopBacksOffAndCountsFailures`, `TestLoopParksPastTheFailureLimit`, `TestALoopKeepsItsDeclaredDeadline`, `TestWaitExpiredCallsItsLoop` | The loop's polls and waits took real time, 15 s at most for each. | The same checks and the same limits on the simulated clock. `TestLoopBacksOffAndCountsFailures`, `TestALoopKeepsItsDeclaredDeadline` and `TestWaitExpiredCallsItsLoop` also check the exact length of each backoff and deadline that they wait for, and that nothing has happened a millisecond before it is over. |
| `TestResourceCLI`; runbook "Manual resolution" | 15 s passed until an operator was asked, 2 minutes at most. | The start is moved back once, by its limit of a minute. That minute counts towards the same 2 minutes. Also checked: nobody is asked before. |
| Runbook "Stale claim" | 20 s passed until the claim of a dead controller ran out, 2 minutes at most. | The claim's end is moved back by 65 s, which count towards the same 2 minutes. Also checked: it is not taken over while it is live. |

## Tests that wait in real time

- `TestAProvenRefusalSurvivesALostCommit`, two cases: the limit on the tries, `resourceClaimMargin`, is a real
  one in the product. They run beside each other.
- `TestAnOldBuildCannotLeaveAHold`: PostgreSQL's own timeout ends the transaction. Its cases run beside each other.
- Runbook "Unknown outcome": the driver call has a real limit, `resourceCallTimeout`.
- `TestDismissRacesARedrive`: a lease is renewed in real time while a call goes on.
- `TestAHandedOverLeaseIsWhole`: somebody holds a row for 3 s, by the clock of PostgreSQL, from which the lease counts. Its two stores
  run beside each other.
- `TestAWatchedExitWakesTheLoop`, `TestResourcesOnRealTime`: whole controllers on real time are their subject.
- `TestSchedulesKeepTicking`: the ticks are PostgreSQL's `now()`.

The other tests of 5 s and more are at work and do not wait. Tests of loops that wait for less than 5 s are as they were,
as each would save little: `TestLoopLooksAtEveryLiveInstance`, `TestAParentIsToldItsChildIsParkedAndRestartsIt`,
`TestApprovalTakesItsDeadlineAction`, `TestAParentIsToldItsChildFinishedOrItsWaitExpired`,
`TestAnAgentThatNeverAnswersExpires` and `TestEveryCallsAFunctionOnAnInterval`, about 4 s each.

## A test that is random

`TestLedgerLaws` has new cases in every run, and prints the seed that makes them again. If it fails, the output has a shorter case to
keep: [how](../measurements/ledger.md#if-a-law-breaks). On dl360 each of its parts takes about 5 s, and about a minute on SQLite with `-race`. Both
stores together had 23 connections open at once with `-parallel=8`. `LOOM_LAWS_FOR=2m` makes it go on for longer.

## A test that was wrong

`TestTimerBacklogsTakeTurnsForTheSlots` failed about once in 16 runs. It counted how many commands of each of three
instances had run, and allowed a difference of three. With two slots, one slow fire lets the other two take turns on the
other slot, which is right. One of 0.3 s was enough to fail it.

It still counts the commands that ran for each instance, with the same limit, but now has the fires end in the order in
which they began, so that no slow machine can upset it. At the end each instance has run all of its commands, once. It also
checks each start: an instance whose fire has just ended may not start again while another was already waiting.

A second case keeps a fire slow, and allows the one exception. A and B fire, and C waits. B ends and C starts; C ends and B
starts; now A ends. A starts, though C was waiting, as C has had a turn since A's last. The runner gives a free slot to the
instance whose last start is the longest ago. A fire never goes on with its own backlog meanwhile (`handOver`).
