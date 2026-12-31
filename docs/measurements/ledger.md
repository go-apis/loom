# What a ledger costs, and what it withstands

- [What a transfer costs](#what-a-transfer-costs), next to an aggregate that keeps a balance, and [a service without a ledger](#a-service-without-a-ledger).
- [A process that is killed](#a-process-that-is-killed) at any point of a post or a step.
- [Beside v0.223.0, and back](#beside-v02230-and-back).
- [Breaking the laws on purpose](#breaking-the-laws-on-purpose), and [the longer runs](#longer-runs) of the random test.

## What a transfer costs

`BenchmarkLedger` posts transfers that settle at once, from accounts with a minimum of 0. The other side is what a service writes without a ledger:
an aggregate for each account that folds its balance and refuses to go below zero, with a snapshot every 50 events, and one dispatch with a command for the
payer and one for the receiver. There are 1,000 accounts. "One busy account" pays everything, and "many" pay in turn. Each cell is the median of
three rounds in transfers per second, with the lowest and the highest.

| Store | Payers | Callers | Ledger | Aggregate |
|---|---|---|---|---|
| PostgreSQL | one busy account | 1 | 671 (630 to 792) | 741 (389 to 783) |
| PostgreSQL | one busy account | 8 | **775** (695 to 824) | 304 (296 to 330) |
| PostgreSQL | many | 1 | 806 (347 to 830) | 622 (424 to 655) |
| PostgreSQL | many | 8 | 702 (538 to 741) | **1,478** (965 to 1,772) |
| SQLite | one busy account | 1 | 1,159 (893 to 1,266) | 1,380 (882 to 1,885) |
| SQLite | one busy account | 8 | 693 (648 to 806) | 877 (746 to 1,065) |
| SQLite | many | 1 | 1,020 (978 to 1,092) | 1,849 (1,270 to 2,376) |
| SQLite | many | 8 | 746 (648 to 804) | 1,351 (806 to 1,353) |

`BenchmarkLedgerComesBack` has 1,000 payments of one payer that fail, or that had settled and come back, reported by 8 callers at once:

| Store | 1,000 payments that | Ledger | Aggregate |
|---|---|---|---|
| PostgreSQL | failed | **722** (702 to 862) | 324 (279 to 382) |
| PostgreSQL | were returned | **822** (790 to 937) | 300 (274 to 311) |
| SQLite | failed | 745 (647 to 787) | 807 (694 to 962) |
| SQLite | were returned | 746 (607 to 852) | 878 (694 to 962) |

- **A busy account does not slow the ledger down.** All its transfers wait in one queue, whoever pays. On PostgreSQL callers of a busy aggregate conflict on its version and
  try again, so 8 of them do less than one, and the ledger does about 2.5 times as much. 1,000 failed payments take it 1.4 seconds there.
- **The same queue is the limit with many accounts.** 8 callers post no more than one does. Aggregates of different accounts only wait for each other's commit,
  and reach twice as much on PostgreSQL. On SQLite, which has one writer anyway, the ledger has 55% of the aggregate's rate with many accounts and about 80% to 90% with one.
- For that a transfer writes more: two entries for the statements, two balances that are read without folding, and a check that the id is free. The aggregate has none of
  these, and its receiver would have to ask for itself whether a payment was there before.

After each benchmark the ledger is verified, and the balances of the aggregates are added up. Both were right each time.

### A service without a ledger

The same dispatches in the last commit before there were ledgers (`cf79ada`) and now, in turns, in microseconds. Each is the median of ten rounds of 3,000 dispatches, with the lowest and the highest.

| Benchmark | Before | Now | Change |
|---|---|---|---|
| Dispatch, SQLite, 1 caller | 200 (179 to 230) | 195 (166 to 265) | -3% |
| Dispatch, SQLite, 4 callers | 228 (179 to 329) | 233 (220 to 254) | +2% |
| Dispatch, PostgreSQL, 1 caller | 286 (248 to 467) | 284 (246 to 429) | 0% |
| Dispatch, PostgreSQL, 4 callers | 175 (163 to 259) | 175 (168 to 252) | 0% |
| Dispatch of the generated service, PostgreSQL | 292 (260 to 418) | 302 (266 to 343) | +4% |

No change is larger than what one build differs from itself between two rounds. A dispatch has 2 allocations more, 186 instead of 184 on SQLite and 169 instead of 167 on PostgreSQL.
It sends no statement more: `TestLawStatements` counts them in every run of the tests.

### How it was measured

On 30 December 2026 on dl360 (Xeon Platinum 8160, 96 processors, shared) with 8 processors for Go, PostgreSQL 18.6 on a Unix socket, and both stores in memory (`/dev/shm`, PostgreSQL without `fsync`). So
what a disk takes to commit is not in it. It is one commit for a transfer on either side. Both sides take turns within a round. The load of the machine was 25 to 74 during the transfers, the most in the third round, and 27 to 32 during the
comparison of the builds. The output, with the load, is in [`ledger/results`](ledger/results).

```sh
export LOOM_TEST_PG="host=localhost user=postgres sslmode=disable" # a disposable server
sh docs/measurements/ledger/bench.sh ledger 3    # 5 minutes
sh docs/measurements/ledger/bench.sh without 10  # 3 minutes, and the builds
go test -run '^$' -bench '^BenchmarkLedger$/^postgres$' -benchtime 1000x .  # one part of it
```

## A process that is killed

The tests `TestLedgerCrash…` post a transfer, post one that settles at once, settle, fail, time out and return one, and fail and replace one in a single
dispatch, on both stores. Each first counts the statements of the dispatch, 21 to 45 with those that begin and commit. Then a
child process does the same and is stopped before the first statement, another one before the second, and so on, and one after the commit. The
test ends each with SIGKILL, so nothing in it can tidy up. A new process looks at the store, dispatches the same again, and verifies the ledgers.

- Killed before the commit, nothing of the step is left. Killed after it, all of it is: the event, both entries, both balances and the yearly totals.
- The repeat then ends as if nobody had been killed, and the log has each step once.
- `verify` finds no difference, and the store is what the [model](#breaking-the-laws-on-purpose) of the laws says.

With the totals written in a transaction of their own, as one of the breaks below has it, the tests fail and name law 6.

```sh
go test -count=1 -run '^TestLedgerCrash' .
```

The server and the disk stay up. What a power failure leaves is a matter of the store's own settings, and the same as for any event.

## Beside v0.223.0, and back

`TestLedgerOverlap` does this in every run of the tests, with a build that has no ledger in place of the old one, and with release numbers 7, 8 and 9. On 30 December
2026 it was done with the real v0.223.0 too, on both stores, each in processes of its own ([output](ledger/overlap.txt)):

1. Release 7 is v0.223.0 and at work. Release 8 has the ledger, migrates 20 times and works beside it. On PostgreSQL v0.223.0 made 10,886 dispatches in
   those 15 seconds. None failed, and the longest took 150 ms.
2. Before the first transfer, v0.223.0 migrates, starts and works again.
3. Release 8 posts a transfer. From then on v0.223.0 does not start, and says why:

   ```text
   books release 7 cannot start: the store holds PayoutsPending, first written by release 8 — a build older than release 8 does not know every event stored. Start release 8 or newer
   ```

4. Release 9 settles the transfer. Release 8 starts again and works, and `verify` finds nothing.

Step 4 did not work before this was tested: release 9 was the first to write `PayoutsSettled`, so the floor of that event refused release 8, which knows it. Now it
gets the number of release 8, as `recordLedgerFloor` in `floor.go` decides. [ADR 0013](../adr/0013-an-event-type-has-a-release-floor.md#the-rule) has the rule for a deployment.

On 31 December 2026 the same script ran with v0.225.1 as release 7, with the same outcome on both stores: beside 20 migrations and release 8 it made 8,643 dispatches on PostgreSQL in 15 seconds, and none failed. (The
script calls the old build v0.223.0 whatever it is.)

The floor is checked when a process starts. One of v0.223.0 that already runs when the first transfer is posted goes on, so end the rollout before you post.

```sh
mkdir -p /tmp/overlap/v0223 /tmp/overlap/run
git archive v0.223.0 | tar -x -C /tmp/overlap/v0223
mkdir -p /tmp/overlap/v0223/docs/measurements/ledger/testdata
cp -r docs/measurements/ledger/testdata/overlap /tmp/overlap/v0223/docs/measurements/ledger/testdata/
(cd /tmp/overlap/v0223 && go build -tags v0223 -o /tmp/overlap/old ./docs/measurements/ledger/testdata/overlap)
go build -o /tmp/overlap/new ./docs/measurements/ledger/testdata/overlap
PG="host=localhost user=postgres sslmode=disable" sh docs/measurements/ledger/overlap.sh /tmp/overlap/old /tmp/overlap/new /tmp/overlap/run sqlite postgres
```

## Breaking the laws on purpose

`TestLedgerLaws` tries to break [the laws of a ledger](../../specs/loom-ledger-laws.md) at random: with transfers, steps, returns,
replacements, repeats, calls that overlap, crashes and reads, on PostgreSQL with three clients, on SQLite, and in the
ledger in memory that `loomtest` has. What must be true is said by `internal/ledgerlaws`, a small model that is written from the laws
and imports nothing of Loom. This shows that the test watches each law.

### The breaks

`go run ./internal/ledgerlaws/breaks -runs 5` breaks the ledger's code in one place, runs the random part of the test five times with new
seeds, and goes on with the next place. No file of the repository is changed. "Named as" is the law of the shortest case in each run. One
break can break several laws: a second return under the same id is law 2, and may also be more than was paid. What goes wrong among calls that overlap is law 10,
until the shorter case shows it without the overlap. "Cases" and "time" are
what the slowest of the five runs needed until its first part had found the break. A normal run has 10 cases in each of four parts.

| Law | The break | Store | Runs that found it | Named as law | Cases before it, at most | Time to it, at most |
|---|---|---|---|---|---|---|
| 1 | a failure is not taken from the receiver's balance | postgres | 5 of 5 | 1, 10 | 0 | 243ms |
| 1 | a failure is not taken from the receiver's balance | sqlite | 5 of 5 | 1, 10 | 0 | 789ms |
| 1 | a failure is not taken from the receiver's balance | memory | 5 of 5 | 1 | 0 | 6ms |
| 2 | the same return moves money again | postgres | 5 of 5 | 2, 10, 5 | 0 | 234ms |
| 2 | the same return moves money again | sqlite | 5 of 5 | 2, 5 | 1 | 887ms |
| 2 | the same return moves money again | memory | 5 of 5 | 5, 2 | 0 | 19ms |
| 2 | the same id with other content is answered as the same transfer | postgres | 5 of 5 | 2 | 0 | 296ms |
| 2 | the same id with other content is answered as the same transfer | sqlite | 5 of 5 | 2, 6 | 1 | 859ms |
| 2 | the same id with other content is answered as the same transfer | memory | 5 of 5 | 2 | 0 | 20ms |
| 3 | a transfer that failed can still settle | postgres | 5 of 5 | 3, 10 | 1 | 583ms |
| 3 | a transfer that failed can still settle | sqlite | 5 of 5 | 10, 3 | 1 | 719ms |
| 3 | a transfer that failed can still settle | memory | 5 of 5 | 3 | 2 | 111ms |
| 3 | one more comes back than was paid | postgres | 5 of 5 | 3 | 5 | 1.533s |
| 3 | one more comes back than was paid | sqlite | 5 of 5 | 3 | 7 | 2.397s |
| 3 | one more comes back than was paid | memory | 5 of 5 | 3 | 5 | 142ms |
| 4 | a transfer may leave one less than the minimum | postgres | 5 of 5 | 4 | 1 | 442ms |
| 4 | a transfer may leave one less than the minimum | sqlite | 5 of 5 | 4 | 0 | 820ms |
| 4 | a transfer may leave one less than the minimum | memory | 5 of 5 | 4 | 2 | 66ms |
| 5 | a return is refused if the receiver has spent the money | postgres | 5 of 5 | 5 | 0 | 181ms |
| 5 | a return is refused if the receiver has spent the money | sqlite | 5 of 5 | 5, 3 | 0 | 694ms |
| 5 | a return is refused if the receiver has spent the money | memory | 5 of 5 | 5, 3 | 0 | 14ms |
| 6 | the totals are written in a transaction of their own | postgres | 5 of 5 | 6 | 2 | 583ms |
| 6 | what a dispatch did before it was refused is committed | postgres | 5 of 5 | 1, 6 | 0 | 95ms |
| 6 | what a dispatch did before it was refused is committed | sqlite | 5 of 5 | 1, 6 | 0 | 369ms |
| 6 | what a dispatch did before it was refused is kept | memory | 5 of 5 | 6 | 0 | 11ms |
| 7 | a later step changes the date of the entries before it | postgres | 5 of 5 | 7 | 0 | 111ms |
| 7 | a later step changes the date of the entries before it | sqlite | 5 of 5 | 7 | 0 | 476ms |
| 8 | a total has the year in UTC and not in its time zone | postgres | 5 of 5 | 8 | 2 | 647ms |
| 8 | a total has the year in UTC and not in its time zone | sqlite | 5 of 5 | 8 | 1 | 795ms |
| 8 | what came back is taken off the year in which it came back | postgres | 5 of 5 | 8 | 2 | 584ms |
| 8 | what came back is taken off the year in which it came back | sqlite | 5 of 5 | 8 | 2 | 1.277s |
| 8 | a total has the year in UTC and not in its time zone | memory | 5 of 5 | 8 | 3 | 61ms |
| 9 | a second replacement is not refused | postgres | 5 of 5 | 9 | 2 | 656ms |
| 9 | a second replacement is not refused | sqlite | 5 of 5 | 9 | 0 | 851ms |
| 9 | a replacement that came back in part does not count | postgres | 5 of 5 | 9 | 4 | 2.346s |
| 9 | a replacement that came back in part does not count | sqlite | 5 of 5 | 9 | 1 | 1.229s |
| 9 | a second replacement is not refused | memory | 5 of 5 | 9 | 1 | 15ms |
| 10 | a command decides before it has the log lock | postgres | 5 of 5 | 10 | 1 | 890ms |
| 10 | a transaction does not take the lock of the store as it begins | sqlite | 5 of 5 | 10 | 0 | 765ms |
| 11 | each append asks whether the service has a ledger | postgres | 5 of 5 | 11 | 0 | 154ms |
| 11 | each append asks whether the service has a ledger | sqlite | 5 of 5 | 11 | 0 | 555ms |
| 11 | a deletion asks for the ledgers, whatever it removed | postgres | 5 of 5 | 11 | 1 | 496ms |

Law 6 has a break of its own on PostgreSQL, and law 10 one on each store, as the two keep others out in different ways. The ledger in memory
has one caller and no crashes, so it has no break for laws 7, 10 and 11. `TestBreaks` fails if a law has no break any more, or if the
code of one was changed so that the break no longer fits.

Three cases that the test runs each time are in `testdata/ledgerlaws`. Two are breaks that it found by itself. `delete_beside.txt`: beside
another service's ledger, `DeleteStream` of a service without one sent two statements more (law 11). `total_too_large.txt`: see [the longer runs](#longer-runs) (law 8).

### If a law breaks

The test prints its seed in any case. If a law breaks, it names the law, says what was answered and what the log got, and prints the shortest case that it
found within 20 seconds. This is one from the break "a second replacement is not refused":

```text
# law 9, A payment is replaced once
instant Cash Give
2061-12-31T11:20:47Z c0 post eu Cash t3 Give maker2 hand2 12 "USD"
2061-12-31T12:07:55Z c0 return eu Cash t3 r5 12
2061-12-31T15:13:38Z c0 post eu Cash t4 Give maker2 hand2 1 "USD" replaces=t3
2061-12-31T15:13:38Z c0 post eu Cash t5 Give maker2 hand2 1 "USD" replaces=t3
```

In a file of `testdata/ledgerlaws` it is a test of its own, on every store. `internal/ledgerlaws/case.go` describes the language.

| Variable | What it does |
|---|---|
| `LOOM_LAWS_SEED=798610490407` | makes the same cases again, with the same answers |
| `LOOM_LAWS_FOR=20m` | goes on with new cases for so long, in each part |
| `LOOM_LAWS_SHRINK=5m` | looks for so long for a shorter case |

### Longer runs

On 30 December 2026 on dl360 (96 processors, shared), with `LOOM_LAWS_FOR=20m`, so 20 minutes for each of the four parts that run side by side. No law broke.

| Store | Cases | Moves | Seed |
|---|---|---|---|
| PostgreSQL, three clients | 15,219 | 424,931 | 700571212365 |
| SQLite | 21,809 | 610,540 | 721529483584 |
| in memory | 244,378 | 6,634,485 | 700571212365 |

```sh
LOOM_LAWS_FOR=20m go test -timeout 40m -v -run '^TestLedgerLaws$/^(postgres|memory)$' .
LOOM_LAWS_FOR=20m LOOM_TEST_STORE=sqlite go test -timeout 40m -v -run '^TestLedgerLaws$/^sqlite$' .
```

What the runs before these found:

- **In the ledger that `loomtest` keeps in memory**, a yearly total past 64 bits came out as a negative number. It is an error now. The case is kept as `total_too_large.txt`.
  A store refuses the transfer that would do that.
- **In the test itself**, two faults that stopped earlier runs of 20 minutes. If all calls that waited for a lock ended at once, because their process was killed, the test on PostgreSQL waited for 25
  seconds and called that law 10 (seed 204444169023). `TestLawTurnsEndTogether` has it now. And it took the 5,000th file of SQLite, `file5000.db`, for a wrong timeout in the settings (`TestLawFileNames`).

### What it does not try

- **Timeouts of transfers**, as a case has no poller. `TestLedgerTimeout` has those.
- **U+0000 in a text on PostgreSQL**, which has no such character in JSON. A command with one is refused there and leaves nothing
  (`TestLedgerSteps/postgres/a_text_with_U+0000`). SQLite keeps it, and the random cases have it there.
- **An idempotency key on SQLite.** Loom forgets it there after 7 microseconds instead of 7 days, with or without a ledger, and did so before there were ledgers.
