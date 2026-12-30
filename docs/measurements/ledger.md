# Breaking the laws of a ledger on purpose

`TestLedgerLaws` tries to break [the laws of a ledger](../../specs/loom-ledger-laws.md) at random: with transfers, steps, returns,
replacements, repeats, calls that overlap, crashes and reads, on PostgreSQL with three clients, on SQLite, and in the
ledger in memory that `loomtest` has. What must be true is said by `internal/ledgerlaws`, a small model that is written from the laws
and imports nothing of Loom. This page shows that the test watches each law.

## The breaks

`go run ./internal/ledgerlaws/breaks -runs 5` breaks the ledger's code in one place, runs the random part of the test five times with new
seeds, and goes on with the next place. No file of the repository is changed. "Named as" is the law of the shortest case in each run. One
break can break several laws: a second return under the same id is law 2, and may also be more than was paid. "Cases" and "time" are
what the slowest of the five runs needed until its first part had found the break. A normal run has 10 cases in each of four parts.

| Law | The break | Store | Runs that found it | Named as law | Cases before it, at most | Time to it, at most |
|---|---|---|---|---|---|---|
| 1 | a failure is not taken from the receiver's balance | postgres | 5 of 5 | 1 | 0 | 408ms |
| 1 | a failure is not taken from the receiver's balance | sqlite | 5 of 5 | 1 | 1 | 956ms |
| 1 | a failure is not taken from the receiver's balance | memory | 5 of 5 | 1 | 1 | 29ms |
| 2 | the same return moves money again | postgres | 5 of 5 | 2, 10, 5 | 1 | 1.133s |
| 2 | the same return moves money again | sqlite | 5 of 5 | 2, 10, 5 | 2 | 1.785s |
| 2 | the same return moves money again | memory | 5 of 5 | 2, 5 | 2 | 81ms |
| 2 | the same id with other content is answered as the same transfer | postgres | 5 of 5 | 2 | 1 | 1.024s |
| 2 | the same id with other content is answered as the same transfer | sqlite | 5 of 5 | 2 | 0 | 548ms |
| 2 | the same id with other content is answered as the same transfer | memory | 5 of 5 | 2 | 0 | 46ms |
| 3 | a transfer that failed can still settle | postgres | 5 of 5 | 3 | 1 | 1.495s |
| 3 | a transfer that failed can still settle | sqlite | 5 of 5 | 3 | 1 | 932ms |
| 3 | a transfer that failed can still settle | memory | 5 of 5 | 3 | 8 | 175ms |
| 3 | one more comes back than was paid | postgres | 5 of 5 | 3 | 3 | 3.145s |
| 3 | one more comes back than was paid | sqlite | 5 of 5 | 3 | 3 | 2.029s |
| 3 | one more comes back than was paid | memory | 5 of 5 | 3 | 2 | 135ms |
| 4 | a transfer may leave one less than the minimum | postgres | 5 of 5 | 4 | 1 | 1.328s |
| 4 | a transfer may leave one less than the minimum | sqlite | 5 of 5 | 4 | 2 | 1.207s |
| 4 | a transfer may leave one less than the minimum | memory | 5 of 5 | 4 | 2 | 48ms |
| 5 | a return is refused if the receiver has spent the money | postgres | 5 of 5 | 5, 3 | 0 | 388ms |
| 5 | a return is refused if the receiver has spent the money | sqlite | 5 of 5 | 5, 4, 3 | 0 | 807ms |
| 5 | a return is refused if the receiver has spent the money | memory | 5 of 5 | 5, 4 | 0 | 13ms |
| 6 | the totals are written in a transaction of their own | postgres | 5 of 5 | 6, 8 | 1 | 1.84s |
| 6 | what a dispatch did before it was refused is committed | postgres | 5 of 5 | 6, 1 | 0 | 213ms |
| 6 | what a dispatch did before it was refused is committed | sqlite | 5 of 5 | 6, 1 | 0 | 567ms |
| 6 | what a dispatch did before it was refused is kept | memory | 5 of 5 | 6 | 1 | 30ms |
| 7 | a later step changes the date of the entries before it | postgres | 5 of 5 | 7 | 0 | 372ms |
| 7 | a later step changes the date of the entries before it | sqlite | 5 of 5 | 7 | 0 | 743ms |
| 8 | a total has the year in UTC and not in its time zone | postgres | 5 of 5 | 8 | 3 | 2.043s |
| 8 | a total has the year in UTC and not in its time zone | sqlite | 5 of 5 | 8 | 1 | 830ms |
| 8 | what came back is taken off the year in which it came back | postgres | 5 of 5 | 8 | 3 | 2.699s |
| 8 | what came back is taken off the year in which it came back | sqlite | 5 of 5 | 8 | 0 | 934ms |
| 8 | a total has the year in UTC and not in its time zone | memory | 5 of 5 | 8 | 2 | 190ms |
| 9 | a second replacement is not refused | postgres | 5 of 5 | 9 | 0 | 1.555s |
| 9 | a second replacement is not refused | sqlite | 5 of 5 | 9 | 0 | 663ms |
| 9 | a replacement that came back in part does not count | postgres | 5 of 5 | 9 | 4 | 2.823s |
| 9 | a replacement that came back in part does not count | sqlite | 5 of 5 | 9 | 3 | 3.542s |
| 9 | a second replacement is not refused | memory | 5 of 5 | 9 | 0 | 12ms |
| 10 | a command decides before it has the log lock | postgres | 5 of 5 | 9 | 1 | 669ms |
| 10 | a transaction does not take the lock of the store as it begins | sqlite | 5 of 5 | 10 | 0 | 386ms |
| 11 | each append asks whether the service has a ledger | postgres | 5 of 5 | 11 | 0 | 272ms |
| 11 | each append asks whether the service has a ledger | sqlite | 5 of 5 | 11 | 0 | 885ms |
| 11 | a deletion asks for the ledgers, whatever it removed | postgres | 5 of 5 | 11 | 1 | 1.384s |

Law 6 has a break of its own on PostgreSQL, and law 10 one on each store, as the two keep others out in different ways. The ledger in memory
has one caller and no crashes, so it has no break for laws 7, 10 and 11. `TestBreaks` fails if a law has no break any more, or if the
code of one was changed so that the break no longer fits.

Two cases that the test runs each time are in `testdata/ledgerlaws`. `delete_beside.txt` is a break that it found by itself: beside
another service's ledger, `DeleteStream` of a service without one sent two statements more (law 11).

## If a law breaks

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

## Longer runs

On 30 December 2026 on dl360 (96 processors, shared), with `LOOM_LAWS_FOR=2m`. No law broke.

| Store | Cases | Moves | Seed |
|---|---|---|---|
| PostgreSQL, three clients | 1,049 | 29,542 | 343944020109 |
| SQLite | 1,463 | 40,472 | 21982208245 |
| in memory | 16,426 | 445,290 | 21982208245 |

A run of 20 minutes on each store has not been made yet.

## What it does not try

- **Timeouts of transfers**, as a case has no poller. `TestLedgerTimeout` has those.
- **U+0000 in a text on PostgreSQL**, which has no such character in JSON. A command with one is refused there and leaves nothing
  (`TestLedgerSteps/postgres/a_text_with_U+0000`). SQLite keeps it, and the random cases have it there.
- **An idempotency key on SQLite.** Loom forgets it there after 7 microseconds instead of 7 days, with or without a ledger, and did so before there were ledgers.
