---
title: Laws — Ledgers
kind: spec
status: approved
summary: What must always hold for a ledger, in sentences that a test can try to break. An item is done when its laws hold, and a review sends it back only with a test that breaks one.
---

# Laws — Ledgers

Approved by the owner on 30 December 2026, laws 8 and 9 by name. [The design](loom-ledger.md) says how it works. This page says what must never be false.

## The laws

1. **Money only moves.** In each unit the balances of all accounts add up to zero, after every step.
2. **A transfer counts once.** The same transfer or return, asked for again, moves nothing more. The same id with other content is refused.
3. **Only the steps in the picture happen.** Pending becomes settled or failed. Only what has settled can come back, and never more than was paid.
4. **A minimum holds.** No new transfer takes an account below its minimum, however many ask at the same moment.
5. **What has happened outside is always recorded.** No minimum stops a settlement, a failure or a return that law 3 allows.
6. **All or nothing.** After a refusal, an error or a crash at any moment, a dispatch has left all of its steps, balances and totals, or none.
7. **History stays.** No step is changed or deleted, and every balance equals what its steps add up to.
8. **A yearly total is right or says that it is not ready.** It equals what counted into the account in that year, in the declared time zone, less what later failed or
   came back. What came back is taken off the year in which it was counted.
9. **A payment is replaced once.** A second transfer that replaces the same one is refused, unless the first replacement failed or came back in full.
10. **Turns do not matter.** Transfers that run at the same time, in one process or in several, end as they would one after another in some order.
11. **Nobody else notices.** A service without a ledger behaves as it did before, and sends no more statements to its store.

## Where they hold

- Dates from 1900 to 2200, every time zone of the IANA list, and text that is valid UTF-8.
- Amounts from 1 of the smallest part, as long as no sum passes half of what 64 bits hold.
- Both stores: PostgreSQL with several processes, and SQLite with one.
- Tables that only Loom writes. Finding and repairing damage is the work of `loom ledger verify` and `loom ledger rebuild`.

Outside of this a transfer may be refused, with any error. It must still not break laws 1, 2, 6 and 7.

## How they are used

1. A test makes random transfers, steps, repeats, overlaps and crashes on both stores, and compares each result with a small model that only knows the laws. When one breaks, it
   prints the shortest case that it found, which can be run again.
2. The reviewer reads each item once in full. It sends the item back only for a test that breaks a law, or that shows something the last release did better. After a fix it checks
   only that fix.
3. Everything else that the reviewer finds goes on a list for later.
4. Each proven break stays as a test. If no law covers it, the owner is asked for a new one.
5. Only the owner changes this page.
