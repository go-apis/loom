# Loom — ledgers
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
protected: specs/loom-ledger*, specs/loom-operability*, specs/loom-held-resources*, specs/loom-mesh*, docs/adr/0021-*, .github/**
protected-strict: true

Template only. Starts after v0.224.0 is released, on a branch of its own from `main`. Harn commits
locally; no publishing, merging, tagging or production infrastructure. Follow AGENTS.md,
docs/architecture/overview.md and specs/loom-ledger.md, which says what is wanted and why.
Where the spec cannot be kept, stop and say so; do not change it.

What it is for first: credits (instant transfers, a minimum of 0), then
payouts (pending, settled, returned). Money is lost by the rare case, so each item names what
happens when two callers overlap, a caller repeats itself, and a process dies in the middle.

Lessons from earlier reviews. Check your change against each before you finish:
prove that you own a row in the statement that changes it; lock first, then read; put a rule in
the function that does the thing, not in its callers, and search for every other place it applies;
"I could not look" is not "it is gone"; a loop over pages must make progress on each page; a
cancelled statement may still take effect; do not weaken a test, name the exact exception; run
the evidence again after the last change to the code.

Write the failing test first, on both stores. Checks use specs/loom-held-resources-check.sh: a +
prefix requires `postgres` and `sqlite` subtests, and LOOM_TEST_PG must be a disposable PostgreSQL.
It runs only the tests it names, so run the full suites on both stores yourself before you
finish, with docs/measurements/release-candidate/suite.sh. Tests use the simulated clock where time
matters. The migration is additive, safe to repeat, and safe while v0.224.0 still runs on the
same database. A service without a ledger sends no more statements than before. Each item updates
CHANGELOG.md under "Unreleased" and the docs that it changes.

## L01 Declare a ledger in the schema
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestLedgerSchema' . ./internal/e2e ./sdl ./gen ./schema ./cmd/loom && go vet ./... && git diff --check
files: **
pass-env: LOOM_TEST_PG

### Requirements
1. `ledger`, `unit`, `account` and `transfer` parse, format and round-trip as section 2 of the spec shows, in the JSON artifacts, the graph, the generated skill and `loom adopt` as well.
2. Every refusal listed in section 2 names the file and line, and has a test.
3. `loom generate` writes one file for each ledger: typed account references, a command for each transfer, the commands for the later steps, and the four events. A schema without a ledger generates the same bytes as before.
4. An ADR records the decision of section 5: a transfer is a stream, and balances are written with it.

## L02 Post a transfer
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestLedgerPost +TestLedgerPostTogether' . ./internal/e2e && go vet ./... && git diff --check
needs: L01
files: **
pass-env: LOOM_TEST_PG

### Requirements
1. Posting writes the event, both entries and both balances in one transaction, on both stores. Pending and instant follow the table of section 1.
2. The log lock is taken before anything is read that the command decides on; then the event is appended; then balance rows are changed by adding in the database, in the order of their keys. A test with many callers at once on accounts that have no row yet ends with the exact sum. One with crossing pairs of accounts has no deadlock.
3. A minimum is checked by the statement that changes the row, also for the first debit of an account that has no row. Of many callers that together ask for more than there is, exactly those succeed that fit. The others get `InsufficientError` and leave nothing behind.
4. The same `TransferID` with the same content does nothing, also at the same moment. With other content it is `TransferMismatchError`.
5. A command from a policy joins the transaction of its event: a refusal rolls back both. A dispatch of several transfers does all or none.
6. An amount of zero or below and a missing unit are refused. A sum that does not fit 64 bits in any counter is refused on both stores and leaves nothing behind; on SQLite no counter ever becomes a float. New transfers stop at half of the range, so a fail, a timeout and a return always fit.
7. The store keeps the declaration as section 2 says. A build that declares another unit or scale after the first transfer does not start. Two builds with and without `min` on one PostgreSQL database both obey the stored minimum.

## L03 Settle, fail and return
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestLedgerSteps +TestLedgerReturns' . ./internal/e2e && go vet ./... && git diff --check
needs: L02
files: **
pass-env: LOOM_TEST_PG

### Requirements
1. Each step follows the table and the picture of section 1. Every other order is `TransferStateError` and changes nothing.
2. The same step again does nothing. Settle and fail at the same moment: one wins, the other is told. This holds with two processes on PostgreSQL, and with two clients and a restart on SQLite.
3. Returns may be several, each with its `ReturnID`, and never more in all than was settled. The same `ReturnID` later does nothing, also after further steps.
4. No limit refuses a settle, a fail or a return. An account that ends below its minimum is listed as overdrawn until it is not.
5. `At` may lie in the past, also before the step that came earlier: section 3 says from when it then counts. The reported date and the date of recording are both kept. `replaces` is kept, and must name a transfer of the same ledger that failed or was returned in full.

## L04 Do not let a transfer wait unseen
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestLedgerTimeout +TestLedgerPending' . ./internal/e2e && go vet ./... && git diff --check
needs: L03
files: **
pass-env: LOOM_TEST_PG

### Requirements
1. With `timeout`, a transfer that is still pending fails with the reason `timed_out`, once, also after a restart or a change of leader. The time counts from when Loom recorded the transfer, not from `At`. A settle that comes first wins.
2. Without it, a transfer waits for ever. `Client.PendingTransfers` lists those older than a given age, paged, and a gauge counts them by ledger and transfer.

## L05 Read balances and statements
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestLedgerRead +TestLedgerLateFacts' . ./internal/e2e && go vet ./... && git diff --check
needs: L03
files: **
pass-env: LOOM_TEST_PG

### Requirements
1. `Balance`, `BalanceAt` and `Statement` answer as section 4 says. A handler or policy can look up a balance and a transfer in the transaction that is under way, also with a pool of the smallest size that Loom allows.
2. A statement is paged in the order of recording and shows each step once, with both dates, also when a step with an old date arrives between two pages.
3. A step that is recorded late changes `BalanceAt` for the dates after it happened, and `RecordedBy` gives the answer as it was known then. No date shows less than nothing on its way in, also with dates of steps in the wrong order.

## L06 Serve ledgers
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestLedgerGateway' . ./internal/e2e ./graphql ./mcp ./cli/... && go vet ./... && git diff --check
needs: L05, L12
files: **
pass-env: LOOM_TEST_PG

### Requirements
1. REST, GraphQL and MCP serve balance, statement, transfer and yearly total under `@role` and `@allow`. A caller who may not read an account learns nothing of it, not even from an error.
2. Commands are closed to outside callers unless the schema opens them. Typed refusals reach the caller as codes. Amounts and balances travel as strings of digits on every surface: 9007199254740993 arrives as itself, and 10.9 is refused.
3. The console and the ops surface show balances, pending and overdrawn.

## L07 Prove the balances
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestLedgerVerify' . ./internal/e2e ./cli/... ./cmd/loom && go vet ./... && git diff --check
needs: L05, L12
files: **
pass-env: LOOM_TEST_PG

### Requirements
1. `loom ledger verify` compares the log, each entry, each balance and each yearly total in one snapshot, and checks that the balances of each unit add up to zero. It reads only, keeps its memory bounded, runs beside a busy service without a false alarm, and ends with an error if anything differs, also if an entry is wrong and the balance is right.
2. `loom ledger rebuild` writes them again as section 5 says, on request only. A test damages each table, repairs it while transfers go on, and stops the repair in the middle. One gives an account too high a balance: a transfer that only this balance allows is refused while the account is held.

## L08 Fit the rest of Loom
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestLedgerLifecycle' . ./internal/e2e ./cli/... ./loomtest && go vet ./... && git diff --check
needs: L05, L12
files: **
pass-env: LOOM_TEST_PG

### Requirements
1. `DeleteStream` and its preview refuse an id that a transfer has, also one that is posted at the same moment. `Reset` leaves neither events without balances nor balances without events, also while transfers are posted. Projection rebuilds, retention, archiving, snapshots, `Reset`, shredding, export, replay, fork and instance capture each do what section 5 says, or refuse plainly. A table in the ADR lists every one of them with its answer and its test.
2. `loomtest` can post, step and read a ledger without a store of its own. A plan of a ledger's command leaves nothing of the ledger behind, takes no log lock on PostgreSQL, and its policies see the balances that it worked out.
3. A ledger, a record and policies between them in both directions: every order of locks is either safe, or is refused or retried as Loom does today without a ledger. The ADR says which.

## L09 Measure and break it
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestLedgerCrash +TestLedgerOverlap' . ./internal/e2e && go vet ./... && git diff --check
needs: L04, L06, L07, L08, L11, L12
files: **
pass-env: LOOM_TEST_PG

### Requirements
1. A process that is killed at each point of a post and of each step leaves all of it or nothing, and a repeat ends right. Then `verify` finds nothing.
2. The migration runs beside a v0.224.0 that is at work, and a rollback to it works until the first transfer. After that Loom's release floor stops v0.224.0 with an error that names the ledger's event, and a rollback to a build with the ledger works. Both are tested with release numbers.
3. docs/measurements/ledger.md gives transfers per second on both stores for one busy account and for many, and 1,000 failed or returned payments of one payer, with the commands. It is compared with an aggregate of the same shape. A service without a ledger is as fast as before.

## L10 Explain it
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestLedgerExample' . ./internal/e2e ./cmd/loom && go vet ./... && git diff --check
needs: L09
files: **
pass-env: LOOM_TEST_PG

### Requirements
1. The billing example uses a ledger in place of its `LedgerEntry` record, with a payment that waits, settles and comes back.
2. docs/features.md and a note say when to use a ledger, a record or an aggregate, how to bring in old balances with their dates, and what to do with an overdrawn account or a pending transfer. The spec's section 6 is there as limits.
3. An integration test shaped like a credits service shows section 7: posting beside the old balance, a history import that overlaps with it, stops and starts again, two clawbacks in one dispatch, and the later `min: 0`. One shaped like a payouts service shows each line of the table in section 8.
4. README.md and DESIGN.md no longer say that a `record` is the way to keep a ledger.

## L11 Record an event's floor only when it is committed
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestAFloorSurvivesARollback' . ./internal/e2e && go vet ./... && git diff --check
files: **
pass-env: LOOM_TEST_PG

A fault of Loom since v0.101.0, found while the ledger was planned. `recordFloors` (floor.go) takes an
insert that wrote no row as proof that the floor is committed. If one dispatch appends the same new
event type twice, the second insert meets the row of its own transaction. If that dispatch is then rolled back,
this client never records the floor, and an older build can start that should not.

### Requirements
1. A client remembers a floor only once a transaction that wrote or saw it has committed. The test appends a new type twice in one dispatch, fails it, appends the type again on the same client, and finds the floor.
2. A dispatch of types whose floors are known sends no more statements than before.

## L12 Keep yearly totals
status: todo
checks: sh specs/loom-held-resources-check.sh '+TestLedgerTotals +TestLedgerTotalsTogether' . ./internal/e2e ./sdl ./gen ./schema && go vet ./... && git diff --check
needs: L05
files: **
pass-env: LOOM_TEST_PG

### Requirements
1. `total` parses, formats, round-trips and generates as section 9 of the spec shows. Every refusal listed there names the file and line, and has a test. A ledger without a total sends no more statements than before.
2. Each step changes the totals in its own transaction, by adding in the database, on both stores. Many callers at once on an account and year that has no row yet end with the exact sum, and a rollback leaves nothing behind.
3. The year follows the declared step, date and zone: a test has a transfer a second before and a second after midnight of the new year in New York, one with an old `At`, one whose settle carries an earlier date than its pending step, and one on a machine without zone data.
4. A failure and each part of a return is taken off in the year in which the transfer was counted. A test counts in December and returns in January, in parts, and has a transfer that fails before it counted. No total falls below zero.
5. `Client.Total`, `Client.Totals` with its smallest amount and list of accounts, `RecordedBy` and `Client.TotalChanges` answer as section 9 says, paged and with both dates. A handler sees in the transaction that is under way what it has just posted, also with the smallest pool that Loom allows.
6. A total that is declared after transfers were posted cannot be read until it is filled. `loom ledger rebuild` fills it while transfers go on, can be stopped and repeated, and ends with the sum of the entries. If L07 has not made that command yet, this item makes the part that it needs.
7. A build that declares another rule under the same name does not start. Two builds with and without the total on one PostgreSQL database both keep it.
