---
title: "ADR 0023 — a transfer is a stream, and balances are written with it"
status: accepted
date: 2026-12-29
summary: "A ledger is declared in the schema. Each transfer is a stream of its own, with one event for each step. The rows for its two accounts are written in the transaction that appends the event, by adding in the database under the log lock. So a step and its balances exist together or not at all."
---

# ADR 0023 — a transfer is a stream, and balances are written with it

This records the decision of [section 5 of the specification](../../specs/loom-ledger.md). The work is done
in steps. The schema, the generated code, posting a transfer, its later steps, its timeout, reading them, yearly totals, serving them, proving and repairing them, and what the rest of Loom does with them are built.

## Context

A service that counts money, credits or stock has to keep three things true: what leaves one account
arrives in another, a transfer is counted once, and nothing is edited or deleted. Loom had two shapes for it,
and each leaves a part to the service:

- **A `record`** with a balance changes one side. The other side is another record, and nothing compares the two.
  Its events announce the change, so the balance cannot be computed again from the log.
- **An aggregate for each account** folds a balance from its events. A transfer then has two streams, and a
  busy account becomes one long stream that every transfer has to load.

## Decision

### The declaration

`ledger` is a declaration of its own, with a unit, accounts and transfers. What follows from it is
generated and not declared: a type for each account, a command for each transfer, the commands `Settle`, `Fail` and
`Return`, and four events. There is no handler: what a transfer does is the same in every service.

### A transfer is a stream

Its type is the ledger and its id the `TransferID`. Each step appends one event to it: `<Ledger>Pending`,
`<Ledger>Settled`, `<Ledger>Failed` or `<Ledger>Returned`. An instant transfer has `Settled` alone. The steps are
in the log like all other events, so versions, export, replay, processes and projections work as they do for any
stream.

Each event says the whole transfer: its name, both accounts, the amount of this step, the unit, the
date as reported (`at`), the date from which it counts (`counts_from`), what it replaces, and the declared `fields`. Whoever
reads one event needs no other, and the balances can be computed from the log alone. A field is
nullable in the events, whatever its command asks: a ledger's transfers share the four events, and a field that a transfer
gets later is missing in its older steps.

These events are permanent, so `fields` with `@pii` or `@secret` are refused where they are declared.
No aggregate or record may emit them: an event without its balances would be money that no account has.

### Balances are written with it

The transaction that appends the event also writes two tables:

- `loom_ledger_entries`: one row for each account and step. A post and a step only add to it; a rebuild repairs it and `Reset` empties it. It also says which transfer its own one replaces.
- `loom_ledger_balances`: one row for each account and unit.

A post or a step changes a balance by adding in the database, never by reading it and writing it back. (A rebuild writes it anew, under the log lock.) A missing row is
first put in at zero. One statement then adds, checks the minimum, and checks that each sum fits 64 bits. A refusal
rolls back everything, the event too.

A row has six counters: what is available, the balance, what is pending on its way in and on its way out, and all that moved in and
moved out. The pending ones are stored and not worked out, since the difference of two numbers that fit 64 bits may not fit.

**A new transfer takes none of the first four further than 2^62-1 from zero**, half of the range. The check asks only about the side to
which the counter moves: an account that returns took past half can still pay out.

**A step that reports what has happened always fits.** Half of the range alone does not see to that. A settled transfer is in none of the
four any more, so an account that is filled again after each payment could get back more than fits. That is what `moved_in` and `moved_out` are for:
everything that ever came in or went out, less what failed or came back. A new transfer is refused if either
would pass 64 bits. Whatever then fails, times out or comes back, in any order, the balance and what is available stay between
`-moved_out` and `moved_in`, and those two only fall. The price is a limit on what moves through one account in one unit: 92 billion
at 8 decimals. An account that only gets or only pays reaches half of that with its balance first.

### The store keeps the declaration

`loom_ledgers` and `loom_ledger_accounts` hold the unit, the scale and the minimums. `Migrate` writes them under the log lock, and a
transfer reads them after it has that lock. It obeys what it reads there, whatever its own build declares. A build whose unit or scale differs is refused at
its first transfer, and by `Migrate` and `Start` once a transfer is posted. `Start` lets a build in that `Migrate` has not run for, since
`Migrate` may be called through the running service; it posts nothing until then. `Migrate` of a build with an older
`Config.Release` leaves the minimums alone, so a rollback does not remove one. `Reset` keeps both tables, and
`loom_ledger_transfers`, by which verify judges the steps (see below). A service without a ledger gets none of the tables.

### The later steps

`Settle`, `Fail` and `Return` read the whole stream of the transfer, under the log lock. Where it is follows from its steps and is kept nowhere
else. A pending transfer settles or fails, and a settled one comes back, in as many parts as there are, until nothing is left. Anything
else is a `TransferStateError` and leaves nothing. Of a settle and a fail at the same moment, the second to get the lock reads the
step of the first. The unique version of an event in its stream guards the same a second time.

**What a step does follows from the first event**, and not from what its build declares: the accounts, the unit and the amount are
those that were posted, also if the declaration of the transfer has changed or is gone. A step's event says all that the first one says. A
field that its build does not have is copied as it is in the log, so an older build can record what a bank reports and loses nothing. That
differs from a new transfer, which such a build refuses: it can be asked for again, and what has happened cannot be undone.

**The same step again** is looked for before the state is, so it gets its first answer after later steps too. A transfer settles or fails
once, so for these the step alone says which it is; a return has its `ReturnID`, which is its own within the transfer. The date, the
reason and the amount of a return are compared as they are for a transfer, and another one is a `TransferMismatchError` with the step. To settle an
instant transfer is no repeat, since nobody asked for that step: it is a `TransferStateError`.

**A step has two dates and that of recording.** `at` is as reported. `counts_from` is `at`, or the `counts_from` of the step before it if that is
later, so the steps of a transfer count in the order in which they were recorded, whatever a bank says. The time of the event is when Loom
recorded it.

**`Replaces` is checked when the new transfer is posted**, after the lock: the old one is of the same ledger and namespace, and failed or came back in full.

**A transfer has one live replacement** ([law 9](../../specs/loom-ledger-laws.md)). One that is pending, or that settled and has not come back in full, is live, and a second one is refused with a `TransferReplacedError`. That is asked under the same lock, after a repeat has got its
answer, so two that are posted at the same moment take turns, in one process or in several, and the second of one dispatch sees the first. The log has no index by which to find who replaces a transfer, and one on `loom_events` would cost every service. So each entry has the transfer
that its own one replaces, in a column with an index of only those rows that have one. One statement finds the replacements there and adds up what of each is left: a transfer that failed or came back in full adds up to nothing. No step has to write that a replacement has ended, and a transfer that replaces none sends
no more statements than without this rule. Verify compares the column with the log, and a rebuild writes it again, as the rest of an entry.

**No minimum refuses a step.** An account may end below it, and `Client.OverdrawnAccounts` compares what is available, which is
what a new transfer is measured by, with the minimum that the store keeps. Nothing is stored for the list, so it cannot be
wrong, and an account leaves it with the step or transfer that brings it back. A step is bounded by the 64 bits alone. It
always fits, as the section above says, unless something other than Loom has changed the balance: then it is refused, since SQLite
would turn the sum into a float.

### What waits

**A timeout is a timer of Loom's**, a row of `loom_timers` that is written in the transaction that posts the transfer. It is due the declared time after that of the event, which is when Loom
recorded it. So a restart, a stopped client, a slow or a refused firing are those of any timer, with their tests: another client takes it over, and what fails three times is a dead letter.
The timer decides nothing. It asks for a failure that is dropped if the transfer is not pending any more, and that is decided as each later step is, from the log and under its lock. So a
transfer fails once, however often its timer fires, and whatever ends it first wins, also after the time is up. The command that ends a transfer deletes its timer in the
same transaction. If its build declares no timeout for the transfer, the timer stays, and does nothing when it is due.

**The timers of a transfer fire in the order in which they are due**, with the [limits](0002-no-transaction-across-a-dispatch.md) that this order has for an aggregate: the commands that a caller has scheduled for it, and its timeout. The release keeps that order for each aggregate instance, by a lane, and reads the
lane from the `namespace` and the `aggregate_id` in the stored command (`timer_lane.go`). So a timer stores a ledger's command with both, the second with the id of the transfer, and each ledger owns its commands. When the
command is read back the two ids are compared and the second is taken off. The timeout has no `transfer_id`: its `aggregate_id` is the id of the transfer. A plan and a batch keep what the caller asked and no more, since a failed item is sent again as it is.
Without this each name of a command would be a lane of its own, and a settle could fire before the post that is due earlier (`TestLedgerTimersKeepTheOrder`).

The time is that which the build declared that posted the transfer. The store does not keep it, as it does a minimum: a declaration that changes later is for new transfers, and a build from before it posts
without one. Such a transfer is in the list below. The timer's command has a name that no schema can declare, and what comes over HTTP is not read as one: nobody but Loom says that the time is up.

**`loom_ledger_pending` has one row for each pending transfer**, written and deleted in the transactions of its steps. It costs a pending transfer one statement, and its end another. The entries say the same, but a
transfer that waits looks there like the many that have settled since, and to find the few would mean to read all of them, for each collection of the gauge. The row has only what the list is
ordered, filtered and counted by. Accounts, amount and date come from the entries, and no decision about money reads it.

**The list goes by position**, as a statement does. A transfer that settles between two pages moves no other one to a page that was read. The age is
measured from the time of recording, so a transfer with an old `At` is not old. The gauge has a zero for each declared transfer that can wait, and no number if it could not look.

### Reading

`Balance` reads the row. `BalanceAt` adds up the entries whose `counts_from` is the date or before, and `RecordedBy` leaves out those at a later position of the log.
Both take a transfer from its first step to some step of it, and never one without those before it: its steps count in the order in which they were recorded. So nothing is less
than zero on its way in or out, at any date and as known at any position.

A balance at a date may be more than fits 64 bits, though none ever was in the order of recording: each of many transfers may have come back before the next was posted, with a later
date. SQLite would stop at such a sum also where later entries bring it back. So each number is cut in parts of 16 bits,
which are added up apart: the sum of a part fits for 2^47 steps, more than a store has room for. A result that does not fit is an error.

**A statement goes by position**, which is what `loom_ledger_entries` has as the last part of its key. Whoever appends has the log lock until the commit, so no step appears at a
position before one that could be read already. A page that starts after the last position misses nothing and repeats nothing, whatever the dates are. A step changes an account in one
unit, so the unit is not in the key, and a statement may have all of them.

**A handler or a policy reads in its transaction**, as `loom.Load` does: a read that waited for another connection could wait for those that wait for the log lock.
It takes no lock of its own. What it read may change until its unit of work appends, so a limit is a minimum, which the statement that adds checks.

A read refuses what it cannot answer: a ledger, an account or a unit that the build does not declare, an account without its id, a store that `Migrate` has not run for, and a build that counts in
another unit or scale. Each would look like an account that has nothing, or has other amounts.

### Serving it

REST, GraphQL and MCP carry what the gateway decides, and do not decide it themselves. `LedgerGateway` in the runtime asks who may, and each surface gives its answer a shape. A check in each surface would be forgotten
in the next one. The runtime does not know the gateway's `Auth` and `Policy`, so package `graphql` puts them on the context as a function (`WithLedgerGate`). Without one, the mount is open.

**Who may is asked before the store is read.** So the answer to a caller who may not does not depend on what there is. For a transfer that does not work, since the store says which accounts it has. It is then not there for a
caller who may not read both, with the words for one that is really not there.

**An error is judged by what it says, and not by the command that led to it.** Somebody may be allowed to post a transfer and not to read what the account has: `INSUFFICIENT` with the balance would tell them, and so would the bare code, one
transfer after another. They get `TRANSFER_REFUSED` for every reason. That the transfer was refused cannot be hidden. The full reason stays in the error of the Go API. An error that is no refusal, such as a store that does not answer, goes to the log, and the caller gets to
know only that it is there. A policy posts transfers for commands that have nothing to do with a ledger, so each surface passes every error of a command through the same function.

**What a caller is told depends only on what they may read.** The unit of work ends at the first refusal, and three things follow for a caller from outside. Who may read only the receiver would be told that it is full, or nothing, by whether the
payer has enough. So a transfer that one account refuses is still asked of the other one and of the totals, and the caller gets the first reason that is about an account of theirs. A policy may post several transfers for
one command, and what a later one says tells that those before it were not refused. If the caller may not read one of those, they get the answer that a refusal of that one would have had. And a policy may replace a transfer that the caller may not
read: they get `TRANSFER_NOT_FOUND` for it, whatever the accounts say. Inside the service the first refusal is the answer, and nothing more is asked. This is about what a ledger says. An error of the service's own handlers and policies is answered as
they put it, also after a transfer.

**An id that is taken is answered as a free one.** Loom looks for the id before it looks at the balance. A caller who asks for more than they have would then learn from the answer whether the id is taken, and spend
nothing. So for a caller from outside, the refusal of a taken id also says what a free one would have got: the same transfer is tried with a new id, in a savepoint under the same lock, and rolled back. The gateway gives that answer if the caller may not read
the transfer. If the balance allows the transfer, the id is refused where a free one would have moved the money, which no answer can hide. The same goes for a plan. A transfer to replace has to be one that the caller may read.
Its live replacement need not be, since anybody may have posted that one. So a second replacement is tried without this rule in the same way, and a caller who may not read the first one gets the answer for an id that is taken.

**An id is said only to who sent it or may read its transfer.** A policy may name transfers that the caller has never heard of. That one is not there, or not for them, is said without its id, or the answer would hand it to them. For the same reason a
transfer and a plan leave out what a transfer replaces if the caller may not read that one, and a plan has zeros for the id of a transfer that they may not read.

**What goes by no account is for who may read all.** The log, the dead letters and the failures of a batch hold the steps of every account. Behind `graphql.Protect` such a route asks whether the caller may read every account in all namespaces. A role in one namespace takes the place of the role in all, and a policy may have a rule for one, so it asks for all of them, for each that the caller's roles name, and for each that has a balance. A stream of events asks again when it comes to another namespace or account. The list
in the code names the routes that show nothing of a ledger, so a route that is added later is closed until somebody thinks about it.

**A build that declares less than the store has does not know every rule.** While a new version is rolled out, or after an account was taken out of the schema, the log and the lists have accounts that this build does not declare. `Migrate` writes each account to
`loom_ledger_accounts` before a transfer can name it, so that table says which. For those the caller is asked for a role that nobody has. A role is then not enough, since the rule may ask for another one, and only a caller for whom no role
counts gets the lists. The amounts of what the other build stored are found by the fields of the step or the command, as this build has no type for them.
An event of another service is never a step of this one, whatever its fields: in the log its aggregate type begins with `@` and that service, and in a dead letter it has the service's name. A letter that names none counts as this service's, so that no amount of a ledger goes out as a number. Verify goes by that too, as the other service may have a ledger of the same name.
What is left is an event or a command of this service that no build declares any more and that has just these fields. It cannot be told apart, and [the changelog](../../CHANGELOG.md#what-this-build-does-not-declare-and-looks-like-a-ledgers) says what is seen of it.

**So does a build that declares no ledger at all**, which is what serves after a rollback, and beside the new version in the first rollout of a ledger. It has no rule for any account, so the same question closes all that goes by no account, also its lists of balances, of what is
pending and of who is overdrawn. Those it has only if the store has a ledger, and so the console has its tab. What is about one account or one transfer it does not serve, as it cannot say what the amounts are. The failures of a batch keep their codes. To know of the ledger it asks the store.
That there is one never changes, and is remembered. That there is none may change at any moment: in the first rollout the old build has started before there is a ledger. So until it has seen one, it asks when a handler has read and before anything is sent, and what was read then is of no
ledger or is refused. A build that knows of a ledger asks at that moment too, and also before the handler runs, since another build may add an account in between. A service without a ledger pays a look into the catalog for that, once for each request to a route that goes by no account and is behind `graphql.Protect`, and
twice for one that writes. That is one statement, also the first time: PostgreSQL gets the name of the table as a text that it only runs if the table is there, since a statement that names a missing table would be an error in its log. Without a look the lists would show a ledger that has come since to a caller who may not read it.

**A write that is refused has done nothing.** One that goes by no account asks before it begins. If it asked again only when it answers, as a read does, a dead letter of a ledger that had come meanwhile would be dismissed, and its caller told 403. So its second look is in its own transaction, before the
commit (`looksAgain`), and there is none after it. It does not ask a policy there, which may need a connection of its own: it compares the accounts and the namespaces of the store with those that the caller was asked for. If there are more, the write is undone, and the caller is asked for all of them:
403, or 409 if they may. A step or a dead letter is never written before the accounts of its ledger, so what the write has read is of none that the look does not see. A write with several transactions, or with files, looks before its first change.
To settle an effect takes one statement and no transaction. In a service without a ledger it stays so: the look is a condition of that statement (`ledgerLook`), as a transaction would cost `BEGIN` and `COMMIT`. `TestAGatedWriteSendsTwoMore` counts both.
On SQLite that condition cannot name a table that may be missing. So if the tables of the store's first ledger come between the two looks, it takes them for a ledger of this service, whichever service made them. The effect then stays in doubt and the caller gets the 409, with 4 statements in all (`TestAResolveBesideAnothersFirstLedger`). The same request works when it is sent again, as the client
knows by then that the table is there and asks for its own service. That is a [known limit](../../CHANGELOG.md#a-resolve-on-sqlite-while-the-store-gets-its-first-ledger), which a store can meet only at that moment.
[The changelog](../../CHANGELOG.md#a-write-that-is-refused-has-done-nothing) lists the writes that look before their first change. `TestARefusedWriteDoesNothing` brings a ledger before each statement of each write in turn, and fails if a route that writes is not among them.

Nothing else pays. `/stats` learns of the tables in its count of the timers, and counts what is pending in that of the effects. An item of a batch that has a refusal keeps its `claimed_at`, which nothing else reads once an item has ended:
so the failures of a batch are asked for a refusal only if there is one (`TestAServiceWithoutALedger` compares with the counts of v0.225.1).

**A batch keeps the code of a refusal.** It runs after its caller has gone, so `loom_ledger_batch_refusals` has what they would have got, written with the outcome of the item.
A command with `@pii` fields may have led to it, by a policy that posts a transfer, so the details are looked through for their values as the text is. The dead letter of a timer has the code in its `Failure`, where
the release keeps the codes of others. It stays on the ladder: an account that has too little may have enough later.
No field of a ledger is protected, so a text in a command or a step that begins like a sealed value (`pii:v1:`) is what its author wrote. It takes neither the error nor its code from the record of a dismissal, with or without
`Config.Keys`. Loom takes a command for one of a ledger if this build can read it as such, and an event if it is in a stream of the ledger. The name alone is not enough: before the ledger an aggregate may have used it, with sealed fields.
What is refused when the batch is handed in, such as a transfer in the place of one that is not there, has its code in that answer, with the number of the item.

**A closed command does not exist.** Whether to open one is a decision about money, so the schema has to say it. A closed one gets the words for an unknown one, also from an operator, and also on an open mount.

**An amount is text, and only text.** 9007199254740993 is the first whole number that a JSON reader with floats gets wrong. A sender that rounded it can not be told from one that meant the other number, so a JSON number is refused
even if it is small. The log keeps numbers, which Go reads exactly, and each surface writes them as text. The text is in the smallest part, and only the scale says what it is worth. So each line of the lists for an operator has the scale from `loom_ledgers`, and
not from the build, which may not declare the ledger. If the store has none, the line says "smallest parts": 1234 without either would be read as 1234 dollars, and not as 12.34. Whole numbers in the declared fields may be numbers in GraphQL up to where a float is exact, and text above that.

### The same transfer again

The first event of the stream says what was asked. A repeat is compared with it, after the lock and before anything else is asked, also whether the amount or the unit could
be posted at all, or whether its command would pass its own `Validate`, which every other command has to before its unit of work begins:
the transfer, both accounts, the amount, the unit and the fields. A date that Loom filled in is equal to the date of recording, which is how it is
told from one that the caller gave. A transfer whose given date is the very microsecond of recording is therefore recorded one microsecond later.
Dates are kept to the microsecond, as the stores do. A field that is
declared a date is compared as a moment, and text byte by byte. A list that is not given and one with nothing in it are not the same.

**`fields` hold only what compares exactly**: a uuid, a string, an int, a bool, a timestamp or a declared enum, or a list of one of these.
The schema refuses free JSON, a map, an object, a file, bytes, a float and a type of the product's own. Such values can be written in more than
one way, or lose something on the way through JSON, and then whether two calls are the same is a guess. The product keeps them, and
names them here by their id. So each value has one way to be written, and the comparison is whether the JSON of each field is the same.

A transfer may be given a field later, and builds with and without it may run at the same time. So a field that the caller did not set is
null in the event, which is the same as a field that is not there. A transfer is then the same for both builds as long as nobody sets the
field. A zero that was given is other content: a 0 in an `int?`, empty text in a `string?`, a list with nothing in it. In a field without `?`, Go has
one value for a zero and for not set, so both are null.

What is compared is what the caller asked, also if the command waited in the store as a timer, a plan or an item of a batch. Its dates are
written in UTC, because JSON has no seconds in the offset of a zone, and some zones had them until well into the last century. Text that
is not UTF-8 is refused, both when a transfer is posted and when its command is stored: JSON has one sign for every wrong byte, so other
such text would pass for the same. So is a date outside the years 0 to 9999 in UTC, which JSON does not have. Such a command cannot be written
down at all, so it has no content that could be compared. It is refused for that reason, and not as another transfer, also if its id is
taken and whatever else it asks for. A batch that comes over HTTP is checked before Go reads its JSON into the command: Go reads a wrong byte,
and half of a pair of `\u` signs, as the sign U+FFFD and says nothing.

Two builds may differ in the fields of a transfer, and any other command loses a field on its way through a build that lacks it. A
transfer is permanent, so a build refuses a stored command of a ledger that it cannot say in full, and names what it lacks. Nothing is
lost: the plan stays for a build that has the field, and the timer becomes a dead letter that can be redriven there. An item of a
batch fails, and is asked again. A program that hands an older build the command itself is refused as well, unless the transfer is
posted already: the event of that build has to say all that was asked, or nothing is written. Fields that are not set are not stored, so an added or removed field that nobody sets stops
nothing.

### A transfer is never deleted

`DeleteStream` and its preview refuse an id that a transfer has, with `ErrTransferStays`, also when an aggregate has the id too: a delete goes by
id, whatever the type. The store says what is a ledger, so a build that does not declare it refuses as well. The delete is judged by the events that it
removed, under the log lock, and is rolled back.

A service without a ledger deletes with no more statements than before, also if another service of the store has a ledger. So the store is asked
for its ledgers only if a removed event may be of one: the service has a ledger, and the event has one of the four names that a ledger gives its events, or is not stored plain, as
in the archive. What is in the event does not count, because it may be damaged. That is a part of the statement that deletes, so a service without a ledger that happens to name an event so pays nothing either.

A Loom from before ledgers does not know this rule. So a new transfer also looks for entries with its id. If there are any and the event is gone, it is
refused: posting it again would move the money twice. A unique index allows each step one entry for each account.

### The order of locks

A ledger's command takes the service's log lock before it reads anything that it decides on. It appends, and
then changes the balance rows in the order of their keys. So two transfers never spend the same money, and two that
share accounts in opposite directions do not block each other. SQLite has one writer at a time.

A record is locked when its command begins, before its handler runs, and its events are appended after that. So a unit of work may lock a record and then the log, or, if a transfer's policy
changes a record, the log and then the record. A record's policies run in its unit of work as well. These are all the orders on PostgreSQL:

| Two units of work at once | What happens | Subtest of `TestLedgerLifecycle` |
| --- | --- | --- |
| Transfers, in any order and with any accounts | Safe: the second waits for the log lock | `reset while transfers are posted`; `TestLedgerPostTogether` |
| Both lock the record first, and post by a policy | Safe: the second waits for the record | `record and many callers` |
| Both post first, and change the record by a policy | Safe: the second waits for the log lock | `record and many callers` |
| One locks a record that exists and then the log, the other the log and then that record | **Refused as today.** They wait for each other until PostgreSQL ends one after its `deadlock_timeout` (1 s), with `40P01`. Nothing of that one is kept. Loom hands the error to the caller and does not repeat it, exactly as with an aggregate in the place of the ledger | `record in crossing order`, which does both |
| The same, and the record is new | **Retried as today.** There is no row to lock. The one that adds it second gets a `ConflictError`, and `Dispatch` runs it again | `record that is new` |
| Two records, locked in opposite orders, with a transfer in between | Refused as today, as in crossing order. It needs no ledger | |
| A plan and a unit of work | A plan takes no log lock, and holds the rows that it has written until it is rolled back. A unit of work that needs the same rows waits for it. If the two need them in opposite orders, PostgreSQL ends one of them, as it does for a plan of a record | `plan without the log lock` |

Whoever is ended as a deadlock can ask again: with the same `TransferID` nothing is posted twice. A service in which both directions are busy on the same records avoids the wait by always beginning at the
same side. On SQLite none of this arises: a unit of work begins as the one writer. In either direction, what the ledger or the record refuses leaves nothing of the other (`record in both directions`).

### The rest of Loom

What else works on a store either does the right thing with a ledger or refuses, and then says that the name is a ledger and what to use instead.
Each answer has a subtest of `TestLedgerLifecycle` (`internal/e2e`), which runs on PostgreSQL and SQLite unless the table says otherwise.

| Operation | With a ledger | Subtest |
| --- | --- | --- |
| `DeleteStream`, `PreviewDeleteStream` | refuse an id that a transfer has with `ErrTransferStays`, also one that is posted at the same moment, and also if the build declares no ledger | `delete at the same moment` |
| `Reset` | empties the steps, entries, balances, totals and what is pending together, and keeps the declarations; see below | `reset at each step`, `reset while transfers are posted`; on PostgreSQL also `reset beside a record`, `reset and a first ledger`, the same with `made up to` each of its tables, `reset gives up`, `reset without a ledger` |
| `Rebuild`, `RebuildOnline` | rebuild a projection that folds the steps, and leave the ledger alone. For the name of a ledger they refuse, and point to `loom ledger rebuild` | `projections` |
| `ArchiveEvents`, `PreviewArchive`, `RestoreStream` | refuse a ledger: its steps stay in the log | `retention` |
| Retention in the background, `PreviewRetention` | pass over ledgers | `retention` |
| Snapshots: as a stream grows, and `BackfillSnapshots` | a transfer has none. The backfill refuses a ledger by name, and passes over it when it does all | `snapshots` |
| `Shred` | takes nothing from a step, which holds ids and nothing that a key has sealed. The transfer goes on | `shred` |
| `ExportEvents` | has every step, with amounts that lose no digit. All balances can be added up from the export | `export` |
| `ReplayProcess` | runs the reaction again. What it posts has the same `TransferID`, so it is posted once | `replay of a process` |
| `InspectHistory` | refuses a ledger. `BalanceAt` with `RecordedBy` says what was known at a position | `history` |
| `ForkStream` | refuses a ledger. A fork of an aggregate moves no money: it runs no policy, and what the copy posts later is in its own namespace | `fork` |
| `CaptureFixture` | refuses a ledger. A capture of an aggregate has nothing of a ledger, and `FixtureOmissions` names its tables | `capture` |
| Replay of an instance | begins with a ledger that has nothing, also in a store that was migrated already. A store with a transfer is not empty, and is refused | `replay of an instance` |
| `Plan` | leaves no step, entry, balance, total, timer or waiting transfer. Its policies see the balances that it worked out. It takes no log lock on PostgreSQL | `plan`, and on PostgreSQL `plan without the log lock` |
| `loomtest` | `loomtest.Ledgers` posts, steps and reads in memory. Given the same commands, it has the same errors and reads as a store | `loomtest` |

A step is in several tables, and a reset empties one after the other. So **`Reset` first finds a moment in which nobody writes**. On PostgreSQL it takes the log locks of
all services that have a ledger there, in their queue, and then locks all tables. Whoever has the log lock writes to its end first, and whoever waits for it has written nothing of a ledger.
Such a one may have locked other rows already, those of a record for example, and would then wait for the reset while the reset waits for it. So each of the two waits ends
after 300 ms. The reset then lets go of everything, the others get their turn, and it is made again. Both waits together are shorter than the second
after which PostgreSQL looks for a deadlock, so with that setting as it comes no dispatch is ended because of a reset. If no attempt finds its moment it gives up with `ErrResetBusy` and has changed nothing. The waits before and after these two have no limit ([how long a reset waits](../../CHANGELOG.md#how-long-a-reset-waits-on-postgresql)). `Migrate` makes the
tables of a first ledger, and of a first total, one after the other, and a reset may look which there are at any point between two. So it judges by the tables that are there later: in a store with a ledger once it has its locks,
in the statement that asks which tables have rows, and in one without in the statement that empties the log, which is its last `DELETE`. If a table of a ledger is there that it had not found, it is made again. A store without a ledger gets no more statements than before. On SQLite a reset is the one writer.

### Yearly totals

A `total` ([section 9 of the specification](../../specs/loom-ledger.md)) is one more part of a ledger's block, and one more row changed by adding, in the
same transaction and under the same lock, after the balances. Three tables hold it, which only a service that declares one gets:

- `loom_ledger_total_rules`: the declaration, and how far the total is filled.
- `loom_ledger_total_steps`: one row for each step that changed a total, with the year that it changed. `RecordedBy` and `TotalChanges` read these.
- `loom_ledger_totals`: the sums for each account, unit and year, what was counted apart from what was taken off.

**The year is worked out once, when a transfer is counted**, from the date from which that step counts. A failure or a return looks up the row of the
counted step and takes its amount off in the year that it finds there. So the two are never in different years, also if the two builds that
wrote them had different zone data.

**Loom carries the zones.** Go looks for them on the machine first, and machines have none, or older ones. Which year a payment is in must not depend on where
the process runs. `internal/zone` has the file that Go publishes, and looks nowhere else. It is brought up to date with a newer file of Go, in a release of Loom.

**The rules are read from the store**, by the query that already reads the unit and the scale after the lock. So a build that does not
declare a total keeps it as well, and a ledger without one sends no statement more. A rule never changes: the amounts that were
added by another one could not be told apart. A total that no build declares any more stays, and goes on.

**A new transfer is refused if what a year has counted would not fit 64 bits, and a later step never is.** For a total of what settled, that is asked when the
transfer is posted. A pending one can reach its own year and all later ones, and the year before only if the clocks of the zone are about to be put back over the new year, as in Phoenix in 1944. In each of them there has to be room for what the year has counted and for all that waits
and can reach it. The rows of the total and of the balance answer that. Only if they show no room, or the total is not yet filled for the account, are the account's entries added up.
So until the rebuild has come to an account with many entries, each new transfer into it reads them all. A transfer that was posted before the total was declared was not asked: if a year of such history does not
fit, the total cannot be filled. If a step still finds rows that it cannot add to, something other than Loom has changed them. What has happened outside is
recorded all the same, and the total is marked as not filled: no answer is better than a wrong one, and a rebuild repairs it.

**A total that is declared later is counted from that moment on, and filled by a rebuild.** That goes through the accounts in the order of the entries. For each, one transaction
takes the log lock, deletes the account's rows, computes them from its entries, and writes down how far it is. A transfer before that transaction is in the entries, and one after it adds to
the rows, so none is missed or counted twice. A step that takes off from a transfer which is not counted yet does nothing: the rebuild finds both. The rebuild can stop anywhere, and two of them share the
work. A read asks in one statement for the rows and whether the total is filled.

### Proving and repairing

**The event alone says what a step wrote.** It has both accounts, the amount and the dates, so `loom ledger verify` works out both entries of a step from it and compares them with what is there. It does not trust a table because
another one agrees with it: an entry can be wrong while the balance is right, and two entries can be wrong by the same amount.

**One snapshot, read page by page.** Verify is a transaction that only reads, `REPEATABLE READ` on PostgreSQL. In it every step has its entries, so a busy service gives no false alarm and no lock is needed. Steps and entries are read in the same order
side by side, 500 at a time, and the units of accounts 2000 at a time: an account may have any number of them, so a page of accounts would not do. The steps of a yearly total are compared by their sums and by a fingerprint which does not depend on their order, so an account with a million of them takes no more memory than one with ten.
No statement of it joins the entries with themselves. Until PostgreSQL has statistics, as after a restore, it may read a whole ledger again for each row of such a join.

**A repair never lowers its guard.** While a balance is wrong, a check of the minimum against it is worth nothing. So `loom ledger rebuild` marks each account that differs (`held` in `loom_ledger_balances`) before it changes anything, and the statement that adds to a balance refuses to
take from one that is marked and has a minimum. That costs a transfer no statement. Only what is new is refused: a step that is reported has happened. The entries are written next, and a balance only from entries that are right. The same statement that writes the balance ends the hold.
A rebuild that dies leaves the marks, and each run takes over what it finds. The mark is the id of the run that set it, and no other run ends the hold: that one may have seen a difference which came after this one had compared the entries. So a run that
ends while there are marks of another one ends with an error, and does not say that all is well.

**The form of each value is checked first, in the database.** SQLite keeps an id in capitals or a name as a blob, which Go reads as the right one and no statement finds. Compared in Go alone, such an entry looks right and is missing in the sum, so a repair would give back
what was spent. A row with such a value is a difference, and to all that is compared after it the row is not there, as it is not there for a transfer. PostgreSQL has the types, but also dates like `infinity`, which cannot be read, and they are treated the same way.
The log is checked like that too, all of it on SQLite: a step whose namespace is a blob is in no namespace that a transfer looks into. An entry that no step wrote goes only if the step at its place in the log can be read, and so be written again. Constraints in the tables would not do: a disk does not obey them.

**Each piece is computed and written in one transaction under the log lock.** What was read before the lock only says where to look. So a transfer that commits in between is in the sum, and one after it adds to the new row.

**What the log no longer has is not made up, and not thrown away.** An entry without a step is what an older build leaves that has deleted the stream of a transfer. It also keeps the id from being posted again. So the entry stays and its account stays held until an operator
says `--drop-lost`. It is lost only if the log has no event with the id of its transfer. An event may have been given another type, aggregate type, service or content, and a list of such damages never ends, so none of these is asked for: any event with that id
means that the ledger is not sound. That also refuses to forget one step of a transfer whose others are there.

**A step is sound only if Loom would have written it.** `json.Unmarshal` makes a zero of what is missing: a step without `from_id` would move the money of the account zero, and a repair would give the real payer the money back. A list of what may be wrong never ends, so there is none. The step is read, written
again by the code that posts a step (`posting.own`, `goesOn`, `ledgerContent`), and compared as JSON values, where missing is not null. A later step is written from the first one and what came back so far, so the steps of a transfer have to agree.
Under the log lock a step comes after the one before it, so its place in the log has to be higher, and the first place is 1. A statement and a total begin to read after 0, so they would leave out a step before that. A transfer that is replaced has to have been over at a lower place than the step that replaces it. For each page one query reads the last step of the transfers that are replaced there, and nothing of it is kept for the next one.

**The store keeps how a transfer was declared.** What Loom would have written depends on the schema of that time: from where to where the transfer goes, whether its first step is `pending` or `settled`, and which fields it has, with the values of each enum. The schema of today does not say that, and the command line has none. So `Migrate` writes each form into `loom_ledger_transfers`
and never changes or removes one, and a step has to be right by one of the forms of its transfer. Which one it was posted by is not kept: any does. It has to do so as a whole. The event has all fields of all transfers of the ledger, and those without a value are null, so a form also lists the fields that only the other transfers have, and a step without one of its fields is damaged. Only a form from before a field was declared lets a step lack it. A step whose transfer the store does not know is not sound. That costs a transfer nothing.

**A ReturnID that comes twice is found by the database.** A transfer may come back in any number of parts. Within a page their ids are compared in memory. For a transfer that goes on after a page, one query finds the first step that has the id of one before it.

**Two live replacements are a difference of their own**, `replaced`. Each of the two steps is one that Loom could have written, and all sums may be right, so the log is not called broken and a rebuild goes on. What is wrong is that both would be paid, and only a person can say which one is not to be: once it fails or
comes back, verify finds nothing. It asks who lives now, and not who lived when the second one was posted, or a log that was put right in this way would never be clean again. It goes by the log alone, in one pass over the first steps of a ledger, and only verify asks for it.

**A log that is broken stops the repair of its ledger.** Which accounts a step moved cannot be known once it is not sound, neither from it nor from its entries, since one of these can be missing or have the id of another account. So nothing is written in that ledger, in no namespace and with no option, and no account
is let go. That also stops the repair of accounts which have nothing to do with the step. It is the safe side, and ends when the log is restored. The mark is still set on what differs: it changes no number, and without it a balance that is too high could be spent for as long as the log is broken.

**A step can be sound and still not be the one that was written.** Verify reports that its entries say something else, and cannot say which of them was changed. A repair has to know. The balance was written with both: if it is the sum by the log, the entries were changed and are written again. If not, the step counts as not sound. With entries and
balances changed to match, nothing is left that could tell. An entry that agrees with the step beside one that is missing counts for the step: an entry and a balance that are both damaged have to be repairable.

**No table says of itself that it is not there.** A ledger is looked at if any of `loom_ledgers`, `loom_ledger_accounts`, `loom_ledger_transfers` and `loom_ledger_total_rules` names it, and its totals if their tables are there, whatever `loom_ledgers.totals` says. A row that is missing or cannot be right is a difference of its own kind. A rebuild repairs only the
flag, which follows from the rules: nothing else says what the declaration was.

## Consequences

- An append already waits for the log lock, so a busy account adds no second queue. That lock is also
  the limit: transfers of one service are written one after another.
- Entries and balances are copies of what the log says. They can be compared with it, and written again. That happens only on request.
- A stream that holds a transfer is not deleted, archived or thinned out, but for `Reset`, which empties the store. A Loom from before ledgers would still delete it.
- `Reset` of a store with a ledger waits for its writers, and may end with `ErrResetBusy` if they never pause ([how long it waits](../../CHANGELOG.md#how-long-a-reset-waits-on-postgresql)). While it keeps them out it asks once which tables have rows, and empties only those, so a store does not pay for the tables of a ledger. Each attempt that finds no such moment sends its statements anew, so on a busy store it can be more than before ledgers.
- A build that does not know a ledger cannot read its events. Until the first transfer is posted, the ledger does not stand in the way of a rollback to a build without it. After it only a build with the ledger can serve.
  What `Start` refuses, and what each build has to state for it, is [the rule in ADR 0013](0013-an-event-type-has-a-release-floor.md#the-rule). `Migrate` refuses a build that does not declare an event type of the log. `TestLedgerBuildsThatStart` has the
  builds that start, and `TestLedgerOverlap` the rollout and the rollback.
- A ledger's unit and scale are fixed from the first transfer: another scale would give the old numbers
  another meaning. `loom compat` calls such a change breaking.

## Alternatives

- **Repairing whatever is found, by the service itself.** The difference is the trace of what went wrong, and a repair wipes it out.
- **Stopping all transfers during a repair, or none.** The first stops a service for one bad row, and with the second an account spends what it does not have.
- **Verifying under the log lock.** It would need no snapshot, and hold up every transfer for as long as it reads.
- **The leader looks for transfers whose time is up.** It would need its own claims, retries, dead letters and share of the pool, all of which timers have.
- **A reset that locks the tables first and then the log.** Whoever is next in the queue for the log then holds it and waits for the tables, so under steady traffic the reset never came through.
- **`loomtest` with a SQLite file of its own.** It would need a file, and `Migrate`, for each test. In memory only the
  storage is another one: what a step says, changes and may do is decided by the same code.
- **Balances as a projection.** It runs after the commit, so a minimum could only be checked against an old
  number, and two transfers could spend the same money.
- **A stream for each account.** One transfer would append to two streams, and every transfer of a busy account would
  conflict with the others on its version.
- **A stream for a whole ledger.** Every transfer would conflict with every other one, and a repeat of one could not be
  told from its stream.
- **A yearly total as a materialized view, or added up when it is read.** A view is behind until it is refreshed, and SQLite has none. Adding up every payee's year reads
  every entry of it, and a handler would do that under the log lock.
- **Reading a balance, deciding in Go, and writing it back.** It needs a lock on each row, and one
  forgotten lock loses money without an error. The statement that adds is also the one that checks.
