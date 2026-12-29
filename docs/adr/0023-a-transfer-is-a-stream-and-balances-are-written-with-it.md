---
title: "ADR 0023 — a transfer is a stream, and balances are written with it"
status: accepted
date: 2026-12-29
summary: "A ledger is declared in the schema. Each transfer is a stream of its own, with one event for each step. The rows for its two accounts are written in the transaction that appends the event, by adding in the database under the log lock. So a step and its balances exist together or not at all."
---

# ADR 0023 — a transfer is a stream, and balances are written with it

This records the decision of [section 5 of the specification](../../specs/loom-ledger.md). The work is done
in steps: the schema, the generated code and this record come first. **Until posting is built, dispatching a
ledger's command is an error** and writes nothing.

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

- `loom_ledger_entries`: one row for each account and step, only ever added to.
- `loom_ledger_balances`: one row for each account and unit.

A balance is changed by adding in the database, never by reading it and writing it back. A missing row is
first put in at zero. One statement then adds, checks the minimum, and checks that each sum fits 64 bits. A refusal
rolls back everything, the event too.

### The order of locks

A ledger's command takes the service's log lock before it reads anything that it decides on. It appends, and
then changes the balance rows in the order of their keys. So two transfers never spend the same money, and two that
share accounts in opposite directions do not block each other. SQLite has one writer at a time.

### Room for what comes later

A ledger's block is a list of parts that each start with their own word. A yearly `total` ([section 9 of the
specification](../../specs/loom-ledger.md)) is one more of them: a row changed by adding, in the same transaction, after the balances.
It needs no other event. The step that is counted has the account, the transfer, the amount and the date from which it
counts, which gives the year. A failure or a return is taken off in that same year, and its own event has only its own date. The
year is therefore read from the counted step, which is earlier in the same stream.

## Consequences

- An append already waits for the log lock, so a busy account adds no second queue. That lock is also
  the limit: transfers of one service are written one after another.
- Entries and balances are copies of what the log says. They can be compared with it, and written again.
- A stream that holds a transfer can never be deleted, archived or thinned out.
- A build that does not know a ledger cannot read its events. The release floor stops such a build from starting once a
  transfer is posted.
- A ledger's unit and scale are fixed from the first transfer: another scale would give the old numbers
  another meaning. `loom compat` calls such a change breaking.

## Alternatives

- **Balances as a projection.** It runs after the commit, so a minimum could only be checked against an old
  number, and two transfers could spend the same money.
- **A stream for each account.** One transfer would append to two streams, and every transfer of a busy account would
  conflict with the others on its version.
- **A stream for a whole ledger.** Every transfer would conflict with every other one, and a repeat of one could not be
  told from its stream.
- **Reading a balance, deciding in Go, and writing it back.** It needs a lock on each row, and one
  forgotten lock loses money without an error. The statement that adds is also the one that checks.
