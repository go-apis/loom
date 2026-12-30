---
title: Spec — Ledgers
kind: spec
status: draft
summary: A ledger declared in the schema. Money moves between two accounts, waits as pending, then settles or fails, and can come back later. Loom keeps the balances and proves them.
---

# Spec — Ledgers

A service that counts money, credits or stock declares a `ledger`. Loom then keeps this true:

1. What leaves one account arrives in another. The balances of a ledger add up to zero in each unit.
2. A transfer is counted once, however often it is asked for.
3. Nothing is edited or deleted. A failure or a return is a new step with its own date.
4. An account with a minimum is not taken below it by a new transfer, also when many ask at once.
5. Every balance can be computed again from the steps, and a command compares the two.
6. A yearly total that is declared is right as soon as the transfer is recorded (section 9).

It is not accounting software: tax, reports, exchange rates and payment files stay in the product.

## Why

Two ledgers that services wrote for themselves show what goes wrong.

- **A payouts service**: balances were read, added to in Go and written back whole, so changes at the same
  moment were lost. Payments could move on without their ledger entries. A reversed entry that is created again
  overwrites the old one, with its dates. The first balance row of an account can be lost to a second writer.
- **A credits service**: each account carries the id of every entry that it
  ever applied, and each grant and correction writes the whole list again. A refund, a clawback
  and an adjustment are three handlers with their own rules.

## 1. The life of a transfer

A transfer is **pending** first, as in a bank, unless its declaration says `instant`.

```
           ┌─ settled ──── returned (all of it, or in parts)
pending ───┤
           └─ failed
```

| Step | Payer, available | Payer, balance | Receiver, available | Receiver, balance |
|---|---|---|---|---|
| pending | − amount | − amount | | + amount |
| settled | | | + amount | |
| failed | + amount | + amount | | − amount |
| returned | + amount | + amount | − amount | − amount |

- **Available** is what may be spent. **Balance** also counts what is on its way in. The payer's
  money is gone from both as soon as it is pending, so it cannot be spent twice.
- An `instant` transfer does pending and settled in one step.
- `timeout` is optional: a transfer still pending then fails with the reason `timed_out`. A payout
  that a bank may still make must not have one. The default is to wait for ever, and to show it.
- **Settled is not final.** A bank can send money back days later. That is `returned`, never a change
  of the settled step.
- A step that is not in the picture is refused: a failed transfer does not settle. To pay again is
  a new transfer. It can name the one that it replaces (`replaces`), which must have failed or been
  returned in full.
  A transfer has one live replacement at most: a second one is refused, unless the first replacement failed or came back in full
  (law 9 of [the laws](loom-ledger-laws.md), decided on 30 December 2026). So a failed payment cannot be split into two.
- **Returns in parts:** each has a `ReturnID`. What was returned so far and what is left are kept, and
  the transfer is returned in full once nothing is left. More than is left is refused.
- **A limit refuses only a new transfer.** Settled, failed and returned report what has happened
  outside, so they are always recorded, also when an account ends below its minimum. The
  account is then listed as overdrawn.

## 2. Schema

```
ledger Payouts {
  unit currency { scale: 8 }

  account org(id: uuid)
  account payee(id: uuid)
  account fees
  account provider(id: uuid)

  transfer Pay    { from org, to payee    fields { payment_id: uuid! } }
  transfer Fee    { from org, to fees     instant }
  transfer PayOut { from payee, to provider }
}

ledger Credits {
  unit credit
  account customer(id: uuid) { min: 0 }
  account sales
  transfer Purchase { from sales, to customer  instant }
  transfer Unlock   { from customer, to sales  instant }
}
```

- `unit credit` is one fixed unit. `unit currency` takes the unit with each transfer (`USD`) and
  keeps a balance for each. `scale` is the number of decimals, 0 to 8. Amounts are `int` (64 bit)
  in the smallest part, above zero, and an overflow is an error.
- An account without `(id: …)` is one account in each namespace.
- A transfer has two accounts and stays in one namespace. Several belong together by being
  dispatched together: all or none.
- **The store keeps the declaration.** `Migrate` writes each ledger's units, scale and minimums, and a transfer obeys
  what is stored, not what its own build declares. So a build from before a new `min` obeys it too.
  Accounts that are below a new minimum are listed as overdrawn.
- **A unit and its scale never change** once a transfer is posted: `Migrate` and `Start` refuse a build that
  declares others. The old numbers would mean other amounts. Another scale is a new ledger.
- **Yearly totals** are declared too. Section 9 has them.
- **`fields` hold facts that compare exactly:** an id, a text, a whole number, a boolean, a date and time, a declared enum, and a list of one of these, each
  required or not. Two calls with the same `TransferID` are then the same or not, without doubt. Free JSON, maps, objects, bytes, numbers with a
  fraction and Go types of the product's own are refused. Such data belongs to the product, which names it here by its id.
- **Refused by the parser, with file and line:** `@pii` in `fields` (the steps are permanent, so they
  hold ids and never names), an account or transfer declared twice, an unknown account, `from`
  and `to` the same account without an id, and a `timeout` on `instant`.

## 3. Use

Loom generates a command for each transfer, and one for each later step:

```go
loomgen.PostPay{TransferID: id, Org: org, Payee: payee, Amount: 125_00000000, Unit: "USD", PaymentID: p}
loomgen.SettlePayouts{TransferID: id, At: paidAt}
loomgen.FailPayouts{TransferID: id, Reason: "R03"}
loomgen.ReturnPayouts{TransferID: id, ReturnID: r, Amount: 125_00000000, Reason: "R10"}
```

- They are ordinary commands. A policy that returns one puts it in the transaction of the event it
  answers, so a payment cannot move on without its entry, and a refused transfer rolls both back.
- **`TransferID` is the key.** The same transfer again does nothing. The same id with other
  content is an error. `ReturnID` does this for each return. This is looked up before the state or a
  limit is, so a repeat gets the first answer also after later steps. What is compared is what the
  caller asked, without a date that Loom filled in.
  A command that Loom cannot write down at all, such as one with text that is not UTF-8 or with a date that JSON cannot carry, is refused for that
  reason, also if a transfer with its id exists: it has no content that could be compared.
- `At` is when it happened outside, and is now if unset. When Loom recorded it is kept as well. Banks
  report late, and sometimes a date before the step that came earlier. Loom keeps the date as reported,
  and counts the step from that date, or from the date from which the step before it counts if that is later.
- A handler can look up a transfer and a balance in the transaction that is under way
  (`loom.Transfer(ctx, …)`, `loom.Balance(ctx, …)`). The commands of a policy run after the commands that the
  caller dispatched, so a later command in the same dispatch does not see them yet. A caller that needs
  that dispatches the ledger's command itself, in its place.
- Loom's idempotency key for a whole dispatch works as before: a repeat under it does nothing, and
  does not reach the ledger's own comparison.
- Refusals are typed: `*loom.InsufficientError` (account, available, asked), `*loom.TransferStateError`,
  `*loom.TransferMismatchError`.
- Each step is an event in the log: `PayoutsPending`, `PayoutsSettled`, `PayoutsFailed` and
  `PayoutsReturned`. Processes and projections use them like any other.

## 4. Reading

- `Client.Balance` gives available, balance, and pending in and out.
- `Client.BalanceAt` counts the steps that count from a date or before, as far as they are known now. A late fact
  therefore changes the answer for an earlier date. `RecordedBy`, a position in the log, leaves out what was
  recorded after it.
- `Client.Statement` pages through the steps of one account in the order in which they were recorded, and
  shows both dates. A step that arrives between two pages comes at the end and is not missed.
- `Client.PendingTransfers(olderThan)` finds what waits too long.
- The gateway, GraphQL and MCP serve balance, statement and transfer under `@role` and `@allow`.
  The commands are for staff or internal use unless the schema says otherwise.
- **Amounts are exact everywhere.** JSON readers round large numbers, so REST, GraphQL and MCP carry amounts and
  balances as strings of digits in the smallest part, and refuse anything else.
- `loom ledger verify` compares the log, the entries and the balances in one snapshot of the store, so
  a transfer that commits meanwhile is no false alarm. It checks that the balances of each unit add up to zero
  (what is available does not). It only reads.
- `loom ledger rebuild` writes them again, on request: one account at a time, computed and put in place under
  the log lock, so that no transfer is overwritten and it can be stopped and repeated. It first holds the
  accounts that differ: until its balance is right again, a new transfer out of a held account that has a minimum is
  refused, so that nobody spends what is not there.

## 5. How it is kept

- **A transfer is a stream** of its own (type: the ledger, id: `TransferID`), with one event for each step.
  The steps are in the log, with versions, export and replay as for any stream.
- Two tables are written in the same transaction: `loom_ledger_entries`, one row for each account and
  step, append only; and `loom_ledger_balances`, one row for each account and unit.
- **A balance is changed by adding in the database**, never by reading it and writing it back. A missing
  row is put in at zero first (`ON CONFLICT DO NOTHING`), and then one statement adds, checks the minimum and
  checks that every sum still fits 64 bits. So the first debit of an account is checked like any
  other. SQLite turns a sum that is too large into a float, so the check is in the statement there too.
  A refusal rolls back the whole transaction. A new transfer is refused already at half of that range, so
  that a transfer that fails, times out or comes back always has room to be recorded.
- **Order of locks:** a ledger's command takes the log lock before it reads anything that it decides
  on, then appends, then changes the balance rows in the order of their keys. Two transfers therefore never
  spend the same money. All appends of a service already take turns on that lock, so a busy
  account adds no second queue. SQLite has one writer at a time.
- A plan runs a ledger's command as it runs any other: in a transaction that is rolled back, without the log
  lock on PostgreSQL. Nothing of the ledger stays.
- **The history cannot be deleted.** `DeleteStream` and its preview refuse a stream whose id a ledger's
  transfer has too, and say so: it deletes by id, whatever the type. Projections' `Rebuild`, retention and archiving
  leave ledgers alone. `Reset`, which empties the whole store, empties them as
  well, and keeps new transfers out while it does.
- Both stores. On PostgreSQL several processes may post; SQLite is for one process, as elsewhere in Loom.
- **Going back:** the tables are added first and trouble no older build. Once the first transfer
  is posted, the log holds events that a build without the ledger does not know, and Loom's release floor
  stops such a build from starting. So stop old builds before the first transfer, and go back only to
  a build that has the ledger.

## 6. Not in the first version

Settling a part of a transfer. Exchange between units. Closing a month. More than two accounts in one
transfer. Transfers between namespaces. Totals for a month or for a year that does not start in January. Balances spread over several rows for one
account: the log lock is the limit before that is.

## 7. Moving a credits service

The account goes on deciding. The ledger writes down what it decided, and proves it. Each step is
released and checked on a test system first.

1. The Loom version it has → the version with ledgers, nothing else.
2. The ledger is declared **without** `min`, with instant transfers only. A policy looks at each event that moves
   credits and posts the signed amount that the event says: into the customer's account, or out of it. It works out
   nothing again and looks up no earlier entry. The `TransferID` comes from the event (stream, version). Nothing
   can be refused, and the order does not matter.
3. A command posts the history through the same function, with the original dates. It gets the same ids,
   so it may overlap with step 2, stop, and start again. A check then compares both balances for
   every account until they agree.
4. `min: 0` is declared, as a second guard. A difference between the two then stops the command.

A clawback is a transfer of its own with the amount that was really taken, and names the grant in a field.
An event that moves nothing (a free unlock, its refund, a clawback with nothing left) posts nothing.

`applied_entries` and the balance in the account stay: they decide rightly also when one dispatch
holds several credit commands, as the refund of an invoice may. That each event carries the
whole list again is a fault of its own, and is fixed in the service without a ledger.

## 8. Moving a payouts service, later

What the ledger must be able to say, with the steps of section 1 alone:

| In the service | In the ledger |
|---|---|
| Payment processed | `Pay` pending, `Fee` |
| Batch finalized (sent) | `Pay` settles, `PayOut` to the provider is pending |
| The provider confirms it | `PayOut` settles |
| Not claimed yet (a wallet) | nothing: `PayOut` stays pending |
| Payment within the platform | `Pay` settles at once |
| Refused before it was paid | nothing: `Pay` stays pending, since the money is still owed. A failure fee is a `Fee` of its own |
| Refused after it was sent | together: `PayOut` fails, or is returned if it had settled; `Pay` returned, a new `Pay` pending that `replaces` it |
| Cancelled or written off | `Pay` fails, or is returned if it had settled; `Fee` returned |
| Replacement created, not released | nothing |
| Replacement released | together: the old `Pay` fails, the new one is pending |
| Covered by a payment that exists | the old `Pay` fails, and its `Fee` is returned |
| Reopened | a new `Pay`, and a new `Fee`, only if the old ones were taken off |

- **Each provider is an account**: a wallet provider, each bank account, checks. What it paid
  out can then be compared with its own statement. The payee's balance is the same whether
  `PayOut` is pending or settled, so it still agrees with the old ledger.
- To send a payment again, also through another provider, is a new `PayOut` with its own id. It is posted only
  after the one before failed or came back.
- What a provider charges the service is not what the service charges its customer. It stays out of the ledger, as
  today, until somebody wants it there.
- Amounts: a fee in percent may be kept without rounding, with eight decimals. Hence
  `scale: 8`, which leaves room for 92 billion in one balance. An amount that does not fit exactly is an error.
- Yearly earnings are a total (section 9) of `Pay`, by the year in which a payment was processed, which is its pending step.
  They also decide whether a tax form is asked for, so that decision reads the total in the transaction that is under way.
  Which accounts are one person stays the service's to know: it adds up their totals.
- The ledger runs beside the old one until every balance agrees.

## 9. Yearly totals

How much came into an account in a calendar year, for example what a payee earned, for a tax form:

```
ledger Payouts {
  …
  total earnings on payee by year("America/New_York") { pending Pay }
}
```

- It sums what the listed transfers bring **into** accounts of that kind, for each account and unit. What an account pays out is
  not in it. `pending` or `settled` in front of the transfers says which step counts, and the date of that step, as section 3 counts it,
  says the year. An `instant` transfer has both at once.
- **The zone is required**, because the year ends at a different moment in each. It is a name from the IANA list, and every
  process gives the same year, also on a machine without zone data.
- **A failure or a return is taken off in the year in which the transfer was counted**, not in the year in which it came back. So a payment of December
  that comes back in January lowers the old year. A transfer that fails before it was counted takes nothing off. No total falls below zero.
- A transfer that replaces another is counted by its own date. The caller who wants it in the old year gives that date as `At`.
- **It is not a materialized view of the database.** That is behind until it is refreshed, and SQLite has none. The total is a row,
  changed by adding in the database, in the transaction that records the step, under the same lock and with the same check of 64 bits. It never
  refuses a transfer for another reason.
- What was counted and what was taken off are kept apart: a total gives `counted`, `takenOff` and the `net` of the two.

Reading:

- `Client.Total` gives one account, unit and year. A handler or a policy reads it with `loom.Total(ctx, …)` in the transaction that is under way.
- `Client.Totals` pages through one year, also only those with a net of a given amount or more, or for a list of accounts. Who
  belongs together, and what limit the law sets, the product knows.
- `RecordedBy`, a position in the log, gives the total as it was known then, which is what was filed.
  `Client.TotalChanges` lists the steps that were recorded after such a position and changed a year, with both dates. That finds what
  needs a corrected form.
- REST, GraphQL, MCP, the console, `loom ledger verify` and `loom ledger rebuild` treat a total as they treat a balance.

Changing it:

- The store keeps the declaration, as for a minimum: a transfer obeys what is stored, so a build from before a new total keeps it right too.
- A total that is declared after transfers were posted is filled from the entries by `loom ledger rebuild`, one account at a time, while transfers
  go on. Until it is complete, reading it is an error that says so, never a number that is too small.
- The kind of account, the transfers, the step and the zone of a total do not change. `Migrate` and `Start` refuse a build that declares others
  under the same name. Another rule is another total.
- The parser refuses, with file and line: a total declared twice, an unknown account, transfer or zone, a transfer that does not go to that kind of
  account, and a total without transfers.
