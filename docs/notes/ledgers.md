# Ledgers: when to use one, and how to move to it

A `ledger` is for what must not be lost or made: money, credits, stock. The
[README](../../README.md#ledgers-money-credits-and-stock) has the schema, the commands and the reads.
[ADR 0023](../adr/0023-a-transfer-is-a-stream-and-balances-are-written-with-it.md) says how it is kept. This page says
when to use one, how to bring in balances that you have already, and what to do when something waits or an
account is below its minimum.

- [A ledger, a record or an aggregate](#a-ledger-a-record-or-an-aggregate)
- [A payment that waits, settles and comes back](#a-payment-that-waits-settles-and-comes-back)
- [Move a balance that you keep today](#move-a-balance-that-you-keep-today)
- [Old balances without their history](#old-balances-without-their-history)
- [An overdrawn account](#an-overdrawn-account)
- [A transfer that waits](#a-transfer-that-waits)
- [Payouts through providers](#payouts-through-providers)
- [Limits](#limits)

The code here is run by `TestLedgerExample`, on PostgreSQL and SQLite.

## A ledger, a record or an aggregate

| Ask | Use | Example |
| --- | --- | --- |
| Does an amount go from one place to another? Would somebody ask where it went? | a `ledger` | payments, credits, vouchers, pieces in a warehouse |
| Does it go through steps, with rules about which one may come next? | an `aggregate` | an invoice, an order, a payment that somebody approves |
| Is it one value that somebody sets, and only the newest one counts? | a `record` | how long a customer has to pay, an address |

They work together. The aggregate decides that an invoice is paid. A policy posts the transfer in the same transaction, so there is never
one without the other. The aggregate says what state the payment is in for your product, and the ledger says who has the money.

A balance in a `record` or an aggregate is one number that a handler changes. Nothing compares it with the other side, a
command that is repeated counts twice unless you prevent that, and a payment that comes back needs code of its own. `go tool loom adopt` finds
such a number (rule `hand-kept-balance`). A count that nobody pays with, such as how often somebody signed in, needs no ledger.

## A payment that waits, settles and comes back

The [billing example](../../internal/e2e/billing/schema/billing.loom) has all three. The invoice is an aggregate, the customer's terms are a record, and
what was paid is a ledger:

```
ledger Payments {
  unit currency { scale: 2 }

  account customer(id: uuid)
  account revenue

  transfer Payment {
    from customer, to revenue
    fields { invoice_id: uuid! }
  }

  settle @role(finance)
  fail @role(finance)
  return @role(finance)
}
```

| What happens | Command | Customer | Revenue, available | Revenue, balance |
| --- | --- | --- | --- | --- |
| The invoice of 42.00 is paid | the policy `postLedger` returns `PostPayment` | -4200 | 0 | 4200 |
| The bank says that it arrived | `SettlePayments` | -4200 | 4200 | 4200 |
| Days later 12.00 come back | `ReturnPayments`, with a `ReturnID` | -3000 | 3000 | 3000 |
| The rest comes back | `ReturnPayments`, with another `ReturnID` | 0 | 0 | 0 |

If the bank refuses the payment before it arrived, that is `FailPayments` in place of the second line. Whoever reads the bank's report sends these commands, with the date
of the bank as `At`. A report that is read twice does nothing the second time.

The commands of a policy run after all commands that the caller dispatched. So to pay and settle in one dispatch, post the transfer yourself and not by a policy.

## Move a balance that you keep today

The [credits example](../../internal/e2e/credits/schema/credits.loom) kept the balance of each customer in an aggregate. That one goes on deciding. The ledger writes down what
it decided, and proves it. Release and check each step before the next one.

**1. Take the Loom version that has ledgers**, and change nothing else.

**2. Post what happens from now on.** Declare the ledger **without** a `min`, with `instant` transfers. A policy looks at each event that changes the balance, and posts the amount
that the event says. It works out nothing again and looks up no earlier entry. Without a minimum no transfer is refused because an account has too little, and the
order does not matter: until the history is in, a customer who spends is below zero in the ledger.

```
ledger Credits {
  unit credit

  account customer(id: uuid)
  account sales

  transfer CreditIn { from sales, to customer  instant }
  transfer CreditOut { from customer, to sales  instant }
  transfer Clawback { from customer, to sales  instant  fields { grant_id: uuid! } }
}
```

```go
// movement is the transfer that says what an event did to the balance, nil if it moved
// nothing. The policy and the import both call it. So an event has the same transfer,
// with the same id, date and amount, whoever posts it and however often.
func movement(namespace string, customer uuid.UUID, version int, at time.Time, data any) (loom.Command, error) {
	id := uuid.NewSHA1(customer, fmt.Appendf(nil, "credits %d", version)) // the event: its stream and version
	account := loomgen.CreditsCustomer(customer)
	var moved int64
	switch e := data.(type) {
	case *loomgen.CreditsGranted:
		moved = e.Moved
	case *loomgen.CreditsSpent:
		moved = e.Moved
	case *loomgen.CreditsCorrected:
		moved = e.Moved
	case *loomgen.CreditsClawedBack:
		if e.Moved == 0 {
			return nil, nil // there was nothing left to take
		}
		return &loomgen.PostClawback{Namespace: namespace, TransferID: id, Customer: account, Amount: -e.Moved, At: at, GrantID: e.GrantId}, nil
	default:
		return nil, fmt.Errorf("no movement is known for %T", data)
	}
	switch {
	case moved > 0:
		return &loomgen.PostCreditIn{Namespace: namespace, TransferID: id, Customer: account, Amount: moved, At: at}, nil
	case moved < 0:
		return &loomgen.PostCreditOut{Namespace: namespace, TransferID: id, Customer: account, Amount: -moved, At: at}, nil
	}
	return nil, nil
}
```

```go
// post is every reaction of the policy. The commands join the transaction of the event.
func post(evt *loom.Event) (loom.Commands, error) {
	cmd, err := movement(evt.Namespace, evt.AggregateID, evt.Version, evt.At, evt.Data)
	if err != nil || cmd == nil {
		return nil, err
	}
	return loom.Issue(cmd)
}
```

Three things matter in `movement`:

- **The `TransferID` comes from the event**, its stream and version. So the event has one transfer, whoever posts it.
- **The date is that of the event**, also in the policy. If the policy left `At` out and the import gave it, the two would differ, and the import would end with a
  `*loom.TransferMismatchError`.
- **The amount is what really moved.** A clawback of 80 from a customer who has 50 takes 50. An event that moves nothing posts nothing.

Two clawbacks in one dispatch are right because the aggregate decides: the second one sees what the first has left. A policy or a handler that asked the ledger would not, since the transfer of
the first is posted after both commands.

Run `Migrate` before the new build starts, and give the roles [their rights](../../CHANGELOG.md#before-you-use-a-ledger) (step 3 there). The build posts with the first event that moves something. Give that build and each later one a `Config.Release`, a later one a higher number.

If every build has a number: For a ledger, `Start` refuses every build with a lower number than the build that posted to that ledger first, whichever of its four events that was.
A later build that takes the first settlement, failure or return does not raise that number. For every other event type, `Start` refuses every build with a lower number than the build that wrote that type first.
Of all these numbers of the service the highest counts. If a build without a number has ever posted, `Start` gives no such guarantee, in either direction.
So state a number before the first transfer, and run `Migrate` before each deployment ([the rule](../adr/0013-an-event-type-has-a-release-floor.md#the-rule)).

An old build that already runs goes on, and posts nothing for its events: the import finds those too.

**3. Bring in the history, with its dates.** The import posts old events through the same function:

```go
// ImportHistory posts the events after a position in the log, at most limit of them, in one
// dispatch: all or none. It returns the position to go on from, which is after itself at the
// end of the log. What is posted already does nothing, so it may stop anywhere, begin
// again from 0 and run beside the policy.
func ImportHistory(ctx context.Context, cli *loom.Client, after int64, limit int) (int64, error) {
	entries, err := cli.QueryLog(ctx, loom.LogQuery{AggregateType: "Customer", AfterSeq: after, Ascending: true, Limit: limit})
	if err != nil {
		return after, err
	}
	next := after
	var cmds []loom.Command
	for _, e := range entries {
		customer, err := uuid.Parse(e.AggregateID)
		if err != nil {
			return after, err
		}
		data, err := decode(e)
		if err != nil {
			return after, fmt.Errorf("event %d: %w", e.GlobalSeq, err)
		}
		cmd, err := movement(e.Namespace, customer, e.Version, e.At, data)
		if err != nil {
			return after, fmt.Errorf("event %d: %w", e.GlobalSeq, err)
		}
		if cmd != nil {
			cmds = append(cmds, cmd)
		}
		next = e.GlobalSeq
	}
	if len(cmds) > 0 {
		if err := cli.Dispatch(ctx, cmds...); err != nil {
			return after, err
		}
	}
	return next, nil
}
```

Call it until the position does not change, from 0. It may stop at any moment, begin again, overlap with what the policy posts, and run twice at once: a transfer that is there already does nothing. Each page is one
dispatch, so keep it to a few hundred events: all other transfers wait while one is posted. Run it from 0 again after the last build without the ledger has stopped, since that one posted nothing for its events.

If an event has had several versions, look at the entry's `SchemaVersion` before you decode it. A balance at a date (`Client.BalanceAt`) and a yearly total then count each old transfer
when it happened. A statement is in the order of recording, so there the history comes when it was imported, and each line has both dates.

**4. Compare** both balances of every account, until they agree:

```go
// Difference is a customer whose two balances do not agree.
type Difference struct {
	Customer        uuid.UUID
	Account, Ledger int64
}

// Differences compares what each customer has with what the ledger says. The two are read
// one after the other, so look again at a customer who was spending meanwhile.
func Differences(ctx context.Context, cli *loom.Client, namespace string) ([]Difference, error) {
	rows, err := loom.Every(ctx, cli.ListEntities("Customer"), loom.Query{Namespace: namespace})
	if err != nil {
		return nil, err
	}
	var out []Difference
	for _, row := range rows {
		id, err := uuid.Parse(row.ID)
		if err != nil {
			return nil, err
		}
		var customer loomgen.Customer
		if err := json.Unmarshal(row.Data, &customer); err != nil {
			return nil, err
		}
		ledger, err := cli.Balance(ctx, namespace, loomgen.CreditsCustomer(id), "")
		if err != nil {
			return nil, err
		}
		if ledger.Balance != customer.Balance {
			out = append(out, Difference{Customer: id, Account: customer.Balance, Ledger: ledger.Balance})
		}
	}
	return out, nil
}
```

A difference that stays has a cause: an event that `movement` does not know, or a balance that was changed without an event. Find it, and do not correct the ledger until the numbers match.

**5. Declare the minimum**, `account customer(id: uuid) { min: 0 }`, and run `Migrate`. It is a second guard. The aggregate goes on deciding, and if the two ever differ, the transfer is refused
with a `*loom.InsufficientError` and takes the event and the command back with it. `Client.OverdrawnAccounts` should have been empty before that.

## Old balances without their history

If the old events are gone, post one transfer for each account, from an account of your own such as `sales` or one that you declare as `opening`:

- `TransferID` from the account, for example `uuid.NewSHA1(customer, []byte("opening balance"))`. A second run then does nothing, and one with another number is refused.
- `At` is the date on which the balance was right. `Client.BalanceAt` has nothing before it.
- A balance below zero is a transfer in the other direction. An account with a `min` refuses that, so declare the `min` afterwards. The account is then listed as overdrawn, which is true.
- A payment that is still under way is not part of the opening balance. Post it as pending, with its own date, so that it can settle or fail.

Post what happens from that date on through a policy, as in step 2.

## An overdrawn account

An account with a `min` can still have less than that: a payment came back after its money was spent, the `min` was declared later, or an old balance was below it. Loom records what has happened and never refuses a return for
it. Then:

1. Find them: `Client.OverdrawnAccounts`, `loom ledger overdrawn`, or the Ledgers tab of the console. Look at them each day.
2. Nothing new goes out of such an account until it has enough again. What comes in is added as always, so the next payment may be all that is needed.
3. See what led there with `Client.Statement`.
4. If the money has to come from somewhere, that is a transfer: the customer pays, or you bear the loss and post it from an account of your own, which you declare for that.

Never correct a balance by hand, and do not leave out a return because of the minimum. If an account is wrong and not only low, run [`loom ledger verify`](../../README.md#proving-the-balances).

## A transfer that waits

A pending transfer waits for ever unless its declaration has a `timeout`. That is right for a payout: the bank may still make it.

1. Watch the gauge `loom.ledger.pending`, and list what waits too long with `Client.PendingTransfers(ctx, olderThan, after, limit)`, `loom ledger pending` or the console.
2. Ask the bank or the provider what became of it. Settle it or fail it with what they say, and with their date.
3. Do not fail it because it is old. If the money arrives after all, it was paid and is free to be spent again.
4. To pay again, first record that the old one failed or came back, then post a new transfer that `Replaces` it. The two can go in one dispatch, in this order.

A command that you schedule for a transfer, such as a settle for tomorrow, fires after all that is due earlier for the same transfer, its timeout too, with the [limits](../../README.md#timers) that this order has for an aggregate. If the ledger refuses it, it is a
[dead letter](../../README.md#dismissing-a-dead-letter) with the code of the refusal: put right what the error names and redrive it, or dismiss it.

Declare a `timeout` only where nobody outside can still complete the transfer, such as credits that are reserved while somebody looks at a page.

## Payouts through providers

A service that pays people out has more to say than paid and not paid. The steps are enough for it. This is with the accounts `org`, `payee`, `fees` and `provider(id)`, and the transfers `Pay` (from org to payee), `Fee` (from org to
fees, instant) and `PayOut` (from payee to provider):

| In the service | In the ledger |
| --- | --- |
| A payment is processed | `Pay` is pending, and `Fee` |
| Its batch is sent | `Pay` settles, `PayOut` to the provider is pending |
| The provider confirms it | `PayOut` settles |
| The payee has not claimed it yet | nothing: `PayOut` stays pending |
| It stays within the platform | `Pay` settles at once |
| It is refused before it was paid | nothing: `Pay` stays pending, since the money is still owed. A fee for the failure is a `Fee` of its own |
| It is refused after it was sent | together: `PayOut` fails, or is returned if it had settled; `Pay` is returned; a new `Pay` is pending and replaces it |
| It is cancelled or written off | `Pay` fails, or is returned if it had settled; `Fee` is returned |
| A replacement is created, and not released | nothing |
| The replacement is released | together: the old `Pay` fails, and the new one is pending |
| A payment that exists covers it | the old `Pay` fails, and its `Fee` is returned |
| It is reopened | a new `Pay` and a new `Fee`, only if the old ones were taken off |

- **"Together" is one dispatch**, in this order. All of it is recorded, or nothing.
- **Give each provider an account of its own.** What it paid out can then be compared with its statement.
- **Sent again, also through another provider, is a new `PayOut`** with its own id, after the one before failed or came back.
- **Set `Replaces` whenever a transfer takes the place of another one.** Loom then refuses it while the old one is still owed, and refuses a second one.

## Limits

A ledger does not do these things:

- settle a part of a transfer (a return may be in parts);
- exchange one unit for another;
- close a month, so that nothing is recorded in it any more;
- move an amount between more than two accounts in one transfer: dispatch several together;
- transfer between namespaces;
- keep totals for a month, or for a year that does not begin in January;
- spread the balance of one busy account over several rows. All transfers of a service take turns on its log lock, and that is the limit before a row is
  ([what a transfer costs](../measurements/ledger.md)).

It is no accounting software either. Tax, reports, exchange rates and payment files stay in your product.
