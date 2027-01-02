---
summary: What each loom feature does, the hand-written code it makes unnecessary, the release that brought it, and the `loom adopt` rule that finds the old pattern.
---

# Loom features, and what they make unnecessary

Every service on loom pins a loom version and gets whatever that version
does. This guide is what a service may be writing by hand that its loom
already does. Run `go tool loom adopt` in a service's repository to list
the places (file:line, the feature to use, the lines involved); it reads
only and is advice, not a check.

Each entry says what the feature does, what it makes unnecessary, the
release that brought it, and the `loom adopt` rule that finds the old
pattern where one exists. A release that adds a feature adds its entry
here and, where it can, an adopt rule (see the CHANGELOG).

## Work that recurs

### Schedules and `Client.Every`

**Since** v0.91.0 (`schedule`), v0.95.0 (`Client.Every`) · **adopt rules**
`ticker-goroutine`, `self-rearming-timer`

A command or a function run every so often, on one instance of the
newest generation alive. A tick that fails is retried at the next tick:
the series never ends because one link failed.

Makes unnecessary: a goroutine looping on `time.NewTicker` on every
instance (each doing the work, or racing to); a singleton "tick"
aggregate whose handler re-arms itself with `loom.After` (its chain ends
the first time a link fails, and comes back only on the next deploy);
a boot-time dispatch from `main` to start the chain.

```go
// before: every instance, failures only logged
t := time.NewTicker(time.Minute)
for range t.C { _ = sweep(ctx) }

// after: one instance, the next tick is the retry
cli.Every("client-sweep", time.Minute, sweep)
```

```
// or in the schema, when the work is a command
schedule clientSweep every 1m -> SweepClients @in(platform)
```

A cache each instance keeps in its own memory is not this: each instance
must refresh its own, and its ticker stays.

### Timers side by side

**Since** the next release (`Config.TimerConcurrency`)

**Do not wait, inside an open transaction, for something that a timer or a process has to do first**, in a handler, a
reaction or any other code. This holds for every setting, also for one timer at a time: the store cannot see such a wait, and it can
last for ever. For example, the transaction holds the row of a timer that another timer cancels too, and that one then takes the only slot. Or it cancels
more than 500 earlier timers of one instance and waits for a later one. `v0.223.0` got through both, so look for such code
before you upgrade. Commit first, then wait ([why, and what to do](cloud-run.md#waits-inside-a-transaction)).

One client fires one timer at a time, on every pool and on both stores: due commands, schedules,
`Client.Every` functions and `@retry` reactions together. Set `Config.TimerConcurrency` above 1 to fire that many
side by side. A call that hangs then delays none of the others while a slot is
free. Functions and reactions that run at once must guard what they share. Commands to the same aggregate instance keep their due order, and instances take
turns, so a large backlog of one delays no other for long. On SQLite, what
a killed process was firing is fired again at the next process's first poll.

Makes unnecessary: a goroutine started inside an `Every` function so that a slow
sweep does not hold up the rest (it outlives the tick, and `Close` does not wait
for it); a second service for the slow ones.

```go
loom.New(loom.Config{DB: pool, Registry: reg, TimerConcurrency: 4})
```

`Start` lowers it, with a warning, on a pool that is too small for it
([connections](cloud-run.md#postgres-connections),
[measurements](measurements/timers.md)).

**What it costs:** a service on PostgreSQL with nothing set fires timers about 6 to 7 percent slower than `v0.223.0`, 0.03 to
0.05 ms for each, and about 9 percent slower on a pool of 4 beside 8 processes. Each claim now checks that no earlier timer of the
same instance is still to fire ([measurements](measurements/timers.md#one-at-a-time-by-default)).

## Instances that wait or must be watched

### `@loop` aggregates, waits and approvals

**Since** v0.99.0 (`@loop`), v0.110.0 (per-instance runner, `WaitFor`),
v0.111.0 (approvals) · **adopt rules** `timer-policy`,
`self-rearming-timer`

A `@loop` aggregate's look is called for each live instance: at least
every minute, within a second of an event for it, and at the first
deadline among its waits. It reads how the instance stands and returns
the next step. A wait (`loom.WaitFor`) has a name, an owner and a
deadline, kept by loom with the instance; a passed deadline calls the
look, told the wait expired. An approval is a wait with a record: who may
answer, and what happens at the deadline.

Makes unnecessary: a `policy <name>Timer` block listing every event that
arms or cancels a timer; the handlers that arm and cancel it; the sweep
that finds instances whose timer was lost and re-arms them; chains of
events between processes standing in for "what should happen next".

```
// before: a timer armed and cancelled by hand
policy holdTimer {
  on ItemHeld -> ArmHold
  on ItemReleased -> CancelHold
}
```

```
// after: the look decides from how the item stands
aggregate Item @loop { … }
```

```go
func (l *Look) LookItem(ctx context.Context) (loom.Commands, error) {
	told := loom.LookingAt(ctx)
	if _, late := told.ExpiredWait("hold"); late {
		return loom.Issue(&loomgen.ReleaseItem{…})
	}
	state, _, err := loom.Load(ctx, "Item", told.Namespace, told.ID)
	if err != nil {
		return nil, err
	}
	if item := state.(*loomgen.Item); item.Held {
		wait := loom.Wait{Name: "hold", Owner: "reviewer", Deadline: item.HeldAt.Add(time.Hour)}
		if err := loom.WaitFor(ctx, wait); err != nil {
			return nil, err
		}
	}
	return nil, nil
}
```

### Supervision: `@supervised_by`

**Since** the release after v0.126.0 · **adopt rule** none yet

A `@loop` aggregate names its parent: `aggregate Item @loop
@supervised_by(Goal, goal_id)`. A child that is parked (its looks failed
ten times in a row), reaches its end, or has a wait run out unanswered
brings its parent's look forward, and the parent is told which children
and why (`Looking.Children`, `Looking.ChildNotes`). The parent decides
with commands, or `loom.RestartChild`.

Makes unnecessary: watchdogs that sweep for stalled or stuck children and
nudge their parents; parents polling their children's state.

```go
func (l *Look) LookGoal(ctx context.Context) (loom.Commands, error) {
	for _, ch := range loom.LookingAt(ctx).Children {
		if ch.Parked {
			loom.RestartChild(ctx, ch.ChildRef) // or cancel it, or ask a person
		}
	}
	return nil, nil
}
```

### Commands that wait across a deploy: `@v` and `upcast` on commands

**Since** the release after v0.127.0 · **adopt rule** none yet

A timer, batch item or plan holding a command is stored with the
command's `@v`, and a stored command behind the current version is lifted
through its declared `upcast X @from(n)` hops (the `CommandUpcasts` stub)
before the handler sees it. `Migrate` refuses, naming the command and the
stored rows, while one holds a version no hop brings forward. Rows stored
before the version existed read as v1. A hop must keep `aggregate_id` and
`namespace`: a timer waits in the order of the instance that its stored form names.

Makes unnecessary: keeping a command's fields additive forever because a
timer might still hold the old shape; draining timers and waits before a
deploy; a handler that accepts two shapes of its own command.
### Agent steps: `agent` and Mesh

**Since** the release after v0.127.0 · **adopt rule** none yet

A `@loop` aggregate declares `agent triage { kind: "triage", deadline:
30m }`. Its look asks with the generated `AskItemTriage(ctx, ask)`; loom
records the request, offers one Mesh job of the kind under an
idempotency key, and waits on `mesh` until the deadline. Mesh's signed
hook, mounted with `graphql.MeshHooks`, records the outcome and looks at
once; an agent that never answers is expired and the look told. The look
reads `LookingAt(ctx).Agent("triage")`. `loomtest` tests the decision
with `mesh.Fake` or a recorded outcome, and no database.

Makes unnecessary: a hand-written Mesh client, offer idempotency keys,
a hook handler with HMAC checks and seq dedupe, a table of jobs in
flight, and a sweeper for agents that never answered.

```go
func (l *Look) LookItem(ctx context.Context) (loom.Commands, error) {
	told := loom.LookingAt(ctx)
	triage, asked := told.Agent(loomgen.ItemTriageAgent)
	switch {
	case !asked || !triage.Settled():
		return nil, loomgen.AskItemTriage(ctx, loom.AgentAsk{}) // a no-op while open
	case triage.Status == loom.AgentFinished:
		var v Verdict
		if err := triage.Result(&v); err != nil {
			return nil, err
		}
		return loom.Issue(&loomgen.Triage{Verdict: v.Label /* ... */})
	}
	return nil, nil // failed or expired: decide what happens instead
}
```

### Held resources: `resource`, `Hold`, `Restart` and `Release`

**Since** unreleased · **adopt rule** none

A `@loop` aggregate declares `resource pod { driver: "podman" }`, and its look
calls `loom.Hold(ctx, "pod", spec)`. Loom commits the intent with the look's
commands. A client with `Config.ResourceRunner`, whichever replica leads the
processes, then starts the instance, probes it,
adopts it after a crash of the controller and stops it at `loom.Release` or
`loom.LookDone`. The look reads `LookingAt(ctx).Resource("pod")` and
`ResourceNotes`. Drivers are `providers/proc`, `providers/podman` or your own
`loom.ResourceDriver`. Operators use `cli/resources` and the console's Resources
tab.

Makes unnecessary: recording "about to start" and "started" as events of your
own; start-or-find by name; polling for liveness in a look; a stopping phase; a
sweeper that removes orphans by a name prefix.

It is opt-in, and an operator has to bind and trust the store first. An uncertain
start can need a person. It does not provide readiness, start order, lifetimes or
handover between loops. At 10,000 held attempts a round of probes took 8 to 11 s
on PostgreSQL. On SQLite it took 87 s, longer than `LoopEvery`. The real-driver
and Mesh gates are open. See
[held resources](notes/held-resources.md) for the setup, driver guarantees,
limits and runbook.

### Time in a bubble: `loomtest` and `testing/synctest`

**Since** the release after v0.127.0 · **adopt rule** none yet

`loomtest.LoopOf(t, reg, "Item", ns, id)` looks at one instance of a
`@loop` aggregate with no database, by the runner's own rule (one
`loom.LookTurn` per look). `RunFor(d)` makes each look as it falls due —
the minute, a second after an event, a wait's deadline, the backoff, the
day a parked instance waits — and fires each `loom.At` / `loom.After`
timer at its time. Inside `synctest.Test` the clock is the bubble's: a
week of looks runs in milliseconds, the same way every run.
`loomtest.Timers` does the same for the timers a reaction returns.

Makes unnecessary: `time.Sleep` in tests of a backoff, a deadline or an
expiry; an injected clock threaded through looks and reactions;
end-to-end tests against Postgres to check when a look happens.

```go
func TestItemReleasedAfterADay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := (&loomtest.Reader{}).AddAggregate("Item", "shop", id, &loomgen.Item{Held: true, HeldAt: time.Now()})
		item := loomtest.LoopOf(t, reg, "Item", "shop", id).Reading(reader)
		item.RunFor(24 * time.Hour)
		if last := item.Looks()[len(item.Looks())-1]; len(last.Commands) != 1 {
			t.Fatalf("at the day the look answered %v", last.Commands)
		}
	})
}
```

### Reproducible workflow faults

Use `loomtest.NewFaultSchedule(seed, start)` to script checkpoints with
`At` and deliveries with `Message`. Each callback receives its scheduled
time. `MessageResult` also logs the callback's result, such as a stored
inbox cursor.

```go
s := loomtest.NewFaultSchedule(280, start)
worker, err := s.OpenWorkflowClaimant(cfg) // Registry and a disposable SQLitePath or DB
if err != nil {
	t.Fatal(err)
}
t.Cleanup(func() { _ = worker.Close() })
if err := worker.Client.Migrate(ctx); err != nil {
	t.Fatal(err)
}
// Dispatch the fixture command that opens the loop before running the script.
s.MessageResult(time.Second, "review report", func(time.Time) (string, error) {
	cursor, err := worker.Client.DeliverWorkflowMessage(ctx, aggregate, namespace, id, report)
	return fmt.Sprintf("cursor=%d", cursor), err
}, 2*time.Second, 11*time.Second)
s.Message(2*time.Second, "completion notification", nil) // dropped
s.At(13*time.Second, "restart before acting", func(time.Time) error {
	next, err := worker.Restart()
	if err != nil {
		return err
	}
	worker = next
	_, err = worker.Poll(ctx, 1)
	return err
})
if err := s.Run(t.Logf); err != nil {
	t.Fatal(err)
}
```

Offsets are relative to `start`. Delays are relative to the send. The
example delivers the report at +3s, repeats it at +12s with the same
cursor, and reopens the client at +13s. Deliveries at the same instant
use the seed to choose their order. Checkpoints follow them in registration
order. To replay a failure, use the seed and start from the trace, the same
script and Go toolchain, and a fresh fixture.

Open two claimants on the same store and service to exercise a takeover.
From one checkpoint, run the first `Poll` in a goroutine and wait for its
look handler to signal entry. Leave that handler blocked on a channel
while the second claimant polls during and after the lease. Release the
handler and join the poll before closing or restarting it. The schedule
advances workflow clocks without sleeps or updates to stored deadlines.
`Restart` closes the claimant's SQLite handles or PostgreSQL pool and opens
fresh connections to the same store. Each PostgreSQL claimant copies the
configuration of `cfg.DB` into its own pool. The caller still owns `cfg.DB`.
Use connection hooks for any session setup the claimant needs. Inspect
`LoopDue`, `WorkflowInbox`, and committed state to verify that the retry,
pending messages, and waits survive the restart.

Use claimants for manually polled workflow turns. They do not drive other
background runners. Workflow queries sample the fixture clock at microsecond
precision. The fixture rejects uses of `now()` and `clock_timestamp()` in
statement forms it cannot bind. PostgreSQL dispatch can batch multiple
events and read a snapshot and its event tail in one query. Lease and retry
timing follow the schedule. The look handler's context deadline counts down
in wall-clock time. Migration SQL, database defaults, and other application
clocks use their normal clocks. Set `mesh.Fake.Clock` to `s.Now` to share the
schedule's time with a fake provider. No schema migration is needed for
existing stores.

In database-free scenarios, `RunFor` and `RunUntil` compare the fake's
recorded end time with the request deadline. Leave `mesh.Fake.Clock`
unset in a `testing/synctest` bubble so the fake records the finish on
the same clock as the look. A job that ends at 29m30s is visible at a
look scheduled for 30m, with `EndedAt` at 29m30s and
`Told().At` at 30m. The fake finish does not wake the look, so timers due
in between still run before that look. A real Mesh hook can wake the loop
on delivery and only settles a request before its deadline on the store
clock. An end at or after the deadline causes expiry in the fake scenario.
An explicit `Look(at)` treats the pending outcome as delivered at `at`.
With the same 29m30s finish, supplying 30m as the explicit delivery time
expires the request.

#### Group and provider conformance

Run the bundled synthetic conformance cases from the module root.

```sh
LOOM_TEST_STORE=sqlite go test . -run '^TestWorkflowT02' -count=1 -v
```

For both stores, leave `LOOM_TEST_STORE` unset and set `LOOM_TEST_PG` to the
disposable PostgreSQL server used for tests. The trace reports the seed,
delivery cursors and completed case counts. Expect all eight cases per
store. A skipped PostgreSQL test leaves that store unverified.

The fixture drives real grouped operations, process checkpoints, effect
receipts and durable retry timers. Its synthetic provider models acceptance,
status and stop receipts. For example, both tenants start with Build
0/1 and Quality 0/2. After a lost notification, north's scheduled probe
recovers Compile, leaving Build 1/1 and Quality 1/2. A stuck Monitor then
expires. After takeover and replay, north has one repair and a confirmed
stop, and south has one integration.

Use the same pattern with your own commands and provider adapter. Persist
the start command with the operation turn, use `OnceReconciled` for provider
acceptance and give lost finishes an owned wait or deadline. Use the frozen
plan to choose compatible reports after restart. Run provider compatibility
tests separately to verify the real provider's key, status and stop
contracts. No schema migration is needed for these conformance changes.

## Calling the outside world

### Effects: `loom.Once`

**Since** v0.7.0 · **adopt rule** none yet

A call to the outside world from a process reaction, made at most once
per reaction step and journaled: a retry of the reaction replays the
recorded result instead of calling again. Declared `effect <name>` on the
process; `@idempotent` or a `Reconcile` hook settles one left in doubt.

Makes unnecessary: idempotency keys and "already sent?" tables kept by
hand; a status field on an aggregate recording that a call was made.

### Uncertain provider acceptance with `loom.OnceReconciled`

**Since** unreleased

Use `OnceReconciled` for process effects whose provider can accept a
request even if the reply is lost. Loom's effects journal stores `intent`,
`provider_key`, and `submit_until`. The reaction looks up acceptance by
that key after an interrupted submission. The process timer and redrive
ladder wait durably for a live lease to expire without spending an
attempt or ladder step. Use `@retry` or `RedriveLadder` to retry
inconclusive lookups. The provider must deduplicate by the key.
`ReplayProcess` parks blocked replay deliveries for inspection.
[Usage and recovery timeline](../README.md#recovering-uncertain-provider-acceptance).

### Durable retries and `NotYet`

**Since** v0.52.0 (`@retry`), v0.91.0 (`NotYet`) · **adopt rule** none yet

`@retry(max, min..max)` on a process retries a failing reaction with
backoff, durably, then dead-letters it. A reaction with nothing to do yet
returns `loom.NotYet("what it waits for")` and is retried the same way.

Makes unnecessary: retry loops with sleeps inside a reaction; a backoff
ladder kept as fields on an aggregate; a timer armed to look again.

### Versions of loops, plans and deliveries

**Since** unreleased · **adopt rule** none yet

`@v(n)` on a `@loop` aggregate or a process declares its version. A loop instance keeps
the version that it began with, and an operation plan that of the look that froze
it. Rows from before have none, which means 1. The first release that declares a
version writes a [release floor](../README.md#execution-semantics-there-are-exactly-three), so that an
older build that states a release refuses to start. A build with no release is not
protected. An instance is looked at by the look of its version. One that no look of
the build fits is [held](notes/workflow-recovery.md#an-instance-that-no-handler-fits) until a build
that has it is deployed, or an operator [migrates](notes/workflow-recovery.md#migrating-an-instance-to-another-version)
the instance, and `loom workflow versions` counts the open work at each version.
A delivery to a process keeps the version it began with through a retry, a crash, a dead letter and
a redrive, so an effect in doubt is settled under the name that it was begun with. One that no
reaction of the build fits becomes a [dead letter](notes/workflow-recovery.md#a-delivery-that-no-handler-fits).
Declare `@v(1)` on a process one deploy before `@v(2)`.
A look can say which children of a plan this build can run (`OperationAdvance.Supports`). One that it
cannot [holds the operation](notes/workflow-recovery.md#an-operation-with-a-child-that-the-build-cannot-run)
before anything of it is advanced. An operator can [move an open operation's policy](notes/workflow-recovery.md#migrating-the-policy-of-an-operation)
to another revision with a registered function. That leaves a record, and the frozen plan as it was. The first one
also leaves a release floor, so that a Loom from before such migrations refuses to start, if both builds state a release.
Roll a version out in two deploys, so that a rollback holds nothing
([guide](notes/workflow-versions.md),
[ADR 0022](adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md)).

Makes unnecessary: a version field kept on an aggregate to know which rules it
began under.

### The reactions that wait, and why

**Since** unreleased · **adopt rule** none yet

`Client.Retries`, `GET /retries`, the console's Issues tab and
`loom workflow retries` list the reactions that wait to run again: process,
event and position, aggregate instance, attempts made and allowed, the last
`NotYet` reason or error, and the next time, or that it runs now. The list is
paged, and filtered by namespace, process and aggregate instance.
`loom workflow inspect` shows those of its instance.

A reason is shown to operators, as errors are. The event's payload is never
listed. The values of its `@pii` fields that Loom recognises in the reason are
replaced, but a search cannot recognise every form, so do not write personal data
into one ([what it looks for](../README.md#seeing-why-a-reaction-waits)).

Makes unnecessary: a status field or a log line that says what a reaction
waits for; a query on `loom_timers`.

### Background-work hooks and the redrive ladder

**Since** unreleased · **adopt rule** none yet

`Config.OnDeadLetter`, `OnRunnerLag` and `OnEffectInDoubt` are called
once per occurrence, by the process lease holder, when a letter parks for
good, a runner falls more than `RunnerLagThreshold` behind, or an effect
is left in doubt. `Config.RedriveLadder` redrives a dead letter on a list
of delays first; `loom.Persistent(err)` dead-letters a reaction at once.

Makes unnecessary: a job that polls `/dead_letters` and redrives them by
hand; a settle sweep over unsettled effects; an alert on runner lag
built outside the service.

### Dismissing a dead letter

**Since** unreleased · **adopt rule** none yet

`Client.DismissDeadLetter(ctx, id, reason)`, `POST /dead_letters/{id}/dismiss`
and the console take a dead letter that nobody will redrive off the list, the
depth gauge, the redrive ladder and `OnDeadLetter`. `DismissedDeadLetters` and
`GET /dead_letters/dismissed` list who did it, when and why, until `Reset`. A
delivery from another service counts as handled from then on; an effect in doubt
stays in doubt ([rules](../README.md#dismissing-a-dead-letter)).

Makes unnecessary: a `DELETE` on `loom_dead_letters`; a list of letters to
ignore; an alert threshold above the letters nobody will redrive.

## Values people change

### Settings

**Since** v0.103.0 · **adopt rule** none yet

`setting <name>: <type> @default(<value>)`, read with its generated
reader and changed with `SetSetting(…, reason)`: per namespace, with its
history and a required reason, served by the gateway.

Makes unnecessary: environment variables for values people change while
the service runs; a settings table of the service's own.

## Reading

### `loom.Every` and `loom.Pages`

**Since** v0.112.0 · **adopt rule** none yet

Read every row of a list query, or page through it, without writing the
cursor loop: newest-first lists are read oldest first and reversed.

Makes unnecessary: hand-written `for cursor != ""` loops over a list read.

## Data and audit

### `@pii`, data keys and shredding

**Since** v0.8.0 · **adopt rule** none yet

A field marked `@pii` is encrypted at rest under a key per stream;
shredding the stream's key makes the sealed data unreadable everywhere, the log
included, and every instance drops its cached key. A text, such as an error, is not
sealed ([what a shred does not reach](notes/shredded-streams.md#what-a-shred-does-not-reach)).
A service can go to another key-encryption key while it runs, in five steps ([runbook](notes/key-move.md)).

Makes unnecessary: a key-encryption package of the service's own; erasing
personal data by rewriting events.

### Ledgers: `ledger`, `account` and `transfer`

**Since** unreleased · **adopt rule** `hand-kept-balance`

A service that counts money, credits or stock declares a `ledger`: its unit, its
accounts, and the transfers that move an amount from one account to
another ([ADR 0023](adr/0023-a-transfer-is-a-stream-and-balances-are-written-with-it.md)).
Loom generates a type for each account, a command for each transfer and for each later
step, and the events of the steps. A transfer writes its event, its two entries and both balances
in one transaction, once for each `TransferID`, and takes no account below its `min`. A pending transfer
settles or fails, and a settled one comes back, all of it or in parts. These steps report what has happened, so no minimum refuses one:
`Client.OverdrawnAccounts` lists who has less than they must keep. `Client.Balance`, `Client.BalanceAt` and `Client.Statement` read an account now, at a date
(also as it was known at an earlier position of the log) and step by step. In a handler or a policy, `loom.Balance` and `loom.Transfer` read in the
transaction that is under way. A transfer with a `timeout` that is still
pending after that time, counted from when it was recorded, fails with the reason `timed_out`. One without waits for ever:
`Client.PendingTransfers` lists those older than a given age, and the gauge `loom.ledger.pending` counts them.

A `total … by year("<zone>")` keeps what came into each account in a calendar year. What comes back later is taken off in the year in which
it was counted. `Client.Total` and `Client.Totals` read it, also as it was known when a form was filed, and `Client.TotalChanges` lists what has changed a year since.
`loom ledger rebuild` fills a total that is declared after transfers were posted ([more](../README.md#yearly-totals)).

REST, GraphQL and MCP serve balances, statements, totals and transfers. `@role` and `@allow` on an account say who may read it, and on a transfer who may post
one: without them, its command is closed to callers from outside. Amounts travel as strings of digits, and a refusal has a code ([more](../README.md#serving-a-ledger)).

`loom ledger verify` proves every entry, balance and total against the log while the service runs, and fails if anything differs. `loom ledger rebuild` writes what differs again, and until an
account is right nothing new is taken from it if it has a `min`. If a step in the log is not what Loom would have written, it leaves that ledger alone ([more](../README.md#proving-the-balances)).
The console, `loom ledger balances`, `pending` and `overdrawn` show an operator what the accounts have, what waits and what is below its minimum.

**When to use it.** A `ledger` is for an amount that goes from one place to another: payments, credits, stock. An `aggregate` is for something that goes through steps with
rules, such as an invoice. A `record` is for one value that somebody sets and of which only the newest counts, such as how long a customer has to pay. They work together: the
aggregate decides, and a policy posts the transfer in the same transaction ([more](notes/ledgers.md#a-ledger-a-record-or-an-aggregate)).

**Old balances come in with their dates.** Declare the ledger without a `min`, and let a policy post the amount of each event that changes the old balance, with a `TransferID` that comes from the event and the event's date as
`At`. Then post the old events through the same function: they may overlap with the policy, and the import may stop and begin again. Compare both balances of every account until they agree, and only then declare the `min`
([how](notes/ledgers.md#move-a-balance-that-you-keep-today)). If the history is gone, post one transfer for each account with the date on which its balance was right
([how](notes/ledgers.md#old-balances-without-their-history)).

**An overdrawn account** has less than its `min` because something came back after it was spent, or because the `min` is newer. Nothing new goes out of it until it has enough. Wait for what comes in, or post a transfer that
covers it. Never correct a balance by hand ([more](notes/ledgers.md#an-overdrawn-account)).

**A transfer that stays pending** needs an answer from outside: ask the bank or the provider, and settle or fail it with what they say. Do not fail it because it is old, since the money may still arrive. To pay again, post a new
transfer that `Replaces` it once it failed or came back ([more](notes/ledgers.md#a-transfer-that-waits)).

**Limits.** A ledger does not settle a part of a transfer, exchange units, close a month, move an amount between more than two accounts in one transfer, or transfer between namespaces. It has no totals for a month or for a year that does not
start in January, and does not spread the balance of one account over several rows ([more](notes/ledgers.md#limits)).

Makes unnecessary: a balance as a number in a `record` or an aggregate; code that
changes the other side of a transfer; a list of the transfers that were counted already; a job that looks for
payments that got stuck; a resolver that turns a balance into text; a table of balances for each day; a yearly sum for a tax form in a table or a materialized view of the service; a script that adds up the entries at night and compares them with the balances.

```
// before: one number, changed by hand
record Wallet {
  state { balance: int }
  command Spend { amount: int! } -> WalletSpent
}
```

```
// after: what leaves one account arrives in another
ledger Credits {
  unit credit
  account customer(id: uuid) { min: 0 }
  account sales
  transfer Unlock { from customer, to sales  instant }
}
```

### Forks: re-run an instance from a step

**Since** the release after v0.128.0 · **adopt rule** none yet

`Client.ForkStream(ctx, loom.ForkOptions{Aggregate, Namespace, ID,
UpTo, ToNamespace})` copies an instance's events up to version `UpTo`
into another namespace, where the service carries on from there on the
code deployed now. Recorded `loom.Once` results replay, so only steps
past the fork point reach the outside world; `@pii` data stays under
the source's key and is shredded with it. `Client.CompareFork` lists
the commands and events where the re-run parts from the source: a
recorded run is a regression test for a changed look or agent step.
`graphql.Config{Fork: true}` serves `forkStream` and `compareFork` to
All access only, on the gateway and MCP.

Makes unnecessary: hand SQL or a redrive to retry a failed run after a
fix; waiting for new runs to try changed look or agent code; recorded
fixtures kept by hand for an eval.

### Replay a captured instance (a trial)

**Since** unreleased · **adopt rule** none yet

**This is a trial. It may change, and it does not do everything yet.** Use it for debugging, in a store of its own, never in one that
holds real data. These do not hold yet ([what you see, and what to do instead](notes/instance-replay.md#what-does-not-hold-yet)):

- After the newest events of the store were deleted, a process can pass over new events in silence.
- Instances that share a data key, such as a stream and its fork, do not load together.
- A new dead letter can get the ID of a dismissed one, and then cannot be dismissed.
- On PostgreSQL, an erased field of a stream that was shredded under `v0.223.0` or older can fail to open.
- The release of a resource that never started can stay undone, and then its replacement does not start.
- Items of a batch can stay pending if the store fails twice in a row.

`Client.CaptureFixture` reads what the store holds of one workflow
instance, and `Client.LoadFixture` writes it into an empty store of either kind.
`loomtest.OpenReplay` runs a build on it from the time of the capture. Every
live call that goes through Loom is refused and counted, and a settled effect
returns its recorded result. Two records of what a build did can be compared. A
fixture can hold customer data, and Loom cannot stop a callback that opens its
own connection ([guide](notes/instance-replay.md)).
`Client.CompareOperationPolicy` replays a finished operation under another policy
revision and lists each child whose commands would differ, with both
([guide](notes/instance-replay.md#compare-two-policy-revisions)).

Makes unnecessary: a copy of production to try a build on; switching off
providers by hand before a re-run.

### Signed export

**Since** v0.102.0 · **adopt rule** none yet

`ExportEvents` writes the log as hash-chained JSON lines with a signed
footer; `loom verify-export` checks one without the service.

Makes unnecessary: audit dumps that cannot show nothing was changed,
dropped or reordered.

## Serving

### The generated gateway, GraphQL and MCP server

**Since** v0.88.0 (MCP) · **adopt rule** none yet

From the schema: a GraphQL API with roles and `@allow` rules, OpenAPI,
an access document, and an MCP server whose tools are the service's
reads and commands under the same rules. `@plan` lets a caller preview a
command that cannot be undone.

Makes unnecessary: hand-written resolvers, REST handlers and MCP tools
over the same commands, and the access checks repeated in each.

### Every gateway serves MCP

**Since** the release after v0.127.0 · **adopt rule** none yet

The gateway `graphql.New` returns serves its MCP server at `/mcp` and,
with `Config.Issuer`, the OAuth protected-resource document naming the
issuer, with no wiring of the service's own. A caller may do through MCP
exactly what it may do through GraphQL: each tool call is one gateway
operation under the same Auth, roles and `@allow` rules.
`MCPOptions.Off` opts out.

Makes unnecessary: a hand-mounted `mcp.New`/`mcp.Mount` and a
hand-written `SignIn` beside every gateway.

### MCP 2026-07-28

**Since** the release after v0.127.0 · **adopt rule** none yet

The MCP server is stateless as MCP 2026-07-28 has it: a client calls a
tool in one request, with no `initialize` and no session, and
`server/discover` says what the server speaks. Clients on 2025-11-25,
with `initialize` and `Mcp-Session-Id`, keep working.

Makes unnecessary: session affinity or sticky routing in front of a
service's MCP endpoint.

### Browser apps of another origin: `cors.New`

**Since** v0.228.0 · **adopt rule** `hand-written-cors`

One wrapper around the mux lets the browser apps that you name call every
surface: GraphQL, subscriptions, MCP, files and REST. It answers the
preflight before authentication, allows the headers that Loom reads (all but
`X-Actor`), and refuses at the start the usual mistakes in an origin. See [CORS](notes/cors.md).

Makes unnecessary: a CORS middleware in each service, and the lists of
methods and headers in it that fall behind what Loom serves. A service whose
tenants each name their own origins keeps its own. The rule looks for `Set` or `Add`
of the header by its name, on a `w.Header()`, in a function. It goes by names
and not by types, and does not see a constant, an assignment to the map, or
a handler in a package variable.

## Running

### Generations and the process lease

**Since** v0.86.0 (`LOOM_GENERATION`) · **adopt rule** none yet

Each deploy sets `LOOM_GENERATION`; the newest generation alive takes the
process lease and does the service's background work, and an older one
leaves it, so a deploy never runs two builds' processes at once.

Makes unnecessary: a leader lease of the service's own, and code that
terminates older leaders by hand.

### Closing a client: `Client.Close`

**Since** unreleased · **adopt rule** none

`client.Close(ctx)` cancels what `Start` runs and returns once all of it has
ended, and every call that writes, such as a redrive, that is under way. New
ones get `loom.ErrClosed`. Then it closes the SQLite file and gives up the controller lock. If
`ctx` ends first, the error names what still runs, and nothing is given up.
A pool passed as `Config.DB` stays yours to close.

Makes unnecessary: a sleep between canceling the context and closing the pool
or exiting; counting reactions in flight; copying the `-wal` file along with a
stopped SQLite store. [Shutdown and backup](notes/shutdown.md) has the order for
both.
