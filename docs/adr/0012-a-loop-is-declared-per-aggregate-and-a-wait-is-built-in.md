---
title: "ADR 0012 — a loop is declared per aggregate, and its wait is built in"
status: accepted
date: 2026-11-15
summary: "@loop on an aggregate declares one recurring look for the aggregate TYPE, not its instances; loom generates a service-wide Look interface with one method per looping aggregate (mirroring EventUpcasts/Upcasts) and a once-only stub; the wait between calls is the runtime's to keep, built in, so an implementation never hand-rolls the backoff the way a process does with NotYet and @retry."
---

# ADR 0012 — a loop is declared per aggregate, and its wait is built in

## Context

Loom already has three ways to make something recur: a `schedule ... every
... -> Command` dispatches a command on an interval to one stream;
`cli.Every` calls a function on an interval, once on the newest generation
alive; `loom.NotYet` with a process's `@retry` lets a reaction that has
nothing to do yet look again later, backing off between the reactor's
declared bounds. None of them fit an aggregate that needs its own recurring
look across all of its instances — a watchdog over every `Order`, say, not
one event's reaction and not a fixed interval's tick to a single stream.
Hand-rolling it today means a process subscribed to nothing useful, or a
service's own goroutine with its own ticker and its own backoff — exactly
the kind of hand-rolled wait `NotYet`/`@retry` exists to spare a reaction.

## Decision

**`@loop` on an aggregate declares that aggregate's type one recurring
look.** It is per aggregate TYPE, not per instance: one method, not one per
row.

```
aggregate Order @loop {
  state { ... }
  ...
}
```

Records take no `@loop`: a record is bound state with nothing beyond
itself to look across; `@loop` belongs to aggregates. Declared on a
record, it is rejected at parse time as any other unknown directive is;
unlike most of SDL's unknown-directive rejections, this one names the file
and line, because the record path captures a position token before
consuming directives.

**Generation mirrors EventUpcasts/Upcasts** (the shared, no-owner
declaration that ADR 0008 carved out for a service-wide concern with no
kind package of its own). Every aggregate declaring `@loop` gets a method,
`Look<Name>(ctx context.Context) ([]loom.Command, error)`, on one
service-wide interface, `Look`, written to `look_gen.go` only when at
least one aggregate loops. `Impl` gets a `Look Look` field, and
`NewRegistry` panics naming the stub when the schema declares `@loop` and
`Impl.Look` is nil — the same loud, immediate boot failure an unbound
aggregate or record gets. A once-only stub, `look.go`, holds `type Look
struct{}` and one panic-stub method per looping aggregate, wired into
`registry.go` (`impl.Look = &Look{}`, or `Look: &Look{}` in the `Impl{}`
literal under `wire:`) the same way `Upcasts` is.

**The wait between calls is the runtime's to keep, not the
implementation's to hand-roll.** Each `Look<Name>` method returns the
commands to dispatch, or none when there is nothing to do yet — closer to
a schedule's tick than to a reaction answering `NotYet`. The interval and
its backoff are declared nowhere in `Look<Name>`'s own body, so an
implementation never writes its own ticker or its own `NotYet`/`@retry`
pair to get a recurring look. This change is the parse- and generate-time
half of that: the SDL directive, the schema field, and the generated
interface and stub. The runtime that actually calls `Look<Name>` on an
interval and owns the wait between calls is not part of it (tracked in
DESIGN.md's "Not yet built").

## Consequences

- `schema.Aggregate.Loop` carries the directive; declaring `@loop` on a
  record is refused at parse time, naming the file and line
  (`sdl/loop_test.go`).
- A schema with no `@loop` aggregate generates no `Look` interface, no
  `Impl.Look` field, and no stub (`gen/loop_test.go`,
  `TestLoopAbsentOmitsLookInterface`).
- A schema with a `@loop` aggregate generates the interface, the `Impl`
  field, the nil-check panic, and the once-only `look.go` stub; a second
  `generate --check` on the regenerated fixture is clean
  (`gen/loop_test.go`, `TestLoopEmitsLookInterfaceAndStub`).
- `Look`, like `Upcasts`, is not wireable by `wire:` convention — no kind
  package holds it, so it stays the caller's to set in `registry.go`
  (`gen/wire.go`).
- Still to build, tracked on the issue: the runtime that calls each
  `Look<Name>` on an interval and waits between calls.


## Since

- **When to look is a pure rule** (`loop.go`). `LoopState` is what the
  runtime has noted about a loop since its last look — when that was,
  when the newest event arrived, what it is waiting on — and
  `LoopState.NextLook` answers the earliest of `LoopEvery` (a minute)
  after the last look, `LoopSoon` (a second) after an event that has
  arrived since, and the first deadline among its waits. It reads no
  clock and no store, so the runner and a test apply the same rule.
- **A `Wait` has a name, an owner and a deadline.** A look is told why it
  was called through `loom.LookingAt(ctx)`: whether an event arrived, the
  waits that have expired and those still running. An ordinary expired
  wait is dropped after a successful look. An operation wait stays visible
  until its run advances.
- **`loomtest.Loop`** runs a look that way with no database: it says when
  the look would next be made, calls it as the runtime would, runs the
  commands it answers with through the registry's handlers and folds
  their events into the reader's state, so a second look sees what the
  first did (`loomtest/loop_test.go`).
- **A look is made per instance.** The Decision above gave an aggregate
  type one look and no instance. The goal asks for each live instance to
  be looked at, so the generated method keeps its signature and learns
  its instance from `loom.LookingAt(ctx)` (`Aggregate`, `Namespace`,
  `ID`); `AggregateDef.Look` carries it into the registry.
- **The runner** (`looprun.go`) keeps one row per instance in
  `loom_loop_due`. An instance's first event writes it, due at once; a
  later event brings its next look to within `LoopSoon`, on the
  appending transaction. Runners of the newest generation claim due rows
  under a lease, call the look, dispatch what it answers as one unit of
  work with cause `loop:<Aggregate>/<id>`, and write the next look by
  `LoopState.NextLook`. `LookDone(ctx)` drops the row until an event
  arrives; `LookAgain(ctx, d)` asks for a sooner look.
- **A wait is started and ended** (`wait.go`). `WaitFor(ctx, w)` in a
  look, `Client.Wait` outside one; `StopWaiting(ctx, name)` and
  `Client.EndWait` for a wait that has been answered. A wait with no
  name, owner or deadline is refused. It lives in its instance's row, its
  deadline is a time the instance is looked at, and a successful turn
  consumes the expiry. An ordinary event can prompt the look to call
  `StopWaiting`. Until that turn settles, the wait remains open, so a
  delayed or retried look can see both the event and the expiry.
- **A look can freeze a versioned operation plan.** Its snapshot and the
  turn's returned commands, requests, and waits commit under the same lease.
  The snapshot survives restart and closure. A new configuration applies to
  a new operation ID. See [freezing an operation plan](../notes/workflow-recovery.md#freezing-an-operation-plan).
- **A look can advance the plan's children.** Dispatch respects frozen
  dependencies, the concurrency limit, and deadlines. A child's first
  valid finish per attempt wakes the parent in the same transaction.
  Starts, stops, transfers, and the parent join commit with the look's
  commands. The runtime keeps a managed wait for open work and retains
  the run after join.
  [Dispatch and join](../notes/workflow-recovery.md#dispatching-and-joining-operation-children)
- **A group's verdict follows its frozen requirements.** All-required can
  pass while advisory children are running. All-settled waits for those
  children before passing. Both block on a required child that settles
  without success, including a skip. A block is visible while sibling
  cancellation is pending. The product still decides how to close the run
  and what action to take.
  [Group outcomes](../notes/workflow-recovery.md#reading-group-outcomes)
- **A look can record a repair obligation for a rejected input.** The journal
  is keyed by the instance and its frozen input digest. The opening command
  and its wait use the same fenced settlement. Late findings update that
  obligation, and a changed replacement gets a new frozen plan. Products pin
  approvals and evidence to the active input.
  [Candidate repair](../notes/workflow-recovery.md#repairing-a-rejected-input)
- **Authorized callers can intervene in an open operation.** A versioned
  pause, resume, cancel, or retry targets one child. The runtime commits
  its audit record and wake with the state change. The parent turn
  settles any pending stop command under the usual lease fence.
  [Child interventions](../notes/workflow-recovery.md#intervening-in-an-operation-child)
- **Inspection can replay operation revisions.** The runtime records changes
  to child progress, operator controls, and the parent join in the same
  transaction as each changed run revision. The history is scoped to the
  frozen plan and survives loop retirement. Attempt evidence and elapsed wall time are available in
  the grouped view. Migration or the first upgraded change can baseline a
  run whose snapshot is ahead of history, including after a writer rollback.
  Grouped reads replay from the latest baseline or initial dispatch. A
  baseline preserves current state with incomplete attempt history and
  unknown prior timing.
  [Grouped inspection](../notes/workflow-recovery.md#inspecting-grouped-operations)
- **An approval is a wait with a record** (`approval.go`): what is
  asked, the role that may answer, the deadline, and the action at the
  deadline. Answered in time by someone holding the role, or settled by
  its deadline action, it calls its instance's look, which reads the
  outcome from `LookingAt(ctx).Approval(name)`.
- **A deadline is declared on the state** (amended 2026-11-16). A
  `@loop` aggregate declares `deadline <name> after <d> while <field> in
  (<values>)` on a string or enum field. loom keeps the wait: the look
  that finds the field in the values starts it (named
  `deadline:<name>`, owned by `loom`, After from that look); the look
  that finds it out ends it; expiry is told to the look once and is
  remembered (`deadlines_fired`) until the field leaves the values. No
  service lists the events that arm and cancel a timer. The generator
  writes `AggregateDef.Deadlines`, each holding through `loom.ValueIn`.
- **A failing look backs off, and past a limit it is parked** (amended
  2026-11-16, the first half of a supervisor for loops). A look that
  errs, whose commands are refused, or that panics — recovered, so it
  never takes the process — is counted on its row (`failures`,
  `last_error`). Its next look is `LoopBackoff(failures)` after it: a
  second, doubling, never past `LoopEvery`. Once
  `Config.LoopFailureLimit` (10 unless set) fail in a row the instance
  is parked: it holds the wait `loom.looks-failing`, owned by
  `operators`, until `LoopParkFor` (a day) after its last look, and has
  no minute. An event, the wait deadline, or ending the wait with
  `Client.EndWait` brings back a loop parked by unclassified errors. A
  classified failure without a retry time parks immediately. Classified
  failures with a retry time honor it and park when their budget runs
  out. A classified hold keeps pending input and resumes when an
  authorized caller ends the operator wait or a supervisor restarts the
  child. Its deadline is a review target for the owner. `Client.EndWait`
  clears the failure state and durably schedules the loop without revoking
  a live claim. A successful look clears the failure count.
  `Client.LoopDue` reports the next action and the owner and deadline
  for failures or waits. Lease attribution records the worker and its
  own expiration. `Status.Loops` and `Client.NamespaceLoopsStatus`
  report the backlog using the effective retry schedule. Handoff pacing
  appears as recovery work and does not count as a lease.
- **A loop supervises its children** (amended 2026-11-17, the second half
  of a supervisor for loops). `@supervised_by(Parent, field)` on a `@loop`
  aggregate makes each instance a child of the Parent instance whose id
  `field` holds. Supervision is ownership of failure, not process restart:
  loops are level-triggered and nothing lives between looks. A child that
  is parked, finishes, or has a wait run out notes it on the parent's row
  and brings the parent's look forward; the parent is told its children
  and the notes (each once) and acts with commands, or restarts a child
  with `RestartChild`. Restarts are recorded on the child's row
  (`restarted_at`, `restarted_by`), not as events: loop state is loom's,
  not the schema's. Escalation is a parent failing its own looks.
- **A loop that keeps acting without progress is backed off, and the
  service is told** (amended 2026-11-18). The rule above brings a look
  to within `LoopSoon` of any event on its instance, the events of its
  own commands included. That is right once, so a look sees what it did,
  and it was wrong without end: runsheet's item loop sent a command on
  every look, each command's event called the look again, and a deploy
  was polled every 1.4s on 18 items for three hours. The wait between
  calls is the runtime's to keep, so this is the runtime's to stop.
  - *What is counted.* `LoopState.Acting`: the looks in a row that sent
    the same commands and left what loom records about the instance as
    it was — its waits (name, owner and deadline) and its outcome (not
    failed, not parked, not done) — with no event from outside in
    between. A look that sends nothing or fails makes it zero; one that
    acts after anything moved makes it one.
  - *A poller, not a stepper.* A loop that moves a step at a time sends
    a command on every look too, and loom may record nothing for it
    between them. What tells the two apart is what is sent: the same
    commands again (types and payloads, in order: `CommandsDigest`, kept
    as `LoopState.Sent`) is polling, and anything else is a step, which
    makes the count one and is never held back.
  - *What is held back.* From the second such look (`LoopActingFrom`),
    the events of the look's own commands bring the next look to
    `LoopActingBackoff` after it: 2s, 4s, doubling, never past
    `LoopEvery`. `LookAgain` is held to the same floor, since asking
    again is how a polling look keeps itself going.
  - *What is not.* An event no look of the instance caused
    (`LoopState.Outside`: another command, an answer, a child's note)
    brings the look within `LoopSoon` as before and ends the run. A
    wait's deadline is kept. `LoopEvery` still bounds everything: a loop
    never goes longer than a minute without a look.
  - *Telling the service.* The look that begins a spell is logged at
    WARN and told to `Config.OnLoopActing` with the service, aggregate,
    namespace and id, once; it is told again only for a new spell.
  - *Own and outside are told apart by the unit of work,* not by
    causation: the dispatch of a look's commands is marked on its
    context, and events it appends on that instance are the look's own.
    An event that comes back through a process or a timer the look set
    off is from outside. That is deliberate — an answer that arrives
    that way is news — and it is the rule's limit: a loop that drives
    itself through a timer or a process, that restarts a wait with a
    new deadline on every look, or that alternates two commands, is not
    seen as acting without progress.
  - *Checked against the incident* (runsheet `platform/itemloop` at
    1d140d96e). Past its wait's deadline the item's look sent one
    `PollWorkItemDeploy` with nothing in it but the item, straight from
    the look, on every look; it started no wait (the deadline had
    passed) and ended one that was not there. The poll's event was the
    look's own; the process that answers a poll records a verdict that
    converges and arms a timer, so nothing came back from outside
    between looks. Same command, nothing recorded moved, own events:
    the second look begins the spell. Before the deadline the look
    restarts its wait with the owner and deadline the state already
    holds, which is no change. `loomtest` holds that shape as a test
    (`TestAPollThatKeepsItsWaitAsItWasIsBackedOff`).
  - Considered and not done: comparing the aggregate's own state between
    looks. A command that only counts its calls changes the state every
    time, which is exactly the loop to catch; what loom records about
    the instance, and what the look sends, are the parts a poll cannot
    move by accident.
  - `loom_loop_due` gains `outside_at`, `acting` and `acting_sent`. `loomtest`'s
    scenarios follow the same rule (`LookTurn.Sent`), so a test in a
    time bubble sees the same looks the runner would make
    (`loomtest/bubble_test.go`; `internal/e2e`
    `TestALoopThatKeepsActingWithoutProgressIsBackedOff`).
