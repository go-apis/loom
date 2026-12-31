---
title: "ADR 0013 — an event type has a release floor"
status: accepted
date: 2026-11-15
summary: The store keeps a release number for each event type, in loom_event_floors. If each build that writes events or posts to a ledger states a Config.Release (else LOOM_RELEASE), Start refuses, with a *FloorError, for a ledger every build with a lower number than the build that posted to that ledger first, and for every other event type every build with a lower number than the build that wrote that type first; the highest of these numbers of the service counts. If a build without a number has ever written or posted, Start gives no such guarantee in either direction. So state a number from the start, and run Migrate before each deployment. A release numbers the code and is the same on every deploy of one build, unlike a generation.
---

# ADR 0013 — an event type has a release floor

## Context

A build decodes the event types its registry knows. Roll a service back
past the release that introduced a type, and the old build meets stored
events it has no struct for: its projections and processes park them or
stall, and what it then writes is decided without them. "Never roll back
past new event types" was a rule people remembered, and it has broken
runsheet when they did not.

The generation (ADR 0010) cannot say this. It orders deploys, and a
rollback is a new deploy: the old build arrives with the newest
generation.

## Decision

- **A build states its release.** `Config.Release`, else `LOOM_RELEASE`:
  a number that belongs to the code. It is the same every time one build
  is deployed and larger for every later build — a build number, a
  commit count.
- **The store keeps a number for each event type of a service**, its floor, in
  `loom_event_floors`, and `Start` compares the number of a build with
  these. [The rule](#the-rule) says what that guarantees.
- **The floor commits with the type's first event or not at all**:
  `appendEvents` inserts it with `ON CONFLICT DO NOTHING` on the
  transaction appending the event. A transaction asks once for each type,
  so a row that its insert meets is another's, and is committed:
  PostgreSQL waits for a transaction that has written the same row and is
  still open, and SQLite has one writer. A client remembers that floor at
  once, whatever becomes of its transaction. A floor that the transaction
  wrote itself could roll back with it, so the client remembers it only
  after the commit, and until then each transaction that appends the type
  asks again. After that the type costs it no statement. A plan is never
  committed: it does not ask, and the first dispatch after it does.
- **The types that a log had before floors are not protected.** What wrote
  them first is not known, so the first `Migrate` gives them a floor that
  refuses nobody (`seedFloors`).
- **A store without the table is left alone.** A client looks once for
  `loom_event_floors`; where `Migrate` has not run since floors arrived
  it records and checks nothing, and says so in the log, rather than
  fail every dispatch.

### The rule

1. **Each build that posts to a ledger, or writes other events, states a `Config.Release`**, a later one a higher number. If every build has a number:
   - For a ledger, `Start` refuses every build with a lower number than the build that posted to that ledger first, whichever of its four events that was.
     A later build that takes the first settlement, failure or return does not raise that number.
   - For every other event type, `Start` refuses every build with a lower number than the build that wrote that type first.
   - Of all these numbers of the service the highest counts.
2. **If a build without a number has ever posted or written, `Start` gives no such guarantee, in either direction**: it may let in a build that does not know the events, and refuse one that does. So state a number
   before the first transfer, and run `Migrate` before each deployment: it refuses a build that does not declare an event type of the log (`checkLogTypes`).

**How a ledger's number is found.** Each of the four event types of a ledger has a row of its own, written with the first event of that type. The row gets the lowest number above zero and below the writer's among the rows
of that ledger's four types, else the writer's own.

A row of zero, from a build without a number, is passed over. For example, a build without a number posts an instant transfer, which begins with the settled event. The first pending event by a build with a number then gets that
build's number, though the build before it had the ledger too. That is why there is no guarantee once a build without a number has posted.

`floor.go` has this: `recordFloors`, and `recordLedgerFloor` for a ledger, write the rows, and `checkFloor` is what `Start` asks. The table also has a row for workflow versions and one for policy migrations,
which are no event types: [ADR 0022](0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md) has what they are for, and `checkFloor` passes by the second.

`TestLedgerBuildsThatStart` and `TestLedgerOverlap` start builds with and without the ledger.

## Consequences

- If every build states its number, a rollback to a build that
  [the rule](#the-rule) refuses fails at boot with the release to deploy
  instead, where it used to start and misbehave later.
- Only `Start` is checked. A build that dispatches without starting
  (a one-off tool) is not refused.
- A floor is as good as the release numbers: two builds given one number
  are one release to the store.
- A product's own notion of a release floor (runsheet's gradual
  promotion and rollback) reads `Client.EventFloors`; it is not built
  here.
