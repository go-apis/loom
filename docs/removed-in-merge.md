# Taken out when main was merged into the product-gaps branch

Main replaced how a process delivers an event: deliveries, attempts and fences
(`workflow_attempt.go`, `runner_process.go`, `runner_deadletter.go`). Two items of
the branch were built on the delivery path that came before, and could not be
moved onto main's in the merge. They were taken out, with their tests and docs,
so that each can be built again on main's design.

## G08: independent instances of a process react at once

What it was: `Config.ProcessConcurrency` named processes that react to the
local events of several instances (namespace, aggregate type and ID) at once,
each instance in order, up to a bound per process. A durable retry of a local
event held up its instance, and the process fired it itself.

Taken out:

- `process_flight.go` (`processFlight`, `processSlots`, `flightAhead`,
  `readAhead`, `passCheckpointAhead`, `newProcessSlots`) and
  `process_flight_test.go` (`TestProductGapG08`).
- `Config.ProcessConcurrency` and `Client.processSlots` (`client.go`), and the
  stepper's refusal of it (`stepped_client.go`, `loomtest/stepper.go`).
- The column `loom_checkpoints.ahead` (`internal/postgres/schema.go`,
  `internal/sqlite/schema.go` `CheckpointAheadColumnDDL`, `db_migrate.go`,
  `migration_plan.go`), the `ahead = ''` clears in `runner_checkpoint_store.go`
  and `skip.go`, and the `ahead = ''` guards of `runner_checkpoint_flush.go`.
  A store that a build of the branch already migrated keeps the column; nothing
  reads it.
- In `runner_checkpoint.go`: `lookAhead`, `persistProcess` and the
  `looked`/`ahead`/`past` fields of `runnerPos`.
- The branch's `retry.go` parts of it: `localRetries`, `fireOwnRetry` (as
  production code), `retryEarly` and the slot taken by `fireRetryInSlot`.
- Sections of two tests of other items that exercised it:
  - `TestProductGapG60` (`redrive_failure_test.go`, subtest "no delivery
    failed"): the part that took the process's only slot and asserted that a
    redrive waiting for one leaves the letter unchanged ("ProcessConcurrency").
  - `TestProductGapG19` (`schedule_trace_test.go`): the "concurrent process at
    work" case, which drove a `processFlight` by hand. The "process at work"
    case stays as it was.
- Docs: the CHANGELOG entries for `Config.ProcessConcurrency` and "Taking a
  process out of `Config.ProcessConcurrency`...", the DESIGN
  section "Independent instances can react at once", its row in
  `docs/architecture/overview.md`, its paragraph in `docs/cloud-run.md`, and
  its lines in `skill/files/SKILL.md`.

To build it again: the flight has to deliver through main's `runDelivery` and
`attempt` (fences, `closeDelivery`), keep main's lane order for durable retries
(`timer_lane.go`), and count against main's pool shares (`pool_shares.go`).

## G61: a process's dead letter commits with its checkpoint

What it was: a permanently failed delivery parked its dead letter in the same
transaction as the write that moved the checkpoint past the event (or, for a
foreign event, its dedup receipt; for a durable retry, the deletion of the retry
row), so a crash between the two could not park an event twice.

Taken out:

- `process_park_test.go` (`TestProductGapG61` and its fault-injecting store).
- The branch's `settle`/`settleReceipt` plumbing in `runner_process.go`,
  `runner_deadletter.go`, `retry.go`, `timers.go` and `foreign_projection.go`;
  main's versions of those files were kept.
- Docs: its CHANGELOG entry ("A process's dead letter commits in one
  transaction with the checkpoint..."), its README sentences under effects, and
  its DESIGN paragraphs (the dead letter committing with what ends the
  delivery, the checkpoint write it shares, and "which writes no letter if the
  row is no longer the version claimed").

To build it again: main's delivery writes its letter under a fence
(`writeLetter`, `attempt.fence`); the checkpoint write and the receipt would
have to join that transaction.

## Kept

G14's claim columns on timers (`claimed_by`, `claimed_until`, `claimed_due`) fit
main's lanes: `claimTimer` (`timer_lane.go`) writes them, so `Client.Claims`,
release at `Close` and `Client.Daily` work on main's timer runner. Nothing of
G14 was taken out.

`SetSetting` and `ResetSetting` keep main's signature (they return an error).
The branch's revision is returned by the new `SetSettingRevision` and
`ResetSettingRevision`.
