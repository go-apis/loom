# Loom operability — shutdown, timers, retries, snapshots and versioning
worker: claude
model: claude-opus-5-6
reviewer: claude
reviewer-model: claude-opus-5-6
check-models: off
parallel: 1
rounds: 2
worker-minutes: 60
check-timeout-s: 1200
checks-first: no
worker-mcp: none
reviewer-mcp: none
protected: specs/loom-operability*, specs/loom-held-resources*, docs/adr/0021-*, .github/**
protected-strict: true

Template only. Use a writable copy outside a clean checkout. Harn commits
locally; no publishing, merging, tagging or production infrastructure. Follow
AGENTS.md and docs/architecture/overview.md. Write the failing test before the
fix and show that it fails without it. Checks use
specs/loom-held-resources-check.sh: a + prefix requires `postgres` and `sqlite`
subtests, and LOOM_TEST_PG must be a disposable PostgreSQL. Tests that need time
to pass use the simulated clock (internal/faultschedule), not sleeps; name any
that must use real time and say why. A migration is additive, safe to repeat,
and safe while the previous release still runs on the same PostgreSQL database.
Each item updates CHANGELOG.md and docs/features.md. The needs come from Mesh's
docs/loom-gaps.md, and from Runsheet's and Latchkey's workarounds. Do not edit
those repositories.

## O01 Close a client and wait for its work
status: todo
files: *.go, internal/e2e/*.go, internal/sqlite/*.go, docs/**, CHANGELOG.md
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestClientClose +TestClientCloseTimeout TestClientCloseFoldsTheSQLiteLog TestClientCloseGivesUpTheControllerLock' . ./internal/e2e && go vet ./... && git diff --check

Start's work ends when its context does, but nothing says when it has ended, and
SQLite's connections stay open until the process exits (Start in runner.go).

### Requirements
1. Add Client.Close(ctx). It stops new background work, cancels Start's work and waits for all of it: loops, resource calls, timers, batches, relay, projections, processes, subscriptions, election, watchdog, listener, retention and series maintenance. Tests block a look, a timer and a reaction, and show that Close returns only after each has ended.
2. When ctx ends first, Close returns an error naming what still runs, and keeps the store and the controller lock, so no second controller can start. A later Close can finish. Close is safe to repeat, to call at the same time, before Start and after a failed Start. Dispatch after Close returns a named error.
3. Close the SQLite database Loom opened, then release the controller lock, in that order. With no other connection open, a copy of the main database file alone holds the newest event. Never close a pool that the caller passed in Config.DB.
4. Existing services that only cancel their context behave as before. Document the order for a server's shutdown and for a backup.

## O02 Keep one slow timer from delaying the rest
status: todo
needs: O01
files: *.go, internal/e2e/*.go, internal/faultschedule/*.go, docs/**, CHANGELOG.md
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestASlowTimerDoesNotDelayOthers +TestTimersOfOneInstanceKeepTheirOrder +TestTimerConcurrencyIsBounded +TestAClaimedTimerCanStartAtOnce' . ./internal/e2e && go test -race -count=1 . && go vet ./... && git diff --check

fireDueTimers claims a batch and fires it one by one, so a call that hangs holds
up every other timer, schedule and @retry on that instance.

### Requirements
1. Fire due timers side by side up to a documented, configurable limit. A blocked Client.Every function must not delay another that is due, on either store. Polling goes on while a slow call runs.
2. Claim only what can start at once, so a waiting row does not use up its 5-minute lease. Prove that a row is not fired twice because it waited for a free slot.
3. Commands to the same aggregate instance keep their due order. A key never overlaps itself in one process. Same-key re-arms, cancellation and conditional deletes keep their current behaviour.
4. Count the connections this can use against the pool. Start must not accept a pool in which timers can block each other or the held leases for ever; show the smallest pool that works. Report timer throughput and connections before and after.

## O03 Resume a killed process's timers at once on SQLite
status: todo
needs: O02
files: *.go, internal/sqlite/*.go, internal/e2e/*.go, gen/*sqlite*.go, docs/**, CHANGELOG.md
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh 'TestSQLiteTimersResumeAfterAKill TestALiveClientKeepsItsTimers +TestTimerLeaseAfterAKill' . ./internal/e2e && go vet ./... && git diff --check

A claim moves fire_at 5 minutes on. After a kill, SQLite waits that long although
one process uses the store. It holds for Every, schedules and @retry.

### Requirements
1. After a real SIGKILL during a timer, a new process on the same SQLite file fires it at its next poll, for a plain timer, Client.Every, a schedule and an @retry reaction. Keep the original due time and order.
2. Never take a timer that a living client is firing, including a second client in the same process and one whose Close timed out. Record who holds a claim, or prove exclusive use another way; a restart alone is not proof.
3. PostgreSQL keeps its lease, since another instance may hold the row. A crash still means at least once, and journaled effects are not repeated.
4. An existing SQLite file with rows claimed by an older release still opens, and those rows fire no later than they would have.

## O04 Show why a reaction is waiting
status: todo
files: *.go, cli/**, console.html, internal/**, docs/**, CHANGELOG.md
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestClientRetries +TestRetriesHideProtectedData +TestRetriesAPI' . ./internal/e2e && go vet ./... && git diff --check

NotYet's reason and a retry's last error are stored in the timer row, and no
method reads them.

### Requirements
1. Add a bounded, paged Client.Retries that gives each waiting reaction's process, event type and position, aggregate, namespace, attempts made and allowed, the last reason or error, whether it was NotYet, and the next time. Filter by namespace, process and aggregate instance.
2. A retry being run now shows as running, not as due in 5 minutes. One that succeeds, is parked or is cancelled leaves the list.
3. Serve it beside /dead_letters with the same access rules, and in the console and the CLI's inspection where dead letters are shown. Never return event payloads or @pii values. Document that a reason is shown to operators, as errors are.

## O05 Dismiss a dead letter and keep the record
status: todo
needs: O04
files: *.go, cli/**, console.html, internal/**, docs/**, CHANGELOG.md
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestDismissDeadLetter +TestDismissRacesARedrive +TestADismissedDeliveryDoesNotRunAgain +TestDismissDeadLetterAPI' . ./internal/e2e && go vet ./... && git diff --check

A dead letter can only be redriven. One that nobody will redrive stays in the
list and in loom.dead_letters.depth for good.

### Requirements
1. Add Client.DismissDeadLetter(ctx, id, reason). A reason and an actor are required. Keep the letter, who dismissed it, when and why, in a record that can be listed. It leaves the open list, the depth gauge, the redrive ladder and OnDeadLetter.
2. A dismissal and a redrive at the same time have one outcome, and a dismissal never hides a delivery whose redrive is running. Dismissing twice keeps the first record. An unknown ID is a named error.
3. For an event from another service, a dismissal marks the delivery as handled, so a later redelivery does not run it. It does not settle an effect in doubt: say so in the answer and leave the effect as it is.
4. Serve it with redrive's access rules, in the API and the console. Shredding still makes the @pii data of dismissed letters unreadable. State how long the records are kept.

## O06 Do not use a snapshot of another state shape
status: todo
files: *.go, schema/*.go, sdl/*.go, gen/**, cmd/**, internal/**, docs/**, CHANGELOG.md
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestASnapshotOfAnotherShapeIsRefolded +TestAnOlderBuildMayWriteSnapshots +TestSnapshotShapeWithProtectedFields' . ./internal/e2e && go test -count=1 ./gen ./schema ./sdl && go vet ./... && git diff --check

loom_snapshots keeps a state and a version, and nothing about the state's shape.
After a field is added, an old snapshot leaves it empty although the events
before the snapshot would have filled it.

### Requirements
1. Generate a deterministic fingerprint of an aggregate's state shape and store it with each snapshot. When it differs, fold from the events, and replace the snapshot at the next due write. Test an added, removed, renamed and retyped field, with @pii fields, archived events and upcasts, on the combined PostgreSQL read and the separate reads.
2. An older build may write snapshots during a deploy or after a rollback. Its upsert leaves unknown columns as they were, so a fingerprint must also be tied to the version it was written for. Test old, new, old, new.
3. Decide how a snapshot from before this change is treated, and say why. Loading a wrong state silently is not acceptable; measure the cost of the first fold for long streams.
4. A fold whose code changes while the shape stays the same is not detected. Document it and point to O07's rebuild. Generated code from before this change still compiles and runs.

## O07 Backfill and rebuild snapshots
status: todo
needs: O06
files: *.go, cli/**, cmd/**, internal/**, docs/**, CHANGELOG.md
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestBackfillSnapshots +TestBackfillSnapshotsDuringDispatch +TestBackfillSnapshotsResumes' . ./internal/e2e ./cli/... && go build -o /dev/null ./cmd/... && go vet ./... && git diff --check

Loom writes a snapshot only when a dispatch crosses the next multiple of N, so a
stream that was already long when @snapshot was added gets none. Runsheet wrote
its own command for this.

### Requirements
1. Add a client method and a CLI command that find streams whose snapshot is missing, too old or of another shape. The default only prints the plan, with counts. Applying it needs an explicit flag. A rebuild option replaces current ones too.
2. Work in bounded batches with progress and cancellation, and carry on after an interruption. A repeat run changes nothing.
3. A dispatch at the same time never has its newer snapshot replaced by an older one, and the append lock is not held while folding. Handle @pii, shredded streams and archived events; report a stream that cannot be folded and go on.

## O08 Design workflow versioning
status: todo
files: docs/adr/**, docs/notes/workflow-backlog.md
checks: ls docs/adr/*workflow*version*.md && git diff --check

This is W09 in docs/notes/workflow-backlog.md, which needs T04 (replay without
live effects). Read both, docs/notes/temporal-lessons.md, ADR 0010, 0012 and
0018, operation_plan.go and looprun.go. Write a proposed ADR. Write no code.

### Requirements
1. Say what a version covers: a loop's look, a process and a frozen operation plan. Say where it is recorded, what the schema declares, and what happens to an instance in progress on upgrade and on rollback, on both stores. Cover instances from before versioning, @supervised_by parents and children, open waits, approvals, held resources, stored commands and effects in doubt.
2. Compare at least two designs, such as keeping old handlers in one build and running old and new builds side by side. Loom has one leader per service, so say what each does to generation election. Recommend one, with its cost to a service that never uses it.
3. If no handler fits an instance, it is held where an operator can see it, with an owner and a next action. It never changes silently. Migration is explicit and leaves an audit record.
4. Split the work into items with named tests, including an old fixture resumed on a new build that compares commands, deadlines, effects and repair IDs with no live call. Say which part of T04 has to come first. Mark the ADR proposed: the maintainer accepts it.

## O09 Build workflow versioning
status: held
needs: O08
files: *.go, schema/*.go, sdl/*.go, gen/**, cmd/**, internal/**, loomtest/*.go, docs/**, CHANGELOG.md
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestWorkflowVersionUpgrade +TestWorkflowVersionRollback +TestAnIncompatibleWorkflowIsHeld' . ./internal/e2e && go vet ./... && git diff --check

Held until the maintainer accepts O08's ADR. Replace this item with the ones the
ADR lists before it is started.

### Requirements
1. An instance started before an upgrade goes on with compatible decisions, and after a rollback too, as the accepted ADR says.
2. An instance with no compatible handler is held visibly and can be migrated with an audit record.

## O10 Verify the release candidate
status: todo
needs: O01, O02, O03, O04, O05, O06, O07
files: docs/measurements/**, CHANGELOG.md
pass-env: LOOM_TEST_PG
worker-minutes: 90
checks: sh specs/loom-held-resources-check.sh '+TestResourceStore +TestClientClose +TestASlowTimerDoesNotDelayOthers +TestDismissDeadLetter +TestASnapshotOfAnotherShapeIsRefolded +TestBackfillSnapshots' . ./internal/e2e && go vet ./... && go build -o /dev/null ./cmd/... && git diff --check

Does not wait for O08 or O09.

### Requirements
1. Run both full suites, plain and with -race, on one commit, against a PostgreSQL shown to be reachable. Report commands, counts, failures and skips.
2. Migrate a database made by v0.223.0 on both stores, with timers, retries, dead letters and snapshots in it. On PostgreSQL, run v0.223.0 and the new build on it at the same time.
3. Compare dispatch, timer and snapshot benchmarks with v0.223.0, and record the results with the hardware and variance. No publishing, merging or tagging.
