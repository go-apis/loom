# Loom held resources — ADR 0021 implementation queue
worker: codex
reviewer: claude
parallel: 1
rounds: 2
worker-minutes: 30
check-timeout-s: 1200
checks-first: no
worker-mcp: none
reviewer-mcp: none
protected: specs/loom-held-resources*, docs/adr/0021-*, .github/**
protected-strict: true

Template only. Use a writable copy outside a clean checkout as described in
[the spec](loom-held-resources.md) §12. Harn commits locally; no publishing,
merging, changing the ADR status or using production infrastructure. Follow
AGENTS.md and docs/architecture/overview.md. Use disposable fixtures and test
failures before fixes. `needs` names prerequisite items; use the same run copy
across invocations. New packages do not exist at baseline, so the coordinator
runs scoped checks after each implementation. Use the test naming convention
in §11 (a + prefix requires both store subtests). Scoped checks do not replace
the release gates. R18 stays held until the maintainer supplies external evidence.
Store run data outside git.

## R01 Parse and generate loop resource declarations
status: todo
files: schema/*.go, sdl/*.go, gen/*.go, gen/testdata/**, loom.go, resource*.go
checks: sh specs/loom-held-resources-check.sh 'TestTheSchemaRefusesBadResources' ./sdl ./schema ./gen && go test -count=1 ./schema ./sdl ./gen && git diff --check

Read AGENTS.md and specs/loom-held-resources.md §§1–2. Do not implement runtime I/O.

### Requirements
1. Parse resources only inside loop aggregates. Test defaults, valid explicit timeouts and every refusal in §2 with file and line in TestTheSchemaRefusesBadResources.
2. Generate deterministic registry definitions and per-resource constants. Check generated identifier collisions and preserve output for schemas without resources.
3. Exercise generation followed by generate --check on a fixture. Do not change event formats, upcasts or manually edit generated code.

## R02 Define driver capabilities and safe resource specs
status: todo
needs: R01
files: resource*.go, client.go, loomtest/resource*.go, internal/architecture/*.go
checks: sh specs/loom-held-resources-check.sh 'TestResourceDriver TestASpecIsLimited TestResourceRedaction' . ./loomtest ./internal/architecture && go test -count=1 ./internal/architecture && git diff --check

Read specs/loom-held-resources.md §§3–4 and 11. Core never imports a provider.

### Requirements
1. Add the driver, watcher, key, handle, status, error and public record contracts. Require registration for every declared driver; handle unused registrations without starting sweepers.
2. Enforce the 64 KiB limit, closed spec validation and safe reference policy before persistence. Public records must not include handles, raw specs or raw errors. Test invalid JSON, oversize, marker and sentinel cases.
3. Provide loomtest.FakeDriver with controllable clock, independent locality/replay modes, creation counters, late completion barriers, watcher and inventory faults. Test deterministic concurrent use under race detection.

## R03 Bind the installation and derive collision-safe identity
status: todo
needs: R02
files: resource*.go, client.go, runner.go, election.go, generation.go, internal/e2e/resources*.go
checks: sh specs/loom-held-resources-check.sh 'TestResourceScope TestALocalDriverRefusesAnElection' . ./internal/e2e && git diff --check

Read specs/loom-held-resources.md §§3 and 5. Keep identity checks independent of a particular driver.

### Requirements
1. Implement versioned identity encoding and full ownership and spec digests. Verify exact scope and immutable backend identity for adoption or stop. Test different namespaces, installations, drivers, punctuation, case, shortened names and mismatched metadata.
2. Require explicit installation identity for enabled services. Test local host binding and exclusive controller lifetime, including release on startup failure and shutdown, resolved generation and pending lookup. Test persisted host mismatch in R04. Negative generation is not proof of exclusivity.
3. Keep disabled services compatible. Provide the checks used by R04 to compare the stored installation and host binding; never infer ownership from a prefix.

## R04 Persist attempts, binding and recovery state on both stores
status: todo
needs: R03
files: resource*.go, client.go, runner.go, db_migrate.go, sqlite*.go, internal/postgres/*.go, internal/sqlite/*.go, internal/e2e/resources*.go, gen/*sqlite*.go
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestResourceStore +TestResourceBinding TestALocalDriverRefusesAnElection' . ./internal/postgres ./internal/sqlite ./internal/e2e ./gen && git diff --check

Read specs/loom-held-resources.md §§5–7. Use an isolated Postgres instance. Require a live connection; do not treat skipped coverage as passing.

### Requirements
1. Implement equivalent idempotent migrations and storage primitives for §6.1, including loop ending, note IDs, claim epoch, observation revision, high-water marks, binding and inventory trust. Round-trip and re-migrate on both stores in TestResourceStore. Enforce §11 named subtests and a live PG ping in a shared fixture.
2. TestResourceBinding must quarantine unprovisioned, mismatched and reset-after-restore stores before launch or deletion. Test persisted host mismatch in TestALocalDriverRefusesAnElection. Test explicit binding, incarnation rotation on trust reset, and adoption of existing work across restore.
3. Test allocation under contention, rollback, stable sequence order and no attempt identity reuse. Store durable barrier generations, per-ending escalation windows, independent cleanup claims and operator audit records. No driver I/O inside transactions. Existing services must still start without resource configuration.

## R05 Commit loop intents and acknowledge notes atomically
status: todo
needs: R04
files: resource*.go, loop*.go, internal/e2e/resources*.go, loomtest/loop*.go
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestResourceStore +TestResourceRollback +TestResourceIntent TestASpecIsLimited' . ./internal/e2e && git diff --check

Read specs/loom-held-resources.md §§4 and 6.2. Exercise command and no-command turn paths on both stores.

### Requirements
1. Implement Hold, Restart, Release, Looking.Resource, Resources and ResourceNotes. Cover undeclared or outside-look calls, invalid specs, coalesced vs conflicting intent, released vs unreleased attempts and LookDone conflicts.
2. In TestResourceRollback fail a returned command and lose the lease before settlement. No intent, driver action or note acknowledgement survives rollback. Successful turns acknowledge only delivered note IDs.
3. Preserve the immutable spec while held. Queue at most one successor, expose it alongside the retiring attempt and block start behind all unreleased predecessors. Check the hold barrier and generation in settlement. Release cancels pending successors. Do not enable background starts yet.

## R06 Fence claims and asynchronous completions
status: todo
needs: R05
files: resource*.go, internal/e2e/resources*.go, loomtest/resource*.go
pass-env: LOOM_TEST_PG
checks: RESOURCE_TEST_COUNT=3 sh specs/loom-held-resources-check.sh '+TestResourceStore +TestResourceClaimFence' . ./internal/e2e && git diff --check

Read specs/loom-held-resources.md §§6.2–6.5. Test with deterministic barriers, not sleeps.

### Requirements
1. Claim due work with store time, token, monotonic epoch, owner and lease. Check barriers before launch and persist possible in-flight launch before any external call. Never keep a DB transaction open during backend work.
2. Reject stale or expired completions, including superseded desired intent, and atomically append notes and wake only on accepted transitions. A stale external result can prompt reconciliation but not overwrite state.
3. TestResourceClaimFence covers competing Postgres workers, SQLite serial interleavings, takeover, duplicate answers, stop races and lost commit acknowledgements. Assert exact visible outcomes and note counts.

## R07 Start after commit and reconcile uncertain launches
status: todo
needs: R06
files: resource*.go, client.go, runner.go, loop*.go, internal/e2e/resources*.go, loomtest/resource*.go
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestResourceStore +TestAHeldResourceStartsOnce +TestACrashAfterTheTurnStillStarts +TestACrashDuringStartDoesNotStartTwice +TestANewControllerAdoptsLiveResources +TestStartFailuresRetryThenFail +TestResourceUncertainStart' . ./internal/e2e && git diff --check

Read specs/loom-held-resources.md §§3 and 6.3. Use fake drivers only; keep incomplete runtime paths off by default.

### Requirements
1. Wake the runner after commit and recover missed work every LoopSoon. Claim before launch, adopt a verified existing instance, respect the original start deadline and back off only on proven safe retries.
2. Reconcile ambiguous outcomes with Find first. For a non-replayable missing launch remain unknown with a visible action and deadline. No blind retry or automatic replacement. No driver contact for rolled-back turns. Until R09 lands, refuse unresolved releases rather than starting successors.
3. Implement the start, crash, adoption, failure and uncertain launch tests in §11 on both stores, counting actual creations separately from calls, including a lost response after an already exited job.

## R08 Reconcile liveness, intermittent failures and watcher gaps
status: todo
needs: R07
files: resource*.go, loop*.go, client.go, runner.go, internal/e2e/resources*.go, loomtest/resource*.go
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestResourceStore +TestAnExitReachesTheLook +TestAWatchedExitWakesTheLoop +TestResourceObservationLoss +TestAParkedLoopKeepsItsResources' . ./internal/e2e && git diff --check

Read specs/loom-held-resources.md §§6.4 and 8.

### Requirements
1. Bound probe time and concurrency, reuse fresh state, periodically reconcile all scopes and wake on watcher hints. Recover startup, missed notifications, channel closure and disconnection with polling and bounded reconnects.
2. Treat repeated timeouts as unknown, not gone. Preserve last confirmed state, record recovery, guard against old observations, and never restart on probe failure. No duplicate notes on identical observations.
3. Prove exit, watcher, observation loss and parked-loop cases from §11 on both stores, including cancellation and goroutine cleanup on shutdown.

## R09 Release, restart and finish under supervision
status: todo
needs: R08
files: resource*.go, loop*.go, supervise.go, internal/e2e/resources*.go, loomtest/resource*.go
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestResourceStore +TestRestartStopsThenStartsTheNextAttempt +TestLookDoneReleasesInReverse +TestAStopThatFailsComesBackToTheLoop +TestResourceReleaseDuringStart +TestResourceRestartStates +TestResourceEndingRecovery' . ./internal/e2e && git diff --check

Read specs/loom-held-resources.md §§6.2–6.5 and 8. Stop must not race a late start into duplicate work.

### Requirements
1. Reconcile by exact handle, one stop per instance at a time, reverse sequence order. Invalidate superseded claims. Handle release during start and verified late arrival. Unknown or in-flight launches block release and successor creation until resolved.
2. Prove restart ordering from running, exited, gone and start_failed, with repeated restart during stop. No implicit restart, no simultaneous attempts. Exercise stop retry and escalation with a controllable clock, including a second LookDone with a fresh deadline.
3. Test durable ending and recovery on both stores, including a crash after external stop. No ordinary look during ending; exactly one ChildDone after final release. On stop_failed surface the note and allow supervised parking.

## R10 Quarantine orphan candidates before cleanup
status: todo
needs: R09
files: resource*.go, client.go, runner.go, internal/e2e/resources*.go, loomtest/resource*.go
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestResourceStore +TestAnOrphanIsStoppedAndAnOwnedOneKept +TestTheSweepStopsAtItsLimit +TestResourceSweepQuarantine' . ./internal/e2e && git diff --check

Read specs/loom-held-resources.md §7. Use synthetic inventories; never enumerate or stop host workloads.

### Requirements
1. Default to report-only. Require trust, explicit opt-in, complete scoped inventories, independent ownership metadata, grace and consecutive observations. Lost leadership, interrupted observation or partial enumeration fails closed.
2. Preflight across drivers before acting. Above the limit stop zero. Recheck exact backend identity, eligibility and leadership under a cleanup claim and exclude concurrent adoption. Missing from List is not proof of death.
3. Test the three §11 sweep cases on both stores including ownership races, cross-installation lookalikes, restored state, active rows and threshold boundaries. Record redacted decisions.

## R11 Support parked release, retention and operator resolution
status: todo
needs: R10
files: resource*.go, loop*.go, supervise.go, retention*.go, delete*.go, internal/e2e/resources*.go
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestResourceStore +TestResourceParkedRelease +TestResourceRetention +TestResourceOperator' . ./internal/e2e && git diff --check

Read specs/loom-held-resources.md §§8–9. No product-specific scheduling or credential implementation.

### Requirements
1. Expose Resources and HeldResources with the redacted ResourceInspection fields in §9 and a trusted operator API. Persist exact-attempt release independent of normal looks; reject stale requests and superseded holds. Persist revocation across cleanup, RestartChild and controller restart. Require explicit, audited reauthorization with the current barrier generation before new holds on both stores.
2. Support binding confirmation and explicit uncertain-outcome resolution with actor, epoch, reason, evidence and audit. Refuse known live instances, missing proof or stale authority. No unconditional forget.
3. Implement deletion and retention rules including prevention of instance-name reuse. Prove unresolved work and undelivered notes survive archive and restart. Exercise TestResourceRetention and TestResourceOperator.

## R12 Expose redacted CLI, console and operational measurements
status: todo
needs: R11
files: cli/resources/*.go, cmd/loom/*.go, console*.go, console.html, resource*.go, telemetry*.go, internal/e2e/resources*.go
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestResourceStore +TestResourceSurfaceRedaction TestResourceRedaction TestResourceCLI' . ./internal/e2e ./cli/resources ./cmd/loom && git diff --check

Read specs/loom-held-resources.md §9 and the architecture map. Demonstrate with synthetic data only.

### Requirements
1. Add scoped resources list, release, reconcile, resolve and reauthorize commands through the trusted API. Require an explicit confirmed target and evidence for mutating resolutions. TestResourceCLI covers stale commands and report-only behavior.
2. Show current status, attempt, notes and next action in the console. Capture a local screenshot of running, unknown and ending examples for PR review outside tracked source.
3. In TestResourceSurfaceRedaction trace driver calls, enforce bounded metric labels and test redaction of every output path with synthetic sentinels. Never expose specs, raw handles, env values or backend errors.

## R13 Implement the local process provider
status: todo
needs: R11
files: providers/proc/*.go, providers/proc/README.md
checks: sh specs/loom-held-resources-check.sh 'TestResourceProcessLifecycle' ./providers/proc && go test -race -count=1 ./providers/proc && git diff --check

Read specs/loom-held-resources.md §§3, 10–11. Use only provider-owned short-lived test helpers in disposable directories.

### Requirements
1. Implement the local non-replayable driver with typed templates, private durable reservations before spawn, atomic handle persistence and process-group ownership checks. Keep platform-specific code isolated from core.
2. TestResourceProcessLifecycle covers normal adoption, real controller loss between spawn and handle persistence, stale PID and process start time, cancellation and verified group stop. Ambiguity cannot create a second process or signal a foreign one.
3. Provide Linux and macOS test paths. Record the host actually tested and leave missing platform evidence to R18. Prove cleanup even on test failure.

## R14 Implement the local Podman provider
status: todo
needs: R11
files: providers/podman/*.go, providers/podman/README.md
checks: sh specs/loom-held-resources-check.sh 'TestResourcePodmanLifecycle' ./providers/podman && go test -race -count=1 ./providers/podman && git diff --check

Read specs/loom-held-resources.md §§3, 10–11. Default to an isolated fake REST server. Never use a host or production socket.

### Requirements
1. Implement typed pod/container templates over net/http on a configured Unix socket. Validate ownership labels and immutable IDs on adoption and stop. Do not import Podman bindings. Advertise no replay guarantee.
2. TestResourcePodmanLifecycle covers scoped all-state listing, partial create, dropped replies, exited container adoption, disconnection and event-stream recovery, same-name wrong-owner refusal and cleanup by ID only.
3. Add opt-in integration tests for a dedicated disposable LOOM_TEST_PODMAN_SOCKET, including two installations. Record clear skips when unavailable. R18 requires a real run, not just mocks.

## R15 Replay the resource fault matrix on both stores
status: todo
needs: R12, R13, R14
files: internal/e2e/resources*.go, loomtest/resource*.go, resource*_test.go
pass-env: LOOM_TEST_PG
checks: RESOURCE_TEST_COUNT=3 sh specs/loom-held-resources-check.sh 'TestTheSchemaRefusesBadResources TestResourceDriver TestASpecIsLimited TestResourceRedaction TestResourceScope TestALocalDriverRefusesAnElection +TestResourceStore +TestResourceBinding +TestResourceRollback +TestResourceIntent +TestResourceClaimFence +TestAHeldResourceStartsOnce +TestACrashAfterTheTurnStillStarts +TestACrashDuringStartDoesNotStartTwice +TestANewControllerAdoptsLiveResources +TestStartFailuresRetryThenFail +TestResourceUncertainStart +TestAnExitReachesTheLook +TestAWatchedExitWakesTheLoop +TestResourceObservationLoss +TestAParkedLoopKeepsItsResources +TestRestartStopsThenStartsTheNextAttempt +TestLookDoneReleasesInReverse +TestAStopThatFailsComesBackToTheLoop +TestResourceReleaseDuringStart +TestResourceRestartStates +TestResourceEndingRecovery +TestAnOrphanIsStoppedAndAnOwnedOneKept +TestTheSweepStopsAtItsLimit +TestResourceSweepQuarantine +TestResourceParkedRelease +TestResourceRetention +TestResourceOperator +TestResourceSurfaceRedaction TestResourceCLI TestResourceProcessLifecycle TestResourcePodmanLifecycle' . ./sdl ./loomtest ./internal/e2e ./cli/resources ./providers/proc ./providers/podman && git diff --check

Read specs/loom-held-resources.md §11. Test-only item: hold and report any implementation defect rather than weakening the contract.

### Requirements
1. Map every §11 acceptance row to a named test. Add deterministic fault schedules spanning commit, claim, external creation, observation, stop and restart. Provide replayable failure traces without private state.
2. Exercise every applicable runtime case explicitly on both stores. Fail the acceptance run if a required store is absent or skipped. Repeat races with two Postgres controllers and equivalent serial interleavings on SQLite.
3. Verify actual creation counts, one completion, bounded retries, no leaked goroutines or test resources and a visible recovery path for unresolved attempts.

## R16 Measure lifecycle overhead and recovery at scale
status: todo
needs: R15
files: resource*_test.go, internal/e2e/resources*_test.go, docs/measurements/held-resources.md
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestResourceStore' . ./internal/e2e && out=$(go test -run '^$' -bench '^BenchmarkResource' -benchtime=1x -benchmem . ./internal/e2e) && printf '%s\n' "$out" | grep '^BenchmarkResource' && git diff --check

Read specs/loom-held-resources.md §11. Use synthetic resources and disposable databases, never launch fleets of real processes or pods.

### Requirements
1. Add BenchmarkResource cases for registration/lookup, claim contention, cold adoption, inventory, release, polling, watcher and idle monitoring. Provide small default and opt-in scale runs up to the §11 limits.
2. Save commands, dataset, environment, store, measured latency, allocations, memory, CPU and driver calls. Include empty/disabled overhead and both backends. Distinguish simulation from real-driver evidence.
3. Report missing data and scale limits and provide a reproducible results table. No fabricated timings or claims about job speed from fake calls.

## R17 Document the implementation and operator runbook
status: todo
needs: R16
files: DESIGN.md, README.md, docs/features.md, docs/architecture/overview.md, docs/notes/held-resources.md, skill/files/*.md
checks: go test -count=1 ./internal/architecture ./skill && git diff --check

Read specs/loom-held-resources.md §§1–13. The design is accepted; do not change its status or claim Mesh adoption without evidence.

### Requirements
1. Document the implemented schema, API, opt-in configuration, driver guarantees, local limits and recovery states. Update the architecture map, DESIGN, README, features and agent skill using real symbols.
2. Include a tested operator runbook for first binding, dry-run inventory, backup restore and trust reset, late start, unknown outcome, parked release, stale claim, over-limit sweep and manual resolution. No raw credentials.
3. Link reproducible tests, measured results and outstanding real-driver and Mesh gates. Explicitly separate deferred §13 capabilities from shipped behavior.

## R18 Verify release and independent Mesh adoption evidence
status: held
needs: R17
empty-ok: yes
files: docs/measurements/held-resources.md
pass-env: LOOM_TEST_PG
checks: sh specs/loom-held-resources-check.sh '+TestResourceStore' . ./internal/e2e && go vet ./... && go build -o /dev/null ./cmd/... && git diff --check

Manual release gate. Only the maintainer may change this item to todo after supplying external evidence on the run copy. Read AGENTS.md and specs/loom-held-resources.md §11. Review evidence, do not start real jobs or modify another repository.

### Requirements
1. Verify both full suites on the exact candidate commit with PostgreSQL confirmed live, plus SQLite, vet, build, diff, race and benchmark results. Report skips and block missing required evidence. Record revisions and reproducible commands.
2. Require Linux and macOS process evidence and real isolated Podman evidence. Require the separate Mesh port and all ten scenarios including real controller SIGKILL and an upgrade during a running Harn job. Verify stable identity, work continuity, one creation/result and final cleanup.
3. Check the before/after phase and timing comparison, visual evidence and independent reviewer verdict. Leave any missing proof explicitly held. No publishing, automatic acceptance, release, PR merge or tag.
