# Spec: what the products need from Loom

**For:** the Loom session working in `go-apis/loom`.

**Why:** Anythink's shared law (handbook `docs/laws.md`, law 1, 30 December 2026): a gap a product finds in Loom goes on Loom's
backlog and is built next, ahead of new Loom work, unless Codex judges it doesn't belong in Loom. Codex read every product's
`docs/loom-gaps.md` (mesh-api, wardroom-api, rigger-api, latchkey, registry-api), merged duplicates and kept the 65 below; one gap
went back to its product. Names and shapes only: no product's text is copied here. Some may overlap `specs/mesh-needs.md` and
`specs/rigger-needs.md`; where one is already built or queued there, say so in the item and close it.

## G01: Validate resource runner identity

Needed by: mesh/mesh-api

What Loom should provide: New must reject ResourceRunner with configured drivers and no ResourceInstallationID, even with zero declarations.

A reproduction (shapes only): Pass one fake driver and an empty resource registry.

Done when: Startup names the missing setting before discarding unused drivers.

## G02: Keep series maintenance on one connection

Needed by: mesh/mesh-api

What Loom should provide: Use the lock transaction for capability checks, maintenance functions and partition DDL in MaintainSeries.

A reproduction (shapes only): Maintain a retained series on a one-connection PostgreSQL pool.

Done when: Both function and direct DDL paths finish and release the lock on success or failure.

## G03: Validate worker pool capacity at startup

Needed by: mesh/mesh-api

What Loom should provide: Calculate Start’s minimum MaxConns from enabled listeners, leases and work connections.

A reproduction (shapes only): Start a process with two PostgreSQL connections and no resource runner.

Done when: Insufficient pools fail with the required size before workers start. The minimum supports foreground work.

## G04: Page the log backwards by sequence

Needed by: mesh/mesh-api

What Loom should provide: Add an exclusive LogQuery.BeforeSeq bound on GlobalSeq.

A reproduction (shapes only): Emit two events at one timestamp and read newest first with Limit 1.

Done when: Paging from each last sequence returns each event once, including timestamp ties.

## G05: Allow clients to opt out of resource ownership

Needed by: mesh/mesh-api

What Loom should provide: Add an explicit disabled mode for resource management on a shared registry.

A reproduction (shapes only): Open a schema declaring a driver on a client without that driver or installation ID.

Done when: Ordinary work succeeds, Hold fails explicitly and disabled clients never sweep resources. Default validation remains strict.

## G06: Expose intentional driver diagnostics

Needed by: mesh/mesh-api

What Loom should provide: Persist a driver-supplied public failure detail alongside ResourceRecord.Error for each attempt.

A reproduction (shapes only): Return a typed start refusal with a public detail and a separate internal error, then reopen the store.

Done when: The next look sees the code and supplied detail only. A new attempt clears stale detail.

## G07: Expose the bound resource reference

Needed by: mesh/mesh-api

What Loom should provide: Return the stored immutable Ref on ResourceRecord through Looking.Resource.

A reproduction (shapes only): Start a resource with distinct name and Ref, then restart the runner.

Done when: The look receives the original Ref for that binding even after restart.

## G08: Process independent instances concurrently

Needed by: mesh/mesh-api

What Loom should provide: Offer bounded per-process concurrency keyed by namespace, aggregate and ID, with ordered delivery per key.

A reproduction (shapes only): Block the first effect for A, then append events for B and A.

Done when: B progresses independently, A stays ordered and recovery never skips unfinished work below the checkpoint.

## G09: Filter log pages by multiple event types

Needed by: mesh/mesh-api

What Loom should provide: Add LogQuery.Types with union semantics and retain the single Type option.

A reproduction (shapes only): Interleave events of three types and request two with a page limit.

Done when: Filtering precedes the limit and one sequence cursor pages the merged result in either direction.

## G10: Isolate inventory and trust by driver

Needed by: mesh/mesh-api

What Loom should provide: Scope trust, inventory failures and sweep decisions to an installation and driver.

A reproduction (shapes only): Make one driver fail List while a trusted peer reports an orphan.

Done when: The trusted peer completes its sweep. The failed driver is reported and no destructive decision uses its incomplete inventory.

## G11: Scope worker leases to the store schema

Needed by: mesh/mesh-api

What Loom should provide: Include the resolved PostgreSQL store schema in process and resource lease identities and holder queries.

A reproduction (shapes only): Run one service in two schemas of one database, with two replicas per schema.

Done when: Each schema elects its own leader for each lease and replicas in one schema still exclude each other.

## G12: Preserve fractional SQLite intervals

Needed by: mesh/mesh-api

What Loom should provide: Keep subsecond precision in SQLite interval conversion and due-time arithmetic.

A reproduction (shapes only): Schedule intervals of 250 ms and 1.5 s on a controlled clock.

Done when: Each next deadline advances by the requested interval and no positive interval becomes a busy loop.

## G13: Recover abandoned timer claims

Needed by: mesh/mesh-api

What Loom should provide: Record owner and generation on claims, fence stale completions and reclaim claims after confirmed loss of ownership.

A reproduction (shapes only): Stop a worker after claiming two due timers and start a successor.

Done when: The successor recovers both without the full claim timeout. Live owners keep exclusive claims and stale releases cannot clear new claims.

## G14: Make worker shutdown and SQLite status observable

Needed by: mesh/mesh-api, wardroom/wardroom-api

What Loom should provide: Provide Client.Close or WaitStopped to drain workers and release owned claims, expose claim owners and make Client.Status backend-aware. Close owned SQLite handles.

A reproduction (shapes only): Cancel Start during a tick, wait for shutdown, then reopen SQLite and inspect Status.

Done when: Shutdown leaves no worker, owned handle or live claim behind. Caller pools stay open. SQLite returns schedules, runners and instances without querying pg_locks.

## G15: Run independent timers on time

Needed by: mesh/mesh-api

What Loom should provide: Provide bounded timer concurrency, wake at the next deadline, renew active claims and route durable retries through process execution.

A reproduction (shapes only): Block one recurring callback while a different schedule and a retry become due.

Done when: Independent work progresses before the blocked callback returns, with no overlap for one occurrence even past the lease interval.

## G16: Disambiguate cross-namespace cursors

Needed by: mesh/mesh-api

What Loom should provide: Include namespace in the total ordering and Cursor for AllNamespaces queries.

A reproduction (shapes only): Store equal sort values and IDs in two namespaces and page one row at a time.

Done when: Pages and Every return both rows exactly once in both directions on both stores.

## G17: Separate readiness from health advice

Needed by: mesh/mesh-api

What Loom should provide: Expose a readiness verdict with underlying check errors and stall status. Omit actions for disabled checks.

A reproduction (shapes only): Compare a healthy store with optional checks off, transient lag, a stalled runner and an unreachable store.

Done when: Readiness distinguishes inability to serve from advisory warnings and preserves the cause of failed checks.

## G18: Retire obsolete failed effects

Needed by: mesh/mesh-api

What Loom should provide: Mark failed effects skipped by a successfully completed delivery as superseded within that delivery scope.

A reproduction (shapes only): Fail an effect, park the event and redrive successfully without invoking it.

Done when: Health clears the obsolete failure, preserves its history and leaves in-doubt effects and other scopes untouched.

## G19: Trace scheduled callbacks and hooks

Needed by: mesh/mesh-api

What Loom should provide: Wrap Every callbacks in a named span with failure status and propagate the originating span to notification hooks.

A reproduction (shapes only): Trace a tick that dispatches a command and fails, then trigger a runner hook.

Done when: The command and failure log share the tick trace. Hooks receive the relevant operation context.

## G20: Filter change notifications

Needed by: mesh/mesh-api

What Loom should provide: Offer Watch filters for event types, aggregates and namespaces with committed change metadata.

A reproduction (shapes only): Watch one type and dispatch a no-op, an unrelated event and a matching event.

Done when: Only committed matches wake the filtered watcher, including writes from another instance.

## G21: Page loop waits

Needed by: mesh/mesh-api

What Loom should provide: Add a wait query with aggregate, namespace, deadline cutoff and stable cursor support.

A reproduction (shapes only): Create future and overdue waits on several instances with tied deadlines.

Done when: A scoped overdue scan returns every matching wait once through Pages.

## G22: Seed looks for existing streams

Needed by: mesh/mesh-api

What Loom should provide: Provide an idempotent loop adoption pass for aggregates newly marked @loop.

A reproduction (shapes only): Create streams before adding @loop and leave them idle through migration.

Done when: Every existing instance gets an initial look without another event. Reruns preserve existing waits.

## G23: Expose unseen events in LoopDue

Needed by: mesh/mesh-api

What Loom should provide: Return the same pending-event indicator as Looking.Event from the stored event and look positions.

A reproduction (shapes only): Append after a look without advancing the clock.

Done when: LoopDue reports unseen work until a look consumes it, even when timestamps tie.

## G24: Migrate record state to aggregate streams

Needed by: mesh/mesh-api

What Loom should provide: Declare a former record source and a state mapping for a resumable migration with a versioned replay baseline.

A reproduction (shapes only): Change a record with a field absent from its events into an aggregate of the same name.

Done when: Load and rebuild retain the mapped field, later events fold once and rerunning migration cannot overwrite newer state.

## G25: Withdraw open approvals

Needed by: mesh/mesh-api, wardroom/wardroom-api

What Loom should provide: Add WithdrawApproval for looks and clients with a reason and a distinct withdrawn state.

A reproduction (shapes only): Ask for approval, withdraw before its deadline and attempt a late answer.

Done when: Withdrawal atomically ends the wait and removes the open item. A concurrent answer and withdrawal have one winner.

## G26: Retry rolled-back PostgreSQL dispatches

Needed by: mesh/mesh-api

What Loom should provide: Apply bounded conflict retries to Dispatch transactions aborted with SQLSTATE 40P01.

A reproduction (shapes only): Race a policy-driven record update with a direct update taking locks in reverse order.

Done when: A deadlock victim retries the whole transaction within budget and commits once. Ambiguous commit failures are never retried as deadlocks.

## G27: Authorize individual approval reads

Needed by: mesh/mesh-api

What Loom should provide: Apply the requesting aggregate’s read rules or an explicit approval visibility predicate before pagination.

A reproduction (shapes only): List approvals from two differently protected instances in one namespace.

Done when: Get and list agree on visibility and page boundaries disclose no unauthorized rows.

## G28: Authorize approval answers explicitly

Needed by: mesh/mesh-api, wardroom/wardroom-api

What Loom should provide: Allow an approval to reference a command’s authorization rules, restrict transports and disable gateway answering.

A reproduction (shapes only): Ask for a restricted decision and try a broad-access caller without the required grant through each gateway.

Done when: Only eligible callers on enabled transports can answer. Broad access alone cannot satisfy an explicit restriction.

## G29: Coordinate named critical sections across clients

Needed by: mesh/mesh-api

What Loom should provide: Provide Client.WithLock(ctx, key, fn) scoped to a store, with cancellable acquisition and automatic release.

A reproduction (shapes only): Run two read-then-dispatch callbacks on different clients with the same key and a third with another key.

Done when: Same-key callbacks serialize, independent keys progress and cancellation or owner loss releases resources on each backend.

## G30: Reject unknown REST command fields

Needed by: mesh/mesh-api

What Loom should provide: Validate command bodies against generated input shapes and report unknown field paths.

A reproduction (shapes only): Submit a valid command plus an undeclared property.

Done when: REST returns 400 naming the property before dispatch and emits no event.

## G31: Support resumable and finite subscriptions

Needed by: mesh/mesh-api, rigger/rigger-api, anythink/registry-api

What Loom should provide: Allow Subscription fields and operation views, initial absence, cursor-based incremental lists, a final-result hook and Access expiry. Select transport by operation and use the G63 error formatter.

A reproduction (shapes only): Follow a missing object, append more than a page, then signal finality. Repeat with an expiring grant, a policy refusal and incompatible Accept headers.

Done when: The initial state is explicit, each new row arrives once and the final page precedes completion. Expiry stops delivery. Errors retain extensions without a success marker. Queries use JSON and unsupported stream requests fail clearly.

## G32: Dispatch setting changes atomically

Needed by: mesh/mesh-api

What Loom should provide: Expose setting changes as command inputs with a committed change event and watcher notification.

A reproduction (shapes only): Batch a setting update with a command that rejects, then retry successfully.

Done when: Failure rolls back value, history and event. Success makes all visible together and wakes watchers.

## G33: Import historical setting values

Needed by: mesh/mesh-api

What Loom should provide: Provide a privileged seed operation with original effective time, actor, reason and separate import audit time.

A reproduction (shapes only): Import a prior value, then make a normal change.

Done when: History preserves both times and provenance. Repeating the seed cannot replace a newer value.

## G34: Compare setting revisions on write

Needed by: mesh/mesh-api

What Loom should provide: Return a revision and accept an expected revision on SetSetting and ResetSetting, including an absent-history precondition.

A reproduction (shapes only): Race two first writes, then reset with an obsolete revision.

Done when: Only one first write commits. Stale writes return a conflict without adding history, including after reset.

## G35: Type and authorize setting changes

Needed by: mesh/mesh-api

What Loom should provide: Allow declared object and list shapes, per-setting @allow and a change handler that validates and emits events.

A reproduction (shapes only): Submit a structured setting with an invalid member, a denied caller and a valid change.

Done when: All entry points enforce the declared shape and applicable rights. Rejections have no side effects and accepted events commit with the value.

## G36: Override series retention at runtime

Needed by: mesh/mesh-api

What Loom should provide: Support Config.SeriesRetention by series name with second precision, schema defaults and reconciliation of existing retention policies.

A reproduction (shapes only): Shorten an existing series from days to seconds and place rows on either side of the cutoff.

Done when: Maintenance honors the configured cutoff on SQLite, PostgreSQL and TimescaleDB without rounding to days or retaining obsolete policies.

## G37: Append series rows in a dispatch

Needed by: mesh/mesh-api

What Loom should provide: Accept typed series appends as handler results or dispatch operations in the current transaction.

A reproduction (shapes only): Emit an event and two rows, then reject a later command in the batch.

Done when: Rollback leaves neither events nor rows. A successful retry persists each once.

## G38: Offer a policy-aware REST surface

Needed by: mesh/mesh-api

What Loom should provide: Expose a public REST handler using gateway Auth, Policy, actor identity, row and field rules, custom operations, settings and approvals. Mount operator routes separately.

A reproduction (shapes only): Serve protected reads and commands with restricted callers and an unrelated operator endpoint.

Done when: REST and GraphQL agree on visible data and permitted writes, caller headers cannot override identity and public routes exclude administration.

## G39: Apply row-aware rules and policy filters

Needed by: mesh/mesh-api, wardroom/wardroom-api, latchkey/latchkey, anythink/registry-api

What Loom should provide: Support namespace-scoped caller lists, IN, contains, literal and blank comparisons, shared scopes and row-dependent field rules. Allow a policy to intersect filters or check related records per row.

A reproduction (shapes only): Combine a caller set, a blank value and a related-record condition across two namespaces. Request a restricted field and page the list.

Done when: Get, list and subscriptions agree. Filtering precedes pagination, missing grants fail closed and caller filters cannot widen access or reveal hidden values.

## G40: List through the handler transaction

Needed by: mesh/mesh-api

What Loom should provide: Add context-based QueryRecords and QueryEntities alongside GetRecord and Load using the handler reader.

A reproduction (shapes only): List both kinds from a command holding the only pool connection.

Done when: Both queries finish on the current transaction and observe its own writes.

## G41: Configure trusted MCP proxy hosts

Needed by: mesh/mesh-api

What Loom should provide: Expose an explicit trusted public host allowlist in MCPOptions for loopback proxy deployments.

A reproduction (shapes only): Send an authenticated proxied request with a configured external authority and another with an unknown authority.

Done when: The configured authority works and default localhost protection remains active for unlisted names.

## G42: Configure MCP discovery and tool exposure

Needed by: mesh/mesh-api, rigger/rigger-api, anythink/registry-api

What Loom should provide: Add Config.Issuers with single-Issuer compatibility, a protected-resource metadata URL override and opt-in operation tools alongside generic tools. Use G63 for tool errors.

A reproduction (shapes only): Configure two issuers, a path prefix and one selected operation. Inspect the challenge, metadata, tool list and a refusal.

Done when: Discovery advertises both issuers at the configured address. Only selected extra tools appear and they enforce the same policy and return the same error extensions.

## G43: Describe public operations and permissions in OpenAPI

Needed by: mesh/mesh-api

What Loom should provide: Generate OpenAPI from the exposed route set with role and rule extensions, visibility controls and descriptions for custom fields, settings, approvals and supported streams.

A reproduction (shapes only): Generate a document with an internal command, a protected field and a public custom read.

Done when: The public document excludes internal operations and matches served routes and field restrictions.

## G44: Declare indexes and queries on aggregate tables

Needed by: mesh/mesh-api

What Loom should provide: Accept index and query declarations on aggregate @table using entity table conventions.

A reproduction (shapes only): Declare a compound index and matching query on two state fields.

Done when: Generation validates the fields, migration creates the index and the generated query pages correctly.

## G45: Address records and aggregates by natural keys

Needed by: mesh/mesh-api, latchkey/latchkey, anythink/registry-api

What Loom should provide: Declare single or composite keys with a server-side mapping to existing UUIDs for reads and commands across REST, GraphQL and MCP.

A reproduction (shapes only): Address the same record and aggregate by key parts and by their existing IDs.

Done when: All transports resolve the same identities, reject contradictory inputs and authorize scoped keys before disclosing existence.

## G46: Declare typed reads and export the composed schema

Needed by: mesh/mesh-api, rigger/rigger-api, anythink/registry-api, latchkey/latchkey

What Loom should provide: Generate query stubs with arguments, standalone output types, derived scalar or object fields, documentation and query aliases. Export composed SDL including Config.Fields and expose declared reads through REST, GraphQL, MCP and OpenAPI.

A reproduction (shapes only): Define a read combining two sources with an output used by no stored state. Add a scalar join, optional object, JSON view and runtime field. Page a retained feed with grouped OR, IN and HAS predicates. Request an oversized page and resume from an expired cursor.

Done when: Generated clients can select the documented fields. Unset objects can return null and JSON views return structured data. Apply G39 policy filters and G45 key lookup. Expired cursors offer a restart point, oversized limits can be refused and missing reads can opt into a typed error.

## G47: Respect nested list nullability

Needed by: mesh/mesh-api

What Loom should provide: Resolve nil slices as empty lists for required list fields and preserve nullable list semantics in nested values.

A reproduction (shapes only): Query a stored value with nil required and optional lists.

Done when: Required lists return [] and optional lists can return null without losing the enclosing object.

## G48: Return aggregate versions with gateway state

Needed by: mesh/mesh-api

What Loom should provide: Expose version on single, list and subscription results. Persist the version alongside each aggregate table row and backfill existing rows.

A reproduction (shapes only): Read and follow an aggregate through a concurrent update using both single and list operations.

Done when: Every result carries the version of exactly the state returned, including pre-existing table rows.

## G49: Resume interrupted aggregate table fills

Needed by: mesh/mesh-api

What Loom should provide: Track migration progress durably and backfill existing streams in bounded batches.

A reproduction (shapes only): Cancel Migrate midway through adding @table, update a populated stream and rerun migration.

Done when: The second run fills all missing rows without overwriting newer state. Completion is recorded only after the final batch.

## G50: Batch read aggregate table rows by ID

Needed by: mesh/mesh-api

What Loom should provide: Extend Client.Entities to resolve aggregate @table metadata without a projection.

A reproduction (shapes only): Request several IDs from a table-backed aggregate with no projection.

Done when: One scoped batch returns the matching rows with the same missing-ID semantics as entity reads.

## G51: Batch stream and record work in a transaction

Needed by: mesh/mesh-api

What Loom should provide: Provide grouped stream loads and appends, Records by ID set, batched record writes and a transaction-bound Dispatch variant.

A reproduction (shapes only): Dispatch to many independent streams and records with a caller-owned progress update, then roll back.

Done when: Statement counts grow by batch, command order and conflict checks hold and rollback removes all changes including progress. Notifications follow commit.

## G52: Preserve timestamp precision across projection writes

Needed by: wardroom/wardroom-api

What Loom should provide: Truncate PostgreSQL timestamp columns to microseconds consistently in tableUpsertBatch and bound writes.

A reproduction (shapes only): Persist a timestamp with 900 ns beyond a whole microsecond by both paths and rebuild.

Done when: Both paths and repeated rebuilds produce the same truncated instant as legacy rows.

## G53: Generate per-aggregate look wiring

Needed by: wardroom/wardroom-api

What Loom should provide: In wire mode generate a look stub and binding per @loop aggregate using the existing convention.

A reproduction (shapes only): Add two loop aggregates, generate twice and construct the registry.

Done when: Both looks are bound without shared edits or a regenerated root stub. User implementations survive regeneration.

## G54: Classify approval answer failures

Needed by: wardroom/wardroom-api

What Loom should provide: Export errors.Is-compatible missing, settled and expired approval errors alongside ErrNotYourApproval.

A reproduction (shapes only): Answer twice, answer after the deadline and answer an unknown request.

Done when: Each refusal is distinguishable from the others and from storage errors without parsing text.

## G55: Step processes and retries under a test clock

Needed by: wardroom/wardroom-api

What Loom should provide: Extend loomtest with caller-driven process and timer polling over a real checkpoint store and effect journal, with deterministic cleanup.

A reproduction (shapes only): Fail a journaled effect, advance fake time through a retry and reopen the store.

Done when: Poll exercises the real retry and checkpoint paths, completed effects stay complete and closing leaves no goroutines.

## G56: Prevent SQLite runner deadlocks under synctest

Needed by: wardroom/wardroom-api

What Loom should provide: Coordinate SQLite writers with cancellation-aware waits compatible with fake time and avoid holding runner mutexes over busy waits.

A reproduction (shapes only): Run concurrent projection, batch and checkpoint workers with default flushing while advancing fake time through repeated ticks.

Done when: Repeated synctest runs advance and shut down with flushing enabled and checkpoints intact.

## G57: Commit approval evidence and commands together

Needed by: wardroom/wardroom-api

What Loom should provide: Add an optional evidence reference to ApprovalAnswer and a transactional answer with companion commands.

A reproduction (shapes only): Answer with evidence and a command that rejects, then retry with a valid command.

Done when: Failure leaves the approval open. Success exposes the answer, evidence, released wait and command effects together.

## G58: Filter and page dead letters

Needed by: wardroom/wardroom-api

What Loom should provide: Offer DeadLetterQuery with runner, exclusive AfterID and Limit.

A reproduction (shapes only): Park a full page for one runner before a letter for a second runner.

Done when: The second runner’s letter is directly reachable and continued scans have no gaps or duplicates.

## G59: Anchor schedules to a UTC time of day

Needed by: wardroom/wardroom-api

What Loom should provide: Support a daily UTC anchor in schedule declarations and the client API. Supply the intended tick time to functions and commands.

A reproduction (shapes only): Deploy mid-day, schedule midnight and delay one invocation past its target.

Done when: Replicas claim one occurrence per target, the tick identifies its intended time and later targets stay anchored.

## G60: Persist the latest manual redrive failure

Needed by: wardroom/wardroom-api

What Loom should provide: Update error and failure classification on failed RedriveDeadLetter attempts as for automatic redrive.

A reproduction (shapes only): Park with one failure and manually retry with a different failure.

Done when: The existing letter reports the second error and classification and remains eligible for appropriate recovery.

## G61: Park process failures atomically with checkpoints

Needed by: wardroom/wardroom-api

What Loom should provide: Commit the dead letter and corresponding process checkpoint in one transaction.

A reproduction (shapes only): Interrupt a permanently failing delivery between parking and checkpoint persistence, then restart.

Done when: Recovery sees either neither change or both. One delivery never produces duplicate letters or an orphaned failure.

## G62: Generate typed command inputs and results

Needed by: rigger/rigger-api, anythink/registry-api, latchkey/latchkey

What Loom should provide: Support list, enum and input-object arguments on Field, strict String inputs, consistent Map literals and variables and a lossless JSON scalar. Add server-only fields, authorized preparation outside the transaction and atomic multi-command mutations with conflict retries and typed results. Format wrapped handler failures through G63.

A reproduction (shapes only): Submit nested input and a large integer, attempt to supply a server field, then run a prepared create twice and force a conflict in a companion command. Compare literal and variable Map values and send a list for String.

Done when: Invalid types fail before dispatch. JSON preserves precision. Preparation supplies trusted values outside the transaction. Writes commit together and an idempotent repeat can return unchanged state. Results can include ID, version, state or a transient value without persisting it.

## G63: Preserve structured refusals and bound gateway validation

Needed by: rigger/rigger-api, anythink/registry-api, latchkey/latchkey

What Loom should provide: Provide a common public error mapper for Auth, wrapped command errors, validation, budgets and storage failures. Carry codes, extensions and applicable retry metadata through GraphQL, streams and MCP. Bound whole-document work and reject cyclic fragments before expansion.

A reproduction (shapes only): Return a wrapped coded refusal, deny authentication and submit documents exceeding configured byte, nesting, definition or field limits or containing a fragment cycle. Repeat a policy denial over a stream and an MCP tool.

Done when: All transports retain safe codes and retry hints, typed authentication failures preserve the challenge and internal details stay private. Invalid documents fail within the configured bounds before execution.

## G64: Enforce upload size and media constraints

Needed by: latchkey/latchkey

What Loom should provide: Declare max_bytes and permitted media types on upload definitions and verify actual stored bytes before completion.

A reproduction (shapes only): Declare a size cap and one type, then send oversized or mismatched content with plausible metadata.

Done when: Invalid content cannot finalize or trigger the uploaded command. Valid content at the limit succeeds.

## G65: Advertise sign-in discovery on GraphQL refusals

Needed by: latchkey/latchkey

What Loom should provide: Use the configured protected-resource metadata in a WWW-Authenticate challenge on GraphQL 401 responses.

A reproduction (shapes only): Configure an issuer and reject a request through Auth.

Done when: A client can discover the advertised sign-in metadata from the GraphQL challenge as it can through MCP.
