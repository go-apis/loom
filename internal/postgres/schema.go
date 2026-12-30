// Package postgres owns the core PostgreSQL schema.
package postgres

// DDL is the storage schema v2. Fixed shape, hand-written SQL, no ORM. The global
// sequence is the backbone: projections and local processes are checkpointed
// catch-up readers over it, which is what makes them rebuildable.
const DDL = `
CREATE TABLE IF NOT EXISTS loom_events (
	global_seq     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	service        text NOT NULL,
	namespace      text NOT NULL,
	aggregate_type text NOT NULL,
	aggregate_id   uuid NOT NULL,
	version        int NOT NULL,
	type           text NOT NULL,
	schema_version int NOT NULL DEFAULT 1,
	at             timestamptz NOT NULL DEFAULT now(),
	correlation_id text NOT NULL DEFAULT '',
	causation_id   text NOT NULL DEFAULT '',
	actor          text NOT NULL DEFAULT '',
	data           jsonb NOT NULL,
	CONSTRAINT loom_events_stream UNIQUE (service, namespace, aggregate_type, aggregate_id, version)
);
CREATE INDEX IF NOT EXISTS loom_events_by_service_seq ON loom_events (service, global_seq);
-- the log is append-only and time-ordered: BRIN makes time-range scans
-- cheap at negligible write/storage cost
CREATE INDEX IF NOT EXISTS loom_events_at_brin ON loom_events USING brin (at);
-- no index on correlation_id: only the log browser's correlation filter
-- reads it, which walks loom_events_by_service_seq instead; every event
-- carries one, so the index grew with the log (172 MB on runsheet, 260 MB
-- on Latchkey) and was never scanned. Migrate drops it (retiredIndexes)
-- the command whose handling wrote the event: what a fork's comparison
-- (CompareFork) reads as the commands a run issued
ALTER TABLE loom_events ADD COLUMN IF NOT EXISTS command text NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS loom_snapshots (
	service        text NOT NULL,
	namespace      text NOT NULL,
	aggregate_type text NOT NULL,
	aggregate_id   uuid NOT NULL,
	version        int NOT NULL,
	state          jsonb NOT NULL,
	PRIMARY KEY (service, namespace, aggregate_type, aggregate_id)
);

-- the state an aggregate's stream takes over from the record it was
-- (AggregateDef.FormerRecord), at the version the record's row had. Folds
-- start here: the record's own events, at or below it, are not folded
CREATE TABLE IF NOT EXISTS loom_baselines (
	service        text NOT NULL,
	namespace      text NOT NULL,
	aggregate_type text NOT NULL,
	aggregate_id   uuid NOT NULL,
	version        int NOT NULL,
	state          jsonb NOT NULL,
	record_type    text NOT NULL,
	recorded_at    timestamptz NOT NULL,
	PRIMARY KEY (service, namespace, aggregate_type, aggregate_id)
);

-- the fill of an aggregate's @table from the streams it already had
-- (table_fill.go): rows_filled counts the finished batches', completed_at
-- is null until the last one is done
CREATE TABLE IF NOT EXISTS loom_table_fills (
	service      text NOT NULL,
	table_name   text NOT NULL,
	rows_filled  bigint NOT NULL DEFAULT 0,
	started_at   timestamptz NOT NULL DEFAULT now(),
	updated_at   timestamptz NOT NULL DEFAULT now(),
	completed_at timestamptz,
	PRIMARY KEY (service, table_name)
);

CREATE TABLE IF NOT EXISTS loom_outbox (
	id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	service      text NOT NULL,
	ordering_key text NOT NULL,
	envelope     jsonb NOT NULL,
	created_at   timestamptz NOT NULL DEFAULT now(),
	published_at timestamptz
);
CREATE INDEX IF NOT EXISTS loom_outbox_unpublished ON loom_outbox (service, id) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS loom_entities (
	service     text NOT NULL,
	namespace   text NOT NULL,
	entity_type text NOT NULL,
	id          uuid NOT NULL,
	data        jsonb NOT NULL,
	updated_at  timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, namespace, entity_type, id)
);

-- no GIN index on data: no query filters by containment (query.go reads
-- data->>'f' = …), and keeping one made bulk upserts about 20% slower;
-- Migrate drops the one older releases made (retiredIndexes)

CREATE TABLE IF NOT EXISTS loom_checkpoints (
	service    text NOT NULL,
	runner     text NOT NULL,
	global_seq bigint NOT NULL,
	updated_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, runner)
);
-- a projection halted on an event it cannot fold: the event's seq, how
-- many steps have failed on it, the last error, and when it first did
ALTER TABLE loom_checkpoints ADD COLUMN IF NOT EXISTS failing_seq bigint NOT NULL DEFAULT 0;
ALTER TABLE loom_checkpoints ADD COLUMN IF NOT EXISTS attempts int NOT NULL DEFAULT 0;
ALTER TABLE loom_checkpoints ADD COLUMN IF NOT EXISTS last_error text NOT NULL DEFAULT '';
ALTER TABLE loom_checkpoints ADD COLUMN IF NOT EXISTS stalled_since timestamptz;
-- OnRunnerLag has been told the runner is behind (hooks.go)
ALTER TABLE loom_checkpoints ADD COLUMN IF NOT EXISTS lag_notified_at timestamptz;
-- the trace context of the last projection step known to stand at the event step_seq (hooks.go)
ALTER TABLE loom_checkpoints ADD COLUMN IF NOT EXISTS step_trace text;
ALTER TABLE loom_checkpoints ADD COLUMN IF NOT EXISTS step_seq bigint NOT NULL DEFAULT 0;
-- what a concurrent process has finished past global_seq (process_flight.go)
ALTER TABLE loom_checkpoints ADD COLUMN IF NOT EXISTS ahead text NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS loom_dedup (
	service   text NOT NULL,
	process   text NOT NULL,
	event_key text NOT NULL,
	at        timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, process, event_key)
);

CREATE TABLE IF NOT EXISTS loom_records (
	service     text NOT NULL,
	namespace   text NOT NULL,
	record_type text NOT NULL,
	id          uuid NOT NULL,
	version     int NOT NULL,
	data        jsonb NOT NULL,
	updated_at  timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, namespace, record_type, id)
);

CREATE TABLE IF NOT EXISTS loom_timers (
	service      text NOT NULL,
	namespace    text NOT NULL,
	key          text NOT NULL,
	command_type text NOT NULL,
	command      jsonb NOT NULL,
	meta         jsonb NOT NULL,
	fire_at      timestamptz NOT NULL,
	created_at   timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, key)
);
CREATE INDEX IF NOT EXISTS loom_timers_due ON loom_timers (service, fire_at);

CREATE TABLE IF NOT EXISTS loom_idempotency (
	service text NOT NULL,
	key     text NOT NULL,
	at      timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, key)
);
CREATE INDEX IF NOT EXISTS loom_idempotency_at ON loom_idempotency (service, at);

CREATE TABLE IF NOT EXISTS loom_event_floors (
	service     text NOT NULL,
	event_type  text NOT NULL,
	release     bigint NOT NULL,
	recorded_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, event_type)
);

CREATE TABLE IF NOT EXISTS loom_settings (
	service    text NOT NULL,
	namespace  text NOT NULL,
	name       text NOT NULL,
	value      jsonb NOT NULL,
	actor      text NOT NULL DEFAULT '',
	reason     text NOT NULL,
	updated_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, namespace, name)
);

CREATE TABLE IF NOT EXISTS loom_setting_changes (
	id        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	service   text NOT NULL,
	namespace text NOT NULL,
	name      text NOT NULL,
	old       jsonb,
	new       jsonb,
	actor     text NOT NULL DEFAULT '',
	reason    text NOT NULL,
	at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS loom_setting_changes_by_setting ON loom_setting_changes (service, namespace, name, id);
-- a value a seed imported: at is when it took effect, these when and by whom it was imported (setting_seed.go)
ALTER TABLE loom_setting_changes ADD COLUMN IF NOT EXISTS imported_at timestamptz;
ALTER TABLE loom_setting_changes ADD COLUMN IF NOT EXISTS imported_by text NOT NULL DEFAULT '';
CREATE TABLE IF NOT EXISTS loom_loop_due (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   uuid NOT NULL,
	next_look      timestamptz NOT NULL,
	looked_at      timestamptz,
	event_at       timestamptz,
	waits          jsonb NOT NULL DEFAULT '[]',
	leased_until   timestamptz,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id)
);
CREATE INDEX IF NOT EXISTS loom_loop_due_next ON loom_loop_due (service, next_look);
CREATE INDEX IF NOT EXISTS loom_loop_due_namespace_next ON loom_loop_due (service, namespace, next_look);
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS deadlines_fired jsonb NOT NULL DEFAULT '[]';
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS parent_type text;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS parent_id uuid;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS child_notes jsonb NOT NULL DEFAULT '[]';
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS restarted_at timestamptz;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS restarted_by text NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS loom_loop_due_parent ON loom_loop_due (service, parent_type, parent_id) WHERE parent_id IS NOT NULL;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS failures int NOT NULL DEFAULT 0;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS last_error text NOT NULL DEFAULT '';
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS parked boolean NOT NULL DEFAULT false;
-- a look that keeps acting without progress is held back (loop.go):
-- outside_at is the newest event no look of the instance's own caused,
-- acting the looks in a row that sent the same commands (acting_sent
-- stands for them) and changed nothing
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS outside_at timestamptz;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS acting int NOT NULL DEFAULT 0;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS acting_sent text NOT NULL DEFAULT '';
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS wake_version bigint NOT NULL DEFAULT 0;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS event_version bigint;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS outside_version bigint;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS event_observed_at timestamptz;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS outside_observed_at timestamptz;

ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS workflow_failure jsonb;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS workflow_retry_at timestamptz;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS handoff_contention jsonb;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS lease_worker text;
ALTER TABLE loom_loop_due ADD COLUMN IF NOT EXISTS lease_worker_until timestamptz;

-- loops that said LookDone, and the version their stream had then: their
-- loom_loop_due row is gone, and AdoptLoop must not start them again
CREATE TABLE IF NOT EXISTS loom_loop_ended (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   uuid NOT NULL,
	version        int NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id)
);

CREATE TABLE IF NOT EXISTS loom_workflow_inbox (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   uuid NOT NULL,
	cursor         bigint NOT NULL,
	source         text NOT NULL,
	delivery_id    text NOT NULL,
	payload        bytea NOT NULL,
	handled        boolean NOT NULL DEFAULT false,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, cursor)
);
CREATE UNIQUE INDEX IF NOT EXISTS loom_workflow_inbox_delivery ON loom_workflow_inbox
	(service, namespace, source, delivery_id);
CREATE INDEX IF NOT EXISTS loom_workflow_inbox_pending ON loom_workflow_inbox
	(service, aggregate_type, namespace, aggregate_id, cursor) WHERE NOT handled;

CREATE TABLE IF NOT EXISTS loom_operation_plans (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   uuid NOT NULL,
	operation_id   text NOT NULL,
	plan           bytea NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, operation_id)
);

CREATE TABLE IF NOT EXISTS loom_operation_runs (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   uuid NOT NULL,
	operation_id   text NOT NULL,
	revision       bigint NOT NULL,
	joined         boolean NOT NULL,
	state          bytea NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, operation_id)
);

CREATE TABLE IF NOT EXISTS loom_operation_repairs (
	service            text NOT NULL,
	aggregate_type     text NOT NULL,
	namespace          text NOT NULL,
	aggregate_id       uuid NOT NULL,
	input_digest       text NOT NULL,
	replacement_digest text,
	state              bytea NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, input_digest)
);
CREATE UNIQUE INDEX IF NOT EXISTS loom_operation_repairs_replacement ON loom_operation_repairs
	(service, aggregate_type, namespace, aggregate_id, replacement_digest);

CREATE TABLE IF NOT EXISTS loom_operation_interventions (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   uuid NOT NULL,
	operation_id   text NOT NULL,
	revision       bigint NOT NULL,
	record         bytea NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, operation_id, revision)
);

CREATE TABLE IF NOT EXISTS loom_operation_history (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   uuid NOT NULL,
	operation_id   text NOT NULL,
	revision       bigint NOT NULL,
	recorded_at    timestamptz,
	delta          bytea NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, operation_id, revision)
);

CREATE TABLE IF NOT EXISTS loom_approvals (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   uuid NOT NULL,
	name           text NOT NULL,
	what           text NOT NULL,
	role           text NOT NULL,
	deadline       timestamptz NOT NULL,
	at_deadline    text NOT NULL,
	status         text NOT NULL DEFAULT 'open',
	answered_by    text NOT NULL DEFAULT '',
	reason         text NOT NULL DEFAULT '',
	asked_at       timestamptz NOT NULL DEFAULT now(),
	answered_at    timestamptz,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, name)
);
-- who may answer, and over what (approval_answer.go)
ALTER TABLE loom_approvals ADD COLUMN IF NOT EXISTS command text NOT NULL DEFAULT '';
ALTER TABLE loom_approvals ADD COLUMN IF NOT EXISTS transports text NOT NULL DEFAULT '';
ALTER TABLE loom_approvals ADD COLUMN IF NOT EXISTS no_gateway boolean NOT NULL DEFAULT false;
-- what the answer rests on (ApprovalAnswer.Evidence)
ALTER TABLE loom_approvals ADD COLUMN IF NOT EXISTS evidence text NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS loom_approvals_waiting ON loom_approvals (service, namespace, status, deadline);

CREATE TABLE IF NOT EXISTS loom_agents (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   uuid NOT NULL,
	name           text NOT NULL,
	kind           text NOT NULL,
	attempt        int NOT NULL DEFAULT 1,
	ask            jsonb NOT NULL DEFAULT '{}',
	job_id         text NOT NULL DEFAULT '',
	status         text NOT NULL DEFAULT 'requested',
	deadline       timestamptz NOT NULL,
	asked_at       timestamptz NOT NULL DEFAULT now(),
	ended_at       timestamptz,
	outcome        jsonb,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, name)
);

ALTER TABLE loom_agents ADD COLUMN IF NOT EXISTS offer_attempts int NOT NULL DEFAULT 0;
ALTER TABLE loom_agents ADD COLUMN IF NOT EXISTS offer_uncertain boolean NOT NULL DEFAULT false;
ALTER TABLE loom_agents ADD COLUMN IF NOT EXISTS offer_failure jsonb;
ALTER TABLE loom_agents ADD COLUMN IF NOT EXISTS offer_retry_at timestamptz;
ALTER TABLE loom_agents ADD COLUMN IF NOT EXISTS timing jsonb;

CREATE TABLE IF NOT EXISTS loom_instances (
	service    text NOT NULL,
	instance   uuid NOT NULL,
	generation bigint NOT NULL,
	revision   text NOT NULL DEFAULT '',
	seen_at    timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, instance)
);

CREATE TABLE IF NOT EXISTS loom_plans (
	service      text NOT NULL,
	id           uuid NOT NULL,
	namespace    text NOT NULL,
	command_type text NOT NULL,
	command      jsonb NOT NULL,
	meta         jsonb NOT NULL,
	target_id    uuid NOT NULL,
	version      int NOT NULL,
	expires_at   timestamptz NOT NULL,
	created_at   timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, id)
);

CREATE TABLE IF NOT EXISTS loom_batches (
	service    text NOT NULL,
	namespace  text NOT NULL,
	id         uuid NOT NULL,
	status     text NOT NULL,
	total      int NOT NULL,
	done       int NOT NULL DEFAULT 0,
	failed     int NOT NULL DEFAULT 0,
	created_at timestamptz NOT NULL DEFAULT now(),
	updated_at timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, id)
);

CREATE TABLE IF NOT EXISTS loom_batch_items (
	service      text NOT NULL,
	batch_id     uuid NOT NULL,
	seq          int NOT NULL,
	command_type text NOT NULL,
	command      jsonb NOT NULL,
	status       text NOT NULL DEFAULT 'pending',
	error        text NOT NULL DEFAULT '',
	claimed_at   timestamptz,
	PRIMARY KEY (service, batch_id, seq)
);
CREATE INDEX IF NOT EXISTS loom_batch_items_pending ON loom_batch_items (service, batch_id, seq) WHERE status IN ('pending','working');

-- a command stored to run later rests with its schema version (@v);
-- rows from before the column read as 1, the only version there was
ALTER TABLE loom_timers ADD COLUMN IF NOT EXISTS command_version int NOT NULL DEFAULT 1;
ALTER TABLE loom_batch_items ADD COLUMN IF NOT EXISTS command_version int NOT NULL DEFAULT 1;
ALTER TABLE loom_plans ADD COLUMN IF NOT EXISTS command_version int NOT NULL DEFAULT 1;

-- which client claimed the row (claims.go). An older build claims without
-- saying so: the owner counts only while the claim it was written with stands,
-- claimed_until = fire_at and claimed_by_at = claimed_at
ALTER TABLE loom_timers ADD COLUMN IF NOT EXISTS claimed_by text;
ALTER TABLE loom_timers ADD COLUMN IF NOT EXISTS claimed_until timestamptz;
ALTER TABLE loom_timers ADD COLUMN IF NOT EXISTS claimed_due timestamptz;
ALTER TABLE loom_batch_items ADD COLUMN IF NOT EXISTS claimed_by text;
ALTER TABLE loom_batch_items ADD COLUMN IF NOT EXISTS claimed_by_at timestamptz;

CREATE TABLE IF NOT EXISTS loom_keys (
	service     text NOT NULL,
	namespace   text NOT NULL,
	stream_id   uuid NOT NULL,
	wrapped_dek bytea NOT NULL,
	created_at  timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, namespace, stream_id)
);

-- a fork's stream seals under its source's data key (pii.go keyHome):
-- of_namespace is where that key lives
CREATE TABLE IF NOT EXISTS loom_key_aliases (
	service      text NOT NULL,
	namespace    text NOT NULL,
	stream_id    uuid NOT NULL,
	of_namespace text NOT NULL,
	created_at   timestamptz NOT NULL DEFAULT now(),
	PRIMARY KEY (service, namespace, stream_id)
);

CREATE TABLE IF NOT EXISTS loom_effects (
	service    text NOT NULL,
	scope      text NOT NULL,
	key        text NOT NULL,
	status     text NOT NULL,
	result     jsonb,
	error      text NOT NULL DEFAULT '',
	attempts   int NOT NULL DEFAULT 1,
	started_at timestamptz NOT NULL DEFAULT now(),
	settled_at timestamptz,
	PRIMARY KEY (service, scope, key)
);
CREATE INDEX IF NOT EXISTS loom_effects_unsettled ON loom_effects (service, status) WHERE status <> 'done';
-- a reaction found the effect in doubt; OnEffectInDoubt was told (hooks.go)
ALTER TABLE loom_effects ADD COLUMN IF NOT EXISTS in_doubt_at timestamptz;
ALTER TABLE loom_effects ADD COLUMN IF NOT EXISTS doubt_notified_at timestamptz;
ALTER TABLE loom_effects ADD COLUMN IF NOT EXISTS provider_key text;
ALTER TABLE loom_effects ADD COLUMN IF NOT EXISTS intent text;
ALTER TABLE loom_effects ADD COLUMN IF NOT EXISTS submit_until timestamptz;
-- the client that submits; it counts only while submit_worker_until = submit_until
ALTER TABLE loom_effects ADD COLUMN IF NOT EXISTS submit_worker text;
ALTER TABLE loom_effects ADD COLUMN IF NOT EXISTS submit_worker_until timestamptz;
-- the trace context of the call that claimed the slot
ALTER TABLE loom_effects ADD COLUMN IF NOT EXISTS trace text;

CREATE TABLE IF NOT EXISTS loom_dead_letters (
	id        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	service   text NOT NULL,
	runner    text NOT NULL,
	envelope  jsonb NOT NULL,
	error     text NOT NULL,
	attempts  int NOT NULL,
	parked_at timestamptz NOT NULL DEFAULT now()
);
-- the redrive ladder: redrives made, when the next is due (NULL: none
-- left), and when OnDeadLetter was told (hooks.go)
ALTER TABLE loom_dead_letters ADD COLUMN IF NOT EXISTS redrives int NOT NULL DEFAULT 0;
ALTER TABLE loom_dead_letters ADD COLUMN IF NOT EXISTS redrive_at timestamptz;
ALTER TABLE loom_dead_letters ADD COLUMN IF NOT EXISTS notified_at timestamptz;
ALTER TABLE loom_dead_letters ADD COLUMN IF NOT EXISTS workflow_failure jsonb;
-- the trace context of the work that parked it
ALTER TABLE loom_dead_letters ADD COLUMN IF NOT EXISTS trace text;
CREATE INDEX IF NOT EXISTS loom_dead_letters_redrive ON loom_dead_letters (service, redrive_at) WHERE redrive_at IS NOT NULL;

-- A loop's held resources (specs/loom-held-resources.md, section 6.1).
-- One binding row per service names the installation that owns the
-- inventory, and whether an operator has verified it
CREATE TABLE IF NOT EXISTS loom_resource_bindings (
	service      text NOT NULL,
	installation uuid NOT NULL,
	host_id      text NOT NULL DEFAULT '',
	incarnation  uuid NOT NULL,
	trusted      boolean NOT NULL DEFAULT false,
	revision     bigint NOT NULL DEFAULT 1,
	bound_at     timestamptz NOT NULL DEFAULT now(),
	trusted_at   timestamptz,
	PRIMARY KEY (service)
);
-- the drivers accounted for, and under which incarnation (resource_trust.go)
ALTER TABLE loom_resource_bindings ADD COLUMN IF NOT EXISTS trusted_drivers text NOT NULL DEFAULT '';

CREATE TABLE IF NOT EXISTS loom_resources (
	installation    uuid NOT NULL,
	incarnation     uuid NOT NULL,
	service         text NOT NULL,
	aggregate_type  text NOT NULL,
	namespace       text NOT NULL,
	aggregate_id    uuid NOT NULL,
	name            text NOT NULL,
	attempt         int NOT NULL,
	seq             bigint NOT NULL,
	driver          text NOT NULL,
	outside         text NOT NULL,
	owner_digest    text NOT NULL,
	spec_digest     text NOT NULL,
	spec            jsonb NOT NULL,
	desired         text NOT NULL,
	status          text NOT NULL,
	handle          jsonb,
	last            jsonb,
	error           text NOT NULL DEFAULT '',
	start_tries     int NOT NULL DEFAULT 0,
	stop_tries      int NOT NULL DEFAULT 0,
	retry_at        timestamptz,
	first_start_at  timestamptz,
	first_stop_at   timestamptz,
	observed_at     timestamptz,
	observation_rev bigint NOT NULL DEFAULT 0,
	uncertain_start boolean NOT NULL DEFAULT false,
	claim_id        uuid,
	claim_epoch     bigint NOT NULL DEFAULT 0,
	claimed_by      text,
	lease_until     timestamptz,
	opened_at       timestamptz NOT NULL DEFAULT now(),
	started_at      timestamptz,
	ended_at        timestamptz,
	notes           jsonb NOT NULL DEFAULT '[]',
	barrier_generation bigint NOT NULL DEFAULT 0,
	PRIMARY KEY (installation, incarnation, service, aggregate_type, namespace, aggregate_id, name, attempt)
);
ALTER TABLE loom_resources ADD COLUMN IF NOT EXISTS error_detail text NOT NULL DEFAULT '';
CREATE UNIQUE INDEX IF NOT EXISTS loom_resources_outside ON loom_resources (installation, service, driver, outside);
CREATE INDEX IF NOT EXISTS loom_resources_work ON loom_resources (service, status, retry_at);
CREATE INDEX IF NOT EXISTS loom_resources_launch ON loom_resources (installation, service, (coalesce(retry_at, opened_at)), seq) WHERE desired='hold' AND status='requested' AND NOT uncertain_start;
CREATE INDEX IF NOT EXISTS loom_resources_observe ON loom_resources (installation, service, (coalesce(retry_at, opened_at)), seq) WHERE desired='hold' AND (uncertain_start OR status IN ('starting', 'running', 'unknown'));
CREATE INDEX IF NOT EXISTS loom_resources_release ON loom_resources (installation, service, (coalesce(retry_at, opened_at)), seq) WHERE desired='release' AND status<>'released';
CREATE INDEX IF NOT EXISTS loom_resources_owner ON loom_resources (installation, service, aggregate_type, namespace, aggregate_id, name, attempt);

-- counters of one loop instance: they outlive its attempts and its loop row
CREATE TABLE IF NOT EXISTS loom_resource_instances (
	installation      uuid NOT NULL,
	service           text NOT NULL,
	aggregate_type    text NOT NULL,
	namespace         text NOT NULL,
	aggregate_id      uuid NOT NULL,
	last_seq          bigint NOT NULL DEFAULT 0,
	ending_generation bigint NOT NULL DEFAULT 0,
	PRIMARY KEY (installation, service, aggregate_type, namespace, aggregate_id)
);

-- the attempt high-water mark and hold barrier of one named resource
CREATE TABLE IF NOT EXISTS loom_resource_owners (
	installation       uuid NOT NULL,
	service            text NOT NULL,
	aggregate_type     text NOT NULL,
	namespace          text NOT NULL,
	aggregate_id       uuid NOT NULL,
	name               text NOT NULL,
	last_attempt       int NOT NULL DEFAULT 0,
	barred             boolean NOT NULL DEFAULT false,
	barrier_generation bigint NOT NULL DEFAULT 0,
	PRIMARY KEY (installation, service, aggregate_type, namespace, aggregate_id, name)
);

-- one escalation window for each time a loop entered its ending
CREATE TABLE IF NOT EXISTS loom_resource_endings (
	installation   uuid NOT NULL,
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   uuid NOT NULL,
	generation     bigint NOT NULL,
	started_at     timestamptz NOT NULL,
	deadline       timestamptz NOT NULL,
	escalated_at   timestamptz,
	completed_at   timestamptz,
	PRIMARY KEY (installation, service, aggregate_type, namespace, aggregate_id, generation)
);

-- exclusive use of one backend instance, which may have no attempt row
CREATE TABLE IF NOT EXISTS loom_resource_cleanups (
	installation uuid NOT NULL,
	service      text NOT NULL,
	driver       text NOT NULL,
	outside      text NOT NULL,
	backend_id   text NOT NULL,
	purpose      text NOT NULL,
	claim_id     uuid,
	claim_epoch  bigint NOT NULL,
	claimed_by   text NOT NULL,
	lease_until  timestamptz,
	outcome      text NOT NULL DEFAULT '',
	updated_at   timestamptz NOT NULL,
	PRIMARY KEY (installation, service, driver, outside, backend_id)
);

-- append-only: administrative decisions, refused ones included
CREATE TABLE IF NOT EXISTS loom_resource_audit (
	id                 bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
	service            text NOT NULL,
	installation       uuid NOT NULL,
	incarnation        uuid,
	action             text NOT NULL,
	outcome            text NOT NULL,
	actor              text NOT NULL,
	reason             text NOT NULL,
	evidence           text NOT NULL DEFAULT '',
	aggregate_type     text NOT NULL DEFAULT '',
	namespace          text NOT NULL DEFAULT '',
	aggregate_id       uuid,
	name               text NOT NULL DEFAULT '',
	attempt            int NOT NULL DEFAULT 0,
	claim_epoch        bigint NOT NULL DEFAULT 0,
	barrier_generation bigint NOT NULL DEFAULT 0,
	at                 timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS loom_resource_audit_by_service ON loom_resource_audit (service, id);

-- released attempts past the retention window, without spec and handle
CREATE TABLE IF NOT EXISTS loom_resource_archive (
	installation    uuid NOT NULL,
	incarnation     uuid NOT NULL,
	service         text NOT NULL,
	aggregate_type  text NOT NULL,
	namespace       text NOT NULL,
	aggregate_id    uuid NOT NULL,
	name            text NOT NULL,
	attempt         int NOT NULL,
	seq             bigint NOT NULL,
	driver          text NOT NULL,
	outside         text NOT NULL,
	owner_digest    text NOT NULL,
	spec_digest     text NOT NULL,
	status          text NOT NULL,
	last            jsonb,
	error           text NOT NULL,
	start_tries     int NOT NULL,
	stop_tries      int NOT NULL,
	claim_epoch     bigint NOT NULL,
	barrier_generation bigint NOT NULL,
	notes           jsonb NOT NULL,
	opened_at       timestamptz NOT NULL,
	started_at      timestamptz,
	ended_at        timestamptz,
	archived_at     timestamptz NOT NULL,
	PRIMARY KEY (installation, incarnation, service, aggregate_type, namespace, aggregate_id, name, attempt)
);
ALTER TABLE loom_resource_archive ADD COLUMN IF NOT EXISTS error_detail text NOT NULL DEFAULT '';
CREATE UNIQUE INDEX IF NOT EXISTS loom_resource_archive_outside ON loom_resource_archive (installation, service, driver, outside);
`
