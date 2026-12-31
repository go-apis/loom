// Package sqlite owns SQLite schema and SQL translation for Loom.
package sqlite

// DDL is the base PostgreSQL schema folded for SQLite. Additive migrations
// for existing SQLite files are applied separately. Identity columns are
// INTEGER PRIMARY KEY AUTOINCREMENT, uuid and jsonb columns are text, and
// bytea is blob. loom_events_at_brin, a BRIN index,
// has no SQLite equivalent and is purely a time-range-scan optimization,
// not a correctness requirement — omitted.
const DDL = `
CREATE TABLE IF NOT EXISTS loom_events (
	global_seq     INTEGER PRIMARY KEY AUTOINCREMENT,
	service        text NOT NULL,
	namespace      text NOT NULL,
	aggregate_type text NOT NULL,
	aggregate_id   text NOT NULL,
	version        int NOT NULL,
	type           text NOT NULL,
	schema_version int NOT NULL DEFAULT 1,
	at             timestamp NOT NULL DEFAULT (now()),
	correlation_id text NOT NULL DEFAULT '',
	causation_id   text NOT NULL DEFAULT '',
	actor          text NOT NULL DEFAULT '',
	data           text NOT NULL,
	command        text NOT NULL DEFAULT '',
	CONSTRAINT loom_events_stream UNIQUE (service, namespace, aggregate_type, aggregate_id, version)
);
CREATE INDEX IF NOT EXISTS loom_events_by_service_seq ON loom_events (service, global_seq);

CREATE TABLE IF NOT EXISTS loom_snapshots (
	service        text NOT NULL,
	namespace      text NOT NULL,
	aggregate_type text NOT NULL,
	aggregate_id   text NOT NULL,
	version        int NOT NULL,
	state          text NOT NULL,
	PRIMARY KEY (service, namespace, aggregate_type, aggregate_id)
);

-- the state an aggregate's stream takes over from the record it was
-- (AggregateDef.FormerRecord), at the version the record's row had. Folds
-- start here: the record's own events, at or below it, are not folded
CREATE TABLE IF NOT EXISTS loom_baselines (
	service        text NOT NULL,
	namespace      text NOT NULL,
	aggregate_type text NOT NULL,
	aggregate_id   text NOT NULL,
	version        int NOT NULL,
	state          text NOT NULL,
	record_type    text NOT NULL,
	recorded_at    timestamp NOT NULL,
	PRIMARY KEY (service, namespace, aggregate_type, aggregate_id)
);

-- the fill of an aggregate's @table from the streams it already had
-- (table_fill.go): rows_filled counts the finished batches', completed_at
-- is null until the last one is done
CREATE TABLE IF NOT EXISTS loom_table_fills (
	service      text NOT NULL,
	table_name   text NOT NULL,
	rows_filled  bigint NOT NULL DEFAULT 0,
	started_at   timestamp NOT NULL DEFAULT (now()),
	updated_at   timestamp NOT NULL DEFAULT (now()),
	completed_at timestamp,
	PRIMARY KEY (service, table_name)
);

CREATE TABLE IF NOT EXISTS loom_outbox (
	id           INTEGER PRIMARY KEY AUTOINCREMENT,
	service      text NOT NULL,
	ordering_key text NOT NULL,
	envelope     text NOT NULL,
	created_at   timestamp NOT NULL DEFAULT (now()),
	published_at timestamp
);
CREATE INDEX IF NOT EXISTS loom_outbox_unpublished ON loom_outbox (service, id) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS loom_entities (
	service     text NOT NULL,
	namespace   text NOT NULL,
	entity_type text NOT NULL,
	id          text NOT NULL,
	data        text NOT NULL,
	updated_at  timestamp NOT NULL DEFAULT (now()),
	PRIMARY KEY (service, namespace, entity_type, id)
);

CREATE TABLE IF NOT EXISTS loom_checkpoints (
	service         text NOT NULL,
	runner          text NOT NULL,
	global_seq      bigint NOT NULL,
	updated_at      timestamp NOT NULL DEFAULT (now()),
	failing_seq     bigint NOT NULL DEFAULT 0,
	attempts        int NOT NULL DEFAULT 0,
	last_error      text NOT NULL DEFAULT '',
	stalled_since   timestamp,
	lag_notified_at timestamp,
	PRIMARY KEY (service, runner)
);

CREATE TABLE IF NOT EXISTS loom_dedup (
	service   text NOT NULL,
	process   text NOT NULL,
	event_key text NOT NULL,
	at        timestamp NOT NULL DEFAULT (now()),
	PRIMARY KEY (service, process, event_key)
);

CREATE TABLE IF NOT EXISTS loom_records (
	service     text NOT NULL,
	namespace   text NOT NULL,
	record_type text NOT NULL,
	id          text NOT NULL,
	version     int NOT NULL,
	data        text NOT NULL,
	updated_at  timestamp NOT NULL DEFAULT (now()),
	PRIMARY KEY (service, namespace, record_type, id)
);

CREATE TABLE IF NOT EXISTS loom_timers (
	service         text NOT NULL,
	namespace       text NOT NULL,
	key             text NOT NULL,
	command_type    text NOT NULL,
	command         text NOT NULL,
	meta            text NOT NULL,
	fire_at         timestamp NOT NULL,
	created_at      timestamp NOT NULL DEFAULT (now()),
	command_version int NOT NULL DEFAULT 1,
	PRIMARY KEY (service, key)
);
CREATE INDEX IF NOT EXISTS loom_timers_due ON loom_timers (service, fire_at);
CREATE INDEX IF NOT EXISTS loom_timers_order ON loom_timers (service, fire_at, key);
-- SQLite cannot read each text that Go stores, and no row with one could be written if an index failed on it (timerSQL)
CREATE INDEX IF NOT EXISTS loom_timers_claimed ON loom_timers (service, fire_at) WHERE CASE WHEN json_valid(meta) THEN meta->>'claimed_until' END IS NOT NULL;
-- the rows of each lane (timer_lane.go), claimed ones first: a claim asks whether any goes before its own
CREATE INDEX IF NOT EXISTS loom_timers_lane ON loom_timers (service, (CAST(CASE WHEN json_valid(command) THEN COALESCE(command->>'aggregate_id', command->'event'->>'aggregate_id', '') ELSE '' END AS TEXT)), (CAST(CASE WHEN json_valid(command) THEN COALESCE(command->>'namespace', command->'event'->>'namespace', namespace) ELSE namespace END AS TEXT)), (COALESCE(CASE WHEN json_valid(meta) THEN meta->>'claimed_until' END, 'waits')), fire_at, key);

-- What tells the files of the timer claims from others (timer_files.go): one
-- row, with id 1, written with the first claim. PostgreSQL has no such files.
CREATE TABLE IF NOT EXISTS loom_timer_files (
	id     int NOT NULL,
	secret blob NOT NULL,
	PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS loom_idempotency (
	service text NOT NULL,
	key     text NOT NULL,
	at      timestamp NOT NULL DEFAULT (now()),
	PRIMARY KEY (service, key)
);
CREATE INDEX IF NOT EXISTS loom_idempotency_at ON loom_idempotency (service, at);

CREATE TABLE IF NOT EXISTS loom_event_floors (
	service     text NOT NULL,
	event_type  text NOT NULL,
	release     bigint NOT NULL,
	recorded_at timestamp NOT NULL DEFAULT (now()),
	PRIMARY KEY (service, event_type)
);

CREATE TABLE IF NOT EXISTS loom_settings (
	service    text NOT NULL,
	namespace  text NOT NULL,
	name       text NOT NULL,
	value      text NOT NULL,
	actor      text NOT NULL DEFAULT '',
	reason     text NOT NULL,
	updated_at timestamp NOT NULL DEFAULT (now()),
	PRIMARY KEY (service, namespace, name)
);

CREATE TABLE IF NOT EXISTS loom_setting_changes (
	id        INTEGER PRIMARY KEY AUTOINCREMENT,
	service   text NOT NULL,
	namespace text NOT NULL,
	name      text NOT NULL,
	old       text,
	new       text,
	actor     text NOT NULL DEFAULT '',
	reason    text NOT NULL,
	at        timestamp NOT NULL DEFAULT (now())
);
CREATE INDEX IF NOT EXISTS loom_setting_changes_by_setting ON loom_setting_changes (service, namespace, name, id);

CREATE TABLE IF NOT EXISTS loom_loop_due (
	service         text NOT NULL,
	aggregate_type  text NOT NULL,
	namespace       text NOT NULL,
	aggregate_id    text NOT NULL,
	next_look       timestamp NOT NULL,
	looked_at       timestamp,
	event_at        timestamp,
	waits           text NOT NULL DEFAULT '[]',
	leased_until    timestamp,
	deadlines_fired text NOT NULL DEFAULT '[]',
	parent_type     text,
	parent_id       text,
	child_notes     text NOT NULL DEFAULT '[]',
	restarted_at    timestamp,
	restarted_by    text NOT NULL DEFAULT '',
	failures        int NOT NULL DEFAULT 0,
	last_error      text NOT NULL DEFAULT '',
	parked          INTEGER NOT NULL DEFAULT 0,
	outside_at      timestamp,
	acting          int NOT NULL DEFAULT 0,
	acting_sent     text NOT NULL DEFAULT '',
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id)
);
CREATE INDEX IF NOT EXISTS loom_loop_due_next ON loom_loop_due (service, next_look);
CREATE INDEX IF NOT EXISTS loom_loop_due_namespace_next ON loom_loop_due (service, namespace, next_look);
CREATE INDEX IF NOT EXISTS loom_loop_due_parent ON loom_loop_due (service, parent_type, parent_id) WHERE parent_id IS NOT NULL;

-- loops that said LookDone, and the version their stream had then: their
-- loom_loop_due row is gone, and AdoptLoop must not start them again
CREATE TABLE IF NOT EXISTS loom_loop_ended (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   text NOT NULL,
	version        integer NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id)
);

CREATE TABLE IF NOT EXISTS loom_workflow_inbox (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   text NOT NULL,
	cursor         integer NOT NULL,
	source         text NOT NULL,
	delivery_id    text NOT NULL,
	payload        blob NOT NULL,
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
	aggregate_id   text NOT NULL,
	operation_id   text NOT NULL,
	plan           blob NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, operation_id)
);

CREATE TABLE IF NOT EXISTS loom_operation_runs (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   text NOT NULL,
	operation_id   text NOT NULL,
	revision       bigint NOT NULL,
	joined         boolean NOT NULL,
	state          blob NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, operation_id)
);

CREATE TABLE IF NOT EXISTS loom_operation_repairs (
	service            text NOT NULL,
	aggregate_type     text NOT NULL,
	namespace          text NOT NULL,
	aggregate_id       text NOT NULL,
	input_digest       text NOT NULL,
	replacement_digest text,
	state              blob NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, input_digest)
);
CREATE UNIQUE INDEX IF NOT EXISTS loom_operation_repairs_replacement ON loom_operation_repairs
	(service, aggregate_type, namespace, aggregate_id, replacement_digest);

CREATE TABLE IF NOT EXISTS loom_operation_interventions (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   text NOT NULL,
	operation_id   text NOT NULL,
	revision       bigint NOT NULL,
	record         blob NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, operation_id, revision)
);

CREATE TABLE IF NOT EXISTS loom_operation_history (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   text NOT NULL,
	operation_id   text NOT NULL,
	revision       bigint NOT NULL,
	recorded_at    timestamp,
	delta          blob NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, operation_id, revision)
);

-- the version of a delivery, by process and event (the event_key of
-- loom_dedup), for processes that declare @v and for retries and redrives.
-- Below 0 it was settled at that version, and 0 is not one: the delivery was
-- dismissed. Such a row goes once its process has passed the event and no dead
-- letter or retry names it
CREATE TABLE IF NOT EXISTS loom_delivery_versions (
	service   text NOT NULL,
	process   text NOT NULL,
	event_key text NOT NULL,
	version   int NOT NULL,
	began_at  timestamp NOT NULL,
	PRIMARY KEY (service, process, event_key)
);

-- the attempts at a delivery that have dispatched, or that go on for a while after a
-- call, and have not ended. With loom_effects.ended it says that nobody may move the
-- delivery. Each attempt writes, renews and deletes its own row. One that a process left
-- which died counts until alive_until, and anybody may delete it then. The attempt
-- 'unlisted' is a marker for all those without versions that may have dispatched without a
-- row. It lapses, and each new one deletes a few that have
CREATE TABLE IF NOT EXISTS loom_delivery_attempts (
	service     text NOT NULL,
	process     text NOT NULL,
	event_key   text NOT NULL,
	attempt     text NOT NULL,
	alive_until timestamp NOT NULL,
	PRIMARY KEY (service, process, event_key, attempt)
);

-- one record for each migration of an operation's policy. revision is the
-- run's after it, and policy the one in use from then on
CREATE TABLE IF NOT EXISTS loom_operation_migrations (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   text NOT NULL,
	operation_id   text NOT NULL,
	revision       bigint NOT NULL,
	from_revision  text NOT NULL,
	to_revision    text NOT NULL,
	from_digest    text NOT NULL,
	to_digest      text NOT NULL,
	policy         blob NOT NULL,
	actor          text NOT NULL,
	reason         text NOT NULL,
	release        bigint NOT NULL,
	at             timestamp NOT NULL,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, operation_id, revision)
);

-- append-only: holds, releases, migrations and refused migrations. A row about
-- a delivery names its process and event_key, and the event's instance
CREATE TABLE IF NOT EXISTS loom_workflow_audit (
	id             integer PRIMARY KEY AUTOINCREMENT,
	service        text NOT NULL,
	action         text NOT NULL,
	outcome        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   text NOT NULL,
	process        text NOT NULL DEFAULT '',
	event_key      text NOT NULL DEFAULT '',
	from_version   int NOT NULL,
	to_version     int,
	actor          text NOT NULL DEFAULT '',
	reason         text NOT NULL DEFAULT '',
	error          text NOT NULL DEFAULT '',
	release        bigint NOT NULL,
	generation     bigint NOT NULL,
	open_before    text,
	open_after     text,
	at             timestamp NOT NULL
);
CREATE INDEX IF NOT EXISTS loom_workflow_audit_instance ON loom_workflow_audit (service, aggregate_type, namespace, aggregate_id, id);

CREATE TABLE IF NOT EXISTS loom_approvals (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   text NOT NULL,
	name           text NOT NULL,
	what           text NOT NULL,
	role           text NOT NULL,
	deadline       timestamp NOT NULL,
	at_deadline    text NOT NULL,
	status         text NOT NULL DEFAULT 'open',
	answered_by    text NOT NULL DEFAULT '',
	reason         text NOT NULL DEFAULT '',
	asked_at       timestamp NOT NULL DEFAULT (now()),
	answered_at    timestamp,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, name)
);
CREATE INDEX IF NOT EXISTS loom_approvals_waiting ON loom_approvals (service, namespace, status, deadline);

CREATE TABLE IF NOT EXISTS loom_agents (
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   text NOT NULL,
	name           text NOT NULL,
	kind           text NOT NULL,
	attempt        int NOT NULL DEFAULT 1,
	ask            text NOT NULL DEFAULT '{}',
	job_id         text NOT NULL DEFAULT '',
	status         text NOT NULL DEFAULT 'requested',
	deadline       timestamp NOT NULL,
	asked_at       timestamp NOT NULL DEFAULT (now()),
	ended_at       timestamp,
	outcome        text,
	PRIMARY KEY (service, aggregate_type, namespace, aggregate_id, name)
);

CREATE TABLE IF NOT EXISTS loom_instances (
	service    text NOT NULL,
	instance   text NOT NULL,
	generation bigint NOT NULL,
	revision   text NOT NULL DEFAULT '',
	seen_at    timestamp NOT NULL DEFAULT (now()),
	PRIMARY KEY (service, instance)
);

CREATE TABLE IF NOT EXISTS loom_plans (
	service         text NOT NULL,
	id              text NOT NULL,
	namespace       text NOT NULL,
	command_type    text NOT NULL,
	command         text NOT NULL,
	meta            text NOT NULL,
	target_id       text NOT NULL,
	version         int NOT NULL,
	expires_at      timestamp NOT NULL,
	created_at      timestamp NOT NULL DEFAULT (now()),
	command_version int NOT NULL DEFAULT 1,
	PRIMARY KEY (service, id)
);

CREATE TABLE IF NOT EXISTS loom_batches (
	service    text NOT NULL,
	namespace  text NOT NULL,
	id         text NOT NULL,
	status     text NOT NULL,
	total      int NOT NULL,
	done       int NOT NULL DEFAULT 0,
	failed     int NOT NULL DEFAULT 0,
	created_at timestamp NOT NULL DEFAULT (now()),
	updated_at timestamp NOT NULL DEFAULT (now()),
	PRIMARY KEY (service, id)
);

CREATE INDEX IF NOT EXISTS loom_batches_running ON loom_batches (service) WHERE status='running';

CREATE TABLE IF NOT EXISTS loom_batch_items (
	service         text NOT NULL,
	batch_id        text NOT NULL,
	seq             int NOT NULL,
	command_type    text NOT NULL,
	command         text NOT NULL,
	status          text NOT NULL DEFAULT 'pending',
	error           text NOT NULL DEFAULT '',
	claimed_at      timestamp,
	command_version int NOT NULL DEFAULT 1,
	PRIMARY KEY (service, batch_id, seq)
);
CREATE INDEX IF NOT EXISTS loom_batch_items_pending ON loom_batch_items (service, batch_id, seq) WHERE status IN ('pending','working');

CREATE TABLE IF NOT EXISTS loom_keys (
	service     text NOT NULL,
	namespace   text NOT NULL,
	stream_id   text NOT NULL,
	wrapped_dek blob NOT NULL,
	created_at  timestamp NOT NULL DEFAULT (now()),
	PRIMARY KEY (service, namespace, stream_id)
);

CREATE TABLE IF NOT EXISTS loom_key_aliases (
	service      text NOT NULL,
	namespace    text NOT NULL,
	stream_id    text NOT NULL,
	of_namespace text NOT NULL,
	created_at   timestamp NOT NULL DEFAULT (now()),
	PRIMARY KEY (service, namespace, stream_id)
);

CREATE TABLE IF NOT EXISTS loom_effects (
	service           text NOT NULL,
	scope             text NOT NULL,
	key               text NOT NULL,
	status            text NOT NULL,
	result            text,
	error             text NOT NULL DEFAULT '',
	attempts          int NOT NULL DEFAULT 1,
	started_at        timestamp NOT NULL DEFAULT (now()),
	settled_at        timestamp,
	in_doubt_at       timestamp,
	doubt_notified_at timestamp,
	PRIMARY KEY (service, scope, key)
);
CREATE INDEX IF NOT EXISTS loom_effects_unsettled ON loom_effects (service, status) WHERE status <> 'done';

CREATE TABLE IF NOT EXISTS loom_dead_letters (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	service     text NOT NULL,
	runner      text NOT NULL,
	envelope    text NOT NULL,
	error       text NOT NULL,
	attempts    int NOT NULL,
	parked_at   timestamp NOT NULL DEFAULT (now()),
	redrives    int NOT NULL DEFAULT 0,
	redrive_at  timestamp,
	notified_at timestamp
);
CREATE INDEX IF NOT EXISTS loom_dead_letters_redrive ON loom_dead_letters (service, redrive_at) WHERE redrive_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS loom_dismissed_letters (
	seq              INTEGER PRIMARY KEY AUTOINCREMENT,
	service          text NOT NULL,
	id               bigint NOT NULL,
	runner           text NOT NULL,
	envelope         text NOT NULL,
	error            text NOT NULL,
	attempts         int NOT NULL,
	redrives         int NOT NULL,
	parked_at        timestamp NOT NULL,
	workflow_failure text,
	retry_key        text NOT NULL,
	handled          boolean NOT NULL,
	actor            text NOT NULL,
	reason           text NOT NULL,
	dismissed_at     timestamp NOT NULL DEFAULT (now())
);
CREATE UNIQUE INDEX IF NOT EXISTS loom_dismissed_letters_id ON loom_dismissed_letters (service, id);
CREATE INDEX IF NOT EXISTS loom_dismissed_letters_seq ON loom_dismissed_letters (service, seq);

CREATE TABLE IF NOT EXISTS loom_resource_bindings (
	service      text NOT NULL,
	installation text NOT NULL,
	host_id      text NOT NULL DEFAULT '',
	incarnation  text NOT NULL,
	trusted      boolean NOT NULL DEFAULT false,
	revision     bigint NOT NULL DEFAULT 1,
	bound_at     timestamp NOT NULL DEFAULT (now()),
	trusted_at   timestamp,
	PRIMARY KEY (service)
);

CREATE TABLE IF NOT EXISTS loom_resources (
	installation    text NOT NULL,
	incarnation     text NOT NULL,
	service         text NOT NULL,
	aggregate_type  text NOT NULL,
	namespace       text NOT NULL,
	aggregate_id    text NOT NULL,
	name            text NOT NULL,
	attempt         int NOT NULL,
	seq             bigint NOT NULL,
	driver          text NOT NULL,
	outside         text NOT NULL,
	owner_digest    text NOT NULL,
	spec_digest     text NOT NULL,
	spec            text NOT NULL,
	desired         text NOT NULL,
	status          text NOT NULL,
	handle          text,
	last            text,
	error           text NOT NULL DEFAULT '',
	start_tries     int NOT NULL DEFAULT 0,
	stop_tries      int NOT NULL DEFAULT 0,
	retry_at        timestamp,
	first_start_at  timestamp,
	first_stop_at   timestamp,
	observed_at     timestamp,
	observation_rev bigint NOT NULL DEFAULT 0,
	uncertain_start boolean NOT NULL DEFAULT false,
	claim_id        text,
	claim_epoch     bigint NOT NULL DEFAULT 0,
	claimed_by      text,
	lease_until     timestamp,
	opened_at       timestamp NOT NULL DEFAULT (now()),
	started_at      timestamp,
	ended_at        timestamp,
	notes           text NOT NULL DEFAULT '[]',
	barrier_generation bigint NOT NULL DEFAULT 0,
	PRIMARY KEY (installation, incarnation, service, aggregate_type, namespace, aggregate_id, name, attempt)
);
CREATE UNIQUE INDEX IF NOT EXISTS loom_resources_outside ON loom_resources (installation, service, driver, outside);
CREATE INDEX IF NOT EXISTS loom_resources_work ON loom_resources (service, status, retry_at);
CREATE INDEX IF NOT EXISTS loom_resources_launch ON loom_resources (installation, service, (coalesce(retry_at, opened_at)), seq) WHERE desired='hold' AND status='requested' AND NOT uncertain_start;
CREATE INDEX IF NOT EXISTS loom_resources_observe ON loom_resources (installation, service, (coalesce(retry_at, opened_at)), seq) WHERE desired='hold' AND (uncertain_start OR status IN ('starting', 'running', 'unknown'));
CREATE INDEX IF NOT EXISTS loom_resources_release ON loom_resources (installation, service, (coalesce(retry_at, opened_at)), seq) WHERE desired='release' AND status<>'released';
CREATE INDEX IF NOT EXISTS loom_resources_owner ON loom_resources (installation, service, aggregate_type, namespace, aggregate_id, name, attempt);

CREATE TABLE IF NOT EXISTS loom_resource_instances (
	installation      text NOT NULL,
	service           text NOT NULL,
	aggregate_type    text NOT NULL,
	namespace         text NOT NULL,
	aggregate_id      text NOT NULL,
	last_seq          bigint NOT NULL DEFAULT 0,
	ending_generation bigint NOT NULL DEFAULT 0,
	PRIMARY KEY (installation, service, aggregate_type, namespace, aggregate_id)
);

CREATE TABLE IF NOT EXISTS loom_resource_owners (
	installation       text NOT NULL,
	service            text NOT NULL,
	aggregate_type     text NOT NULL,
	namespace          text NOT NULL,
	aggregate_id       text NOT NULL,
	name               text NOT NULL,
	last_attempt       int NOT NULL DEFAULT 0,
	barred             boolean NOT NULL DEFAULT false,
	barrier_generation bigint NOT NULL DEFAULT 0,
	PRIMARY KEY (installation, service, aggregate_type, namespace, aggregate_id, name)
);

CREATE TABLE IF NOT EXISTS loom_resource_endings (
	installation   text NOT NULL,
	service        text NOT NULL,
	aggregate_type text NOT NULL,
	namespace      text NOT NULL,
	aggregate_id   text NOT NULL,
	generation     bigint NOT NULL,
	started_at     timestamp NOT NULL,
	deadline       timestamp NOT NULL,
	escalated_at   timestamp,
	completed_at   timestamp,
	PRIMARY KEY (installation, service, aggregate_type, namespace, aggregate_id, generation)
);

CREATE TABLE IF NOT EXISTS loom_resource_cleanups (
	installation text NOT NULL,
	service      text NOT NULL,
	driver       text NOT NULL,
	outside      text NOT NULL,
	backend_id   text NOT NULL,
	purpose      text NOT NULL,
	claim_id     text,
	claim_epoch  bigint NOT NULL,
	claimed_by   text NOT NULL,
	lease_until  timestamp,
	outcome      text NOT NULL DEFAULT '',
	updated_at   timestamp NOT NULL,
	PRIMARY KEY (installation, service, driver, outside, backend_id)
);

CREATE TABLE IF NOT EXISTS loom_resource_audit (
	id                 INTEGER PRIMARY KEY AUTOINCREMENT,
	service            text NOT NULL,
	installation       text NOT NULL,
	incarnation        text,
	action             text NOT NULL,
	outcome            text NOT NULL,
	actor              text NOT NULL,
	reason             text NOT NULL,
	evidence           text NOT NULL DEFAULT '',
	aggregate_type     text NOT NULL DEFAULT '',
	namespace          text NOT NULL DEFAULT '',
	aggregate_id       text,
	name               text NOT NULL DEFAULT '',
	attempt            int NOT NULL DEFAULT 0,
	claim_epoch        bigint NOT NULL DEFAULT 0,
	barrier_generation bigint NOT NULL DEFAULT 0,
	at                 timestamp NOT NULL
);
CREATE INDEX IF NOT EXISTS loom_resource_audit_by_service ON loom_resource_audit (service, id);

CREATE TABLE IF NOT EXISTS loom_resource_archive (
	installation    text NOT NULL,
	incarnation     text NOT NULL,
	service         text NOT NULL,
	aggregate_type  text NOT NULL,
	namespace       text NOT NULL,
	aggregate_id    text NOT NULL,
	name            text NOT NULL,
	attempt         int NOT NULL,
	seq             bigint NOT NULL,
	driver          text NOT NULL,
	outside         text NOT NULL,
	owner_digest    text NOT NULL,
	spec_digest     text NOT NULL,
	status          text NOT NULL,
	last            text,
	error           text NOT NULL,
	start_tries     int NOT NULL,
	stop_tries      int NOT NULL,
	claim_epoch     bigint NOT NULL,
	barrier_generation bigint NOT NULL,
	notes           text NOT NULL,
	opened_at       timestamp NOT NULL,
	started_at      timestamp,
	ended_at        timestamp,
	archived_at     timestamp NOT NULL,
	PRIMARY KEY (installation, incarnation, service, aggregate_type, namespace, aggregate_id, name, attempt)
);
CREATE UNIQUE INDEX IF NOT EXISTS loom_resource_archive_outside ON loom_resource_archive (installation, service, driver, outside);
`

const ListIndexDDL = `
CREATE INDEX IF NOT EXISTS loom_entities_newest ON loom_entities(service,namespace,entity_type,updated_at DESC,id DESC);
CREATE INDEX IF NOT EXISTS loom_records_newest ON loom_records(service,namespace,record_type,updated_at DESC,id DESC);
`

// See the PostgreSQL schema: the shape holds only while shape_version = version.
const SnapshotShapeColumnDDL = `ALTER TABLE loom_snapshots ADD COLUMN shape text;`
const SnapshotShapeVersionColumnDDL = `ALTER TABLE loom_snapshots ADD COLUMN shape_version int;`

// See the PostgreSQL schema.
const KeyMintedAfterColumnDDL = `ALTER TABLE loom_keys ADD COLUMN minted_after bigint;`

const LoopWakeColumnDDL = `ALTER TABLE loom_loop_due ADD COLUMN wake_version integer NOT NULL DEFAULT 0;`
const LoopEventColumnDDL = `ALTER TABLE loom_loop_due ADD COLUMN event_version integer;`
const LoopOutsideColumnDDL = `ALTER TABLE loom_loop_due ADD COLUMN outside_version integer;`
const LoopEventObservedColumnDDL = `ALTER TABLE loom_loop_due ADD COLUMN event_observed_at timestamp;`
const LoopOutsideObservedColumnDDL = `ALTER TABLE loom_loop_due ADD COLUMN outside_observed_at timestamp;`

const (
	EffectProviderKeyDDL = `ALTER TABLE loom_effects ADD COLUMN provider_key text;`
	EffectIntentDDL      = `ALTER TABLE loom_effects ADD COLUMN intent text;`
	EffectSubmitUntilDDL = `ALTER TABLE loom_effects ADD COLUMN submit_until timestamp;`
)

const LoopFailureColumnDDL = `ALTER TABLE loom_loop_due ADD COLUMN workflow_failure text;`
const LoopRetryAtColumnDDL = `ALTER TABLE loom_loop_due ADD COLUMN workflow_retry_at timestamp;`
const LoopContentionColumnDDL = `ALTER TABLE loom_loop_due ADD COLUMN handoff_contention text;`
const DeadLetterFailureColumnDDL = `ALTER TABLE loom_dead_letters ADD COLUMN workflow_failure text;`
const DeadLetterClaimColumnDDL = `ALTER TABLE loom_dead_letters ADD COLUMN redrive_claim text;`
const DeadLetterRedrivingColumnDDL = `ALTER TABLE loom_dead_letters ADD COLUMN redriving_until timestamp;`

// DedupEventColumnDDL is for which event with that number the receipt is of. NULL is from an older Loom, which does not say.
const DedupEventColumnDDL = `ALTER TABLE loom_dedup ADD COLUMN event text;`

// DedupDismissedColumnDDL marks the receipt that a dismissal left.
const DedupDismissedColumnDDL = `ALTER TABLE loom_dedup ADD COLUMN dismissed boolean NOT NULL DEFAULT false;`
const DeadLetterRetryKeyColumnDDL = `ALTER TABLE loom_dead_letters ADD COLUMN retry_key text;`
const AgentOfferAttemptsColumnDDL = `ALTER TABLE loom_agents ADD COLUMN offer_attempts integer NOT NULL DEFAULT 0;`
const AgentOfferUncertainColumnDDL = `ALTER TABLE loom_agents ADD COLUMN offer_uncertain INTEGER NOT NULL DEFAULT 0;`
const AgentOfferFailureColumnDDL = `ALTER TABLE loom_agents ADD COLUMN offer_failure text;`
const AgentOfferRetryAtColumnDDL = `ALTER TABLE loom_agents ADD COLUMN offer_retry_at timestamp;`
const AgentTimingColumnDDL = `ALTER TABLE loom_agents ADD COLUMN timing text;`
const LoopWorkerColumnDDL = `ALTER TABLE loom_loop_due ADD COLUMN lease_worker text;`
const LoopWorkerUntilColumnDDL = `ALTER TABLE loom_loop_due ADD COLUMN lease_worker_until timestamp;`
const ResourceErrorDetailColumnDDL = `ALTER TABLE loom_resources ADD COLUMN error_detail text NOT NULL DEFAULT '';`
const ResourceArchiveErrorDetailColumnDDL = `ALTER TABLE loom_resource_archive ADD COLUMN error_detail text NOT NULL DEFAULT '';`

// ResourceTrustedDriversColumnDDL adds which drivers' inventories were
// accounted for.
const ResourceTrustedDriversColumnDDL = `ALTER TABLE loom_resource_bindings ADD COLUMN trusted_drivers text NOT NULL DEFAULT '';`

// Which client claimed a row, and with which claim (claims.go).
const (
	TimerClaimedByDDL          = `ALTER TABLE loom_timers ADD COLUMN claimed_by text;`
	TimerClaimedUntilDDL       = `ALTER TABLE loom_timers ADD COLUMN claimed_until timestamp;`
	TimerClaimedDueDDL         = `ALTER TABLE loom_timers ADD COLUMN claimed_due timestamp;`
	BatchClaimedByDDL          = `ALTER TABLE loom_batch_items ADD COLUMN claimed_by text;`
	BatchClaimedByAtDDL        = `ALTER TABLE loom_batch_items ADD COLUMN claimed_by_at timestamp;`
	EffectSubmitWorkerDDL      = `ALTER TABLE loom_effects ADD COLUMN submit_worker text;`
	EffectSubmitWorkerUntilDDL = `ALTER TABLE loom_effects ADD COLUMN submit_worker_until timestamp;`
)

// Who may answer an approval, and over what (approval_answer.go).
const (
	ApprovalCommandDDL    = `ALTER TABLE loom_approvals ADD COLUMN command text NOT NULL DEFAULT '';`
	ApprovalTransportsDDL = `ALTER TABLE loom_approvals ADD COLUMN transports text NOT NULL DEFAULT '';`
	ApprovalNoGatewayDDL  = `ALTER TABLE loom_approvals ADD COLUMN no_gateway boolean NOT NULL DEFAULT false;`
)

// ApprovalEvidenceDDL is what an answer rests on (ApprovalAnswer.Evidence).
const ApprovalEvidenceDDL = `ALTER TABLE loom_approvals ADD COLUMN evidence text NOT NULL DEFAULT '';`

// When and by whom a setting's value was imported (setting_seed.go).
const (
	SettingImportedAtDDL = `ALTER TABLE loom_setting_changes ADD COLUMN imported_at timestamp;`
	SettingImportedByDDL = `ALTER TABLE loom_setting_changes ADD COLUMN imported_by text NOT NULL DEFAULT '';`
)

// The trace context of the work a hook is told about (hooks.go).
const (
	CheckpointStepTraceDDL = `ALTER TABLE loom_checkpoints ADD COLUMN step_trace text;`
	CheckpointStepSeqDDL   = `ALTER TABLE loom_checkpoints ADD COLUMN step_seq bigint NOT NULL DEFAULT 0;`
	EffectTraceDDL         = `ALTER TABLE loom_effects ADD COLUMN trace text;`
	DeadLetterTraceDDL     = `ALTER TABLE loom_dead_letters ADD COLUMN trace text;`
)

// See the PostgreSQL schema: NULL means version 1, or what the plan says.
// The index needs its column, so it is made after the columns are added.
const (
	LoopVersionColumnDDL    = `ALTER TABLE loom_loop_due ADD COLUMN definition_version int;`
	LoopHoldColumnDDL       = `ALTER TABLE loom_loop_due ADD COLUMN version_hold text;`
	LoopHeldIndexDDL        = `CREATE INDEX IF NOT EXISTS loom_loop_due_held ON loom_loop_due (service, aggregate_type) WHERE version_hold IS NOT NULL;`
	PlanVersionColumnDDL    = `ALTER TABLE loom_operation_plans ADD COLUMN definition_version int;`
	PlanAdvancedByColumnDDL = `ALTER TABLE loom_operation_plans ADD COLUMN advanced_by int;`
	RunAdvancedByColumnDDL  = `ALTER TABLE loom_operation_runs ADD COLUMN advanced_by int;`
	RunPolicyColumnDDL      = `ALTER TABLE loom_operation_runs ADD COLUMN policy_revision text;`
	EffectVersionColumnDDL  = `ALTER TABLE loom_effects ADD COLUMN definition_version int;`
	EffectEndedColumnDDL    = `ALTER TABLE loom_effects ADD COLUMN ended int;`
)
