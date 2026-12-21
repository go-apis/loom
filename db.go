package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
)

// Storage schema v2. Fixed shape, hand-written SQL, no ORM. The global
// sequence is the backbone: projections and local processes are checkpointed
// catch-up readers over it, which is what makes them rebuildable.
const ddl = `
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
CREATE INDEX IF NOT EXISTS loom_dead_letters_redrive ON loom_dead_letters (service, redrive_at) WHERE redrive_at IS NOT NULL;
`

// Migrate applies the storage schema, including any @table entity tables
// with their additive column diff and their declared indexes. Idempotent; meant for a deploy-time
// migration endpoint or command, never for application boot.
//
// One Migrate runs on a database at a time: CREATE ... IF NOT EXISTS
// does not stop two sessions creating the same table, or the same day's
// partition of a @retain series, from colliding in the catalog, so the
// instances of a rollout, or a test suite's packages on one DSN, wait
// their turn on a lock held for the whole migration.
func (c *Client) Migrate(ctx context.Context) error {
	unlock, err := c.migrateLock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	schema := ddl
	if c.pool == nil {
		schema = sqliteDDL
		if c.sqliteListIndexes {
			schema += sqliteListIndexDDL
		}
	}
	if _, err := c.db.Exec(ctx, schema+dedupDDL+shredEpochDDL); err != nil {
		return err
	}
	if err := c.migrateArchive(ctx); err != nil {
		return err
	}
	if err := c.seedFloors(ctx); err != nil {
		return err
	}
	if err := c.migrateTables(ctx); err != nil {
		return err
	}
	if err := c.migrateEntityReuse(ctx); err != nil {
		return err
	}
	// CREATE INDEX CONCURRENTLY refuses a transaction: declared @table
	// indexes go after the table DDL, each on its own connection
	if err := c.migrateIndexes(ctx); err != nil {
		return err
	}
	if err := c.dropRetiredIndexes(ctx); err != nil {
		return err
	}
	if err := c.migrateSeries(ctx); err != nil {
		return err
	}
	if err := c.checkStoredCommands(ctx); err != nil {
		return err
	}
	return c.checkLogTypes(ctx)
}

// migrating holds, for each pool, the turn of the one Migrate that runs
// on it at a time. Clients of one process often share a pool, and each
// waiting on the database's lock holds a connection: all of them
// waiting at once could leave the one that holds the lock no connection
// to migrate with.
var migrating sync.Map // *pgxpool.Pool → chan struct{}

// migrateLock holds a session lock, one for the whole database since
// services share loom's own tables, on a connection of its own, and
// answers what lets it go. The migration's statements run on the pool's
// other connections, so a pool of one connection migrates unlocked
// across processes rather than waiting on itself.
func (c *Client) migrateLock(ctx context.Context) (func(), error) {
	t, _ := migrating.LoadOrStore(c.pool, make(chan struct{}, 1))
	turn := t.(chan struct{})
	select {
	case turn <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("loom: migrate lock: %w", ctx.Err())
	}
	if c.pool == nil {
		// single SQLite process, nothing else to lock against; every
		// SQLite Client in this process shares turn, keyed by the same
		// nil pool, which already serializes their migrations
		return func() { <-turn }, nil
	}
	if c.pool.Config().MaxConns < 2 {
		return func() { <-turn }, nil
	}
	conn, err := c.pool.Acquire(ctx)
	if err != nil {
		<-turn
		return nil, fmt.Errorf("loom: migrate lock: %w", err)
	}
	// asked again and again, never waited on inside one statement: a
	// session waiting on the lock would hold a snapshot, and the
	// migration's CREATE INDEX CONCURRENTLY waits for every snapshot
	// older than its own to go
	for locked := false; !locked; {
		if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext('loom_migrate'))`).Scan(&locked); err != nil {
			conn.Release()
			<-turn
			return nil, fmt.Errorf("loom: migrate lock: %w", err)
		}
		if locked {
			break
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			conn.Release()
			<-turn
			return nil, fmt.Errorf("loom: migrate lock: %w", ctx.Err())
		}
	}
	return func() {
		defer func() { <-turn }()
		// the caller's ctx may be done; the lock must still be let go
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if _, err := conn.Exec(release, `SELECT pg_advisory_unlock(hashtext('loom_migrate'))`); err != nil {
			// a connection that cannot unlock is closed, which lets the lock go
			_ = conn.Conn().Close(release)
		}
		conn.Release()
	}, nil
}

// checkLogTypes refuses a migration whose registry cannot name every event
// type already in this service's log. Runners decode lazily now, so an
// undeclared type is invisible until some subscriber trips on it — this
// is the one place it can be said loudly and once, at deploy time, rather
// than forever in a runner's error log. The remedy is to declare the type:
// `event X @retired` keeps old rows decodable without letting anything
// produce or subscribe to X again.
func (c *Client) checkLogTypes(ctx context.Context) error {
	rows, err := c.db.Query(ctx,
		`SELECT DISTINCT type FROM loom_events WHERE service=$1`, c.reg.Service)
	if err != nil {
		return err
	}
	defer rows.Close()
	var unknown []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return err
		}
		if c.reg.eventDef(t) == nil {
			unknown = append(unknown, t)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(unknown) == 0 {
		return nil
	}
	sort.Strings(unknown)
	return fmt.Errorf("loom: %s log holds event types this build does not declare: %s — declare each one (`event %s @retired` if nothing should produce it again) and migrate again",
		c.reg.Service, strings.Join(unknown, ", "), unknown[0])
}

type storedEvent struct {
	Event
	dataRaw []byte
}

// appendEvents writes a batch for one aggregate inside tx. The stream's
// UNIQUE constraint is the optimistic-concurrency guard: a losing racer
// gets a typed ConflictError.
//
// The service-wide xact lock serializes appends so global_seq order ==
// commit order. Without it, a later-seq transaction committing before an
// earlier-seq one lets runners read past the still-invisible earlier
// event and advance their checkpoints over it — skipped forever. The
// lock holds only to commit; re-acquiring in the same tx (multi-command
// dispatches) is a no-op. Should one-writer-at-a-time per service ever
// bind, the escape hatch is a commit-visibility barrier on the read
// side, not dropping this lock.
//
// Each event's @pii fields are sealed before the lock is taken, never
// while holding it: encryptFields's dek call may mint or unwrap a data
// key, a KeyWrapper round trip to a KMS that can take as long as the
// network and the KMS let it. Doing that under the lock would hang
// every other dispatch to this service behind it, each waiting on a
// pooled connection, for as long as the KMS call runs (see lockLog).
// The same is true of a snapshot due this dispatch: handleCommand calls
// sealSnapshot before appendEvents, for the same reason — the lock, once
// taken, is held for the rest of the transaction, including the
// writeSnapshot call that follows appendEvents.
func (c *Client) appendEvents(ctx context.Context, tx Tx, evts []*Event) error {
	sealed := make([][]byte, len(evts))
	for i, e := range evts {
		data, err := json.Marshal(e.Data)
		if err != nil {
			return fmt.Errorf("marshal %s: %w", e.Type, err)
		}
		if def := c.reg.eventDef(e.Type); def != nil && len(def.PII) > 0 {
			if data, err = c.encryptFields(ctx, tx, e.Namespace, e.AggregateID, data, def.PII); err != nil {
				return err
			}
		}
		sealed[i] = data
	}

	// a plan's appends are rolled back, never committed: there is no
	// commit order to keep, and it holds up no dispatch but one to a
	// stream it has written to
	if !Planning(ctx) {
		if err := c.lockLog(ctx, tx); err != nil {
			return err
		}
	}
	// the release that first writes an event type is its floor (floor.go)
	if err := c.recordFloors(ctx, tx, evts); err != nil {
		return err
	}
	if err := c.insertEvents(ctx, tx, evts, sealed); err != nil {
		return err
	}
	// an event for an instance of a @loop aggregate brings its next look
	// forward, on the transaction that appends it (looprun.go)
	return c.noteLoopEvents(ctx, tx, evts)
}

const insertEventSQL = `
	INSERT INTO loom_events (service, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, data, command)
	VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
	RETURNING global_seq`

func insertEventArgs(e *Event, data []byte) []any {
	args := eventArgValues(e, data, e.Service, e.Namespace, e.AggregateType, e.AggregateID)
	return args[:]
}

const eventArgCount = 13

func eventArgValues(e *Event, data []byte, service, namespace, aggregateType, aggregateID any) [eventArgCount]any {
	return [eventArgCount]any{
		service, namespace, aggregateType, aggregateID, e.Version, e.Type,
		e.SchemaVersion, e.At, e.Meta.CorrelationID, e.Meta.CausationID, e.Meta.Actor, data, e.Command,
	}
}

func buildAppendBatch(events []*Event, sealed [][]byte) *pgx.Batch {
	// Keep each query and its fixed-width argument list in one allocation.
	// Tracers can retain either without keeping another row's payload alive.
	type row struct {
		query pgx.QueuedQuery
		args  [eventArgCount]any
	}
	batch := &pgx.Batch{QueuedQueries: make([]*pgx.QueuedQuery, len(events))}
	// Appends normally target one stream. Box its four immutable SQL values
	// once per run, while still honoring the actual stream on every row.
	var prev *Event
	var service, namespace, aggregateType, aggregateID any
	for i, e := range events {
		if prev == nil || e.Service != prev.Service || e.Namespace != prev.Namespace ||
			e.AggregateType != prev.AggregateType || e.AggregateID != prev.AggregateID {
			service, namespace, aggregateType, aggregateID = e.Service, e.Namespace, e.AggregateType, e.AggregateID
			prev = e
		}
		r := &row{args: eventArgValues(e, sealed[i], service, namespace, aggregateType, aggregateID)}
		r.query = pgx.QueuedQuery{SQL: insertEventSQL, Arguments: r.args[:]}
		batch.QueuedQueries[i] = &r.query
	}
	return batch
}

// Pipeline independent INSERTs on the same locked transaction. pgx returns
// one result per statement in submission order, so we need neither a guess
// about multi-row RETURNING order nor a second query to identify a conflict.
// Do not bypass a custom Tx (including a wrapper around a Postgres Tx).
func (c *Client) insertEvents(ctx context.Context, tx Tx, events []*Event, sealed [][]byte) error {
	pg, _ := tx.(*pgTx)
	for len(events) > 0 {
		n := 1
		if pg != nil && len(events) > 1 {
			n = appendGroupSize(events, sealed)
		}
		if n == 1 {
			row := tx.QueryRow(ctx, insertEventSQL, insertEventArgs(events[0], sealed[0])...)
			if err := c.scanAppended(ctx, events[0], row); err != nil {
				return err
			}
		} else {
			results := pg.tx.SendBatch(ctx, buildAppendBatch(events[:n], sealed[:n]))
			for _, e := range events[:n] {
				if err := c.scanAppended(ctx, e, results.QueryRow()); err != nil {
					_ = results.Close()
					return err
				}
			}
			if err := results.Close(); err != nil {
				return err
			}
		}
		events, sealed = events[n:], sealed[n:]
	}
	return nil
}

// Bound both statement count and variable-width input buffered by pgx.
// An oversized event still goes through the original one-row path.
func appendGroupSize(events []*Event, sealed [][]byte) int {
	remaining := 1 << 20
	n := min(len(events), 128)
	for i, e := range events[:n] {
		remaining -= len(sealed[i]) + len(e.Service) + len(e.Namespace) + len(e.AggregateType) + len(e.Type)
		remaining -= len(e.Meta.CorrelationID) + len(e.Meta.CausationID) + len(e.Meta.Actor) + len(e.Command)
		if remaining < 0 {
			return max(1, i)
		}
	}
	return n
}

func (c *Client) scanAppended(ctx context.Context, e *Event, row ScanRow) error {
	if err := row.Scan(&e.GlobalSeq); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "loom_events_stream" {
			return &ConflictError{AggregateType: e.AggregateType, AggregateID: e.AggregateID, Version: e.Version}
		}
		return err
	}
	c.tel.count(ctx, c.tel.appended, 1, attribute.String("loom.event", e.Type))
	return nil
}

// defaultLogLockWait is Config.LogLockWait's default.
const defaultLogLockWait = 15 * time.Second

// lockLog takes the service's log lock for tx, waiting at most
// c.logLockWait. Its own deadline is the guard: a unit of work that holds
// the lock while it waits on something outside its transaction (a pooled
// connection, a mutex, an HTTP call) would otherwise hang every dispatch
// behind it, each holding a pooled connection, until nothing in the
// service that touches the database answers (mesh-api, 2026-10-30). Past
// the wait the statement is cancelled, the dispatch fails with a
// *LogLockError, and its connection goes back to the pool, which is
// also what lets a holder waiting on the pool go on.
func (c *Client) lockLog(ctx context.Context, tx Tx) error {
	lctx, cancel := context.WithTimeout(ctx, c.logLockWait)
	defer cancel()
	_, err := tx.Exec(lctx, `SELECT pg_advisory_xact_lock(hashtext('loom_log_' || $1))`, c.reg.Service)
	if err == nil {
		return nil
	}
	if ctx.Err() == nil && errors.Is(lctx.Err(), context.DeadlineExceeded) {
		// who holds it is read once this unit's connection is back in
		// the pool (Dispatch), never while it holds one
		return &LogLockError{Service: c.reg.Service, Waited: c.logLockWait}
	}
	return err
}

// LogLockError is a dispatch that waited Config.LogLockWait for the
// service's log lock and gave up. Holder is the session that held it, as
// far as it could be read.
type LogLockError struct {
	Service string
	Waited  time.Duration
	Holder  LockHolder
}

// LockHolder is the Postgres session holding a lock: its pid, state
// ("idle in transaction" is a unit of work waiting on something outside
// its transaction), when its transaction began and its last statement.
type LockHolder struct {
	PID   int
	State string
	Since time.Time
	Query string
}

func (e *LogLockError) Error() string {
	h := "an unknown session"
	if e.Holder.PID != 0 {
		h = fmt.Sprintf("pid %d (%s since %s)", e.Holder.PID, e.Holder.State, e.Holder.Since.UTC().Format(time.RFC3339))
	}
	return fmt.Sprintf("loom: waited %s for %s's log lock, held by %s: a unit of work is holding it while it waits on something outside its transaction", e.Waited, e.Service, h)
}

// logLockHolder reads who holds the service's log lock, best effort and
// briefly, holding no other connection: a starved pool may have none to
// give it, and then it names no one.
func (c *Client) logLockHolder() LockHolder {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var h LockHolder
	var since *time.Time
	var state, query *string
	err := c.db.QueryRow(ctx, `
		SELECT a.pid, a.state, a.xact_start, left(a.query, 200)
		FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
		WHERE l.locktype = 'advisory' AND l.granted
		  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND l.objid = (hashtext('loom_log_' || $1)::bigint & 4294967295)::oid
		  AND l.classid = ((hashtext('loom_log_' || $1)::bigint >> 32) & 4294967295)::oid
		  AND l.objsubid = 1
		LIMIT 1`, c.reg.Service).Scan(&h.PID, &state, &since, &query)
	if err != nil {
		return LockHolder{}
	}
	if state != nil {
		h.State = *state
	}
	if since != nil {
		h.Since = *since
	}
	if query != nil {
		h.Query = *query
	}
	return h
}

// loadState folds an aggregate from its snapshot (if any) plus subsequent
// events, in explicit version order. Returns the current version.
func (c *Client) loadState(ctx context.Context, q querier, agg *AggregateDef, namespace string, id uuid.UUID) (AggregateState, int, error) {
	return c.foldState(ctx, q, agg, namespace, id, nil)
}

const streamSnapshotSQL = `
	SELECT version, state FROM loom_snapshots
	WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4`

// The scalar subquery still yields a lower bound when the stream has no
// snapshot. Filter by version before selecting any archived payload.
const snapshotTailSQL = `
	WITH snap AS (` + streamSnapshotSQL + `)
	SELECT true AS is_snapshot, 0 AS global_seq, version, '' AS type, 0 AS schema_version, state, NULL AS packed FROM snap
	UNION ALL
	SELECT false, global_seq, version, type, schema_version, ` + eventPayloadSQL + ` FROM loom_events
	WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4
	  AND version > COALESCE((SELECT version FROM snap), 0)
	ORDER BY is_snapshot DESC, version ASC`

func (c *Client) foldState(ctx context.Context, q querier, agg *AggregateDef, namespace string, id uuid.UUID, source *foldSource) (AggregateState, int, error) {
	state := agg.NewState()
	version := 0

	var snap []byte
	var snapVersion int
	restore := func(snap []byte) error {
		data, err := c.decryptFields(ctx, q, namespace, id, snap, agg.StatePII)
		if err == nil {
			err = json.Unmarshal(data, state)
		}
		if err != nil {
			return fmt.Errorf("snapshot %s/%s: %w", agg.Name, id, err)
		}
		return nil
	}

	_, native := q.(*pgTx)
	combined := native && agg.SnapshotEvery > 0
	if agg.SnapshotEvery > 0 && !combined {
		err := q.QueryRow(ctx, streamSnapshotSQL, c.reg.Service, namespace, agg.Name, id).Scan(&snapVersion, &snap)
		switch {
		case err == nil:
			if err := restore(snap); err != nil {
				return nil, 0, err
			}
			version = snapVersion
		case errors.Is(err, pgx.ErrNoRows):
		default:
			return nil, 0, err
		}
	}

	var rows Rows
	var err error
	if combined {
		rows, err = q.Query(ctx, snapshotTailSQL, c.reg.Service, namespace, agg.Name, id)
	} else {
		rows, err = q.Query(ctx, `
			SELECT global_seq, version, type, schema_version, `+eventPayloadSQL+` FROM loom_events
			WHERE service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4 AND version > $5
			ORDER BY version ASC`,
			c.reg.Service, namespace, agg.Name, id, version)
	}
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	type stored struct {
		v, sv int
		typ   string
		data  []byte
	}
	type archive struct {
		index  int
		seq    int64
		packed []byte
	}
	var evts []stored
	var archives []archive
	var hasSnapshot bool
	for rows.Next() {
		var e stored
		var seq int64
		var packed []byte
		var isSnapshot bool
		if combined {
			err = rows.Scan(&isSnapshot, &seq, &e.v, &e.typ, &e.sv, &e.data, &packed)
		} else {
			err = rows.Scan(&seq, &e.v, &e.typ, &e.sv, &e.data, &packed)
		}
		if err != nil {
			return nil, 0, err
		}
		if isSnapshot {
			hasSnapshot, snapVersion, snap = true, e.v, e.data
			continue
		}
		if source != nil {
			source.last = seq
			if def := c.reg.eventDef(e.typ); def == nil || len(def.PII) != 0 {
				source.protected = true
			}
		}
		if e.data == nil {
			archives = append(archives, archive{index: len(evts), seq: seq, packed: packed})
		}
		evts = append(evts, e)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	// Snapshot and event decryption can query the same transaction for a
	// key. Drain and close the result before either, including on a pool
	// limited to one connection.
	rows.Close()
	if hasSnapshot {
		if err := restore(snap); err != nil {
			return nil, 0, err
		}
		version = snapVersion
	}
	for _, archive := range archives {
		evts[archive.index].data, err = c.payload(ctx, archive.seq, nil, archive.packed)
		if err != nil {
			return nil, 0, err
		}
	}
	p := c.perf()
	var start time.Time
	if p != nil && len(evts) > 0 {
		start = time.Now()
	}
	for _, e := range evts {
		data, err := c.decryptEventData(ctx, q, namespace, id, e.typ, e.data)
		if err != nil {
			return nil, 0, err
		}
		payload, err := c.decode(e.typ, e.sv, data)
		if err != nil {
			return nil, 0, err
		}
		if err := state.Fold(e.typ, payload); err != nil {
			return nil, 0, fmt.Errorf("fold %s at version %d: %w", e.typ, e.v, err)
		}
		version = e.v
	}
	if !start.IsZero() {
		p.workload(agg.Name, PerfWorkload{Replays: 1, Events: int64(len(evts)), ReplayMS: float64(time.Since(start)) / float64(time.Millisecond)})
	}
	return state, version, nil
}

// decode turns a stored payload into the typed current-version struct,
// chaining upcast hops when the stored schema_version is behind. Events
// with no declared upcasts keep the permissive behavior: any version
// unmarshals as-is (additive changes stay free).
func (c *Client) decode(eventType string, storedVersion int, data []byte) (any, error) {
	def := c.reg.eventDef(eventType)
	if def == nil {
		return nil, &UnknownEventError{Type: eventType}
	}
	if len(def.Upcasts) > 0 {
		v := storedVersion
		if v == 0 {
			v = 1 // rows from before @v existed
		}
		if v > def.SchemaVersion {
			return nil, &UpcastError{Type: def.Name, Stored: v, To: def.SchemaVersion}
		}
		for ; v < def.SchemaVersion; v++ {
			fn := def.Upcasts[v]
			if fn == nil {
				return nil, &UpcastError{Type: def.Name, Stored: storedVersion, At: v, To: def.SchemaVersion}
			}
			out, err := fn(data)
			if err != nil {
				return nil, &UpcastError{Type: def.Name, Stored: storedVersion, At: v, To: def.SchemaVersion, Err: err}
			}
			data = out
		}
	}
	payload := def.New()
	if err := json.Unmarshal(data, payload); err != nil {
		return nil, fmt.Errorf("decode %s: %w", eventType, err)
	}
	return payload, nil
}

// decodeEvent decodes a log-read event's payload, returning a COPY with
// Data set. Buffered events are shared by every runner on this instance —
// decoding must stay local to the caller, never a write to the shared
// pointer. Events that already carry a payload (bus deliveries, redrives)
// pass through untouched.
func (c *Client) decodeEvent(evt *Event) (*Event, error) {
	if evt.Data != nil {
		return evt, nil
	}
	payload, err := c.decode(evt.Type, evt.SchemaVersion, evt.raw)
	if err != nil {
		return nil, err
	}
	local := *evt
	local.Data = payload
	return &local, nil
}

// sealSnapshot seals state's StatePII fields for agg's snapshot. Like
// encryptFields generally, this may mint or unwrap the stream's data key
// through KeyWrapper — a call that can reach a KMS over the network — so
// the caller (handleCommand) does this before appendEvents takes the
// service's log lock, never after: the lock is held for the rest of that
// transaction, so an encryptFields call made once it's taken would hang
// every other dispatch behind it for as long as the KMS call runs.
func (c *Client) sealSnapshot(ctx context.Context, tx Tx, agg *AggregateDef, namespace string, id uuid.UUID, state AggregateState) ([]byte, error) {
	data, err := json.Marshal(state)
	if err != nil {
		return nil, err
	}
	return c.encryptFields(ctx, tx, namespace, id, data, agg.StatePII)
}

// writeSnapshot persists data — already sealed by sealSnapshot — as agg's
// snapshot at version.
func (c *Client) writeSnapshot(ctx context.Context, tx Tx, agg *AggregateDef, namespace string, id uuid.UUID, data []byte, version int) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO loom_snapshots (service, namespace, aggregate_type, aggregate_id, version, state)
		VALUES ($1,$2,$3,$4,$5,$6)
		ON CONFLICT (service, namespace, aggregate_type, aggregate_id)
		DO UPDATE SET version = EXCLUDED.version, state = EXCLUDED.state`,
		c.reg.Service, namespace, agg.Name, id, version, data)
	return err
}

// readLog returns up to limit events after seq for this service — the
// catch-up read that feeds projection and local process runners. Rows are
// decrypted but NOT decoded: the payload rides Event.raw and each runner
// decodes only the types it subscribes to (see decodeEvent). Eager decode
// here meant one row of an undeclared or @retired type failed the whole
// batch — for every runner sharing it through the fan-out buffer, even
// the ones that never look at that type.
func (c *Client) readLog(ctx context.Context, q querier, afterSeq int64, limit int) ([]*Event, error) {
	return c.queryEvents(ctx, q, `
		SELECT global_seq, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, `+eventPayloadSQL+`
		FROM loom_events
		WHERE service=$1 AND global_seq > $2
		ORDER BY global_seq ASC
		LIMIT $3`,
		c.reg.Service, afterSeq, limit)
}

// queryEvents reads this service's events by a query that selects
// readLog's columns in readLog's order, decrypted and not decoded.
func (c *Client) queryEvents(ctx context.Context, q querier, sql string, args ...any) ([]*Event, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []*Event
	for rows.Next() {
		e := &Event{Service: c.reg.Service}
		var packed []byte
		if err := rows.Scan(&e.GlobalSeq, &e.Namespace, &e.AggregateType, &e.AggregateID, &e.Version, &e.Type, &e.SchemaVersion, &e.At, &e.Meta.CorrelationID, &e.Meta.CausationID, &e.Meta.Actor, &e.raw, &packed); err != nil {
			return nil, err
		}
		e.raw, err = c.payload(ctx, e.GlobalSeq, e.raw, packed)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Decrypt only once the rows are closed, on the same q: a key read
	// with the rows still open would wait for a second pooled connection
	// while holding the first, and with every connection held that way
	// the pool deadlocks.
	rows.Close()
	for _, e := range out {
		if e.raw, err = c.decryptEventData(ctx, q, e.Namespace, e.AggregateID, e.Type, e.raw); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ScanRow is one row of a query result, read by Scan.
type ScanRow interface {
	Scan(dest ...any) error
}

// Rows is a query's result set, read row by row with Next and Scan and
// released with Close whether or not it was read to the end.
type Rows interface {
	ScanRow
	Next() bool
	Close()
	Err() error
}

// CommandTag reports how many rows a write affected.
type CommandTag interface {
	RowsAffected() int64
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) ScanRow
}

type executor interface {
	Exec(ctx context.Context, sql string, args ...any) (CommandTag, error)
}

// dbConn is the pool or a transaction on it, where a write may also seal.
type dbConn interface {
	querier
	executor
}

// Tx is a transaction on Storage. Begin opens a SAVEPOINT nested inside
// it — a reactor step (plans.go) rolls that back without losing the rest
// of the plan's work. Closed reports whether the underlying connection
// has already failed, which a plan checks after a context deadline
// before trying to use the transaction again.
type Tx interface {
	querier
	executor
	Commit(ctx context.Context) error
	Rollback(ctx context.Context) error
	Begin(ctx context.Context) (Tx, error)
	Closed() bool
	CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error)
}

// Conn is one connection acquired from Storage, returned to the pool by
// Release. Conn exposes the underlying *pgx.Conn for LISTEN/NOTIFY
// (election.go, stream.go), which a minimal Query/Exec abstraction
// cannot carry.
type Conn interface {
	querier
	executor
	Release()
	Conn() *pgx.Conn
}

// Storage is the store behind a Client: Postgres today (pgPool, below),
// reached only through this interface and Tx/Conn/ScanRow/Rows/CommandTag.
type Storage interface {
	querier
	executor
	Begin(ctx context.Context) (Tx, error)
	Acquire(ctx context.Context) (Conn, error)
}

// ErrNoRows is returned by QueryRow and Scan when a query finds no rows.
var ErrNoRows = pgx.ErrNoRows

// pgPool adapts *pgxpool.Pool to Storage.
type pgPool struct{ pool *pgxpool.Pool }

func (p *pgPool) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	return p.pool.Query(ctx, sql, args...)
}

func (p *pgPool) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	return p.pool.QueryRow(ctx, sql, args...)
}

func (p *pgPool) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	return p.pool.Exec(ctx, sql, args...)
}

func (p *pgPool) Begin(ctx context.Context) (Tx, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &pgTx{tx: tx}, nil
}

func (p *pgPool) Acquire(ctx context.Context) (Conn, error) {
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	return &pgConn{conn: conn}, nil
}

// pgTx adapts pgx.Tx to Tx.
type pgTx struct{ tx pgx.Tx }

func (t *pgTx) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	return t.tx.Query(ctx, sql, args...)
}

func (t *pgTx) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	return t.tx.QueryRow(ctx, sql, args...)
}

func (t *pgTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	return t.tx.Exec(ctx, sql, args...)
}

func (t *pgTx) Commit(ctx context.Context) error { return t.tx.Commit(ctx) }

func (t *pgTx) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }

func (t *pgTx) Begin(ctx context.Context) (Tx, error) {
	sp, err := t.tx.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &pgTx{tx: sp}, nil
}

func (t *pgTx) Closed() bool { return t.tx.Conn().IsClosed() }

func (t *pgTx) CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error) {
	return t.tx.CopyFrom(ctx, tableName, columnNames, rowSrc)
}

// pgConn adapts *pgxpool.Conn to Conn.
type pgConn struct{ conn *pgxpool.Conn }

func (c *pgConn) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	return c.conn.Query(ctx, sql, args...)
}

func (c *pgConn) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	return c.conn.QueryRow(ctx, sql, args...)
}

func (c *pgConn) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	return c.conn.Exec(ctx, sql, args...)
}

func (c *pgConn) Release() { c.conn.Release() }

func (c *pgConn) Conn() *pgx.Conn { return c.conn.Conn() }

// maxLogSeq is the reader's starting high-water mark: everything at or
// below it is served to lagging runners by direct log reads.
func (c *Client) maxLogSeq(ctx context.Context) (int64, error) {
	var seq int64
	err := c.db.QueryRow(ctx,
		`SELECT COALESCE(MAX(global_seq), 0) FROM loom_events WHERE service=$1`,
		c.reg.Service).Scan(&seq)
	return seq, err
}

func nowUTC() time.Time { return time.Now().UTC() }
