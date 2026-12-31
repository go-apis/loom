package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
)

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
			fields := def.PII
			if copied, ok := e.Data.(json.RawMessage); ok { // by a fork, as the log has it
				fields = unsealed(copied, fields)
			}
			if data, err = c.encryptFields(ctx, tx, e.Namespace, e.AggregateID, data, fields); err != nil {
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

const insertEventInto = `
	INSERT INTO loom_events (service, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, data, command)`

const insertEventSQL = insertEventInto + `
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
// The batch uses only explicit values, including the event timestamp.
// Custom transactions still use their own QueryRow.
func (c *Client) insertEvents(ctx context.Context, tx Tx, events []*Event, sealed [][]byte) error {
	pg := nativePGTx(tx)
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
	var err error
	if of := attemptDispatchOf(ctx); of != nil && of.a.version == 0 {
		// a reaction's dispatch asks here what became of its delivery
		// (workflow_attempt.go), which is no statement more
		err = of.ask(lctx, tx, `pg_advisory_xact_lock(hashtext('loom_log_' || $1))::text`)
	} else {
		_, err = tx.Exec(lctx, `SELECT pg_advisory_xact_lock(hashtext('loom_log_' || $1))`, c.reg.Service)
	}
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
