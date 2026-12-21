package loom

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"hash/maphash"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	modernsqlite "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// SQLite is loom's storage for a single process: one service, one build,
// one file, no server to run or connection string to hold — the whole
// deployment the item describes. It speaks the same Storage interface as
// Postgres (db.go): every statement the rest of the package writes in
// Postgres' dialect is rewritten in translateSQL before it reaches the
// driver, so none of those ~25 files know which store they are talking
// to. A few call sites whose SQL has no SQLite equivalent (claimDueTimers,
// flushCheckpoints, migrateLock) are special-cased on c.pool == nil
// instead.

// openSQLite opens path with the durability and encoding this package's
// SQL relies on: WAL plus full fsync (TestSQLiteOpensDurably), and every
// bound or returned time.Time as a plain microsecond INTEGER, which is
// also what now() and clock_timestamp() (below) return — the two can
// then be compared, stored, and arithmetic'd on exactly like a native
// Postgres timestamptz column.
func openSQLite(path string) (*sql.DB, error) {
	registerSQLiteFuncs()
	const encoding = "_time_integer_format=unix_micro&_inttotime=1"
	const writable = "_journal_mode=WAL&_synchronous=FULL&_busy_timeout=5000&_txlock=immediate"
	dsn := "file:" + path + "?" + writable + "&" + encoding
	// Archive commands open an existing file in either mode. Keep the time
	// encoding for cutoff comparisons even on read-only connections.
	if strings.HasPrefix(path, "file:") {
		if u, err := url.Parse(path); err == nil {
			switch u.RawQuery {
			case "mode=ro":
				dsn = path + "&" + encoding
			case "mode=rw":
				dsn = path + "&" + writable + "&" + encoding
			}
		}
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(10)
	return db, nil
}

// registerSQLiteFuncs registers the clock functions and loom_lower once, process
// wide, before the first connection opens — RegisterScalarFunction only
// reaches connections the "sqlite" driver opens afterward. Both return a
// plain int64 microsecond count (time.Time round-trips through a custom
// function do not: see sqlite_test.go's design notes), which is exactly
// what a bound time.Time argument becomes under the DSN above, so
// comparisons and arithmetic between the two are native integer ops.
var registerSQLiteFuncs = sync.OnceFunc(func() {
	// Locale-independent Unicode lowercasing for document LIKE filters.
	// Native SQLite lower()/LIKE only fold ASCII. PostgreSQL ILIKE uses
	// the database locale, so locale-specific rules are not promised here.
	if err := modernsqlite.RegisterDeterministicScalarFunction("loom_lower", 1, func(_ *modernsqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		if args[0] == nil {
			return nil, nil
		}
		text, ok := args[0].(string)
		if !ok {
			return nil, fmt.Errorf("loom_lower expects text, got %T", args[0])
		}
		return strings.ToLower(text), nil
	}); err != nil {
		panic("loom: register sqlite loom_lower(): " + err.Error())
	}
	now := func(*modernsqlite.FunctionContext, []driver.Value) (driver.Value, error) {
		return time.Now().UnixMicro(), nil
	}
	if err := modernsqlite.RegisterScalarFunction("now", 0, now); err != nil {
		panic("loom: register sqlite now(): " + err.Error())
	}
	if err := modernsqlite.RegisterScalarFunction("clock_timestamp", 0, now); err != nil {
		panic("loom: register sqlite clock_timestamp(): " + err.Error())
	}
})

// Dispatch and polling repeatedly translate the same parameterized SQL.
// Cache only statement text (never arguments or results). A fixed slot count
// and size limit bound retention even for arbitrary list query shapes.
// Collisions simply replace a slot; only an exact match can use its result.
type sqliteTranslation struct{ source, sql string }

var (
	sqliteSQLSeed      = maphash.MakeSeed()
	sqliteTranslations [256]atomic.Pointer[sqliteTranslation]
)

func translateSQL(s string) string {
	const maxBytes = 4096
	if len(s) > maxBytes {
		return rewriteSQLiteSQL(s)
	}
	slot := &sqliteTranslations[maphash.String(sqliteSQLSeed, s)%uint64(len(sqliteTranslations))]
	if hit := slot.Load(); hit != nil && hit.source == s {
		return hit.sql
	}
	sql := rewriteSQLiteSQL(s)
	if len(sql) <= maxBytes {
		// A short input can itself be a slice of a much larger statement.
		slot.Store(&sqliteTranslation{source: strings.Clone(s), sql: sql})
	}
	return sql
}

// rewriteSQLiteSQL rewrites one statement from the Postgres dialect every
// other file in this package writes to what SQLite accepts. Order mostly
// does not matter between these rules — they touch disjoint syntax — the
// one exception is the cast strip, which must run last so it also cleans
// up casts sitting inside text make_interval and the other rules just
// substituted in.
func rewriteSQLiteSQL(s string) string {
	s = reDollarParam.ReplaceAllString(s, "?$1")
	s = reForUpdate.ReplaceAllString(s, "")
	s = reConcurrently.ReplaceAllString(s, "")
	s = reAdvisoryLock.ReplaceAllString(s, "1")
	s = reLeast.ReplaceAllString(s, "MIN(")
	s = reMakeInterval.ReplaceAllString(s, "(CAST(($1) AS INTEGER) * 1000000)")
	s = reIntervalMicro.ReplaceAllString(s, "1")
	s = reIntervalSec.ReplaceAllString(s, "1000000")
	s = reIntervalMin.ReplaceAllString(s, "60000000")
	s = reToRegclass.ReplaceAllString(s, "(SELECT 1 FROM sqlite_master WHERE type='table' AND name='$1')")
	s = reCast.ReplaceAllString(s, "")
	return s
}

var (
	// $1, $2, ... -> ?1, ?2, ...: SQLite's ?NNN sets the bind index
	// explicitly, so args bind by position regardless of how many times
	// (or in what order) a placeholder's number first appears in the
	// text — unlike SQLite's $NNN, whose index SQLite instead assigns by
	// order of first appearance, which this codebase's SQL does not
	// always keep ascending.
	reDollarParam = regexp.MustCompile(`\$(\d+)`)
	// a lock this package takes to serialize writers has nothing to
	// serialize against in a single SQLite process; FOR UPDATE / SKIP
	// LOCKED likewise guards against a concurrent claimant that cannot
	// exist here.
	reForUpdate    = regexp.MustCompile(`(?i)\s+FOR\s+UPDATE(\s+OF\s+\w+)?(\s+SKIP\s+LOCKED)?`)
	reConcurrently = regexp.MustCompile(`(?i)\bCONCURRENTLY\b`)
	// pg_(try_)advisory_(xact_)(un)lock(hashtext(...)) all become the
	// literal that a try-lock reports when it always succeeds: single
	// process, nothing else ever holds the lock.
	reAdvisoryLock = regexp.MustCompile(`(?i)pg_(?:try_)?advisory_(?:xact_)?(?:un)?lock\(hashtext\([^()]*\)\)`)
	reLeast        = regexp.MustCompile(`(?i)\bLEAST\(`)
	// make_interval(secs => EXPR) -> EXPR microseconds, an integer so a
	// stripped ::float8 upstream of it cannot turn the sum it feeds into
	// a REAL and break a later time.Time Scan.
	reMakeInterval  = regexp.MustCompile(`(?i)make_interval\(\s*secs\s*=>\s*([^()]+)\)`)
	reIntervalMicro = regexp.MustCompile(`(?i)interval\s*'1\s*microsecond'`)
	reIntervalSec   = regexp.MustCompile(`(?i)interval\s*'1\s*second'`)
	reIntervalMin   = regexp.MustCompile(`(?i)interval\s*'1\s*minute'`)
	reToRegclass    = regexp.MustCompile(`to_regclass\('([^']+)'\)`)
	reCast          = regexp.MustCompile(`::\w+(\[\])?`)
)

// sqliteNow reads clock_timestamp() as the plain microsecond integer the
// registered function above returns. Scan cannot turn that into a
// time.Time itself here: the DSN's _inttotime conversion keys off a
// column's declared type ("timestamp", as every stored column above
// is), and a bare `SELECT clock_timestamp()` has none to key off, unlike
// every other place this package reads one into a column with a
// declared type.
func sqliteNow(ctx context.Context, q querier) (time.Time, error) {
	var us int64
	if err := q.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&us); err != nil {
		return time.Time{}, err
	}
	return time.UnixMicro(us).UTC(), nil
}

// translateSQLiteErr preserves SQLite diagnostics while exposing the SQLSTATE
// categories the rest of the package understands. Only UNIQUE/PRIMARY KEY
// errors are conflicts; NOT NULL, CHECK, and FOREIGN KEY errors are not.
func translateSQLiteErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return pgx.ErrNoRows
	}
	var se *modernsqlite.Error
	if !errors.As(err, &se) || se.Code()&0xff != sqlite3.SQLITE_CONSTRAINT {
		return err
	}
	code := "23000" // generic integrity constraint violation
	constraint := ""
	switch se.Code() {
	case sqlite3.SQLITE_CONSTRAINT_UNIQUE, sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY, sqlite3.SQLITE_CONSTRAINT_ROWID:
		code = "23505"
		constraint = constraintNameFromMessage(se.Error())
	case sqlite3.SQLITE_CONSTRAINT_NOTNULL:
		code = "23502"
	case sqlite3.SQLITE_CONSTRAINT_CHECK:
		code = "23514"
	case sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY:
		code = "23503"
	}
	return &pgconn.PgError{Severity: "ERROR", Code: code, Message: se.Error(), ConstraintName: constraint}
}

// SQLite names columns, not the constraint. Recognize only the exact stream
// unique key appendEvents treats as an optimistic version conflict. In
// particular loom_events.global_seq is NOT that key. modernc may prefix the
// diagnostic with "constraint failed: " and append an extended result code.
func constraintNameFromMessage(msg string) string {
	_, rest, ok := strings.Cut(msg, "UNIQUE constraint failed: ")
	if !ok {
		return ""
	}
	if i := strings.LastIndex(rest, " ("); i >= 0 {
		rest = rest[:i]
	}
	if rest == "loom_events.service, loom_events.namespace, loom_events.aggregate_type, loom_events.aggregate_id, loom_events.version" {
		return "loom_events_stream"
	}
	return ""
}

// sqlExecer is what *sql.DB, *sql.Tx and *sql.Conn share, enough to run a
// translated statement regardless of which of the three is asking.
type sqlExecer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func sqliteQuery(ctx context.Context, ex sqlExecer, sqlStr string, args ...any) (Rows, error) {
	rows, err := ex.QueryContext(ctx, translateSQL(sqlStr), args...)
	if err != nil {
		return nil, translateSQLiteErr(err)
	}
	return &sqliteRows{rows: rows}, nil
}

func sqliteQueryRow(ctx context.Context, ex sqlExecer, sqlStr string, args ...any) ScanRow {
	return &sqliteScanRow{row: ex.QueryRowContext(ctx, translateSQL(sqlStr), args...)}
}

func sqliteExec(ctx context.Context, ex sqlExecer, sqlStr string, args ...any) (CommandTag, error) {
	res, err := ex.ExecContext(ctx, translateSQL(sqlStr), args...)
	if err != nil {
		return nil, translateSQLiteErr(err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	return sqliteTag(n), nil
}

type sqliteRows struct{ rows *sql.Rows }

func (r *sqliteRows) Scan(dest ...any) error { return translateSQLiteErr(r.rows.Scan(dest...)) }
func (r *sqliteRows) Next() bool             { return r.rows.Next() }
func (r *sqliteRows) Close()                 { r.rows.Close() }
func (r *sqliteRows) Err() error             { return translateSQLiteErr(r.rows.Err()) }

type sqliteScanRow struct{ row *sql.Row }

func (r *sqliteScanRow) Scan(dest ...any) error { return translateSQLiteErr(r.row.Scan(dest...)) }

type sqliteTag int64

func (t sqliteTag) RowsAffected() int64 { return int64(t) }

// sqliteStorage adapts *sql.DB to Storage.
type sqliteStorage struct{ db *sql.DB }

func (s *sqliteStorage) Query(ctx context.Context, sqlStr string, args ...any) (Rows, error) {
	return sqliteQuery(ctx, s.db, sqlStr, args...)
}

func (s *sqliteStorage) QueryRow(ctx context.Context, sqlStr string, args ...any) ScanRow {
	return sqliteQueryRow(ctx, s.db, sqlStr, args...)
}

func (s *sqliteStorage) Exec(ctx context.Context, sqlStr string, args ...any) (CommandTag, error) {
	return sqliteExec(ctx, s.db, sqlStr, args...)
}

func (s *sqliteStorage) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, translateSQLiteErr(err)
	}
	return &sqliteTx{tx: tx, state: &sqliteTxState{}}, nil
}

func (s *sqliteStorage) Acquire(ctx context.Context) (Conn, error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, translateSQLiteErr(err)
	}
	return &sqliteConn{conn: conn}, nil
}

// sqliteTxState is shared by a transaction and every savepoint nested in
// it: once the underlying *sql.Tx ends, none of them can run another
// statement, which is what Closed reports.
type sqliteTxState struct {
	mu     sync.Mutex
	closed bool
	seq    int
}

// sqliteTx adapts *sql.Tx to Tx. A nested Begin opens a SAVEPOINT on the
// same underlying transaction rather than a second one — SQLite, like
// Postgres, has no nested transactions, only savepoints inside one.
type sqliteTx struct {
	tx    *sql.Tx
	state *sqliteTxState
	name  string // "" for the root transaction, else its savepoint name
}

func (t *sqliteTx) Query(ctx context.Context, sqlStr string, args ...any) (Rows, error) {
	return sqliteQuery(ctx, t.tx, sqlStr, args...)
}

func (t *sqliteTx) QueryRow(ctx context.Context, sqlStr string, args ...any) ScanRow {
	return sqliteQueryRow(ctx, t.tx, sqlStr, args...)
}

func (t *sqliteTx) Exec(ctx context.Context, sqlStr string, args ...any) (CommandTag, error) {
	return sqliteExec(ctx, t.tx, sqlStr, args...)
}

func (t *sqliteTx) Commit(ctx context.Context) error {
	if t.name == "" {
		err := t.tx.Commit()
		if err == nil {
			t.state.mu.Lock()
			t.state.closed = true
			t.state.mu.Unlock()
		}
		return translateSQLiteErr(err)
	}
	_, err := t.tx.ExecContext(ctx, "RELEASE SAVEPOINT "+t.name)
	return translateSQLiteErr(err)
}

func (t *sqliteTx) Rollback(ctx context.Context) error {
	if t.name == "" {
		err := t.tx.Rollback()
		if err == nil {
			t.state.mu.Lock()
			t.state.closed = true
			t.state.mu.Unlock()
		}
		if errors.Is(err, sql.ErrTxDone) {
			return nil // already committed or rolled back: the usual defer tx.Rollback(ctx) after a commit
		}
		return translateSQLiteErr(err)
	}
	_, err := t.tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+t.name)
	return translateSQLiteErr(err)
}

func (t *sqliteTx) Begin(ctx context.Context) (Tx, error) {
	t.state.mu.Lock()
	t.state.seq++
	name := fmt.Sprintf("loom_sp%d", t.state.seq)
	t.state.mu.Unlock()
	if _, err := t.tx.ExecContext(ctx, "SAVEPOINT "+name); err != nil {
		return nil, translateSQLiteErr(err)
	}
	return &sqliteTx{tx: t.tx, state: t.state, name: name}, nil
}

func (t *sqliteTx) Closed() bool {
	t.state.mu.Lock()
	defer t.state.mu.Unlock()
	return t.state.closed
}

// CopyFrom has no SQLite bulk-load equivalent worth one: it is row by
// row, same as any other write, which is enough for a store this package
// expects a single process to hold.
func (t *sqliteTx) CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error) {
	placeholders := make([]string, len(columnNames))
	for i := range placeholders {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}
	stmt := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)",
		tableName.Sanitize(), strings.Join(columnNames, ", "), strings.Join(placeholders, ", "))
	var n int64
	for rowSrc.Next() {
		vals, err := rowSrc.Values()
		if err != nil {
			return n, err
		}
		if _, err := t.Exec(ctx, stmt, vals...); err != nil {
			return n, err
		}
		n++
	}
	return n, rowSrc.Err()
}

// sqliteConn adapts *sql.Conn to Conn. Conn() answers nil: nothing this
// package reaches in single-process SQLite mode calls it — listenLoop,
// the one caller that would, never starts (runner.go gates it on
// c.pool != nil, since there is no cross-process LISTEN/NOTIFY to speak
// of with one process and one file.
type sqliteConn struct{ conn *sql.Conn }

func (c *sqliteConn) Query(ctx context.Context, sqlStr string, args ...any) (Rows, error) {
	return sqliteQuery(ctx, c.conn, sqlStr, args...)
}

func (c *sqliteConn) QueryRow(ctx context.Context, sqlStr string, args ...any) ScanRow {
	return sqliteQueryRow(ctx, c.conn, sqlStr, args...)
}

func (c *sqliteConn) Exec(ctx context.Context, sqlStr string, args ...any) (CommandTag, error) {
	return sqliteExec(ctx, c.conn, sqlStr, args...)
}

func (c *sqliteConn) Release()        { _ = c.conn.Close() }
func (c *sqliteConn) Conn() *pgx.Conn { return nil }

// sqliteDDL is ddl (db_schema.go) folded for SQLite: every historical ALTER
// TABLE ... ADD COLUMN IF NOT EXISTS is in the CREATE TABLE it follows
// (SQLite's own ADD COLUMN cannot be made conditional, so there is
// nothing to gain keeping them separate — this is the only shape of the
// schema SQLite ever has); identity columns are INTEGER PRIMARY KEY
// AUTOINCREMENT, uuid and jsonb columns are text, bytea is blob, and the
// one boolean column is an integer. loom_events_at_brin, a BRIN index,
// has no SQLite equivalent and is purely a time-range-scan optimization,
// not a correctness requirement — omitted.
const sqliteDDL = `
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
CREATE INDEX IF NOT EXISTS loom_loop_due_parent ON loom_loop_due (service, parent_type, parent_id) WHERE parent_id IS NOT NULL;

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
`

const sqliteListIndexDDL = `
CREATE INDEX IF NOT EXISTS loom_entities_newest ON loom_entities(service,namespace,entity_type,updated_at DESC,id DESC);
CREATE INDEX IF NOT EXISTS loom_records_newest ON loom_records(service,namespace,record_type,updated_at DESC,id DESC);
`
