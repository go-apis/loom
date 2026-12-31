package loom

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	sqlitedialect "github.com/go-apis/loom/internal/sqlite"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	modernsqlite "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// SQLite is loom's storage for a single process: one service, one build,
// one file, no server to run or connection string to hold — the whole
// deployment the item describes. It speaks the same Storage interface as
// Postgres (db.go): every statement the rest of the package writes in
// Postgres' dialect is rewritten in sqlitedialect.Translate before it reaches the
// driver, so none of those ~25 files know which store they are talking
// to. A few call sites whose SQL has no SQLite equivalent (claimTimer,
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
	db, err := sql.Open("sqlite", sqliteDSN(path))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(10)
	return db, nil
}

func sqliteDSN(path string) string {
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
	return dsn
}

// registerSQLiteFuncs registers functions before the first connection opens.
// RegisterScalarFunction only reaches connections the driver opens afterward.
// The clock functions return a plain int64 microsecond count (time.Time round-trips through a custom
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
	// SQLite cannot parse each text that is stored: see Client.member.
	if err := modernsqlite.RegisterDeterministicScalarFunction("loom_member", 2, func(_ *modernsqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		name, _ := args[1].(string)
		switch stored := args[0].(type) {
		case string:
			return storedMember([]byte(stored), name), nil
		case []byte:
			return storedMember(stored, name), nil
		}
		return nil, nil
	}); err != nil {
		panic("loom: register sqlite loom_member(): " + err.Error())
	}
	for name, reads := range map[string]func([]byte) any{"loom_letter_key": storedLetterKey, "loom_retry_named": storedRetryNamed} {
		if err := modernsqlite.RegisterDeterministicScalarFunction(name, 1, func(_ *modernsqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
			switch stored := args[0].(type) {
			case string:
				return reads([]byte(stored)), nil
			case []byte:
				return reads(stored), nil
			}
			return nil, nil
		}); err != nil {
			panic("loom: register sqlite " + name + "(): " + err.Error())
		}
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
	// Handoff recovery stores a time in JSON and uses the same instant as
	// a pacing token. Compare them without discarding subsecond precision.
	if err := modernsqlite.RegisterDeterministicScalarFunction("loom_rfc3339_micros", 1, func(_ *modernsqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		raw, _ := args[0].(string)
		at, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return nil, nil
		}
		return at.UnixMicro(), nil
	}); err != nil {
		panic("loom: register sqlite loom_rfc3339_micros(): " + err.Error())
	}
	// The wait query orders and compares the deadlines kept in JSON.
	if err := modernsqlite.RegisterDeterministicScalarFunction("loom_wait_deadline", 1, func(_ *modernsqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		raw, _ := args[0].(string)
		at, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return nil, fmt.Errorf("loom: invalid workflow wait metadata: %w", err)
		}
		return waitDeadlineKey(at), nil
	}); err != nil {
		panic("loom: register sqlite loom_wait_deadline(): " + err.Error())
	}
})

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
	// database/sql does not export this error.
	if err.Error() == "sql: database is closed" {
		return fmt.Errorf("%w: %w", ErrClosed, err)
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
	rows, err := ex.QueryContext(ctx, sqlitedialect.Translate(sqlStr), args...)
	if err != nil {
		return nil, translateSQLiteErr(err)
	}
	return &sqliteRows{rows: rows}, nil
}

func sqliteQueryRow(ctx context.Context, ex sqlExecer, sqlStr string, args ...any) ScanRow {
	return &sqliteScanRow{row: ex.QueryRowContext(ctx, sqlitedialect.Translate(sqlStr), args...)}
}

func sqliteExec(ctx context.Context, ex sqlExecer, sqlStr string, args ...any) (CommandTag, error) {
	return sqliteResult(ex.ExecContext(ctx, sqlitedialect.Translate(sqlStr), args...))
}

func sqliteResult(res sql.Result, err error) (CommandTag, error) {
	if err != nil {
		return nil, translateSQLiteErr(err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	return sqliteTag(n), nil
}

// sqliteBeginner is what *sql.DB and *sql.Conn share.
type sqliteBeginner interface {
	sqlExecer
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// sqliteExecAlone runs a statement outside of a transaction. One that writes
// rows gets its own, for the journal of followed tables to have as one commit.
func sqliteExecAlone(ctx context.Context, db sqliteBeginner, sqlStr string, args ...any) (CommandTag, error) {
	verb := strings.TrimSpace(sqlStr)
	if i := strings.IndexAny(verb, " \t\r\n"); i > 0 {
		verb = verb[:i]
	}
	if !slices.Contains([]string{"INSERT", "UPDATE", "DELETE", "WITH"}, strings.ToUpper(verb)) {
		return sqliteExec(ctx, db, sqlStr, args...)
	}
	tx, err := beginSQLite(ctx, db)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, sqlStr, args...)
	if err != nil {
		return nil, err
	}
	return tag, tx.Commit(ctx)
}

func beginSQLite(ctx context.Context, db sqliteBeginner) (Tx, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, translateSQLiteErr(err)
	}
	first, err := followedFrom(ctx, tx)
	if err != nil {
		_ = tx.Rollback()
		return nil, translateSQLiteErr(err)
	}
	return &sqliteTx{tx: tx, state: &sqliteTxState{first: first}}, nil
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
type sqliteStorage struct {
	db   *sql.DB
	kept sync.Map // SQL text: *sql.Stmt (withSQLiteKept)
}

type sqliteKeptKey struct{}

// withSQLiteKept is for a QueryRow or an Exec outside a transaction whose text is one of a few,
// and is run often: it stays compiled until the store is closed. The driver compiles any other each
// time. It is said by the context, as the Storage may be wrapped.
func withSQLiteKept(ctx context.Context) context.Context {
	return context.WithValue(ctx, sqliteKeptKey{}, true)
}

// keptStmt is that statement, or nil for any other. It is nil also if it cannot be compiled: then
// the plain call says why.
func (s *sqliteStorage) keptStmt(ctx context.Context, sqlStr string) *sql.Stmt {
	if ctx.Value(sqliteKeptKey{}) == nil {
		return nil
	}
	if stmt, ok := s.kept.Load(sqlStr); ok {
		return stmt.(*sql.Stmt)
	}
	stmt, err := s.db.PrepareContext(ctx, sqlitedialect.Translate(sqlStr))
	if err != nil {
		return nil
	}
	if first, ok := s.kept.LoadOrStore(sqlStr, stmt); ok {
		_ = stmt.Close()
		return first.(*sql.Stmt)
	}
	return stmt
}

func (s *sqliteStorage) Query(ctx context.Context, sqlStr string, args ...any) (Rows, error) {
	return sqliteQuery(ctx, s.db, sqlStr, args...)
}

func (s *sqliteStorage) QueryRow(ctx context.Context, sqlStr string, args ...any) ScanRow {
	if stmt := s.keptStmt(ctx, sqlStr); stmt != nil {
		return &sqliteScanRow{row: stmt.QueryRowContext(ctx, args...)}
	}
	return sqliteQueryRow(ctx, s.db, sqlStr, args...)
}

func (s *sqliteStorage) Exec(ctx context.Context, sqlStr string, args ...any) (CommandTag, error) {
	if stmt := s.keptStmt(ctx, sqlStr); stmt != nil {
		return sqliteResult(stmt.ExecContext(ctx, args...))
	}
	return sqliteExecAlone(ctx, s.db, sqlStr, args...)
}

func (s *sqliteStorage) Begin(ctx context.Context) (Tx, error) {
	return beginSQLite(ctx, s.db)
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
	first  int64 // of its writes in the journal of followed tables, or -1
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
		if t.state.first >= 0 {
			if err := sealFollowed(context.WithoutCancel(ctx), t.tx, t.state.first); err != nil {
				return translateSQLiteErr(err)
			}
		}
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
	return sqliteExecAlone(ctx, c.conn, sqlStr, args...)
}

func (c *sqliteConn) Release()        { _ = c.conn.Close() }
func (c *sqliteConn) Conn() *pgx.Conn { return nil }
