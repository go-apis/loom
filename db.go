package loom

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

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

// dbStore is the pool or a transaction on it, in which another one can begin.
type dbStore interface {
	dbConn
	Begin(ctx context.Context) (Tx, error)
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

// Storage is the store behind a Client: Postgres today (pgPool in db_postgres.go),
// reached only through this interface and Tx/Conn/ScanRow/Rows/CommandTag.
type Storage interface {
	querier
	executor
	Begin(ctx context.Context) (Tx, error)
	Acquire(ctx context.Context) (Conn, error)
}

// ErrNoRows is returned by QueryRow and Scan when a query finds no rows.
var ErrNoRows = pgx.ErrNoRows

func nowUTC() time.Time { return time.Now().UTC() }
