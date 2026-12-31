package loom

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// pgPool adapts *pgxpool.Pool to Storage.
type pgPool struct{ pool *pgxpool.Pool }

func (p *pgPool) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	return p.pool.Query(ctx, sql, args...)
}

func (p *pgPool) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	return pgQueryRow(ctx, p.pool, sql, args)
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

// pgBefore is a statement that PostgreSQL runs before the one of a QueryRow, in the same
// transaction and the same round trip. That one sees what was committed when this one
// had ended. So this is where it waits for a lock.
type pgBefore struct {
	sql  string
	args []any
}

type pgBeforeKey struct{}

// withPGBefore is for one QueryRow. It is said by the context, as the Storage may be wrapped.
func withPGBefore(ctx context.Context, sql string, args ...any) context.Context {
	return context.WithValue(ctx, pgBeforeKey{}, pgBefore{sql, args})
}

func pgQueryRow(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	SendBatch(context.Context, *pgx.Batch) pgx.BatchResults
}, sql string, args []any) ScanRow {
	before, ok := ctx.Value(pgBeforeKey{}).(pgBefore)
	if !ok {
		return q.QueryRow(ctx, sql, args...)
	}
	var both pgx.Batch
	both.Queue(before.sql, before.args...)
	both.Queue(sql, args...)
	return pgSecondRow{q.SendBatch(ctx, &both)}
}

// pgSecondRow is the row of the second of two statements.
type pgSecondRow struct{ both pgx.BatchResults }

func (r pgSecondRow) Scan(dest ...any) error {
	_, err := r.both.Exec()
	if err == nil {
		err = r.both.QueryRow().Scan(dest...)
	}
	// They commit together, at the end.
	if end := r.both.Close(); end != nil && (err == nil || err == pgx.ErrNoRows) {
		return end
	}
	return err
}

// pgTx adapts pgx.Tx to Tx.
type pgTx struct{ tx pgx.Tx }

// nativePGTx recognizes only Loom's own transaction adapters. The workflow
// fixture binds SQL clocks without changing the underlying transaction.
func nativePGTx(q querier) *pgTx {
	switch q := q.(type) {
	case *pgTx:
		return q
	case *workflowTestTx:
		return nativePGTx(q.tx)
	case *steppedTx:
		return nativePGTx(q.tx)
	default:
		return nil
	}
}

func (t *pgTx) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	return t.tx.Query(ctx, sql, args...)
}

func (t *pgTx) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	return pgQueryRow(ctx, t.tx, sql, args)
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
