package loom

import (
	"context"
	"runtime/pprof"

	"github.com/jackc/pgx/v5"
)

// steppedLabel is the profiler label on the goroutines of a stepped client's
// store.
const steppedLabel = "loom_stepper"

// storeOwner is steppedLabel's value for one stepped client. A goroutine keeps
// the labels of the one that started it. pgx and database/sql start some that
// they do not wait for: one that watches a transaction's context, one that
// closes a cancelled connection. The label lets close wait for those, and not
// for one that a handler started, which is never labelled.
type storeOwner string

func (o storeOwner) do(ctx context.Context, f func(context.Context)) {
	pprof.Do(ctx, pprof.Labels(steppedLabel, string(o)), f)
}

// asOwned runs f, which starts goroutines, under the label of a stepped client,
// whose close waits for them. For any other client it only calls f. Goroutines
// that call the application do that by way of unowned.
func (c *Client) asOwned(ctx context.Context, f func(context.Context)) {
	if !c.stepped {
		f(ctx)
		return
	}
	c.owner.do(ctx, f)
}

// unowned calls f, the application's, without that label. caller is the
// context that asOwned was given.
func (c *Client) unowned(ctx, caller context.Context, f func(context.Context)) {
	if !c.stepped {
		f(ctx)
		return
	}
	pprof.SetGoroutineLabels(caller)
	defer pprof.SetGoroutineLabels(ctx)
	f(caller)
}

// steppedStorage has the store work under its owner's label. It is between
// the store and the workflowTestStorage that binds the clock.
type steppedStorage struct {
	steppedSQL
	store Storage
}

func newSteppedStorage(store Storage, owner storeOwner) *steppedStorage {
	return &steppedStorage{steppedSQL{store, owner}, store}
}

func (s *steppedStorage) Begin(ctx context.Context) (Tx, error) { return s.begin(ctx, s.store.Begin) }

func (s *steppedStorage) Acquire(ctx context.Context) (conn Conn, err error) {
	s.owner.do(ctx, func(ctx context.Context) { conn, err = s.store.Acquire(ctx) })
	if err != nil {
		return nil, err
	}
	return &steppedConn{steppedSQL{conn, s.owner}, conn}, nil
}

type steppedSQL struct {
	db    dbConn
	owner storeOwner
}

func (q steppedSQL) Query(ctx context.Context, query string, args ...any) (rows Rows, err error) {
	q.owner.do(ctx, func(ctx context.Context) { rows, err = q.db.Query(ctx, query, args...) })
	if err != nil {
		return nil, err
	}
	return &steppedRows{Rows: rows, ctx: ctx, owner: q.owner}, nil
}

func (q steppedSQL) QueryRow(ctx context.Context, query string, args ...any) (row ScanRow) {
	q.owner.do(ctx, func(ctx context.Context) { row = q.db.QueryRow(ctx, query, args...) })
	return steppedRow{row, ctx, q.owner}
}

func (q steppedSQL) Exec(ctx context.Context, query string, args ...any) (tag CommandTag, err error) {
	q.owner.do(ctx, func(ctx context.Context) { tag, err = q.db.Exec(ctx, query, args...) })
	return tag, err
}

func (q steppedSQL) begin(ctx context.Context, begin func(context.Context) (Tx, error)) (tx Tx, err error) {
	q.owner.do(ctx, func(ctx context.Context) { tx, err = begin(ctx) })
	if err != nil {
		return nil, err
	}
	return &steppedTx{steppedSQL{tx, q.owner}, tx}, nil
}

type steppedConn struct {
	steppedSQL
	conn Conn
}

func (c *steppedConn) Conn() *pgx.Conn { return c.conn.Conn() }

func (c *steppedConn) Release() {
	c.owner.do(context.Background(), func(context.Context) { c.conn.Release() })
}

type steppedTx struct {
	steppedSQL
	tx Tx
}

func (t *steppedTx) Begin(ctx context.Context) (Tx, error) { return t.begin(ctx, t.tx.Begin) }
func (t *steppedTx) Closed() bool                          { return t.tx.Closed() }

func (t *steppedTx) Commit(ctx context.Context) (err error) {
	t.owner.do(ctx, func(ctx context.Context) { err = t.tx.Commit(ctx) })
	return err
}

func (t *steppedTx) Rollback(ctx context.Context) (err error) {
	t.owner.do(ctx, func(ctx context.Context) { err = t.tx.Rollback(ctx) })
	return err
}

func (t *steppedTx) CopyFrom(ctx context.Context, table pgx.Identifier, cols []string, rows pgx.CopyFromSource) (n int64, err error) {
	t.owner.do(ctx, func(ctx context.Context) { n, err = t.tx.CopyFrom(ctx, table, cols, rows) })
	return n, err
}

// steppedRow and steppedRows are labelled too: reading the end of a result, or
// closing it, gives its connection back.
type steppedRow struct {
	row   ScanRow
	ctx   context.Context
	owner storeOwner
}

func (r steppedRow) Scan(dest ...any) (err error) {
	r.owner.do(r.ctx, func(context.Context) { err = r.row.Scan(dest...) })
	return err
}

type steppedRows struct {
	Rows
	ctx   context.Context
	owner storeOwner
}

func (r *steppedRows) Next() (more bool) {
	r.owner.do(r.ctx, func(context.Context) { more = r.Rows.Next() })
	return more
}

func (r *steppedRows) Scan(dest ...any) (err error) {
	r.owner.do(r.ctx, func(context.Context) { err = r.Rows.Scan(dest...) })
	return err
}

func (r *steppedRows) Close() {
	r.owner.do(r.ctx, func(context.Context) { r.Rows.Close() })
}
