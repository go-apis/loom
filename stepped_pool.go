package loom

import (
	"context"
	"net"
	"runtime"
	"runtime/pprof"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// steppedPool is pgPool for a stepped client. When pgxpool is given back a
// connection that it cannot use again, it sets a timer that Close does not
// stop, and that starts a goroutine half a second later. So such a connection
// never goes back: it is taken from the pool, and closed here.
type steppedPool struct {
	pool         *pgxpool.Pool
	owner        storeOwner
	afterRelease func(*pgx.Conn) bool
	beforeClose  func(*pgx.Conn)
}

// configure readies the configuration of a pool that a steppedPool will use.
func (p *steppedPool) configure(cfg *pgxpool.Config) {
	// The other reasons for that timer: AfterRelease refuses a connection, or
	// it is too old. release sees to the first, and no test lasts so long.
	p.afterRelease, cfg.AfterRelease = cfg.AfterRelease, nil
	p.beforeClose = cfg.BeforeClose
	cfg.MaxConnLifetime, cfg.MaxConnLifetimeJitter = 100*365*24*time.Hour, 0

	dial := cfg.ConnConfig.DialFunc
	p.owner.do(context.Background(), func(labels context.Context) {
		cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dial(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &steppedNetConn{conn, labels}, nil
		}
	})
}

func (p *steppedPool) acquire(ctx context.Context) (*steppedPGConn, error) {
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	return &steppedPGConn{pgConn: pgConn{conn: conn}, pool: p}, nil
}

func (p *steppedPool) Acquire(ctx context.Context) (Conn, error) {
	conn, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func (p *steppedPool) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	conn, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := conn.conn.Query(ctx, sql, args...)
	if err != nil {
		conn.Release()
		return nil, err
	}
	return &steppedPGRows{rows, conn}, nil
}

func (p *steppedPool) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	conn, err := p.acquire(ctx)
	if err != nil {
		return workflowTestErrRow{err}
	}
	return &steppedPGRow{conn.conn.QueryRow(ctx, sql, args...), conn}
}

func (p *steppedPool) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	conn, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	return conn.Exec(ctx, sql, args...)
}

func (p *steppedPool) Begin(ctx context.Context) (Tx, error) { return p.beginTx(ctx, pgx.TxOptions{}) }

func (p *steppedPool) beginTx(ctx context.Context, opts pgx.TxOptions) (Tx, error) {
	conn, err := p.acquire(ctx)
	if err != nil {
		return nil, err
	}
	tx, err := conn.conn.BeginTx(ctx, opts)
	if err != nil {
		conn.Release()
		return nil, err
	}
	return &pgTx{tx: &steppedPGTx{tx, conn}}, nil
}

type steppedPGConn struct {
	pgConn
	pool     *steppedPool
	released bool
}

// Release does what pgxpool's does, but for the timer.
func (c *steppedPGConn) Release() {
	if c.released {
		return
	}
	c.released = true
	conn := c.conn.Conn()
	usable := !conn.IsClosed() && !conn.PgConn().IsBusy() && conn.PgConn().TxStatus() == 'I'
	if usable && (c.pool.afterRelease == nil || c.pool.afterRelease(conn)) {
		c.conn.Release()
		return
	}
	c.conn.Hijack()
	// The server may take its time. This has the store's label: close waits.
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if c.pool.beforeClose != nil {
			c.pool.beforeClose(conn)
		}
		_ = conn.Close(ctx)
		select {
		case <-conn.PgConn().CleanupDone():
		case <-ctx.Done():
		}
	}()
}

type steppedPGTx struct {
	pgx.Tx
	conn *steppedPGConn
}

func (t *steppedPGTx) Commit(ctx context.Context) error {
	defer t.conn.Release()
	return t.Tx.Commit(ctx)
}

func (t *steppedPGTx) Rollback(ctx context.Context) error {
	defer t.conn.Release()
	return t.Tx.Rollback(ctx)
}

type steppedPGRow struct {
	row  pgx.Row
	conn *steppedPGConn
}

func (r *steppedPGRow) Scan(dest ...any) error {
	defer r.conn.Release()
	return r.row.Scan(dest...)
}

type steppedPGRows struct {
	pgx.Rows
	conn *steppedPGConn
}

func (r *steppedPGRows) Close() {
	r.Rows.Close()
	r.conn.Release()
}

func (r *steppedPGRows) Next() bool {
	more := r.Rows.Next()
	if !more {
		r.Close()
	}
	return more
}

func (r *steppedPGRows) Scan(dest ...any) error {
	err := r.Rows.Scan(dest...)
	if err != nil {
		r.Close()
	}
	return err
}

// steppedNetConn labels pgx's background reader. A timer starts that one when
// a write takes long, so it does not get the label of the store call.
type steppedNetConn struct {
	net.Conn
	labels context.Context
}

func (c *steppedNetConn) Read(p []byte) (int, error) {
	if inBackgroundReader() {
		pprof.SetGoroutineLabels(c.labels)
	}
	return c.Conn.Read(p)
}

func inBackgroundReader() bool {
	var pcs [32]uintptr // TLS may be between
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs[:])])
	for {
		frame, more := frames.Next()
		if strings.HasSuffix(frame.Function, backgroundReader) {
			return true
		}
		if !more {
			return false
		}
	}
}
