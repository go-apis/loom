package loom

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func init() {
	faultschedule.RegisterClaimantOpener(newWorkflowTestClient)
	faultschedule.RegisterControllerOpener(newSimulatedClient)
	faultschedule.RegisterStepperOpener(newSteppedClient)
}

// newSimulatedClient is New for a client that is started as usual, with its
// runners and its store's times on the given clock.
func newSimulatedClient(cfg Config, clock *faultschedule.Clock) (*Client, error) {
	if clock == nil {
		return nil, fmt.Errorf("loom: a simulated client requires a clock")
	}
	c, err := New(cfg)
	if err != nil {
		return nil, err
	}
	if s, ok := c.db.(*sqliteStorage); ok {
		// Each new connection reads the whole schema again, under a lock that
		// all SQLite files of a process share. Many controllers run at once
		// here, and nearly all their time went to that.
		s.db.SetMaxIdleConns(s.db.Stats().MaxOpenConnections)
	}
	c.db = &workflowTestStorage{workflowTestSQL{c.db, clock, c.pool == nil}, c.db}
	c.clock = runnerClock{clock}
	return c, nil
}

// newWorkflowTestClient opens the configured store for a manually polled
// claimant. The client must never start background runners.
func newWorkflowTestClient(cfg Config, clock *faultschedule.Clock) (*Client, func(context.Context, int) (int, error), func() error, error) {
	c, pool, store, err := openWorkflowTestStore(cfg, clock, nil)
	if err != nil {
		return nil, nil, nil, err
	}
	closed := &atomic.Bool{}
	poll := func(ctx context.Context, limit int) (int, error) {
		if closed.Load() {
			return 0, fmt.Errorf("loomtest: workflow claimant is closed")
		}
		if limit <= 0 {
			return 0, fmt.Errorf("loomtest: workflow poll limit must be positive")
		}
		return c.lookDue(ctx, limit)
	}
	closeStore := sync.OnceValue(func() error {
		closed.Store(true)
		if s, ok := store.(*sqliteStorage); ok {
			return s.db.Close()
		}
		pool.Close()
		return nil
	})
	return c, poll, closeStore, nil
}

// openWorkflowTestStore is New for a client whose store takes its time from the
// clock. On PostgreSQL the client has a pool of its own, which is also answered,
// and which configure may adjust.
func openWorkflowTestStore(cfg Config, clock *faultschedule.Clock, configure func(*pgxpool.Config)) (*Client, *pgxpool.Pool, Storage, error) {
	if clock == nil {
		return nil, nil, nil, fmt.Errorf("loom: workflow test client requires a fault schedule clock")
	}
	var pool *pgxpool.Pool
	if cfg.DB != nil && cfg.SQLitePath == "" {
		config := cfg.DB.Config()
		if configure != nil {
			configure(config)
		}
		var err error
		pool, err = pgxpool.NewWithConfig(context.Background(), config)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("loomtest: open workflow test pool: %w", err)
		}
		cfg.DB = pool
	}
	c, err := New(cfg)
	if err != nil {
		if pool != nil {
			pool.Close()
		}
		return nil, nil, nil, err
	}
	store := c.db
	c.db = &workflowTestStorage{workflowTestSQL{store, clock, c.pool == nil}, store}
	return c, pool, store, nil
}

// workflowNow is used for values computed in Go that share the workflow
// store's time domain, including event timestamps and durable retry deadlines.
func (c *Client) workflowNow() time.Time {
	if test, ok := c.db.(*workflowTestStorage); ok {
		return test.clock.Now().UTC().Truncate(time.Microsecond)
	}
	return nowUTC()
}

// Only fixture clients wrap SQL. Bind time once per statement, including
// writes in the real transaction, so a later settlement sees clock advances
// made while the claimant was paused. These are Loom's standard clock
// expressions in runtime DML. Keep the SQL parameterized on both engines.
type workflowTestSQL struct {
	db     dbConn
	clock  *faultschedule.Clock
	sqlite bool
}

type workflowMigrationKey struct{}

var workflowClockSQL = regexp.MustCompile(`(?i)\b(?:now|clock_timestamp)\s*\(\s*\)`)

func (q workflowTestSQL) bind(ctx context.Context, query string, args []any) (string, []any, error) {
	if ctx.Value(workflowMigrationKey{}) != nil || !workflowClockSQL.MatchString(query) {
		return query, args, nil
	}
	verb := strings.ToUpper(strings.Fields(query)[0])
	switch verb {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "WITH":
	default:
		return "", nil, fmt.Errorf("loomtest: cannot bind workflow clock in %s statement", verb)
	}
	param := "$" + strconv.Itoa(len(args)+1)
	at := q.clock.Now().UTC().Truncate(time.Microsecond)
	var value any = at
	if q.sqlite {
		value = at.UnixMicro()
	} else {
		param += "::timestamptz"
	}
	query = workflowClockSQL.ReplaceAllStringFunc(query, func(string) string { return param })
	bound := make([]any, len(args)+1)
	copy(bound, args)
	bound[len(args)] = value
	return query, bound, nil
}

func (q workflowTestSQL) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	query, args, err := q.bind(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return q.db.Query(ctx, query, args...)
}

func (q workflowTestSQL) QueryRow(ctx context.Context, query string, args ...any) ScanRow {
	query, args, err := q.bind(ctx, query, args)
	if err != nil {
		return workflowTestErrRow{err}
	}
	return q.db.QueryRow(ctx, query, args...)
}

type workflowTestErrRow struct{ err error }

func (r workflowTestErrRow) Scan(...any) error { return r.err }

func (q workflowTestSQL) Exec(ctx context.Context, query string, args ...any) (CommandTag, error) {
	query, args, err := q.bind(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return q.db.Exec(ctx, query, args...)
}

type workflowTestStorage struct {
	workflowTestSQL
	store Storage
}

func (s *workflowTestStorage) Begin(ctx context.Context) (Tx, error) {
	return s.wrapTx(s.store.Begin(ctx))
}

func (s *workflowTestStorage) Acquire(ctx context.Context) (Conn, error) {
	conn, err := s.store.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	return &workflowTestConn{workflowTestSQL{conn, s.clock, s.sqlite}, conn}, nil
}

type workflowTestConn struct {
	workflowTestSQL
	conn Conn
}

func (c *workflowTestConn) Release()        { c.conn.Release() }
func (c *workflowTestConn) Conn() *pgx.Conn { return c.conn.Conn() }

type workflowTestTx struct {
	workflowTestSQL
	tx Tx
}

func (q workflowTestSQL) wrapTx(tx Tx, err error) (Tx, error) {
	if err != nil {
		return nil, err
	}
	return &workflowTestTx{workflowTestSQL{tx, q.clock, q.sqlite}, tx}, nil
}

func (t *workflowTestTx) Begin(ctx context.Context) (Tx, error) {
	return t.wrapTx(t.tx.Begin(ctx))
}

func (t *workflowTestTx) Commit(ctx context.Context) error   { return t.tx.Commit(ctx) }
func (t *workflowTestTx) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }
func (t *workflowTestTx) Closed() bool                       { return t.tx.Closed() }

func (t *workflowTestTx) CopyFrom(ctx context.Context, table pgx.Identifier, cols []string, rows pgx.CopyFromSource) (int64, error) {
	return t.tx.CopyFrom(ctx, table, cols, rows)
}
