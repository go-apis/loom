package loom

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/jackc/pgx/v5"
)

// NewWorkflowTestClient is the internal bridge for loomtest's manually polled
// workflow claimants. The required clock type is internal to Loom. The client
// uses the configured store and must never start background runners.
func NewWorkflowTestClient(cfg Config, clock *faultschedule.Clock) (*Client, func(context.Context, int) (int, error), func() error, error) {
	if clock == nil {
		return nil, nil, nil, fmt.Errorf("loom: workflow test client requires a fault schedule clock")
	}
	c, err := New(cfg)
	if err != nil {
		return nil, nil, nil, err
	}
	store := c.db
	c.db = &workflowTestStorage{workflowTestSQL{store, clock, c.pool == nil}, store}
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
		return nil // PostgreSQL pools belong to the caller.
	})
	return c, poll, closeStore, nil
}

// workflowNow is used for values computed in Go that share the workflow
// store's time domain, such as the SQLite lease token and event timestamp.
func (c *Client) workflowNow() time.Time {
	if test, ok := c.db.(*workflowTestStorage); ok {
		return test.clock.Now().UTC().Truncate(time.Microsecond)
	}
	return nowUTC()
}

// Only fixture clients wrap SQL. Bind time once per statement, including
// writes in the real transaction, so a later settlement sees clock advances
// made while the claimant was paused. These are Loom's standard clock
// expressions in runtime DML. Schema defaults and database functions keep
// their native clock. Keep the SQL parameterized on both engines.
type workflowTestSQL struct {
	db     dbConn
	clock  *faultschedule.Clock
	sqlite bool
}

func (q workflowTestSQL) bind(query string, args []any) (string, []any) {
	if !strings.Contains(query, "now()") && !strings.Contains(query, "clock_timestamp()") {
		return query, args
	}
	words := strings.FieldsSeq(query)
	var verb string
	for word := range words {
		verb = word
		break
	}
	switch verb {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "WITH":
	default:
		return query, args
	}
	param := "$" + strconv.Itoa(len(args)+1)
	at := q.clock.Now().UTC().Truncate(time.Microsecond)
	var value any = at
	if q.sqlite {
		value = at.UnixMicro()
	} else {
		param += "::timestamptz"
	}
	query = strings.NewReplacer("clock_timestamp()", param, "now()", param).Replace(query)
	bound := make([]any, len(args)+1)
	copy(bound, args)
	bound[len(args)] = value
	return query, bound
}

func (q workflowTestSQL) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	query, args = q.bind(query, args)
	return q.db.Query(ctx, query, args...)
}

func (q workflowTestSQL) QueryRow(ctx context.Context, query string, args ...any) ScanRow {
	query, args = q.bind(query, args)
	return q.db.QueryRow(ctx, query, args...)
}

func (q workflowTestSQL) Exec(ctx context.Context, query string, args ...any) (CommandTag, error) {
	query, args = q.bind(query, args)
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
