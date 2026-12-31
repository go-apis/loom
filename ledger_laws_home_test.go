package loom

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// lawHome is a store in which one case after the other finds ledgers of its own.
type lawHome struct {
	t     testing.TB
	pool  *pgxpool.Pool // nil for SQLite
	dir   string        // of the SQLite files
	files int
	cases int
	plain *lawClient
	calls *lawPlain
}

// lawClient is a client in a process of its own.
type lawClient struct {
	*lawProcess
	c     *Client
	clock *faultschedule.Clock
}

// lawStart is when the clocks begin. They hold 292 years to either side of it.
var lawStart = time.Date(2050, 1, 1, 0, 0, 0, 0, time.UTC)

func newLawHome(t testing.TB, store string) *lawHome {
	h := &lawHome{t: t}
	if store == "postgres" {
		h.pool = checkpointPG(t, &lawTracer{end: func(conns ...*pgx.Conn) { h.end(conns...) }})
	} else {
		h.dir = t.TempDir()
	}
	h.plain = h.open(lawPlainRegistry(), h.path("plain"), nil)
	// It says no dates, and an idempotency key is kept by the time of the store itself.
	h.plain.c.db = h.plain.store()
	h.migrate(h.plain.c)
	h.calls = &lawPlain{c: h.plain.c, forgets: h.pool == nil}
	h.nextPlain()
	for _, what := range []string{"add", "planned", "delete"} { // what a client sends only the first time
		if says, err := h.calls.call(t.Context(), &ledgerlaws.Plain{What: what, ID: 9, Amount: 1}); err != nil {
			t.Fatalf("%s: %s, %v", what, says, err)
		}
	}
	return h
}

func (h *lawHome) path(name string) string { return filepath.Join(h.dir, name+".db") }

func (h *lawHome) migrate(c *Client) {
	h.t.Helper()
	if err := c.Migrate(h.t.Context()); err != nil {
		h.t.Fatal(err)
	}
}

func (h *lawHome) nextPlain() {
	h.calls.space, h.calls.added, h.calls.known = h.calls.space+1, map[int]int{}, map[int]bool{}
}

// open starts a client that sends its statements when the turns let it. Its own times, and those of its statements, are those of its clock.
func (h *lawHome) open(reg *Registry, path string, turns *lawTurns) *lawClient {
	h.t.Helper()
	p := &lawClient{lawProcess: &lawProcess{}, clock: faultschedule.NewClock(lawStart)}
	cfg := Config{Registry: reg, DB: h.pool, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if h.pool == nil {
		cfg.SQLitePath = path
	}
	var err error
	if p.c, err = New(cfg); err != nil {
		h.t.Fatal(err)
	}
	store := p.c.db
	if h.pool == nil {
		// Nobody waits for a lock in SQLite: lawConn does. A process dies here and the machine does not, so nothing has to reach the disk.
		dsn := strings.NewReplacer("_busy_timeout=5000", "_busy_timeout=0", "_synchronous=FULL", "_synchronous=OFF").Replace(sqliteDSN(path))
		if strings.Contains(dsn, "=5000") || strings.Contains(dsn, "=FULL") {
			h.t.Fatalf("the settings of SQLite are others: %s", dsn)
		}
		plain, err := sql.Open("sqlite", dsn)
		if err != nil {
			h.t.Fatal(err)
		}
		db := sql.OpenDB(&lawConnector{driver: plain.Driver(), dsn: dsn})
		db.SetMaxIdleConns(10)
		h.t.Cleanup(func() { plain.Close(); db.Close() })
		store = &sqliteStorage{db: db}
	}
	p.c.db = &workflowTestStorage{workflowTestSQL{store, p.clock, h.pool == nil}, store}
	p.die = func() {
		if h.pool != nil && turns != nil {
			turns.mu.Lock()
			var conns []*pgx.Conn
			for _, t := range turns.tasks {
				if t.process == p.lawProcess {
					for conn := range t.conns {
						conns = append(conns, conn)
					}
				}
			}
			turns.mu.Unlock()
			h.end(conns...)
		}
	}
	return p
}

func (p *lawClient) store() Storage {
	if test, ok := p.c.db.(*workflowTestStorage); ok {
		return test.store
	}
	return p.c.db
}

// close ends a client. A dead one had no time for that, but its goroutines and files are those of the test.
func (h *lawHome) close(p *lawClient) {
	ctx, cancel := context.WithTimeout(context.Background(), lawLimit)
	defer cancel()
	if err := p.c.Close(ctx); err != nil {
		h.t.Fatalf("close: %v", err)
	}
	if s, ok := p.store().(*sqliteStorage); ok {
		s.db.Close()
	}
}

// end ends connections as if their process had died, and returns when the server has given up what they had begun.
func (h *lawHome) end(conns ...*pgx.Conn) {
	for _, conn := range conns {
		pid := conn.PgConn().PID()
		if _, err := h.pool.Exec(context.Background(), `SELECT pg_terminate_backend($1)`, pid); err != nil {
			h.t.Errorf("end a connection: %v", err)
		}
		for until, there := time.Now().Add(lawLimit), true; there; {
			if err := h.pool.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid=$1)`, pid).Scan(&there); err != nil || time.Now().After(until) {
				h.t.Errorf("still waiting for the server to end a connection: %v", err)
				return
			}
		}
	}
}

func (h *lawHome) waiting() func() (int, error) {
	if h.pool == nil {
		return nil
	}
	return func() (n int, err error) {
		err = h.pool.QueryRow(context.Background(), `SELECT count(DISTINCT l.pid) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
			WHERE NOT l.granted AND a.datname=current_database() AND a.query NOT LIKE '%pg_notify%'`).Scan(&n)
		return n, err
	}
}

func (h *lawHome) sendPlain(call *ledgerlaws.Plain) (says string, sent []string, err error) {
	turns, task := newLawTurns(h.waiting()), &lawTask{process: h.plain.lawProcess}
	hung := turns.run(h.t.Context(), 0, []*lawTask{task}, func(ctx context.Context, _ int) { says, err = h.calls.call(ctx, call) })
	return says, task.sent, errors.Join(err, hung)
}
