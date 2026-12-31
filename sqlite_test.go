package loom

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

// TestSQLiteOpensDurably is acceptance check 6: every connection the
// SQLite store opens must read back journal_mode=wal (durable across a
// crash: committed writes survive in the WAL, replayed into the main
// file on the next checkpoint) and synchronous=FULL (fsync'd before a
// commit returns, not just handed to the OS) — SQLite reports FULL back
// as the integer 2, which PRAGMA synchronous's own documentation gives
// as that pragma's encoding of the FULL level, not a looser readback.
func TestSQLiteOpensDurably(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loom.db")
	db, err := openSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(5)

	ctx := context.Background()
	// Conn pulls a fresh connection each time up to MaxOpenConns; opening
	// several without releasing any proves the DSN's pragmas apply to
	// every connection the pool opens, not just the first.
	var conns []*struct {
		journalMode, synchronous string
	}
	for i := 0; i < 5; i++ {
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })

		var jm, sync string
		if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&jm); err != nil {
			t.Fatal(err)
		}
		if err := conn.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&sync); err != nil {
			t.Fatal(err)
		}
		conns = append(conns, &struct{ journalMode, synchronous string }{jm, sync})
	}

	for i, c := range conns {
		if c.journalMode != "wal" {
			t.Errorf("connection %d: journal_mode = %q, want wal", i, c.journalMode)
		}
		if c.synchronous != "2" {
			t.Errorf("connection %d: synchronous = %q, want 2 (FULL)", i, c.synchronous)
		}
	}
}

// A statement that stays compiled answers as one that is compiled each time, for any number of
// callers and on each connection.
func TestSQLiteKeptStatements(t *testing.T) {
	db, err := openSQLite(filepath.Join(t.TempDir(), "loom.db"))
	if err != nil {
		t.Fatal(err)
	}
	s := &sqliteStorage{db: db}
	defer db.Close()
	ctx, plain := withSQLiteKept(t.Context()), t.Context()
	if _, err := s.Exec(plain, `CREATE TABLE kept (id INTEGER PRIMARY KEY, n INTEGER NOT NULL UNIQUE, at timestamp)`); err != nil {
		t.Fatal(err)
	}
	const insert, bump = `INSERT INTO kept (id, n) VALUES ($1, $2)`, `UPDATE kept SET n = n + 100, at = now() WHERE id = $1 RETURNING n`
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Go(func() {
			if tag, err := s.Exec(ctx, insert, i, i); err != nil || tag.RowsAffected() != 1 {
				t.Errorf("insert %d: %v, %v", i, tag, err)
			}
			for turn := 1; turn <= 2; turn++ {
				var n int
				if err := s.QueryRow(ctx, bump, i).Scan(&n); err != nil || n != i+100*turn {
					t.Errorf("update %d: %d, %v", i, n, err)
				}
			}
		})
	}
	wg.Wait()

	both := func(what string, do func(ctx context.Context) error) error {
		t.Helper()
		want, got := do(plain), do(ctx)
		if want == nil || got == nil || want.Error() != got.Error() {
			t.Errorf("%s: %v, and kept %v", what, want, got)
		}
		return got
	}
	if err := both("no row", func(ctx context.Context) error {
		return s.QueryRow(ctx, bump, 99).Scan(new(int))
	}); !errors.Is(err, ErrNoRows) {
		t.Error(err)
	}
	both("a conflict", func(ctx context.Context) error {
		_, err := s.Exec(ctx, insert, 50, 200)
		return err
	})
	both("a wrong statement", func(ctx context.Context) error {
		_, err := s.Exec(ctx, `UPDATE nowhere SET n = 1`)
		return err
	})
	ended, end := context.WithCancel(plain)
	end()
	both("after the end", func(ctx context.Context) error {
		if ctx != plain {
			ctx = withSQLiteKept(ended)
		} else {
			ctx = ended
		}
		return s.QueryRow(ctx, bump, 1).Scan(new(int))
	})

	// None is left open in a way that keeps others from writing, and the schema may change.
	if _, err := s.Exec(plain, `ALTER TABLE kept ADD COLUMN more TEXT`); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := s.QueryRow(ctx, bump, 1).Scan(&n); err != nil || n != 301 {
		t.Errorf("after the schema changed: %d, %v", n, err)
	}
	kept := 0
	s.kept.Range(func(any, any) bool { kept++; return true })
	if kept != 2 {
		t.Errorf("%d statements are kept", kept)
	}
}

// Timers have few such statements, however many lanes they are in.
func TestSQLiteKeepsFewTimerStatements(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.Postgres() {
			t.Skip("SQLite's")
		}
		c := openTimerTest(t, timerConfig(store), faultschedule.NewClock(timerTestStart))
		timerBacklogOf(t, c, 60, 60, timerTestStart.Add(-time.Hour))
		timersOf(t, c, 4).untilIdle()
		if n := countResource(t, c, `SELECT count(*) FROM loom_timers`); n > 0 {
			t.Fatalf("%d timers are left", n)
		}
		db := c.db
		if test, ok := db.(*workflowTestStorage); ok {
			db = test.store
		}
		kept := 0
		db.(*sqliteStorage).kept.Range(func(any, any) bool { kept++; return true })
		if kept == 0 || kept > 3 {
			t.Errorf("%d statements are kept after 60 timers in 60 lanes", kept)
		}
	})
}
