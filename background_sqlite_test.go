package loom

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type observedSQLiteStorage struct {
	Storage
	mu       sync.Mutex
	execs    []string
	acquires int
}

func (s *observedSQLiteStorage) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.mu.Lock()
	s.execs = append(s.execs, sql)
	s.mu.Unlock()
	return s.Storage.Exec(ctx, sql, args...)
}
func (s *observedSQLiteStorage) Acquire(ctx context.Context) (Conn, error) {
	s.mu.Lock()
	s.acquires++
	s.mu.Unlock()
	return s.Storage.Acquire(ctx)
}

func TestSQLiteBackgroundStartupAndLocalWatch(t *testing.T) {
	c, err := New(Config{SQLitePath: filepath.Join(t.TempDir(), "watch.db"), Registry: &Registry{Service: "sqlite_watch"}, Generation: -1})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// A failed start must be retryable on SQLite too, without leaving a
	// poisoned readiness barrier or attempting Postgres session machinery.
	if err := c.Start(ctx, 20*time.Millisecond); err == nil {
		t.Fatal("unmigrated Start succeeded")
	}
	if c.started.Load() || !c.newest() {
		t.Fatal("failed SQLite start poisoned client lifecycle")
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	storage := &observedSQLiteStorage{Storage: c.db}
	c.db = storage
	wake, unwatch := c.Watch()
	defer unwatch()
	if err := c.Start(ctx, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(ctx, 20*time.Millisecond); !errors.Is(err, ErrStarted) {
		t.Fatalf("duplicate Start=%v", err)
	}
	select {
	case <-c.beatReady():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !c.newest() {
		t.Fatal("generation-disabled SQLite client did not become ready")
	}
	c.broadcastLog()
	select {
	case <-wake:
	case <-ctx.Done():
		t.Fatal("local Watch did not wake")
	}
	c.notifyLog() // no remote instance exists; do not even launch a notifier.
	c.notifyMu.Lock()
	notifying := c.notifying
	c.notifyMu.Unlock()
	if notifying {
		t.Fatal("SQLite launched the Postgres notifier")
	}
	time.Sleep(50 * time.Millisecond)
	storage.mu.Lock()
	defer storage.mu.Unlock()
	if storage.acquires != 0 {
		t.Fatalf("SQLite started a LISTEN/lease session with no elected runners: %d", storage.acquires)
	}
	for _, sql := range storage.execs {
		if strings.Contains(strings.ToLower(sql), "pg_notify") || strings.Contains(strings.ToUpper(sql), "LISTEN ") {
			t.Fatalf("Postgres-only statement on SQLite: %s", sql)
		}
	}
}
