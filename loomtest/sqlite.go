package loomtest

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// SQLitePath gives a test a fresh SQLite file of its own, in a directory
// the test framework removes when the test ends — the single-process
// counterpart to Postgres, with no server to reach or database to drop.
//
//	cli, _ := loom.New(loom.Config{SQLitePath: loomtest.SQLitePath(t), Registry: NewRegistry()})
//	_ = cli.Migrate(ctx)
//
// A client started on the test's context may still write as the test ends,
// and a file it creates while the directory is removed would fail the test.
// So the removal is tried again until the client has stopped.
func SQLitePath(t testing.TB) string {
	t.Helper()
	dir := t.TempDir()
	t.Cleanup(func() { // before the framework's own, which tries only once
		for end := time.Now().Add(10 * time.Second); os.RemoveAll(dir) != nil && time.Now().Before(end); {
			time.Sleep(10 * time.Millisecond)
		}
	})
	return filepath.Join(dir, "loom.db")
}
