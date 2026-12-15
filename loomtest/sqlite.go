package loomtest

import (
	"path/filepath"
	"testing"
)

// SQLitePath gives a test a fresh SQLite file of its own, in a directory
// the test framework removes when the test ends — the single-process
// counterpart to Postgres, with no server to reach or database to drop.
//
//	cli, _ := loom.New(loom.Config{SQLitePath: loomtest.SQLitePath(t), Registry: NewRegistry()})
//	_ = cli.Migrate(ctx)
func SQLitePath(t testing.TB) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "loom.db")
}
