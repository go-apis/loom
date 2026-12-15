package loom

import (
	"context"
	"path/filepath"
	"testing"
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
