package loom

import (
	"testing"

	"github.com/google/uuid"
)

// pg_locks covers every database on a server. A same-named service elsewhere
// must never supply the PID or query text for this database's diagnostics.
func TestLogLockHolderDatabase(t *testing.T) {
	ctx := t.Context()
	name := uuid.NewString()
	var clients []*Client
	var pids []int
	for range 2 {
		db := checkpointPG(t, nil)
		c, err := New(Config{DB: db, Registry: &Registry{Service: name}})
		if err != nil {
			t.Fatal(err)
		}
		tx, err := db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('loom_log_' || $1))`, name); err != nil {
			t.Fatal(err)
		}
		clients = append(clients, c)
		pids = append(pids, int(tx.Conn().PgConn().PID()))
	}
	for i, c := range clients {
		if got := c.logLockHolder().PID; got != pids[i] {
			t.Fatalf("database %d reported PID %d, want %d", i, got, pids[i])
		}
	}
}
