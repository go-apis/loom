package sqlite

import (
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestDialectSQLite(t *testing.T) {
	for _, tc := range []struct{ src, want string }{
		{"SELECT LEAST($2::int,$1) FOR UPDATE SKIP LOCKED", "SELECT MIN(?2,?1)"},
		{"SELECT trusted FROM b WHERE service=$1 FOR SHARE", "SELECT trusted FROM b WHERE service=?1"},
		{"SELECT 1 FROM b WHERE id=$1 FOR KEY SHARE", "SELECT 1 FROM b WHERE id=?1"},
		{"SELECT 1 FROM b WHERE id=$1 FOR NO KEY UPDATE", "SELECT 1 FROM b WHERE id=?1"},
		{"LOCK TABLE loom_delivery_versions IN EXCLUSIVE MODE", "SELECT 1"},
		{"SELECT make_interval(secs => $1::float8)", "SELECT CAST(ROUND((?1) * 1000000) AS INTEGER)"},
		{"SELECT interval '1 microsecond', interval '1 second', interval '1 minute'", "SELECT 1, 1000000, 60000000"},
		{"SELECT pg_try_advisory_xact_lock(hashtext($1)), pg_advisory_unlock(hashtext($1))", "SELECT 1, 1"},
		{"SELECT to_regclass('loom_events')", "SELECT (SELECT 1 FROM sqlite_master WHERE type='table' AND name='loom_events')"},
		{"SELECT strpos(scope, '/')", "SELECT instr(scope, '/')"},
		{"CREATE INDEX CONCURRENTLY idx ON t (id)", "CREATE INDEX  idx ON t (id)"},
	} {
		if got := Rewrite(tc.src); got != tc.want {
			t.Errorf("Rewrite(%q) = %q, want %q", tc.src, got, tc.want)
		}
		if got := Translate(tc.src); got != tc.want {
			t.Errorf("Translate(%q) = %q, want %q", tc.src, got, tc.want)
		}
	}
	if !strings.Contains(DDL, "global_seq") || !strings.Contains(DDL, "INTEGER PRIMARY KEY AUTOINCREMENT") || !strings.Contains(ListIndexDDL, "INDEX") {
		t.Fatal("missing SQLite schema")
	}
}

func TestSQLiteTranslationReplacement(t *testing.T) {
	// One more distinct query than slots guarantees at least one collision.
	// Concurrent readers must never see the other key's translation.
	type pair struct{ source, want string }
	stmts := make([]pair, len(sqliteTranslations)+1)
	for i := range stmts {
		stmts[i] = pair{fmt.Sprintf("SELECT $1::text LIMIT %d", i), fmt.Sprintf("SELECT ?1 LIMIT %d", i)}
	}
	long := strings.Repeat("x", 5000)
	stmts = append(stmts, pair{"SELECT $1 AS " + long, "SELECT ?1 AS " + long})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for _, s := range stmts {
				if got := Translate(s.source); got != s.want {
					t.Errorf("translated %q as %q, want %q", s.source, got, s.want)
					return
				}
			}
		})
	}
	wg.Wait()
}
