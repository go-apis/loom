package sqlite

import (
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestDialectSQLite(t *testing.T) {
	const src = "SELECT LEAST($2::int,$1) FOR UPDATE SKIP LOCKED"
	const want = "SELECT MIN(?2,?1)"
	if got := Translate(src); got != want || Rewrite(src) != want {
		t.Fatal(got)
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
