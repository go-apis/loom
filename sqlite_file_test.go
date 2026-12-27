package loom

import (
	"path/filepath"
	"testing"
)

// TestSQLiteFileOfDSN: a replay looks at the file that a client would open.
func TestSQLiteFileOfDSN(t *testing.T) {
	dir := t.TempDir()
	for _, path := range []string{
		filepath.Join(dir, "plain.db"), filepath.Join(dir, "a b%20c.db"), filepath.Join(dir, "100%.db"),
		filepath.Join(dir, "cut#off.db"), "file:" + filepath.Join(dir, "uri.db") + "?mode=rw", "file://" + filepath.Join(dir, "host.db") + "?mode=rw",
	} {
		if len(path) > 5 && path[:5] == "file:" { // mode=rw opens only a file that is there
			made, err := openSQLite(sqliteFile(path))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := made.Exec(`CREATE TABLE made (id text)`); err != nil {
				t.Fatal(err)
			}
			made.Close()
		}
		db, err := openSQLite(path)
		if err != nil {
			t.Fatal(err)
		}
		var opened string
		if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&opened); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if got := sqliteFile(sqliteDSN(path)); got != opened {
			t.Errorf("%s: taken for %s, and SQLite opened %s", path, got, opened)
		}
		db.Close()
	}
}
