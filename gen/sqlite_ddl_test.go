package gen_test

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/sdl"
)

// TestSQLiteRefusesWhatItCannotDo proves that a SQLite-targeted generate
// refuses, at generate time, a declared index naming a jsonb-backed column
// (an array, map, named type, file, or bytes field) — the GIN/containment
// index that column would want to be useful on Postgres has no SQLite
// equivalent — instead of writing a tables_gen.sql Migrate would later
// fail (or silently misbehave) on at run time.
func TestSQLiteRefusesWhatItCannotDo(t *testing.T) {
	src := `
service s

entity WorkItem @table {
  tags: [string]
  index (tags)
}
`
	s, err := sdl.Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	_, err = gen.Generate(s, gen.Config{Dir: dir, Package: "s", Module: "example.com/s", Target: "sqlite"})
	if err == nil {
		t.Fatal("want an error refusing the jsonb-backed index, got none")
	}
	for _, want := range []string{"loom_t_s_work_item", "idx_work_item_tags", "jsonb"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err.Error(), want)
		}
	}
	// generate wrote nothing — the refusal happens before any file hits
	// disk, so there is no half-written tables_gen.sql lying around.
	if _, statErr := os.Stat(filepath.Join(dir, "loomgen", "tables_gen.sql")); !os.IsNotExist(statErr) {
		t.Fatalf("tables_gen.sql should not exist, stat: %v", statErr)
	}

	// the same schema, targeting Postgres (the default), is untouched —
	// the refusal is SQLite-specific, not a blanket rule against indexing
	// a jsonb column.
	if _, err := gen.Generate(s, gen.Config{Dir: t.TempDir(), Package: "s", Module: "example.com/s"}); err != nil {
		t.Fatalf("postgres target should not refuse this schema: %v", err)
	}
}

// TestSQLiteDDLRunsOnThePureGoDriver proves that, for a plain
// (non-jsonb) indexed @table entity, a SQLite-targeted generate's
// tables_gen.sql is executable as-is against modernc.org/sqlite — no
// jsonb or GIN syntax, and no CONCURRENTLY, which SQLite's parser
// rejects outright.
func TestSQLiteDDLRunsOnThePureGoDriver(t *testing.T) {
	src := `
service s

entity WorkItem @table {
  org_id: uuid
  status: string
  index (org_id)
}
`
	s, err := sdl.Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if _, err := gen.Generate(s, gen.Config{Dir: dir, Package: "s", Module: "example.com/s", Target: "sqlite"}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "loomgen", "tables_gen.sql"))
	if err != nil {
		t.Fatal(err)
	}
	sqlText := string(raw)
	for _, bad := range []string{"jsonb", "GIN", "CONCURRENTLY"} {
		if strings.Contains(sqlText, bad) {
			t.Errorf("tables_gen.sql contains %q, which SQLite does not want:\n%s", bad, sqlText)
		}
	}

	db, err := sql.Open("sqlite", filepath.Join(dir, "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	// strip every "--" comment first, across the whole file, so a
	// semicolon inside the generated header's prose (there is one) never
	// looks like a statement boundary; only then split on the semicolons
	// that actually end a CREATE TABLE/INDEX statement.
	for _, stmt := range strings.Split(stripSQLComments(sqlText), ";") {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		if _, err := db.ExecContext(ctx, stmt+";"); err != nil {
			t.Fatalf("exec %q: %v", stmt, err)
		}
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO loom_t_s_work_item (service, namespace, id, org_id, status, updated_at) VALUES ('s', 'ns', '11111111-1111-1111-1111-111111111111', 'o1', 'open', 0)`); err != nil {
		t.Fatalf("insert into generated table: %v", err)
	}
	var status string
	if err := db.QueryRowContext(ctx, `SELECT status FROM loom_t_s_work_item WHERE org_id = 'o1'`).Scan(&status); err != nil {
		t.Fatalf("select via generated index's column: %v", err)
	}
	if status != "open" {
		t.Fatalf("got status %q, want open", status)
	}
}

// stripSQLComments drops every "--" line comment from s, line by line —
// just enough to tell a statement chunk apart from one that is only the
// generated header's comment block.
func stripSQLComments(s string) string {
	var b strings.Builder
	for _, line := range strings.Split(s, "\n") {
		if i := strings.Index(line, "--"); i >= 0 {
			line = line[:i]
		}
		b.WriteString(line)
		b.WriteString("\n")
	}
	return b.String()
}
