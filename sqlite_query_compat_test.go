package loom

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

func sqliteReviewClient(t *testing.T) *Client {
	t.Helper()
	reg := &Registry{Service: "sqlite_review", Projections: []*ProjectionDef{{Name: "summaries", Entity: "Summary"}}}
	c, err := New(Config{SQLitePath: filepath.Join(t.TempDir(), "review.db"), Registry: reg, Generation: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.db.(*sqliteStorage).db.Close() })
	ctx := context.Background()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for i, name := range []string{"Alpha", "Beta", "Gamma"} {
		raw, _ := json.Marshal(map[string]any{"name": name, "amount": i + 1})
		if _, err := c.db.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,updated_at,data)VALUES($1,'ns','Summary',$2,$3,$4)`, reg.Service, uuid.New(), time.Unix(int64(100+i), 0).UTC(), raw); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

func TestSQLiteReviewLikeFilter(t *testing.T) {
	c := sqliteReviewClient(t)
	rows, err := c.QueryEntities(context.Background(), "Summary", Query{Namespace: "ns", Filters: []Filter{{Field: "name", Op: "like", Value: "alp"}}})
	if err != nil {
		t.Fatalf("public like filter failed: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("like matches=%d, want 1", len(rows))
	}
}

func TestSQLiteReviewFieldsSelection(t *testing.T) {
	c := sqliteReviewClient(t)
	rows, err := c.QueryEntities(context.Background(), "Summary", Query{Namespace: "ns", Fields: []string{"name"}})
	if err != nil {
		t.Fatalf("public field selection failed: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("rows=%d", len(rows))
	}
}

func TestSQLiteReviewTimestampPagination(t *testing.T) {
	c := sqliteReviewClient(t)
	first, err := c.QueryEntities(context.Background(), "Summary", Query{Namespace: "ns", Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 1 {
		t.Fatalf("first page=%v", first)
	}
	cursor, err := first[0].Cursor("")
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.QueryEntities(context.Background(), "Summary", Query{Namespace: "ns", Limit: 1, After: &cursor})
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 1 {
		t.Fatalf("second page=%v", second)
	}
	if second[0].ID == first[0].ID {
		t.Fatalf("second page repeated first row: id=%s, first updated=%v, cursor=%q", second[0].ID, first[0].UpdatedAt, cursor.Value)
	}
}

func TestSQLiteReviewConstraintClassification(t *testing.T) {
	c := sqliteReviewClient(t)
	if _, err := c.db.Exec(context.Background(), `CREATE TABLE constraint_probe(id INTEGER PRIMARY KEY, required TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	_, err := c.db.Exec(context.Background(), `INSERT INTO constraint_probe(id,required)VALUES(1,NULL)`)
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || pg.Code != "23502" {
		t.Fatalf("NOT NULL mapped to %v; want SQLSTATE 23502", err)
	}
}
