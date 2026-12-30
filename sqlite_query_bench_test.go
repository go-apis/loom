package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sqlitedialect "github.com/go-apis/loom/internal/sqlite"
	"github.com/google/uuid"
)

func sqliteDocumentFixture(b *testing.B) (*Client, []string) {
	b.Helper()
	ctx := context.Background()
	c, err := New(Config{SQLitePath: filepath.Join(b.TempDir(), "bench.db"), Registry: &Registry{Service: "query_bench", Projections: []*ProjectionDef{{Name: "summaries", Entity: "Summary"}}}, Generation: -1})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = c.db.(*sqliteStorage).db.Close() })
	if err := c.Migrate(ctx); err != nil {
		b.Fatal(err)
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var fields []string
	for j := 0; j < 151; j++ {
		fields = append(fields, fmt.Sprintf("f%03d", j))
	}
	for i := 0; i < 1000; i++ {
		name := "Alpha"
		if i%2 == 0 {
			name = "École"
		}
		doc := map[string]any{"name": name, "rank": i}
		for _, field := range fields {
			doc[field] = i
		}
		raw, _ := json.Marshal(doc)
		_, err := tx.Exec(ctx, `INSERT INTO loom_entities(service,namespace,entity_type,id,updated_at,data) VALUES('query_bench','ns','Summary',$1,$2,$3)`, fmt.Sprintf("00000000-0000-0000-0000-%012d", i+1), time.Unix(int64(100+i/2), 123456000).UTC(), raw)
		if err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		b.Fatal(err)
	}
	return c, fields
}

// Run with: go test . -run '^$' -bench 'SQLiteDocument|DocumentQuerySQL' -benchmem
// Setup uses a single transaction and fixed timestamps. Timed iterations
// contain only public reads (including SQL generation, execution, and scan).
func BenchmarkSQLiteDocumentQueries(b *testing.B) {
	ctx := b.Context()
	c, fields := sqliteDocumentFixture(b)
	first, err := c.QueryEntities(ctx, "Summary", Query{Namespace: "ns", Limit: 25})
	if err != nil {
		b.Fatal(err)
	}
	cursor, err := first[len(first)-1].Cursor("")
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		q    Query
	}{
		{"newest", Query{Namespace: "ns", Limit: 25}},
		{"timestamp_page", Query{Namespace: "ns", Limit: 25, After: &cursor}},
		{"custom_text_order", Query{Namespace: "ns", Limit: 25, OrderBy: "rank"}},
		{"one_field", Query{Namespace: "ns", Limit: 25, Fields: []string{"name"}}},
		{"wide_fields", Query{Namespace: "ns", Limit: 25, Fields: fields}},
		{"unicode_like", Query{Namespace: "ns", Limit: 25, Filters: []Filter{{Field: "name", Op: "like", Value: "école"}}}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rows, err := c.QueryEntities(ctx, "Summary", tc.q)
				if err != nil {
					b.Fatal(err)
				}
				if len(rows) != 25 {
					b.Fatalf("rows=%d", len(rows))
				}
			}
		})
	}
	// Compare the two valid projection shapes on the same fixture, with
	// both SQL statements prebuilt. This isolates materialization from SQL
	// generation and avoids comparing a working query to the old failures.
	q := Query{Namespace: "ns", Limit: 25}
	base, args, err := docsListSQLForStore("loom_entities", "entity_type", "Summary", c.reg.Service, q, true)
	if err != nil {
		b.Fatal(err)
	}
	doc, err := documentSelectionSQL(fields, true)
	if err != nil {
		b.Fatal(err)
	}
	before := strings.Replace(base, "updated_at, data FROM", "updated_at, "+doc+" FROM", 1)
	q.Fields = fields
	after, _, err := docsListSQLForStore("loom_entities", "entity_type", "Summary", c.reg.Service, q, true)
	if err != nil {
		b.Fatal(err)
	}
	for _, shape := range []struct{ name, sql string }{{"before_limit", before}, {"after_limit", after}} {
		b.Run("projection_shape/"+shape.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rows, err := c.scanRows(ctx, c.db, shape.sql, args)
				if err != nil {
					b.Fatal(err)
				}
				if len(rows) != 25 {
					b.Fatalf("rows=%d", len(rows))
				}
			}
		})
	}
}

func BenchmarkDocumentQuerySQL(b *testing.B) {
	var fields []string
	for i := 0; i < 151; i++ {
		fields = append(fields, fmt.Sprintf("f%03d", i))
	}
	for _, sqlite := range []bool{false, true} {
		for _, wide := range []bool{false, true} {
			b.Run(fmt.Sprintf("sqlite=%t/wide=%t", sqlite, wide), func(b *testing.B) {
				q := Query{Namespace: "ns", Limit: 25, After: &Cursor{Value: "2026-01-01T00:00:00.123456Z", ID: "00000000-0000-0000-0000-000000000001"}}
				if wide {
					q.Fields = fields
				}
				b.ReportAllocs()
				for b.Loop() {
					_, _, err := docsListSQLForStore("loom_entities", "entity_type", "Summary", "bench", q, sqlite)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkSQLiteListIndex measures SQLiteListIndexes on a disposable DB. Compare both the read benefit and the additional
// cost to maintain the timestamp key. Updates use one open transaction to
// isolate index maintenance from WAL sync; no changes survive the benchmark.
func BenchmarkSQLiteListIndex(b *testing.B) {
	for _, indexed := range []bool{false, true} {
		b.Run(fmt.Sprintf("indexed=%t", indexed), func(b *testing.B) {
			c, _ := sqliteDocumentFixture(b)
			ctx := b.Context()
			if indexed {
				if _, err := c.db.Exec(ctx, sqlitedialect.ListIndexDDL); err != nil {
					b.Fatal(err)
				}
			}
			q := Query{Namespace: "ns", Limit: 25}
			rows, err := c.QueryEntities(ctx, "Summary", q)
			if err != nil || len(rows) != 25 {
				b.Fatalf("first page: %d rows, %v", len(rows), err)
			}
			cursor, err := rows[24].Cursor("")
			if err != nil {
				b.Fatal(err)
			}
			for _, name := range []string{"first", "next"} {
				b.Run(name, func(b *testing.B) {
					page := q
					start := 1000
					if name == "next" {
						page.After = &cursor
						start -= page.Limit
					}
					want := fmt.Sprintf("00000000-0000-0000-0000-%012d", start)
					b.ReportAllocs()
					for b.Loop() {
						got, err := c.QueryEntities(ctx, "Summary", page)
						if err != nil || len(got) != page.Limit || got[0].ID != want {
							b.Fatalf("page: %d rows, want first id %s, %v", len(got), want, err)
						}
					}
				})
			}
			b.Run("update", func(b *testing.B) {
				tx, err := c.db.Begin(ctx)
				if err != nil {
					b.Fatal(err)
				}
				defer tx.Rollback(ctx)
				var ids [1000]string
				for i := range ids {
					ids[i] = fmt.Sprintf("00000000-0000-0000-0000-%012d", i+1)
				}
				i := 0
				b.ReportAllocs()
				for b.Loop() {
					tag, err := tx.Exec(ctx, `UPDATE loom_entities SET updated_at=$1 WHERE service='query_bench' AND namespace='ns' AND entity_type='Summary' AND id=$2`, time.Unix(1000+int64(i), 0).UTC(), ids[i%len(ids)])
					if err != nil || tag.RowsAffected() != 1 {
						b.Fatalf("update: %v, %v", tag, err)
					}
					i++
				}
			})
		})
	}
}

// BenchmarkSQLiteEntityPage compares both public APIs including decoding
// the same 100 distinct wide documents. Fixture creation is untimed.
func BenchmarkSQLiteEntityPage(b *testing.B) {
	c, _ := sqliteDocumentFixture(b)
	c.reg.Projections[0] = summaryProjection()
	ids := make([]uuid.UUID, 100)
	for i := range ids {
		ids[i] = uuid.MustParse(fmt.Sprintf("00000000-0000-0000-0000-%012d", i+1))
	}
	b.Run("individual", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			for _, id := range ids {
				state, err := c.Entity(b.Context(), "Summary", "ns", id)
				if err != nil || state == nil || state.(*batchSummary).Name == "" {
					b.Fatal(state, err)
				}
			}
		}
	})
	b.Run("batch", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			states, err := c.Entities(b.Context(), "Summary", "ns", ids)
			if err != nil || len(states) != len(ids) {
				b.Fatal(len(states), err)
			}
			for _, id := range ids {
				if states[id].(*batchSummary).Name == "" {
					b.Fatal(id)
				}
			}
		}
	})
}
