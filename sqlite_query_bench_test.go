package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Run with: go test . -run '^$' -bench 'SQLiteDocument|DocumentQuerySQL' -benchmem
// Setup uses a single transaction and fixed timestamps. Timed iterations
// contain only public reads (including SQL generation, execution, and scan).
func BenchmarkSQLiteDocumentQueries(b *testing.B) {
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
	var pairs []string
	for _, f := range fields {
		pairs = append(pairs, fmt.Sprintf("'%s', data->'%s'", f, f))
	}
	before := strings.Replace(base, "updated_at, data FROM", "updated_at, "+sqliteObjectSQL(pairs)+" FROM", 1)
	q.Fields = fields
	after, _, err := docsListSQLForStore("loom_entities", "entity_type", "Summary", c.reg.Service, q, true)
	if err != nil {
		b.Fatal(err)
	}
	for _, shape := range []struct{ name, sql string }{{"before_limit", before}, {"after_limit", after}} {
		b.Run("projection_shape/"+shape.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rows, err := c.scanRows(ctx, shape.sql, args)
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
