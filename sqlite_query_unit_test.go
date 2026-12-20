package loom

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSQLiteDocumentQuerySQL(t *testing.T) {
	cur := Cursor{Value: "2026-01-01T01:00:00.123456+01:00", ID: "boundary"}
	original := cur
	sql, args, err := docsListSQLForStore("loom_entities", "entity_type", "Summary", "svc", Query{Namespace: "ns", After: &cur, Fields: []string{"name"}}, true)
	if err != nil {
		t.Fatal(err)
	}
	at, ok := args[len(args)-2].(time.Time)
	if !ok || at.UTC().Format(time.RFC3339Nano) != "2026-01-01T00:00:00.123456Z" {
		t.Fatalf("cursor not bound as timestamp: %v", args)
	}
	if cur != original {
		t.Fatal("mutated caller's cursor")
	}
	if !strings.HasPrefix(sql, "WITH loom_page AS MATERIALIZED (SELECT id, namespace, updated_at, data FROM") {
		t.Fatalf("page not limited before JSON selection: %s", sql)
	}
	if strings.Index(sql, "LIMIT 100") > strings.Index(sql, "json_set(") {
		t.Fatalf("JSON selected before LIMIT: %s", sql)
	}
	if !strings.HasSuffix(sql, "FROM loom_page ORDER BY updated_at DESC, id DESC") {
		t.Fatalf("outer page lacks order: %s", sql)
	}
	// No selection means no extra page-materialization work. PostgreSQL keeps
	// its exact existing predicate/parameter shape and string cursor binding.
	for _, sqlite := range []bool{false, true} {
		sql, args, err = docsListSQLForStore("loom_entities", "entity_type", "Summary", "svc", Query{AllNamespaces: true, After: &cur}, sqlite)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(sql, "loom_page") || strings.Contains(sql, "namespace=$") {
			t.Fatalf("bad whole-doc/all-namespace query: %s", sql)
		}
		if !sqlite && !reflect.DeepEqual(args, []any{"svc", "Summary", cur.Value, cur.ID}) {
			t.Fatalf("changed PG cursor arguments: %v", args)
		}
	}
	for _, q := range []Query{{}, {Namespace: "ns", Fields: []string{"bad.field"}}, {Namespace: "ns", OrderBy: "name;DROP"}, {Namespace: "ns", Filters: []Filter{{Field: "bad.field", Op: "like"}}}, {Namespace: "ns", Filters: []Filter{{Field: "name", Op: "unsupported"}}}} {
		if _, _, err := docsListSQLForStore("loom_entities", "entity_type", "Summary", "svc", q, true); err == nil {
			t.Fatalf("accepted invalid query: %+v", q)
		}
	}
}
