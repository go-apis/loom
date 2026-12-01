package loom

import (
	"strings"
	"testing"
)

func TestListSQLOmitsUnaskedColumns(t *testing.T) {
	def := &TableDef{
		Name: "loom_t_svc_thing",
		Columns: []TableColumn{
			{Name: "status", Type: "text"},
			{Name: "total_cents", Type: "bigint"},
			{Name: "heavy", Type: "text"},
		},
	}
	base := Query{
		Namespace: "default",
		Filters:   []Filter{{Field: "total_cents", Op: "gte", Value: "10"}},
		OrderBy:   "-total_cents",
		Limit:     20,
	}

	// Fields nil: the whole-row read, byte for byte as before
	whole, args, err := tableListSQL(def, "svc", base)
	if err != nil {
		t.Fatal(err)
	}
	wantWhole := `SELECT id, namespace, updated_at, to_jsonb(t) - 'service' - 'namespace' - 'id' - 'updated_at' FROM loom_t_svc_thing t WHERE service=$1 AND namespace=$2 AND "total_cents" >= $3 ORDER BY "total_cents" DESC NULLS LAST, id DESC LIMIT 20`
	if whole != wantWhole {
		t.Fatalf("whole-row SQL changed:\n got %s\nwant %s", whole, wantWhole)
	}
	if strings.Contains(whole, "OFFSET") {
		t.Fatalf("OFFSET in emitted SQL: %s", whole)
	}
	if len(args) != 3 || args[0] != "svc" || args[1] != "default" || args[2] != "10" {
		t.Fatalf("args: %v", args)
	}
	empty := base
	empty.Fields = []string{}
	if s, _, _ := tableListSQL(def, "svc", empty); s != wantWhole {
		t.Fatalf("empty Fields must read the whole row: %s", s)
	}

	// Fields set: only the asked columns, filters and order on others still work
	asked := base
	asked.Fields = []string{"status"}
	sql, _, err := tableListSQL(def, "svc", asked)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sql, "heavy") || strings.Contains(sql, "to_jsonb(t)") {
		t.Fatalf("unasked column read: %s", sql)
	}
	for _, want := range []string{`jsonb_build_object('status', "status")`, `"total_cents" >= $3`, `ORDER BY "total_cents"`} {
		if !strings.Contains(sql, want) {
			t.Fatalf("missing %s in %s", want, sql)
		}
	}

	// naming heavy puts it in; meta fields are skipped
	asked.Fields = []string{"id", "status", "heavy"}
	sql, _, err = tableListSQL(def, "svc", asked)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sql, `jsonb_build_object('status', "status", 'heavy', "heavy")`) {
		t.Fatalf("named heavy not selected: %s", sql)
	}

	// an unknown field is an error, like an unknown filter field
	asked.Fields = []string{"status", `x"; DROP TABLE t; --`}
	if _, _, err := tableListSQL(def, "svc", asked); err == nil {
		t.Fatal("unknown field accepted")
	}

	// the jsonb-document path: same opt-in
	docs, _, err := docsListSQL("loom_entities", "entity_type", "Thing", "svc", Query{Namespace: "default"})
	if err != nil {
		t.Fatal(err)
	}
	wantDocs := `SELECT id, namespace, updated_at, data FROM loom_entities WHERE service=$1 AND namespace=$2 AND entity_type=$3 ORDER BY updated_at DESC, id DESC LIMIT 100`
	if docs != wantDocs {
		t.Fatalf("whole-doc SQL changed:\n got %s\nwant %s", docs, wantDocs)
	}
	docs, _, err = docsListSQL("loom_entities", "entity_type", "Thing", "svc", Query{Namespace: "default", Fields: []string{"status"}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(docs, `SELECT id, namespace, updated_at, jsonb_build_object('status', data->'status') FROM`) || strings.Contains(docs, "heavy") {
		t.Fatalf("doc fields SQL: %s", docs)
	}
	if _, _, err := docsListSQL("loom_entities", "entity_type", "Thing", "svc", Query{Namespace: "default", Fields: []string{"Bad-Name"}}); err == nil {
		t.Fatal("bad doc field accepted")
	}

	// more than 50 fields chunks under Postgres's 100-argument limit
	pairs := make([]string, 51)
	for i := range pairs {
		pairs[i] = "'a', 1"
	}
	if got := buildObjectSQL(pairs); strings.Count(got, "jsonb_build_object(") != 2 || !strings.Contains(got, ") || jsonb_build_object(") {
		t.Fatalf("chunking: %s", got)
	}
}

// TestListSQLKeysetPagesByCursor covers the shape ADR 0014 introduced:
// no OFFSET ever, ORDER BY always tie-broken by id, and a keyset WHERE
// predicate appears only once Query.After is set — built from the
// boundary row's Cursor, carrying both the order value and its id.
//
// The default order column (updated_at) is never NULL, so its keyset
// predicate is the plain row-value comparison (updated_at, id) <op>
// ($n, $n+1) — no "IS NULL OR" — and its ORDER BY carries no NULLS
// clause. A custom OrderBy column stays on the old NULLS-safe OR form
// unless the caller sets Query.OrderNotNull.
func TestListSQLKeysetPagesByCursor(t *testing.T) {
	def := &TableDef{
		Name: "loom_t_svc_thing",
		Columns: []TableColumn{
			{Name: "total_cents", Type: "bigint"},
		},
	}

	// no After: no keyset predicate, no OFFSET, still tie-broken by id,
	// no NULLS clause since the default order column is NOT NULL
	bare, _, err := tableListSQL(def, "svc", Query{Namespace: "default", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(bare, `ORDER BY updated_at DESC, id DESC LIMIT 10`) {
		t.Fatalf("missing id tie-break: %s", bare)
	}
	if strings.Contains(bare, "OFFSET") {
		t.Fatalf("OFFSET in emitted SQL: %s", bare)
	}

	// After set, default order column: a row-value comparison names the
	// order column and id together, bound by position — not OFFSET, and
	// no "IS NULL OR"
	after := Query{Namespace: "default", Limit: 10, After: &Cursor{Value: "2026-01-01T00:00:00Z", ID: "row-1"}}
	withAfter, args, err := tableListSQL(def, "svc", after)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(withAfter, "OFFSET") {
		t.Fatalf("OFFSET in emitted SQL: %s", withAfter)
	}
	if strings.Contains(withAfter, "IS NULL") {
		t.Fatalf("NOT-NULL order column should carry no IS NULL check: %s", withAfter)
	}
	if !strings.Contains(withAfter, "(updated_at, id) < (") {
		t.Fatalf("missing row-value keyset predicate: %s", withAfter)
	}
	foundValue, foundID := false, false
	for _, a := range args {
		if a == "2026-01-01T00:00:00Z" {
			foundValue = true
		}
		if a == "row-1" {
			foundID = true
		}
	}
	if !foundValue || !foundID {
		t.Fatalf("cursor value/id not bound as args: %v", args)
	}

	// a nullable custom OrderBy column, Query.OrderNotNull unset: still
	// the old NULLS-safe OR form, including the NULL-cursor branch
	nullAfter := Query{Namespace: "default", Limit: 10, OrderBy: "total_cents", After: &Cursor{Null: true, ID: "row-2"}}
	withNullAfter, _, err := tableListSQL(def, "svc", nullAfter)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(withNullAfter, `"total_cents" IS NULL AND id >`) {
		t.Fatalf("missing null-cursor predicate: %s", withNullAfter)
	}

	// an ascending OrderBy flips both comparisons to >, and (unset
	// OrderNotNull) keeps the OR-predicate shape
	asc := Query{Namespace: "default", Limit: 10, OrderBy: "total_cents", After: &Cursor{Value: "5", ID: "row-3"}}
	ascSQL, _, err := tableListSQL(def, "svc", asc)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ascSQL, `"total_cents" IS NULL OR "total_cents" > `) || !strings.Contains(ascSQL, "AND id > ") {
		t.Fatalf("ascending keyset predicate wrong direction or shape: %s", ascSQL)
	}
	if !strings.HasSuffix(ascSQL, `ORDER BY "total_cents" ASC, id ASC LIMIT 10`) {
		t.Fatalf("ascending ORDER BY wrong: %s", ascSQL)
	}

	// OrderNotNull on a custom column switches it to the same row-value
	// comparison as the default order column, and drops the DESC NULLS
	// LAST clause
	notNull := Query{Namespace: "default", Limit: 10, OrderBy: "-total_cents", OrderNotNull: true,
		After: &Cursor{Value: "5", ID: "row-4"}}
	notNullSQL, _, err := tableListSQL(def, "svc", notNull)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(notNullSQL, "IS NULL") {
		t.Fatalf("OrderNotNull column should carry no IS NULL check: %s", notNullSQL)
	}
	if !strings.Contains(notNullSQL, `("total_cents", id) < (`) {
		t.Fatalf("missing row-value keyset predicate: %s", notNullSQL)
	}
	if !strings.HasSuffix(notNullSQL, `ORDER BY "total_cents" DESC, id DESC LIMIT 10`) {
		t.Fatalf("OrderNotNull ORDER BY should carry no NULLS clause: %s", notNullSQL)
	}

	// same shape on the jsonb-document path, default order column
	docsAfter, _, err := docsListSQL("loom_entities", "entity_type", "Thing", "svc",
		Query{Namespace: "default", After: &Cursor{Value: "2026-01-01T00:00:00Z", ID: "row-1"}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(docsAfter, "OFFSET") {
		t.Fatalf("OFFSET in emitted SQL: %s", docsAfter)
	}
	if strings.Contains(docsAfter, "IS NULL") {
		t.Fatalf("NOT-NULL order column should carry no IS NULL check: %s", docsAfter)
	}
	if !strings.Contains(docsAfter, "(updated_at, id) < (") {
		t.Fatalf("missing row-value keyset predicate: %s", docsAfter)
	}
	if !strings.HasSuffix(docsAfter, ", id DESC LIMIT 100") {
		t.Fatalf("missing id tie-break: %s", docsAfter)
	}
}
