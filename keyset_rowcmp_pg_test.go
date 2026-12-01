package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// rowReader is a ListRead over a raw table.go-shaped table, built the
// same way Client.queryTable does (tableListSQL + a plain scan), but
// without a Client or a Registry — these tests only need the SQL
// tableListSQL/keysetFilter builds, run against real rows.
func rowReader(pool *pgxpool.Pool, def *TableDef, service string) ListRead {
	return func(ctx context.Context, q Query) ([]Row, error) {
		query, args, err := tableListSQL(def, service, q)
		if err != nil {
			return nil, err
		}
		rows, err := pool.Query(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []Row
		for rows.Next() {
			var r Row
			if err := rows.Scan(&r.ID, &r.Namespace, &r.UpdatedAt, &r.Data); err != nil {
				return nil, err
			}
			out = append(out, r)
		}
		return out, rows.Err()
	}
}

// explainStats is what one EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) plan
// says about the node(s) that carry the keyset predicate: the shared
// buffer total across the whole plan tree, and every "Index Cond" and
// "Filter" string any node reported.
type explainStats struct {
	buffers    int64
	indexConds []string
	filters    []string
}

func explainQuery(ctx context.Context, pool *pgxpool.Pool, query string, args []any) (explainStats, error) {
	var raw []byte
	if err := pool.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+query, args...).Scan(&raw); err != nil {
		return explainStats{}, err
	}
	var plans []struct {
		Plan json.RawMessage `json:"Plan"`
	}
	if err := json.Unmarshal(raw, &plans); err != nil {
		return explainStats{}, err
	}
	if len(plans) == 0 {
		return explainStats{}, fmt.Errorf("no plan in EXPLAIN output")
	}
	var st explainStats
	walkExplainNode(plans[0].Plan, &st)
	return st, nil
}

// walkExplainNode sums shared buffers and collects "Index Cond"/"Filter"
// across every node of the plan tree: Postgres reports each node's own
// numbers, not a running total, so the query's total is the sum over the
// whole tree.
func walkExplainNode(raw json.RawMessage, st *explainStats) {
	var node struct {
		SharedHitBlocks  int64             `json:"Shared Hit Blocks"`
		SharedReadBlocks int64             `json:"Shared Read Blocks"`
		IndexCond        string            `json:"Index Cond"`
		Filter           string            `json:"Filter"`
		Plans            []json.RawMessage `json:"Plans"`
	}
	if err := json.Unmarshal(raw, &node); err != nil {
		return
	}
	st.buffers += node.SharedHitBlocks + node.SharedReadBlocks
	if node.IndexCond != "" {
		st.indexConds = append(st.indexConds, node.IndexCond)
	}
	if node.Filter != "" {
		st.filters = append(st.filters, node.Filter)
	}
	for _, p := range node.Plans {
		walkExplainNode(p, st)
	}
}

// TestKeysetRowComparisonPagesMatchUnpaginatedAndUseIndex covers this
// item: on the default (updated_at) order column, which is never NULL,
// keysetFilter now emits a row-value comparison — (updated_at, id) <op>
// ($n, $n+1) — instead of the old NULLS-safe OR form. 10,000 rows with
// heavy ties on updated_at are paged 100 at a time, filtered by status,
// with a matching (status, updated_at, id) index.
//
// Paging must still visit every matching row exactly once, in the same
// order an unpaginated read would — the row-value form changes the SQL
// shape, not the semantics. And because the predicate is now a plain
// row comparison a composite index can serve directly, a late page's
// plan should show the predicate under "Index Cond" (never "Filter")
// with a buffer cost close to an early page's, not growing with page
// depth the way a Filter-based scan (re-examining every earlier row)
// would.
func TestKeysetRowComparisonPagesMatchUnpaginatedAndUseIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	pool := checkpointPG(t, nil)

	const (
		tbl           = "loom_t_keysetrc_thing"
		service       = "keysetrc"
		namespace     = "default"
		total         = 10000
		pageSize      = 100
		distinctStamp = 100 // ties: ~total/distinctStamp rows share each updated_at
	)

	ddl := `CREATE TABLE ` + tbl + ` (
		service      text NOT NULL,
		namespace    text NOT NULL,
		id           uuid NOT NULL,
		status       text NOT NULL,
		updated_at   timestamptz NOT NULL,
		PRIMARY KEY (service, namespace, id)
	)`
	if _, err := pool.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "CREATE INDEX ON "+tbl+" (status, updated_at, id)"); err != nil {
		t.Fatal(err)
	}

	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	statuses := []string{"open", "closed"}
	rows := make([][]any, total)
	wantOpen := map[string]bool{}
	for i := range rows {
		id := uuid.New()
		status := statuses[i%len(statuses)]
		stamp := base.Add(time.Duration(i%distinctStamp) * time.Minute)
		rows[i] = []any{service, namespace, id, status, stamp}
		if status == "open" {
			wantOpen[id.String()] = true
		}
	}
	if _, err := pool.CopyFrom(ctx, pgx.Identifier{tbl},
		[]string{"service", "namespace", "id", "status", "updated_at"},
		pgx.CopyFromRows(rows)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "ANALYZE "+tbl); err != nil {
		t.Fatal(err)
	}

	def := &TableDef{Name: tbl, Columns: []TableColumn{{Name: "status", Type: "text"}}}
	read := rowReader(pool, def, service)
	q := Query{
		Namespace: namespace,
		Filters:   []Filter{{Field: "status", Op: "eq", Value: "open"}},
		Limit:     pageSize,
	}

	var pagedIDs []string
	pageCount := 0
	for page, err := range Pages(ctx, read, q) {
		if err != nil {
			t.Fatal(err)
		}
		pageCount++
		for _, r := range page {
			pagedIDs = append(pagedIDs, r.ID)
		}
	}
	if len(pagedIDs) != len(wantOpen) {
		t.Fatalf("paged %d rows, want %d", len(pagedIDs), len(wantOpen))
	}
	seen := map[string]bool{}
	for _, id := range pagedIDs {
		if seen[id] {
			t.Fatalf("row %s paged more than once", id)
		}
		seen[id] = true
		if !wantOpen[id] {
			t.Fatalf("row %s is not an open row", id)
		}
	}

	// an unpaginated read of the same filter/order, straight SQL with no
	// keyset predicate and no LIMIT
	unpagRows, err := pool.Query(ctx,
		`SELECT id FROM `+tbl+` WHERE service=$1 AND namespace=$2 AND status=$3 ORDER BY updated_at DESC, id DESC`,
		service, namespace, "open")
	if err != nil {
		t.Fatal(err)
	}
	var unpagIDs []string
	for unpagRows.Next() {
		var id uuid.UUID
		if err := unpagRows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		unpagIDs = append(unpagIDs, id.String())
	}
	if err := unpagRows.Err(); err != nil {
		t.Fatal(err)
	}
	unpagRows.Close()

	if len(unpagIDs) != len(pagedIDs) {
		t.Fatalf("unpaginated read answered %d rows, paged answered %d", len(unpagIDs), len(pagedIDs))
	}
	for i := range unpagIDs {
		if unpagIDs[i] != pagedIDs[i] {
			t.Fatalf("paged order diverges from unpaginated order at row %d: %s vs %s", i, pagedIDs[i], unpagIDs[i])
		}
	}

	// an early page (After nil) and a late page (After well into the
	// walk) build their own SQL+args via tableListSQL, so each can be
	// EXPLAINed on its own
	earlySQL, earlyArgs, err := tableListSQL(def, service, q)
	if err != nil {
		t.Fatal(err)
	}
	var lateID uuid.UUID
	var lateStamp time.Time
	const lateOffset = 4000 // far past any early-page buffer footprint
	if err := pool.QueryRow(ctx,
		`SELECT id, updated_at FROM `+tbl+` WHERE service=$1 AND namespace=$2 AND status=$3
		 ORDER BY updated_at DESC, id DESC OFFSET $4 LIMIT 1`,
		service, namespace, "open", lateOffset).Scan(&lateID, &lateStamp); err != nil {
		t.Fatal(err)
	}
	lateQ := q
	lateQ.After = &Cursor{Value: lateStamp.UTC().Format(time.RFC3339Nano), ID: lateID.String()}
	lateSQL, lateArgs, err := tableListSQL(def, service, lateQ)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(lateSQL, "(updated_at, id) < (") {
		t.Fatalf("late-page SQL missing row-value keyset predicate: %s", lateSQL)
	}

	early, err := explainQuery(ctx, pool, earlySQL, earlyArgs)
	if err != nil {
		t.Fatal(err)
	}
	late, err := explainQuery(ctx, pool, lateSQL, lateArgs)
	if err != nil {
		t.Fatal(err)
	}

	foundInIndexCond := false
	for _, c := range late.indexConds {
		if strings.Contains(c, "updated_at") {
			foundInIndexCond = true
		}
	}
	if !foundInIndexCond {
		t.Fatalf("late page: cursor predicate not found in any Index Cond: %+v", late)
	}
	for _, f := range late.filters {
		if strings.Contains(f, "updated_at") {
			t.Fatalf("late page: cursor predicate pushed to a Filter instead of an Index Cond: %q", f)
		}
	}

	if late.buffers > early.buffers*5+20 {
		t.Fatalf("late page's buffer cost grew with page depth: early=%d late=%d (want close, not O(depth))",
			early.buffers, late.buffers)
	}
	t.Logf("page count=%d early buffers=%d late buffers=%d", pageCount, early.buffers, late.buffers)
}

// TestKeysetOrFormStillCoversNullsOnCustomOrderBy is the regression
// guard for the branch this item leaves alone: a custom OrderBy column
// that can hold NULL, paged without Query.OrderNotNull, must still use
// today's NULLS-safe OR predicate and visit every row — null-valued or
// not — exactly once.
func TestKeysetOrFormStillCoversNullsOnCustomOrderBy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	pool := checkpointPG(t, nil)

	const (
		tbl       = "loom_t_keysetor_thing"
		service   = "keysetor"
		namespace = "default"
		total     = 1000
		pageSize  = 50
	)

	ddl := `CREATE TABLE ` + tbl + ` (
		service      text NOT NULL,
		namespace    text NOT NULL,
		id           uuid NOT NULL,
		score        double precision,
		updated_at   timestamptz NOT NULL DEFAULT now(),
		PRIMARY KEY (service, namespace, id)
	)`
	if _, err := pool.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}

	rows := make([][]any, total)
	allIDs := map[string]bool{}
	for i := range rows {
		id := uuid.New()
		allIDs[id.String()] = true
		var score any
		if i%7 != 0 { // ~1/7 of rows leave score NULL
			score = rand.Float64() * 100
		}
		rows[i] = []any{service, namespace, id, score}
	}
	if _, err := pool.CopyFrom(ctx, pgx.Identifier{tbl},
		[]string{"service", "namespace", "id", "score"},
		pgx.CopyFromRows(rows)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "ANALYZE "+tbl); err != nil {
		t.Fatal(err)
	}

	def := &TableDef{Name: tbl, Columns: []TableColumn{{Name: "score", Type: "double precision"}}}
	read := rowReader(pool, def, service)
	q := Query{Namespace: namespace, OrderBy: "score", Limit: pageSize} // OrderNotNull left unset

	// confirm the emitted predicate is still today's OR form
	afterSQL, _, err := tableListSQL(def, service, Query{
		Namespace: namespace, OrderBy: "score", Limit: pageSize,
		After: &Cursor{Value: "5", ID: uuid.NewString()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(afterSQL, `"score" IS NULL OR "score" > `) {
		t.Fatalf("nullable custom OrderBy without OrderNotNull should keep the OR form: %s", afterSQL)
	}

	seen := map[string]int{}
	var walked []string
	for page, err := range Pages(ctx, read, q) {
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range page {
			seen[r.ID]++
			walked = append(walked, r.ID)
		}
	}
	if len(seen) != total {
		t.Fatalf("union of pages has %d distinct ids, want %d", len(seen), total)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("id %s paged %d times, want exactly 1", id, n)
		}
		if !allIDs[id] {
			t.Fatalf("id %s was never inserted", id)
		}
	}

	// the walked order must match an unpaginated read's order exactly,
	// NULLs and all
	unpagRows, err := pool.Query(ctx,
		`SELECT id FROM `+tbl+` WHERE service=$1 AND namespace=$2 ORDER BY score ASC, id ASC`, service, namespace)
	if err != nil {
		t.Fatal(err)
	}
	var unpagIDs []string
	for unpagRows.Next() {
		var id uuid.UUID
		if err := unpagRows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		unpagIDs = append(unpagIDs, id.String())
	}
	if err := unpagRows.Err(); err != nil {
		t.Fatal(err)
	}
	unpagRows.Close()

	if len(unpagIDs) != len(walked) {
		t.Fatalf("unpaginated read answered %d rows, paged answered %d", len(unpagIDs), len(walked))
	}
	for i := range unpagIDs {
		if unpagIDs[i] != walked[i] {
			t.Fatalf("paged order diverges from unpaginated order at row %d: %s vs %s", i, walked[i], unpagIDs[i])
		}
	}
}
