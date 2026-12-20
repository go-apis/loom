package loom

import (
	"context"
	"encoding/json"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// sqliteSeriesTestRow is a hand-written stand-in for a generated series
// row: dims sku and store, time at, values price (float) and qty (int),
// and a jsonb meta column.
type sqliteSeriesTestRow struct {
	SKU   string
	Store string
	At    time.Time
	Price *float64
	Qty   *int64
	Meta  map[string]any
}

func (sqliteSeriesTestRow) LoomSeries() string { return "prices" }

const sqliteSeriesTestTable = "loom_s_series_test_prices"

func sqliteSeriesTestDef(retain int, extra bool) *SeriesDef {
	cols := []TableColumn{
		{Name: "at", Type: "timestamptz"},
		{Name: "meta", Type: "jsonb"},
		{Name: "price", Type: "double precision"},
		{Name: "qty", Type: "bigint"},
		{Name: "sku", Type: "text"},
		{Name: "store", Type: "text"},
	}
	ddl := `CREATE TABLE IF NOT EXISTS ` + sqliteSeriesTestTable + ` (
	service    text NOT NULL,
	namespace  text NOT NULL,
	"at" timestamptz NOT NULL,
	"meta" jsonb,
	"price" double precision,
	"qty" bigint,
	"sku" text NOT NULL,
	"store" text NOT NULL,
	PRIMARY KEY (service, namespace, "sku", "store", "at")
);`
	if extra {
		cols = append(cols, TableColumn{Name: "note", Type: "text"})
	}
	def := &SeriesDef{
		Name: "prices", Table: sqliteSeriesTestTable, DDL: ddl, Time: "at",
		Dims: []string{"sku", "store"}, RetainDays: retain, Columns: cols,
		New: func() SeriesRow { return &sqliteSeriesTestRow{} },
		Values: func(row SeriesRow) []any {
			r := row.(sqliteSeriesTestRow)
			v := []any{r.At, JSONValue(r.Meta), r.Price, r.Qty, r.SKU, r.Store}
			if extra {
				v = append(v, "n")
			}
			return v
		},
	}
	if retain > 0 {
		def.PartitionDDL = strings.TrimSuffix(ddl, ";") + ` PARTITION BY RANGE ("at");`
	}
	return def
}

func newSQLiteSeriesClient(t *testing.T, path string, def *SeriesDef) *Client {
	t.Helper()
	c, err := New(Config{SQLitePath: path, Registry: &Registry{Service: "series_test", Series: []*SeriesDef{def}}, Generation: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sqliteSeriesTestClose(c) })
	return c
}

func sqliteSeriesTestClose(c *Client) {
	if s, ok := c.db.(*sqliteStorage); ok {
		_ = s.db.Close()
	}
}

func f64(v float64) *float64 { return &v }
func i64(v int64) *int64     { return &v }

func TestSQLiteSeriesEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "series.db")
	c := newSQLiteSeriesClient(t, path, sqliteSeriesTestDef(0, false))
	if err := c.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatalf("repeat migrate: %v", err)
	}

	base := time.Date(2026, 3, 4, 10, 0, 0, 0, time.UTC) // a Wednesday
	rows := []SeriesRow{
		sqliteSeriesTestRow{SKU: "a", Store: "x", At: base, Price: f64(1), Qty: i64(1), Meta: map[string]any{"k": "v"}},
		sqliteSeriesTestRow{SKU: "a", Store: "x", At: base.Add(30 * time.Minute), Price: f64(3), Qty: i64(2)},
		sqliteSeriesTestRow{SKU: "a", Store: "y", At: base.Add(45 * time.Minute), Price: f64(5), Qty: i64(3)},
		sqliteSeriesTestRow{SKU: "b", Store: "x", At: base.Add(2 * time.Hour), Price: f64(10), Qty: i64(4)},
		sqliteSeriesTestRow{SKU: "a", Store: "x", At: base.Add(26 * time.Hour), Price: f64(7)},
	}
	n, err := c.AppendSeries(ctx, "ns1", rows...)
	if err != nil || n != 5 {
		t.Fatalf("append = %d, %v", n, err)
	}
	if n, err := c.AppendSeries(ctx, "ns1", rows...); err != nil || n != 0 {
		t.Fatalf("re-append = %d, %v; want 0 (idempotent)", n, err)
	}
	if n, err := c.AppendSeries(ctx, "ns2", rows[0]); err != nil || n != 1 {
		t.Fatalf("append ns2 = %d, %v", n, err)
	}

	// raw range read, newest first, with documents keyed by field
	pts, err := c.QuerySeries(ctx, "prices", SeriesQuery{Namespace: "ns1"})
	if err != nil || len(pts) != 5 {
		t.Fatalf("query = %d, %v", len(pts), err)
	}
	var newest map[string]any
	if err := json.Unmarshal(pts[0].Data, &newest); err != nil {
		t.Fatal(err)
	}
	if newest["price"] != 7.0 || newest["qty"] != nil || newest["sku"] != "a" {
		t.Fatalf("newest doc = %s", pts[0].Data)
	}
	if at, _ := newest["at"].(string); at == "" {
		t.Fatalf("at not a timestamp string: %s", pts[0].Data)
	} else if got, err := time.Parse(time.RFC3339Nano, at); err != nil || !got.Equal(base.Add(26*time.Hour)) {
		t.Fatalf("at = %q (%v)", at, err)
	}
	var oldest map[string]any
	_ = json.Unmarshal(pts[4].Data, &oldest)
	if m, _ := oldest["meta"].(map[string]any); m["k"] != "v" {
		t.Fatalf("jsonb meta did not round-trip: %s", pts[4].Data)
	}

	// time range, ascending, filters, pagination
	pts, err = c.QuerySeries(ctx, "prices", SeriesQuery{
		Namespace: "ns1", Since: base, Until: base.Add(3 * time.Hour), Ascending: true,
		Filters: []Filter{{Field: "sku", Value: "a"}, {Field: "price", Op: "gte", Value: "3"}},
	})
	if err != nil || len(pts) != 2 {
		t.Fatalf("filtered = %d, %v", len(pts), err)
	}
	pts, err = c.QuerySeries(ctx, "prices", SeriesQuery{Namespace: "ns1", Ascending: true, Limit: 2, Offset: 1})
	if err != nil || len(pts) != 2 || !strings.Contains(string(pts[0].Data), `"price":3`) {
		t.Fatalf("page = %v, %v", pts, err)
	}
	pts, err = c.QuerySeries(ctx, "prices", SeriesQuery{Namespace: "ns1", Filters: []Filter{{Field: "store", Op: "like", Value: "Y"}}})
	if err != nil || len(pts) != 1 {
		t.Fatalf("like = %d, %v", len(pts), err)
	}
	pts, err = c.QuerySeries(ctx, "prices", SeriesQuery{Namespace: "ns1", Filters: []Filter{{Field: "at", Op: "gte", Value: base.Add(time.Hour).Format(time.RFC3339)}}})
	if err != nil || len(pts) != 2 {
		t.Fatalf("time filter = %d, %v", len(pts), err)
	}
	if _, err := c.QuerySeries(ctx, "prices", SeriesQuery{Namespace: "ns1", Filters: []Filter{{Field: "meta", Value: "x"}}}); err == nil {
		t.Fatal("jsonb filter accepted")
	}
	if _, err := c.QuerySeries(ctx, "prices", SeriesQuery{Namespace: "ns1", Filters: []Filter{{Field: "qty", Value: "nope"}}}); err == nil {
		t.Fatal("non-numeric value for bigint filter accepted")
	}
	pts, err = c.QuerySeries(ctx, "prices", SeriesQuery{AllNamespaces: true})
	if err != nil || len(pts) != 6 {
		t.Fatalf("all namespaces = %d, %v", len(pts), err)
	}

	// hourly buckets: count/avg/min/max/last and percentiles
	bs, err := c.QuerySeriesBuckets(ctx, "prices", SeriesBucketQuery{Namespace: "ns1", Value: "price", Bucket: "hour", Percentiles: []float64{50, 95}})
	if err != nil {
		t.Fatal(err)
	}
	if len(bs) != 3 {
		t.Fatalf("hour buckets = %d: %+v", len(bs), bs)
	}
	b0 := bs[0]
	if !b0.T.Equal(base) || b0.Count != 3 || *b0.Avg != 3 || *b0.Min != 1 || *b0.Max != 5 || *b0.Last != 5 {
		t.Fatalf("bucket 0 = %+v", b0)
	}
	if b0.Percentiles["p50"] != 3 || math.Abs(b0.Percentiles["p95"]-4.8) > 1e-9 {
		t.Fatalf("percentiles = %v", b0.Percentiles)
	}
	// grouped daily buckets, ordered by bucket then group
	bs, err = c.QuerySeriesBuckets(ctx, "prices", SeriesBucketQuery{Namespace: "ns1", Value: "qty", Bucket: "day", By: []string{"sku"}})
	if err != nil || len(bs) != 3 {
		t.Fatalf("day by sku = %+v, %v", bs, err)
	}
	day := time.Date(2026, 3, 4, 0, 0, 0, 0, time.UTC)
	if !bs[0].T.Equal(day) || bs[0].Group["sku"] != "a" || bs[0].Count != 3 || *bs[0].Max != 3 {
		t.Fatalf("day a = %+v", bs[0])
	}
	if bs[1].Group["sku"] != "b" || !bs[2].T.Equal(day.AddDate(0, 0, 1)) || bs[2].Avg != nil || bs[2].Last != nil {
		t.Fatalf("day rest = %+v %+v", bs[1], bs[2])
	}
	for unit, want := range map[string]time.Time{
		"week":  time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC),
		"month": time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC),
		"year":  time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		"all":   base,
	} {
		bs, err := c.QuerySeriesBuckets(ctx, "prices", SeriesBucketQuery{Namespace: "ns1", Value: "price", Bucket: unit})
		if err != nil || len(bs) != 1 || !bs[0].T.Equal(want) || bs[0].Count != 5 || *bs[0].Last != 7 {
			t.Fatalf("%s buckets = %+v, %v", unit, bs, err)
		}
	}
	bs, err = c.QuerySeriesBuckets(ctx, "prices", SeriesBucketQuery{Namespace: "ns1", Value: "price", Bucket: "all", By: []string{"store"}, Filters: []Filter{{Field: "sku", Value: "a"}}})
	if err != nil || len(bs) != 2 || bs[0].Group["store"] != "x" || bs[0].Count != 3 || bs[1].Group["store"] != "y" {
		t.Fatalf("all by store = %+v, %v", bs, err)
	}

	// retract by identity, idempotently
	if n, err := c.RetractSeries(ctx, "ns1", rows[0], rows[3]); err != nil || n != 2 {
		t.Fatalf("retract = %d, %v", n, err)
	}
	if n, err := c.RetractSeries(ctx, "ns1", rows[0]); err != nil || n != 0 {
		t.Fatalf("re-retract = %d, %v", n, err)
	}
	if pts, _ := c.QuerySeries(ctx, "prices", SeriesQuery{Namespace: "ns2"}); len(pts) != 1 {
		t.Fatalf("retract crossed namespaces: %d left in ns2", len(pts))
	}

	// an additive column on a reopened file migrates in place and keeps data
	sqliteSeriesTestClose(c)
	c2 := newSQLiteSeriesClient(t, path, sqliteSeriesTestDef(0, true))
	if err := c2.Migrate(ctx); err != nil {
		t.Fatalf("additive migrate: %v", err)
	}
	if err := c2.Migrate(ctx); err != nil {
		t.Fatalf("repeat additive migrate: %v", err)
	}
	pts, err = c2.QuerySeries(ctx, "prices", SeriesQuery{Namespace: "ns1"})
	if err != nil || len(pts) != 3 || !strings.Contains(string(pts[0].Data), `"note":null`) {
		t.Fatalf("after additive migrate = %v, %v", pts, err)
	}
}

func TestSQLiteSeriesDriftIsReported(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "drift.db")
	c := newSQLiteSeriesClient(t, path, sqliteSeriesTestDef(0, false))
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	sqliteSeriesTestClose(c)
	def := sqliteSeriesTestDef(0, false)
	def.Columns[3].Type = "text" // qty: bigint -> text
	c2 := newSQLiteSeriesClient(t, path, def)
	err := c2.Migrate(ctx)
	if err == nil || !strings.Contains(err.Error(), "qty is bigint, schema wants text") {
		t.Fatalf("drift err = %v", err)
	}
}

func TestSQLiteSeriesRetention(t *testing.T) {
	ctx := context.Background()
	c := newSQLiteSeriesClient(t, filepath.Join(t.TempDir(), "retain.db"), sqliteSeriesTestDef(3, false))
	if err := c.Migrate(ctx); err != nil {
		t.Fatalf("migrate @retain: %v", err)
	}
	now := time.Now().UTC()
	old := sqliteSeriesTestRow{SKU: "a", Store: "x", At: now.AddDate(0, 0, -10), Price: f64(1)}
	fresh := sqliteSeriesTestRow{SKU: "a", Store: "x", At: now.Add(-time.Hour), Price: f64(2)}
	if n, err := c.AppendSeries(ctx, "ns", old, fresh); err != nil || n != 2 {
		t.Fatalf("append = %d, %v", n, err)
	}
	if err := c.MaintainSeries(ctx); err != nil {
		t.Fatalf("maintain: %v", err)
	}
	pts, err := c.QuerySeries(ctx, "prices", SeriesQuery{Namespace: "ns"})
	if err != nil || len(pts) != 1 || !strings.Contains(string(pts[0].Data), `"price":2`) {
		t.Fatalf("after retention = %v, %v", pts, err)
	}
}

func TestSQLiteBucketBeforeEpoch(t *testing.T) {
	c := sqliteQueryClient(t)
	var us int64
	if err := c.db.QueryRow(t.Context(), "SELECT "+sqliteSeriesBucketExpr("day", "(-1)")).Scan(&us); err != nil || us != -(24*time.Hour).Microseconds() {
		t.Fatal(us, err)
	}
}
