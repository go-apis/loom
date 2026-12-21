package e2e_test

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	migratecli "github.com/go-apis/loom/cli/migrate"
	"github.com/go-apis/loom/internal/e2e/orders"
	ordersgen "github.com/go-apis/loom/internal/e2e/orders/loomgen"
	"github.com/go-apis/loom/loomtest"
)

// TestSeriesCompressAndRollup proves the series directives on TimescaleDB: Migrate
// enables compression with its policy and keeps one real-time continuous
// aggregate per @rollup unit; every bucket query a rollup can answer
// gives exactly what the raw table gives, before and after the rollup is
// materialized, and a rollup is what answers (a raw delete the rollup has
// not re-materialized shows through it); appends into a compressed chunk
// still converge; Migrate is idempotent, replaces a rollup whose
// definition changed, and moves a changed compression age. Skips when
// the server doesn't ship timescaledb.
func TestSeriesCompressAndRollup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool := testDB(t, ctx)
	var available bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'timescaledb')`).Scan(&available); err != nil {
		t.Fatal(err)
	}
	if !available {
		t.Skip("server has no timescaledb extension")
	}
	if _, err := pool.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS timescaledb`); err != nil {
		t.Fatal(err)
	}
	withZone := func(zone string) *pgxpool.Pool {
		cfg := pool.Config()
		cfg.ConnConfig.RuntimeParams["timezone"] = zone
		zoned, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(zoned.Close)
		return zoned
	}
	pool = withZone("UTC")
	newClient := func(reg *loom.Registry) *loom.Client {
		cli, err := loom.New(loom.Config{DB: pool, Registry: reg, Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
		if err != nil {
			t.Fatal(err)
		}
		return cli
	}
	cli := newClient(orders.NewRegistry())
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	const table = "loom_s_orders_sku_quote"
	hourView, dayView := "loom_r_orders_sku_quote_hour", "loom_r_orders_sku_quote_day"

	// compression on, with its policy
	var compressed bool
	if err := pool.QueryRow(ctx, `SELECT compression_enabled FROM timescaledb_information.hypertables
		WHERE hypertable_name = $1`, table).Scan(&compressed); err != nil || !compressed {
		t.Fatalf("compression enabled = %v, %v", compressed, err)
	}
	compressAfter := func() string {
		var after string
		if err := pool.QueryRow(ctx, `SELECT config->>'compress_after' FROM timescaledb_information.jobs
			WHERE proc_name = 'policy_compression' AND hypertable_name = $1`, table).Scan(&after); err != nil {
			t.Fatal(err)
		}
		return after
	}
	if got := compressAfter(); got != "7 days" {
		t.Fatalf("compress_after = %q, want 7 days", got)
	}
	// the series without @compress or @rollup gets neither
	var plainCompressed bool
	if err := pool.QueryRow(ctx, `SELECT compression_enabled FROM timescaledb_information.hypertables
		WHERE hypertable_name = 'loom_s_orders_sku_price'`).Scan(&plainCompressed); err != nil || plainCompressed {
		t.Fatalf("SkuPrice compression = %v, %v; want off", plainCompressed, err)
	}

	viewOID := func(view string) uint32 {
		var oid *uint32
		if err := pool.QueryRow(ctx, `SELECT to_regclass($1)::oid`, view).Scan(&oid); err != nil {
			t.Fatal(err)
		}
		if oid == nil {
			return 0
		}
		return *oid
	}
	for _, v := range []string{hourView, dayView} {
		if viewOID(v) == 0 {
			t.Fatalf("rollup %s missing", v)
		}
		var policies int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM timescaledb_information.jobs
			WHERE proc_name = 'policy_refresh_continuous_aggregate' AND hypertable_name IN ($1, (
			  SELECT materialization_hypertable_name FROM timescaledb_information.continuous_aggregates WHERE view_name = $1))`, v).Scan(&policies); err != nil || policies != 1 {
			t.Fatalf("rollup %s refresh policies = %d, %v", v, policies, err)
		}
	}

	// Control refresh and compression explicitly so a scheduled run cannot
	// race the observation of a historical correction below the watermark.
	if _, err := pool.Exec(ctx, `SELECT alter_job(job_id, scheduled => false)
		FROM timescaledb_information.jobs WHERE hypertable_name = $1
		OR hypertable_name IN (SELECT materialization_hypertable_name FROM timescaledb_information.continuous_aggregates
		WHERE hypertable_name = $1)`, table); err != nil {
		t.Fatal(err)
	}

	// observations across days, hours, skus and sources
	base := time.Date(2026, 8, 3, 0, 0, 0, 0, time.UTC) // a Monday
	var rows []loom.SeriesRow
	for d := 0; d < 40; d++ {
		for h := 0; h < 24; h += 5 {
			at := base.AddDate(0, 0, d).Add(time.Duration(h)*time.Hour + 7*time.Minute)
			for i, sku := range []string{"widget", "gadget"} {
				for j, src := range []string{"ebay", "shop"} {
					q := float64((d*7+h*3+i*11+j*5)%17) + 0.25
					rows = append(rows, &ordersgen.SkuQuote{
						Sku: sku, Source: src, ObservedAt: at,
						PriceCents: int64(100 + (d*13+h*7+i*29+j*3)%250),
						Qty:        q,
					})
				}
			}
		}
	}
	inserted, err := cli.AppendSeries(ctx, "default", rows...)
	if err != nil {
		t.Fatal(err)
	}
	if inserted != int64(len(rows)) {
		t.Fatalf("inserted %d of %d", inserted, len(rows))
	}

	if n, err := cli.AppendSeries(ctx, "other", &ordersgen.SkuQuote{
		Sku: "gadget", Source: "ebay", ObservedAt: base.Add(7 * time.Minute), PriceCents: 999,
	}); err != nil || n != 1 {
		t.Fatalf("second namespace: %d, %v", n, err)
	}
	// NULL at the latest instant tests last-value semantics separately
	// from SQL avg, which divides only by the non-null sample count.
	if _, err := pool.Exec(ctx, `UPDATE `+table+` SET qty=NULL WHERE namespace='default' AND sku='gadget' AND source='ebay' AND observed_at=$1`, base.Add(20*time.Hour+7*time.Minute)); err != nil {
		t.Fatal(err)
	}

	until := base.AddDate(0, 0, 40)
	queries := []loom.SeriesBucketQuery{{AllNamespaces: true, Value: "price_cents", Bucket: "hour", Limit: 10000}}
	for _, bucket := range []string{"hour", "day", "week", "month", "year", "all"} {
		for _, by := range [][]string{nil, {"sku"}, {"sku", "source"}} {
			for _, value := range []string{"price_cents", "qty"} {
				queries = append(queries, loom.SeriesBucketQuery{Namespace: "default", Value: value, Bucket: bucket, By: by, Limit: 10000})
			}
		}
		queries = append(queries,
			loom.SeriesBucketQuery{Namespace: "default", Value: "price_cents", Bucket: bucket, By: []string{"source"},
				Filters: []loom.Filter{{Field: "sku", Value: "widget"}}, Limit: 10000},
			loom.SeriesBucketQuery{Namespace: "default", Value: "qty", Bucket: bucket,
				Since: base.AddDate(0, 0, 3), Until: until.AddDate(0, 0, -2), Limit: 10000},
		)
	}
	same := func(stage string) {
		t.Helper()
		for _, q := range queries {
			got, err := cli.QuerySeriesBuckets(ctx, "SkuQuote", q)
			if err != nil {
				t.Fatalf("%s %+v: %v", stage, q, err)
			}
			raw := q
			raw.Raw = true
			want, err := cli.QuerySeriesBuckets(ctx, "SkuQuote", raw)
			if err != nil {
				t.Fatalf("%s raw %+v: %v", stage, q, err)
			}
			if msg := bucketsDiffer(got, want); msg != "" {
				t.Fatalf("%s: %s/%s by %v filters %v: rollup differs from raw: %s", stage, q.Bucket, q.Value, q.By, q.Filters, msg)
			}
		}
	}
	// refresh materializes both rollups by hand, waiting out the refresh
	// policy's own background run when the two collide.
	refresh := func() {
		t.Helper()
		for _, v := range []string{hourView, dayView} {
			for try := 0; ; try++ {
				_, err := pool.Exec(ctx, fmt.Sprintf(`CALL refresh_continuous_aggregate('%s', NULL, NULL)`, v))
				if err == nil {
					break
				}
				if try < 50 && strings.Contains(err.Error(), "55P03") {
					time.Sleep(100 * time.Millisecond)
					continue
				}
				t.Fatal(err)
			}
		}
	}
	same("real-time only")
	refresh()
	same("materialized")

	// A rollup is what answers: a raw delete the rollups have not
	// re-materialized still shows through them, and not through Raw.
	dayQ := loom.SeriesBucketQuery{Namespace: "default", Value: "price_cents", Bucket: "month", Limit: 100}
	if _, err := pool.Exec(ctx, `DELETE FROM `+table+` WHERE sku = 'widget' AND source = 'ebay' AND observed_at = $1`,
		base.Add(7*time.Minute)); err != nil {
		t.Fatal(err)
	}
	viaRollup, err := cli.QuerySeriesBuckets(ctx, "SkuQuote", dayQ)
	if err != nil {
		t.Fatal(err)
	}
	dayQ.Raw = true
	viaRaw, err := cli.QuerySeriesBuckets(ctx, "SkuQuote", dayQ)
	if err != nil {
		t.Fatal(err)
	}
	if len(viaRollup) == 0 || len(viaRaw) == 0 {
		t.Fatalf("missing monthly buckets: rollup %d, raw %d", len(viaRollup), len(viaRaw))
	}
	if viaRollup[0].Count != viaRaw[0].Count+1 {
		t.Fatalf("after an unmaterialized delete: rollup count %d, raw %d — the rollup did not answer", viaRollup[0].Count, viaRaw[0].Count)
	}
	// percentiles always read raw
	pq := loom.SeriesBucketQuery{Namespace: "default", Value: "price_cents", Bucket: "month", Percentiles: []float64{50}, Limit: 100}
	if got, err := cli.QuerySeriesBuckets(ctx, "SkuQuote", pq); err != nil || len(got) == 0 || got[0].Count != viaRaw[0].Count {
		t.Fatalf("percentile query: %+v, %v; want the raw count %d", got, err, viaRaw[0].Count)
	}
	for _, q := range []loom.SeriesBucketQuery{
		{Namespace: "default", Value: "price_cents", Bucket: "month", Since: base.Add(time.Minute)},
		{Namespace: "default", Value: "price_cents", Bucket: "month", Filters: []loom.Filter{{Field: "qty", Op: "gte", Value: "0"}}},
	} {
		got, err := cli.QuerySeriesBuckets(ctx, "SkuQuote", q)
		if err != nil {
			t.Fatal(err)
		}
		q.Raw = true
		want, err := cli.QuerySeriesBuckets(ctx, "SkuQuote", q)
		if err != nil || len(want) == 0 || bucketsDiffer(got, want) != "" {
			t.Fatalf("fallback for %+v: %s, %v", q, bucketsDiffer(got, want), err)
		}
	}
	// A non-UTC reader on the same database must see the raw deletion.
	zoned, err := loom.New(loom.Config{DB: withZone("America/New_York"), Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	zq := loom.SeriesBucketQuery{Namespace: "default", Value: "price_cents", Bucket: "all"}
	zb, err := zoned.QuerySeriesBuckets(ctx, "SkuQuote", zq)
	if err != nil || len(zb) != 1 || zb[0].Count != int64(len(rows)-1) {
		t.Fatalf("non-UTC read: %v, %v", zb, err)
	}
	refresh()
	same("after re-materializing the delete")

	// compress every chunk; appends into compressed chunks still converge
	if _, err := pool.Exec(ctx, `SELECT compress_chunk(c, if_not_compressed => TRUE) FROM show_chunks($1::regclass) c`, table); err != nil {
		t.Fatal(err)
	}
	if n, err := cli.AppendSeries(ctx, "default", rows[1:50]...); err != nil || n != 0 {
		t.Fatalf("re-append into compressed chunks: inserted %d, %v; want 0", n, err)
	}
	if n, err := cli.AppendSeries(ctx, "default", rows[0]); err != nil || n != 1 {
		t.Fatalf("append the deleted row into a compressed chunk: inserted %d, %v; want 1", n, err)
	}
	refresh()
	same("compressed")
	pts, err := cli.QuerySeries(ctx, "SkuQuote", loom.SeriesQuery{Namespace: "default",
		Filters: []loom.Filter{{Field: "sku", Value: "gadget"}, {Field: "source", Value: "shop"}}, Limit: 10000})
	if err != nil || len(pts) != len(rows)/4 {
		t.Fatalf("raw read from compressed chunks: %d points, %v; want %d", len(pts), err, len(rows)/4)
	}

	// Migrate again: nothing replaced
	hourOID := viewOID(hourView)
	if err := newClient(orders.NewRegistry()).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if viewOID(hourView) != hourOID {
		t.Fatalf("an unchanged rollup was replaced")
	}
	// a rollup whose definition changed is replaced; a moved compression
	// age is moved back to the declared one
	if _, err := pool.Exec(ctx, `COMMENT ON VIEW `+hourView+` IS 'loom:stale'`); err != nil {
		t.Fatal(err)
	}
	var report bytes.Buffer
	if err := migratecli.Run(ctx, newClient(orders.NewRegistry()), []string{"apply", "--confirm"}, &report); err == nil || !strings.Contains(err.Error(), "run Client.Migrate") {
		t.Fatalf("apply with a stale rollup: %v, report %s", err, &report)
	}
	if viewOID(hourView) != hourOID {
		t.Fatal("apply replaced the stale rollup")
	}
	if _, err := pool.Exec(ctx, `SELECT alter_job(job_id, config => config || '{"compress_after": "30 days"}')
		FROM timescaledb_information.jobs WHERE proc_name = 'policy_compression' AND hypertable_name = $1`, table); err != nil {
		t.Fatal(err)
	}
	cli = newClient(orders.NewRegistry())
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if o := viewOID(hourView); o == 0 || o == hourOID {
		t.Fatalf("a changed rollup was not replaced (oid %d, was %d)", o, hourOID)
	}
	if got := compressAfter(); got != "7 days" {
		t.Fatalf("compress_after after Migrate = %q, want 7 days", got)
	}
	same("after replacing the hour rollup")
	changed := orders.NewRegistry()
	for _, def := range changed.Series {
		if def.Name == "SkuQuote" {
			def.CompressDays = 9
			def.Rollups = []string{"hour"}
		}
	}
	hourOID = viewOID(hourView)
	if err := newClient(changed).Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if got := compressAfter(); got != "9 days" {
		t.Fatalf("edited age = %s", got)
	}
	if viewOID(dayView) != 0 || viewOID(hourView) != hourOID {
		t.Fatal("removing day changed the wrong views")
	}
	// An additive schema migration must install the source column before
	// rebuilding the aggregate that references it.
	for _, def := range changed.Series {
		if def.Name == "SkuQuote" {
			def.Columns = append(def.Columns, loom.TableColumn{Name: "fee", Type: "bigint"})
		}
	}
	next := newClient(changed)
	if err := next.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if oid := viewOID(hourView); oid == 0 || oid == hourOID {
		t.Fatal("new numeric column did not replace the remaining rollup")
	}
	fee := loom.SeriesBucketQuery{Namespace: "default", Value: "fee", Bucket: "month"}
	monthly, err := next.QuerySeriesBuckets(ctx, "SkuQuote", fee)
	if err != nil || len(monthly) != 2 || monthly[0].Count == 0 || monthly[0].Avg != nil || monthly[0].Last != nil {
		t.Fatalf("new nullable column: %v, %v", monthly, err)
	}

}

// bucketsDiffer compares two bucket answers field by field, floats to a
// relative 1e-9 (a rollup's avg is sum/count over parts).
func bucketsDiffer(got, want []loom.SeriesBucket) string {
	if len(got) != len(want) {
		return fmt.Sprintf("%d buckets, want %d", len(got), len(want))
	}
	near := func(a, b *float64) bool {
		if a == nil || b == nil {
			return a == nil && b == nil
		}
		return math.Abs(*a-*b) <= 1e-9*math.Max(1, math.Abs(*b))
	}
	for i := range got {
		g, w := got[i], want[i]
		if !g.T.Equal(w.T) || g.Count != w.Count || fmt.Sprint(g.Group) != fmt.Sprint(w.Group) ||
			!near(g.Avg, w.Avg) || !near(g.Min, w.Min) || !near(g.Max, w.Max) || !near(g.Last, w.Last) {
			return fmt.Sprintf("bucket %d: got %s, want %s", i, fmtBucket(g), fmtBucket(w))
		}
	}
	return ""
}

func fmtBucket(b loom.SeriesBucket) string {
	p := func(f *float64) string {
		if f == nil {
			return "nil"
		}
		return fmt.Sprint(*f)
	}
	return fmt.Sprintf("{t %s group %v count %d avg %s min %s max %s last %s}",
		b.T.UTC().Format(time.RFC3339), b.Group, b.Count, p(b.Avg), p(b.Min), p(b.Max), p(b.Last))
}

func TestSeriesCompressAndRollupOrdinaryStores(t *testing.T) {
	for _, engine := range []string{"postgres", "sqlite"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			cfg := loom.Config{Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")}
			var db *sql.DB
			if engine == "sqlite" {
				cfg.SQLitePath = loomtest.SQLitePath(t)
				// CLI inspection opens the configured database read-only.
				var err error
				db, err = sql.Open("sqlite", cfg.SQLitePath)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				if err := db.PingContext(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				cfg.DB = loomtest.Postgres(t)
				// An isolated database may inherit the extension from template1.
				if _, err := cfg.DB.Exec(ctx, "DROP EXTENSION IF EXISTS timescaledb"); err != nil {
					t.Fatal(err)
				}
			}
			c, err := loom.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			var report bytes.Buffer
			if err := migratecli.Run(ctx, c, []string{"apply", "--confirm"}, &report); err != nil {
				t.Fatalf("apply: %v %s", err, &report)
			}
			at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			points := []loom.SeriesRow{
				&ordersgen.SkuQuote{Sku: "B", Source: "shop", ObservedAt: at, PriceCents: 7},
				&ordersgen.SkuQuote{Sku: "A", Source: "shop", ObservedAt: at, PriceCents: 3},
			}
			if n, err := c.AppendSeries(ctx, "test", points...); n != 2 || err != nil {
				t.Fatalf("append = %d, %v", n, err)
			}
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if n, err := c.AppendSeries(ctx, "test", points...); n != 0 || err != nil {
				t.Fatalf("duplicate append = %d, %v", n, err)
			}
			for _, raw := range []bool{false, true} {
				b, err := c.QuerySeriesBuckets(ctx, "SkuQuote", loom.SeriesBucketQuery{Namespace: "test", Value: "price_cents", Bucket: "day", Raw: raw})
				if err != nil || len(b) != 1 || b[0].Count != 2 || b[0].Avg == nil || *b[0].Avg != 5 || b[0].Last == nil || *b[0].Last != 3 {
					t.Fatalf("raw=%v: buckets=%v, err=%v", raw, b, err)
				}
			}
			var count int
			if engine == "sqlite" {
				err := db.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_schema WHERE name GLOB 'loom_r_orders_sku_quote_*'").Scan(&count)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				if err := cfg.DB.QueryRow(ctx, "SELECT count(*) FROM pg_class WHERE relnamespace=current_schema()::regnamespace AND relname IN ('loom_r_orders_sku_quote_hour','loom_r_orders_sku_quote_day')").Scan(&count); err != nil {
					t.Fatal(err)
				}
			}
			if count != 0 {
				t.Fatalf("unexpected rollup relations: %d", count)
			}
		})
	}
}

// Applications can pass a customized or previously generated registry to New.
func TestSeriesCompressAndRollupExplicitKeyRegistry(t *testing.T) {
	for _, directive := range []string{"@compress", "@rollup"} {
		t.Run(directive, func(t *testing.T) {
			reg := orders.NewRegistry()
			for _, def := range reg.Series {
				if def.Name == "ReqSample" {
					if directive == "@compress" {
						def.CompressDays = 7
					} else {
						def.Rollups = []string{"hour"}
					}
				}
			}
			_, err := loom.New(loom.Config{Registry: reg, SQLitePath: loomtest.SQLitePath(t), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
			if err == nil {
				t.Fatalf("New accepted ReqSample with @key and %s", directive)
			}
			if !strings.Contains(err.Error(), directive+" cannot be used with @key") {
				t.Fatalf("New returned %v", err)
			}
		})
	}
}
