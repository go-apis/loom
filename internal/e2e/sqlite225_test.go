package e2e_test

import (
	"database/sql"
	"encoding/json"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/orders"
	ordersgen "github.com/go-apis/loom/internal/e2e/orders/loomgen"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
)

func openOrders225(t *testing.T, cfg loom.Config) *loom.Client {
	t.Helper()
	cfg.Registry = orders.NewRegistry()
	c, err := loom.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

// Exercise the registry as shipped by the generator, including its Values
// callbacks and the nested JSON column in the batch-loaded projection state.
func TestRoadmapSqlite225GeneratedRegistry(t *testing.T) {
	for _, engine := range []string{"sqlite", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			cfg := loom.Config{Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")}
			if engine == "sqlite" {
				cfg.SQLitePath = loomtest.SQLitePath(t)
			} else {
				cfg.DB = loomtest.Postgres(t)
			}
			c := openOrders225(t, cfg)
			order := loom.CommandBase{Namespace: "shop", AggregateID: uuid.New()}
			items := []ordersgen.OrderItem{{Sku: "kit", Quantity: 2, PriceCents: 350}}
			if err := c.Dispatch(ctx, &ordersgen.PlaceOrder{CommandBase: order, CustomerId: uuid.New(), Currency: "USD", Items: items}); err != nil {
				t.Fatal(err)
			}
			if err := c.Dispatch(ctx, &ordersgen.CancelOrder{CommandBase: order, Reason: "returned"}); err != nil {
				t.Fatal(err)
			}
			if err := c.RebuildOnline(ctx, "orderSummary", &loom.RebuildOnlineOptions{BatchSize: 1}); err != nil {
				t.Fatal(err)
			}
			at := time.Date(1969, 12, 31, 23, 59, 59, 999999000, time.UTC)
			for _, sku := range []string{"Kit_25%", "KitX250"} {
				n, err := c.AppendSeries(ctx, "shop", &ordersgen.SkuPrice{Sku: sku, Source: "store", PriceCents: 350, ObservedAt: at})
				if n != 1 || err != nil {
					t.Fatalf("append %q = %d, %v", sku, n, err)
				}
			}
			c = openOrders225(t, cfg)
			row, err := c.Entity(ctx, "OrderSummary", "shop", order.AggregateID)
			if err != nil {
				t.Fatal(err)
			}
			summary, ok := row.(*ordersgen.OrderSummary)
			if !ok || summary.Status != ordersgen.OrderStatusCancelled || summary.Reason != "returned" || summary.TotalCents != 700 || !slices.Equal(summary.Items, items) {
				t.Fatalf("reopened projection = %#v", row)
			}
			t.Run("escaped_like", func(t *testing.T) {
				q := loom.SeriesQuery{Namespace: "shop", Since: at, Until: at.Add(time.Microsecond),
					Filters: []loom.Filter{{Field: "sku", Op: "like", Value: `kit\_25\%`}}}
				points, err := c.QuerySeries(ctx, "SkuPrice", q)
				if err != nil || len(points) != 1 {
					t.Fatalf("literal wildcard match = %v, %v", points, err)
				}
				var got ordersgen.SkuPrice
				if err := json.Unmarshal(points[0].Data, &got); err != nil || got.Sku != "Kit_25%" || !got.ObservedAt.Equal(at) {
					t.Fatalf("reopened series point = %s, %v", points[0].Data, err)
				}
			})
			t.Run("unsupported_percentiles", func(t *testing.T) {
				for _, p := range []float64{0, 100, math.Inf(-1), math.Inf(1), math.NaN()} {
					_, err := c.QuerySeriesBuckets(ctx, "SkuPrice", loom.SeriesBucketQuery{Namespace: "empty", Bucket: "all", Value: "price_cents", Percentiles: []float64{p}})
					if err == nil || !strings.Contains(err.Error(), "out of range") {
						t.Errorf("percentile %v: want range error, got %v", p, err)
					}
				}
			})
		})
	}
}

func TestRoadmapSqlite225RetainedSeriesReopen(t *testing.T) {
	ctx := t.Context()
	cfg := loom.Config{SQLitePath: loomtest.SQLitePath(t), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")}
	c := openOrders225(t, cfg)
	// A row just outside the UTC retention window expires. The newer
	// row remains inside the window even if Migrate runs after midnight.
	id := uuid.New()
	cutoff := time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, -30)
	kept := cutoff.AddDate(0, 0, 1)
	for _, ts := range []time.Time{cutoff.Add(-time.Microsecond), kept} {
		n, err := c.AppendSeries(ctx, "shop", &ordersgen.ReqSample{SampleId: id, Route: "/", At: ts, DurationMs: 1})
		if err != nil || n != 1 {
			t.Fatalf("append at %v = %d, %v", ts, n, err)
		}
	}
	c = openOrders225(t, cfg)
	db, err := sql.Open("sqlite", cfg.SQLitePath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var column string
	if err := db.QueryRowContext(ctx, "SELECT name FROM pragma_index_info('loom_s_orders_req_sample_time')").Scan(&column); err != nil || column != "at" {
		t.Fatalf("retained series time index = %q, %v", column, err)
	}
	points, err := c.QuerySeries(ctx, "ReqSample", loom.SeriesQuery{Namespace: "shop"})
	if err != nil || len(points) != 1 {
		t.Fatalf("retention on reopen = %v, %v", points, err)
	}
	var sample ordersgen.ReqSample
	if err := json.Unmarshal(points[0].Data, &sample); err != nil || !sample.At.Equal(kept) || sample.SampleId != id {
		t.Fatalf("retained sample = %s, %v", points[0].Data, err)
	}
}

// An earlier release declared fewer columns. Its observations and folded
// rows have no corresponding events in this fixture: Migrate must preserve
// the stored data while installing new columns and an index that uses one.
func TestRoadmapSqlite225AdditiveRegistry(t *testing.T) {
	ctx := t.Context()
	path := loomtest.SQLitePath(t)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const earlierSchema = `
CREATE TABLE loom_t_orders_order_summary (
	service text NOT NULL, namespace text NOT NULL, id text NOT NULL,
	total_cents bigint, updated_at timestamp NOT NULL,
	PRIMARY KEY (service, namespace, id)
);
CREATE TABLE loom_s_orders_sku_price (
	service text NOT NULL, namespace text NOT NULL, sku text NOT NULL,
	source text NOT NULL, observed_at timestamptz NOT NULL, price_cents bigint,
	PRIMARY KEY (service, namespace, sku, source, observed_at)
);
INSERT INTO loom_s_orders_sku_price VALUES ('orders', 'shop', 'kit', 'store', 0, 350);
`
	if _, err := db.ExecContext(ctx, earlierSchema); err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	if _, err := db.ExecContext(ctx, "INSERT INTO loom_t_orders_order_summary VALUES ('orders','shop',?,700,0)", id.String()); err != nil {
		t.Fatal(err)
	}

	c := openOrders225(t, loom.Config{SQLitePath: path, Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	rows, err := c.QueryEntities(ctx, "OrderSummary", loom.Query{Namespace: "shop", Fields: []string{"total_cents", "status"}})
	if err != nil || len(rows) != 1 || rows[0].ID != id.String() {
		t.Fatalf("migrated order = %v, %v", rows, err)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(rows[0].Data, &doc); err != nil || string(doc["total_cents"]) != "700" || string(doc["status"]) != "null" {
		t.Fatalf("order fields after migration = %s, %v", rows[0].Data, err)
	}
	points, err := c.QuerySeries(ctx, "SkuPrice", loom.SeriesQuery{Namespace: "shop"})
	if err != nil || len(points) != 1 {
		t.Fatalf("migrated observations = %v, %v", points, err)
	}
	var price map[string]json.RawMessage
	if err := json.Unmarshal(points[0].Data, &price); err != nil || string(price["price_cents"]) != "350" || string(price["note"]) != "null" {
		t.Fatalf("series fields after migration = %s, %v", points[0].Data, err)
	}
	var columns string
	const indexColumns = `SELECT group_concat(name, ',' ORDER BY seqno) FROM pragma_index_info('idx_order_summary_service_namespace_status_updated_at_id')`
	if err := db.QueryRowContext(ctx, indexColumns).Scan(&columns); err != nil || columns != "service,namespace,status,updated_at,id" {
		t.Fatalf("new index columns = %q, %v", columns, err)
	}
}
