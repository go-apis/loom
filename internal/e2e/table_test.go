package e2e_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/orders"
	ordersgen "github.com/go-apis/loom/internal/e2e/orders/loomgen"
)

// TestTypedEntityTable proves the @table storage path end to end:
// OrderSummary lives in loom_t_orders_order_summary with real columns, the
// projection upserts typed values (items on a jsonb column), queries filter
// on real columns, Rebuild refolds into the table, and Migrate's diff is
// additive-only — re-adding dropped columns, erroring on type drift.
func TestTypedEntityTable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	old := orders.AutoCancelAfter
	orders.AutoCancelAfter = time.Hour
	t.Cleanup(func() { orders.AutoCancelAfter = old })

	pool := testDB(t, ctx)
	cli, err := loom.New(loom.Config{DB: pool, Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cli.Start(ctx, 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	customer := uuid.New()
	cheap, dear := uuid.New(), uuid.New()
	placeOrder(t, ctx, cli, cheap, customer, 500)
	placeOrder(t, ctx, cli, dear, customer, 9000)

	waitFor(t, ctx, "summaries projected", func() bool {
		rows, err := cli.QueryEntities(ctx, "OrderSummary", loom.Query{Namespace: "default"})
		return err == nil && len(rows) == 2
	})

	// the row is real columns, readable as plain SQL
	var status, currency string
	var cents int64
	var itemsRaw []byte
	err = pool.QueryRow(ctx, `
		SELECT "status", "currency", "total_cents", "items"
		FROM loom_t_orders_order_summary
		WHERE service='orders' AND namespace='default' AND id=$1`, dear).
		Scan(&status, &currency, &cents, &itemsRaw)
	if err != nil {
		t.Fatal(err)
	}
	if status != "placed" || currency != "USD" || cents != 9000 {
		t.Fatalf("typed columns wrong: %s %s %d", status, currency, cents)
	}
	var items []ordersgen.OrderItem
	if err := json.Unmarshal(itemsRaw, &items); err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].Sku != "widget" {
		t.Fatalf("jsonb items column wrong: %s", itemsRaw)
	}

	// filters compile to the typed column, no jsonb cast
	rows, err := cli.QueryEntities(ctx, "OrderSummary", loom.Query{
		Namespace: "default",
		Filters:   []loom.Filter{{Field: "total_cents", Op: "gte", Value: "1000"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].ID != dear.String() {
		t.Fatalf("typed filter wrong: %+v", rows)
	}

	// filtering a jsonb column is a loud error, not a silent mismatch
	if _, err := cli.QueryEntities(ctx, "OrderSummary", loom.Query{
		Namespace: "default",
		Filters:   []loom.Filter{{Field: "items", Op: "eq", Value: "x"}},
	}); err == nil || !strings.Contains(err.Error(), "not a scalar") {
		t.Fatalf("expected scalar-column error, got %v", err)
	}

	// typed reads still decode through the same doc-shaped path
	entity, err := cli.Entity(ctx, "OrderSummary", "default", cheap)
	if err != nil || entity == nil {
		t.Fatalf("Entity read: %v %v", entity, err)
	}
	if got := entity.(*ordersgen.OrderSummary).TotalCents; got != 500 {
		t.Fatalf("Entity decode wrong: %d", got)
	}

	// rebuild empties the table and refolds the log into it
	if err := cli.Rebuild(ctx, "orderSummary"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "summaries refolded after rebuild", func() bool {
		rows, err := cli.QueryEntities(ctx, "OrderSummary", loom.Query{Namespace: "default"})
		return err == nil && len(rows) == 2
	})

	// declarative diff: a dropped column comes back on Migrate…
	if _, err := pool.Exec(ctx, `ALTER TABLE loom_t_orders_order_summary DROP COLUMN "currency"`); err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var typ string
	if err := pool.QueryRow(ctx, `
		SELECT data_type FROM information_schema.columns
		WHERE table_name='loom_t_orders_order_summary' AND column_name='currency'`).Scan(&typ); err != nil {
		t.Fatalf("currency column not re-added: %v", err)
	}
	if typ != "text" {
		t.Fatalf("re-added column has type %s", typ)
	}

	// …but type drift is an error with the rebuild remediation, never an
	// ALTER TYPE behind your back
	if _, err := pool.Exec(ctx, `ALTER TABLE loom_t_orders_order_summary DROP COLUMN "currency", ADD COLUMN "currency" bigint`); err != nil {
		t.Fatal(err)
	}
	err = cli.Migrate(ctx)
	if err == nil || !strings.Contains(err.Error(), "drift") {
		t.Fatalf("expected drift error, got %v", err)
	}
}

// tableStatementCounter is a pgx tracer counting every statement a pool
// sends, like checkpoint_pg_test.go's statementCounter (package loom)
// drives directly; here it rides a plain *pgxpool.Pool over the public
// API instead.
type tableStatementCounter struct {
	mu   sync.Mutex
	sqls []string
}

func (s *tableStatementCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	s.mu.Lock()
	s.sqls = append(s.sqls, strings.Join(strings.Fields(data.SQL), " "))
	s.mu.Unlock()
	return ctx
}

func (s *tableStatementCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (s *tableStatementCounter) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.sqls
	s.sqls = nil
	return out
}

// tracedOrdersDB makes a fresh database for the test (dropped on cleanup)
// and returns two pools over it: one with tracer attached, for the loom
// client under test, and a plain one for verification reads, so those
// never show up in what the tracer captures.
func tracedOrdersDB(t *testing.T, tracer pgx.QueryTracer) (traced, plain *pgxpool.Pool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin := os.Getenv("LOOM_TEST_PG")
	if admin == "" {
		admin = "postgres://postgres:mysecret@localhost:5432/postgres"
	}
	adminPool, err := pgxpool.New(ctx, admin)
	if err != nil {
		t.Skipf("no postgres available: %v", err)
	}
	if err := adminPool.Ping(ctx); err != nil {
		adminPool.Close()
		t.Skipf("no postgres available: %v", err)
	}
	name := "loom_tbatch_" + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
	if _, err := adminPool.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		adminPool.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = adminPool.Exec(cleanCtx, "DROP DATABASE "+name+" WITH (FORCE)")
		adminPool.Close()
	})
	newPool := func(tr pgx.QueryTracer) *pgxpool.Pool {
		cfg, err := pgxpool.ParseConfig(admin)
		if err != nil {
			t.Fatal(err)
		}
		cfg.ConnConfig.Database = name
		cfg.ConnConfig.Tracer = tr
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		return pool
	}
	return newPool(tracer), newPool(nil)
}

// TestATableProjectionFoldsABatchWithOneReadAndWrite proves the @table
// fold of a batch carrying more than one event per row behaves exactly
// like folding those events one at a time, and does it with one locked
// read and one write for the whole batch rather than a round trip per
// event: every statement the batched fold step sends is captured, and
// none of them is the whole-row to_jsonb(t) read the per-event path (and
// Entity/list reads) use.
func TestATableProjectionFoldsABatchWithOneReadAndWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	old := orders.AutoCancelAfter
	orders.AutoCancelAfter = time.Hour
	t.Cleanup(func() { orders.AutoCancelAfter = old })

	counter := &tableStatementCounter{}
	traced, plain := tracedOrdersDB(t, counter)

	cli, err := loom.New(loom.Config{DB: traced, Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	const n = 50
	customer := uuid.New()
	type order struct {
		id   uuid.UUID
		want string
	}
	placed := make([]order, n)
	for i := range placed {
		placed[i].id = uuid.New()
		placeOrder(t, ctx, cli, placed[i].id, customer, int64(100+i))
	}
	// a second event per order: alternately ships or cancels it. Dispatch
	// before Start, so every event lands in the log before any projection
	// step runs — the first step then folds all 2*n of them as one batch.
	for i := range placed {
		base := loom.CommandBase{AggregateID: placed[i].id, Namespace: "default"}
		var cmd loom.Command
		if i%2 == 0 {
			cmd = &ordersgen.ShipOrder{CommandBase: base}
			placed[i].want = string(ordersgen.OrderStatusShipped)
		} else {
			cmd = &ordersgen.CancelOrder{CommandBase: base, Reason: "test"}
			placed[i].want = string(ordersgen.OrderStatusCancelled)
		}
		if err := cli.Dispatch(ctx, cmd); err != nil {
			t.Fatal(err)
		}
	}

	counter.take() // drop Migrate's and Dispatch's own statements
	if err := cli.Start(ctx, time.Second); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "every order summary folded", func() bool {
		var got int
		if err := plain.QueryRow(ctx, `SELECT count(*) FROM loom_t_orders_order_summary WHERE service='orders'`).Scan(&got); err != nil {
			t.Fatal(err)
		}
		return got == n
	})

	sqls := counter.take()
	var reads, writes int
	for _, sql := range sqls {
		if strings.Contains(sql, "to_jsonb") {
			t.Fatalf("batched @table fold step used to_jsonb: %q", sql)
		}
		if strings.Contains(sql, "FOR UPDATE OF t") {
			reads++
		}
		if strings.Contains(sql, "jsonb_to_recordset") {
			writes++
		}
	}
	if reads != 1 || writes != 1 {
		t.Fatalf("batched fold step sent %d locked reads and %d batched writes, want exactly one of each: %q", reads, writes, sqls)
	}

	// every row ends exactly as its last event left it, same as sequential
	// per-event folding would leave it
	for _, o := range placed {
		var status string
		var cents int64
		if err := plain.QueryRow(ctx, `
			SELECT status, total_cents FROM loom_t_orders_order_summary
			WHERE service='orders' AND namespace='default' AND id=$1`, o.id).Scan(&status, &cents); err != nil {
			t.Fatalf("order %s: %v", o.id, err)
		}
		if status != o.want {
			t.Fatalf("order %s: status %q, want %q", o.id, status, o.want)
		}
	}
}
