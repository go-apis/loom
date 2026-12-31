package e2e_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/orders"
	ordersgen "github.com/go-apis/loom/internal/e2e/orders/loomgen"
)

// needPG is for a test that shows nothing without PostgreSQL: SQLite has no
// deadlock and no election. A server that LOOM_TEST_PG names must be there, or
// the test fails: a skip would pass for a test that ran. Without LOOM_TEST_PG
// the test skips if no server answers at the default address, as testDB does.
func needPG(t *testing.T, ctx context.Context) {
	t.Helper()
	dsn := os.Getenv("LOOM_TEST_PG")
	named := dsn != ""
	if !named {
		dsn = "postgres://postgres:mysecret@localhost:5432/postgres"
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		if !named {
			t.Skipf("no postgres available: %v", err)
		}
		t.Fatalf("no PostgreSQL server at LOOM_TEST_PG: %v", err)
	}
	_ = conn.Close(ctx)
}

func deadlocked(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "40P01"
}

// TestMigrateBesideABusyService repeats Migrate while another client
// dispatches and runs its projections, processes and timers. No Migrate may
// fail. A dispatch may end in a deadlock, since Loom does not repeat a
// caller's dispatch, and the test reports how many did
// (docs/measurements/migrate-deadlocks.md).
func TestMigrateBesideABusyService(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	needPG(t, ctx)
	pool := testDB(t, ctx)
	client := func(pool *pgxpool.Pool) *loom.Client {
		t.Helper()
		// the triggers of a reused entity are one more step that locks tables
		c, err := loom.New(loom.Config{DB: pool, Registry: orders.NewRegistry(),
			Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local"),
			Cache: loom.CacheConfig{Entities: []string{"OrderSummary"}}})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	service := client(pool)
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := service.Start(ctx, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	deploy, err := pgxpool.NewWithConfig(ctx, pool.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(deploy.Close)
	migrator := client(deploy)

	var dispatched, deadlocks, longest atomic.Int64 // longest in ns
	done := make(chan struct{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				began := time.Now()
				err := service.Dispatch(ctx, &ordersgen.PlaceOrder{
					CommandBase: loom.CommandBase{AggregateID: uuid.New(), Namespace: "default"},
					CustomerId:  uuid.New(), Currency: "USD",
					Items: []ordersgen.OrderItem{{Sku: "widget", Quantity: 1, PriceCents: 500}},
				})
				dispatched.Add(1)
				for took := int64(time.Since(began)); ; {
					if was := longest.Load(); took <= was || longest.CompareAndSwap(was, took) {
						break
					}
				}
				switch {
				case deadlocked(err):
					deadlocks.Add(1)
				case err != nil:
					t.Errorf("dispatch: %v", err)
					return
				}
			}
		}()
	}
	const times = 60
	failed := 0
	start := time.Now()
	for i := range times {
		if err := migrator.Migrate(ctx); err != nil {
			failed++
			t.Errorf("Migrate %d: %v", i+1, err)
		}
	}
	took := time.Since(start)
	close(done)
	wg.Wait()
	if dispatched.Load() < times {
		t.Errorf("only %d dispatches beside %d calls of Migrate: the service was not busy", dispatched.Load(), times)
	}
	t.Logf("%d of %d calls of Migrate failed, and %d of %d dispatches ended in a deadlock, in %s; the longest dispatch took %s",
		failed, times, deadlocks.Load(), dispatched.Load(), took.Round(time.Millisecond), time.Duration(longest.Load()).Round(time.Millisecond))
}
