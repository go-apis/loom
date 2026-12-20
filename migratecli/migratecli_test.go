package migratecli_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/url"
	"strings"
	"testing"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/orders"
	"github.com/go-apis/loom/loomtest"
	"github.com/go-apis/loom/migratecli"
)

func TestRoadmapMigratecliBoundDeployment(t *testing.T) {
	for _, engine := range []string{"sqlite", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			ctx := context.Background()
			cfg := loom.Config{Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")}
			var exec func(string) error
			var count func(string) (int, error)
			if engine == "sqlite" {
				path := loomtest.SQLitePath(t)
				cfg.SQLitePath = (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=rw"}).String()
				db, err := sql.Open("sqlite", path)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				exec = func(q string) error { _, err := db.ExecContext(ctx, q); return err }
				count = func(q string) (int, error) { var n int; err := db.QueryRowContext(ctx, q).Scan(&n); return n, err }
			} else {
				cfg.DB = loomtest.Postgres(t)
				exec = func(q string) error { _, err := cfg.DB.Exec(ctx, q); return err }
				count = func(q string) (int, error) { var n int; err := cfg.DB.QueryRow(ctx, q).Scan(&n); return n, err }
			}
			sqlExec := func(q string) {
				t.Helper()
				if err := exec(q); err != nil {
					t.Fatal(err)
				}
			}
			client, err := loom.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			// An older deployment already owns this series and its only copy of the data.
			sqlExec(`CREATE TABLE loom_s_orders_sku_price (
				service text NOT NULL, namespace text NOT NULL, observed_at timestamptz NOT NULL,
				price_cents bigint, sku text NOT NULL, source text NOT NULL,
				PRIMARY KEY (service, namespace, sku, source, observed_at))`)
			sqlExec("INSERT INTO loom_s_orders_sku_price (service,namespace,sku,source,observed_at,price_cents) VALUES ('orders','ns','item','feed',now(),875)")
			var out bytes.Buffer
			run := func(args ...string) error { out.Reset(); return migratecli.Run(ctx, client, args, &out) }
			report := func(want string, success bool, args ...string) {
				t.Helper()
				err := run(args...)
				var plan loom.MigrationPlan
				if (err == nil) != success || json.Unmarshal(out.Bytes(), &plan) != nil || plan.Status != want || plan.Engine != engine || plan.Service != "orders" {
					t.Fatalf("%s: status=%q result=%v, want %s success=%v", args[0], plan.Status, err, want, success)
				}
			}
			for _, args := range [][]string{nil, {"apply"}, {"apply", "--confirm=false"}, {"apply", "--confirm", "--confirm"}, {"verify", "--confirm"}, {"apply", "--confirm", "--sqlite", "wrong"}, {"private-arg-marker"}} {
				if err := run(args...); err == nil || strings.Contains(err.Error(), "private-arg-marker") || out.Len() != 0 {
					t.Fatalf("invalid command produced output or unsafe error")
				}
			}
			report("pending", false, "verify")
			report("pending", true, "plan")
			report("current", true, "apply", "--confirm")
			// A deployment must not run expiry as a side effect of verifying a
			// compatible catalog. Keep the row (and its Postgres day partition).
			oldTime := "946684800000000" // 2000-01-01 UTC in SQLite microseconds
			if engine == "postgres" {
				oldTime = "'2000-01-01 00:00:00+00'"
				var partitioned bool
				if err := cfg.DB.QueryRow(ctx, "SELECT relkind='p' FROM pg_class WHERE oid='loom_s_orders_req_sample'::regclass").Scan(&partitioned); err != nil {
					t.Fatal(err)
				}
				if partitioned {
					sqlExec("CREATE TABLE loom_s_orders_req_sample_p20000101 PARTITION OF loom_s_orders_req_sample FOR VALUES FROM ('2000-01-01') TO ('2000-01-02')")
				}
			}
			sqlExec("INSERT INTO loom_s_orders_req_sample (service,namespace,at,route,sample_id) VALUES ('orders','ns'," + oldTime + ",'old','00000000-0000-0000-0000-000000000002')")
			report("current", true, "apply", "--confirm")
			if n, err := count("SELECT count(*) FROM loom_s_orders_req_sample WHERE route='old'"); err != nil || n != 1 {
				t.Fatalf("confirmed apply expired existing data: count=%d err=%v", n, err)
			}
			report("current", true, "verify")
			q := "SELECT count(*) FROM loom_s_orders_sku_price WHERE sku='item' AND price_cents=875 AND note IS NULL"
			if n, err := count(q); err != nil || n != 1 {
				t.Fatalf("existing series row count=%d, err=%v", n, err)
			}
			// A current catalog must still run Migrate's stored-event compatibility checks.
			sqlExec("INSERT INTO loom_events (service,namespace,aggregate_type,aggregate_id,version,type,data) VALUES ('orders','ns','Order','00000000-0000-0000-0000-000000000001',1,'private-event-marker','{}')")
			if err := run("apply", "--confirm"); err == nil || strings.Contains(err.Error(), "private-event-marker") || out.Len() != 0 {
				t.Fatal("failed migration reported success or exposed stored data")
			}
			// A review finding blocks Migrate before it can create a missing service table.
			otherCfg := cfg
			otherCfg.Registry = &loom.Registry{Service: "other", Tables: []*loom.TableDef{{Name: "loom_t_other_sample", Entity: "Sample", DDL: "CREATE TABLE IF NOT EXISTS loom_t_other_sample (service text NOT NULL, namespace text NOT NULL, id uuid NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (service,namespace,id));"}}}
			other, err := loom.New(otherCfg)
			if err != nil {
				t.Fatal(err)
			}
			sqlExec("ALTER TABLE loom_shred_epochs ADD COLUMN local_only text")
			out.Reset()
			err = migratecli.Run(ctx, other, []string{"apply", "--confirm"}, &out)
			var drift loom.MigrationPlan
			if err == nil || json.Unmarshal(out.Bytes(), &drift) != nil || drift.Status != "review" {
				t.Fatal("review did not block apply", err)
			}
			if _, err := count("SELECT count(*) FROM loom_t_other_sample"); err == nil {
				t.Fatal("review preflight created pending table")
			}
			report("review", false, "verify")
		})
	}
}
