package e2e_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/go-apis/loom"
	migratecli "github.com/go-apis/loom/cli/migrate"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/billing"
	"github.com/go-apis/loom/internal/e2e/orders"
	"github.com/go-apis/loom/internal/e2e/replayfixture"
	"github.com/go-apis/loom/loomtest"
)

func TestRoadmapMigrationCatalog(t *testing.T) {
	for _, engine := range []string{"sqlite", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			ctx := context.Background()
			cfg := loom.Config{Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")}
			var exec func(string) error
			var count func(string) (int, error)
			if engine == "sqlite" {
				cfg.SQLitePath = loomtest.SQLitePath(t)
				db, err := sql.Open("sqlite", cfg.SQLitePath)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				count = func(q string) (int, error) { var n int; err := db.QueryRowContext(ctx, q).Scan(&n); return n, err }
				exec = func(q string) error { _, err := db.ExecContext(ctx, q); return err }
			} else {
				cfg.DB = loomtest.Postgres(t)
				count = func(q string) (int, error) { var n int; err := cfg.DB.QueryRow(ctx, q).Scan(&n); return n, err }
				exec = func(q string) error { _, err := cfg.DB.Exec(ctx, q); return err }
			}
			run := func(q string) {
				t.Helper()
				if err := exec(q); err != nil {
					t.Fatal(err)
				}
			}
			run("SELECT 1") // Open the fresh SQLite file before read-only inspection.
			c, err := loom.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			plan := func() loom.MigrationPlan {
				t.Helper()
				p, err := c.MigrationPlan(ctx)
				if err != nil {
					t.Fatal(err)
				}
				return p
			}
			want := func(p loom.MigrationPlan, object, action string) {
				t.Helper()
				for _, f := range p.Changes {
					if f.Object == object && f.Action == action {
						return
					}
				}
				t.Fatalf("missing %s %s in %+v", action, object, p)
			}
			empty := plan()
			for _, name := range []string{"loom_events", "loom_event_archive", "loom_t_orders_order_summary", "loom_s_orders_sku_price"} {
				want(empty, name, "create_table")
			}
			if !reflect.DeepEqual(empty, plan()) {
				t.Fatal("catalog changed during plan")
			}
			catalogQuery := "SELECT count(*) FROM sqlite_schema WHERE name='loom_events'"
			if engine == "postgres" {
				catalogQuery = "SELECT count(*) FROM pg_class WHERE relname='loom_events' AND relnamespace=current_schema()::regnamespace"
			}
			if n, err := count(catalogQuery); err != nil || n != 0 {
				t.Fatalf("plan created loom_events: count=%d error=%v", n, err)
			}
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if p := plan(); p.Status != "current" {
				t.Fatalf("after Migrate: %+v", p)
			}
			// A second registry needs only its own objects once core is installed.
			other := cfg
			other.Registry = billing.NewRegistry()
			other.Keys = testKeys(t)
			billingClient, err := loom.New(other)
			if err != nil {
				t.Fatal(err)
			}
			b, err := billingClient.MigrationPlan(ctx)
			if err != nil {
				t.Fatal(err)
			}
			// Those are its one table and, since it has a ledger and orders has none, the
			// tables and indexes of a ledger without totals: each once, and nothing else.
			want(b, "loom_t_billing_payee", "create_table")
			var got []string
			for _, change := range b.Changes {
				got = append(got, change.Action+" "+change.Object)
			}
			if own := []string{
				"create_table loom_ledger_accounts",
				"create_table loom_ledger_balances",
				"create_table loom_ledger_batch_refusals",
				"create_table loom_ledger_entries",
				"create_table loom_ledger_pending",
				"create_table loom_ledger_transfers",
				"create_table loom_ledgers",
				"create_table loom_t_billing_payee",
				"create_index loom_ledger_balances_held",
				"create_index loom_ledger_entries_replaces",
				"create_index loom_ledger_entries_transfer",
				"create_index loom_ledger_pending_seq",
			}; !reflect.DeepEqual(got, own) {
				t.Fatalf("billing's changes are %q\nwant %q", got, own)
			}
			if err := billingClient.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if p := plan(); p.Status != "current" {
				t.Fatalf("another service changed orders plan: %+v", p)
			}
			run("CREATE TABLE another_service (v text)")
			run("ALTER TABLE loom_events DROP COLUMN archive_state")
			want(plan(), "loom_events.archive_state", "add_column")
			run("ALTER TABLE loom_s_orders_sku_price DROP COLUMN note")
			run("ALTER TABLE loom_t_orders_order_summary DROP COLUMN reason")
			run("ALTER TABLE loom_events DROP COLUMN actor")
			idx := "idx_order_summary_service_namespace_status_updated_at_id"
			run("DROP INDEX " + idx)
			run("CREATE INDEX " + idx + " ON another_service(v)")
			p := plan()
			want(p, "loom_s_orders_sku_price.note", "add_column")
			want(p, "loom_t_orders_order_summary.reason", "add_column")
			want(p, "loom_events.actor", "review")
			want(p, idx, "review")
			run("DROP INDEX " + idx)
			run("CREATE INDEX " + idx + " ON loom_t_orders_order_summary (id)")
			want(plan(), idx, "review")
			run("ALTER TABLE loom_s_orders_sku_price ADD COLUMN note integer")
			want(plan(), "loom_s_orders_sku_price.note", "review")
			run("ALTER TABLE loom_shred_epochs RENAME TO old_epochs")
			run("CREATE TABLE loom_shred_epochs (service text,epoch bigint NOT NULL DEFAULT 123,local_only text)")
			shape := plan()
			want(shape, "loom_shred_epochs", "review")
			want(shape, "loom_shred_epochs.epoch", "review")
			want(shape, "loom_shred_epochs.local_only", "review")
			if p.Status != "review" {
				t.Fatalf("status %s", p.Status)
			}
		})
	}
}

// TestMigrateApplyUpgradesV0223: the deployment command takes the store that v0.223.0 left to this release. Whatever this one adds is
// planned as an addition, since apply refuses all else, and a receipt of the old build keeps what it says.
func TestMigrateApplyUpgradesV0223(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := madeByV0223(t, store)
		c := replayClient(t, s, replayfixture.NewOutside(time.Now()))
		raw := openRaw(t, s) // after the client, which gives SQLite the now() of the defaults
		raw.exec(t, `INSERT INTO loom_dedup (service, process, event_key) VALUES ('release', 'announce', 'billing:7')`)
		run := func(args ...string) (plan loom.MigrationPlan) {
			t.Helper()
			var out bytes.Buffer
			err := migratecli.Run(t.Context(), c, args, &out)
			if e := json.Unmarshal(out.Bytes(), &plan); e != nil {
				t.Fatalf("%v: %v, %v", args, err, e)
			}
			for _, change := range plan.Changes {
				if change.Action == "review" {
					t.Errorf("%v: %+v", args, change)
				}
			}
			if err != nil {
				t.Fatalf("%v: %v", args, err)
			}
			return plan
		}
		plan := run("plan")
		for _, added := range []string{"loom_dedup.event", "loom_dedup.dismissed"} {
			if !slices.ContainsFunc(plan.Changes, func(c loom.MigrationChange) bool { return c.Object == added && c.Action == "add_column" }) {
				t.Errorf("the plan does not add %s", added)
			}
		}
		for range 2 {
			run("apply", "--confirm")
			if plan := run("verify"); plan.Status != "current" || len(plan.Changes) != 0 {
				t.Fatalf("after apply: %+v", plan)
			}
		}
		before := state(t, s)
		run("apply", "--confirm")
		if diff := changed(before, state(t, s)); len(diff) != 0 {
			t.Errorf("another apply changed the store: %v", diff)
		}
		raw.exec(t, `INSERT INTO loom_dedup (service, process, event_key) VALUES ('release', 'announce', 'billing:8')`) // as v0.223.0 beside this release
		if got := raw.strings(t, `SELECT event_key FROM loom_dedup WHERE event_key LIKE 'billing:%' AND event IS NULL AND NOT dismissed ORDER BY event_key`); !slices.Equal(got, []string{"billing:7", "billing:8"}) {
			t.Errorf("the receipts of v0.223.0 that say neither an event nor a dismissal are %v", got)
		}
	})
}
