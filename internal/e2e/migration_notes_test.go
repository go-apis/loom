package e2e_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/orders"
)

// summaryLegacyQueryIndex is the name idx_order_summary_status_updated_at_id
// carried before the service/namespace auto-prefix amendment (ADR 0011,
// amended 2026-12-01) renamed it to summaryQueryIndex — a database
// migrated before the amendment still has an index by this name, since
// Migrate never drops an index it doesn't declare
// (TestMigrateDropsRetiredIndexes only drops two hardcoded, unrelated
// names). tables_gen.sql calls this out, next to the renamed index's own
// DDL, as a comment naming it superseded (TestEmitSupersededIndexComment).
const summaryLegacyQueryIndex = "idx_order_summary_status_updated_at_id"

func legacyQueryIndexExists(t *testing.T, ctx context.Context, pool *pgxpool.Pool) bool {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_indexes
		WHERE schemaname = current_schema() AND tablename = 'loom_t_orders_order_summary'
		  AND indexname = $1`, summaryLegacyQueryIndex).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n == 1
}

// TestMigrateLeavesSupersededIndexAlone: a database migrated before the
// service/namespace auto-prefix amendment carries the query's index
// under its pre-amendment name. Migrate only ever creates what is
// declared (ADR 0009) and drops nothing it doesn't recognize, so after
// the amendment it builds the renamed index alongside the legacy one
// rather than dropping the legacy index out from under anything still
// querying it directly — matching the superseded-index comment
// tables_gen.sql carries for reviewers.
func TestMigrateLeavesSupersededIndexAlone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pool := testDB(t, ctx)
	cli, err := loom.New(loom.Config{DB: pool, Registry: orders.NewRegistry(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	// what a database migrated before the amendment carries: the
	// query's index under its pre-amendment name and columns
	if _, err := pool.Exec(ctx, `
		CREATE INDEX `+summaryLegacyQueryIndex+` ON loom_t_orders_order_summary (status, updated_at DESC NULLS LAST, id DESC)`); err != nil {
		t.Fatal(err)
	}

	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	n, _, valid := summaryQueryIndexState(t, ctx, pool)
	if n != 1 {
		t.Fatalf("Migrate: %d indexes named %s, want 1", n, summaryQueryIndex)
	}
	if !valid {
		t.Fatalf("Migrate: index %s is not valid", summaryQueryIndex)
	}
	if !legacyQueryIndexExists(t, ctx, pool) {
		t.Fatalf("Migrate dropped %s: a database migrated before the amendment loses the index by surprise", summaryLegacyQueryIndex)
	}
}
