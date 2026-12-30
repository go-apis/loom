package loom

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom/internal/e2e"
)

// Maintenance needs no connection but the one that holds its lock, and lets
// both go whether it finishes or fails.
func TestProductGapG02(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			testSQLiteSeriesMaintenance(t, store.SQLitePath)
			return
		}
		cfg := store.DB.Config()
		cfg.MaxConns = 1
		one, err := pgxpool.NewWithConfig(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(one.Close)
		open := func() *Client {
			return openResourceTest(t, Config{DB: one, Generation: -1,
				Registry: &Registry{Service: "series_test", Series: []*SeriesDef{sqliteSeriesTestDef(3, false)}}})
		}
		if err := open().Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		// The functions of the first path are gone in the second.
		t.Run("function", func(t *testing.T) { testSeriesMaintenance(t, store.DB, open(), true) })
		drop := `DROP FUNCTION loom_series_maintain_series_test(integer), loom_series_partition_series_test(text, date)`
		if _, err := store.DB.Exec(t.Context(), drop); err != nil {
			t.Fatal(err)
		}
		t.Run("direct DDL", func(t *testing.T) { testSeriesMaintenance(t, store.DB, open(), false) })
	})
}

// testSeriesMaintenance runs c on its one connection and looks from outside,
// through admin. c has not looked for the functions yet.
func testSeriesMaintenance(t *testing.T, admin *pgxpool.Pool, c *Client, viaFuncs bool) {
	today := time.Now().UTC().Truncate(24 * time.Hour)
	ahead := seriesPartitionName(sqliteSeriesTestTable, today.AddDate(0, 0, 3))
	old := today.AddDate(0, 0, -45)
	expired := seriesPartitionName(sqliteSeriesTestTable, old)
	exec := func(sql string) {
		t.Helper()
		if _, err := admin.Exec(t.Context(), sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	maintain := func() error {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		err := c.MaintainSeries(ctx)
		if ctx.Err() != nil {
			t.Fatalf("maintenance waited for a second connection: %v", err)
		}
		if n := c.pool.Stat().AcquiredConns(); n != 0 {
			t.Errorf("maintenance kept %d connections", n)
		}
		var free bool
		if err := admin.QueryRow(t.Context(),
			`SELECT pg_try_advisory_xact_lock(hashtext('loom_series_retain_series_test'))`).Scan(&free); err != nil {
			t.Fatal(err)
		}
		if !free {
			t.Error("maintenance kept its lock")
		}
		return err
	}
	check := func(when string, wantAhead, wantExpired bool) {
		t.Helper()
		for name, want := range map[string]bool{ahead: wantAhead, expired: wantExpired} {
			var have bool
			if err := admin.QueryRow(t.Context(), `SELECT to_regclass($1) IS NOT NULL`, name).Scan(&have); err != nil {
				t.Fatal(err)
			}
			if have != want {
				t.Errorf("%s: partition %s exists = %v, want %v", when, name, have, want)
			}
		}
	}

	// A view on the expired partition makes its DROP fail, after the
	// partitions ahead were created.
	exec(`DROP TABLE ` + ahead)
	exec(fmt.Sprintf(`CREATE TABLE %s PARTITION OF %s FOR VALUES FROM ('%s') TO ('%s')`, expired, sqliteSeriesTestTable,
		old.Format(time.DateOnly), old.AddDate(0, 0, 1).Format(time.DateOnly)))
	exec(`CREATE VIEW series_test_blocker AS SELECT * FROM ` + expired)
	if err := maintain(); err == nil || !strings.Contains(err.Error(), "depend") {
		t.Errorf("maintenance answered %v, want the failed DROP", err)
	}
	check("after a failure", false, true)

	exec(`DROP VIEW series_test_blocker`)
	if err := maintain(); err != nil {
		t.Fatal(err)
	}
	check("after a success", true, false)
	if c.seriesFuncs.Load() != viaFuncs {
		t.Errorf("maintenance used the functions = %v, want %v", !viaFuncs, viaFuncs)
	}
}

// SQLite has no partitions and takes no lock: a failure must only leave the
// store usable.
func testSQLiteSeriesMaintenance(t *testing.T, path string) {
	c := newSQLiteSeriesClient(t, path, sqliteSeriesTestDef(3, false))
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	for _, days := range []int{-10, 0} {
		if _, err := c.AppendSeries(t.Context(), "ns", sqliteSeriesTestRow{SKU: "a", Store: "x", At: now.AddDate(0, 0, days)}); err != nil {
			t.Fatal(err)
		}
	}
	rename := func(from, to string) {
		t.Helper()
		if _, err := c.db.Exec(t.Context(), `ALTER TABLE `+from+` RENAME TO `+to); err != nil {
			t.Fatal(err)
		}
	}
	rename(sqliteSeriesTestTable, "away")
	if err := c.MaintainSeries(t.Context()); err == nil {
		t.Error("maintenance of a missing table succeeded")
	}
	rename("away", sqliteSeriesTestTable)
	if err := c.MaintainSeries(t.Context()); err != nil {
		t.Fatal(err)
	}
	points, err := c.QuerySeries(t.Context(), "prices", SeriesQuery{Namespace: "ns"})
	if err != nil || len(points) != 1 {
		t.Errorf("after maintenance: %d rows, %v; want 1", len(points), err)
	}
}
