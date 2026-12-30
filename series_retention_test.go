package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom/internal/e2e"
)

// quoteTestRow is a row of a second series, which no test overrides.
type quoteTestRow struct{ sqliteSeriesTestRow }

func (quoteTestRow) LoomSeries() string { return "quotes" }

const quoteTestTable = "loom_s_series_test_quotes"

func quoteTestDef(retain int) *SeriesDef {
	def := sqliteSeriesTestDef(retain, false)
	def.Name, def.Table = "quotes", quoteTestTable
	def.DDL = strings.ReplaceAll(def.DDL, sqliteSeriesTestTable, quoteTestTable)
	def.PartitionDDL = strings.ReplaceAll(def.PartitionDDL, sqliteSeriesTestTable, quoteTestTable)
	values := def.Values
	def.Values = func(row SeriesRow) []any { return values(row.(quoteTestRow).sqliteSeriesTestRow) }
	return def
}

// retentionCutoff is the override of these tests: rows one and two minutes
// old lie on either side of it, which whole days could not tell apart.
const retentionCutoff = 90 * time.Second

type seriesRetentionTest struct {
	store e2e.ResourceStore
	defs  []*SeriesDef
}

func (s seriesRetentionTest) open(t *testing.T, override map[string]time.Duration) *Client {
	t.Helper()
	return openResourceTest(t, Config{DB: s.store.DB, SQLitePath: s.store.SQLitePath, Generation: -1,
		SeriesRetention: override, Registry: &Registry{Service: "series_test", Series: s.defs}})
}

func migrateRetention(t *testing.T, c *Client) *Client {
	t.Helper()
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

// appendAged gives both series a row of each age, named by it. A test may
// append an age again; wantAged looks for the ages alone.
func appendAged(t *testing.T, c *Client, ages ...time.Duration) {
	t.Helper()
	now := time.Now().UTC()
	for _, age := range ages {
		row := sqliteSeriesTestRow{SKU: age.String(), Store: "x", At: now.Add(-age)}
		if _, err := c.AppendSeries(t.Context(), "ns", row, quoteTestRow{row}); err != nil {
			t.Fatal(err)
		}
	}
}

func wantAged(t *testing.T, c *Client, when, series string, ages ...time.Duration) {
	t.Helper()
	points, err := c.QuerySeries(t.Context(), series, SeriesQuery{Namespace: "ns"})
	if err != nil {
		t.Fatal(err)
	}
	got, want := []string{}, []string{}
	for _, p := range points {
		var row struct{ SKU string }
		if err := json.Unmarshal(p.Data, &row); err != nil {
			t.Fatal(err)
		}
		got = append(got, row.SKU)
	}
	for _, age := range ages {
		want = append(want, age.String())
	}
	slices.Sort(got)
	got = slices.Compact(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("%s: %s has rows aged %v, want %v", when, series, got, want)
	}
}

func maintainRetention(t *testing.T, c *Client) {
	t.Helper()
	if err := c.MaintainSeries(t.Context()); err != nil {
		t.Fatal(err)
	}
}

const (
	young, aged, daysOld = time.Minute, 2 * time.Minute, 48 * time.Hour
)

// testShortenedRetention shortens prices from three days to 90 seconds, and
// leaves quotes at the schema's three days. between runs after Migrate.
func testShortenedRetention(t *testing.T, s seriesRetentionTest, between func(when string, prices string)) {
	override := map[string]time.Duration{"prices": retentionCutoff}
	schema := migrateRetention(t, s.open(t, nil))
	between("by the schema", "3 days")
	appendAged(t, schema, young, aged, daysOld)
	maintainRetention(t, schema)
	wantAged(t, schema, "by the schema", "prices", young, aged, daysOld)

	// Maintenance alone, as in a process that does not run Migrate.
	short := s.open(t, override)
	maintainRetention(t, short)
	wantAged(t, short, "maintained", "prices", young)
	wantAged(t, short, "maintained", "quotes", young, aged, daysOld)

	// Migrate brings what the database holds in line, and the next
	// maintenance works with that.
	appendAged(t, schema, aged, daysOld)
	short = migrateRetention(t, s.open(t, override))
	between("overridden", "00:01:30")
	maintainRetention(t, short)
	wantAged(t, short, "migrated", "prices", young)
	wantAged(t, short, "migrated", "quotes", young, aged, daysOld)

	// Without the override the schema's retention is back in force.
	schema = migrateRetention(t, s.open(t, nil))
	between("by the schema again", "3 days")
	appendAged(t, schema, aged, daysOld)
	maintainRetention(t, schema)
	wantAged(t, schema, "by the schema again", "prices", young, aged, daysOld)
}

func TestProductGapG36(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.Postgres() { // plain, even when the server ships timescale
			if _, err := store.DB.Exec(t.Context(), `DROP EXTENSION IF EXISTS timescaledb CASCADE`); err != nil {
				t.Fatal(err)
			}
		}
		s := seriesRetentionTest{store, []*SeriesDef{sqliteSeriesTestDef(3, false), quoteTestDef(3)}}
		testShortenedRetention(t, s, func(string, string) {})

		// A row past the schema's retention leaves a series that another
		// one's override does not concern.
		c := migrateRetention(t, s.open(t, map[string]time.Duration{"prices": retentionCutoff}))
		old := time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, -5)
		if store.Postgres() {
			if _, err := store.DB.Exec(t.Context(), fmt.Sprintf(`CREATE TABLE %s PARTITION OF %s FOR VALUES FROM ('%s') TO ('%s')`,
				seriesPartitionName(quoteTestTable, old), quoteTestTable, old.Format(time.DateOnly), old.AddDate(0, 0, 1).Format(time.DateOnly))); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := c.AppendSeries(t.Context(), "ns", quoteTestRow{sqliteSeriesTestRow{SKU: "old", Store: "x", At: old}}); err != nil {
			t.Fatal(err)
		}
		maintainRetention(t, c)
		wantAged(t, c, "past the schema's retention", "quotes", young, aged, daysOld)

		// The functions of a schema that no longer expires anything are gone.
		if store.Postgres() {
			s.defs = []*SeriesDef{sqliteSeriesTestDef(0, false), quoteTestDef(0)}
			migrateRetention(t, s.open(t, nil))
			var left int
			if err := store.DB.QueryRow(t.Context(), `SELECT count(*) FROM pg_proc WHERE proname LIKE 'loom\_series\_%'`).Scan(&left); err != nil || left != 0 {
				t.Errorf("%d partition functions are left, %v", left, err)
			}
		}
	})

	// A series without @retain can have a retention too.
	t.Run("without retain", func(t *testing.T) {
		e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
			s := seriesRetentionTest{store, []*SeriesDef{sqliteSeriesTestDef(0, false), quoteTestDef(0)}}
			c := migrateRetention(t, s.open(t, map[string]time.Duration{"prices": retentionCutoff}))
			if !c.hasRetainedSeries() {
				t.Error("the runner does not maintain an overridden series")
			}
			appendAged(t, c, young, aged)
			maintainRetention(t, c)
			wantAged(t, c, "without @retain", "prices", young)
			wantAged(t, c, "without @retain", "quotes", young, aged)
		})
	})

	// The session's time zone decides neither which rows a partition holds
	// nor which partitions expire. 15 hours is the most Postgres takes.
	for zone, hours := range map[string]int{"west": 15, "east": -15} {
		t.Run(zone, func(t *testing.T) {
			e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
				if store.Postgres() {
					testZonedRetention(t, store.DB, hours)
				}
			})
		})
	}

	for name, bad := range map[string]map[string]time.Duration{
		"unknown series": {"price": time.Hour},
		"zero":           {"prices": 0},
		"negative":       {"prices": -time.Hour},
		"sub-second":     {"prices": 1500 * time.Millisecond},
	} {
		if _, err := New(Config{SQLitePath: ":memory:", SeriesRetention: bad,
			Registry: &Registry{Service: "series_test", Series: []*SeriesDef{sqliteSeriesTestDef(3, false)}}}); err == nil || !strings.Contains(err.Error(), "SeriesRetention") {
			t.Errorf("%s: New answered %v", name, err)
		}
	}
}

// testZonedRetention runs on sessions whose midnight is hours after UTC's.
func testZonedRetention(t *testing.T, db *pgxpool.Pool, hours int) {
	if _, err := db.Exec(t.Context(), `DROP EXTENSION IF EXISTS timescaledb CASCADE`); err != nil {
		t.Fatal(err)
	}
	cfg := db.Config()
	cfg.ConnConfig.RuntimeParams["timezone"] = fmt.Sprintf("<zone>%+d", hours)
	zoned, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer zoned.Close()
	s := seriesRetentionTest{e2e.ResourceStore{DB: zoned}, []*SeriesDef{sqliteSeriesTestDef(3, false), quoteTestDef(3)}}
	testShortenedRetention(t, s, func(when, _ string) {
		t.Helper()
		var off int
		if err := db.QueryRow(t.Context(), `SELECT count(*) FROM (`+seriesPartitionsSQL("$1::regclass")+`) p
			WHERE starts <> date_trunc('day', starts, 'UTC') OR ends <> starts + interval '24 hours'
			OR name NOT LIKE '%' || to_char(starts AT TIME ZONE 'UTC', 'YYYYMMDD')`, sqliteSeriesTestTable).Scan(&off); err != nil || off != 0 {
			t.Errorf("%s: %d partitions are not the UTC day of their name, %v", when, off, err)
		}
	})

	// Partitions an earlier Loom made begin at the session's midnight. They
	// expire by what they hold, and new ones join them without a gap. 23
	// hours, more than any zone, has the newest rows in the partition named
	// for yesterday (west) whenever the test runs before 23:00 UTC.
	shift := time.Duration(hours/15*23) * time.Hour
	today := time.Now().UTC().Truncate(24 * time.Hour)
	for _, migrate := range []bool{false, true} {
		for _, def := range s.defs {
			sql := `DROP TABLE ` + def.Table + `; ` + def.PartitionDDL
			for d := -4; d <= 2; d++ {
				day := today.AddDate(0, 0, d)
				sql += fmt.Sprintf(`CREATE TABLE %s PARTITION OF %s FOR VALUES FROM ('%s') TO ('%s');`,
					seriesPartitionName(def.Table, day), def.Table, day.Add(shift).Format(time.RFC3339), day.Add(shift+24*time.Hour).Format(time.RFC3339))
			}
			if _, err := zoned.Exec(t.Context(), sql); err != nil {
				t.Fatal(err)
			}
		}
		when := fmt.Sprintf("earlier partitions, migrate %v", migrate)
		appendAged(t, s.open(t, nil), young, aged, daysOld)
		// Without the functions first, then with those of Migrate.
		if _, err := zoned.Exec(t.Context(), `DROP FUNCTION IF EXISTS loom_series_maintain_series_test(integer), loom_series_partition_series_test(text, date)`); err != nil {
			t.Fatal(err)
		}
		c := s.open(t, map[string]time.Duration{"prices": retentionCutoff})
		if migrate {
			migrateRetention(t, c)
		}
		maintainRetention(t, c)
		wantAged(t, c, when, "prices", young)
		wantAged(t, c, when, "quotes", young, aged, daysOld)
		for ahead := 1; ahead <= 6*24; ahead++ {
			at := time.Now().UTC().Add(time.Duration(ahead) * time.Hour)
			if _, err := c.AppendSeries(t.Context(), "ahead", sqliteSeriesTestRow{SKU: "a", Store: "x", At: at}); err != nil {
				t.Fatalf("%s: %d hours ahead: %v", when, ahead, err)
			}
		}
	}
}

// The same on TimescaleDB, where a policy holds the retention. Skips when
// the server has no such extension.
func TestProductGapG36Timescale(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return
		}
		ctx, db := t.Context(), store.DB
		if _, err := db.Exec(ctx, `CREATE EXTENSION IF NOT EXISTS timescaledb`); err != nil {
			t.Skipf("timescaledb unavailable: %v", err)
		}
		prices := sqliteSeriesTestDef(3, false)
		prices.CompressDays = 1
		s := seriesRetentionTest{store, []*SeriesDef{prices, quoteTestDef(3)}}
		policies := func(when string, want map[string]string) {
			t.Helper()
			if got := retentionPolicies(t, db); !maps.Equal(got, want) {
				t.Errorf("%s: policies %v, want %v", when, got, want)
			}
		}
		testShortenedRetention(t, s, func(when, prices string) {
			t.Helper()
			policies(when, map[string]string{sqliteSeriesTestTable: prices, quoteTestTable: "3 days"})
		})

		// As long as the schema says, but exactly.
		c := migrateRetention(t, s.open(t, map[string]time.Duration{"prices": 72 * time.Hour}))
		policies("72 hours", map[string]string{sqliteSeriesTestTable: "72:00:00", quoteTestTable: "3 days"})

		// The owner drops a chunk that is past the cutoff as a whole.
		appendAged(t, c, 30*24*time.Hour)
		maintainRetention(t, c)
		wantAged(t, c, "72 hours", "prices", young, aged, daysOld)
		var chunks int
		if err := db.QueryRow(ctx, `SELECT count(*) FROM show_chunks('`+sqliteSeriesTestTable+`', older_than => now() - INTERVAL '20 days')`).Scan(&chunks); err != nil || chunks != 0 {
			t.Errorf("%d expired chunks are left, %v", chunks, err)
		}
		if _, err := db.Exec(ctx, `DELETE FROM `+quoteTestTable+` WHERE at < now() - INTERVAL '20 days'`); err != nil {
			t.Fatal(err)
		}

		// Compressed chunks expire like the others.
		if _, err := db.Exec(ctx, `SELECT compress_chunk(ch) FROM show_chunks('`+sqliteSeriesTestTable+`') ch`); err != nil {
			t.Fatal(err)
		}
		wantAged(t, c, "compressed", "prices", young, aged, daysOld)

		// A role with DML rights only expires rows, though not chunks.
		const role = "loom_g36_app"
		if _, err := db.Exec(ctx, `DO $$ BEGIN CREATE ROLE `+role+` LOGIN PASSWORD 'pw'; EXCEPTION WHEN duplicate_object THEN NULL; END $$;
			GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO `+role); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, _ = db.Exec(context.WithoutCancel(ctx), `DROP OWNED BY `+role+`; DROP ROLE `+role)
		})
		cfg := db.Config()
		cfg.ConnConfig.User, cfg.ConnConfig.Password = role, "pw"
		app, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer app.Close()
		served := s
		served.store.DB = app
		c = served.open(t, map[string]time.Duration{"prices": retentionCutoff})
		maintainRetention(t, c)
		wantAged(t, c, "as the DML role", "prices", young)
		wantAged(t, c, "as the DML role", "quotes", young, aged, daysOld)

		// A series that keeps its rows forever has no policy.
		s.defs = []*SeriesDef{sqliteSeriesTestDef(0, false), quoteTestDef(3)}
		migrateRetention(t, s.open(t, nil))
		policies("without @retain", map[string]string{quoteTestTable: "3 days"})
	})
}

func retentionPolicies(t *testing.T, db *pgxpool.Pool) map[string]string {
	t.Helper()
	rows, err := db.Query(t.Context(), `SELECT hypertable_name::text, (config->>'drop_after')::interval::text
		FROM timescaledb_information.jobs WHERE proc_name = 'policy_retention'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var table, after string
		if err := rows.Scan(&table, &after); err != nil {
			t.Fatal(err)
		}
		if _, ok := out[table]; ok {
			t.Errorf("%s has two policies", table)
		}
		out[table] = after
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}
