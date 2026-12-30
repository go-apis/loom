package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// Series rows appended in a dispatch commit with the events of the commands
// beside them, or none of them do.
func TestProductGapG37(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		open := func(t *testing.T) *Client {
			t.Helper()
			reg := watchedRegistry("series_test")
			reg.Series = []*SeriesDef{sqliteSeriesTestDef(3, false), quoteTestDef(0)}
			// a stored row is read back into a pointer
			values := reg.Series[0].Values
			reg.Series[0].Values = func(row SeriesRow) []any {
				if p, ok := row.(*sqliteSeriesTestRow); ok {
					row = *p
				}
				return values(row)
			}
			c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg, Generation: -1})
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			return c
		}
		touch := func(err error) *watchedCmd {
			return &watchedCmd{CommandBase: CommandBase{Namespace: "a", AggregateID: uuid.New()}, aggregate: "Box", events: []any{&watchedMade{}}, err: err}
		}
		today := time.Now().UTC().Truncate(24 * time.Hour)
		price := func(sku string, days int) sqliteSeriesTestRow {
			return sqliteSeriesTestRow{SKU: sku, Store: "x", At: today.AddDate(0, 0, days), Price: f64(1.5), Meta: map[string]any{"by": "me"}}
		}
		rows := func(ns string, rows ...SeriesRow) *SeriesAppend { return &SeriesAppend{Namespace: ns, Rows: rows} }
		// want checks how many rows a namespace has in each series, and how
		// many events the log has, read outside any dispatch.
		want := func(t *testing.T, c *Client, ns string, prices, quotes, events int) {
			t.Helper()
			for series, n := range map[string]int{"prices": prices, "quotes": quotes} {
				if got, err := c.QuerySeries(t.Context(), series, SeriesQuery{Namespace: ns}); err != nil || len(got) != n {
					t.Fatalf("%s = %+v, %v; want %d rows", series, got, err, n)
				}
			}
			if got, err := c.QueryLog(t.Context(), LogQuery{Limit: 1000}); err != nil || len(got) != events {
				t.Fatalf("log = %+v, %v; want %d events", got, err, events)
			}
		}
		c := open(t)
		refused := errors.New("refused")

		t.Run("rejected then retried", func(t *testing.T) {
			reject := touch(refused)
			for _, two := range [][]Command{
				{rows("a", price("one", 0), price("two", 0))},
				{rows("a", price("one", 0)), rows("a", quoteTestRow{price("two", 0)})},
				// days ahead of every partition, one after the table is in use
				{rows("a", price("one", 0)), rows("a", price("two", 30))},
			} {
				for _, batch := range [][]Command{
					append(append([]Command{touch(nil)}, two...), reject),
					append(append([]Command{}, two...), touch(nil), reject),
				} {
					if err := c.Dispatch(t.Context(), batch...); !errors.Is(err, refused) {
						t.Fatalf("Dispatch = %v", err)
					}
					want(t, c, "a", 0, 0, 0)
				}
			}

			batch := []Command{touch(nil), rows("a", price("one", 0), price("two", 1)), rows("a", quoteTestRow{price("one", 0)}), reject}
			if err := c.Dispatch(t.Context(), batch...); !errors.Is(err, refused) {
				t.Fatalf("Dispatch = %v", err)
			}
			want(t, c, "a", 0, 0, 0)
			// the same batch, accepted; nothing shows until the commit
			reject.err = nil
			if err := c.dispatch(t.Context(), nil, func(ctx context.Context, tx Tx) error {
				var n int
				if err := tx.QueryRow(ctx, `SELECT count(*) FROM `+sqliteSeriesTestTable).Scan(&n); err != nil || n != 2 {
					return fmt.Errorf("the transaction has %d rows, %v", n, err)
				}
				if c.pool != nil { // SQLite has one connection, which this holds
					want(t, c, "a", 0, 0, 0)
				}
				return nil
			}, batch...); err != nil {
				t.Fatal(err)
			}
			want(t, c, "a", 2, 1, 2)
			// rows sent again are the ones stored
			if err := c.Dispatch(t.Context(), batch[1], batch[2]); err != nil {
				t.Fatal(err)
			}
			want(t, c, "a", 2, 1, 2)
		})

		t.Run("refused appends", func(t *testing.T) {
			for text, bad := range map[string]Command{
				"needs a namespace":      rows("", price("one", 0)),
				"unknown series shelf":   rows("bad", shelfTestRow{}),
				"unsupported type: chan": rows("bad", price("one", 0), sqliteSeriesTestRow{SKU: "c", At: today, Meta: map[string]any{"c": make(chan int)}}),
			} {
				if err := c.Dispatch(t.Context(), touch(nil), rows("bad", price("first", 0)), bad); err == nil || !strings.Contains(err.Error(), text) {
					t.Errorf("Dispatch = %v, want %q", err, text)
				}
			}
			if c.pool != nil { // older than any partition may be
				if err := c.Dispatch(t.Context(), touch(nil), rows("bad", price("old", -40))); err == nil || !isMissingPartition(err) {
					t.Errorf("Dispatch = %v", err)
				}
			}
			want(t, c, "bad", 0, 0, 2)
		})

		// Dispatches that need the same new partitions at once, with an append
		// outside any dispatch, wait for each other.
		t.Run("concurrent partitions", func(t *testing.T) {
			// in a table the same dispatch has written to already
			if err := c.Dispatch(t.Context(), rows("days", price("one", 0)), rows("days", price("two", 30))); err != nil {
				t.Fatal(err)
			}
			want(t, c, "days", 2, 0, 2)
			other := open(t)
			const n = 9
			var wg sync.WaitGroup
			errs := make([]error, n)
			for i := range n {
				wg.Go(func() {
					row := price(fmt.Sprint(i), 50)
					switch i % 3 {
					case 0:
						errs[i] = c.Dispatch(t.Context(), touch(nil), rows("race", row))
					case 1:
						errs[i] = other.Dispatch(t.Context(), rows("race", row), touch(nil))
					default:
						_, errs[i] = other.AppendSeries(t.Context(), "race", row)
					}
				})
			}
			wg.Wait()
			if err := errors.Join(errs...); err != nil {
				t.Fatal(err)
			}
			want(t, c, "race", n, 0, 2+6)
		})

		t.Run("stored appends", func(t *testing.T) {
			stored := func(sku string) *SeriesAppend { return rows("stored", price(sku, 0)) }
			// two timers with rows of their own are two timers
			for _, sku := range []string{"t1", "t2"} {
				if err := c.Schedule(t.Context(), After(stored(sku), 0)); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := c.fireDueTimers(t.Context(), 10); err != nil {
				t.Fatal(err)
			}
			want(t, c, "stored", 2, 0, 8)
			if _, err := c.EnqueueBatch(t.Context(), "stored", []Command{stored("b")}); err != nil {
				t.Fatal(err)
			}
			if _, err := c.batchStep(t.Context()); err != nil {
				t.Fatal(err)
			}
			want(t, c, "stored", 3, 0, 8)
			plan, err := c.Plan(t.Context(), stored("p"), time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			want(t, c, "stored", 3, 0, 8)
			if err := c.RunPlan(t.Context(), "stored", plan.ID); err != nil {
				t.Fatal(err)
			}
			want(t, c, "stored", 4, 0, 8)
			got, err := c.QuerySeries(t.Context(), "prices", SeriesQuery{Namespace: "stored", Filters: []Filter{{Field: "sku", Value: "p"}}})
			if err != nil || len(got) != 1 {
				t.Fatalf("row = %+v, %v", got, err)
			}
			var row struct {
				At    time.Time
				Price float64
				Meta  map[string]any
			}
			if err := json.Unmarshal(got[0].Data, &row); err != nil || !row.At.Equal(today) || row.Price != 1.5 || row.Meta["by"] != "me" {
				t.Errorf("row = %s, %v", got[0].Data, err)
			}
		})
	})
}

// shelfTestRow is a row of a series no registry has.
type shelfTestRow struct{}

func (shelfTestRow) LoomSeries() string { return "shelf" }
