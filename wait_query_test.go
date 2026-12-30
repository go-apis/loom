package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// A scan of the overdue waits of a scope reads each once through Pages,
// however many share a deadline and wherever the pages end.
func TestProductGapG21(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		look := func(context.Context) ([]Command, error) { return nil, nil }
		open := func(service string) *Client {
			t.Helper()
			c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1, Registry: &Registry{
				Service: service, Aggregates: []*AggregateDef{{Name: "Order", Look: look}, {Name: "Refund", Look: look}, {Name: "Plain"}},
			}})
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			return c
		}
		c, other := open("waits"), open("waits_other")

		// The deadlines differ by less than a microsecond, and in how many
		// digits their text has.
		cutoff := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
		early, late := cutoff.Add(-500*time.Millisecond), cutoff.Add(time.Nanosecond)
		ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
		label := func(aggregate, ns string, id uuid.UUID, name string) string {
			return fmt.Sprintf("%s|%s|%d|%s", aggregate, ns, slices.Index(ids, id), name)
		}
		hold := func(c *Client, aggregate, ns string, id uuid.UUID, name string, deadline time.Time) string {
			t.Helper()
			if err := c.Wait(t.Context(), aggregate, ns, id, Wait{Name: name, Owner: "someone", Deadline: deadline}); err != nil {
				t.Fatal(err)
			}
			return label(aggregate, ns, id, name)
		}
		var overdue, future, elsewhere, refunds []string
		for _, id := range ids {
			overdue = append(overdue,
				hold(c, "Order", "a/b", id, "tied/1", cutoff), hold(c, "Order", "a/b", id, "tied 2", cutoff),
				hold(c, "Order", "a/b", id, "early", early))
			future = append(future, hold(c, "Order", "a/b", id, "late", late), hold(c, "Order", "a/b", id, "far", cutoff.AddDate(1000, 0, 0)))
			elsewhere = append(elsewhere, hold(c, "Order", "a", id, "tied/1", cutoff))
			refunds = append(refunds, hold(c, "Refund", "a/b", id, "tied/1", cutoff))
			hold(other, "Order", "a/b", id, "tied/1", cutoff)
		}

		walk := func(t *testing.T, aggregate string, q Query) (got []string, deadlines []time.Time) {
			t.Helper()
			for page, err := range Pages(t.Context(), c.ListWaits(aggregate), q) {
				if err != nil {
					t.Fatal(err)
				}
				if len(page) > q.Limit {
					t.Fatalf("a page of %d rows, limit %d", len(page), q.Limit)
				}
				for _, row := range page {
					var w LoopWait
					if err := json.Unmarshal(row.Data, &w); err != nil {
						t.Fatal(err)
					}
					if w.Owner != "someone" || row.Namespace != w.Namespace {
						t.Fatalf("row %+v holds %+v", row, w)
					}
					got = append(got, label(w.Aggregate, w.Namespace, w.ID, w.Name))
					deadlines = append(deadlines, w.Deadline)
				}
			}
			return got, deadlines
		}
		same := func(t *testing.T, got []string, want ...[]string) {
			t.Helper()
			got, all := slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(slices.Concat(want...)))
			if !slices.Equal(got, all) {
				t.Errorf("read %q\nwant %q", got, all)
			}
		}
		// The cutoff is given in another zone: it is an instant.
		by := func(op string, at time.Time) []Filter {
			return []Filter{{Field: "deadline", Op: op, Value: at.In(time.FixedZone("", 3600)).Format(time.RFC3339Nano)}}
		}

		for _, order := range []string{"", "deadline", "-deadline"} {
			for _, limit := range []int{1, 2, 3, 4, 100} {
				t.Run(fmt.Sprintf("order %q limit %d", order, limit), func(t *testing.T) {
					got, deadlines := walk(t, "Order", Query{Namespace: "a/b", OrderBy: order, Limit: limit, Filters: by("lte", cutoff)})
					same(t, got, overdue)
					if order == "-deadline" {
						slices.Reverse(deadlines)
					}
					if order != "" && !slices.IsSortedFunc(deadlines, time.Time.Compare) {
						t.Errorf("deadlines out of order: %v", deadlines)
					}
				})
			}
		}

		t.Run("scopes", func(t *testing.T) {
			q := Query{Namespace: "a/b", OrderBy: "deadline", Limit: 2}
			got, _ := walk(t, "Order", q)
			same(t, got, overdue, future)
			q.Filters = by("gt", cutoff)
			got, _ = walk(t, "Order", q)
			same(t, got, future)
			q.Filters = by("lte", cutoff)
			got, _ = walk(t, "Refund", q)
			same(t, got, refunds)
			got, _ = walk(t, "", q)
			same(t, got, overdue, refunds)
			// The same instance and wait name in two namespaces.
			q.Namespace, q.AllNamespaces = "", true
			got, _ = walk(t, "", q)
			same(t, got, overdue, refunds, elsewhere)
		})

		t.Run("every", func(t *testing.T) {
			rows, err := Every(t.Context(), c.ListWaits("Order"), Query{Namespace: "a/b", Limit: 2, Filters: by("lte", cutoff)})
			if err != nil || len(rows) != len(overdue) {
				t.Errorf("read %d waits, %v; want %d", len(rows), err, len(overdue))
			}
		})

		t.Run("deadline moved during the walk", func(t *testing.T) {
			var got []string
			for page, err := range Pages(t.Context(), c.ListWaits("Refund"), Query{Namespace: "a/b", Limit: 1}) {
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, page[0].ID)
				for _, id := range ids {
					hold(c, "Refund", "a/b", id, "tied/1", cutoff.Add(time.Duration(len(got))*time.Hour))
				}
			}
			if slices.Sort(got); len(slices.Compact(slices.Clone(got))) != len(ids) || len(got) != len(ids) {
				t.Errorf("read %q, want each of %d waits once", got, len(ids))
			}
		})

		// Rows this build does not write: a deadline with an offset, one
		// without any, and no list.
		t.Run("stored forms", func(t *testing.T) {
			for i, waits := range []string{
				`[{"name":"offset","owner":"someone","deadline":"2026-03-04T06:06:07+01:00"},{"name":"none","owner":"someone"}]`, `null`,
			} {
				hold(c, "Order", "old", ids[i], "x", cutoff)
				pagingExec(t, c.db, `UPDATE loom_loop_due SET waits=$1 WHERE service='waits' AND namespace='old' AND aggregate_id=$2`, waits, ids[i])
			}
			q := Query{Namespace: "old", OrderBy: "deadline", Limit: 1}
			got, _ := walk(t, "Order", q)
			same(t, got, []string{label("Order", "old", ids[0], "none"), label("Order", "old", ids[0], "offset")})
			q.Filters = by("lte", cutoff)
			got, deadlines := walk(t, "Order", q)
			same(t, got, []string{label("Order", "old", ids[0], "offset")})
			if len(deadlines) == 1 && !deadlines[0].Equal(cutoff) {
				t.Errorf("deadline %s, want %s", deadlines[0], cutoff)
			}
		})

		t.Run("refused", func(t *testing.T) {
			for name, tc := range map[string]struct {
				aggregate string
				q         Query
			}{
				"no namespace":   {"Order", Query{}},
				"not a loop":     {"Plain", Query{Namespace: "a"}},
				"unknown filter": {"Order", Query{Namespace: "a", Filters: []Filter{{Field: "owner", Op: "eq", Value: "x"}}}},
				"unknown op":     {"Order", Query{Namespace: "a", Filters: []Filter{{Field: "deadline", Op: "like", Value: "x"}}}},
				"bad cutoff":     {"Order", Query{Namespace: "a", Filters: []Filter{{Field: "deadline", Op: "lte", Value: "x"}}}},
				"unknown order":  {"Order", Query{Namespace: "a", OrderBy: "owner"}},
				"fields":         {"Order", Query{Namespace: "a", Fields: []string{"name"}}},
				"bad cursor":     {"Order", Query{Namespace: "a", After: &Cursor{ID: "x"}}},
				"bad cursor at":  {"Order", Query{Namespace: "a", OrderBy: "deadline", After: &Cursor{ID: "Order/a/" + ids[0].String() + "/x", Value: "x"}}},
			} {
				if rows, err := c.QueryWaits(t.Context(), tc.aggregate, tc.q); err == nil {
					t.Errorf("%s: read %d rows, want an error", name, len(rows))
				}
			}
		})
	})
}
