package loom

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// A read of every namespace pages by sort value, namespace and id: one id can
// be in two namespaces with the same value, and a cursor of value and id alone
// would skip the second. Ranks 1, 2 and 2, in namespaces A, A and B, where the
// two of rank 2 have one id, page two at a time to all three rows: in a
// projection's documents, in an aggregate's @table, in either direction, with
// and without Query.OrderNotNull, and on both stores.
func TestProductGapG71(t *testing.T) {
	first, shared := uuid.New(), uuid.New()
	rows := []struct {
		ns   string
		id   uuid.UUID
		rank int
	}{{"A", first, 1}, {"A", shared, 2}, {"B", shared, 2}}
	want := []string{"A/" + first.String(), "A/" + shared.String(), "B/" + shared.String()}

	// pages reads the rows two at a time, each page past the last row of the one before.
	pages := func(t *testing.T, c *Client, entity, order string, notNull bool) []string {
		t.Helper()
		var got []string
		var after *Cursor
		for range 5 {
			page, err := c.QueryEntities(t.Context(), entity, Query{AllNamespaces: true, OrderBy: order, OrderNotNull: notNull, Limit: 2, After: after})
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range page {
				got = append(got, r.Namespace+"/"+r.ID)
			}
			if len(page) < 2 {
				return got
			}
			cur, err := page[len(page)-1].Cursor(order)
			if err != nil {
				t.Fatal(err)
			}
			after = &cur
		}
		t.Fatalf("%s by %q: still more after 5 pages: %v", entity, order, got)
		return nil
	}
	check := func(t *testing.T, c *Client, entity string) {
		t.Helper()
		for _, order := range []string{"rank", "-rank"} {
			for _, notNull := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s by %s, not null %t", entity, order, notNull), func(t *testing.T) {
					got := pages(t, c, entity, order, notNull)
					sorted := slices.Clone(got)
					slices.Sort(sorted)
					if !slices.Equal(sorted, want) {
						t.Fatalf("paged to %v, want each of %v once", got, want)
					}
				})
			}
		}
	}

	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "sqlite", true: "postgres"}[pg], func(t *testing.T) {
			t.Run("documents", func(t *testing.T) {
				c := featureClient(t, pg, onlineRebuildRegistry(false))
				for _, r := range rows {
					pagingExec(t, c.db, putPagingDoc, c.reg.Service, r.ns, r.id, fmt.Sprintf(`{"rank":%d}`, r.rank))
				}
				check(t, c, "NoteView")
			})
			t.Run("table", func(t *testing.T) {
				reg := sqtRegistry(sqtColumns)
				c := featureClient(t, pg, reg)
				for _, r := range rows {
					if err := c.Dispatch(t.Context(), &sqtSetThing{NS: r.ns, ID: r.id, State: sqtState{Name: r.ns, N: int64(r.rank)}}); err != nil {
						t.Fatal(err)
					}
				}
				// the table's column is n
				for _, order := range []string{"n", "-n"} {
					for _, notNull := range []bool{false, true} {
						t.Run(fmt.Sprintf("by %s, not null %t", order, notNull), func(t *testing.T) {
							got := pages(t, c, "Thing", order, notNull)
							sorted := slices.Clone(got)
							slices.Sort(sorted)
							if !slices.Equal(sorted, want) {
								t.Fatalf("paged to %v, want each of %v once", got, want)
							}
						})
					}
				}
			})
		})
	}

	// A cursor given out before it kept the namespace still reads.
	t.Run("old gateway cursor", func(t *testing.T) {
		c := featureClient(t, false, onlineRebuildRegistry(false))
		for _, r := range rows {
			pagingExec(t, c.db, putPagingDoc, c.reg.Service, r.ns, r.id, fmt.Sprintf(`{"rank":%d}`, r.rank))
		}
		page, err := c.QueryEntities(t.Context(), "NoteView", Query{AllNamespaces: true, OrderBy: "rank", After: &Cursor{Value: "1", ID: first.String()}, Limit: 5})
		if err != nil || len(page) == 0 {
			t.Fatalf("%d rows, %v", len(page), err)
		}
		var doc map[string]json.RawMessage
		if err := json.Unmarshal(page[0].Data, &doc); err != nil || strings.TrimSpace(string(doc["rank"])) != "2" {
			t.Fatalf("first row past rank 1: %s, %v", page[0].Data, err)
		}
	})
}
