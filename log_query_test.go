package loom

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/go-apis/loom/internal/e2e"
)

// The log pages backwards by sequence, so events of one timestamp are each
// read once.
func TestProductGapG04(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		r := scaleDB{path: store.SQLitePath, pool: store.DB}.open(t, 2)
		if err := r.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		// Two streams take turns, and all their events share one timestamp.
		for version := 1; version <= 3; version++ {
			for worker := range 2 {
				if err := scaleAppend(t.Context(), r.Client, worker, version, version); err != nil {
					t.Fatal(err)
				}
			}
		}
		pagingExec(t, r.db, "UPDATE loom_events SET at=$1", nowUTC())

		read := func(q LogQuery) []int64 {
			t.Helper()
			rows, err := r.QueryLog(t.Context(), q)
			if err != nil {
				t.Fatal(err)
			}
			var seqs []int64
			for _, row := range rows {
				if !row.At.Equal(rows[0].At) {
					t.Fatalf("event %d is at %s, not %s", row.GlobalSeq, row.At, rows[0].At)
				}
				seqs = append(seqs, row.GlobalSeq)
			}
			return seqs
		}
		// page follows each page's last sequence until a page is empty.
		page := func(q LogQuery, next func(LogQuery) []int64) []int64 {
			t.Helper()
			var got []int64
			for range 10 {
				seqs := next(q)
				if len(seqs) == 0 {
					return got
				}
				got = append(got, seqs...)
				q.BeforeSeq = seqs[len(seqs)-1]
			}
			t.Fatalf("paging does not end: %v", got)
			return nil
		}
		check := func(name string, got, want []int64) {
			t.Helper()
			if !slices.Equal(got, want) {
				t.Errorf("%s: got %v, want %v", name, got, want)
			}
		}

		all := read(LogQuery{Ascending: true}) // oldest first, without the bound
		if len(all) != 6 {
			t.Fatalf("stored %d events, want 6", len(all))
		}
		newest := slices.Clone(all)
		slices.Reverse(newest)
		for _, limit := range []int{1, 4} {
			check(fmt.Sprintf("pages of %d", limit), page(LogQuery{Limit: limit}, read), newest)
		}
		check("pages of one stream", page(LogQuery{Limit: 1, AggregateID: scaleID(0).String()}, read),
			[]int64{all[4], all[2], all[0]})

		check("no bound", read(LogQuery{}), newest)
		check("before the first", read(LogQuery{BeforeSeq: all[0]}), nil)
		check("below every sequence", read(LogQuery{BeforeSeq: -1}), nil)
		check("ascending", read(LogQuery{BeforeSeq: all[3], Ascending: true}), all[:3])
		check("between", read(LogQuery{AfterSeq: all[0], BeforeSeq: all[4]}), []int64{all[3], all[2], all[1]})

		check("GET /events", page(LogQuery{Limit: 1}, func(q LogQuery) []int64 {
			t.Helper()
			w := httptest.NewRecorder()
			r.HTTPHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet,
				fmt.Sprintf("/events?limit=%d&before_seq=%d", q.Limit, q.BeforeSeq), nil))
			var body struct{ Items []LogEntry }
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != http.StatusOK {
				t.Fatalf("status %d, %v: %s", w.Code, err, w.Body)
			}
			var seqs []int64
			for _, row := range body.Items {
				seqs = append(seqs, row.GlobalSeq)
			}
			return seqs
		}), newest)
	})
}
