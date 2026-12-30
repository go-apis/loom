package loom

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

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

// One sequence cursor pages the log of several event types, either way.
func TestProductGapG09(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		r := scaleDB{path: store.SQLitePath, pool: store.DB}.open(t, 2)
		if err := r.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		// Three types take turns. A run of the third is longer than any page.
		if err := scaleAppend(t.Context(), r.Client, 0, 1, 12); err != nil {
			t.Fatal(err)
		}
		pagingExec(t, r.db, `UPDATE loom_events SET type=CASE
			WHEN version BETWEEN 4 AND 8 OR version=12 THEN 'C'
			WHEN version IN (1, 3, 10) THEN 'A' ELSE 'B' END`)

		type entry struct {
			seq int64
			typ string
		}
		entries := func(rows []LogEntry) []entry {
			var out []entry
			for _, row := range rows {
				out = append(out, entry{row.GlobalSeq, row.Type})
			}
			return out
		}
		read := func(q LogQuery) []entry {
			t.Helper()
			rows, err := r.QueryLog(t.Context(), q)
			if err != nil {
				t.Fatal(err)
			}
			return entries(rows)
		}
		get := func(q LogQuery) []entry {
			t.Helper()
			p := url.Values{"type": q.Types, "limit": {strconv.Itoa(q.Limit)}}
			if q.Ascending {
				p.Set("order", "asc")
			}
			if q.AfterSeq != 0 {
				p.Set("after_seq", strconv.FormatInt(q.AfterSeq, 10))
			}
			if q.BeforeSeq != 0 {
				p.Set("before_seq", strconv.FormatInt(q.BeforeSeq, 10))
			}
			w := httptest.NewRecorder()
			r.HTTPHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/events?"+p.Encode(), nil))
			var body struct{ Items []LogEntry }
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != http.StatusOK {
				t.Fatalf("status %d, %v: %s", w.Code, err, w.Body)
			}
			return entries(body.Items)
		}
		check := func(name string, got, want []entry) {
			t.Helper()
			if !slices.Equal(got, want) {
				t.Errorf("%s: got %v, want %v", name, got, want)
			}
		}

		all := read(LogQuery{Ascending: true})
		if len(all) != 12 {
			t.Fatalf("stored %d events, want 12", len(all))
		}
		only := func(types ...string) []entry {
			var out []entry
			for _, e := range all {
				if slices.Contains(types, e.typ) {
					out = append(out, e)
				}
			}
			return out
		}
		ab := only("A", "B")
		if len(ab) != 6 {
			t.Fatalf("stored %v, want 6 events of A and B", all)
		}

		for name, next := range map[string]func(LogQuery) []entry{"QueryLog": read, "GET /events": get} {
			for _, ascending := range []bool{true, false} {
				want := slices.Clone(ab)
				if !ascending {
					slices.Reverse(want)
				}
				for _, limit := range []int{1, 2, 4} {
					q := LogQuery{Types: []string{"A", "B"}, Limit: limit, Ascending: ascending}
					// Every page is full until the matching events run out.
					for page := range slices.Chunk(want, limit) {
						got := next(q)
						check(fmt.Sprintf("%s, ascending %t, page of %d", name, ascending, limit), got, page)
						if ascending {
							q.AfterSeq = page[len(page)-1].seq
						} else {
							q.BeforeSeq = page[len(page)-1].seq
						}
					}
					check(name+" past the last page", next(q), nil)
				}
			}
		}

		check("Type", read(LogQuery{Type: "A", Ascending: true}), only("A"))
		check("Type before the limit", read(LogQuery{Type: "A", Limit: 1, Ascending: true, AfterSeq: all[2].seq}), only("A")[2:])
		check("one of Types", read(LogQuery{Types: []string{"C"}, Ascending: true}), only("C"))
		check("Type and Types", read(LogQuery{Type: "A", Types: []string{"B"}, Ascending: true}), ab)
		check("a type twice", read(LogQuery{Type: "A", Types: []string{"A", "B", "B"}, Ascending: true}), ab)
		check("an unknown type", read(LogQuery{Types: []string{"D"}}), nil)
		check("empty Types", read(LogQuery{Types: []string{}, Ascending: true}), all)
		check("with other filters", read(LogQuery{Namespace: "local", Types: []string{"A", "B"},
			AggregateID: scaleID(0).String(), AfterSeq: ab[0].seq, BeforeSeq: ab[4].seq, Ascending: true}), ab[1:4])
		check("GET /events, one type", get(LogQuery{Types: []string{"A"}, Limit: 100, Ascending: true}), only("A"))
		check("GET /events, blank type", get(LogQuery{Types: []string{""}, Limit: 100, Ascending: true}), all)

		// The live tail takes the same types.
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		srv := httptest.NewServer(r.HTTPHandler())
		defer srv.Close()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/events/stream?after_seq=0&type=A&type=B", nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var streamed []entry
		for lines := bufio.NewScanner(res.Body); len(streamed) < len(ab) && lines.Scan(); {
			if data, ok := strings.CutPrefix(lines.Text(), "data: "); ok {
				var row LogEntry
				if err := json.Unmarshal([]byte(data), &row); err != nil {
					t.Fatal(err)
				}
				streamed = append(streamed, entry{row.GlobalSeq, row.Type})
			}
		}
		check("GET /events/stream", streamed, ab)
	})
}
