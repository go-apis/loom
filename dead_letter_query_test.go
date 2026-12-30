package loom

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// One runner's full page of dead letters does not hide another's, and pages
// continued from their last ID cover every letter once.
func TestProductGapG58(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		keys, err := LocalKeys(make([]byte, 32)) // disposable test database only
		must(t, err)
		c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1, Registry: txnRegistry(), Keys: keys})
		must(t, c.Migrate(t.Context()))

		const page, busy, quiet = 3, "process:Busy", "process:Quiet"
		park := func(runner string) int64 {
			t.Helper()
			before, err := c.DeadLetters(t.Context(), 1000)
			must(t, err)
			must(t, c.park(t.Context(), runner, &Event{Type: "Parked", Namespace: "ns", AggregateID: uuid.New()}, errors.New("no")))
			after, err := c.DeadLetters(t.Context(), 1000)
			must(t, err)
			if len(after) != len(before)+1 || after[len(after)-1].Runner != runner {
				t.Fatalf("parked one letter for %s: %+v", runner, after)
			}
			return after[len(after)-1].ID
		}
		byRunner, all := map[string][]int64{}, []int64{}
		for _, runner := range []string{busy, busy, busy, quiet, busy, quiet, busy, quiet, quiet, busy, busy} {
			id := park(runner)
			byRunner[runner], all = append(byRunner[runner], id), append(all, id)
		}
		// another service's letter, which no query returns
		_, err = c.db.Exec(t.Context(), `
			INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('elsewhere',$1,'{}','no',1)`, quiet)
		must(t, err)

		ids := func(letters []DeadLetter) []int64 {
			out := []int64{}
			for _, l := range letters {
				out = append(out, l.ID)
			}
			return out
		}
		viaClient := func(t *testing.T, q DeadLetterQuery) []DeadLetter {
			t.Helper()
			letters, err := c.QueryDeadLetters(t.Context(), q)
			must(t, err)
			return letters
		}
		viaHTTP := func(t *testing.T, q DeadLetterQuery) []DeadLetter {
			t.Helper()
			w := httptest.NewRecorder()
			c.HTTPHandler().ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), "GET",
				fmt.Sprintf("/dead_letters?runner=%s&after_id=%d&limit=%d", q.Runner, q.AfterID, q.Limit), nil))
			var body struct {
				Items []DeadLetter `json:"items"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != http.StatusOK {
				t.Fatalf("answered %d %s (%v)", w.Code, w.Body, err)
			}
			return body.Items
		}

		for name, list := range map[string]func(*testing.T, DeadLetterQuery) []DeadLetter{"client": viaClient, "http": viaHTTP} {
			t.Run(name, func(t *testing.T) {
				// the first page of everything is the busy runner's alone
				if got := ids(list(t, DeadLetterQuery{Limit: page})); !slices.Equal(got, byRunner[busy][:page]) {
					t.Fatalf("the first page is %v, want %v", got, byRunner[busy][:page])
				}
				first := list(t, DeadLetterQuery{Runner: quiet, Limit: page})
				if !slices.Equal(ids(first), byRunner[quiet][:page]) {
					t.Fatalf("the quiet runner's first page is %+v, want %v", first, byRunner[quiet][:page])
				}
				if got := list(t, DeadLetterQuery{Runner: "process:None", Limit: page}); len(got) != 0 {
					t.Fatalf("a runner with no letters has %+v", got)
				}
				// AfterID is exclusive, also when its letter is another runner's
				for i, id := range all {
					if got := ids(list(t, DeadLetterQuery{AfterID: id})); !slices.Equal(got, all[i+1:]) {
						t.Fatalf("after %d: %v, want %v", id, got, all[i+1:])
					}
					want := slices.DeleteFunc(slices.Clone(byRunner[quiet]), func(q int64) bool { return q <= id })
					if got := ids(list(t, DeadLetterQuery{Runner: quiet, AfterID: id})); !slices.Equal(got, want) {
						t.Fatalf("the quiet runner's after %d: %v, want %v", id, got, want)
					}
				}
				for runner, want := range map[string][]int64{"": all, busy: byRunner[busy], quiet: byRunner[quiet]} {
					for limit := 1; limit <= len(all)+1; limit++ {
						got, q := []int64{}, DeadLetterQuery{Runner: runner, Limit: limit}
						for {
							letters := list(t, q)
							if len(letters) == 0 {
								break
							}
							if n := min(limit, len(want)-len(got)); len(letters) != n {
								t.Fatalf("%q by %d: a page of %d, want %d", runner, limit, len(letters), n)
							}
							for _, l := range letters {
								if runner != "" && l.Runner != runner {
									t.Fatalf("%q was given %+v", runner, l)
								}
							}
							got = append(got, ids(letters)...)
							q.AfterID = got[len(got)-1]
						}
						if !slices.Equal(got, want) {
							t.Fatalf("%q by %d: %v, want %v", runner, limit, got, want)
						}
					}
				}
			})
		}

		w := httptest.NewRecorder()
		c.HTTPHandler().ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), "GET", "/dead_letters?after_id=last", nil))
		if w.Code != http.StatusBadRequest {
			t.Fatalf("a bad after_id answered %d %s", w.Code, w.Body)
		}

		// letters parked and removed between pages leave no gap
		firstPage := viaClient(t, DeadLetterQuery{Runner: quiet, Limit: 2})
		_, err = c.db.Exec(t.Context(), `DELETE FROM loom_dead_letters WHERE id=$1`, firstPage[1].ID)
		must(t, err)
		late := park(quiet)
		rest := ids(viaClient(t, DeadLetterQuery{Runner: quiet, AfterID: firstPage[1].ID}))
		if want := append(slices.Clone(byRunner[quiet][2:]), late); !slices.Equal(rest, want) {
			t.Fatalf("continued with %v, want %v", rest, want)
		}
	})
}
