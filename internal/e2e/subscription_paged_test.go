package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
)

// A subscription to a list longer than its limit reaches every row, and says
// what changes, enters and leaves past the first page, all on one stream.
func TestProductGapG66(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		f := newSubFixture(t, store)
		t.Run("third row changes", f.pagedThirdRow)
		t.Run("rows enter and leave", f.pagedEnterAndLeave)
		t.Run("newest first", f.pagedNewestFirst)
		t.Run("final", f.pagedFinal)
		t.Run("refusals", f.pagedRefusals)
		t.Run("cost and document", f.pagedCostAndDocument)
		t.Run("rules and entities", func(t *testing.T) { pagedRules(t, store) })
	})
}

// livePages is a subscriber that keeps each page under its number, as the
// guide says to.
type livePages struct {
	*subStream
	pages [][]string
}

func (f *subFixture) followPages(t *testing.T, args string) *livePages {
	t.Helper()
	return &livePages{subStream: f.open(t, `partsPaged(namespace: "default", `+args+`) { ... on PartLivePage { page more rows { ... on Part { batch n } } } }`, nil)}
}

func pagedOf(batch string) string {
	return fmt.Sprintf(`where: [{field: "batch", op: EQ, value: %q}], order: "n", limit: 2`, batch)
}

// receive takes one payload and returns the number of the page it was.
func (l *livePages) receive() int {
	l.t.Helper()
	got := l.next().(map[string]any)
	page, rows := int(got["page"].(float64)), []string{}
	for _, r := range got["rows"].([]any) {
		doc := r.(map[string]any)
		rows = append(rows, fmt.Sprintf("%v%v", doc["batch"], doc["n"]))
	}
	switch {
	case page < 1 || page > len(l.pages)+1 || len(rows) > 2:
		l.t.Fatalf("page %d of %v after %v", page, rows, l.pages)
	case page > len(l.pages):
		l.pages = append(l.pages, rows)
	default:
		l.pages[page-1] = rows
	}
	if got["more"] == false {
		l.pages = l.pages[:page]
	}
	return page
}

// until receives payloads until the pages held are these.
func (l *livePages) until(want ...string) {
	l.t.Helper()
	for {
		got := make([]string, len(l.pages))
		for i, p := range l.pages {
			got[i] = strings.Join(p, " ")
		}
		if slices.Equal(got, want) {
			return
		}
		l.receive()
	}
}

func (f *subFixture) pagedThirdRow(t *testing.T) {
	ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
	for i, id := range ids {
		f.mustSave(t, id, "third", int64(i+1))
	}
	s := f.followPages(t, pagedOf("third"))
	s.until("third1 third2", "third3")
	f.mustSave(t, ids[2], "third", 9)
	if page := s.receive(); page != 2 {
		t.Fatalf("a change to the third row alone sent page %d", page)
	}
	s.until("third1 third2", "third9")
}

func (f *subFixture) pagedEnterAndLeave(t *testing.T) {
	s := f.followPages(t, pagedOf("moving"))
	if s.receive(); len(s.pages) != 1 || len(s.pages[0]) != 0 {
		t.Fatalf("an empty list: %v", s.pages)
	}
	ids := make([]uuid.UUID, 7)
	for i := range ids {
		ids[i] = uuid.New()
	}
	for i := range 3 {
		f.mustSave(t, ids[i], "moving", int64(i+1))
	}
	s.until("moving1 moving2", "moving3")

	// created past the first page, then come to match past it
	f.mustSave(t, ids[3], "moving", 4)
	s.until("moving1 moving2", "moving3 moving4")
	f.mustSave(t, ids[4], "elsewhere", 5)
	f.mustSave(t, ids[4], "moving", 5)
	s.until("moving1 moving2", "moving3 moving4", "moving5")

	// gone from the last page, from the middle one, and from the first
	f.mustSave(t, ids[4], "elsewhere", 5)
	if page := s.receive(); page != 2 { // whose rows are as they were
		t.Fatalf("the end of the list was told by page %d", page)
	}
	s.until("moving1 moving2", "moving3 moving4")
	f.mustSave(t, ids[2], "elsewhere", 3)
	s.until("moving1 moving2", "moving4")
	f.mustSave(t, ids[0], "elsewhere", 1)
	s.until("moving2 moving4")

	// and a page that was dropped is sent again when there is one again
	f.mustSave(t, ids[5], "moving", 6)
	s.until("moving2 moving4", "moving6")
}

// Without an order the last written is first: a change to the last row moves
// it to the first page.
func (f *subFixture) pagedNewestFirst(t *testing.T) {
	ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
	for i, id := range ids {
		f.mustSave(t, id, "newest", int64(i+1))
	}
	s := f.followPages(t, `where: [{field: "batch", op: EQ, value: "newest"}], limit: 2`)
	s.until("newest3 newest2", "newest1")
	f.mustSave(t, ids[0], "newest", 7)
	s.until("newest7 newest3", "newest2")
}

func (f *subFixture) pagedFinal(t *testing.T) {
	var cmds []loom.Command
	for n := range 5 {
		cmds = append(cmds, &savePart{loom.CommandBase{AggregateID: uuid.New(), Namespace: "default"}, "ended", int64(n)})
	}
	if err := f.cli.Dispatch(f.ctx, cmds...); err != nil {
		t.Fatal(err)
	}
	f.closed.Store("ended", true)
	s := f.followPages(t, pagedOf("ended"))
	for want := 1; want <= 3; want++ {
		if page := s.receive(); page != want {
			t.Fatalf("page %d, want %d", page, want)
		}
	}
	s.completes()
	s.until("ended0 ended1", "ended2 ended3", "ended4")
}

func (f *subFixture) pagedRefusals(t *testing.T) {
	want := map[string]any{"code": "PLAN_REQUIRED", "plan": "pro"}
	f.open(t, `partsPaged(namespace: "paid") { rows { n } }`, nil).fails(want)
	// it starts at the beginning, always
	f.open(t, `partsPaged(namespace: "default", after: "x") { rows { n } }`, nil).fails(nil)
	// a rule on a field looks at the rows' fields
	if msg := f.open(t, `partsPaged(namespace: "default", order: "saves") { rows { n } }`, nil).fails(nil); !strings.Contains(msg, "saves") {
		t.Errorf("the refusal does not name the field: %s", msg)
	}
}

// A page costs its limit times a row, and the API's document has a query
// that asks for the rows.
func (f *subFixture) pagedCostAndDocument(t *testing.T) {
	h, err := loomgql.New(loomgql.Config{
		Services: []*loom.Client{f.cli}, Limits: loomgql.Limits{MaxCost: 50},
		Final: func(context.Context, loomgql.Following) (bool, error) { return true, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	for limit, status := range map[int]int{200: http.StatusBadRequest, 20: http.StatusOK} {
		q := url.Values{
			"query":     {`subscription($n: Int) { partsPaged(namespace: "none", limit: $n) { page ...r } } fragment r on PartLivePage { rows { id n } }`},
			"variables": {fmt.Sprintf(`{"n": %d}`, limit)},
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(f.ctx, http.MethodGet, "/?"+q.Encode(), nil))
		if w.Code != status {
			t.Errorf("limit %d: %d %s", limit, w.Code, w.Body)
		}
	}

	rest, err := loomgql.REST(h)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := loomgql.OpenAPI(rest, loomgql.OpenAPIOptions{Title: "Parts", Version: "1", Server: "/api", GraphQL: "/graphql"})
	if err != nil {
		t.Fatal(err)
	}
	doc := apiDoc{raw: raw}
	if err := json.Unmarshal(raw, &doc.root); err != nil {
		t.Fatal(err)
	}
	query, _ := doc.listed("partsPaged", "x-loom-streams").at("query").(string)
	if !strings.Contains(query, "rows {") || !strings.Contains(query, " n ") || strings.Contains(query, "saves") {
		t.Fatalf("the document opens it with %q", query)
	}
	f.open(t, `partsPaged(namespace: "default") `+query[strings.Index(query, "{ page"):strings.LastIndex(query, "}")], nil).next()
}

// The rows of each page are the caller's own, for an entity as for an
// aggregate, and in every namespace at once.
func pagedRules(t *testing.T, store e2e.ResourceStore) {
	f := openRows(t, store)
	want := f.allowed("ann-all", func(rowSpec) bool { return true })
	for _, typ := range []string{"shipment", "shipmentCard"} {
		field := typ + "sPaged"
		f.eventually(t, typ+"s are folded", func() bool {
			res := f.ask(t, f.gateway, "god", fmt.Sprintf(`{ %ss(namespace: "*", limit: 500) { id } }`, typ), nil)
			list, _ := res.Data[typ+"s"].([]any)
			return len(list) == len(f.rows)
		})
		payloads, refusal := f.subscribe(t, f.gateway, "ann-all", `{ `+field+`(namespace: "*", order: "ref", limit: 3) { page more rows { namespace ref valueCents } } }`)
		if refusal != "" {
			t.Fatal(refusal)
		}
		got := seen{}
		for i, p := range payloads {
			page := p.Data[field].(map[string]any)
			rows := page["rows"].([]any)
			last := i == len(payloads)-1
			if page["page"] != float64(i+1) || page["more"] != !last || len(rows) != 3 && !last {
				t.Errorf("%s: payload %d of %d is page %v of %d rows, more %v", field, i+1, len(payloads), page["page"], len(rows), page["more"])
			}
			for _, r := range rows {
				doc := r.(map[string]any)
				got[fmt.Sprintf("%v/%v", doc["namespace"], doc["ref"])] = doc["valueCents"]
			}
		}
		got.check(t, field, want)
		if payloads, refusal := f.subscribe(t, f.gateway, "nolists", `{ `+field+`(namespace: "east") { rows { ref } } }`); refusal == "" || len(payloads) > 0 {
			t.Errorf("%s of a caller without its lists: %v", field, payloads)
		}
	}
	// a record's list is followed the same way
	payloads, refusal := f.subscribe(t, f.gateway, "admin", `{ grantsPaged(namespace: "east", limit: 2) { page rows { id } } }`)
	if refusal != "" || len(payloads) != 2 {
		t.Errorf("3 grants, 2 a page: %d payloads, %s", len(payloads), refusal)
	}
}
