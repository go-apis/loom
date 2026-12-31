package e2e_test

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	depotsgen "github.com/go-apis/loom/internal/e2e/depots/loomgen"
)

// After the list as it stands, a subscription is sent the rows that were
// added, changed or removed, each change once and nothing else.
func TestProductGapG67(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		f := newSubFixture(t, store)
		t.Run("two appended", f.deltaTwoAppended)
		t.Run("changed and removed", f.deltaChangedAndRemoved)
		t.Run("commits between two reads", f.deltaBetweenReads)
		t.Run("written beside loom between two reads", func(t *testing.T) { f.deltaBesideLoom(t, store) })
		t.Run("only what is selected", f.deltaSelected)
		t.Run("in pieces", f.deltaInPieces)
		t.Run("long list and many writers", f.deltaManyWriters)
		t.Run("refusals", f.deltaRefusals)
		t.Run("cost and document", f.deltaCostAndDocument)
		t.Run("rules and entities", func(t *testing.T) { deltaRules(t, store) })
		t.Run("related rows between two reads", func(t *testing.T) { deltaRelated(t, store) })
	})
}

func (f *subFixture) followDelta(t *testing.T, batch, more, row string) *subStream {
	t.Helper()
	return f.open(t, fmt.Sprintf(`partsDelta(namespace: "default", where: [{field: "batch", op: EQ, value: %q}]%s) { more changes { change namespace id row { %s } } }`, batch, more, row), nil)
}

// delta is the next payload, each change as its kind and the row's n.
func (s *subStream) delta() (changes []string, more bool) {
	s.t.Helper()
	got := s.next().(map[string]any)
	changes = []string{}
	for _, c := range got["changes"].([]any) {
		c := c.(map[string]any)
		row, _ := c["row"].(map[string]any)
		if (c["change"] == "REMOVED") != (row == nil) || c["namespace"] != "default" || c["id"] == "" {
			s.t.Fatalf("change %v", c)
		}
		if row == nil {
			changes = append(changes, fmt.Sprintf("REMOVED %v", c["id"]))
		} else {
			changes = append(changes, fmt.Sprintf("%v %v", c["change"], row["n"]))
		}
	}
	return changes, got["more"].(bool)
}

// sends wants the next payload to be these changes, and all of an answer.
func (s *subStream) sends(want ...string) {
	s.t.Helper()
	if got, more := s.delta(); more || !slices.Equal(got, want) {
		s.t.Fatalf("sent %q (more %v), want %q", got, more, want)
	}
}

// The reproduction: every payload from the first to `complete` is accounted
// for, so nothing was sent twice.
func (f *subFixture) deltaTwoAppended(t *testing.T) {
	f.mustSave(t, uuid.New(), "log", 1)
	f.mustSave(t, uuid.New(), "log", 2)
	s := f.followDelta(t, "log", "", "n")
	s.sends("ADDED 1", "ADDED 2")
	f.mustSave(t, uuid.New(), "log", 3)
	s.sends("ADDED 3")
	f.mustSave(t, uuid.New(), "log", 4)
	s.sends("ADDED 4")
	f.closed.Store("log", true)
	s.completes()
}

func (f *subFixture) deltaChangedAndRemoved(t *testing.T) {
	s := f.followDelta(t, "live", "", "n")
	s.sends() // there is nothing yet
	a, b := uuid.New(), uuid.New()
	f.mustSave(t, a, "live", 1)
	s.sends("ADDED 1")
	f.mustSave(t, b, "live", 2)
	s.sends("ADDED 2")
	f.mustSave(t, a, "live", 10)
	s.sends("CHANGED 10")
	f.mustSave(t, uuid.New(), "elsewhere", 3) // not of this list
	f.mustSave(t, a, "elsewhere", 10)
	s.sends("REMOVED " + a.String())
	f.mustSave(t, b, "live", 20)
	s.sends("CHANGED 20")
	f.mustSave(t, a, "live", 10) // as it was when it left
	s.sends("ADDED 10")
	f.closed.Store("live", true)
	s.completes()
}

// The subscriber is stopped between two reads while a row is written several
// times: it is sent each commit, in order, and not the last state alone.
func (f *subFixture) deltaBetweenReads(t *testing.T) {
	a, b := uuid.New(), uuid.New()
	f.mustSave(t, a, "burst", 1)
	s := f.followDelta(t, "burst", "", "n")
	s.sends("ADDED 1")
	h := &hold{reached: make(chan struct{}), lifted: make(chan struct{})}
	f.held.Store("burst", h)
	<-h.reached
	f.mustSave(t, a, "burst", 2)
	f.mustSave(t, a, "burst", 3)
	f.mustSave(t, b, "burst", 100) // comes and goes
	f.mustSave(t, b, "burst", 101)
	f.mustSave(t, b, "elsewhere", 101)
	f.mustSave(t, a, "burst", 1)
	f.mustSave(t, a, "elsewhere", 1) // leaves, and is back as it was
	f.mustSave(t, a, "burst", 1)
	f.held.Delete("burst")
	close(h.lifted)
	s.sends("CHANGED 2", "CHANGED 3", "ADDED 100", "CHANGED 101", "REMOVED "+b.String(),
		"CHANGED 1", "REMOVED "+a.String(), "ADDED 1")
	f.closed.Store("burst", true)
	s.completes()
}

// Statements that another handle on the database commits one by one are each
// sent as well.
func (f *subFixture) deltaBesideLoom(t *testing.T, store e2e.ResourceStore) {
	id := uuid.New()
	f.mustSave(t, id, "beside", 1)
	exec := func(query string, args ...any) error { return execOne(f.ctx, store.DB, query, args...) }
	if store.DB == nil {
		db, err := sql.Open("sqlite", "file:"+store.SQLitePath+"?_pragma=busy_timeout(5000)")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		exec = func(query string, args ...any) error {
			_, err := db.ExecContext(f.ctx, query, args...)
			return err
		}
	}
	s := f.followDelta(t, "beside", "", "n")
	s.sends("ADDED 1")
	h := &hold{reached: make(chan struct{}), lifted: make(chan struct{})}
	f.held.Store("beside", h)
	<-h.reached
	for _, n := range []int{2, 3, 2} {
		if err := exec(`UPDATE loom_t_sub_part SET n=$1 WHERE id=$2`, n, id.String()); err != nil {
			t.Fatal(err)
		}
	}
	f.mustSave(t, id, "beside", 4)
	f.held.Delete("beside")
	close(h.lifted)
	s.sends("CHANGED 2", "CHANGED 3", "CHANGED 2", "CHANGED 4")
	f.closed.Store("beside", true)
	s.completes()
}

// A write that changes nothing the caller selected, or is shown, is no change
// to it; one that selects the version has every write.
func (f *subFixture) deltaSelected(t *testing.T) {
	id := uuid.New()
	f.mustSave(t, id, "same", 1)
	plain := f.followDelta(t, "same", "", "n")
	bare := f.followDelta(t, "same", "", "id")
	every := f.followDelta(t, "same", "", "n version")
	plain.sends("ADDED 1")
	bare.sends("ADDED <nil>")
	every.sends("ADDED 1")
	f.mustSave(t, id, "same", 1)
	every.sends("CHANGED 1")
	f.mustSave(t, id, "same", 2)
	every.sends("CHANGED 2")
	plain.sends("CHANGED 2")

	// `saves` counts every write and is hidden from this caller: each result
	// says so beside its data, and none is sent for the field alone
	hidden := f.followDelta(t, "same", "", "n saves")
	first := hidden.hiddenDelta()
	f.mustSave(t, id, "same", 2)
	every.sends("CHANGED 2")
	f.mustSave(t, id, "same", 3)
	second := hidden.hiddenDelta()
	if first != 2 || second != 3 {
		t.Errorf("with a hidden field: n was %v, then %v", first, second)
	}

	f.mustSave(t, id, "gone", 3)
	bare.sends("REMOVED " + id.String())
}

// hiddenDelta is the n of a payload's one row, whose `saves` is refused.
func (s *subStream) hiddenDelta() float64 {
	s.t.Helper()
	event, data := readSSE(s.t, s.scanner)
	var out struct {
		Data struct {
			PartsDelta struct {
				Changes []struct{ Row map[string]any }
			}
		}
		Errors []any
	}
	if err := json.Unmarshal([]byte(data), &out); err != nil || event != "next" || len(out.Errors) != 1 || len(out.Data.PartsDelta.Changes) != 1 {
		s.t.Fatalf("%q: %s (%v)", event, data, err)
	}
	row := out.Data.PartsDelta.Changes[0].Row
	if row["saves"] != nil {
		s.t.Fatalf("shown what is hidden: %v", row)
	}
	return row["n"].(float64)
}

// limit bounds a payload and not the list.
func (f *subFixture) deltaInPieces(t *testing.T) {
	for n := range 5 {
		f.mustSave(t, uuid.New(), "pieces", int64(n))
	}
	s := f.followDelta(t, "pieces", ", limit: 2", "n")
	for i, want := range [][]string{{"ADDED 0", "ADDED 1"}, {"ADDED 2", "ADDED 3"}, {"ADDED 4"}} {
		if got, more := s.delta(); !slices.Equal(got, want) || more != (i < 2) {
			t.Fatalf("payload %d: %q, more %v", i, got, more)
		}
	}
	f.mustSave(t, uuid.New(), "pieces", 5)
	s.sends("ADDED 5")
	f.mustSave(t, uuid.New(), "pieces", 6)
	s.sends("ADDED 6")
	f.closed.Store("pieces", true)
	s.completes()
}

// The list is longer than one read, and is written to while it is read: each
// row is added once, each of those rewritten changes once, and none leaves.
func (f *subFixture) deltaManyWriters(t *testing.T) {
	const rows, writers, each = loom.MaxPage + 100, 4, 10
	ids := make([]uuid.UUID, rows)
	var cmds []loom.Command
	for n := range ids {
		ids[n] = uuid.New()
		cmds = append(cmds, &savePart{loom.CommandBase{AggregateID: ids[n], Namespace: "default"}, "long", int64(n)})
	}
	for part := range slices.Chunk(cmds, 100) {
		if err := f.cli.Dispatch(f.ctx, part...); err != nil {
			t.Fatal(err)
		}
	}
	s := f.followDelta(t, "long", ", limit: 500", "n")
	got := map[string]int{}
	receive := func(until int) {
		for total := len(got); total < until; total = len(got) {
			changes, _ := s.delta()
			for _, c := range changes {
				if got[c]++; got[c] > 1 || strings.HasPrefix(c, "REMOVED") {
					t.Fatalf("%q was sent %d times", c, got[c])
				}
			}
		}
	}
	receive(rows)

	// The writers meet after each round: SQLite has no queue for its lock, and
	// a writer among others that never pause can wait past its time limit.
	errs := make(chan error, 2*writers*each)
	for i := range each {
		var wg sync.WaitGroup
		for w := range writers {
			wg.Go(func() {
				n := w*each + i
				errs <- f.save(ids[n], "long", int64(10_000+n))
				errs <- f.save(uuid.New(), "long", int64(20_000+n))
			})
		}
		wg.Wait()
	}
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	receive(rows + 2*writers*each)
	for n := range writers * each {
		if got[fmt.Sprintf("CHANGED %d", 10_000+n)] != 1 || got[fmt.Sprintf("ADDED %d", 20_000+n)] != 1 {
			t.Fatalf("a change of writer %d was not received", n/each)
		}
	}
	f.closed.Store("long", true)
	s.completes()
}

func (f *subFixture) deltaRefusals(t *testing.T) {
	f.open(t, `partsDelta(namespace: "paid") { more }`, nil).fails(map[string]any{"code": "PLAN_REQUIRED", "plan": "pro"})
	for _, arg := range []string{`after: "x"`, `order: "n"`} {
		f.open(t, `partsDelta(namespace: "default", `+arg+`) { more }`, nil).fails(nil)
	}
}

// A payload costs its limit times a change, and the API's document has a
// query that asks for the rows.
func (f *subFixture) deltaCostAndDocument(t *testing.T) {
	h, err := loomgql.New(loomgql.Config{
		Services: []*loom.Client{f.cli}, Limits: loomgql.Limits{MaxCost: 100},
		Final: func(context.Context, loomgql.Following) (bool, error) { return true, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	for limit, status := range map[int]int{200: http.StatusBadRequest, 20: http.StatusOK} {
		q := url.Values{"query": {fmt.Sprintf(`subscription { partsDelta(namespace: "none", limit: %d) { changes { change row { id n } } } }`, limit)}}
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
	query, _ := doc.listed("partsDelta", "x-loom-streams").at("query").(string)
	if !strings.Contains(query, "row {") || !strings.Contains(query, " n ") || strings.Contains(query, "saves") {
		t.Fatalf("the document opens it with %q", query)
	}
	f.open(t, `partsDelta(namespace: "default") `+query[strings.Index(query, "{ more"):strings.LastIndex(query, "}")], nil).next()
}

// The rows are the caller's own, for an entity as for an aggregate and a
// record, and in every namespace at once.
func deltaRules(t *testing.T, store e2e.ResourceStore) {
	f := openRows(t, store)
	want := f.allowed("ann-all", func(rowSpec) bool { return true })
	for _, typ := range []string{"shipment", "shipmentCard"} {
		field := typ + "sDelta"
		f.eventually(t, typ+"s are folded", func() bool {
			res := f.ask(t, f.gateway, "god", fmt.Sprintf(`{ %ss(namespace: "*", limit: 500) { id } }`, typ), nil)
			list, _ := res.Data[typ+"s"].([]any)
			return len(list) == len(f.rows)
		})
		payloads, refusal := f.subscribe(t, f.gateway, "ann-all", `{ `+field+`(namespace: "*", limit: 3) { more changes { change namespace row { namespace ref valueCents } } } }`)
		if refusal != "" {
			t.Fatal(refusal)
		}
		got, sent := seen{}, 0
		for _, p := range payloads {
			for _, c := range p.Data[field].(map[string]any)["changes"].([]any) {
				c := c.(map[string]any)
				row := c["row"].(map[string]any)
				if sent++; c["change"] != "ADDED" || !reflect.DeepEqual(c["namespace"], row["namespace"]) {
					t.Errorf("%s: %v", field, c)
				}
				got[fmt.Sprintf("%v/%v", row["namespace"], row["ref"])] = row["valueCents"]
			}
		}
		got.check(t, field, want)
		if sent != len(want) {
			t.Errorf("%s: %d rows sent, want %d", field, sent, len(want))
		}
		if payloads, refusal := f.subscribe(t, f.gateway, "nolists", `{ `+field+`(namespace: "east") { more } }`); refusal == "" || len(payloads) > 0 {
			t.Errorf("%s of a caller without its lists: %v", field, payloads)
		}
	}
	payloads, refusal := f.subscribe(t, f.gateway, "admin", `{ grantsDelta(namespace: "east", limit: 2) { changes { row { id } } } }`)
	if refusal != "" || len(payloads) != 2 {
		t.Errorf("3 grants, 2 a payload: %d payloads, %s", len(payloads), refusal)
	}
}

// Rows come and go with a grant that is written between two reads, and no
// shipment is: each time they do is a change.
func deltaRelated(t *testing.T, store e2e.ResourceStore) {
	f := openRows(t, store.Another(t))
	var held atomic.Pointer[hold]
	config := f.config
	config.Final = func(ctx context.Context, _ loomgql.Following) (bool, error) {
		if h := held.Load(); h != nil {
			h.wait(ctx)
		}
		return false, nil
	}
	h, err := loomgql.New(config)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	grant := func(which, status string) {
		t.Helper()
		if err := f.cli.Dispatch(f.ctx, &depotsgen.SaveGrant{CommandBase: loom.CommandBase{Namespace: "east", AggregateID: f.grants["east"+which]},
			DepotId: f.depots["east"+which], Status: status, Members: []string{"ann"}}); err != nil {
			t.Fatal(err)
		}
	}
	// what ann sees of the depot of each grant, while it is active
	of := func(which string) (added, removed []string) {
		for _, r := range f.rows {
			if r.ns != "east" || r.grant != which {
				continue
			}
			value := any(nil)
			if f.callers["ann"].shown(r) {
				value = float64(r.cents)
			}
			if r.grant = "active"; f.callers["ann"].sees(r) {
				added = append(added, fmt.Sprintf("ADDED %s %v", r.id, value))
				removed = append(removed, fmt.Sprintf("REMOVED %s", r.id))
			}
		}
		slices.Sort(added)
		slices.Sort(removed)
		return added, removed
	}
	in, out := of("active")
	in2, out2 := of("ended")
	if len(in) < 2 || len(in2) == 0 {
		t.Fatalf("the grants show %d and %d rows", len(in), len(in2))
	}
	for _, field := range []string{"shipmentCardsDelta", "shipmentsDelta"} {
		t.Run(field, func(t *testing.T) {
			f.eventually(t, "cards are folded", func() bool {
				res := f.ask(t, f.gateway, "ann", `{ shipmentCards(namespace: "east", limit: 500) { id } }`, nil)
				list, _ := res.Data["shipmentCards"].([]any)
				return len(list) == len(in)
			})
			ctx, cancel := context.WithTimeout(f.ctx, time.Minute)
			defer cancel()
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/?query="+
				url.QueryEscape(`subscription { `+field+`(namespace: "east") { more changes { change id row { valueCents } } } }`), nil)
			req.Header.Set("Authorization", "Bearer ann")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			s := bufio.NewScanner(resp.Body)
			s.Buffer(nil, 1<<20)
			var got []string
			// sends wants the next changes to be these, those of one commit in any order
			sends := func(commits ...[]string) {
				t.Helper()
				for _, want := range commits {
					for len(got) < len(want) {
						event, data := readSSE(t, s)
						var a rowsAnswer
						if err := json.Unmarshal([]byte(data), &a); err != nil || event != "next" || a.refusal() != "" {
							t.Fatalf("%s: %s %v", event, data, err)
						}
						for _, c := range a.Data[field].(map[string]any)["changes"].([]any) {
							c := c.(map[string]any)
							line := fmt.Sprintf("%v %v", c["change"], c["id"])
							if row, ok := c["row"].(map[string]any); ok {
								line += fmt.Sprintf(" %v", row["valueCents"])
							}
							got = append(got, line)
						}
					}
					slices.Sort(got[:len(want)])
					if !slices.Equal(got[:len(want)], want) {
						t.Fatalf("sent %q, want %q", got[:len(want)], want)
					}
					got = got[len(want):]
				}
				if len(got) > 0 {
					t.Fatalf("sent %q as well", got)
				}
			}
			sends(in)
			h := &hold{reached: make(chan struct{}), lifted: make(chan struct{})}
			held.Store(h)
			<-h.reached
			grant("active", "ended")
			grant("active", "active")
			grant("ended", "active")
			grant("ended", "ended")
			held.Store(nil)
			close(h.lifted)
			sends(out, in, in2, out2)
			grant("active", "active") // as it was
			grant("ended", "active")
			sends(in2)
			grant("ended", "ended")
			sends(out2)
			if store.DB == nil || field != "shipmentsDelta" {
				return // SQLite has one writer at a time
			}

			// A grant is written before a shipment and committed after it. The
			// changes are those that a reader could see, in that order.
			around := func(which, status, shipment string, args ...any) {
				t.Helper()
				tx, err := f.store.DB.Begin(f.ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(f.ctx)
				for _, err := range []error{
					execOne(f.ctx, tx, `UPDATE loom_records SET data=jsonb_set(data, '{status}', to_jsonb($1::text)) WHERE record_type='Grant' AND id=$2`, status, f.grants["east"+which]),
					execOne(f.ctx, f.store.DB, shipment, args...),
					tx.Commit(f.ctx),
				} {
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			i := slices.IndexFunc(in, func(line string) bool { return !strings.HasSuffix(line, "<nil>") })
			if i < 0 {
				t.Fatal("no shipment shows its value")
			}
			hidden, seen := strings.Fields(in2[0])[1], strings.Fields(in[i])[1]
			h = &hold{reached: make(chan struct{}), lifted: make(chan struct{})}
			held.Store(h)
			<-h.reached
			around("ended", "active", `DELETE FROM loom_t_depots_shipment WHERE namespace='east' AND id=$1`, hidden)
			grant("ended", "ended")
			around("active", "ended", `UPDATE loom_t_depots_shipment SET value_cents=987654 WHERE namespace='east' AND id=$1`, seen)
			held.Store(nil)
			close(h.lifted)
			sends(in2[1:], out2[1:], []string{"CHANGED " + seen + " 987654"}, out)
		})
	}
}

// execOne is a write of exactly one row.
func execOne(ctx context.Context, db interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, query string, args ...any) error {
	tag, err := db.Exec(ctx, query, args...)
	if err == nil && tag.RowsAffected() != 1 {
		err = fmt.Errorf("%d rows written by %s", tag.RowsAffected(), query)
	}
	return err
}
