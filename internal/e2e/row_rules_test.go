package e2e_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	loomgql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/depots"
	depotsgen "github.com/go-apis/loom/internal/e2e/depots/loomgen"
)

// TestProductGapG39 holds the depots service to the rules of its schema: a
// caller's own regions in each namespace, literal, IN, contains and blank
// comparisons in shared scopes, a related Grant that must be there and a
// Hold that must not, and a field shown on some rows only. rowSpec says the
// same in Go, and every read a caller has must agree with it.
func TestProductGapG39(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		f := openRows(t, store)
		t.Run("ReadsAgree", f.readsAgree)
		t.Run("TwoNamespacesPaged", f.twoNamespacesPaged)
		t.Run("MissingGrantsFailClosed", f.missingGrants)
		t.Run("CallerFiltersCannotWiden", f.callerFilters)
		t.Run("CallerFiltersCannotReveal", f.hiddenValues)
		t.Run("PolicyNarrows", f.policyNarrows)
		t.Run("CommandsAnswerForTheirRow", f.commands)
		t.Run("REST", f.rest)
		t.Run("Records", f.records)
		t.Run("WholeNumbers", f.wholeNumbers)
		t.Run("BlankValues", f.blankValues)
		t.Run("Live", f.live) // last: it changes the rows
	})
}

// rowSpec is a shipment as the test wrote it.
type rowSpec struct {
	id             uuid.UUID
	ns, ref        string
	region, status string
	grant          string // what the depot's Grant is in this namespace
	closed, held   bool
	shared         bool
	cents          int
}

func (r rowSpec) key() string { return r.ns + "/" + r.ref }

// callerSpec is who asks, with a depot's active grant when member.
type callerSpec struct {
	access loomgql.Access
	member bool
}

// sees is the schema's @allow on Shipment, for one row and one caller.
func (c callerSpec) sees(r rowSpec) bool {
	a := c.access
	if !a.All && !slices.Contains(a.Namespaces, r.ns) {
		return false
	}
	switch a.Attrs["kind"] {
	case "admin":
		return true
	case "agent", "lead":
		return slices.Contains(a.Lists[r.ns]["regions"], r.region) &&
			!r.closed && (r.status == "open" || r.status == "moving") &&
			r.grant == "active" && c.member && !r.held
	}
	return false
}

// shown is the @allow on its value_cents.
func (c callerSpec) shown(r rowSpec) bool {
	kind := c.access.Attrs["kind"]
	return kind == "admin" || kind == "lead" || kind == "agent" && r.shared
}

type rowsFixture struct {
	ctx     context.Context
	store   e2e.ResourceStore
	cli     *loom.Client
	callers map[string]callerSpec
	rows    []rowSpec
	grants  map[string]uuid.UUID // by namespace and what the grant is
	depots  map[string]uuid.UUID // likewise
	// gateway answers subscriptions with what there is and ends them; live
	// goes on, and narrowed has a policy of its own.
	gateway, live_, narrowed http.Handler
	config                   loomgql.Config // of live
}

func openRows(t *testing.T, store e2e.ResourceStore) *rowsFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	t.Cleanup(cancel)
	cli, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Bus: loom.NewMemoryBus(), Registry: depots.NewRegistry()})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cli.Start(ctx, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	attrs := func(kind, user string) map[string]string { return map[string]string{"kind": kind, "user": user} }
	both := []string{"east", "west"}
	// ann covers another region in each namespace, and knows nothing of the
	// one she covers in the other
	regions := map[string]map[string][]string{"east": {"regions": {"north"}}, "west": {"regions": {"south", "coast"}}}
	f := &rowsFixture{ctx: ctx, store: store, cli: cli, grants: map[string]uuid.UUID{}, depots: map[string]uuid.UUID{}, callers: map[string]callerSpec{
		"admin":     {loomgql.Access{Namespaces: both, Mutate: true, Attrs: attrs("admin", "root")}, false},
		"ann":       {loomgql.Access{Namespaces: both, Mutate: true, Attrs: attrs("agent", "ann"), Lists: regions}, true},
		"ann-all":   {loomgql.Access{All: true, Attrs: attrs("agent", "ann"), Lists: regions}, true},
		"lee":       {loomgql.Access{Namespaces: both, Attrs: attrs("lead", "lee"), Lists: regions}, true},
		"stranger":  {loomgql.Access{Namespaces: both, Attrs: attrs("agent", "zed"), Lists: regions}, false},
		"nolists":   {loomgql.Access{Namespaces: both, Attrs: attrs("agent", "ann")}, true},
		"eastlist":  {loomgql.Access{All: true, Attrs: attrs("agent", "ann"), Lists: map[string]map[string][]string{"east": regions["east"]}}, true},
		"starlist":  {loomgql.Access{All: true, Attrs: attrs("agent", "ann"), Lists: map[string]map[string][]string{"*": {"regions": {"north", "south"}}}}, true},
		"blanklist": {loomgql.Access{Namespaces: both, Attrs: attrs("agent", "ann"), Lists: map[string]map[string][]string{"east": {"regions": {}}, "west": {"regions": {""}}}}, true},
		"nouser":    {loomgql.Access{All: true, Attrs: map[string]string{"kind": "agent"}, Lists: regions}, false},
		"driver":    {loomgql.Access{Namespaces: both, Attrs: attrs("driver", "ann"), Lists: regions}, true},
		"plain":     {loomgql.Access{Namespaces: both}, false},
		"god":       {loomgql.Access{All: true}, false},
	}}
	f.write(t)

	config := loomgql.Config{
		Services: []*loom.Client{cli},
		Auth: func(r *http.Request) (loomgql.Access, error) {
			c, ok := f.callers[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
			if !ok {
				return loomgql.Access{}, errors.New("bad token")
			}
			return c.access, nil
		},
	}
	open := func(config loomgql.Config) http.Handler {
		t.Helper()
		h, err := loomgql.New(config)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	f.live_, f.config = open(config), config
	config.Final = func(context.Context, loomgql.Following) (bool, error) { return true, nil }
	f.gateway = open(config)
	config.Policy = func(_ context.Context, d loomgql.Decision) error {
		if strings.HasPrefix(d.Field, "shipment") {
			// the policy's own terms, on top of the schema's: a related row
			// and a literal, of two that will do
			at := loom.Condition{Related: &loom.Related{Entity: "Grant", On: map[string]string{"depot_id": "depot_id"},
				Where: []loom.Condition{{Field: "members", Op: loom.OpContains, Values: []string{"ann"}}}}}
			if err := d.NarrowAny(
				[]loom.Condition{at, {Field: "status", Values: []string{"open"}}},
				[]loom.Condition{at, {Field: "tags", Op: loom.OpContains, Values: []string{"shared"}}},
			); err != nil {
				return err
			}
			_ = d.Narrow(loom.Condition{Field: "ref", Not: true, Op: loom.OpIn, Values: []string{"s001", "s002"}})
		}
		return loomgql.DefaultPolicy(d)
	}
	f.narrowed = open(config)
	return f
}

// write stores a row for every combination of what the rules compare. A
// depot has its Grant in one namespace only, so one of the other's says
// nothing: "elsewhere" is a depot whose active Grant is in the other.
func (f *rowsFixture) write(t *testing.T) {
	t.Helper()
	dispatch := func(cmds ...loom.Command) {
		t.Helper()
		if err := f.cli.Dispatch(f.ctx, cmds...); err != nil {
			t.Fatal(err)
		}
	}
	members := []string{"ann", "lee", "annabel"}
	for _, ns := range []string{"east", "west"} {
		for _, grant := range []string{"active", "ended", "elsewhere"} {
			id, depot := uuid.New(), uuid.New()
			f.grants[ns+grant], f.depots[ns+grant] = id, depot
			in, status := ns, grant
			if grant == "elsewhere" {
				in, status = map[string]string{"east": "west", "west": "east"}[ns], "active"
			}
			dispatch(&depotsgen.SaveGrant{CommandBase: loom.CommandBase{Namespace: in, AggregateID: id}, DepotId: depot, Status: status, Members: members})
		}
	}
	n := 0
	for _, ns := range []string{"east", "west"} {
		for _, region := range []string{"north", "south"} {
			for _, v := range []struct {
				status, grant string
				closed, held  bool
			}{
				{"open", "active", false, false}, {"moving", "active", false, false}, {"open", "active", false, false}, {"moving", "active", false, false},
				{"draft", "active", false, false}, {"open", "active", true, false}, {"open", "active", false, true},
				{"open", "ended", false, false}, {"moving", "elsewhere", false, false}, {"draft", "ended", true, true},
			} {
				n++
				r := rowSpec{id: uuid.New(), ns: ns, ref: fmt.Sprintf("s%03d", n), region: region, status: v.status, grant: v.grant,
					closed: v.closed, held: v.held, shared: n%4 < 2, cents: 100 * n}
				f.rows = append(f.rows, r)
				cmd := &depotsgen.SaveShipment{CommandBase: loom.CommandBase{Namespace: ns, AggregateID: r.id},
					Ref: r.ref, DepotId: f.depots[ns+r.grant], Region: region, Status: r.status, Tags: []string{"unshared"}, ValueCents: int64(r.cents)}
				if r.shared {
					cmd.Tags = []string{"fragile", "shared"}
				}
				if r.closed {
					at := time.Now()
					cmd.ClosedAt = &at
				}
				dispatch(cmd)
				if r.held {
					dispatch(&depotsgen.PlaceHold{CommandBase: loom.CommandBase{Namespace: ns, AggregateID: uuid.New()}, ShipmentId: r.id})
				}
			}
		}
	}
	// a hold of the other namespace holds nothing here
	dispatch(&depotsgen.PlaceHold{CommandBase: loom.CommandBase{Namespace: "west", AggregateID: uuid.New()}, ShipmentId: f.rows[0].id})
	f.eventually(t, "every card is there", func() bool {
		cards, err := f.cli.QueryEntities(f.ctx, "ShipmentCard", loom.Query{AllNamespaces: true, Limit: 500})
		return err == nil && len(cards) == len(f.rows)
	})
}

func (f *rowsFixture) eventually(t *testing.T, what string, done func() bool) {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); !done(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("not so in time: %s", what)
		}
	}
}

func (f *rowsFixture) row(t *testing.T, want func(rowSpec) bool) rowSpec {
	t.Helper()
	i := slices.IndexFunc(f.rows, want)
	if i < 0 {
		t.Fatal("the test has no such row")
	}
	return f.rows[i]
}

type rowsAnswer struct {
	Data   map[string]any `json:"data"`
	Errors []struct {
		Message    string         `json:"message"`
		Path       []any          `json:"path"`
		Extensions map[string]any `json:"extensions"`
	} `json:"errors"`
}

// refusal is the first error that is not a hidden field's.
func (a rowsAnswer) refusal() string {
	for _, e := range a.Errors {
		if e.Extensions["code"] != loomgql.FieldHidden {
			return e.Message
		}
	}
	return ""
}

func (f *rowsFixture) ask(t *testing.T, h http.Handler, token, query string, vars map[string]any) rowsAnswer {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"query": query, "variables": vars})
	r := httptest.NewRequestWithContext(f.ctx, http.MethodPost, "/", bytes.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var out rowsAnswer
	if strings.HasPrefix(w.Header().Get("Content-Type"), "text/event-stream") {
		t.Fatalf("%s was answered as a stream", query)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("%s: %d %s", query, w.Code, w.Body)
	}
	return out
}

// subscribe is what a subscription that ends sends: its payloads, or the
// refusal it was answered with.
func (f *rowsFixture) subscribe(t *testing.T, h http.Handler, token, query string) (payloads []rowsAnswer, refusal string) {
	t.Helper()
	r := httptest.NewRequestWithContext(f.ctx, http.MethodGet, "/?query="+url.QueryEscape("subscription "+query), nil)
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if !strings.HasPrefix(w.Header().Get("Content-Type"), "text/event-stream") {
		var out rowsAnswer
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || out.refusal() == "" {
			t.Fatalf("%s: %d %s", query, w.Code, w.Body)
		}
		return nil, out.refusal()
	}
	s := bufio.NewScanner(w.Body)
	s.Buffer(nil, 1<<20)
	for {
		event, data := readSSE(t, s)
		var out rowsAnswer
		switch event {
		case "complete":
			return payloads, ""
		case "next":
			if err := json.Unmarshal([]byte(data), &out); err != nil {
				t.Fatal(err)
			}
			if why := out.refusal(); why != "" {
				return payloads, why
			}
			if out.Data == nil && len(payloads) > 0 {
				return payloads, "" // in place of complete, what was hidden
			}
			payloads = append(payloads, out)
		default:
			return payloads, event + " " + data
		}
	}
}

// seen is what a read told of rows: each one's value, nil where hidden.
type seen map[string]any

// add takes one field's rows out of an answer, and checks that each null
// value is accounted for by a FIELD_HIDDEN error at its path.
func (s seen) add(t *testing.T, field string, a rowsAnswer) (order []string) {
	t.Helper()
	list, isList := a.Data[field].([]any)
	if !isList {
		list = []any{a.Data[field]}
	}
	hidden := map[string]bool{}
	for _, e := range a.Errors {
		if e.Extensions["code"] == loomgql.FieldHidden {
			hidden[fmt.Sprint(e.Path)] = true
		}
	}
	for i, v := range list {
		doc := v.(map[string]any)
		key := fmt.Sprintf("%v/%v", doc["namespace"], doc["ref"])
		if _, twice := s[key]; twice {
			t.Errorf("%s: %s came twice", field, key)
		}
		s[key] = doc["valueCents"]
		order = append(order, key)
		path := []any{field, i, "valueCents"}
		if !isList {
			path = []any{field, "valueCents"}
		}
		if hidden[fmt.Sprint(path)] != (doc["valueCents"] == nil) {
			t.Errorf("%s: %s has value %v, and the hidden fields are %v", field, key, doc["valueCents"], hidden)
		}
	}
	return order
}

// allowed is what the rules let a caller see of some of the rows.
func (f *rowsFixture) allowed(token string, among func(rowSpec) bool) seen {
	c, out := f.callers[token], seen{}
	for _, r := range f.rows {
		if token == "god" && among(r) || c.sees(r) && among(r) {
			out[r.key()] = nil
			if token == "god" || c.shown(r) {
				out[r.key()] = float64(r.cents)
			}
		}
	}
	return out
}

func (s seen) check(t *testing.T, what string, want seen) {
	t.Helper()
	if !maps.Equal(s, want) {
		t.Errorf("%s:\n got %v\nwant %v", what, map[string]any(s), map[string]any(want))
	}
}

// page reads a list to its end, page rows at a time, and fails on a page
// that is short with more to come: rows are left out before pages are made.
func (f *rowsFixture) page(t *testing.T, h http.Handler, token, field, ns, args string, page int) seen {
	t.Helper()
	got, after, short := seen{}, "", false
	for {
		q := fmt.Sprintf(`{ %s(namespace: %q, order: "ref", limit: %d, after: %q %s) { namespace ref valueCents cursor } }`, field, ns, page, after, args)
		res := f.ask(t, h, token, q, nil)
		if why := res.refusal(); why != "" {
			t.Fatalf("%s reading %s: %s", token, q, why)
		}
		order := got.add(t, field, res)
		if len(order) > 0 && short {
			t.Fatalf("%s: a page of %s was short with %v after it", token, field, order)
		}
		if !slices.IsSortedFunc(order, func(a, b string) int { return strings.Compare(a[5:], b[5:]) }) {
			t.Errorf("%s: %s out of order: %v", token, field, order)
		}
		if len(order) == 0 {
			return got
		}
		short = len(order) < page
		after = res.Data[field].([]any)[len(order)-1].(map[string]any)["cursor"].(string)
	}
}

const notAllowed = "is not allowed for this caller"

// readsAgree: a get of each row, the list a page at a time, and the three
// kinds of subscription tell each caller of the same rows and the same
// values, on a @table aggregate and on an entity of the document store.
func (f *rowsFixture) readsAgree(t *testing.T) {
	for _, token := range []string{"admin", "ann", "lee", "stranger", "eastlist", "god"} {
		for _, typ := range []string{"shipment", "shipmentCard"} {
			for _, ns := range []string{"east", "west"} {
				in := func(r rowSpec) bool { return r.ns == ns }
				want := f.allowed(token, in)
				got := seen{}
				followed := seen{}
				for _, r := range f.rows {
					if !in(r) {
						continue
					}
					one := fmt.Sprintf(`(namespace: %q, id: %q) { namespace ref valueCents }`, ns, r.id)
					if res := f.ask(t, f.gateway, token, "{ "+typ+one+" }", nil); res.refusal() == "" {
						got.add(t, typ, res)
					} else if !strings.Contains(res.refusal(), notAllowed) || res.Data[typ] != nil {
						t.Errorf("%s getting %s: %+v", token, r.key(), res)
					}
					payloads, refusal := f.subscribe(t, f.gateway, token, "{ "+typ+"Changed"+one+" }")
					if refusal != "" && !strings.Contains(refusal, notAllowed) {
						t.Errorf("%s following %s: %s", token, r.key(), refusal)
					}
					for _, p := range payloads {
						followed.add(t, typ+"Changed", p)
					}
				}
				who := token + " in " + ns + ": " + typ
				got.check(t, who+", got one by one", want)
				followed.check(t, who+"Changed", want)
				if token == "eastlist" && ns == "west" {
					// no list there: the read is refused, not empty
					if res := f.ask(t, f.gateway, token, fmt.Sprintf(`{ %ss(namespace: %q) { ref } }`, typ, ns), nil); !strings.Contains(res.refusal(), notAllowed) {
						t.Errorf("%s: %+v", who, res)
					}
					continue
				}
				f.page(t, f.gateway, token, typ+"s", ns, "", 3).check(t, who+"s, by pages", want)
				lists := []string{typ + "sChanged"}
				if typ == "shipment" {
					lists = append(lists, typ+"sAdded")
				}
				for _, list := range lists {
					payloads, refusal := f.subscribe(t, f.gateway, token, fmt.Sprintf(`{ %s(namespace: %q, limit: 200) { namespace ref valueCents } }`, list, ns))
					if refusal != "" {
						t.Fatalf("%s %s: %s", who, list, refusal)
					}
					got := seen{}
					for _, p := range payloads {
						got.add(t, list, p)
					}
					got.check(t, who+" "+list, want)
				}
			}
		}
	}
}

// twoNamespacesPaged is the reproduction: a caller's own regions, a blank
// closing time and a related grant, over both namespaces at once, asking for
// a restricted field page by page.
func (f *rowsFixture) twoNamespacesPaged(t *testing.T) {
	everywhere := func(rowSpec) bool { return true }
	want := f.allowed("ann-all", everywhere)
	var hidden, shown, east, west int
	for key, v := range want {
		if v == nil {
			hidden++
		} else {
			shown++
		}
		if strings.HasPrefix(key, "east") {
			east++
		} else {
			west++
		}
	}
	if hidden == 0 || shown == 0 || east == 0 || west == 0 {
		t.Fatalf("the rows tell nothing: %v", want)
	}
	for _, typ := range []string{"shipment", "shipmentCard"} {
		for _, page := range []int{1, 3, 100} {
			f.page(t, f.gateway, "ann-all", typ+"s", "*", "", page).check(t, fmt.Sprintf("%ss of both namespaces, %d a page", typ, page), want)
		}
		// each namespace's rows by that namespace's list alone
		for key := range want {
			r := f.row(t, func(r rowSpec) bool { return r.key() == key })
			if (r.ns == "east") != (r.region == "north") {
				t.Errorf("%s is in region %s, which ann does not cover there", key, r.region)
			}
		}
		payloads, refusal := f.subscribe(t, f.gateway, "ann-all", `{ `+typ+`sChanged(namespace: "*", limit: 200) { namespace ref valueCents } }`)
		if refusal != "" || len(payloads) != 1 {
			t.Fatalf("%d payloads, %s", len(payloads), refusal)
		}
		got := seen{}
		got.add(t, typ+"sChanged", payloads[0])
		got.check(t, typ+"sChanged of both", want)
		f.page(t, f.gateway, "eastlist", typ+"s", "*", "", 2).check(t, "a list held in one namespace only", f.allowed("eastlist", everywhere))
	}
	for _, page := range []int{1, 2, 3} {
		f.added(t, "ann-all", "*", "", page).check(t, fmt.Sprintf("shipmentsAdded of both, %d a page", page), want)
	}
	for _, ns := range []string{"east", "west"} {
		in := func(r rowSpec) bool { return r.ns == ns }
		f.added(t, "ann", ns, "", 2).check(t, "shipmentsAdded of "+ns, f.allowed("ann", in))
		f.added(t, "ann", ns, `, where: [{field: "status", op: EQ, value: "moving"}]`, 1).check(t, "the moving shipmentsAdded of "+ns,
			f.allowed("ann", func(r rowSpec) bool { return in(r) && r.status == "moving" }))
	}
	f.added(t, "stranger", "east", "", 2).check(t, "shipmentsAdded of a stranger", seen{})
}

// added reads a list of what was added to its end, and fails on a page that
// is short with more to come: what a caller may not see takes no place.
func (f *rowsFixture) added(t *testing.T, token, ns, args string, page int) seen {
	t.Helper()
	payloads, refusal := f.subscribe(t, f.gateway, token, fmt.Sprintf(`{ shipmentsAdded(namespace: %q, limit: %d%s) { namespace ref valueCents } }`, ns, page, args))
	if refusal != "" {
		t.Fatal(refusal)
	}
	got := seen{}
	for i, p := range payloads {
		if n := len(got.add(t, "shipmentsAdded", p)); n != page && i < len(payloads)-1 {
			t.Errorf("%s in %s%s: page %d of %d has %d rows, want %d", token, ns, args, i+1, len(payloads), n, page)
		}
	}
	return got
}

// missingGrants: a caller without the attribute, the list, or a value in it
// is refused outright, by every read alike.
func (f *rowsFixture) missingGrants(t *testing.T) {
	r := f.row(t, func(r rowSpec) bool { return f.callers["ann"].sees(r) })
	for _, token := range []string{"nolists", "starlist", "blanklist", "nouser", "driver", "plain"} {
		for _, typ := range []string{"shipment", "shipmentCard"} {
			one := fmt.Sprintf(`(namespace: %q, id: %q) { ref }`, r.ns, r.id)
			many := fmt.Sprintf(`(namespace: %q) { ref }`, r.ns)
			for _, q := range []string{typ + one, typ + "s" + many} {
				if res := f.ask(t, f.gateway, token, "{ "+q+" }", nil); !strings.Contains(res.refusal(), notAllowed) || len(res.Data) > 0 && res.Data[strings.SplitN(q, "(", 2)[0]] != nil {
					t.Errorf("%s asking %s: %+v", token, q, res)
				}
			}
			subs := []string{typ + "Changed" + one, typ + "sChanged" + many}
			if typ == "shipment" {
				subs = append(subs, typ+"sAdded"+many)
			}
			for _, q := range subs {
				if payloads, refusal := f.subscribe(t, f.gateway, token, "{ "+q+" }"); !strings.Contains(refusal, notAllowed) || len(payloads) > 0 {
					t.Errorf("%s following %s: %v, %q", token, q, payloads, refusal)
				}
			}
		}
	}
	// nor is a row that is not the caller's told from one that is not there
	other := f.row(t, func(r rowSpec) bool { return r.held })
	get := func(id uuid.UUID) string {
		return f.ask(t, f.gateway, "ann", fmt.Sprintf(`{ shipment(namespace: %q, id: %q) { ref } }`, other.ns, id), nil).refusal()
	}
	if held, gone := get(other.id), get(uuid.New()); held == "" || held != gone {
		t.Errorf("a row out of reach says %q, and none says %q", held, gone)
	}
}

// callerFilters: whatever a caller filters by, orders by or resumes after,
// it gets rows of its own.
func (f *rowsFixture) callerFilters(t *testing.T) {
	mine := f.allowed("ann", func(r rowSpec) bool { return r.ns == "east" })
	held := f.row(t, func(r rowSpec) bool { return r.ns == "east" && r.held })
	where := func(parts ...string) string { return ", where: [" + strings.Join(parts, ", ") + "]" }
	filter := func(field, op, value string) string {
		return fmt.Sprintf(`{field: %q, op: %s, value: %q}`, field, op, value)
	}
	for _, typ := range []string{"shipments", "shipmentCards"} {
		for name, c := range map[string]struct {
			args string
			want func(rowSpec) bool
		}{
			"another region":  {where(filter("region", "EQ", "south")), func(r rowSpec) bool { return r.region == "south" }},
			"a closed status": {where(filter("status", "EQ", "draft")), func(r rowSpec) bool { return r.status == "draft" }},
			"everything":      {where(filter("ref", "GTE", "")), func(rowSpec) bool { return true }},
			"a held row":      {where(filter("ref", "EQ", held.ref)), func(r rowSpec) bool { return r.ref == held.ref }},
			"a like":          {where(filter("ref", "LIKE", "%")), func(rowSpec) bool { return true }},
			"sql in a value":  {where(filter("region", "EQ", "south' OR 1=1 --")), func(rowSpec) bool { return false }},
			"its own, fewer":  {where(filter("status", "EQ", "open")), func(r rowSpec) bool { return r.status == "open" }},
		} {
			got := f.page(t, f.gateway, "ann", typ, "east", c.args, 2)
			got.check(t, typ+" filtered to "+name, f.allowed("ann", func(r rowSpec) bool { return r.ns == "east" && c.want(r) }))
		}
		for _, args := range []string{where(filter("namespace", "EQ", "west")), where(filter("1=1) OR (region", "EQ", "south"))} {
			res := f.ask(t, f.gateway, "ann", `{ `+typ+`(namespace: "east"`+args+`) { namespace ref valueCents } }`, nil)
			if res.refusal() != "" {
				continue
			}
			got := seen{}
			got.add(t, typ, res)
			for key := range got {
				if _, ok := mine[key]; !ok {
					t.Errorf("%s with %s gave %s", typ, args, key)
				}
			}
		}
		// a cursor of the admin's, at a row ann cannot read
		res := f.ask(t, f.gateway, "admin", `{ `+typ+`(namespace: "east", order: "ref", where: [`+filter("ref", "EQ", held.ref)+`]) { cursor } }`, nil)
		after := res.Data[typ].([]any)[0].(map[string]any)["cursor"]
		res = f.ask(t, f.gateway, "ann", fmt.Sprintf(`{ %s(namespace: "east", order: "ref", after: %q) { namespace ref valueCents } }`, typ, after), nil)
		got := seen{}
		got.add(t, typ, res)
		got.check(t, typ+" after another's cursor", f.allowed("ann", func(r rowSpec) bool { return r.ns == "east" && r.ref > held.ref }))
		// and the namespace is still the caller's
		if res := f.ask(t, f.gateway, "ann", `{ `+typ+`(namespace: "*") { ref } }`, nil); !strings.Contains(res.refusal(), "all-namespace") {
			t.Errorf("ann listing every namespace: %+v", res)
		}
	}
}

// hiddenValues: a filter by a field shown on some rows tests only those, so
// no comparison tells anything of the others; and no order does.
func (f *rowsFixture) hiddenValues(t *testing.T) {
	hidden := f.row(t, func(r rowSpec) bool { return r.ns == "east" && f.callers["ann"].sees(r) && !r.shared })
	for _, typ := range []string{"shipments", "shipmentCards"} {
		for _, c := range []struct {
			op   string
			want func(cents int) bool
		}{
			{"EQ", func(n int) bool { return n == hidden.cents }}, {"NE", func(n int) bool { return n != hidden.cents }},
			{"GTE", func(n int) bool { return n >= hidden.cents }}, {"LTE", func(n int) bool { return n <= hidden.cents }},
		} {
			args := fmt.Sprintf(`, where: [{field: "value_cents", op: %s, value: "%d"}]`, c.op, hidden.cents)
			want := f.allowed("ann", func(r rowSpec) bool { return r.ns == "east" && r.shared && c.want(r.cents) })
			f.page(t, f.gateway, "ann", typ, "east", args, 2).check(t, typ+" by value "+c.op, want)
			list := typ + "Changed"
			payloads, refusal := f.subscribe(t, f.gateway, "ann", fmt.Sprintf(`{ %s(namespace: "east", limit: 200%s) { namespace ref valueCents } }`, list, args))
			if refusal != "" {
				t.Fatal(refusal)
			}
			got := seen{}
			got.add(t, list, payloads[0])
			got.check(t, list+" by value "+c.op, want)
			// a lead is shown it on every row
			f.page(t, f.gateway, "lee", typ, "east", args, 2).check(t, typ+" of the lead's by value "+c.op,
				f.allowed("lee", func(r rowSpec) bool { return r.ns == "east" && c.want(r.cents) }))
		}
		for _, order := range []string{"value_cents", "-value_cents"} {
			q := fmt.Sprintf(`{ %s(namespace: "east", order: %q) { ref } }`, typ, order)
			if res := f.ask(t, f.gateway, "ann", q, nil); !strings.Contains(res.refusal(), "cannot order by value_cents, which is hidden from this caller") {
				t.Errorf("ann ordering %s by it: %+v", typ, res)
			}
			if res := f.ask(t, f.gateway, "lee", q, nil); res.refusal() != "" {
				t.Errorf("the lead ordering %s by it: %+v", typ, res)
			}
		}
		// what a field's rule reads is not in the answer because it was read
		res := f.ask(t, f.gateway, "ann", `{ `+typ+`(namespace: "east") { valueCents } }`, nil)
		for _, v := range res.Data[typ].([]any) {
			if doc := v.(map[string]any); len(doc) != 1 {
				t.Errorf("asked for one field, got %v", doc)
			}
		}
	}
	// where the hidden value is said to be, its value is not
	res := f.ask(t, f.gateway, "ann", fmt.Sprintf(`{ shipment(namespace: "east", id: %q) { valueCents } }`, hidden.id), nil)
	if len(res.Errors) != 1 || strings.Contains(res.Errors[0].Message, fmt.Sprint(hidden.cents)) ||
		res.Errors[0].Message != "hidden: Shipment.valueCents is shown when kind is one of admin, lead, or kind is agent and its tags contains shared" {
		t.Errorf("the hidden field says %+v", res.Errors)
	}
}

// policyNarrows: a Policy's conditions are met as well as the schema's, by a
// get, a list, its pages and its subscriptions alike — also for the admin,
// whom the schema lets see every row.
func (f *rowsFixture) policyNarrows(t *testing.T) {
	policy := func(r rowSpec) bool {
		return r.grant != "elsewhere" && (r.status == "open" || r.shared) && r.ref != "s001" && r.ref != "s002"
	}
	for _, token := range []string{"admin", "ann", "lee"} {
		for _, typ := range []string{"shipment", "shipmentCard"} {
			for _, ns := range []string{"east", "west"} {
				want := f.allowed(token, func(r rowSpec) bool { return r.ns == ns && policy(r) })
				got := seen{}
				for _, r := range f.rows {
					if r.ns != ns {
						continue
					}
					if res := f.ask(t, f.narrowed, token, fmt.Sprintf(`{ %s(namespace: %q, id: %q) { namespace ref valueCents } }`, typ, ns, r.id), nil); res.refusal() == "" {
						got.add(t, typ, res)
					}
				}
				who := token + " in " + ns + ", narrowed: "
				got.check(t, who+typ, want)
				f.page(t, f.narrowed, token, typ+"s", ns, "", 2).check(t, who+typ+"s", want)
				f.page(t, f.narrowed, token, typ+"s", ns, `, where: [{field: "status", op: EQ, value: "moving"}]`, 2).check(t, who+typ+"s filtered",
					f.allowed(token, func(r rowSpec) bool { return r.ns == ns && policy(r) && r.status == "moving" }))
				payloads, refusal := f.subscribe(t, f.narrowed, token, fmt.Sprintf(`{ %ssChanged(namespace: %q, limit: 200) { namespace ref valueCents } }`, typ, ns))
				if refusal != "" {
					t.Fatal(refusal)
				}
				got = seen{}
				got.add(t, typ+"sChanged", payloads[0])
				got.check(t, who+typ+"sChanged", want)
			}
		}
	}
	// a caller the rules refuse is refused, whatever the policy adds
	if res := f.ask(t, f.narrowed, "nolists", `{ shipments(namespace: "east") { ref } }`, nil); !strings.Contains(res.refusal(), notAllowed) {
		t.Errorf("a caller with no list: %+v", res)
	}
	// a narrowing that cannot be done refuses, though the policy ignores it
	h, err := loomgql.New(loomgql.Config{Services: []*loom.Client{f.cli}, Policy: func(_ context.Context, d loomgql.Decision) error {
		_ = d.Narrow(loom.Condition{Field: "colour", Values: []string{"red"}})
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if res := f.ask(t, h, "", `{ shipments(namespace: "east") { ref } }`, nil); !strings.Contains(res.refusal(), "no such field") {
		t.Errorf("narrowed by a field that is not there: %+v", res)
	}
}

// commands: a rule on a command compares the row it would change.
func (f *rowsFixture) commands(t *testing.T) {
	move := func(token string, r rowSpec, id uuid.UUID) string {
		return f.ask(t, f.gateway, token, fmt.Sprintf(`mutation { moveShipment(input: {namespace: %q, aggregateId: %q, region: %q}) { status } }`, r.ns, id, r.region), nil).refusal()
	}
	for _, r := range f.rows {
		if r.ns != "east" {
			continue
		}
		may := r.region == "north" && !r.closed && r.status != "draft"
		if why := move("ann", r, r.id); (why == "") != may || !may && !strings.Contains(why, notAllowed) {
			t.Errorf("ann moving %+v: %q", r, why)
		}
	}
	r := f.row(t, func(r rowSpec) bool { return f.callers["ann"].sees(r) })
	if why := move("ann", r, uuid.New()); !strings.Contains(why, notAllowed) {
		t.Errorf("ann moving what is not there: %q", why)
	}
	if why := move("lee", r, r.id); why == "" {
		t.Error("a lead, whom no rule of the command is for, moved a shipment")
	}
}

// rest: the REST surface runs the same operations.
func (f *rowsFixture) rest(t *testing.T) {
	h, err := loomgql.REST(f.gateway)
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequestWithContext(f.ctx, http.MethodGet, "/shipments?namespace=*&limit=200&fields=namespace,ref,valueCents", nil)
	r.Header.Set("Authorization", "Bearer ann-all")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var out struct {
		Data   []map[string]any
		Errors []struct{ Extensions map[string]any }
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || w.Code != http.StatusOK {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	got := seen{}
	for _, doc := range out.Data {
		got[fmt.Sprintf("%v/%v", doc["namespace"], doc["ref"])] = doc["valueCents"]
	}
	got.check(t, "over REST", f.allowed("ann-all", func(rowSpec) bool { return true }))
	if len(out.Errors) == 0 || out.Errors[0].Extensions["code"] != loomgql.FieldHidden {
		t.Errorf("REST does not say a value is hidden: %+v", out.Errors)
	}
}

// records: a rule of a record, on a list it holds.
func (f *rowsFixture) records(t *testing.T) {
	for token, want := range map[string]int{"admin": 3, "ann": 3, "stranger": 0} {
		res := f.ask(t, f.gateway, token, `{ grants(namespace: "east") { id } }`, nil)
		if got, _ := res.Data["grants"].([]any); res.refusal() != "" || len(got) != want {
			t.Errorf("%s lists %d grants (%s), want %d", token, len(got), res.refusal(), want)
		}
		res = f.ask(t, f.gateway, token, fmt.Sprintf(`{ grant(namespace: "east", id: %q) { status } }`, f.grants["eastactive"]), nil)
		if (res.refusal() == "") != (want > 0) {
			t.Errorf("%s gets a grant: %+v", token, res)
		}
	}
}

// wholeNumbers: a rule on a whole number tells it from its neighbours, also
// where a float cannot. What a list's statement finds is what a get, a
// subscription and a command find in the document, and a value hidden by such
// a rule is on no row that a filter by it matches.
func (f *rowsFixture) wholeNumbers(t *testing.T) {
	const edge = 1 << 53 // the seal is shown on this one alone
	serials := []int64{0, 7, -7, edge - 1, edge, edge + 1, edge + 2, 1 - edge, -edge, -edge - 1,
		math.MaxInt64 - 1, math.MaxInt64, math.MinInt64, math.MinInt64 + 1}
	ids := map[int64]uuid.UUID{}
	permitted := map[int64]bool{}
	dispatch := func(cmd loom.Command) {
		t.Helper()
		if err := f.cli.Dispatch(f.ctx, cmd); err != nil {
			t.Fatal(err)
		}
	}
	base := func(id uuid.UUID) loom.CommandBase { return loom.CommandBase{Namespace: "east", AggregateID: id} }
	for i, n := range serials {
		ids[n], permitted[n] = uuid.New(), i%2 == 0
		dispatch(&depotsgen.SaveCrate{CommandBase: base(ids[n]), Ref: fmt.Sprint(n), Serial: n, Batches: []int64{5, n}, Seal: "seal " + fmt.Sprint(n)})
		if permitted[n] {
			dispatch(&depotsgen.SavePermit{CommandBase: base(uuid.New()), Serial: n})
		}
	}
	f.eventually(t, "every crate's card is there", func() bool {
		cards, err := f.cli.QueryEntities(f.ctx, "CrateCard", loom.Query{Namespace: "east", Limit: 100})
		return err == nil && len(cards) == len(serials)
	})

	// a token is the caller's kind and its serial, which is also its list
	h, err := loomgql.New(loomgql.Config{
		Services: []*loom.Client{f.cli},
		Final:    func(context.Context, loomgql.Following) (bool, error) { return true, nil },
		Auth: func(r *http.Request) (loomgql.Access, error) {
			kind, serial, _ := strings.Cut(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), " ")
			return loomgql.Access{Namespaces: []string{"east"}, Mutate: true, Attrs: map[string]string{"kind": kind, "serial": serial},
				Lists: map[string]map[string][]string{"east": {"serials": {serial, "5"}}}}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// rows adds an answer's crates to got, and checks where the seal is shown
	rows := func(got map[string]bool, who string, v any) {
		t.Helper()
		list, isList := v.([]any)
		if !isList {
			list = []any{v}
		}
		for _, v := range list {
			doc := v.(map[string]any)
			ref := doc["ref"].(string)
			got[ref] = true
			if shown := doc["seal"] != nil; shown != (ref == fmt.Sprint(edge)) {
				t.Errorf("%s: the seal of %s is %v", who, ref, doc["seal"])
			}
		}
	}
	const shape = " { ref seal }"
	for kind, rule := range map[string]func(n, serial int64) bool{
		"one":         func(n, serial int64) bool { return n == serial },
		"some":        func(n, serial int64) bool { return n == serial },
		"rest":        func(n, serial int64) bool { return n != serial },
		"batch":       func(n, serial int64) bool { return n == serial },
		"unbatched":   func(n, serial int64) bool { return n != serial },
		"permit":      func(n, _ int64) bool { return permitted[n] },
		"unpermitted": func(n, _ int64) bool { return !permitted[n] },
	} {
		callers := []int64{7, edge, edge + 1, -edge - 1, math.MaxInt64}
		if strings.HasSuffix(kind, "permit") || strings.HasSuffix(kind, "permitted") {
			callers = callers[:1] // the caller's number is not asked for
		}
		for _, serial := range callers {
			token := fmt.Sprint(kind, " ", serial)
			want := map[string]bool{}
			for _, n := range serials {
				if rule(n, serial) {
					want[fmt.Sprint(n)] = true
				}
			}
			for _, typ := range []string{"crate", "crateCard"} {
				check := func(what string, got, want map[string]bool) {
					t.Helper()
					if !maps.Equal(got, want) {
						t.Errorf("%s, %s:\n got %v\nwant %v", token, what, slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
					}
				}
				got, followed := map[string]bool{}, map[string]bool{}
				for _, n := range serials {
					one := fmt.Sprintf(`(namespace: "east", id: %q)`, ids[n]) + shape
					if res := f.ask(t, h, token, "{ "+typ+one+" }", nil); res.refusal() == "" {
						rows(got, token+" "+typ, res.Data[typ])
					}
					payloads, _ := f.subscribe(t, h, token, "{ "+typ+"Changed"+one+" }")
					for _, p := range payloads {
						rows(followed, token+" "+typ+"Changed", p.Data[typ+"Changed"])
					}
				}
				check(typ, got, want)
				check(typ+"Changed", followed, want)

				// by the seal, only the row that shows it is found
				sealed := map[string]bool{}
				if want[fmt.Sprint(edge)] {
					sealed[fmt.Sprint(edge)] = true
				}
				for where, want := range map[string]map[string]bool{
					"": want,
					`, where: [{field: "seal", op: LIKE, value: "seal"}]`:                              sealed,
					`, where: [{field: "seal", op: NE, value: "x"}]`:                                   sealed,
					fmt.Sprintf(`, where: [{field: "seal", op: EQ, value: "seal %d"}]`, int64(edge+1)): {},
				} {
					args := `(namespace: "east", limit: 100` + where + ")" + shape
					res := f.ask(t, h, token, "{ "+typ+"s"+args+" }", nil)
					if why := res.refusal(); why != "" {
						t.Fatal(why)
					}
					got := map[string]bool{}
					rows(got, token+" "+typ+"s", res.Data[typ+"s"])
					check(typ+"s"+where, got, want)
					lists := []string{typ + "sChanged"}
					if typ == "crate" && where == "" {
						lists = append(lists, "cratesAdded")
					}
					for _, list := range lists {
						payloads, refusal := f.subscribe(t, h, token, "{ "+list+args+" }")
						if refusal != "" {
							t.Fatal(refusal)
						}
						got := map[string]bool{}
						for _, p := range payloads {
							rows(got, token+" "+list, p.Data[list])
						}
						check(list+where, got, want)
					}
				}
			}
		}
	}
	for _, serial := range serials {
		for _, n := range serials {
			res := f.ask(t, h, fmt.Sprint("one ", serial), fmt.Sprintf(`mutation { sealCrate(input: {namespace: "east", aggregateId: %q, seal: "seal %d"}) { status } }`, ids[n], n), nil)
			if (res.refusal() == "") != (n == serial) {
				t.Errorf("the caller of %d sealing %d: %q", serial, n, res.refusal())
			}
		}
	}
	// and the number is answered as it is
	for _, q := range []string{fmt.Sprintf(`{ crate(namespace: "east", id: %q) { serial batches } }`, ids[edge+1]),
		`{ crateCards(namespace: "east") { serial batches } }`} {
		body, _ := json.Marshal(map[string]any{"query": q})
		r := httptest.NewRequestWithContext(f.ctx, http.MethodPost, "/", bytes.NewReader(body))
		r.Header.Set("Authorization", "Bearer admin")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if !strings.Contains(w.Body.String(), `"serial":9007199254740993`) || !strings.Contains(w.Body.String(), `[5,9007199254740993]`) {
			t.Errorf("%s: %s", q, w.Body)
		}
	}
}

// blankValues: what is blank, and what is 0 or false, is the same to a read
// of one row and to a list of them, however the zero time is spelled and
// where a row was stored before it had the field. A field guarded by a blank
// comparison is not found by its value where it is hidden.
func (f *rowsFixture) blankValues(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	ten := time.Time{}.In(time.FixedZone("", 10*60*60)) // the zero time, on another clock
	type label struct {
		ref, marker string
		due         time.Time
		count       int64
		done        bool
		// what the rules are to make of it; early is a due time that is
		// blank as an instant, and is not the text of the zero time
		marked, dueSet, early bool
	}
	labels := []label{
		{ref: "empty"},
		{ref: "nil", marker: uuid.Nil.String(), count: 5, done: true},
		{ref: "zero", marker: "0001-01-01T00:00:00Z", due: now, count: 5, done: true, dueSet: true},
		{ref: "offset", marker: "0001-01-01T00:00:00+00:00", due: ten, count: 5, done: true, marked: true, early: true},
		{ref: "behind", marker: "0001-01-01T00:00:00-00:00", count: 5, done: true, marked: true},
		{ref: "clock", marker: ten.Format(time.RFC3339), due: now, count: 5, done: true, marked: true, dueSet: true},
		{ref: "text", marker: "x", due: now, count: 5, done: true, marked: true, dueSet: true},
		{ref: "old"}, // and then all of it is taken away
	}
	ids := map[string]uuid.UUID{}
	base := func(id uuid.UUID) loom.CommandBase { return loom.CommandBase{Namespace: "east", AggregateID: id} }
	for _, l := range labels {
		ids[l.ref] = uuid.New()
		if err := f.cli.Dispatch(f.ctx, &depotsgen.SaveLabel{CommandBase: base(ids[l.ref]), Ref: l.ref, Marker: l.marker, DueAt: l.due, Count: l.count, Done: l.done, Note: "note " + l.ref}); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.cli.Dispatch(f.ctx, &depotsgen.SavePermit{CommandBase: base(uuid.New()), Serial: 0}); err != nil {
		t.Fatal(err)
	}
	f.eventually(t, "every label's card is there", func() bool {
		cards, err := f.cli.QueryEntities(f.ctx, "LabelCard", loom.Query{Namespace: "east", Limit: 100})
		return err == nil && len(cards) == len(labels)
	})
	f.exec(t, `UPDATE loom_t_depots_label SET marker = NULL, due_at = NULL, count = NULL, done = NULL WHERE ref = 'old'`,
		`UPDATE loom_entities SET data = data - 'marker' - 'due_at' - 'count' - 'done' WHERE entity_type = 'LabelCard' AND data->>'ref' = 'old'`,
		`UPDATE loom_entities SET data = json_remove(data, '$.marker', '$.due_at', '$.count', '$.done') WHERE entity_type = 'LabelCard' AND data->>'ref' = 'old'`)

	h, err := loomgql.New(loomgql.Config{
		Services: []*loom.Client{f.cli},
		Final:    func(context.Context, loomgql.Following) (bool, error) { return true, nil },
		Auth: func(r *http.Request) (loomgql.Access, error) {
			kind := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			return loomgql.Access{Namespaces: []string{"east"}, Attrs: map[string]string{"kind": kind}}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	marked := map[string]bool{}
	for _, l := range labels {
		marked[l.ref] = l.marked
	}
	rows := func(got map[string]bool, who string, v any) {
		t.Helper()
		list, isList := v.([]any)
		if !isList {
			list = []any{v}
		}
		for _, v := range list {
			doc := v.(map[string]any)
			ref := doc["ref"].(string)
			got[ref] = true
			if (doc["note"] != nil) != marked[ref] {
				t.Errorf("%s: the note of %s is %v", who, ref, doc["note"])
			}
		}
	}
	const shape = " { ref note }"
	for _, typ := range []string{"label", "labelCard"} {
		// a column is an instant, and a document's time is what it says
		due := func(l label) bool { return l.dueSet || l.early && typ == "labelCard" }
		for kind, rule := range map[string]func(label) bool{
			"admin":    func(label) bool { return true },
			"marked":   func(l label) bool { return l.marked },
			"unmarked": func(l label) bool { return !l.marked },
			"due":      due,
			"undue":    func(l label) bool { return !due(l) },
			"none":     func(l label) bool { return l.count == 0 },
			"some":     func(l label) bool { return l.count != 0 },
			"counted":  func(label) bool { return true },
			"undone":   func(l label) bool { return !l.done },
			"permit":   func(l label) bool { return l.count == 0 },
		} {
			want := map[string]bool{}
			for _, l := range labels {
				if rule(l) {
					want[l.ref] = true
				}
			}
			check := func(what string, got, want map[string]bool) {
				t.Helper()
				if !maps.Equal(got, want) {
					t.Errorf("%s, %s:\n got %v\nwant %v", kind, what, slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
				}
			}
			got, followed := map[string]bool{}, map[string]bool{}
			for _, l := range labels {
				one := fmt.Sprintf(`(namespace: "east", id: %q)`, ids[l.ref]) + shape
				if res := f.ask(t, h, kind, "{ "+typ+one+" }", nil); res.refusal() == "" {
					rows(got, kind+" "+typ, res.Data[typ])
				}
				payloads, _ := f.subscribe(t, h, kind, "{ "+typ+"Changed"+one+" }")
				for _, p := range payloads {
					rows(followed, kind+" "+typ+"Changed", p.Data[typ+"Changed"])
				}
			}
			check(typ, got, want)
			check(typ+"Changed", followed, want)

			lists := []string{typ + "s", typ + "sChanged"}
			if typ == "label" {
				lists = append(lists, "labelsAdded")
			}
			read := func(list, where string) map[string]bool {
				t.Helper()
				got, q := map[string]bool{}, "{ "+list+`(namespace: "east", limit: 100`+where+")"+shape+" }"
				payloads, refusal := []rowsAnswer(nil), ""
				if list == typ+"s" {
					res := f.ask(t, h, kind, q, nil)
					payloads, refusal = []rowsAnswer{res}, res.refusal()
				} else {
					payloads, refusal = f.subscribe(t, h, kind, q)
				}
				if refusal != "" {
					t.Fatal(refusal)
				}
				for _, p := range payloads {
					rows(got, kind+" "+list, p.Data[list])
				}
				return got
			}
			for _, list := range lists {
				check(list, read(list, ""), want)
			}
			if kind != "admin" {
				continue
			}
			// by its note a label is found only where the note is shown
			for _, list := range lists {
				for _, l := range labels {
					want := map[string]bool{}
					if l.marked {
						want[l.ref] = true
					}
					check(list+" by the note of "+l.ref, read(list, fmt.Sprintf(`, where: [{field: "note", op: EQ, value: "note %s"}]`, l.ref)), want)
				}
			}
		}
	}
}

// exec changes stored rows behind the client: a statement for both stores,
// then one for PostgreSQL and one for SQLite.
func (f *rowsFixture) exec(t *testing.T, both, postgres, sqlite string) {
	t.Helper()
	if f.store.DB != nil {
		for _, q := range []string{both, postgres} {
			if _, err := f.store.DB.Exec(f.ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		return
	}
	db, err := sql.Open("sqlite", f.store.SQLitePath+"?_pragma=busy_timeout(30000)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{both, sqlite} {
		if _, err := db.ExecContext(f.ctx, q); err != nil {
			t.Fatal(err)
		}
	}
}

// live: a row that stops being the caller's leaves the list it follows, and
// ends what follows the row alone; and one whose field stops being shown is
// sent again without it.
func (f *rowsFixture) live(t *testing.T) {
	srv := httptest.NewServer(f.live_)
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(f.ctx)
	t.Cleanup(cancel) // before the server waits for its streams
	follow := func(query string) *bufio.Scanner {
		t.Helper()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/?query="+url.QueryEscape("subscription "+query), nil)
		req.Header.Set("Authorization", "Bearer ann")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = resp.Body.Close() })
		s := bufio.NewScanner(resp.Body)
		s.Buffer(nil, 1<<20)
		return s
	}
	next := func(s *bufio.Scanner, field string) seen {
		t.Helper()
		event, data := readSSE(t, s)
		var a rowsAnswer
		if err := json.Unmarshal([]byte(data), &a); err != nil || event != "next" || a.refusal() != "" {
			t.Fatalf("%s: %s %s", field, event, data)
		}
		got := seen{}
		got.add(t, field, a)
		return got
	}
	refused := func(s *bufio.Scanner, what string) {
		t.Helper()
		if event, data := readSSE(t, s); event == "next" && !strings.Contains(data, `"data":null`) || !strings.Contains(data, notAllowed) {
			t.Errorf("%s: %s %s", what, event, data)
		}
	}
	mine := func() seen { return f.allowed("ann", func(r rowSpec) bool { return r.ns == "east" }) }
	// settles reads payloads until the list is what the rules now allow
	settles := func(s *bufio.Scanner, field, what string) {
		t.Helper()
		for range 5 {
			if maps.Equal(next(s, field), mine()) {
				return
			}
		}
		t.Errorf("%s: %s did not follow", what, field)
	}
	at := slices.IndexFunc(f.rows, func(r rowSpec) bool { return r.ns == "east" && r.shared && f.callers["ann"].sees(r) })
	r := &f.rows[at]
	save := func(tags ...string) {
		t.Helper()
		if err := f.cli.Dispatch(ctx, &depotsgen.SaveShipment{CommandBase: loom.CommandBase{Namespace: r.ns, AggregateID: r.id},
			Ref: r.ref, DepotId: f.depots[r.ns+r.grant], Region: r.region, Status: r.status, Tags: tags, ValueCents: int64(r.cents)}); err != nil {
			t.Fatal(err)
		}
	}
	const shape = " { namespace ref valueCents }"
	list := follow(`{ shipmentsChanged(namespace: "east", limit: 200)` + shape + ` }`)
	one := follow(fmt.Sprintf(`{ shipmentChanged(namespace: "east", id: %q)`+shape+` }`, r.id))
	next(list, "shipmentsChanged").check(t, "the list as it opened", mine())
	next(one, "shipmentChanged").check(t, "the row as it opened", seen{r.key(): float64(r.cents)})

	// the field's rule stops holding
	r.shared = false
	save("private")
	next(one, "shipmentChanged").check(t, "the row, its value hidden", seen{r.key(): nil})
	settles(list, "shipmentsChanged", "a value hidden")

	// the row's own field stops matching
	r.region = "south"
	save("private")
	settles(list, "shipmentsChanged", "a row out of its region")
	refused(one, "the row, out of its region")

	// and a related row does, which changes no shipment
	left := f.row(t, func(r rowSpec) bool { return r.ns == "east" && f.callers["ann"].sees(r) })
	one = follow(fmt.Sprintf(`{ shipmentChanged(namespace: "east", id: %q)`+shape+` }`, left.id))
	next(one, "shipmentChanged")
	if err := f.cli.Dispatch(ctx, &depotsgen.SaveGrant{CommandBase: loom.CommandBase{Namespace: "east", AggregateID: f.grants["eastactive"]},
		DepotId: f.depots["eastactive"], Status: "ended", Members: []string{"ann"}}); err != nil {
		t.Fatal(err)
	}
	for i := range f.rows {
		if f.rows[i].ns == "east" && f.rows[i].grant == "active" {
			f.rows[i].grant = "ended"
		}
	}
	settles(list, "shipmentsChanged", "a grant ended")
	refused(one, "the row, once its grant ended")
}
