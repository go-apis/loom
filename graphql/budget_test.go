package graphql

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gql "github.com/graphql-go/graphql"
)

// budgetHandler serves a cyclic graph — Item.children: [Item] — whose
// resolvers count how often they run.
func budgetHandler(t *testing.T, limits Limits) (*handler, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	item := gql.NewObject(gql.ObjectConfig{Name: "Item", Fields: gql.Fields{}})
	listArgs := gql.FieldConfigArgument{"limit": {Type: gql.Int}}
	list := func(p gql.ResolveParams) (any, error) {
		calls.Add(1)
		return []any{map[string]any{"id": "a"}}, nil
	}
	item.AddFieldConfig("id", &gql.Field{Type: gql.String})
	item.AddFieldConfig("children", &gql.Field{Type: gql.NewList(item), Args: listArgs, Resolve: list})
	schema, err := gql.NewSchema(gql.SchemaConfig{
		Query: gql.NewObject(gql.ObjectConfig{Name: "Query", Fields: gql.Fields{
			"items": &gql.Field{Type: gql.NewList(item), Args: listArgs, Resolve: list},
			"one":   &gql.Field{Type: item, Resolve: func(gql.ResolveParams) (any, error) { calls.Add(1); return map[string]any{"id": "a"}, nil }},
		}}),
		Subscription: gql.NewObject(gql.ObjectConfig{Name: "Subscription", Fields: gql.Fields{
			"changed": &gql.Field{Type: gql.String,
				Resolve: func(p gql.ResolveParams) (any, error) { return p.Source, nil },
				Subscribe: func(p gql.ResolveParams) (any, error) {
					out := make(chan any)
					go func() { defer close(out); <-p.Context.Done() }()
					return out, nil
				}},
		}}),
	})
	if err != nil {
		t.Fatal(err)
	}
	return &handler{schema: schema, maxDepth: DefaultMaxDepth, limits: limits}, &calls
}

func post(h http.Handler, body map[string]any, hdr ...string) *httptest.ResponseRecorder {
	raw, _ := json.Marshal(body)
	r := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(string(raw)))
	for i := 0; i+1 < len(hdr); i += 2 {
		r.Header.Set(hdr[i], hdr[i+1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestBudgetFieldCountRejectsBeforeResolvers(t *testing.T) {
	h, calls := budgetHandler(t, Limits{MaxFields: 5})
	// aliases and fragment spreads each count: 3 aliases × (one + id + frag{id}) = 9
	q := `{ a: one { ...f } b: one { ...f } c: one { ...f } } fragment f on Item { id x: id }`
	w := post(h, map[string]any{"query": q})
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "selects 9 fields") {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
	if calls.Load() != 0 {
		t.Fatalf("resolvers ran %d times before rejection", calls.Load())
	}
	if w := post(h, map[string]any{"query": `{ one { id } }`}); w.Code != http.StatusOK || calls.Load() != 1 {
		t.Fatalf("small query: %d %s", w.Code, w.Body)
	}
}

func TestBudgetCostCountsListFanoutThroughVariablesAndFragments(t *testing.T) {
	h, calls := budgetHandler(t, Limits{MaxCost: 1000})
	cases := []struct {
		name  string
		query string
		vars  map[string]any
		ok    bool
	}{
		// items(1 + 10×(1 + children(1 + 10×1)))... = 1 + 10*(1+1+10*1) = 121
		{"literal small", `{ items(limit: 10) { id children(limit: 10) { id } } }`, nil, true},
		// default list size 100: 1 + 100*(1 + 1 + 100) > 1000
		{"default size", `{ items { id children { id } } }`, nil, false},
		{"variable", `query($n: Int) { items(limit: $n) { children(limit: $n) { id } } }`, map[string]any{"n": float64(50)}, false},
		{"variable default", `query($n: Int = 5) { items(limit: $n) { children(limit: $n) { id } } }`, nil, true},
		{"fragment", `{ items(limit: 40) { ...c } } fragment c on Item { children(limit: 40) { id } }`, nil, false},
		{"inline fragment", `{ items(limit: 40) { ... on Item { children(limit: 40) { id } } } }`, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := calls.Load()
			w := post(h, map[string]any{"query": tc.query, "variables": tc.vars})
			if tc.ok && w.Code != http.StatusOK {
				t.Fatalf("want admitted, got %d %s", w.Code, w.Body)
			}
			if !tc.ok {
				if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "query cost") {
					t.Fatalf("want rejected, got %d %s", w.Code, w.Body)
				}
				if calls.Load() != before {
					t.Fatal("resolver ran for a rejected query")
				}
			}
		})
	}
}

func TestBudgetFragmentBombIsMeasuredWithoutExpanding(t *testing.T) {
	h, _ := budgetHandler(t, Limits{MaxFields: 1000})
	var b strings.Builder
	b.WriteString(`{ one { ...f0 } }`)
	const n = 40
	for i := range n {
		b.WriteString(" fragment f" + itoa(i) + " on Item { ")
		if i == n-1 {
			b.WriteString("id }")
			continue
		}
		b.WriteString("a: children { ...f" + itoa(i+1) + " } b: children { ...f" + itoa(i+1) + " } }")
	}
	// once through the depth check, once through the field count alone
	for _, depth := range []int{DefaultMaxDepth, -1} {
		h.maxDepth = depth
		done := make(chan *httptest.ResponseRecorder)
		go func() { done <- post(h, map[string]any{"query": b.String()}) }()
		select {
		case w := <-done:
			if w.Code != http.StatusBadRequest {
				t.Fatalf("depth %d: got %d %s", depth, w.Code, w.Body)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("depth %d: measuring a fragment bomb did not finish", depth)
		}
	}
}

func itoa(i int) string { return strconv.Itoa(i) }

func TestBudgetKeepsIntrospectionUsable(t *testing.T) {
	h, _ := budgetHandler(t, Limits{MaxFields: 3, MaxCost: 3})
	w := post(h, map[string]any{"query": introspection})
	if w.Code != http.StatusOK || strings.Contains(w.Body.String(), `"errors"`) {
		t.Fatalf("introspection refused: %d %s", w.Code, w.Body.String()[:min(300, w.Body.Len())])
	}
	if _, err := h.Introspect(); err != nil {
		t.Fatal(err)
	}
}

func TestBudgetAppliesToExecutor(t *testing.T) {
	h, calls := budgetHandler(t, Limits{MaxCost: 50})
	res := h.Exec(context.Background(), `query($n: Int) { items(limit: $n) { children(limit: $n) { id } } }`, map[string]any{"n": 20})
	if len(res.Errors) != 1 || !strings.Contains(res.Errors[0], "query cost") || calls.Load() != 0 {
		t.Fatalf("got %+v, %d calls", res, calls.Load())
	}
}

func TestThrottlePerTenant(t *testing.T) {
	h, calls := budgetHandler(t, Limits{
		Throttle: RateLimit(0.001, 2),
		Tenant:   func(ctx context.Context) string { a, _ := AccessFrom(ctx); return a.Actor },
	})
	as := func(actor string) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(map[string]any{"query": `{ one { id } }`})
		r := httptest.NewRequest(http.MethodPost, "/graphql", strings.NewReader(string(raw)))
		r = r.WithContext(WithAccess(r.Context(), Access{All: true, Actor: actor}))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	for i := range 2 {
		if w := as("alice"); w.Code != http.StatusOK {
			t.Fatalf("request %d: %d %s", i, w.Code, w.Body)
		}
	}
	w := as("alice")
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" {
		t.Fatalf("third request: %d %v %s", w.Code, w.Header(), w.Body)
	}
	if calls.Load() != 2 {
		t.Fatalf("throttled request ran resolvers: %d", calls.Load())
	}
	if w := as("bob"); w.Code != http.StatusOK {
		t.Fatalf("other tenant throttled: %d", w.Code)
	}
	// the in-process executor is throttled the same way
	ctx := WithAccess(context.Background(), Access{All: true, Actor: "alice"})
	if res := h.Exec(ctx, `{ one { id } }`, nil); len(res.Errors) == 0 || !strings.Contains(res.Errors[0], "rate limit") {
		t.Fatalf("exec not throttled: %+v", res)
	}
}

func TestRateLimitRefills(t *testing.T) {
	now := time.Unix(0, 0)
	l := &rateLimiter{rate: 10, burst: 1, buckets: map[string]*bucket{}, now: func() time.Time { return now }}
	ctx := context.Background()
	if l.take(ctx, "t") != nil {
		t.Fatal("first denied")
	}
	err := l.take(ctx, "t")
	te, ok := err.(*ThrottledError)
	if !ok || te.RetryAfter <= 0 || te.RetryAfter > 100*time.Millisecond {
		t.Fatalf("got %v", err)
	}
	now = now.Add(100 * time.Millisecond)
	if err := l.take(ctx, "t"); err != nil {
		t.Fatalf("not refilled: %v", err)
	}
}

func TestMaxSubscriptionsPerTenant(t *testing.T) {
	h, _ := budgetHandler(t, Limits{MaxSubscriptions: 1, Tenant: func(context.Context) string { return "t" }})
	srv := httptest.NewServer(h)
	defer srv.Close()
	open := func() *http.Response {
		req, _ := http.NewRequest(http.MethodPost, srv.URL, strings.NewReader(`{"query":"subscription { changed }"}`))
		req.Header.Set("Accept", "text/event-stream")
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	first := open()
	if first.StatusCode != http.StatusOK {
		t.Fatalf("first: %d", first.StatusCode)
	}
	second := open()
	second.Body.Close()
	if second.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second: %d", second.StatusCode)
	}
	first.Body.Close()
	// the slot comes back once the first stream ends
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp := open()
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("subscription slot never released")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
