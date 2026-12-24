package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom"
	gql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e/orders"
	"github.com/go-apis/loom/loomtest"
	"github.com/go-apis/loom/opprofile"
)

// Use aliases, fragments, a variable lookup and both ways of traversing the
// schema. A type that only a hidden command uses must not be addressable.
const discover = `query Discover($input:String!) {
 view: __schema { queryType {...Fields} mutationType {...Fields} subscriptionType {...Fields} types {name} }
 command: __type(name:$input) {name inputFields { name }}
 record: __type(name:"Parcel"){...Fields}
} fragment Fields on __Type {fields(includeDeprecated:true){name}}`

func discoveryGateway(t testing.TB, filter bool) http.Handler {
	t.Helper()
	cli, err := loom.New(loom.Config{SQLitePath: loomtest.SQLitePath(t), Registry: orders.NewRegistry(), Bus: loom.NewMemoryBus(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	h, err := gql.New(gql.Config{Services: []*loom.Client{cli},
		FilterIntrospection: filter,
		Auth: func(r *http.Request) (gql.Access, error) {
			a := gql.Access{Namespaces: []string{"acme"}, Mutate: true, Roles: map[string]string{"acme": "member"}}
			switch r.Header.Get("Authorization") {
			case "Bearer reader":
				a.Mutate = false
			case "Bearer owner":
				a.Roles["acme"] = "owner"
			case "Bearer courier":
				a.Attrs = map[string]string{"kind": "courier", "depot": "north"}
			case "Bearer admin":
				a.Attrs = map[string]string{"kind": "admin"}
			default:
				return gql.Access{}, fmt.Errorf("unknown caller")
			}
			return a, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestFilteredIntrospection(t *testing.T) {
	h := discoveryGateway(t, true)
	raw, _ := json.Marshal(map[string]any{"query": discover, "variables": map[string]string{"input": "ShipOrderInput"}})
	fetch := func(h http.Handler, role string) string {
		req := httptest.NewRequestWithContext(t.Context(), "POST", "/graphql", strings.NewReader(string(raw)))
		req.Header.Set("Authorization", "Bearer "+role)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		b := w.Body.String()
		if w.Code != 200 || strings.Contains(b, `"errors"`) {
			t.Errorf("%s: %.320s", role, b)
		}
		return b
	}
	for _, tc := range []struct {
		role       string
		show, hide []string
	}{
		{"reader", []string{`"order"`, `"command":null`, `"mutationType":null`}, []string{`"shipOrder"`, `"customerSpend"`, `"customerSpendChanged"`, `"ShipOrderInput"`, `"Mutation"`}},
		{"owner", []string{`"shipOrder"`, `"customerSpend"`, `"customerSpendChanged"`, `"ShipOrderInput"`}, []string{`"command":null`, `"registerParcel"`}},
		{"courier", []string{`"label"`, `"registerParcel"`, `"placeOrder"`}, []string{`"insuredCents"`, `"ShipOrderInput"`, `"shipOrder"`}},
		{"admin", []string{`"insuredCents"`}, []string{`"shipOrder"`}},
	} {
		b := fetch(h, tc.role)
		for _, s := range tc.show {
			if !strings.Contains(b, s) {
				t.Errorf("%s missing %s", tc.role, s)
			}
		}
		for _, s := range tc.hide {
			if strings.Contains(b, s) {
				t.Errorf("%s sees %s", tc.role, s)
			}
		}
	}
	if !strings.Contains(fetch(discoveryGateway(t, false), "reader"), `"shipOrder"`) {
		t.Error("default schema changed")
	}
	var wg sync.WaitGroup
	for _, role := range []string{"reader", "owner", "reader", "owner"} {
		wg.Go(func() {
			for range 3 {
				if strings.Contains(fetch(h, role), `"shipOrder"`) != (role == "owner") {
					t.Errorf("wrong concurrent schema for %s", role)
				}
			}
		})
	}
	wg.Wait()
}

func TestFilteredIntrospectionExecutor(t *testing.T) {
	h := discoveryGateway(t, true)
	ex, _ := gql.AsExecutor(h)
	vars := map[string]any{"input": "ShipOrderInput"}
	check := func(ctx context.Context, allowed bool) {
		t.Helper()
		res := ex.Exec(ctx, discover, vars)
		if len(res.Errors) != 0 {
			t.Fatal(res.Errors)
		}
		if (res.Data["command"] != nil) != allowed {
			t.Errorf("shipOrder input: got %v, want visible=%v", res.Data["command"], allowed)
		}
	}
	a := gql.Access{All: true, Mutate: true, Roles: map[string]string{"north": "owner"}}
	check(gql.WithAccess(t.Context(), a), true)
	// A role in one named namespace counts, but wildcard list access
	// alone cannot authorize a single-object read.
	for _, tc := range []struct {
		role string
		want bool
	}{{"member", false}, {"owner", true}} {
		ctx := gql.WithAccess(t.Context(), gql.Access{All: true, Roles: map[string]string{"north": tc.role}})
		r := ex.Exec(ctx, `{ __schema {queryType {fields{name}}} }`, nil)
		raw, _ := json.Marshal(r.Data)
		if len(r.Errors) > 0 || strings.Contains(string(raw), `"customerSpend"`) != tc.want {
			t.Errorf("unexpected customerSpend visibility for %s: %s %v", tc.role, raw, r.Errors)
		}
	}
	a.Mutations = []string{"placeOrder"}
	check(gql.WithAccess(t.Context(), a), false)
	check(gql.WithAccess(t.Context(), gql.Access{}), false)
	p, err := opprofile.New(opprofile.Config{Bindings: []opprofile.Binding{{Product: "example", Kind: "reader", Operations: []string{"query:order"}}}, LeaseActive: func(context.Context, opprofile.Job) bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	job, err := p.Bind(t.Context(), opprofile.Job{Product: "example", Kind: "reader", Tenant: "acme", ID: "job", LeaseID: "lease", ExpiresAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if res := ex.Exec(gql.WithAccess(job, gql.Access{All: true, Mutate: true}), discover, vars); len(res.Errors) == 0 {
		t.Fatal("filtering widened a restricted job's permissions")
	}
}

func TestFilteredIntrospectionRootCollision(t *testing.T) {
	cli, err := loom.New(loom.Config{SQLitePath: loomtest.SQLitePath(t), Registry: orders.NewRegistry(), Bus: loom.NewMemoryBus(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	resolve := func(context.Context, map[string]any) (any, error) {
		t.Fatal("resolver should not have run")
		return nil, nil
	}
	h, err := gql.New(gql.Config{Services: []*loom.Client{cli}, FilterIntrospection: true, MCP: gql.MCPOptions{Off: true}, Fields: []gql.Field{
		{On: "Query", Name: "publish", Returns: "String", Resolve: resolve},
		{On: "Mutation", Name: "publish", Returns: "String", Resolve: resolve, Roles: []string{"owner"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	ex, _ := gql.AsExecutor(h)
	ctx := gql.WithAccess(t.Context(), gql.Access{All: true, Mutate: true, Roles: map[string]string{"*": "member"}})
	res := ex.Exec(ctx, `{q:__type(name:"Query"){fields{name}} m:__type(name:"Mutation"){fields{name}}}`, nil)
	if len(res.Errors) != 0 {
		t.Fatal(res.Errors)
	}
	for root, want := range map[string]bool{"q": true, "m": false} {
		raw, _ := json.Marshal(res.Data[root])
		if strings.Contains(string(raw), `"publish"`) != want {
			t.Errorf("%s: publish visibility want %v, got %s", root, want, raw)
		}
	}
	if res := ex.Exec(ctx, `mutation { publish }`, nil); len(res.Errors) == 0 {
		t.Fatal("mutation should be refused at execution")
	}
}

func BenchmarkFilteredIntrospection(b *testing.B) {
	for _, tc := range []struct {
		name   string
		filter bool
	}{{"full", false}, {"filtered", true}} {
		b.Run(tc.name, func(b *testing.B) {
			h := discoveryGateway(b, tc.filter)
			ex, _ := gql.AsExecutor(h)
			ctx := gql.WithAccess(b.Context(), gql.Access{Namespaces: []string{"acme"}})
			vars := map[string]any{"input": "ShipOrderInput"}
			r := ex.Exec(ctx, discover, vars)
			if len(r.Errors) > 0 {
				b.Fatal(r.Errors)
			}
			raw, _ := json.Marshal(r.Data)
			b.ReportAllocs()
			for b.Loop() {
				if r := ex.Exec(ctx, discover, vars); len(r.Errors) > 0 {
					b.Fatal(r.Errors)
				}
			}
			b.ReportMetric(float64(len(raw)), "response-B/op")
		})
	}
}
