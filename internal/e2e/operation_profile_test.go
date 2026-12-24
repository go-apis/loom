package e2e_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom"
	gql "github.com/go-apis/loom/graphql"
	"github.com/go-apis/loom/internal/e2e/orders"
	"github.com/go-apis/loom/loomtest"
	"github.com/go-apis/loom/opprofile"
)

// The same authenticated principal reaches four mounts. The product would
// otherwise let it do everything. A denied batch must not write a prefix.
func TestJobOperationProfile(t *testing.T) {
	cli, err := loom.New(loom.Config{SQLitePath: loomtest.SQLitePath(t), Registry: orders.NewRegistry(), Bus: loom.NewMemoryBus(), Blobs: loom.NewDirBlobStore(t.TempDir(), "http://blobs.local")})
	if err != nil {
		t.Fatal(err)
	}
	var writes atomic.Int32
	write := func(context.Context, map[string]any) (any, error) { writes.Add(1); return "written", nil }
	h, err := gql.New(gql.Config{Services: []*loom.Client{cli}, Fields: []gql.Field{
		{On: "Mutation", Name: "recordProgress", Returns: "String", Resolve: write},
		{On: "Mutation", Name: "approveDeploy", Returns: "String", Resolve: write},
		{On: "Query", Name: "myTask", Returns: "String", Resolve: func(context.Context, map[string]any) (any, error) { return "build", nil }},
	}, Policy: func(context.Context, gql.Decision) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	denials := make(chan opprofile.Denial, 32)
	var revoked atomic.Bool
	profiles, err := opprofile.New(opprofile.Config{
		Bindings:    []opprofile.Binding{{Product: "runsheet", Kind: "build", Operations: []string{"query:myTask", "mutation:recordProgress"}}},
		LeaseActive: func(context.Context, opprofile.Job) bool { return !revoked.Load() },
		OnDeny: func(_ context.Context, d opprofile.Denial) {
			select {
			case denials <- d:
			default:
				t.Error("unexpected denial volume")
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	job := opprofile.Job{Product: "runsheet", Kind: "build", ID: "job1", LeaseID: "lease1", Tenant: "acme", ExpiresAt: time.Now().Add(time.Hour)}
	bound, err := profiles.Bind(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	access := gql.Access{All: true, Mutate: true}
	mux := http.NewServeMux()
	mux.Handle("/", h)
	mux.Handle("/rest/", http.StripPrefix("/rest", cli.HTTPHandler()))
	mux.Handle("/files", gql.Files(cli))
	mux.Handle("/streams/", http.StripPrefix("/streams", gql.Streams(cli)))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer job" {
			ctx, err := profiles.Bind(r.Context(), job)
			if err != nil {
				http.Error(w, "denied", 403)
				return
			}
			r = r.WithContext(ctx)
		}
		mux.ServeHTTP(w, r.WithContext(gql.WithAccess(r.Context(), access)))
	}))
	defer srv.Close()
	wantAudit := func(transport, operation string) {
		t.Helper()
		select {
		case d := <-denials:
			if d.Transport != transport || d.Operation != operation || d.JobID != "job1" || d.Reason == "" {
				t.Fatalf("denial %+v, want %s %s", d, transport, operation)
			}
			t.Logf("denied %s %s: %s", transport, operation, d.Reason)
		default:
			t.Fatalf("missing %s denial for %s", transport, operation)
		}
	}
	call := func(tool string, args map[string]any, wantError bool) string {
		t.Helper()
		c := rpc{t: t, url: srv.URL + "/mcp", token: "job"}
		_, msg := c.modern("tools/call", tool, map[string]any{"name": tool, "arguments": args})
		res := resultOf(t, "tools/call", msg)
		if (res["isError"] == true) != wantError {
			t.Fatalf("%s: %v", tool, res)
		}
		b, _ := json.Marshal(res)
		return string(b)
	}
	found := call("search", map[string]any{"query": ""}, false)
	if !strings.Contains(found, "recordProgress") || strings.Contains(found, "approveDeploy") || strings.Contains(found, "placeOrder") {
		t.Fatalf("discover: %s", found)
	}
	call("describe", map[string]any{"name": "approveDeploy"}, true)
	call("describe", map[string]any{"name": "Mutation"}, true)
	if len(denials) != 0 {
		t.Fatal("discovery generated audit noise")
	}
	call("dispatch", map[string]any{"name": "approveDeploy"}, true)
	wantAudit("mcp", "mutation:approveDeploy")
	if got := call("get", map[string]any{"name": "myTask"}, false); !strings.Contains(got, "build") {
		t.Fatal(got)
	}
	resp, body := post(t, srv.URL+"/graphql", "job", `{"query":"mutation {recordProgress ...F} fragment F on Mutation { alias:approveDeploy }"}`)
	if resp.StatusCode != 403 || writes.Load() != 0 {
		t.Fatalf("mixed mutation: %s (%d writes)", body, writes.Load())
	}
	wantAudit("graphql", "mutation:approveDeploy")
	resp, _ = post(t, srv.URL+"/graphql", "job", `{"query":"{notASchemaField}"}`)
	if resp.StatusCode != 403 {
		t.Fatal(resp.StatusCode)
	}
	wantAudit("graphql", "")
	resp, body = post(t, srv.URL+"/graphql", "job", `{"query":"mutation {recordProgress}"}`)
	if !strings.Contains(body, "written") || writes.Load() != 1 {
		t.Fatal(resp.StatusCode, body)
	}
	resp, body = post(t, srv.URL+"/graphql", "human", `{"query":"mutation {approveDeploy}"}`)
	if !strings.Contains(body, "written") || writes.Load() != 2 {
		t.Fatal(resp.StatusCode, body)
	}
	for _, tc := range []struct{ path, transport string }{{"/rest/registry", "rest"}, {"/files?key=" + cli.Registry().Service + "/acme/key", "file"}, {"/streams/" + cli.Registry().Service + "/entities/Order/id/stream?namespace=acme", "stream"}} {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+tc.path, nil)
		req.Header.Set("Authorization", "Bearer job")
		r, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		r.Body.Close()
		if r.StatusCode != 403 {
			t.Fatalf("%s: %s", tc.path, r.Status)
		}
		wantAudit(tc.transport, "")
	}
	ex, _ := gql.AsExecutor(h)
	ctx := gql.WithAccess(bound, access)
	if !ex.Allowed(ctx, "recordProgress") || ex.Allowed(ctx, "approveDeploy") {
		t.Fatal("executor ignored profile")
	}
	revoked.Store(true)
	if ex.Allowed(ctx, "recordProgress") || len(ex.Exec(ctx, "mutation {recordProgress}", nil).Errors) == 0 || writes.Load() != 2 {
		t.Fatal("revoked lease allowed")
	}
	wantAudit("graphql", "mutation:recordProgress")
}
