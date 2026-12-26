package graphql

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/go-apis/loom/opprofile"
)

func TestOperationProfileAdmission(t *testing.T) {
	profiles, err := opprofile.New(opprofile.Config{Bindings: []opprofile.Binding{{Product: "runsheet", Kind: "reader", Operations: []string{"query:one"}}}, LeaseActive: func(context.Context, opprofile.Job) bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	bound, err := profiles.Bind(t.Context(), opprofile.Job{Product: "runsheet", Kind: "reader", Tenant: "acme", ID: "j1", LeaseID: "l1", ExpiresAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithAccess(bound, Access{Namespaces: []string{"acme"}})
	h, calls := budgetHandler(t, Limits{})
	h.maxDepth = 0
	for _, q := range []string{`{ one {id} ...on Query {x:items{id}} }`, `{ ...F } fragment F on Query {items{id}}`, `{__schema {queryType{name}}}`, `{ __type(name:"Mutation"){name}}`, `subscription {changed}`, `{ items @skip(if:true){id} }`} {
		if err := h.admit(ctx, q, nil, ""); err == nil || err.status != http.StatusForbidden {
			t.Errorf("admitted %s: %v", q, err)
		}
	}
	if res := h.Exec(ctx, `{one{id} items{id}}`, nil); len(res.Errors) == 0 || calls.Load() != 0 {
		t.Fatalf("partial execution: %+v", res)
	}
	if res := h.Exec(bound, `{one{id}}`, nil); len(res.Errors) == 0 || calls.Load() != 0 {
		t.Fatal("binding alone grants access on open mount")
	}
	q := `query A {...F ...F} query B {items{id}} fragment F on Query { ok:one{id} }`
	if err := h.admit(ctx, q, nil, "A"); err != nil {
		t.Fatal(err)
	}
	if err := h.admit(ctx, q, nil, "B"); err == nil {
		t.Fatal("wrong selected operation")
	}
	if res := h.Exec(ctx, `{ok:one{id}}`, nil); len(res.Errors) > 0 || calls.Load() != 1 {
		t.Fatalf("allowed alias: %+v", res)
	}
	if decide(ctx, Decision{Kind: "query", Field: "one", Namespace: "other"}) == nil {
		t.Fatal("profile expanded namespace access")
	}
	if decide(ctx, Decision{Kind: "query", Field: "one", Namespace: "acme"}) != nil {
		t.Fatal("permitted read rejected")
	}
	if decide(withPolicy(ctx, func(context.Context, Decision) error { return nil }), Decision{Kind: "mutation", Field: "one", Stage: StageRun}) == nil {
		t.Fatal("policy expanded profile for held command")
	}
}
