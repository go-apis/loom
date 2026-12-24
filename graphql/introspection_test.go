package graphql

import (
	"context"
	"errors"
	"testing"
)

func TestIntrospectionUsesPolicy(t *testing.T) {
	h, calls := budgetHandler(t, Limits{})
	h.filterIntrospection = true
	h.gates = map[string]rootGate{
		"query:one":            {kind: "query", namespaced: true},
		"query:items":          {kind: "query", namespaced: true, list: true},
		"subscription:changed": {kind: "subscription", namespaced: true},
	}
	h.policy = func(_ context.Context, d Decision) error {
		if d.Kind == "query" && d.Field == "one" && d.Namespace == "north" {
			return nil
		}
		return errors.New("not available")
	}
	ctx := WithAccess(t.Context(), Access{Namespaces: []string{"south", "north"}})
	// The result includes a recursive object and aliases. Introspection must
	// not run the resolver, and must not expose a policy-denied root.
	res := h.Exec(ctx, `{ ...view } fragment view on Query { s:__schema {subscriptionType{name} queryType{fields{name}}} }`, nil)
	if len(res.Errors) > 0 {
		t.Fatal(res.Errors)
	}
	schema := res.Data["s"].(map[string]any)
	fields := schema["queryType"].(map[string]any)["fields"].([]any)
	if schema["subscriptionType"] != nil || len(fields) != 1 || fields[0].(map[string]any)["name"] != "one" || calls.Load() != 0 {
		t.Fatalf("unexpected schema or execution: %+v, calls %d", schema, calls.Load())
	}
	// A mixed document keeps the original resolvers. __type is a lookup
	// into the same schema, not the gateway's internal unfiltered catalogue.
	res = h.Exec(ctx, `{ one { id } t:__type(name:"Item"){fields{name}} }`, nil)
	if len(res.Errors) > 0 || res.Data["t"] == nil || calls.Load() != 1 {
		t.Fatalf("mixed document: %+v, calls %d", res, calls.Load())
	}
}

func TestIntrospectionNormalPath(t *testing.T) {
	h, _ := budgetHandler(t, Limits{})
	h.filterIntrospection = true
	for _, q := range []string{`{ __typename }`, `# __schema
 { one {id} }`, `{ one(label:"__type"){id} }`} {
		schema, err := h.requestSchema(t.Context(), q)
		if err != nil || schema.QueryType() != h.schema.QueryType() {
			t.Errorf("ordinary document unexpectedly projected: %s", q)
		}
	}
}
