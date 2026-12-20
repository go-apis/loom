package graphql

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
)

// listReader serves list joins from an in-memory child table: ns →
// parent id → child names. Failing parents make any read naming them fail.
type listReader struct {
	mu         sync.Mutex
	children   map[string]map[string][]string
	fail       map[string]bool
	groupCalls int
	queryCalls int
	groups     [][]string
}

func (r *listReader) rowsFor(ns, parent string) []loom.Row {
	var out []loom.Row
	for i, name := range r.children[ns][parent] {
		data, _ := json.Marshal(map[string]any{"Name": name, "orderId": parent})
		out = append(out, loom.Row{ID: fmt.Sprintf("%s-%d", parent, i), Namespace: ns, Data: data})
	}
	return out
}

func (r *listReader) Entity(context.Context, string, string, uuid.UUID) (loom.EntityState, error) {
	return nil, nil
}

func (r *listReader) Entities(context.Context, string, string, []uuid.UUID) (map[uuid.UUID]loom.EntityState, error) {
	return map[uuid.UUID]loom.EntityState{}, nil
}

func (r *listReader) QueryEntities(ctx context.Context, entity string, q loom.Query) ([]loom.Row, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.queryCalls++
	v := q.Filters[0].Value
	if r.fail[v] {
		return nil, fmt.Errorf("boom %s", v)
	}
	return r.rowsFor(q.Namespace, v), nil
}

func (r *listReader) QueryEntityGroups(ctx context.Context, entity, via string, values []string, q loom.Query) (map[string][]loom.Row, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.groupCalls++
	r.groups = append(r.groups, append([]string(nil), values...))
	out := map[string][]loom.Row{}
	for _, v := range values {
		if r.fail[v] {
			return nil, fmt.Errorf("boom %s", v)
		}
		out[v] = r.rowsFor(q.Namespace, v)
	}
	return out, nil
}

// listJoinSchema builds Query.orders: [Order] where Order.items is the
// declared list join resolved through r.
func listJoinSchema(t testing.TB, r entityReader, parents []map[string]any) gql.Schema {
	t.Helper()
	item := gql.NewObject(gql.ObjectConfig{Name: "Item", Fields: gql.Fields{
		"id":   &gql.Field{Type: gql.String},
		"Name": &gql.Field{Type: gql.String},
	}})
	j := declaredJoin(&loom.JoinDef{OnEntity: "Order", Field: "items", Entity: "Item", Via: "orderId", List: true}, r)
	order := gql.NewObject(gql.ObjectConfig{Name: "Order", Fields: gql.Fields{
		"id": &gql.Field{Type: gql.String},
		"items": &gql.Field{Type: gql.NewList(item), Resolve: func(p gql.ResolveParams) (any, error) {
			return j.Resolve(p.Context, p.Source.(map[string]any))
		}},
	}})
	s, err := gql.NewSchema(gql.SchemaConfig{Query: gql.NewObject(gql.ObjectConfig{Name: "Query", Fields: gql.Fields{
		"orders": &gql.Field{Type: gql.NewList(order), Resolve: func(gql.ResolveParams) (any, error) { return parents, nil }},
	}})})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func itemNames(o any) []string {
	var out []string
	for _, it := range o.(map[string]any)["items"].([]any) {
		out = append(out, it.(map[string]any)["Name"].(string))
	}
	return out
}

func TestListJoinBatchesPerGroup(t *testing.T) {
	r := &listReader{children: map[string]map[string][]string{
		"ns1": {"a": {"a1", "a2"}, "b": {"b1"}},
		"ns2": {"a": {"x1"}},
	}}
	parents := []map[string]any{
		{"id": "a", "namespace": "ns1"},
		{"id": "b", "namespace": "ns1"},
		{"id": "a", "namespace": "ns1"}, // repeated parent
		{"id": "c", "namespace": "ns1"}, // no children
		{"id": "a", "namespace": "ns2"}, // same id, other namespace
	}
	s := listJoinSchema(t, r, parents)
	res := gql.Do(gql.Params{Schema: s, RequestString: `{ orders { id items { id Name } } }`, Context: withLoader(context.Background())})
	if len(res.Errors) > 0 {
		t.Fatal(res.Errors)
	}
	if r.groupCalls != 2 || r.queryCalls != 0 {
		t.Fatalf("reads: grouped=%d single=%d, want 2 and 0 (one per namespace)", r.groupCalls, r.queryCalls)
	}
	for _, g := range r.groups {
		seen := map[string]bool{}
		for _, v := range g {
			if seen[v] {
				t.Fatalf("duplicate value in group %v", g)
			}
			seen[v] = true
		}
	}
	want := [][]string{{"a1", "a2"}, {"b1"}, {"a1", "a2"}, nil, {"x1"}}
	for i, o := range res.Data.(map[string]any)["orders"].([]any) {
		if got := itemNames(o); fmt.Sprint(got) != fmt.Sprint(want[i]) {
			t.Fatalf("order %d: items %v, want %v", i, got, want[i])
		}
	}
}

// A failing grouped read falls back to one read per parent, so only the
// failing parent's field errors; errors are not memoized.
func TestListJoinPerFieldErrors(t *testing.T) {
	r := &listReader{children: map[string]map[string][]string{"ns": {"a": {"a1"}, "bad": {"x"}}}, fail: map[string]bool{"bad": true}}
	s := listJoinSchema(t, r, []map[string]any{{"id": "a", "namespace": "ns"}, {"id": "bad", "namespace": "ns"}})
	ctx := withLoader(context.Background())
	res := gql.Do(gql.Params{Schema: s, RequestString: `{ orders { items { Name } } }`, Context: ctx})
	if len(res.Errors) != 1 {
		t.Fatalf("errors: %v, want 1", res.Errors)
	}
	if p := res.Errors[0].Path; len(p) != 3 || p[1] != 1 {
		t.Fatalf("error on wrong path: %v", p)
	}
	if got := itemNames(res.Data.(map[string]any)["orders"].([]any)[0]); fmt.Sprint(got) != "[a1]" {
		t.Fatalf("good parent: %v", got)
	}
	delete(r.fail, "bad")
	if res := gql.Do(gql.Params{Schema: s, RequestString: `{ orders { items { Name } } }`, Context: ctx}); len(res.Errors) > 0 {
		t.Fatalf("failed value was memoized: %v", res.Errors)
	}
}

// Without a loader (subscription ticks) list joins read fresh each time.
func TestListJoinWithoutLoaderReadsFresh(t *testing.T) {
	r := &listReader{children: map[string]map[string][]string{"ns": {"a": {"old"}}}}
	s := listJoinSchema(t, r, []map[string]any{{"id": "a", "namespace": "ns"}})
	for _, want := range []string{"old", "new"} {
		r.children["ns"]["a"] = []string{want}
		res := gql.Do(gql.Params{Schema: s, RequestString: `{ orders { items { Name } } }`, Context: context.Background()})
		if len(res.Errors) > 0 {
			t.Fatal(res.Errors)
		}
		if got := itemNames(res.Data.(map[string]any)["orders"].([]any)[0]); fmt.Sprint(got) != "["+want+"]" {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	if r.groupCalls != 0 || r.queryCalls != 2 {
		t.Fatalf("reads: grouped=%d single=%d, want 0 and 2", r.groupCalls, r.queryCalls)
	}
}
