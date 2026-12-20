package graphql

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"

	"github.com/go-apis/loom"
)

// batchReader serves Entity/Entities from an in-memory table and counts
// calls; failing ids make both reads fail.
type batchReader struct {
	mu            sync.Mutex
	rows          map[string]map[uuid.UUID]string // ns → id → name
	fail          map[uuid.UUID]bool
	entityCalls   int
	entitiesCalls int
	batches       [][]uuid.UUID
}

func (r *batchReader) Entity(ctx context.Context, entity, ns string, id uuid.UUID) (loom.EntityState, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entityCalls++
	if r.fail[id] {
		return nil, fmt.Errorf("boom %s", id)
	}
	if name, ok := r.rows[ns][id]; ok {
		return &fakeState{Name: name}, nil
	}
	return nil, nil
}

func (r *batchReader) Entities(ctx context.Context, entity, ns string, ids []uuid.UUID) (map[uuid.UUID]loom.EntityState, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entitiesCalls++
	r.batches = append(r.batches, append([]uuid.UUID(nil), ids...))
	out := map[uuid.UUID]loom.EntityState{}
	for _, id := range ids {
		if r.fail[id] {
			return nil, fmt.Errorf("boom %s", id)
		}
		if name, ok := r.rows[ns][id]; ok {
			out[id] = &fakeState{Name: name}
		}
	}
	return out, nil
}

func (r *batchReader) QueryEntities(ctx context.Context, entity string, q loom.Query) ([]loom.Row, error) {
	return nil, nil
}

func (r *batchReader) QueryEntityGroups(ctx context.Context, entity, via string, values []string, q loom.Query) (map[string][]loom.Row, error) {
	return map[string][]loom.Row{}, nil
}

// joinSchema builds Query.orders: [Order] where Order.customer is the
// declared single join resolved through r.
func joinSchema(t testing.TB, r entityReader, parents []map[string]any) gql.Schema {
	t.Helper()
	customer := gql.NewObject(gql.ObjectConfig{Name: "Customer", Fields: gql.Fields{
		"id":   &gql.Field{Type: gql.String},
		"Name": &gql.Field{Type: gql.String},
	}})
	j := declaredJoin(&loom.JoinDef{OnEntity: "Order", Field: "customer", Entity: "Customer", Via: "customerId"}, r)
	order := gql.NewObject(gql.ObjectConfig{Name: "Order", Fields: gql.Fields{
		"id": &gql.Field{Type: gql.String},
		"customer": &gql.Field{Type: customer, Resolve: func(p gql.ResolveParams) (any, error) {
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

func TestJoinBatchesDistinctKeys(t *testing.T) {
	a, b, c, missing := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	r := &batchReader{rows: map[string]map[uuid.UUID]string{
		"ns1": {a: "A", b: "B", c: "C"},
		"ns2": {a: "A2"},
	}}
	parents := []map[string]any{
		{"id": "1", "namespace": "ns1", "customerId": a.String()},
		{"id": "2", "namespace": "ns1", "customerId": b.String()},
		{"id": "3", "namespace": "ns1", "customerId": a.String()},
		{"id": "4", "namespace": "ns1", "customerId": c.String()},
		{"id": "5", "namespace": "ns1", "customerId": missing.String()},
		{"id": "6", "namespace": "ns1", "customerId": nil},
		{"id": "7", "namespace": "ns2", "customerId": a.String()},
		{"id": "8", "namespace": "ns2", "customerId": b.String()}, // b only in ns1
	}
	s := joinSchema(t, r, parents)
	res := gql.Do(gql.Params{Schema: s, RequestString: `{ orders { id customer { id Name } } }`, Context: withLoader(context.Background())})
	if len(res.Errors) > 0 {
		t.Fatal(res.Errors)
	}
	if r.entityCalls != 0 || r.entitiesCalls != 2 {
		t.Fatalf("reads: Entity=%d Entities=%d, want 0 and 2 (one per namespace)", r.entityCalls, r.entitiesCalls)
	}
	for _, ids := range r.batches {
		seen := map[uuid.UUID]bool{}
		for _, id := range ids {
			if seen[id] {
				t.Fatalf("duplicate key in batch %v", ids)
			}
			seen[id] = true
		}
	}
	orders := res.Data.(map[string]any)["orders"].([]any)
	want := []any{"A", "B", "A", "C", nil, nil, "A2", nil}
	for i, o := range orders {
		cust := o.(map[string]any)["customer"]
		var got any
		if cust != nil {
			got = cust.(map[string]any)["Name"]
		}
		if got != want[i] {
			t.Fatalf("order %d: customer %v, want %v", i+1, got, want[i])
		}
	}
}

// One failing key errors only its own fields; the rest of the batch
// still resolves, and the error is not memoized.
func TestJoinBatchPerFieldErrors(t *testing.T) {
	a, bad := uuid.New(), uuid.New()
	r := &batchReader{rows: map[string]map[uuid.UUID]string{"ns": {a: "A", bad: "X"}}, fail: map[uuid.UUID]bool{bad: true}}
	parents := []map[string]any{
		{"id": "1", "namespace": "ns", "customerId": a.String()},
		{"id": "2", "namespace": "ns", "customerId": bad.String()},
		{"id": "3", "namespace": "ns", "customerId": bad.String()},
	}
	s := joinSchema(t, r, parents)
	ctx := withLoader(context.Background())
	res := gql.Do(gql.Params{Schema: s, RequestString: `{ orders { customer { Name } } }`, Context: ctx})
	if len(res.Errors) != 2 {
		t.Fatalf("errors: %v, want 2 (one per failing field)", res.Errors)
	}
	for _, e := range res.Errors {
		if len(e.Path) != 3 || e.Path[1] == 0 {
			t.Fatalf("error on wrong path: %v", e.Path)
		}
	}
	orders := res.Data.(map[string]any)["orders"].([]any)
	if got := orders[0].(map[string]any)["customer"].(map[string]any)["Name"]; got != "A" {
		t.Fatalf("good key: %v", got)
	}
	// errors are not memoized: the key is read again once it recovers
	delete(r.fail, bad)
	before := r.entitiesCalls + r.entityCalls
	if res := gql.Do(gql.Params{Schema: s, RequestString: `{ orders { customer { Name } } }`, Context: ctx}); len(res.Errors) > 0 {
		t.Fatal(res.Errors)
	}
	if r.entitiesCalls+r.entityCalls == before {
		t.Fatal("failed key was memoized")
	}
}

// Without a loader (subscription ticks) every resolution reads fresh.
func TestJoinWithoutLoaderReadsFresh(t *testing.T) {
	a := uuid.New()
	r := &batchReader{rows: map[string]map[uuid.UUID]string{"ns": {a: "old"}}}
	s := joinSchema(t, r, []map[string]any{{"id": "1", "namespace": "ns", "customerId": a.String()}})
	for _, want := range []string{"old", "new"} {
		r.rows["ns"][a] = want
		res := gql.Do(gql.Params{Schema: s, RequestString: `{ orders { customer { Name } } }`, Context: context.Background()})
		if len(res.Errors) > 0 {
			t.Fatal(res.Errors)
		}
		got := res.Data.(map[string]any)["orders"].([]any)[0].(map[string]any)["customer"].(map[string]any)["Name"]
		if got != want {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}
