package graphql

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
)

type countingReader struct {
	entityCalls   int
	entitiesCalls int
	queryCalls    int
	groupCalls    int
	state         loom.EntityState
	rows          []loom.Row
}

func (c *countingReader) Entity(ctx context.Context, entity, ns string, id uuid.UUID) (loom.EntityState, error) {
	c.entityCalls++
	return c.state, nil
}

func (c *countingReader) Entities(ctx context.Context, entity, ns string, ids []uuid.UUID) (map[uuid.UUID]loom.EntityState, error) {
	c.entitiesCalls++
	out := make(map[uuid.UUID]loom.EntityState, len(ids))
	for _, id := range ids {
		out[id] = c.state
	}
	return out, nil
}

func (c *countingReader) QueryEntities(ctx context.Context, entity string, q loom.Query) ([]loom.Row, error) {
	c.queryCalls++
	return c.rows, nil
}

func (c *countingReader) QueryEntityGroups(ctx context.Context, entity, via string, values []string, q loom.Query) (map[string][]loom.Row, error) {
	c.groupCalls++
	out := make(map[string][]loom.Row, len(values))
	for _, v := range values {
		out[v] = c.rows
	}
	return out, nil
}

type fakeState struct{ Name string }

func (f *fakeState) Fold(string, any) error { return nil }

func TestLoaderMemoizes(t *testing.T) {
	ctx := withLoader(context.Background())
	l := loaderFrom(ctx)
	if l == nil {
		t.Fatal("no loader in context")
	}
	r := &countingReader{state: &fakeState{Name: "x"}, rows: []loom.Row{{ID: "1"}}}
	id, other := uuid.New(), uuid.New()

	for i := 0; i < 3; i++ {
		if _, err := l.entity(ctx, r, "E", "ns", id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.entity(ctx, r, "E", "ns", other); err != nil {
		t.Fatal(err)
	}
	if r.entitiesCalls != 2 || r.entityCalls != 0 {
		t.Fatalf("entity reads: %d batched, %d single; want 2 and 0 (memoized per id)", r.entitiesCalls, r.entityCalls)
	}

	for i := 0; i < 3; i++ {
		if _, err := l.list(ctx, r, "E", "ns", "fk", "v"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.list(ctx, r, "E", "ns", "fk", "other"); err != nil {
		t.Fatal(err)
	}
	if r.groupCalls != 2 || r.queryCalls != 0 {
		t.Fatalf("list reads: %d grouped, %d single; want 2 and 0 (memoized per key)", r.groupCalls, r.queryCalls)
	}

	// a fresh execution context gets a fresh memo
	if l2 := loaderFrom(withLoader(context.Background())); l2 == l {
		t.Fatal("loader leaked across contexts")
	}
	// no loader in a bare context — resolvers fall back to direct reads
	if loaderFrom(context.Background()) != nil {
		t.Fatal("expected nil loader from bare context")
	}
}
