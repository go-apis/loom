package graphql

import (
	"context"
	"fmt"
	"testing"

	"github.com/go-apis/loom"
	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"
	"github.com/graphql-go/graphql/language/ast"
)

// Count real resolver reads, including HTTP and in-process execution. A caller
// changing its selection set still needs the field policy checked each time.
func TestRootAliases(t *testing.T) {
	type state struct {
		Value string `json:"value"`
	}
	obj := gql.NewObject(gql.ObjectConfig{Name: "Product", Fields: gql.Fields{"value": &gql.Field{Type: gql.String}}})
	reads := 0
	field := docGet(obj, gate{}, true, func(ctx context.Context, ns string, id uuid.UUID) (any, error) {
		reads++
		return &state{fmt.Sprintf("%s-%d", ns, reads)}, nil
	})
	schema, err := gql.NewSchema(gql.SchemaConfig{Query: gql.NewObject(gql.ObjectConfig{Name: "Query", Fields: gql.Fields{"product": field}})})
	if err != nil {
		t.Fatal(err)
	}
	h := &handler{schema: schema, maxDepth: DefaultMaxDepth}
	id := uuid.NewString()
	query := fmt.Sprintf(`{ a:product(namespace:"a",id:"%[1]s"){value} b:product(namespace:"a",id:"%[1]s"){value} c:product(namespace:"b",id:"%[1]s"){value} }`, id)
	for i := 1; i <= 2; i++ {
		res := h.Exec(context.Background(), query, nil)
		if len(res.Errors) != 0 || reads != i*2 {
			t.Fatalf("%d reads for %d execution(s): %+v", reads, i, res)
		}
		doc := res.Data
		if fmt.Sprint(doc["a"]) != fmt.Sprint(doc["b"]) || fmt.Sprint(doc["a"]) == fmt.Sprint(doc["c"]) {
			t.Fatal(doc)
		}
	}
	w := post(h, map[string]any{"query": query})
	if reads != 6 || w.Code != 200 {
		t.Fatalf("reads=%d HTTP %s", reads, w.Body.String())
	}
}

func TestRootMemoBypass(t *testing.T) {
	ctx := withLoader(context.Background())
	id := uuid.New()
	obj := gql.NewObject(gql.ObjectConfig{Name: "Product", Fields: gql.Fields{"value": &gql.Field{Type: gql.String}}})
	reads := 0
	load := func(context.Context, string, uuid.UUID) (any, error) {
		reads++
		return &struct{ Value int }{reads}, nil
	}
	args := map[string]any{"namespace": "tenant", "id": id.String()}
	for _, tc := range []struct {
		label string
		plain bool
		op    string
		gate  gate
		want  int
	}{{"protected", false, "query", gate{}, 2}, {"mutation", true, "mutation", gate{}, 2}, {"subscription", true, "subscription", gate{}, 2}, {"field rules", true, "query", gate{fields: map[string][]loom.Rule{"value": nil}}, 2}, {"plain", true, "query", gate{}, 1}} {
		t.Run(tc.label, func(t *testing.T) {
			reads = 0
			f := docGet(obj, tc.gate, tc.plain, load)
			for range 2 {
				v, e := f.Resolve(gql.ResolveParams{Context: ctx, Args: args, Info: gql.ResolveInfo{Operation: &ast.OperationDefinition{Operation: tc.op}}})
				if e != nil || v == nil {
					t.Fatal(v, e)
				}
			}
			if reads != tc.want {
				t.Fatal(reads)
			}
		})
	}
}
func TestRootMemoErrors(t *testing.T) {
	ctx := withLoader(context.Background())
	l := loaderFrom(ctx)
	id := uuid.New()
	k := rootKey{&gql.Field{}, "a", id}
	calls := 0
	fn := func(context.Context, string, uuid.UUID) (any, error) {
		calls++
		if calls == 1 {
			return nil, fmt.Errorf("temporary")
		}
		return calls, nil
	}
	if _, err := l.readRoot(ctx, k, fn); err == nil {
		t.Fatal("lost read error")
	}
	if v, e := l.readRoot(ctx, k, fn); v != 2 || e != nil {
		t.Fatal(v, e)
	}
	if v, e := l.readRoot(ctx, rootKey{&gql.Field{}, "a", id}, fn); v != 3 || e != nil {
		t.Fatal(v, e)
	}
}
