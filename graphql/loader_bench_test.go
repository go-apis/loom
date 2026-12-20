package graphql

import (
	"fmt"
	"testing"

	"github.com/go-apis/loom"
	"github.com/google/uuid"
	gql "github.com/graphql-go/graphql"
)

// A page of 100 parents with varying foreign key reuse. Every parent
// enqueues its key before any is forced, as graphql-go does for sibling
// fields, so the page costs one batched read however many keys are
// distinct. The counting reader isolates loader overhead from the
// database and reports the actual reads per execution.
func BenchmarkJoinLoader(b *testing.B) {
	for _, distinct := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("distinct=%d", distinct), func(b *testing.B) {
			var ids [100]uuid.UUID
			for i := range ids {
				ids[i][15] = byte(i%distinct + 1)
			}
			r := &countingReader{state: &fakeState{Name: "example"}}
			b.ReportAllocs()
			var thunks [100]func() (loom.EntityState, error)
			for b.Loop() {
				ctx := withLoader(b.Context())
				loader := loaderFrom(ctx)
				for i, id := range ids {
					thunks[i] = loader.enqueue(ctx, r, "Customer", "orders", id)
				}
				for _, load := range thunks {
					if state, err := load(); err != nil || state == nil {
						b.Fatalf("read: %v, %v", state, err)
					}
				}
			}
			if r.entitiesCalls != b.N || r.entityCalls != 0 {
				b.Fatalf("got %d batched and %d single reads, want %d and 0", r.entitiesCalls, r.entityCalls, b.N)
			}
			b.ReportMetric(float64(r.entitiesCalls+r.entityCalls)/float64(b.N), "reads/op")
		})
	}
}

// Exercise graphql-go's own scheduling, not just the enqueue/flush API.
// Keep the number of parents fixed while varying foreign key reuse.
func BenchmarkListJoinPage(b *testing.B) {
	for _, distinct := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("distinct=%d", distinct), func(b *testing.B) {
			children := make(map[string][]string)
			parents := make([]map[string]any, 100)
			for i := range parents {
				key := fmt.Sprintf("parent-%d", i%distinct)
				parents[i] = map[string]any{"id": key, "namespace": "demo"}
				children[key] = []string{"child"}
			}
			r := &listReader{children: map[string]map[string][]string{"demo": children}}
			schema := listJoinSchema(b, r, parents)
			b.ReportAllocs()
			for b.Loop() {
				r.groups = nil
				res := gql.Do(gql.Params{Schema: schema, RequestString: `{ orders { id items { id Name } } }`, Context: withLoader(b.Context())})
				if len(res.Errors) > 0 {
					b.Fatal(res.Errors)
				}
				if len(res.Data.(map[string]any)["orders"].([]any)) != 100 || len(r.groups) != 1 || len(r.groups[0]) != distinct || r.queryCalls != 0 {
					b.Fatal("list join did not batch the entire page")
				}
			}
			b.ReportMetric(float64(r.groupCalls)/float64(b.N), "reads/op")
		})
	}
}
