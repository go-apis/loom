package loom

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

// BenchmarkWorkflowVersionUndeclared is the work of a service that declares no
// version (ADR 0022): what each step that ADR changed costs it. The file
// uses only what v0.223.0 has, so that a copy of it runs there as well
// (docs/measurements/workflow-versions). Run it with a fixed -benchtime=Nx:
// every iteration leaves rows behind. Not reaching PostgreSQL fails it.
func BenchmarkWorkflowVersionUndeclared(b *testing.B) {
	for _, store := range w07Stores(b) {
		b.Run(store, func(b *testing.B) {
			open := func(b *testing.B) *Client {
				b.Helper()
				b.Cleanup(func() {
					if b.Skipped() {
						b.Error("the store could not be reached")
					}
				})
				return g02Client(b, store)
			}
			record := func(b *testing.B, c *Client, id uuid.UUID) {
				b.Helper()
				if err := c.Dispatch(b.Context(), &g02JoinedCommand{CommandBase{Namespace: "ns", AggregateID: id}}); err != nil {
					b.Fatal(err)
				}
			}

			// The first dispatch to an instance writes its loop's row, and the next wakes it.
			b.Run("dispatch-twice", func(b *testing.B) {
				c := open(b)
				record(b, c, uuid.New())
				b.ReportAllocs()
				for b.Loop() {
					id := uuid.New()
					record(b, c, id)
					record(b, c, id)
				}
			})

			b.Run("look", func(b *testing.B) {
				c := open(b)
				ref := ChildRef{"Item", "ns", seedWorkflow(b, c, time.Now())}
				looks := 0
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
					looks++
					return nil, WaitFor(ctx, Wait{Name: "answer", Owner: "operators", Deadline: time.Now().Add(time.Hour)})
				}
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					g01Due(b, c, ref)
					b.StartTimer()
					pollWorkflow(b, c, 1, 1)
				}
				if looks != b.N {
					b.Fatalf("%d looks in %d iterations", looks, b.N)
				}
			})

			// A plan of two children is frozen and started, both finish, and it joins.
			b.Run("operation", func(b *testing.B) {
				c := open(b)
				plan := g02Plan(2, time.Now().Add(24*time.Hour))
				opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 1, Owner: "operations"}}
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					ref := g02Seed(b, c)
					b.StartTimer()
					pollWorkflow(b, c, 1, 1)
					g02Report(b, c, ref, "check-000", 1, g02Result, true, nil)
					g02Report(b, c, ref, "check-001", 1, g02Result, true, nil)
					b.StopTimer()
					g01Due(b, c, ref)
					b.StartTimer()
					pollWorkflow(b, c, 1, 1)
					b.StopTimer()
					if run := g02Read(b, c, ref); !run.Joined {
						b.Fatalf("the operation did not join: %+v", run)
					}
					// the join's own event left another look
					g01Due(b, c, ref)
					pollWorkflow(b, c, 1, 1)
					b.StartTimer()
				}
			})

			b.Run("reaction-with-an-effect", func(b *testing.B) {
				c := open(b)
				reactions := 0
				p := w05Reaction(c, func(ctx context.Context, _ *Event) ([]Command, error) {
					reactions++
					_, err := Once(ctx, "submit", func(context.Context) (string, error) { return "done", nil })
					return nil, err
				})
				p.Events = []string{"OperationJoined"}
				step := w05Step(c, p)
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					record(b, c, uuid.New())
					b.StartTimer()
					if _, err := step(b.Context()); err != nil {
						b.Fatal(err)
					}
				}
				if reactions != b.N {
					b.Fatalf("%d reactions in %d iterations", reactions, b.N)
				}
			})
		})
	}
}
