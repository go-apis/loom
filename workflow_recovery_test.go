package loom

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
)

// Drive the real claim -> look -> settle path one poll at a time. Put another
// writer exactly inside a look rather than hoping two goroutines overlap.
func workflowClient(t testing.TB, store string) *Client {
	t.Helper()
	item := &AggregateDef{Name: "Item", Look: func(context.Context) ([]Command, error) { return nil, nil }}
	cfg := Config{
		Registry:   &Registry{Service: "workflow", Aggregates: []*AggregateDef{item}},
		Generation: -1, LoopFailureLimit: 2,
	}
	if store == "sqlite" {
		cfg.SQLitePath = filepath.Join(t.TempDir(), "workflow.db")
	} else {
		cfg.DB = checkpointPG(t, nil)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := c.db.(*sqliteStorage); ok {
		t.Cleanup(func() { s.db.Close() })
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func seedWorkflow(t testing.TB, c *Client, at time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	if _, err := c.db.Exec(t.Context(), `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look) VALUES ($1,'Item','ns',$2,$3)`, c.reg.Service, id, at); err != nil {
		t.Fatal(err)
	}
	return id
}

func pollWorkflow(t testing.TB, c *Client, limit, want int) {
	t.Helper()
	ctx := t.Context()
	n, err := c.lookDue(ctx, limit)
	if err == nil && n == 0 && want == 1 {
		// On a VM the wall clock can step backwards between a committed
		// wake and the next poll. Retry only for an already recorded
		// immediate wake whose event is still in the database's future.
		// Never rewrite the deadline or retry missing/ordinary late wakes.
		var future bool
		if err := c.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_loop_due
			WHERE service=$1 AND leased_until IS NULL AND event_at > clock_timestamp()
			AND next_look <= event_at + $2 * interval '1 microsecond')`,
			c.reg.Service, time.Millisecond.Microseconds()).Scan(&future); err != nil {
			t.Fatal(err)
		}
		if future {
			t.Log("wall clock moved behind a recorded wake; polling until it catches up")
			until := time.Now().Add(2 * time.Second)
			for n == 0 && err == nil && time.Now().Before(until) {
				time.Sleep(10 * time.Millisecond)
				n, err = c.lookDue(ctx, limit)
			}
		}
	}
	if err != nil || n != want {
		t.Fatalf("poll: claimed %d, want %d, err=%v", n, want, err)
	}
}

func TestWorkflowRecovery(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			def := c.reg.Aggregates[0]
			ctx := t.Context()
			past := time.Now().UTC().Add(-time.Hour)
			future := past.Add(2 * time.Hour)
			clear := func(t *testing.T) {
				t.Helper()
				if _, err := c.db.Exec(ctx, `DELETE FROM loom_loop_due`); err != nil {
					t.Fatal(err)
				}
			}
			for _, outcome := range []string{"done", "wait", "fail"} {
				t.Run("reclaimed/"+outcome, func(t *testing.T) {
					clear(t)
					id := seedWorkflow(t, c, past)
					// Simulate a pause beyond the lease, followed by another runner
					// claiming the same row and committing a new recovery deadline.
					replacement := Wait{Name: "review", Owner: "new worker", Deadline: future}
					def.Look = func(ctx context.Context) ([]Command, error) {
						if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, past, id); err != nil {
							t.Fatal(err)
						}
						def.Look = func(ctx context.Context) ([]Command, error) { return nil, WaitFor(ctx, replacement) }
						pollWorkflow(t, c, 1, 1)
						switch outcome {
						case "done":
							LookDone(ctx)
						case "wait":
							return nil, WaitFor(ctx, Wait{Name: "review", Owner: "old worker", Deadline: past})
						case "fail":
							return nil, errors.New("late failure")
						}
						return nil, nil
					}
					pollWorkflow(t, c, 1, 1)
					d, ok, err := c.LoopDue(ctx, "Item", "ns", id)
					if err != nil || !ok || d.Failures != 0 || !sameWaits(d.Waits, []Wait{replacement}) {
						t.Fatalf("stale %s damaged replacement: exists=%t failures=%d waits=%v err=%v", outcome, ok, d.Failures, d.Waits, err)
					}
				})
			}
			t.Run("external wait races done", func(t *testing.T) {
				clear(t)
				id := seedWorkflow(t, c, past)
				w := Wait{Name: "build", Owner: "worker", Deadline: past}
				def.Look = func(ctx context.Context) ([]Command, error) {
					LookDone(ctx)
					if err := c.Wait(ctx, "Item", "ns", id, w); err != nil {
						t.Fatal(err)
					}
					return nil, nil
				}
				pollWorkflow(t, c, 1, 1)
				d, ok, err := c.LoopDue(ctx, "Item", "ns", id)
				if err != nil || !ok || !sameWaits(d.Waits, []Wait{w}) || d.NextLook.After(time.Now()) {
					t.Fatalf("lost new wait: exists=%t waits=%v next=%s err=%v", ok, d.Waits, d.NextLook, err)
				}
				var seen int
				def.Look = func(ctx context.Context) ([]Command, error) {
					if _, ok := LookingAt(ctx).ExpiredWait(w.Name); ok {
						seen++
					}
					LookDone(ctx)
					return nil, nil
				}
				pollWorkflow(t, c, 1, 1)
				pollWorkflow(t, c, 1, 0)
				if seen != 1 {
					t.Fatalf("deadline delivered %d times", seen)
				}
			})
			t.Run("answer last wait", func(t *testing.T) {
				clear(t)
				id := uuid.New()
				w := Wait{Name: "build", Owner: "worker", Deadline: future}
				if err := c.Wait(ctx, "Item", "ns", id, w); err != nil {
					t.Fatal(err)
				}
				if err := c.EndWait(ctx, "Item", "ns", id, w.Name); err != nil {
					t.Fatal(err)
				}
				if d, ok, err := c.LoopDue(ctx, "Item", "ns", id); err != nil || !ok || len(d.Waits) != 0 || d.NextLook.IsZero() {
					t.Fatalf("ending wait: %+v ok=%t err=%v", d, ok, err)
				}
			})
			t.Run("no webhook and expired lease", func(t *testing.T) {
				clear(t)
				id := seedWorkflow(t, c, past)
				if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, past, id); err != nil {
					t.Fatal(err)
				}
				calls := 0
				def.Look = func(ctx context.Context) ([]Command, error) { calls++; LookDone(ctx); return nil, nil }
				pollWorkflow(t, c, 1, 1)
				pollWorkflow(t, c, 1, 0)
				if calls != 1 {
					t.Fatalf("calls=%d", calls)
				}
			})
			t.Run("failed deadline parks and resumes", func(t *testing.T) {
				clear(t)
				id := seedWorkflow(t, c, past)
				w := Wait{Name: "verdict", Owner: "reviewer", Deadline: past}
				if err := c.Wait(ctx, "Item", "ns", id, w); err != nil {
					t.Fatal(err)
				}
				calls := 0
				def.Look = func(ctx context.Context) ([]Command, error) {
					calls++
					if _, ok := LookingAt(ctx).ExpiredWait(w.Name); !ok {
						t.Fatal("lost deadline")
					}
					switch calls {
					case 1:
						panic("worker interrupted")
					case 2:
						return nil, errors.New("still unavailable")
					}
					LookDone(ctx)
					return nil, nil
				}
				pollWorkflow(t, c, 1, 1)
				if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, id); err != nil {
					t.Fatal(err)
				}
				pollWorkflow(t, c, 1, 1)
				pollWorkflow(t, c, 1, 0)
				if d, ok, err := c.LoopDue(ctx, "Item", "ns", id); err != nil || !ok || !d.Parked || d.Failures != 2 || !holdsWait(d.Waits, LoopParkedWait) {
					t.Fatalf("not parked: %+v ok=%t err=%v", d, ok, err)
				}
				if err := c.EndWait(ctx, "Item", "ns", id, LoopParkedWait); err != nil {
					t.Fatal(err)
				}
				pollWorkflow(t, c, 1, 1)
				pollWorkflow(t, c, 1, 0)
				if calls != 3 {
					t.Fatalf("calls=%d", calls)
				}
			})
			t.Run("replacement owns rest of batch", func(t *testing.T) {
				clear(t)
				seedWorkflow(t, c, past)
				seedWorkflow(t, c, past)
				calls := 0
				def.Look = func(ctx context.Context) ([]Command, error) {
					calls++
					if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id <> $2`, future, LookingAt(ctx).ID); err != nil {
						t.Fatal(err)
					}
					LookDone(ctx)
					return nil, nil
				}
				pollWorkflow(t, c, 2, 2)
				if calls != 1 {
					t.Fatalf("ran %d callbacks after another runner took over", calls)
				}
			})
			t.Run("event during completion", func(t *testing.T) {
				clear(t)
				id := seedWorkflow(t, c, past)
				def.Look = func(ctx context.Context) ([]Command, error) {
					LookDone(ctx)
					tx, err := c.db.Begin(ctx)
					if err != nil {
						t.Fatal(err)
					}
					defer tx.Rollback(ctx)
					if err = c.noteLoopEvents(ctx, tx, []*Event{{AggregateType: "Item", Namespace: "ns", AggregateID: id}}); err != nil {
						t.Fatal(err)
					}
					if err = tx.Commit(ctx); err != nil {
						t.Fatal(err)
					}
					return nil, nil
				}
				pollWorkflow(t, c, 1, 1)
				if d, ok, err := c.LoopDue(ctx, "Item", "ns", id); err != nil || !ok || d.Event.IsZero() || d.NextLook.After(d.Event.Add(LoopSoon)) {
					t.Fatalf("concurrent event lost: %+v ok=%t err=%v", d, ok, err)
				}
			})
			t.Run("unseen expired wait during ordinary look", func(t *testing.T) {
				clear(t)
				id := seedWorkflow(t, c, past)
				def.Look = func(ctx context.Context) ([]Command, error) {
					return nil, c.Wait(ctx, "Item", "ns", id, Wait{Name: "answer", Owner: "worker", Deadline: past})
				}
				pollWorkflow(t, c, 1, 1)
				d, ok, err := c.LoopDue(ctx, "Item", "ns", id)
				if err != nil || !ok || d.NextLook.After(time.Now()) {
					t.Fatalf("late deadline pushed back: next=%v err=%v", d.NextLook, err)
				}
			})
			t.Run("status separates ready leased expired and future", func(t *testing.T) {
				clear(t)
				seedWorkflow(t, c, future)
				seedWorkflow(t, c, past)
				expired := seedWorkflow(t, c, past.Add(-time.Hour))
				live := seedWorkflow(t, c, past.Add(-2*time.Hour))
				other := seedWorkflow(t, c, past.Add(-3*time.Hour))
				for id, until := range map[uuid.UUID]time.Time{expired: past, live: future} {
					if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, until, id); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET service='other' WHERE aggregate_id=$1`, other); err != nil {
					t.Fatal(err)
				}
				st, err := c.LoopsStatus(ctx)
				if err != nil || st.Instances != 4 || st.Ready != 2 || st.ExpiredLeases != 1 || st.OldestReady == nil || st.OldestReady.ID != expired || st.OldestReady.Aggregate != "Item" || st.OldestReady.Namespace != "ns" {
					t.Fatalf("before drain: %+v err=%v", st, err)
				}
				def.Look = func(ctx context.Context) ([]Command, error) { LookDone(ctx); return nil, nil }
				pollWorkflow(t, c, loopBatch, 2)
				st, err = c.LoopsStatus(ctx)
				if err != nil || st.Instances != 2 || st.Ready != 0 || st.ExpiredLeases != 0 || st.OldestReady != nil {
					t.Fatalf("after drain: %+v err=%v", st, err)
				}
			})
			t.Run("backlog drains across batches", func(t *testing.T) {
				clear(t)
				const n = 2*loopBatch + 1
				remaining := map[uuid.UUID]bool{}
				for range n {
					remaining[seedWorkflow(t, c, past)] = true
				}
				def.Look = func(ctx context.Context) ([]Command, error) {
					id := LookingAt(ctx).ID
					if !remaining[id] {
						t.Fatalf("duplicate %s", id)
					}
					delete(remaining, id)
					LookDone(ctx)
					return nil, nil
				}
				for _, want := range []int{loopBatch, loopBatch, 1, 0} {
					pollWorkflow(t, c, loopBatch, want)
				}
				if len(remaining) != 0 {
					t.Fatalf("stranded=%d", len(remaining))
				}
			})
		})
	}
}

func BenchmarkWorkflowTurn(b *testing.B) {
	at := time.Unix(1700000000, 0).UTC()
	for _, n := range []int{0, 1, 16, 128} {
		for _, expired := range []bool{false, true} {
			if n == 0 && expired {
				continue
			}
			b.Run(fmt.Sprintf("waits=%d/expired=%t", n, expired), func(b *testing.B) {
				var s LoopState
				deadline := at.Add(time.Hour)
				if expired {
					deadline = at
				}
				for i := range n {
					s.Waits = append(s.Waits, Wait{Name: fmt.Sprint(i), Owner: "review", Deadline: deadline})
				}
				b.ReportAllocs()
				for b.Loop() {
					turn := StartLook(s, nil, nil, nil, at)
					out, _ := turn.End(s, LoopFailureLimit, nil)
					if len(out.Waits)+len(turn.Told.Expired) != n {
						b.Fatal("wait count")
					}
				}
			})
		}
	}
}

// Reuse the same durable set. Include the bulk wake-up, claim, callbacks,
// and settlement, not database creation, migrations or the initial seeds.
func BenchmarkWorkflowStore(b *testing.B) {
	for _, store := range []string{"postgres", "sqlite"} {
		b.Run(store, func(b *testing.B) {
			for _, n := range []int{1, loopBatch} {
				b.Run(fmt.Sprintf("poll/%d", n), func(b *testing.B) {
					c := workflowClient(b, store)
					ctx := b.Context()
					for range n {
						seedWorkflow(b, c, time.Now())
					}
					calls := 0
					c.reg.Aggregates[0].Look = func(context.Context) ([]Command, error) { calls++; return nil, nil }
					b.ReportAllocs()
					for b.Loop() {
						if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET next_look=now() WHERE service=$1`, c.reg.Service); err != nil {
							b.Fatal(err)
						}
						calls = 0
						pollWorkflow(b, c, n, n)
						if calls != n {
							b.Fatalf("executed %d of %d", calls, n)
						}
					}
					b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "looks/s")
				})
			}
			b.Run("status/1000", func(b *testing.B) {
				c := workflowClient(b, store)
				ctx := b.Context()
				tx, err := c.db.Begin(ctx)
				if err != nil {
					b.Fatal(err)
				}
				defer tx.Rollback(ctx)
				for range 1000 {
					if _, err := tx.Exec(ctx, `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look) VALUES ($1,'Item','ns',$2,now())`, c.reg.Service, uuid.New()); err != nil {
						b.Fatal(err)
					}
				}
				if err := tx.Commit(ctx); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					st, err := c.LoopsStatus(ctx)
					if err != nil || st.Ready != 1000 || st.OldestReady == nil {
						b.Fatalf("%+v err=%v", st, err)
					}
				}
			})
		})
	}
}
