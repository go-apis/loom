package loom

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// Streams made before their aggregate was marked @loop, and idle since, each
// get one look from AdoptLoop. Running it again changes nothing.
func TestProductGapG22(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		looked := map[loopInstance]int{}
		var turn func(context.Context) error
		look := func(ctx context.Context) ([]Command, error) {
			told := LookingAt(ctx)
			looked[loopInstance{told.Aggregate, told.Namespace, told.ID}]++
			if !told.Event {
				t.Errorf("the look at %s %s was told of no pending input", told.Namespace, told.ID)
			}
			if turn != nil {
				return nil, turn(ctx)
			}
			return nil, nil
		}
		open := func(service string, look func(context.Context) ([]Command, error)) *Client {
			t.Helper()
			c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1, Registry: &Registry{
				Service: service, Aggregates: []*AggregateDef{{Name: "Order", Look: look}, {Name: "Plain"}},
				Events: []*EventDef{{Name: "Placed", SchemaVersion: 1, New: func() any { return &map[string]any{} }}},
			}})
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			return c
		}
		place := func(c *Client, version int, streams ...loopInstance) {
			t.Helper()
			tx, err := c.db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			var evts []*Event
			for _, in := range streams {
				evts = append(evts, &Event{Service: c.reg.Service, Namespace: in.namespace, AggregateType: in.aggregate, AggregateID: in.id,
					Version: version, Type: "Placed", SchemaVersion: 1, At: time.Now().Add(-time.Hour), Data: map[string]any{}})
			}
			if err := errors.Join(c.appendEvents(ctx, tx, evts), tx.Commit(ctx)); err != nil {
				t.Fatal(err)
			}
		}

		// Before the @loop: more streams than one read covers, over two
		// namespaces that share an ID, some with several events.
		before := open("shop", nil)
		shared := uuid.New()
		orders := []loopInstance{{"Order", "", shared}, {"Order", "b", shared}}
		for i := len(orders); i < loopAdoptBatch+20; i++ {
			orders = append(orders, loopInstance{"Order", []string{"", "b"}[i%2], uuid.New()})
		}
		place(before, 1, orders...)
		place(before, 2, orders[:50]...)
		place(before, 1, loopInstance{"Plain", "b", uuid.New()})
		place(open("other", nil), 1, loopInstance{"Order", "b", uuid.New()})

		c := open("shop", look)
		run := func(t *testing.T) {
			t.Helper()
			clear(looked)
			for {
				n, err := c.lookDue(ctx, loopBatch)
				if err != nil {
					t.Fatal(err)
				}
				if n == 0 {
					return
				}
			}
		}
		adopt := func(t *testing.T, want int) {
			t.Helper()
			if n, err := c.AdoptLoop(ctx, "Order"); err != nil || n != want {
				t.Fatalf("adopted %d, %v; want %d", n, err, want)
			}
		}
		due := func(t *testing.T, in loopInstance) (LoopDue, bool) {
			t.Helper()
			d, ok, err := c.LoopDue(ctx, in.aggregate, in.namespace, in.id)
			if err != nil {
				t.Fatal(err)
			}
			return d, ok
		}
		once := func(t *testing.T, want ...loopInstance) {
			t.Helper()
			for _, in := range want {
				if looked[in] != 1 {
					t.Errorf("%v was looked at %d times, want once", in, looked[in])
				}
			}
			if len(looked) != len(want) {
				t.Errorf("looked at %d instances, want %d", len(looked), len(want))
			}
		}

		if run(t); len(looked) != 0 {
			t.Fatalf("%d idle streams had a look with no adoption", len(looked))
		}
		// Two of them have a wait from outside a look, which schedules none
		// before its deadline.
		wait := Wait{Name: "payment", Owner: "customer", Deadline: time.Now().Add(48 * time.Hour).UTC().Truncate(time.Microsecond)}
		waiting := []loopInstance{orders[1], orders[len(orders)-1]}
		for _, in := range waiting {
			if err := c.Wait(ctx, in.aggregate, in.namespace, in.id, wait); err != nil {
				t.Fatal(err)
			}
		}
		adopt(t, len(orders))
		adopt(t, 0) // before any look was made
		held := orders[2]
		turn = func(ctx context.Context) error {
			if LookingAt(ctx).ID == held.id {
				return WaitFor(ctx, wait)
			}
			return nil
		}
		run(t)
		once(t, orders...)

		t.Run("rerun preserves waits", func(t *testing.T) {
			for _, in := range append(waiting, held) {
				was, _ := due(t, in)
				if !slices.Equal(was.Waits, []Wait{wait}) {
					t.Fatalf("%v holds %+v, want %+v", in, was.Waits, wait)
				}
				adopt(t, 0)
				if now, ok := due(t, in); !ok || !slices.Equal(now.Waits, was.Waits) || !now.NextLook.Equal(was.NextLook) || !now.Looked.Equal(was.Looked) {
					t.Errorf("%v is %+v, was %+v", in, now, was)
				}
			}
			run(t)
			once(t)
		})

		t.Run("ended loops stay ended", func(t *testing.T) {
			turn = func(ctx context.Context) error { LookDone(ctx); return nil }
			ended := loopInstance{"Order", "b", uuid.New()}
			place(c, 1, ended)
			run(t)
			once(t, ended)
			if _, ok := due(t, ended); ok {
				t.Fatal("the loop has not ended")
			}
			adopt(t, 0)

			// A build without the @loop appends to it, and makes another.
			missed := loopInstance{"Order", "a", uuid.New()}
			place(before, 2, ended)
			place(before, 1, missed)
			adopt(t, 2)
			run(t)
			once(t, ended, missed)
			adopt(t, 0)

			// Its record goes with the stream.
			if _, err := c.DeleteStream(ctx, ended.namespace, ended.id); err != nil {
				t.Fatal(err)
			}
			adopt(t, 0)
			place(before, 1, ended)
			adopt(t, 1)
			run(t)
			once(t, ended)
		})

		t.Run("parked loops stay parked", func(t *testing.T) {
			turn = func(context.Context) error {
				return &WorkflowFailure{Class: FailurePermission, Code: "denied", Owner: "ops", Remedy: "grant it"}
			}
			parked := loopInstance{"Order", "b", uuid.New()}
			place(before, 1, parked)
			adopt(t, 1)
			run(t)
			once(t, parked)
			was, _ := due(t, parked)
			adopt(t, 0)
			if now, _ := due(t, parked); !was.Parked || !now.Parked || !slices.Equal(now.Waits, was.Waits) || !now.NextLook.Equal(was.NextLook) {
				t.Errorf("parked %+v, now %+v", was, now)
			}
		})

		// A pass that waits for a look to settle sees how it settled. SQLite
		// makes one write at a time, so there it cannot wait inside one.
		if c.pool != nil {
			t.Run("a loop ends during the pass", func(t *testing.T) {
				ending := loopInstance{"Order", "b", uuid.New()}
				place(before, 1, ending)
				if err := c.Wait(ctx, ending.aggregate, ending.namespace, ending.id, wait); err != nil {
					t.Fatal(err)
				}
				tx, err := c.db.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(context.WithoutCancel(ctx))
				var pid int
				if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
					t.Fatal(err)
				}
				// The writes of a look that says LookDone, not yet committed.
				if err := c.noteLoopEnded(ctx, tx, ending); err != nil {
					t.Fatal(err)
				}
				pagingExec(t, tx, `DELETE FROM loom_loop_due WHERE service='shop' AND aggregate_id=$1`, ending.id)

				type result struct {
					n   int
					err error
				}
				pass := make(chan result, 1)
				go func() { n, err := c.AdoptLoop(ctx, "Order"); pass <- result{n, err} }()
				for waits, until := false, time.Now().Add(10*time.Second); !waits; time.Sleep(5 * time.Millisecond) {
					if err := c.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1::int = ANY(pg_blocking_pids(pid)))`, pid).Scan(&waits); err != nil {
						t.Fatal(err)
					}
					if time.Now().After(until) {
						t.Fatal("the pass did not wait for the look")
					}
				}
				if err := tx.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				if got := <-pass; got.err != nil || got.n != 0 {
					t.Errorf("adopted %d, %v; want none", got.n, got.err)
				}
				if _, ok := due(t, ending); ok {
					t.Error("the ended loop was started again")
				}
			})
		}

		// The runner makes the looks: no event, and nothing else to call.
		t.Run("running client", func(t *testing.T) {
			told := make(chan uuid.UUID, 10)
			turn = func(ctx context.Context) error { told <- LookingAt(ctx).ID; return nil }
			idle := loopInstance{"Order", "a", uuid.New()}
			place(before, 1, idle)
			ready := make(chan struct{})
			close(ready)
			c.setBeatReady(ready)
			live, stop := context.WithCancel(ctx)
			done := c.startLoopRunner(live)
			defer func() { stop(); <-done }()
			adopt(t, 1)
			timeout := time.After(10 * time.Second)
			for {
				select {
				case id := <-told:
					if id == idle.id {
						return
					}
				case <-timeout:
					t.Fatal("the adopted instance had no look")
				}
			}
		})

		if _, err := c.AdoptLoop(ctx, "Plain"); err == nil {
			t.Error("adopted an aggregate with no @loop")
		}
	})
}
