package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func w04Delivery(id string) WorkflowDelivery {
	return WorkflowDelivery{Source: "worker", DeliveryID: id, Payload: json.RawMessage(`{"result":"finished"}`)}
}

func w04Deliver(t testing.TB, c *Client, target ChildRef, msg WorkflowDelivery, want int64) {
	t.Helper()
	if cursor, err := c.DeliverWorkflowMessage(t.Context(), target.Aggregate, target.Namespace, target.ID, msg); cursor != want || err != nil {
		t.Fatalf("deliver %s: cursor=%d err=%v, want %d", msg.DeliveryID, cursor, err, want)
	}
}

func TestWorkflowW04InboxEarlyMidTurnAndReplay(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			c.reg = retentionTestRegistry(c.reg.Service)
			ctx := t.Context()
			missing := uuid.New()
			early := w04Delivery("result-2")
			late := w04Delivery("result-1")
			if cursor, err := c.DeliverWorkflowMessage(ctx, "Workflow", "ns", missing, early); cursor != 0 || !errors.Is(err, ErrWorkflowInactive) {
				t.Fatalf("accepted missing target: %d %v", cursor, err)
			}
			if _, ok := w04Due(t, c, ChildRef{"Workflow", "ns", missing}); ok {
				t.Fatal("delivery created an instance")
			}
			id, _ := startWorkflow(t, ctx, c, "ns", time.Now())
			target := ChildRef{"Workflow", "ns", id}
			otherID, _ := startWorkflow(t, ctx, c, "other", time.Now())
			other := ChildRef{"Workflow", "other", otherID}
			w04Deliver(t, c, target, early, 1) // Before the first look or wait.
			w04Deliver(t, c, other, early, 1)
			w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, time.Now().Add(time.Hour), other.ID)
			otherTarget := ChildRef{"Workflow", "ns", otherID}
			if _, err := c.DeliverWorkflowMessage(ctx, otherTarget.Aggregate, otherTarget.Namespace, otherTarget.ID, early); !errors.Is(err, ErrWorkflowDeliveryConflict) {
				t.Fatalf("delivery key was reused across targets: %v", err)
			}
			c = w04Reopen(t, c)
			var seen []string
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				look := LookingAt(ctx)
				if !look.Woken || len(look.Inbox) != 1 {
					t.Fatalf("turn received %+v", look)
				}
				seen = append(seen, look.Inbox[0].DeliveryID)
				if len(seen) == 1 {
					w04Deliver(t, c, target, late, 2)
				} else {
					w04Deliver(t, c, target, early, 1)
				}
				LookDone(ctx)
				return nil, nil
			}
			pollWorkflow(t, c, 1, 1)
			pollWorkflow(t, c, 1, 1)
			pollWorkflow(t, c, 1, 0)
			if !slices.Equal(seen, []string{early.DeliveryID, late.DeliveryID}) {
				t.Fatalf("delivery order: %v", seen)
			}
			retry := early
			retry.Payload = json.RawMessage(`"different retry payload"`)
			w04Deliver(t, c, target, retry, 1)
			if _, err := c.DeliverWorkflowMessage(ctx, target.Aggregate, target.Namespace, target.ID, w04Delivery("new")); !errors.Is(err, ErrWorkflowInactive) {
				t.Fatalf("new delivery to closed loop: %v", err)
			}
			if err := c.WakeLoop(ctx, target.Aggregate, target.Namespace, target.ID); !errors.Is(err, ErrWorkflowInactive) {
				t.Fatalf("wake to closed loop: %v", err)
			}
			if _, ok := w04Due(t, c, target); ok {
				t.Fatal("late delivery revived a closed loop")
			}
			for i, want := range []WorkflowDelivery{early, late} {
				page, err := c.WorkflowInbox(ctx, target.Aggregate, target.Namespace, target.ID, int64(i), 1)
				if err != nil || len(page) != 1 || page[0].Cursor != int64(i+1) ||
					page[0].DeliveryID != want.DeliveryID || string(page[0].Payload) != string(want.Payload) {
					t.Fatalf("replay after %d: %v, err=%v", i, page, err)
				}
			}
			// A trusted wait can start looks again. A different source
			// can reuse the delivery ID, and the target keeps its cursor.
			if err := c.Wait(ctx, target.Aggregate, target.Namespace, target.ID,
				Wait{Name: "next run", Owner: "worker", Deadline: time.Now().Add(time.Hour)}); err != nil {
				t.Fatal(err)
			}
			fresh := early
			fresh.Source = "other-worker"
			w04Deliver(t, c, target, fresh, 3)
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				batch := LookingAt(ctx).Inbox
				if len(batch) != 1 || batch[0].Cursor != 3 || batch[0].Source != fresh.Source {
					t.Fatalf("reopened loop received %v", batch)
				}
				LookDone(ctx)
				return nil, nil
			}
			pollWorkflow(t, c, 1, 1)
			pollWorkflow(t, c, 1, 0)
		})
	}
}

func TestWorkflowW04InboxConcurrentCursor(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			id := seedWorkflow(t, c, time.Now().Add(time.Hour))
			const writers, perWriter = 12, 10
			shared := w04Delivery("shared")
			sharedCursors := make(chan int64, writers)
			errs := make(chan error, writers)
			start, done := make(chan struct{}), make(chan struct{})
			var wg sync.WaitGroup
			for worker := range writers {
				wg.Go(func() {
					<-start
					for i := range perWriter {
						if i == perWriter/2 {
							cursor, err := c.DeliverWorkflowMessage(ctx, "Item", "ns", id, shared)
							if err != nil {
								errs <- err
								return
							}
							sharedCursors <- cursor
						}
						msg := w04Delivery(fmt.Sprintf("%d/%d", worker, i))
						if _, err := c.DeliverWorkflowMessage(ctx, "Item", "ns", id, msg); err != nil {
							errs <- err
							return
						}
					}
				})
			}
			go func() { wg.Wait(); close(done) }()
			close(start)
			defer func() { cancel(); <-done }()
			ids := make(map[string]int64)
			var cursor int64
			read := func() bool {
				page, err := c.WorkflowInbox(ctx, "Item", "ns", id, cursor, 7)
				if err != nil {
					t.Fatal(err)
				}
				for _, msg := range page {
					if msg.Cursor != cursor+1 || ids[msg.DeliveryID] != 0 {
						t.Fatalf("unstable cursor after %d: %+v", cursor, msg)
					}
					cursor = msg.Cursor
					ids[msg.DeliveryID] = cursor
				}
				return len(page) > 0
			}
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
		reading:
			for {
				select {
				case <-done:
					break reading
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-tick.C:
					read()
				}
			}
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
			for read() {
			}
			if len(ids) != writers*perWriter+1 {
				t.Fatalf("replay returned %d deliveries", len(ids))
			}
			close(sharedCursors)
			for n := range sharedCursors {
				if n != ids[shared.DeliveryID] {
					t.Fatalf("duplicate receipt %d, want %d", n, ids[shared.DeliveryID])
				}
			}
			received := 0
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				batch := LookingAt(ctx).Inbox
				if len(batch) != min(workflowInboxBatch, len(ids)-received) {
					t.Fatalf("unexpected batch size %d at %d", len(batch), received)
				}
				for _, msg := range batch {
					received++
					if msg.Cursor != int64(received) || msg.Cursor != ids[msg.DeliveryID] {
						t.Fatalf("look received out of order: %+v", msg)
					}
				}
				LookDone(ctx)
				return nil, nil
			}
			pollWorkflow(t, c, 1, 1)
			pollWorkflow(t, c, 1, 1)
			pollWorkflow(t, c, 1, 0)
			if received != len(ids) {
				t.Fatalf("looks handled %d messages, replay read %d", received, len(ids))
			}
		})
	}
}

func TestWorkflowW04InboxFailures(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			for _, mode := range []string{"rollback", "lost ack", "stale", "callback"} {
				t.Run(mode, func(t *testing.T) {
					c := workflowClient(t, store)
					past, future := time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
					ref := ChildRef{"Item", "ns", seedWorkflow(t, c, future)}
					msg := w04Delivery("one")
					fault := &w04FaultStore{Storage: c.db, loseAck: mode == "lost ack", match: func(q string, _ []any) bool {
						return strings.Contains(q, "wake_version=wake_version+1")
					}}
					if mode == "rollback" || mode == "lost ack" {
						c.db = fault
						if cursor, err := c.DeliverWorkflowMessage(t.Context(), ref.Aggregate, ref.Namespace, ref.ID, msg); cursor != 0 || err == nil || !fault.injected {
							t.Fatalf("interrupted ingress: cursor=%d injected=%t err=%v", cursor, fault.injected, err)
						}
						c.db = fault.Storage
						c = w04Reopen(t, c)
						page, err := c.WorkflowInbox(t.Context(), ref.Aggregate, ref.Namespace, ref.ID, 0, 1)
						d, _ := w04Due(t, c, ref)
						committed := mode == "lost ack"
						if err != nil || (len(page) == 1) != committed || d.NextLook.Before(time.Now()) != committed {
							t.Fatalf("inbox and wake diverged: page=%v next=%s error=%v", page, d.NextLook, err)
						}
					}
					w04Deliver(t, c, ref, msg, 1)
					looks := 0
					c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
						looks++
						if got := LookingAt(ctx).Inbox; len(got) != 1 || got[0].Cursor != 1 {
							t.Fatalf("look %d received %v", looks, got)
						}
						if mode == "stale" && looks == 1 {
							w04Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, past, ref.ID)
						}
						if mode == "callback" && looks == 1 {
							return nil, errors.New("callback interrupted")
						}
						LookDone(ctx)
						return nil, nil
					}
					fault = &w04FaultStore{Storage: c.db, loseAck: mode == "lost ack", match: func(q string, _ []any) bool {
						return strings.Contains(q, "SET handled=true")
					}}
					if mode == "rollback" || mode == "lost ack" {
						c.db = fault
					}
					pollWorkflow(t, c, 1, 1)
					c.db = fault.Storage
					if (mode == "rollback" || mode == "lost ack") && !fault.injected {
						t.Fatal("did not fault inbox settlement")
					}
					c = w04Reopen(t, c)
					_, active := w04Due(t, c, ref)
					if active == (mode == "lost ack") {
						t.Fatalf("active=%v after %s", active, mode)
					}
					if active {
						w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
						pollWorkflow(t, c, 1, 1)
					}
					pollWorkflow(t, c, 1, 0)
					page, err := c.WorkflowInbox(t.Context(), ref.Aggregate, ref.Namespace, ref.ID, 0, 2)
					if err != nil || len(page) != 1 || page[0].Cursor != 1 {
						t.Fatalf("history after settlement: %v %v", page, err)
					}
				})
			}
		})
	}
}

func TestWorkflowW04WakeCoalesces(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			past := time.Now().Add(-time.Hour).UTC().Truncate(time.Microsecond)
			ref := ChildRef{"Item", "ns", seedWorkflow(t, c, past)}
			if err := c.Wait(t.Context(), ref.Aggregate, ref.Namespace, ref.ID, Wait{Name: "deadline", Owner: "worker", Deadline: past}); err != nil {
				t.Fatal(err)
			}
			for range 1000 {
				if err := c.WakeLoop(t.Context(), ref.Aggregate, ref.Namespace, ref.ID); err != nil {
					t.Fatal(err)
				}
			}
			if d, ok := w04Due(t, c, ref); !ok || !d.NextLook.Equal(past) {
				t.Fatalf("wake deferred an earlier deadline: %+v", d)
			}
			looks := 0
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				looks++
				l := LookingAt(ctx)
				_, expired := l.ExpiredWait("deadline")
				if !l.Woken || expired != (looks == 1) {
					t.Fatalf("look %d: %+v", looks, l)
				}
				if looks == 1 {
					if err := c.WakeLoop(ctx, ref.Aggregate, ref.Namespace, ref.ID); err != nil {
						return nil, err
					}
				}
				LookDone(ctx)
				return nil, nil
			}
			pollWorkflow(t, c, 1, 1)
			pollWorkflow(t, c, 1, 1)
			pollWorkflow(t, c, 1, 0)
			if looks != 2 {
				t.Fatalf("want one coalesced look and one mid-turn wake, got %d", looks)
			}
		})
	}
}

func TestWorkflowW04TimerRecovery(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ref := ChildRef{"Item", "ns", seedWorkflow(t, c, time.Now().Add(time.Hour))}
			w04Deliver(t, c, ref, w04Delivery("before-restart"), 1)
			c = w04Reopen(t, c)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			turns := make(chan Looking, 2)
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				l := LookingAt(ctx)
				select {
				case turns <- l:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				if len(l.Inbox) > 0 {
					return nil, WaitFor(ctx, Wait{Name: "timer", Owner: "worker", Deadline: l.At.Add(2 * loopPoll)})
				}
				LookDone(ctx)
				return nil, nil
			}
			// Start only the production polling loop. No publisher, listener
			// or notification from the earlier client survives the restart.
			ready := make(chan struct{})
			close(ready)
			c.setBeatReady(ready)
			c.startLoopRunner(ctx)
			for i := range 2 {
				select {
				case look := <-turns:
					_, expired := look.ExpiredWait("timer")
					if i == 0 && (!look.Woken || len(look.Inbox) != 1) || i == 1 && (!expired || len(look.Inbox) != 0) {
						t.Fatalf("turn %d: %+v", i, look)
					}
				case <-ctx.Done():
					t.Fatal("polling loop failed to recover", ctx.Err())
				}
			}
			waitUntil(t, "workflow to settle", time.Second, func() bool {
				_, ok := w04Due(t, c, ref)
				return !ok
			})
		})
	}
}

func TestWorkflowW04InboxMigration(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ref := ChildRef{"Item", "ns", seedWorkflow(t, c, time.Now().Add(time.Hour))}
			w04Exec(t, c, `ALTER TABLE loom_loop_due DROP COLUMN wake_version`)
			w04Exec(t, c, `DROP TABLE loom_workflow_inbox`)
			plan, err := c.MigrationPlan(t.Context())
			if err != nil || !slices.ContainsFunc(plan.Changes, func(change MigrationChange) bool {
				return change.Object == "loom_loop_due.wake_version" && change.Action == "add_column"
			}) {
				t.Fatalf("legacy wake migration plan: %+v, err=%v", plan, err)
			}
			for range 2 {
				if err := c.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if plan, err := c.MigrationPlan(t.Context()); err != nil || plan.Status != "current" {
				t.Fatalf("after inbox migration: %+v, err=%v", plan, err)
			}
			w04Exec(t, c, `DROP INDEX loom_workflow_inbox_delivery`)
			w04Exec(t, c, `CREATE INDEX loom_workflow_inbox_delivery ON loom_workflow_inbox (service, namespace, source, delivery_id)`)
			if plan, err := c.MigrationPlan(t.Context()); err != nil || !slices.ContainsFunc(plan.Changes, func(change MigrationChange) bool {
				return change.Object == "loom_workflow_inbox_delivery" && change.Action == "review"
			}) {
				t.Fatalf("plan accepted a non-unique delivery index: %+v, err=%v", plan, err)
			}
			w04Exec(t, c, `DROP INDEX loom_workflow_inbox_delivery`)
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			w04Deliver(t, c, ref, w04Delivery("migrated"), 1)
			pollWorkflow(t, c, 1, 1)
			pollWorkflow(t, c, 1, 0)
		})
	}
}

func BenchmarkWorkflowW04WakeBurst(b *testing.B) {
	for _, store := range []string{"postgres", "sqlite"} {
		b.Run(store, func(b *testing.B) {
			c := workflowClient(b, store)
			id := seedWorkflow(b, c, time.Now().Add(time.Hour))
			b.ReportAllocs()
			for b.Loop() {
				for range 1000 {
					if err := c.WakeLoop(b.Context(), "Item", "ns", id); err != nil {
						b.Fatal(err)
					}
				}
				pollWorkflow(b, c, 1, 1)
				pollWorkflow(b, c, 1, 0)
			}
			b.ReportMetric(float64(1000*b.N)/b.Elapsed().Seconds(), "wakes/s")
		})
	}
}
