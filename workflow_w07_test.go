package loom

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestWorkflowW07AnsweredWaitAcrossRetryAndRestart(t *testing.T) {
	for _, store := range w07Stores(t) {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ctx := t.Context()
			now := nowUTC().Truncate(time.Second)
			past, retryAt, deadline := now.Add(-time.Hour), now.Add(time.Minute), now.Add(time.Hour)
			ref := ChildRef{"Item", "ns", seedWorkflow(t, c, deadline)}
			potter := Wait{Name: "potter", Owner: "user:potter", Deadline: deadline}
			carter := Wait{Name: "carter", Owner: "user:carter", Deadline: deadline}
			for _, wait := range []Wait{potter, carter} {
				if err := c.Wait(ctx, ref.Aggregate, ref.Namespace, ref.ID, wait); err != nil {
					t.Fatal(err)
				}
			}
			failure := &WorkflowFailure{Class: FailureDependency, Code: "report_missing", Owner: "report-team", RetryAt: retryAt}
			var answers int
			var expired []string
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				told := LookingAt(ctx)
				for _, wait := range told.Expired {
					expired = append(expired, wait.Name)
				}
				if told.Event {
					answers++
					StopWaiting(ctx, potter.Name)
					if answers == 1 {
						return nil, failure
					}
				}
				return nil, nil
			}
			w04bAppend(t, c, ref.ID, 1)
			w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
			pollWorkflow(t, c, 1, 1)
			c = w04Reopen(t, c)
			due, _ := w04Due(t, c, ref)
			if len(due.Waits) != 2 || due.Ready || due.Leased || due.Worker != "" ||
				due.NextAction.Kind != "retry_look" || due.NextAction.Reason != string(failure.Class) ||
				due.NextAction.Owner != failure.Owner || due.NextAction.Deadline == nil || !due.NextAction.Deadline.Equal(retryAt) {
				t.Fatalf("failed answer after restart: %+v", due)
			}
			pollWorkflow(t, c, 1, 0)
			w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1, workflow_retry_at=$1 WHERE aggregate_id=$2`, past, ref.ID)
			pollWorkflow(t, c, 1, 1)
			c = w04Reopen(t, c)
			due, _ = w04Due(t, c, ref)
			if len(due.Waits) != 1 || due.Waits[0].Name != carter.Name || due.Failure != nil ||
				due.NextAction.Kind != "await_wait" || due.NextAction.Owner != carter.Owner ||
				due.NextAction.Deadline == nil || !due.NextAction.Deadline.Equal(deadline) {
				t.Fatalf("settled answer after restart: %+v", due)
			}
			carter.Deadline = past
			if err := c.Wait(ctx, ref.Aggregate, ref.Namespace, ref.ID, carter); err != nil {
				t.Fatal(err)
			}
			pollWorkflow(t, c, 1, 1)
			due, _ = w04Due(t, c, ref)
			if answers != 2 || !slices.Equal(expired, []string{carter.Name}) || len(due.Waits) != 0 {
				t.Fatalf("after expiry: answer looks=%d, expiries=%v, waits=%+v", answers, expired, due.Waits)
			}
		})
	}
}

func TestWorkflowW07ClassifiedHoldAndRetryInspection(t *testing.T) {
	for _, store := range w07Stores(t) {
		for _, parked := range []bool{true, false} {
			name := "retry"
			if parked {
				name = "hold"
			}
			t.Run(store+"/"+name, func(t *testing.T) {
				c := workflowClient(t, store)
				ctx := t.Context()
				now := nowUTC().Truncate(time.Second)
				past, future := now.Add(-time.Hour), now.Add(time.Hour)
				id := seedWorkflow(t, c, past)
				ref := ChildRef{"Item", "ns", id}
				failure := &WorkflowFailure{Class: FailureDependency, Code: "report_missing", Owner: "report-team"}
				if !parked {
					failure.RetryAt = future
				}
				if err := c.Wait(ctx, ref.Aggregate, ref.Namespace, id, Wait{
					Name: "another-input", Owner: "other-team", Deadline: future.Add(2 * time.Hour),
				}); err != nil {
					t.Fatal(err)
				}
				c.reg.Aggregates[0].Look = func(context.Context) ([]Command, error) { return nil, failure }
				pollWorkflow(t, c, 1, 1)
				if err := c.WakeLoop(ctx, ref.Aggregate, ref.Namespace, id); err != nil {
					t.Fatal(err)
				}
				c = w04Reopen(t, c)
				due, ok := w04Due(t, c, ref)
				st, err := c.NamespaceLoopsStatus(ctx, ref.Namespace)
				if err != nil || st.Ready != 0 || st.Leased != 0 || st.ExpiredLeases != 0 ||
					st.OldestDue != nil || st.OldestReady != nil || st.Failing != 1 {
					t.Fatalf("blocked backlog: %+v err=%v", st, err)
				}
				if !ok || due.Ready || due.Leased || due.LeaseExpired || due.Worker != "" ||
					due.Failure == nil || due.NextAction.Owner != failure.Owner || due.NextAction.Deadline == nil {
					t.Errorf("classified action: %+v exists=%t", due, ok)
				}
				pollWorkflow(t, c, 1, 0)
				if parked {
					if due.NextAction.Kind != "review_park" || due.NextAction.Wait != LoopParkedWait ||
						st.Parked != 1 || len(st.ParkedLoops) != 1 {
						t.Fatalf("hold after wake: %+v backlog=%+v", due, st)
					}
					// A legacy copy can lack the parking wait while retaining
					// the classified failure and the schedule input.
					w04Exec(t, c, `UPDATE loom_loop_due SET waits='[]' WHERE aggregate_id=$1`, id)
					due, _ = w04Due(t, c, ref)
					if due.NextAction.Owner != failure.Owner || due.NextAction.Deadline != nil {
						t.Errorf("legacy classified hold lost known owner or invented a deadline: %+v", due.NextAction)
					}
					if err := c.EndWait(ctx, ref.Aggregate, ref.Namespace, id, LoopParkedWait); err != nil {
						t.Fatal(err)
					}
					c = w04Reopen(t, c)
					due, _ = w04Due(t, c, ref)
					if !due.Ready || due.Parked || due.Failure != nil || due.RetryAt != nil || due.Failures != 0 {
						t.Fatalf("resumed classified hold: %+v", due)
					}
					return
				}
				if due.NextAction.Kind != "retry_look" || due.NextAction.Wait != "" ||
					!due.NextAction.Deadline.Equal(future) || !due.NextLook.Equal(future) {
					t.Errorf("paced retry: %+v", due)
				}
				// Advance persisted schedules independently without sleeping.
				// A wake makes the retry's raw next_look older than both due
				// times, but its retry floor is newer than the ordinary look.
				floor := past.Add(2 * time.Minute)
				w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1, workflow_retry_at=$2 WHERE aggregate_id=$3`,
					past, floor, id)
				older := seedWorkflow(t, c, past.Add(time.Minute))
				st, err = c.NamespaceLoopsStatus(ctx, ref.Namespace)
				if err != nil || st.Ready != 2 || st.OldestDue == nil || st.OldestDue.ID != older ||
					st.OldestReady == nil || st.OldestReady.ID != older {
					t.Errorf("oldest by effective schedule: %+v err=%v", st, err)
				}
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
					if LookingAt(ctx).ID == older {
						LookDone(ctx)
					}
					return nil, nil
				}
				w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past.Add(-time.Minute), older)
				pollWorkflow(t, c, 1, 1)
				st, err = c.NamespaceLoopsStatus(ctx, ref.Namespace)
				if err != nil || st.OldestDue == nil || st.OldestDue.ID != id || !st.OldestDue.NextLook.Equal(floor) ||
					st.OldestReady == nil || !st.OldestReady.NextLook.Equal(floor) {
					t.Errorf("reported retry floor: %+v err=%v", st, err)
				}
				pollWorkflow(t, c, 1, 1)
				due, _ = w04Due(t, c, ref)
				if due.Failure != nil || due.RetryAt != nil || due.Failures != 0 {
					t.Fatalf("successful retry retained failure: %+v", due)
				}
			})
		}
	}
}

func TestWorkflowW07HandoffPacingInspection(t *testing.T) {
	for _, store := range w07Stores(t) {
		t.Run(store, func(t *testing.T) {
			t.Run("interrupted write", func(t *testing.T) { w07HandoffPacingInspection(t, store, false) })
			// SQLite serializes writers and has no independent row locks.
			if store == "postgres" {
				t.Run("row lock", func(t *testing.T) { w07HandoffPacingInspection(t, store, true) })
			}
		})
	}
}

func w07HandoffPacingInspection(t *testing.T, store string, realLock bool) {
	t.Helper()
	c := workflowClient(t, store)
	ctx := t.Context()
	past := nowUTC().Truncate(time.Second).Add(-time.Hour)
	parent := uuid.New()
	var notes []ChildNote
	item, _ := registerHandoffPair(c, parent, &notes)
	ref := ChildRef{"Item", "ns", seedWorkflow(t, c, past)}
	item.Look = func(ctx context.Context) ([]Command, error) {
		LookDone(ctx)
		return nil, nil
	}
	db := c.db
	var releaseLock func()
	if realLock {
		w04Exec(t, c, `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look)
					VALUES ($1,'Group','ns',$2,$3)`, c.reg.Service, parent, past.Add(2*time.Hour))
		lock, err := c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Rollback(ctx)
		if _, err := lock.Exec(ctx, `SELECT 1 FROM loom_loop_due WHERE aggregate_id=$1 FOR UPDATE`, parent); err != nil {
			t.Fatal(err)
		}
		// Keep the lock through the pacing reads. Release it before
		// running the recovery probe below.
		releaseLock = func() {
			if err := lock.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		}
	} else {
		c.db = &w06HandoffFault{Storage: db, locked: true}
	}
	for attempt := range HandoffContentionLimit {
		w04Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, past, ref.ID)
		pollWorkflow(t, c, 1, 1)
		if attempt == 0 {
			due, _ := w04Due(t, c, ref)
			if due.Leased || due.NextAction.Kind != "retry_handoff" || due.NextAction.Reason != "lock_contention" {
				t.Fatalf("first handoff retry: %+v", due)
			}
		}
	}
	c.db = db
	c = w04Reopen(t, c)
	if err := c.WakeLoop(ctx, ref.Aggregate, ref.Namespace, ref.ID); err != nil {
		t.Fatal(err)
	}
	due, ok := w04Due(t, c, ref)
	if !ok || due.Contention == nil || due.Contention.Attempts != HandoffContentionLimit {
		t.Fatalf("missing handoff recovery: %+v exists=%t", due, ok)
	}
	if due.Leased || due.LeaseExpired || due.LeasedUntil != nil ||
		due.Worker != "" || due.Ready || due.NextAction.Kind != "probe_handoff" ||
		due.NextAction.Owner != due.Contention.Owner || due.NextAction.Deadline == nil ||
		!due.NextAction.Deadline.Equal(due.Contention.Deadline) || !due.NextLook.Equal(due.Contention.Deadline) {
		t.Errorf("handoff pacing reported as a claim or wrong action: %+v", due)
	}
	st, err := c.NamespaceLoopsStatus(ctx, ref.Namespace)
	if err != nil || st.Ready != 0 || st.Leased != 0 || st.ExpiredLeases != 0 ||
		st.OldestDue != nil || st.OldestReady != nil || st.Failing != 0 || st.Parked != 0 {
		t.Errorf("paced backlog: %+v err=%v", st, err)
	}
	pollWorkflow(t, c, 1, 0)
	// An unclassified park may run on an event or wake. If that
	// turn hits a locked row, contention controls its next attempt.
	w04Exec(t, c, `UPDATE loom_loop_due SET parked=true, failures=1,
				waits='[{"name":"loom.looks-failing","owner":"park-reviewer"}]' WHERE aggregate_id=$1`, ref.ID)
	parked, _ := w04Due(t, c, ref)
	if parked.NextAction.Kind != "probe_handoff" || parked.NextAction.Owner != due.Contention.Owner ||
		parked.NextAction.Deadline == nil || !parked.NextAction.Deadline.Equal(due.Contention.Deadline) {
		t.Errorf("legacy park obscured handoff pacing: %+v", parked.NextAction)
	}
	w04Exec(t, c, `UPDATE loom_loop_due SET parked=false, failures=0, waits='[]' WHERE aggregate_id=$1`, ref.ID)
	// Model expiry of a W06 pacing token, including its legacy
	// representation without any worker attribution.
	floor := past.Add(time.Minute)
	history := *due.Contention
	history.Deadline = floor
	raw, err := json.Marshal(history)
	if err != nil {
		t.Fatal(err)
	}
	w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1, leased_until=$2, handoff_contention=$3,
				lease_worker=NULL, lease_worker_until=NULL WHERE aggregate_id=$4`, past, floor, raw, ref.ID)
	due, _ = w04Due(t, c, ref)
	st, err = c.NamespaceLoopsStatus(ctx, ref.Namespace)
	if err != nil || !due.Ready || due.LeaseExpired || due.LeasedUntil != nil ||
		st.Ready != 1 || st.ExpiredLeases != 0 || st.OldestDue == nil || !st.OldestDue.NextLook.Equal(floor) ||
		st.OldestReady == nil || !st.OldestReady.NextLook.Equal(floor) {
		t.Errorf("due handoff recovery: %+v backlog=%+v err=%v", due, st, err)
	}
	// Old runners claim using only leased_until and keep the last
	// contention record. This is a real lease with unknown worker.
	w04Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, nowUTC().Add(time.Hour), ref.ID)
	due, _ = w04Due(t, c, ref)
	if !due.Leased || due.Ready || due.Worker != "" || due.NextAction.Kind != "finish_look" {
		t.Fatalf("legacy live worker with contention history: %+v", due)
	}
	w04Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, floor, ref.ID)
	if releaseLock != nil {
		releaseLock()
	}
	item.Look = func(ctx context.Context) ([]Command, error) {
		due, _ := w04Due(t, c, ref)
		if !due.Leased || due.Worker != c.loopWorker || due.NextAction.Kind != "finish_look" || !LookingAt(ctx).Woken {
			t.Fatalf("replacement live worker: %+v", due)
		}
		LookDone(ctx)
		return nil, nil
	}
	pollWorkflow(t, c, 1, 1)
	if _, ok := w04Due(t, c, ref); ok {
		t.Fatal("recovered handoff remained active")
	}
}

// All W07 runtime scenarios apply to both stores unless they exercise a
// dialect's migration. The SQLite run needs no PostgreSQL connection.
func w07Stores(t testing.TB) []string {
	t.Helper()
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		return []string{"sqlite"}
	}
	return []string{"postgres", "sqlite"}
}

func TestWorkflowW07ProcessLeaseReleasedOnCanceledHeartbeat(t *testing.T) {
	for _, store := range w07Stores(t) {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			db := c.db
			var probe Conn
			if c.pool != nil {
				// Reserve a different session. Acquiring on the original session
				// would succeed even if the old advisory lock were still held.
				var err error
				probe, err = db.Acquire(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer probe.Release()
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fault := &w07ElectionFault{Storage: db, cancel: cancel}
			c.db = fault
			held, yielded, err := c.lead(ctx, c.processLead(), time.Millisecond)
			c.db = db
			if !held || yielded || (err != nil && !errors.Is(err, context.Canceled)) || !fault.interrupted {
				t.Fatalf("heartbeat interruption: held=%t yielded=%t err=%v interrupted=%t", held, yielded, err, fault.interrupted)
			}
			if c.Leading() {
				t.Fatal("canceled client still reports leadership")
			}
			if probe != nil {
				var got bool
				err := probe.QueryRow(t.Context(), `SELECT pg_try_advisory_lock(hashtext('loom_processes_' || $1))`, c.reg.Service).Scan(&got)
				if err != nil || !got {
					t.Fatalf("replacement session cannot acquire the process lease: got=%t err=%v", got, err)
				}
				if _, err := probe.Exec(t.Context(), `SELECT pg_advisory_unlock(hashtext('loom_processes_' || $1))`, c.reg.Service); err != nil {
					t.Fatal(err)
				}
			}
			// SQLite translates the advisory lock to a no-op, so check that
			// the shared election code ran cleanup with a usable context.
			if !fault.unlocked {
				t.Fatal("canceled heartbeat returned the session without unlocking the process lease")
			}
		})
	}
}

type w07ElectionFault struct {
	Storage
	cancel      context.CancelFunc
	interrupted bool
	unlocked    bool
}

func (s *w07ElectionFault) Acquire(ctx context.Context) (Conn, error) {
	conn, err := s.Storage.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	return &w07ElectionConn{w07LeaseSession: conn, fault: s}, nil
}

type w07LeaseSession = Conn

type w07ElectionConn struct {
	w07LeaseSession
	fault *w07ElectionFault
}

func (c *w07ElectionConn) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if sql == `SELECT 1` {
		// Cancel before sending the heartbeat, leaving the session alive.
		c.fault.interrupted = true
		c.fault.cancel()
		return nil, ctx.Err()
	}
	tag, err := c.w07LeaseSession.Exec(ctx, sql, args...)
	if strings.Contains(sql, "pg_advisory_unlock") && err == nil {
		c.fault.unlocked = true
	}
	return tag, err
}

func TestWorkflowW07ResumeClearsFailure(t *testing.T) {
	for _, store := range w07Stores(t) {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ctx := t.Context()
			id := seedWorkflow(t, c, time.Now().Add(-time.Hour))
			c.loopFails = 1
			c.reg.Aggregates[0].Look = func(context.Context) ([]Command, error) {
				return nil, errors.New("integration report unavailable")
			}
			pollWorkflow(t, c, 1, 1)
			before, ok, err := c.LoopDue(ctx, "Item", "ns", id)
			if err != nil || !ok || !before.Parked || before.Failures != 1 || before.LastError != "integration report unavailable" {
				t.Fatalf("parking: %+v exists=%t err=%v", before, ok, err)
			}
			if err := c.EndWait(ctx, "Item", "ns", id, LoopParkedWait); err != nil {
				t.Fatal(err)
			}
			c = w04Reopen(t, c)
			after, ok, err := c.LoopDue(ctx, "Item", "ns", id)
			if err != nil || !ok || after.Parked || after.Failures != 0 || after.LastError != "" {
				t.Fatalf("resumed loop retains failure state: parked=%t failures=%d last_error=%q exists=%t err=%v", after.Parked, after.Failures, after.LastError, ok, err)
			}
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				LookDone(ctx)
				return nil, nil
			}
			pollWorkflow(t, c, 1, 1)
			pollWorkflow(t, c, 1, 0)
		})
	}
}

func TestWorkflowW07InvalidWaitMetadata(t *testing.T) {
	for _, store := range w07Stores(t) {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			id := seedWorkflow(t, c, time.Now().Add(time.Hour))
			// Valid JSON on both engines, but it cannot describe a list of waits.
			w04Exec(t, c, `UPDATE loom_loop_due SET waits='{}', parked=true, failures=1 WHERE aggregate_id=$1`, id)
			if _, _, err := c.LoopDue(t.Context(), "Item", "ns", id); err == nil {
				t.Fatal("invalid wait metadata was reported as an empty wait list")
			}
			if err := c.EndWait(t.Context(), "Item", "ns", id, LoopParkedWait); err == nil {
				t.Fatal("resume erased invalid wait metadata")
			}
			if _, _, err := c.LoopDue(t.Context(), "Item", "ns", id); err == nil {
				t.Fatal("failed resume still rewrote invalid wait metadata")
			}
		})
	}
}

func BenchmarkWorkflowW07Backlog(b *testing.B) {
	for _, store := range w07Stores(b) {
		b.Run(store, func(b *testing.B) {
			c := workflowClient(b, store)
			c.log = slog.New(slog.DiscardHandler)
			ctx := b.Context()
			for _, ns := range []string{"ns", "other"} {
				for range 500 {
					w04Exec(b, c, `INSERT INTO loom_loop_due
						(service, aggregate_type, namespace, aggregate_id, next_look, failures, parked)
						VALUES ($1,'Item',$2,$3,now(),1,true)`, c.reg.Service, ns, uuid.New())
				}
			}
			st, err := c.LoopsStatus(ctx)
			if err != nil || st.Parked != 1000 || len(st.ParkedLoops) != 20 {
				b.Fatalf("backlog fixture: parked=%d sample=%d err=%v", st.Parked, len(st.ParkedLoops), err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := c.LoopsStatus(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestWorkflowW07LeaseInspectionAcrossRestart(t *testing.T) {
	for _, store := range w07Stores(t) {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ctx := t.Context()
			past := time.Now().UTC().Add(-time.Hour)
			ref := ChildRef{Aggregate: "Item", Namespace: "ns", ID: seedWorkflow(t, c, past)}
			wait := Wait{Name: "integration-report", Owner: "release-coordinator", Deadline: past.Add(2 * time.Hour)}
			if err := c.Wait(ctx, ref.Aggregate, ref.Namespace, ref.ID, wait); err != nil {
				t.Fatal(err)
			}
			checkClaim := func(kind, worker string) LoopDue {
				t.Helper()
				due, ok := w04Due(t, c, ref)
				if !ok || due.NextAction.Kind != kind || due.Worker != worker ||
					due.NextAction.Owner != wait.Owner || due.NextAction.Deadline == nil ||
					!due.NextAction.Deadline.Equal(wait.Deadline) {
					t.Fatalf("inspection: %+v exists=%t", due, ok)
				}
				return due
			}
			oldWorker := c.loopWorker
			c.reg.Aggregates[0].Look = func(context.Context) ([]Command, error) {
				due := checkClaim("finish_look", oldWorker)
				if !due.Leased || due.LeaseExpired || due.Ready || due.LeasedUntil == nil {
					t.Fatalf("live claim: %+v", due)
				}
				// Leave an expired claim in the store. Settlement still has
				// the original token and cannot erase the simulated loss.
				w04Exec(t, c, `UPDATE loom_loop_due
					SET leased_until=$1, lease_worker_until=$1 WHERE aggregate_id=$2`, past, ref.ID)
				return nil, nil
			}
			pollWorkflow(t, c, 1, 1)
			c = w04Reopen(t, c)
			due := checkClaim("reclaim_lease", oldWorker)
			if !due.LeaseExpired || due.Leased || !due.Ready || c.loopWorker == oldWorker {
				t.Fatalf("expired claim after restart: %+v", due)
			}
			c.reg.Aggregates[0].Look = func(context.Context) ([]Command, error) {
				checkClaim("finish_look", c.loopWorker)
				return nil, nil
			}
			pollWorkflow(t, c, 1, 1)
			due = checkClaim("await_wait", "")
			if due.LeaseExpired || due.Leased || due.Ready || due.LeasedUntil != nil || due.Failures != 0 {
				t.Fatalf("settled claim: %+v", due)
			}
		})
	}
}

func TestWorkflowW07LeaseRefreshKeepsWorker(t *testing.T) {
	for _, store := range w07Stores(t) {
		t.Run(store, func(t *testing.T) {
			for _, tc := range []struct {
				name         string
				workerOffset time.Duration
			}{
				{name: "matching worker"},
				{name: "stale worker", workerOffset: -time.Second},
			} {
				t.Run(tc.name, func(t *testing.T) {
					c := workflowClient(t, store)
					now := nowUTC().Truncate(time.Microsecond)
					id := seedWorkflow(t, c, now.Add(-time.Hour))
					ref := ChildRef{"Item", "ns", id}
					until := now.Add(10 * time.Second)
					wantWorker := c.loopWorker
					if tc.workerOffset != 0 {
						// An older runner can change the lease without updating the worker token.
						wantWorker = ""
					}
					w04Exec(t, c, `UPDATE loom_loop_due
						SET leased_until=$1, lease_worker_until=$2, lease_worker=$3 WHERE aggregate_id=$4`,
						until, until.Add(tc.workerOffset), c.loopWorker, id)
					seen := false
					c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
						due, ok := w04Due(t, c, ref)
						if !ok || !due.Leased || due.Worker != wantWorker || due.NextAction.Kind != "finish_look" ||
							due.LeasedUntil == nil || !due.LeasedUntil.After(until) {
							t.Fatalf("refreshed claim: %+v exists=%t", due, ok)
						}
						seen = true
						LookDone(ctx)
						return nil, nil
					}
					if err := c.look(t.Context(), dueLook{aggregate: ref.Aggregate, namespace: ref.Namespace, id: id, leaseTo: until}); err != nil || !seen {
						t.Fatalf("look refreshed=%t err=%v", seen, err)
					}
					if due, ok := w04Due(t, c, ref); ok {
						t.Fatalf("refreshed claim did not settle: %+v", due)
					}
				})
			}
		})
	}
}

func TestWorkflowW07ScopedBacklog(t *testing.T) {
	for _, store := range w07Stores(t) {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ctx := t.Context()
			past := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
			future := past.Add(2 * time.Hour)
			leased := seedWorkflow(t, c, past)
			expired := seedWorkflow(t, c, past.Add(time.Second))
			ready := seedWorkflow(t, c, past.Add(2*time.Second))
			failing := seedWorkflow(t, c, future)
			parked := seedWorkflow(t, c, future)
			w04Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, future, leased)
			w04Exec(t, c, `UPDATE loom_loop_due
				SET leased_until=$1, lease_worker='superseded', lease_worker_until=$2 WHERE aggregate_id=$3`,
				past, past.Add(-time.Second), expired)
			w04Exec(t, c, `UPDATE loom_loop_due SET failures=1 WHERE aggregate_id=$1`, failing)
			w04Exec(t, c, `UPDATE loom_loop_due SET failures=2, parked=true, waits='[{"name":"loom.looks-failing"}]'
				WHERE aggregate_id=$1`, parked)
			w04Exec(t, c, `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look,parked)
				VALUES ($1,'Item','other',$2,$3,true), ('foreign','Item','ns',$4,$3,true)`,
				c.reg.Service, ready, past.Add(-time.Hour), uuid.New())

			st, err := c.NamespaceLoopsStatus(ctx, "ns")
			if err != nil || st.Instances != 5 || st.Ready != 2 || st.Leased != 1 || st.ExpiredLeases != 1 ||
				st.Failing != 2 || st.Parked != 1 || len(st.ParkedLoops) != 1 || st.ParkedLoops[0].ID != parked ||
				st.OldestDue == nil || st.OldestDue.ID != leased || st.OldestReady == nil || st.OldestReady.ID != expired {
				t.Fatalf("scoped backlog: %+v err=%v", st, err)
			}
			act := st.ParkedLoops[0].NextAction
			if act.Kind != "review_park" || act.Wait != LoopParkedWait || act.Owner != "" || act.Deadline != nil {
				t.Fatalf("missing metadata: %+v", act)
			}
			for _, id := range []uuid.UUID{leased, expired} {
				due, ok, err := c.LoopDue(ctx, "Item", "ns", id)
				if err != nil || !ok || due.Worker != "" || due.LeasedUntil == nil {
					t.Fatalf("claimed by an older runner: %+v exists=%t err=%v", due, ok, err)
				}
			}
			other, ok, err := c.LoopDue(ctx, "Item", "other", ready)
			if err != nil || !ok || !other.Parked {
				t.Fatalf("same identifier in other namespace: %+v exists=%t err=%v", other, ok, err)
			}
			if _, ok, err := c.LoopDue(ctx, "Item", "ns", other.ID); err != nil || !ok {
				t.Fatalf("local copy missing: exists=%t err=%v", ok, err)
			}
			service, err := c.LoopsStatus(ctx)
			if err != nil || service.Instances != 6 || service.Parked != 2 ||
				service.OldestReady == nil || service.OldestReady.Namespace != "other" {
				t.Fatalf("service backlog: %+v err=%v", service, err)
			}
			empty, err := c.NamespaceLoopsStatus(ctx, "unknown")
			if err != nil || empty.Instances != 0 || empty.OldestDue != nil || empty.OldestReady != nil {
				t.Fatalf("empty namespace: %+v err=%v", empty, err)
			}
			for _, ns := range []string{"", "*"} {
				if _, err := c.NamespaceLoopsStatus(ctx, ns); err == nil {
					t.Fatalf("accepted unscoped request %q", ns)
				}
			}
		})
	}
}

func TestWorkflowW07ResumeRollback(t *testing.T) {
	for _, store := range w07Stores(t) {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			id := seedWorkflow(t, c, time.Now().Add(-time.Hour))
			c.loopFails = 1
			c.reg.Aggregates[0].Look = func(context.Context) ([]Command, error) { return nil, errors.New("report unavailable") }
			pollWorkflow(t, c, 1, 1)
			db := c.db
			fault := &w04FaultStore{Storage: db, match: func(q string, _ []any) bool {
				return strings.Contains(q, "SET parked=false, failures=0")
			}}
			c.db = fault
			err := c.EndWait(t.Context(), "Item", "ns", id, LoopParkedWait)
			c.db = db
			if err == nil || !fault.injected {
				t.Fatalf("resume did not roll back the injected failure: %v", err)
			}
			c = w04Reopen(t, c)
			due, ok, err := c.LoopDue(t.Context(), "Item", "ns", id)
			if err != nil || !ok || !due.Parked || due.Failures != 1 || due.NextAction.Owner != LoopParkedOwner {
				t.Fatalf("rollback lost hold: %+v exists=%t err=%v", due, ok, err)
			}
		})
	}
}

func TestWorkflowW07MigrateExistingLease(t *testing.T) {
	for _, store := range w07Stores(t) {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ctx := t.Context()
			past := time.Now().UTC().Add(-time.Hour)
			id := seedWorkflow(t, c, past)
			w04Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, past, id)
			paced := seedWorkflow(t, c, past)
			deadline := past.Truncate(time.Microsecond).Add(2 * time.Hour)
			raw, err := json.Marshal(HandoffContention{Attempts: 1, Owner: LoopParkedOwner, Deadline: deadline})
			if err != nil {
				t.Fatal(err)
			}
			w04Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1, handoff_contention=$2 WHERE aggregate_id=$3`,
				deadline, raw, paced)
			w04Exec(t, c, `ALTER TABLE loom_loop_due DROP COLUMN lease_worker_until`)
			w04Exec(t, c, `ALTER TABLE loom_loop_due DROP COLUMN lease_worker`)
			w04Exec(t, c, `DROP INDEX loom_loop_due_namespace_next`)
			plan, err := c.MigrationPlan(ctx)
			if err != nil || plan.Status != "pending" {
				t.Fatalf("pre-upgrade plan: %+v err=%v", plan, err)
			}
			for range 2 {
				if err := c.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
			}
			plan, err = c.MigrationPlan(ctx)
			if err != nil || plan.Status != "current" {
				t.Fatalf("post-upgrade plan: %+v err=%v", plan, err)
			}
			due, ok, err := c.LoopDue(ctx, "Item", "ns", id)
			if err != nil || !ok || !due.Ready || !due.LeaseExpired || due.Worker != "" || due.NextAction.Kind != "reclaim_lease" {
				t.Fatalf("upgraded lease: %+v exists=%t err=%v", due, ok, err)
			}
			due, ok, err = c.LoopDue(ctx, "Item", "ns", paced)
			if err != nil || !ok || due.Ready || due.Leased || due.LeaseExpired || due.Worker != "" ||
				due.NextAction.Kind != "retry_handoff" || due.NextAction.Deadline == nil || !due.NextAction.Deadline.Equal(deadline) {
				t.Fatalf("upgraded W06 pacing: %+v exists=%t err=%v", due, ok, err)
			}
		})
	}
}

func TestWorkflowW07ResumeDuringLease(t *testing.T) {
	for _, store := range w07Stores(t) {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ctx := t.Context()
			id := seedWorkflow(t, c, time.Now().Add(-time.Hour))
			held := Wait{Name: "integration-report", Owner: "release-coordinator", Deadline: time.Now().UTC().Add(time.Hour)}
			if err := c.Wait(ctx, "Item", "ns", id, held); err != nil {
				t.Fatal(err)
			}
			c.loopFails = 1
			def := c.reg.Aggregates[0]
			def.Look = func(context.Context) ([]Command, error) { return nil, errors.New("report unavailable") }
			pollWorkflow(t, c, 1, 1)
			w04Exec(t, c, `UPDATE loom_loop_due SET next_look=now() WHERE aggregate_id=$1`, id)
			def.Look = func(ctx context.Context) ([]Command, error) {
				if err := c.EndWait(ctx, "Item", "ns", id, LoopParkedWait); err != nil {
					t.Fatal(err)
				}
				due, ok, err := c.LoopDue(ctx, "Item", "ns", id)
				if err != nil || !ok || due.Parked || due.Failures != 0 || !due.Leased || due.Ready ||
					due.Worker != c.loopWorker || !sameWaits(due.Waits, []Wait{held}) {
					t.Fatalf("resume changed a live lease or other waits: %+v exists=%t err=%v", due, ok, err)
				}
				pollWorkflow(t, c, 1, 0)
				return nil, nil
			}
			pollWorkflow(t, c, 1, 1)
			c = w04Reopen(t, c)
			def.Look = func(ctx context.Context) ([]Command, error) {
				if !LookingAt(ctx).Woken {
					t.Fatal("resume during the earlier claim did not leave a durable wake")
				}
				return nil, nil
			}
			pollWorkflow(t, c, 1, 1)
			pollWorkflow(t, c, 1, 0)
		})
	}
}

func BenchmarkWorkflowW07ClaimBatch(b *testing.B) {
	for _, store := range w07Stores(b) {
		b.Run(store, func(b *testing.B) {
			c := workflowClient(b, store)
			c.log = slog.New(slog.DiscardHandler)
			ctx := b.Context()
			for range loopBatch {
				seedWorkflow(b, c, time.Now().Add(-time.Hour))
			}
			calls := 0
			c.reg.Aggregates[0].Look = func(context.Context) ([]Command, error) {
				calls++
				return nil, nil
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET next_look=now() WHERE service=$1`, c.reg.Service); err != nil {
					b.Fatal(err)
				}
				pollWorkflow(b, c, loopBatch, loopBatch)
			}
			if calls != loopBatch*b.N {
				b.Fatalf("executed %d looks, want %d", calls, loopBatch*b.N)
			}
			b.ReportMetric(float64(calls)/b.Elapsed().Seconds(), "looks/s")
		})
	}
}
