package loom

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestWorkflowG05HistoryCommitsWithRun(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		plan := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 2, Owner: "build-ops"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return g02Look(ctx, plan, opts, nil)
		}
		pollWorkflow(t, c, 1, 1)
		g02Report(t, c, ref, "check-000", 1, g02Result, true, nil)
		c = g03Restart(t, c)
		var count int
		err := c.db.QueryRow(t.Context(), `SELECT count(*) FROM loom_operation_history
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5`,
			c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, plan.ID).Scan(&count)
		if err != nil || count != 2 {
			t.Fatalf("durable history after dispatch, finish and restart: rows=%d err=%v, want 2 rows", count, err)
		}
	})
}

func TestWorkflowG05ConcurrentCompletionReplay(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		plan := g02Plan(6, w08StoreTime(t, c).Add(time.Hour))
		plan.Groups[0].Children[0].Heading = "Compile"
		plan.Groups[1].Children[0].Heading = "Compatibility"
		plan.Groups[1].Children[1].DependsOn = []string{"check-001"}
		plan.Groups[1].Children[2].Requirement = OperationAdvisory
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 6, MaxAttempts: 2, Owner: "build-ops"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return g02Look(ctx, plan, opts, nil)
		}
		pollWorkflow(t, c, 1, 1)
		view := g05Parity(t, c, ref)
		build, quality := view.Groups[0], view.Groups[1]
		if !view.HistoryComplete || view.Revision != 1 || view.Verdict != OperationPending ||
			build.Heading != "Build" || build.Children[0].Heading != "Compile" ||
			quality.Heading != "Quality" || !slices.Equal(quality.Children[1].WaitingOn, []string{"check-001"}) {
			t.Fatalf("initial grouped progress: %+v", view)
		}
		// All three Build checks started in parallel in one transaction.
		observed := view.StartedAt.Add(10 * time.Second)
		for _, timing := range []OperationWallTime{view.OperationWallTime, build.OperationWallTime, build.Children[0].Attempts[0].OperationWallTime} {
			if elapsed, ok := timing.ElapsedAt(observed); !ok || elapsed != 10*time.Second {
				t.Fatalf("parallel wall time=%s known=%t, want 10s", elapsed, ok)
			}
		}

		distinct := OperationFinish{Failure: &WorkflowFailure{
			Class: FailureInfrastructure, Code: "cold_worker", Remedy: "retry build",
			RetryAt: w08StoreTime(t, c).Add(-time.Minute),
		}}
		g05FinishTogether(t, c, ref, []g05Finish{
			{"check-000", 1, distinct, "artifact:compile-log-1"},
			{"check-001", 1, OperationFinish{SkipReason: "missing compatibility fixture"}, "artifact:fixture-report"},
			{"check-002", 1, g02Result, "artifact:unit-report"},
		})
		view = g05Parity(t, c, ref)
		if view.Revision != 4 || view.Verdict != OperationBlocked || view.Joined || view.Groups[1].Settled ||
			view.Groups[0].Children[0].Status != OperationRetryWait ||
			view.Groups[0].Children[0].Attempts[0].Status != OperationFailed ||
			view.Groups[1].Children[0].Reason != "missing compatibility fixture" || !view.Groups[1].Children[0].Blocking ||
			view.Groups[1].Children[2].Status != OperationRunning {
			t.Fatalf("blocked with siblings in flight and retry pending: %+v", view)
		}
		c = g03Restart(t, c)
		plan.Groups[0].Heading = "Tomorrow's build heading"
		g05PollCompletionWake(t, c, ref)
		view = g05Parity(t, c, ref)
		retry := view.Groups[0].Children[0]
		dependent := view.Groups[1].Children[1]
		if view.Groups[0].Heading != "Build" || retry.Attempt != 2 || retry.Status != OperationRunning ||
			len(retry.Attempts) != 2 || retry.Attempts[0].Reason != "cold_worker" ||
			!slices.Equal(retry.Attempts[0].Evidence, []string{"artifact:compile-log-1"}) ||
			dependent.Reason != "dependency_failed" || !dependent.Blocking || dependent.Attempt != 0 || len(dependent.Attempts) != 0 {
			t.Fatalf("restarted retry, frozen heading or dependency disposition: retry=%+v dependent=%+v", retry, dependent)
		}
		if ok, err := c.FinishOperationChildWithEvidence(t.Context(), ref, "A", "check-000", 1, g02Result, []string{"artifact:conflicting-replay"}); ok || err != nil {
			t.Fatalf("prior attempt replay: accepted=%t err=%v", ok, err)
		}
		g05FinishTogether(t, c, ref, []g05Finish{
			{"check-000", 2, g02Result, "artifact:compile-report"},
			{"check-004", 1, g02Result, "artifact:build-report"},
			{"check-005", 1, g03Failure, "artifact:benchmark-log"},
		})
		c = g03Restart(t, c)
		g05PollCompletionWake(t, c, ref)
		g01Due(t, c, ref)
		pollWorkflow(t, c, 1, 1)
		if _, active := w04Due(t, c, ref); active {
			t.Fatal("joined parent should have retired")
		}
		view = g05Parity(t, c, ref)
		if view.Revision != 9 || view.Verdict != OperationBlocked || !view.Joined ||
			view.Groups[0].Verdict != OperationPassed || !view.Groups[0].Settled ||
			view.Groups[1].Verdict != OperationBlocked || !view.Groups[1].Settled ||
			!slices.Equal(view.Groups[0].Children[0].Attempts[1].Evidence, []string{"artifact:compile-report"}) {
			t.Fatalf("final group view: %+v", view)
		}
		if elapsed, ok := view.ElapsedAt(observed.Add(time.Hour)); !ok || elapsed != max(0, view.EndedAt.Sub(view.StartedAt)) || view.EndedAt.IsZero() {
			t.Fatalf("joined duration changed with observation time: %+v elapsed=%s known=%t", view.OperationWallTime, elapsed, ok)
		}

		other := ref
		other.Namespace = "other"
		for _, read := range []func(context.Context, ChildRef, string) (OperationView, bool, error){c.OperationView, c.RebuildOperationView} {
			if _, found, err := read(t.Context(), other, "A"); err != nil || found {
				t.Fatalf("cross-namespace read: found=%t err=%v", found, err)
			}
			if _, found, err := read(t.Context(), ref, "B"); err != nil || found {
				t.Fatalf("different operation read: found=%t err=%v", found, err)
			}
		}

		// Removing the derived run leaves enough durable input for replay.
		w05Exec(t, c, `DELETE FROM loom_operation_runs WHERE service=$1 AND aggregate_id=$2`, c.reg.Service, ref.ID)
		if _, found, err := c.OperationView(t.Context(), ref, "A"); err != nil || found {
			t.Fatalf("live view after run deletion: found=%t err=%v", found, err)
		}
		replay, found, err := c.RebuildOperationView(t.Context(), ref, "A")
		if err != nil || !found || !reflect.DeepEqual(replay, view) {
			t.Fatalf("rebuild without snapshot: found=%t err=%v view=%+v", found, err, replay)
		}
		w05Exec(t, c, `DELETE FROM loom_operation_history WHERE service=$1 AND aggregate_id=$2 AND revision=2`, c.reg.Service, ref.ID)
		if _, found, err := c.RebuildOperationView(t.Context(), ref, "A"); err == nil || found || !strings.Contains(err.Error(), "missing operation history") {
			t.Fatalf("history gap should fail the rebuild: found=%t err=%v", found, err)
		}
	})
}

func TestWorkflowG05CompletionWakeAfterClockStep(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		plan := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 1, Owner: "build-ops"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return g02Look(ctx, plan, opts, nil)
		}
		pollWorkflow(t, c, 1, 1)
		beforeWake := w08StoreTime(t, c).Add(-time.Minute)
		g02Report(t, c, ref, "check-000", 1, g02Result, true, nil)
		g02Report(t, c, ref, "check-001", 1, g02Result, true, nil)
		c = g03Restart(t, c)

		// The first claim sees a clock before the committed wake. Subsequent
		// claims use the live store clock and the same untouched due row.
		clock := &g05ClaimClock{Storage: c.db, first: beforeWake}
		g02SetStorage(t, c, clock)
		g05PollCompletionWake(t, c, ref)
		if !clock.used {
			t.Fatal("first claim did not use the earlier clock")
		}
		if view := g05Parity(t, c, ref); !view.Joined || view.Verdict != OperationPassed || view.Revision != 4 {
			t.Fatalf("restarted operation did not join after its completion wake: %+v", view)
		}
	})
}

type g05ClaimClock struct {
	Storage
	first time.Time
	used  bool
}

func (s *g05ClaimClock) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	if !s.used && strings.Contains(q, "next_look <= now()") {
		s.used = true
		q = strings.Replace(q, "next_look <= now()", fmt.Sprintf("next_look <= $%d::timestamptz", len(args)+1), 1)
		args = append(args, s.first)
	}
	return s.Storage.Query(ctx, q, args...)
}

func g05PollCompletionWake(t testing.TB, c *Client, ref ChildRef) {
	t.Helper()
	ctx := t.Context()
	var next time.Time
	var outside, lease *time.Time
	var version int64
	err := c.db.QueryRow(ctx, `SELECT next_look, outside_at, leased_until, wake_version
		FROM loom_loop_due WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
		c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID).Scan(&next, &outside, &lease, &version)
	if err != nil {
		t.Fatalf("read durable completion wake: %v", err)
	}
	// A completion stamps outside_at and a wake version. It leaves event_at
	// alone. Require a recorded immediate wake before allowing any extra poll.
	if version == 0 || lease != nil || outside == nil || next.After(outside.Add(time.Millisecond)) {
		t.Fatalf("expected an unleased immediate completion wake: version=%d next=%s outside=%v lease=%v", version, next, outside, lease)
	}

	until := time.Now().Add(2 * time.Second)
	n, err := c.lookDue(ctx, 1)
	for n == 0 && err == nil && time.Now().Before(until) {
		// The store clock may briefly be behind the persisted wake. Leave the
		// due row alone and let the real claim observe it on a subsequent poll.
		time.Sleep(10 * time.Millisecond)
		n, err = c.lookDue(ctx, 1)
	}
	if err != nil || n != 1 {
		t.Fatalf("poll completion wake: claimed %d, want 1, err=%v (version=%d next=%s outside=%s)",
			n, err, version, next, outside)
	}
}

type g05Finish struct {
	child    string
	attempt  int
	report   OperationFinish
	evidence string
}

func g05FinishTogether(t *testing.T, c *Client, ref ChildRef, finishes []g05Finish) {
	t.Helper()
	start := make(chan struct{})
	var tasks sync.WaitGroup
	for _, finish := range finishes {
		tasks.Go(func() {
			<-start
			ok, err := c.FinishOperationChildWithEvidence(t.Context(), ref, "A", finish.child, finish.attempt, finish.report, []string{finish.evidence})
			if err != nil || !ok {
				t.Errorf("finish %s/%d: accepted=%t err=%v", finish.child, finish.attempt, ok, err)
			}
		})
	}
	tasks.Go(func() {
		<-start
		for range len(finishes) + 1 {
			if _, ok, err := c.OperationView(t.Context(), ref, "A"); err != nil || !ok {
				t.Errorf("read during completions: found=%t err=%v", ok, err)
			}
		}
	})
	close(start)
	tasks.Wait()
}

func g05Parity(t testing.TB, c *Client, ref ChildRef) OperationView {
	t.Helper()
	live, ok, err := c.OperationView(t.Context(), ref, "A")
	if err != nil || !ok {
		t.Fatalf("live operation view: found=%t err=%v", ok, err)
	}
	replay, ok, err := c.RebuildOperationView(t.Context(), ref, "A")
	if err != nil || !ok || !reflect.DeepEqual(live, replay) {
		t.Fatalf("rebuild differs at live revision %d: found=%t err=%v replay=%+v", live.Revision, ok, err, replay)
	}
	outcome, ok, err := c.OperationOutcome(t.Context(), ref, "A")
	if err != nil || !ok || live.Verdict != outcome.Verdict || len(live.Groups) != len(outcome.Groups) {
		t.Fatalf("view and outcome disagree: view=%+v outcome=%+v found=%t err=%v", live, outcome, ok, err)
	}
	for i, group := range live.Groups {
		if group.OperationGroupOutcome != outcome.Groups[i] {
			t.Fatalf("group %s and outcome disagree: group=%+v outcome=%+v", group.ID, group, outcome.Groups[i])
		}
	}
	return live
}

func TestWorkflowG05HistoryRollbackAndLostAcknowledgement(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		plan := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 1, Owner: "build-ops"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return g02Look(ctx, plan, opts, nil)
		}
		db := c.db
		fault := &w04FaultStore{Storage: db, match: func(q string, _ []any) bool {
			return strings.Contains(q, "UPDATE loom_loop_due SET looked_at=")
		}}
		g02SetStorage(t, c, fault)
		pollWorkflow(t, c, 1, 1)
		g02SetStorage(t, c, db)
		if !fault.injected {
			t.Fatal("failed to interrupt settlement after history write")
		}
		c = g03Restart(t, c)
		if _, found, err := c.RebuildOperationView(t.Context(), ref, "A"); err != nil || found {
			t.Fatalf("rolled back initial history survived: found=%t err=%v", found, err)
		}
		g01Due(t, c, ref)
		pollWorkflow(t, c, 1, 1)
		initial := g05Parity(t, c, ref)
		if _, err := c.FinishOperationChildWithEvidence(t.Context(), ref, "A", "check-000", 1, g02Result, []string{" "}); err == nil {
			t.Fatal("blank evidence reference was accepted")
		}
		for _, loseAck := range []bool{false, true} {
			db := c.db
			fault = &w04FaultStore{Storage: db, loseAck: loseAck, match: func(q string, _ []any) bool {
				return strings.Contains(q, "SET wake_version=wake_version+1")
			}}
			g02SetStorage(t, c, fault)
			ok, err := c.FinishOperationChildWithEvidence(t.Context(), ref, "A", "check-000", 1, g02Result, []string{"artifact:first-report"})
			g02SetStorage(t, c, db)
			if ok || err == nil || !fault.injected {
				t.Fatalf("finish fault: lost_ack=%t accepted=%t err=%v injected=%t", loseAck, ok, err, fault.injected)
			}
			c = g03Restart(t, c)
			view := g05Parity(t, c, ref)
			if !loseAck && !reflect.DeepEqual(initial, view) {
				t.Fatalf("rolled back finish left progress: %+v", view)
			}
			if loseAck && (view.Revision != initial.Revision+1 ||
				!slices.Equal(view.Groups[0].Children[0].Attempts[0].Evidence, []string{"artifact:first-report"})) {
				t.Fatalf("committed finish lost after acknowledgement failure: %+v", view)
			}
		}
		if ok, err := c.FinishOperationChildWithEvidence(t.Context(), ref, "A", "check-000", 1, g02Result, []string{"artifact:duplicate"}); ok || err != nil {
			t.Fatalf("finish replay after restart: accepted=%t err=%v", ok, err)
		}
		if view := g05Parity(t, c, ref); view.Revision != 2 ||
			!slices.Equal(view.Groups[0].Children[0].Attempts[0].Evidence, []string{"artifact:first-report"}) {
			t.Fatalf("replay changed committed history: %+v", view)
		}
	})
}

func TestWorkflowG05LegacyMigration(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		plan := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 1, Owner: "build-ops"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return g02Look(ctx, plan, opts, nil)
		}
		pollWorkflow(t, c, 1, 1)
		g02Report(t, c, ref, "check-000", 1, g02Result, true, nil)

		// The existing state on disk is also what a pre-history writer stores.
		w05Exec(t, c, `DROP TABLE loom_operation_history`)
		migration, err := c.MigrationPlan(t.Context())
		if err != nil || !slices.ContainsFunc(migration.Changes, func(change MigrationChange) bool {
			return change.Object == "loom_operation_history" && change.Action == "create_table"
		}) {
			t.Fatalf("missing migration plan: changes=%v err=%v", migration.Changes, err)
		}
		for range 2 {
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if migration, err := c.MigrationPlan(t.Context()); err != nil || migration.Status != "current" {
			t.Fatalf("migration did not converge: %+v err=%v", migration, err)
		}
		view := g05Parity(t, c, ref)
		if view.HistoryComplete || view.Revision != 2 || view.Groups[0].Children[0].Status != OperationSucceeded ||
			view.Groups[1].Children[0].Status != OperationRunning {
			t.Fatalf("migration lost the legacy run state: %+v", view)
		}
		if _, ok := view.ElapsedAt(w08StoreTime(t, c)); ok {
			t.Fatal("migration invented a start time")
		}

		c = g03Restart(t, c)
		ok, err := c.FinishOperationChildWithEvidence(t.Context(), ref, "A", "check-001", 1, g02Result, []string{"artifact:new-report"})
		if err != nil || !ok {
			t.Fatalf("finish after upgrade: accepted=%t err=%v", ok, err)
		}
		g05PollCompletionWake(t, c, ref)
		view = g05Parity(t, c, ref)
		attempt := view.Groups[1].Children[0].Attempts[0]
		if view.HistoryComplete || view.Revision != 4 || !view.Joined || view.Verdict != OperationPassed ||
			!attempt.StartedAt.IsZero() || attempt.EndedAt.IsZero() ||
			!slices.Equal(attempt.Evidence, []string{"artifact:new-report"}) {
			t.Fatalf("post-upgrade progress: view=%+v attempt=%+v", view, attempt)
		}
	})
}

func TestWorkflowG05CloseDispositions(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, tc := range []struct {
			close  OperationClose
			status OperationChildStatus
			reason string
		}{
			{OperationClose{Mode: OperationCloseCancel}, OperationCancelled, "parent_cancel"},
			{OperationClose{Mode: OperationCloseTransfer, Owner: "recovery-ops"}, OperationTransferred, "parent_transfer"},
		} {
			t.Run(string(tc.close.Mode), func(t *testing.T) {
				c := g02Client(t, store)
				ref := g02Seed(t, c)
				plan := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
				opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 2, Owner: "build-ops"}}
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
					return g02Look(ctx, plan, opts, nil)
				}
				pollWorkflow(t, c, 1, 1)
				failure := WorkflowFailure{
					Class: FailureInfrastructure, Code: "retry_later", Remedy: "retry build",
					RetryAt: w08StoreTime(t, c).Add(5 * time.Minute),
				}
				if accepted, err := c.FinishOperationChildWithEvidence(t.Context(), ref, "A", "check-000", 1,
					OperationFinish{Failure: &failure}, []string{"artifact:failure"}); !accepted || err != nil {
					t.Fatalf("report before closure: accepted=%t err=%v", accepted, err)
				}
				before := g05Parity(t, c, ref)
				c = g03Restart(t, c)
				opts.Close = &tc.close
				g05PollCompletionWake(t, c, ref)
				after := g05Parity(t, c, ref)
				retry, running := after.Groups[0].Children[0], after.Groups[1].Children[0]
				if !after.Joined || after.Verdict != OperationBlocked || after.Close == nil ||
					*after.Close != tc.close || retry.Status != tc.status || running.Status != tc.status ||
					retry.Reason != tc.reason || running.Reason != tc.reason ||
					!reflect.DeepEqual(before.Groups[0].Children[0].Attempts, retry.Attempts) ||
					running.Attempts[0].Status != tc.status || running.Attempts[0].Reason != tc.reason ||
					running.Attempts[0].EndedAt.IsZero() {
					t.Fatalf("closure changed earlier attempts or left one running: %+v", after)
				}
			})
		}
	})
}

func BenchmarkWorkflowG05GroupedRead(b *testing.B) {
	stores := []string{"sqlite", "postgres"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = []string{"sqlite"}
	}
	for _, store := range stores {
		for _, size := range []int{5, 20, 100} {
			b.Run(fmt.Sprintf("%s/%d", store, size), func(b *testing.B) {
				c := g02Client(b, store)
				ref := g02Seed(b, c)
				plan := g02Plan(size, nowUTC().Add(time.Hour))
				opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: size, MaxAttempts: 1, Owner: "build-ops"}}
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
					return g02Look(ctx, plan, opts, nil)
				}
				pollWorkflow(b, c, 1, 1)
				for _, child := range g02Read(b, c, ref).Children {
					g02Report(b, c, ref, child.ID, 1, g02Result, true, nil)
				}
				g05PollCompletionWake(b, c, ref)
				g05Parity(b, c, ref)
				b.ReportAllocs()
				for b.Loop() {
					view, found, err := c.OperationView(b.Context(), ref, "A")
					if err != nil || !found || !view.Joined {
						b.Fatalf("read: found=%t joined=%t err=%v", found, view.Joined, err)
					}
				}
			})
		}
	}
}
