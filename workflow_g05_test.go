package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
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

func TestWorkflowG05InterventionReplay(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref, plan := g06Setup(t, store, 2, 2, 2)
		ctx := t.Context()
		const primary, sibling = "check-000", "check-001"
		initial := g05Parity(t, c, ref)
		pause := g06Intervene(t, c, ref, primary, OperationPauseChild)
		paused := g05Parity(t, c, ref)
		runningPaused := paused.Groups[0].Children[0]
		if paused.Revision != pause.Version || !paused.HistoryComplete || runningPaused.Status != OperationRunning ||
			runningPaused.Control != OperationChildPaused || runningPaused.LastProgressAt.Before(pause.At) ||
			!reflect.DeepEqual(runningPaused.Attempts, initial.Groups[0].Children[0].Attempts) {
			t.Fatalf("paused dispatch at revision %d: %+v", pause.Version, paused)
		}
		if _, err := c.InterveneOperationChild(ctx, ref, plan.ID, primary, g06Request(OperationResumeChild, initial.Revision)); !errors.Is(err, ErrOperationVersionConflict) {
			t.Fatalf("stale resume: %v", err)
		}
		if view := g05Parity(t, c, ref); !reflect.DeepEqual(paused, view) {
			t.Fatalf("stale resume changed the grouped view: %+v", view)
		}

		failedEvidence := []string{"artifact:failed-build"}
		if ok, err := c.FinishOperationChildWithEvidence(ctx, ref, plan.ID, primary, 1, g03Failure, failedEvidence); !ok || err != nil {
			t.Fatalf("finish while paused: accepted=%t err=%v", ok, err)
		}
		failed := g05Parity(t, c, ref)
		failure := failed.Groups[0].Children[0]
		if !failure.Blocking || failure.Control != "" || failure.EndedAt.IsZero() || failed.Verdict != OperationBlocked ||
			len(failure.Attempts) != 1 || !slices.Equal(failure.Attempts[0].Evidence, failedEvidence) {
			t.Fatalf("failed attempt: %+v", failure)
		}
		retry := g06Intervene(t, c, ref, primary, OperationRetryChild)
		retried := g05Parity(t, c, ref)
		queued := retried.Groups[0].Children[0]
		if retried.Revision != retry.Version || retried.Verdict != OperationPending || queued.Status != OperationQueued ||
			queued.Blocking || !queued.EndedAt.IsZero() || !queued.StartedAt.Equal(failure.StartedAt) ||
			!reflect.DeepEqual(queued.Attempts, failure.Attempts) {
			t.Fatalf("retry must reopen wall time and retain failed attempt: %+v", queued)
		}

		hold := g06Intervene(t, c, ref, primary, OperationPauseChild)
		c = g03Restart(t, c)
		g05PollCompletionWake(t, c, ref)
		held := g05Parity(t, c, ref)
		if child := held.Groups[0].Children[0]; held.Revision != hold.Version || child.Status != OperationQueued ||
			child.Control != OperationChildPaused || !reflect.DeepEqual(child.Attempts, failure.Attempts) {
			t.Fatalf("held retry dispatched across restart: %+v", held)
		}
		resume := g06Intervene(t, c, ref, primary, OperationResumeChild)
		if view := g05Parity(t, c, ref); view.Revision != resume.Version || view.Groups[0].Children[0].Control != "" {
			t.Fatalf("resume did not clear the grouped pause: %+v", view)
		}
		g05PollCompletionWake(t, c, ref)
		running := g05Parity(t, c, ref)
		if child := running.Groups[0].Children[0]; running.Revision != resume.Version+1 ||
			child.Status != OperationRunning || len(child.Attempts) != 2 || child.Attempts[1].Number != 2 ||
			!reflect.DeepEqual(child.Attempts[0], failure.Attempts[0]) || !child.EndedAt.IsZero() {
			t.Fatalf("resumed retry: %+v", running)
		}

		db := c.db
		fault := &w04FaultStore{Storage: db, match: func(q string, _ []any) bool {
			return strings.Contains(q, "INSERT INTO loom_operation_interventions")
		}}
		g02SetStorage(t, c, fault)
		_, err := c.InterveneOperationChild(ctx, ref, plan.ID, sibling, g06Request(OperationCancelChild, running.Revision))
		g02SetStorage(t, c, db)
		if err == nil || !fault.injected {
			t.Fatalf("interrupt cancellation after history write: injected=%t err=%v", fault.injected, err)
		}
		c = g03Restart(t, c)
		if view := g05Parity(t, c, ref); !reflect.DeepEqual(view, running) {
			t.Fatalf("failed audit write left a run or history change: %+v", view)
		}
		cancel := g06Intervene(t, c, ref, sibling, OperationCancelChild)
		cancelled := g05Parity(t, c, ref)
		stopped := cancelled.Groups[1].Children[0]
		if cancelled.Revision != cancel.Version || !stopped.Blocking || stopped.Reason != "operator_cancel" || stopped.Control != OperationChildStopPending ||
			len(stopped.Attempts) != 1 || stopped.Attempts[0].Status != OperationCancelled {
			t.Fatalf("cancelled sibling: %+v", cancelled)
		}
		c = g03Restart(t, c)
		g05PollCompletionWake(t, c, ref)
		settled := g05Parity(t, c, ref)
		if child := settled.Groups[1].Children[0]; settled.Revision != cancel.Version+1 ||
			child.Control != "" || !reflect.DeepEqual(child.Attempts, stopped.Attempts) || !child.EndedAt.Equal(stopped.EndedAt) {
			t.Fatalf("stop settlement changed the cancelled attempt: %+v", settled)
		}
		g02Report(t, c, ref, primary, 2, g02Result, true, nil)
		g05PollCompletionWake(t, c, ref)
		final := g05Parity(t, c, ref)
		if final.Revision != cancel.Version+3 || !final.Joined || !final.HistoryComplete || final.Verdict != OperationBlocked {
			t.Fatalf("final grouped view after operator actions: %+v", final)
		}
		audit := g06Audit(t, c, ref, 0, 10)
		if !reflect.DeepEqual(audit, []OperationInterventionRecord{pause, retry, hold, resume, cancel}) {
			t.Fatalf("audit of accepted actions after restart and join: %+v", audit)
		}
		if actions, joins := g02Actions(t, c, ref); len(actions) != 4 || actions[3].Kind != OperationStopAttempt || joins != 1 {
			t.Fatalf("operator stop and join must each commit once: actions=%+v joins=%d", actions, joins)
		}
		w05Exec(t, c, `DELETE FROM loom_operation_runs WHERE service=$1 AND aggregate_id=$2`, c.reg.Service, ref.ID)
		if replay, found, err := c.RebuildOperationView(ctx, ref, plan.ID); !found || err != nil || !reflect.DeepEqual(replay, final) {
			t.Fatalf("rebuild after interventions without run snapshot: found=%t err=%v view=%+v", found, err, replay)
		}
	})
}

func TestWorkflowG05CancelBeforeTimeoutAfterClaimClockStep(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref, plan := g06Setup(t, store, 2, 1, 2)
		const child = "check-000"
		db := c.db
		deadlineClock := g06DeadlineStore{g02FinishClock{Storage: db, at: plan.Deadline.Add(-time.Microsecond)}, store == "sqlite"}
		g02SetStorage(t, c, deadlineClock)
		cancel := g06Intervene(t, c, ref, child, OperationCancelChild)
		g02SetStorage(t, c, db)
		c = g03Restart(t, c)
		before := g05Parity(t, c, ref)
		cancelled := before.Groups[0].Children[0]
		if before.Revision != cancel.Version || before.Joined || before.Verdict != OperationBlocked ||
			cancelled.Status != OperationCancelled || cancelled.Control != OperationChildStopPending ||
			cancelled.Reason != "operator_cancel" || before.Groups[1].Children[0].Status != OperationQueued {
			t.Fatalf("grouped cancellation before the deadline: %+v", before)
		}

		// The claim sees a clock earlier than the test's scheduling write.
		// The deadline turn and lease checks use their existing clocks.
		db = c.db
		clock := &g05ClaimClock{Storage: db, first: nowUTC().Add(-10 * time.Second)}
		g02SetStorage(t, c, clock)
		g02TurnAt(t, c, ref, plan.Deadline)
		g02SetStorage(t, c, db)
		if !clock.used {
			t.Fatal("the deadline claim did not observe the earlier clock")
		}
		c = g03Restart(t, c)
		g02Report(t, c, ref, child, 1, g02Result, false, ErrOperationAttemptInactive)
		after := g05Parity(t, c, ref)
		stopped, expired := after.Groups[0].Children[0], after.Groups[1].Children[0]
		if after.Revision != cancel.Version+1 || !after.HistoryComplete || !after.Joined || after.Verdict != OperationBlocked ||
			stopped.Status != cancelled.Status || stopped.Reason != cancelled.Reason || stopped.Control != "" ||
			!reflect.DeepEqual(stopped.Attempts, cancelled.Attempts) ||
			expired.Status != OperationFailed || expired.Reason != "child_deadline" {
			t.Fatalf("grouped cancellation after the deadline: %+v", after)
		}
		if actions, joins := g02Actions(t, c, ref); len(actions) != 2 || joins != 1 ||
			actions[1].Kind != OperationStopAttempt || actions[1].Reason != "operator_cancel" {
			t.Fatalf("deadline settlement: actions=%+v joins=%d", actions, joins)
		}
		if audit := g06Audit(t, c, ref, 0, 10); !reflect.DeepEqual(audit, []OperationInterventionRecord{cancel}) {
			t.Fatalf("deadline settlement changed the audit: %+v", audit)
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
		c, ref, beforeWake := g05CompletionWakeAfterRestart(t, store)

		// The first claim and diagnostic see a clock before the committed
		// wake. The retry uses the live clock and the untouched due row.
		clock := &g05ClaimClock{Storage: c.db, first: beforeWake, simulateFutureWake: true}
		g02SetStorage(t, c, clock)
		g05PollCompletionWake(t, c, ref)
		if !clock.used || !clock.diagnosed {
			t.Fatal("first claim and diagnostic did not observe the earlier clock")
		}
		if view := g05Parity(t, c, ref); !view.Joined || view.Verdict != OperationPassed || view.Revision != 4 {
			t.Fatalf("restarted operation did not join after its completion wake: %+v", view)
		}
	})
}

func TestWorkflowG05ForcedLookAfterClockStep(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		looks := 0
		c.reg.Aggregates[0].Look = func(context.Context) ([]Command, error) {
			looks++
			return nil, nil
		}
		g01Due(t, c, ref)
		clock := &g05ClaimClock{Storage: c.db, first: w08StoreTime(t, c).Add(-10 * time.Second)}
		g02SetStorage(t, c, clock)
		n, err := c.lookDue(t.Context(), 1)
		if n != 1 || err != nil || looks != 1 || !clock.used {
			t.Fatalf("forced look after clock step: claimed=%d looks=%d used clock=%t err=%v", n, looks, clock.used, err)
		}
	})
}

func TestWorkflowG05CompletionWakeClockCatchesUpDuringClaim(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref, beforeWake := g05CompletionWakeAfterRestart(t, store)
		// The clock is behind before and during the first claim. It has
		// already caught up when the missed claim is diagnosed.
		clock := &g05ClaimClock{Storage: c.db, first: beforeWake, simulateEarlyWakeCheck: true}
		g02SetStorage(t, c, clock)
		g05PollCompletionWake(t, c, ref)
		if !clock.used || !clock.checkedEarlyWake {
			t.Fatal("initial wake check and first claim did not observe the earlier clock")
		}
		if view := g05Parity(t, c, ref); !view.Joined || view.Verdict != OperationPassed || view.Revision != 4 {
			t.Fatalf("restarted operation did not join after its completion wake: %+v", view)
		}
		if _, joins := g02Actions(t, c, ref); joins != 1 {
			t.Fatalf("completion wake committed %d joins, want 1", joins)
		}
	})
}

func TestWorkflowG05CompletionWakeMissWithoutClockEvidence(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref, beforeWake := g05CompletionWakeAfterRestart(t, store)
		// Cause a first-claim miss while the diagnostic still sees the live
		// clock, with the wake already due.
		clock := &g05ClaimClock{Storage: c.db, first: beforeWake}
		g02SetStorage(t, c, clock)
		if err := g05ClaimCompletionWake(t, c, ref); err == nil || !strings.Contains(err.Error(), "claimed 0, want 1") {
			t.Fatalf("claim miss without a future wake must fail: err=%v", err)
		}
		if !clock.used {
			t.Fatal("first claim did not use the earlier clock")
		}
		if view := g05Parity(t, c, ref); view.Joined || view.Revision != 3 {
			t.Fatalf("miss retried the claim and joined the operation: %+v", view)
		}
		g05PollCompletionWake(t, c, ref)
		if view := g05Parity(t, c, ref); !view.Joined || view.Revision != 4 {
			t.Fatalf("next claim did not settle the operation: %+v", view)
		}
	})
}

func TestWorkflowG05PostgresTransactionClockDelaysCompletionWake(t *testing.T) {
	if os.Getenv("LOOM_TEST_STORE") != "sqlite" {
		t.Run("postgres", g05PostgresTransactionClockDelaysCompletionWake)
	}
}

func g05PostgresTransactionClockDelaysCompletionWake(t *testing.T) {
	ctx := t.Context()
	c := g02Client(t, "postgres")
	ref := g02Seed(t, c)
	plan := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
	opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 1, Owner: "build-ops"}}
	c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
		return g02Look(ctx, plan, opts, nil)
	}
	pollWorkflow(t, c, 1, 1)

	// Use a real PostgreSQL transaction with an earlier now(). Under
	// READ COMMITTED it sees both finishes, even though the claim clock
	// predates their committed wake. Run the actual claim SQL unchanged.
	tx, err := c.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	g02Report(t, c, ref, "check-000", 1, g02Result, true, nil)
	g02Report(t, c, ref, "check-001", 1, g02Result, true, nil)
	c = g03Restart(t, c)
	assertWake := func(observation string) {
		t.Helper()
		var txnAt, storeAt, next time.Time
		var lease *time.Time
		var version int64
		err := tx.QueryRow(ctx, `SELECT now(), clock_timestamp(), next_look, leased_until, wake_version
			FROM loom_loop_due WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
			c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID).Scan(&txnAt, &storeAt, &next, &lease, &version)
		if err != nil || !txnAt.Before(next) || next.After(storeAt) || lease != nil || version != 2 {
			t.Fatalf("expected both wakes after the transaction clock and due by the store clock: txn=%s next=%s store=%s lease=%v version=%d err=%v",
				txnAt, next, storeAt, lease, version, err)
		}
		t.Logf("%s: transaction clock=%s next=%s store clock=%s wake version=%d",
			observation, txnAt, next, storeAt, version)
	}
	assertWake("before the claim")
	db := c.db
	g02SetStorage(t, c, g05ClaimTx{Storage: db, queryTx: &pgTx{tx}})
	n, err := c.lookDue(ctx, 1)
	g02SetStorage(t, c, db)
	if n != 0 || err != nil {
		t.Fatalf("claim with earlier transaction clock: claimed=%d err=%v", n, err)
	}
	assertWake("after the claim missed")
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if view := g05Parity(t, c, ref); view.Joined || view.Revision != 3 {
		t.Fatalf("miss advanced the run: %+v", view)
	}

	pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if n, err := c.lookDue(pollCtx, 1); n != 1 || err != nil {
		t.Fatalf("next claim with a fresh transaction: claimed=%d err=%v", n, err)
	}
	if view := g05Parity(t, c, ref); !view.Joined || view.Verdict != OperationPassed || view.Revision != 4 {
		t.Fatalf("next claim did not settle both finishes: %+v", view)
	}
	g02Report(t, c, ref, "check-001", 1, g02Result, false, nil)
	g01Due(t, c, ref)
	pollWorkflow(t, c, 1, 1)
	pollWorkflow(t, c, 1, 0)
	if actions, joins := g02Actions(t, c, ref); len(actions) != 2 || joins != 1 {
		t.Fatalf("completion wake replayed work: actions=%v joins=%d", actions, joins)
	}
}

type g05ClaimTx struct {
	Storage
	queryTx Tx
}

func (s g05ClaimTx) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	return s.queryTx.Query(ctx, q, args...)
}

func g05CompletionWakeAfterRestart(t *testing.T, store string) (*Client, ChildRef, time.Time) {
	t.Helper()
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
	return g03Restart(t, c), ref, beforeWake
}

type g05ClaimClock struct {
	Storage
	first                  time.Time
	used                   bool
	simulateFutureWake     bool
	diagnosed              bool
	simulateEarlyWakeCheck bool
	checkedEarlyWake       bool
}

func (s *g05ClaimClock) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	if !s.used && strings.Contains(q, "next_look <= now()") {
		s.used = true
		q = strings.Replace(q, "next_look <= now()", fmt.Sprintf("next_look <= $%d::timestamptz", len(args)+1), 1)
		args = append(args, s.first)
	}
	return s.Storage.Query(ctx, q, args...)
}

func (s *g05ClaimClock) QueryRow(ctx context.Context, q string, args ...any) ScanRow {
	switch {
	case s.simulateEarlyWakeCheck && strings.Contains(q, "wake_version, next_look > clock_timestamp()"):
		s.checkedEarlyWake = true
	case s.simulateFutureWake && strings.Contains(q, "next_look > clock_timestamp() OR"):
		s.diagnosed = true
	default:
		return s.Storage.QueryRow(ctx, q, args...)
	}
	q = strings.ReplaceAll(q, "clock_timestamp()", fmt.Sprintf("$%d::timestamptz", len(args)+1))
	return s.Storage.QueryRow(ctx, q, append(args, s.first)...)
}

func g05PollCompletionWake(t testing.TB, c *Client, ref ChildRef) {
	t.Helper()
	if err := g05ClaimCompletionWake(t, c, ref); err != nil {
		t.Fatal(err)
	}
}

func g05ClaimCompletionWake(t testing.TB, c *Client, ref ChildRef) error {
	t.Helper()
	ctx := t.Context()
	var next time.Time
	var outside, lease *time.Time
	var version int64
	var futureBeforeClaim bool
	err := c.db.QueryRow(ctx, `SELECT next_look, outside_at, leased_until, wake_version, next_look > clock_timestamp()
		FROM loom_loop_due WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
		c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID).Scan(&next, &outside, &lease, &version, &futureBeforeClaim)
	if err != nil {
		return fmt.Errorf("read durable completion wake: %w", err)
	}
	// A completion stamps outside_at and a wake version. It leaves event_at
	// alone. Require a recorded immediate wake before allowing any extra poll.
	if version == 0 || lease != nil || outside == nil || next.After(outside.Add(time.Millisecond)) {
		return fmt.Errorf("expected an unleased immediate completion wake: version=%d next=%s outside=%v lease=%v", version, next, outside, lease)
	}

	n, err := c.lookDue(ctx, 1)
	if n == 0 && err == nil {
		// The clock may have caught up by the diagnostic. Retry only if
		// either sample puts the same unleased wake ahead of the clock.
		var delayed bool
		var storeAt any
		if err := c.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_loop_due
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
			AND wake_version=$5 AND leased_until IS NULL AND next_look=$6 AND outside_at=$7
			AND (next_look > clock_timestamp() OR $8) AND `+loopRetryReady+`), clock_timestamp()`,
			c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, version, next, *outside, futureBeforeClaim).Scan(&delayed, &storeAt); err != nil {
			return fmt.Errorf("check completion wake against store clock: %w", err)
		}
		if micros, ok := storeAt.(int64); ok {
			storeAt = time.UnixMicro(micros).UTC()
		}
		t.Logf("completion claim missed: version=%d next=%s outside=%s future before claim=%t store clock=%v",
			version, next, outside, futureBeforeClaim, storeAt)
		if delayed {
			t.Log("completion wake was ahead of the store clock; polling until due")
			until := time.Now().Add(2 * time.Second)
			for n == 0 && err == nil && time.Now().Before(until) {
				time.Sleep(10 * time.Millisecond)
				n, err = c.lookDue(ctx, 1)
			}
		}
	}
	if err != nil || n != 1 {
		if err == nil && n == 0 {
			due, found, inspectErr := c.LoopDue(ctx, ref.Aggregate, ref.Namespace, ref.ID)
			t.Logf("after completion claim miss: found=%t ready=%t next=%s leased_until=%v parked=%t retry_at=%v err=%v",
				found, due.Ready, due.NextLook, due.LeasedUntil, due.Parked, due.RetryAt, inspectErr)
		}
		return fmt.Errorf("poll completion wake: claimed %d, want 1, err=%v (version=%d next=%s outside=%s)",
			n, err, version, next, outside)
	}
	return nil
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

func TestWorkflowG05WriterRollbackRecovery(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, recovery := range []string{"migrate", "first-write"} {
			t.Run(recovery, func(t *testing.T) {
				ctx := t.Context()
				c := g02Client(t, store)
				ref := g02Seed(t, c)
				plan := g02Plan(4, w08StoreTime(t, c).Add(time.Hour))
				opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 4, MaxAttempts: 1, Owner: "build-ops"}}
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
					return g02Look(ctx, plan, opts, nil)
				}
				pollWorkflow(t, c, 1, 1)
				if ok, err := c.FinishOperationChildWithEvidence(ctx, ref, plan.ID, "check-000", 1, g02Result, []string{"artifact:before-rollback"}); !ok || err != nil {
					t.Fatalf("finish before rollback: accepted=%t err=%v", ok, err)
				}
				pause := g06Intervene(t, c, ref, "check-003", OperationPauseChild)
				before := g05Parity(t, c, ref)
				if before.Revision != 3 || !before.HistoryComplete || before.Groups[1].Children[1].Control != OperationChildPaused {
					t.Fatalf("recorded history before rollback: %+v", before)
				}

				// A pre-G05 writer commits only the run revision and its wake.
				for _, id := range []string{"check-001", "check-002"} {
					g05LegacyFinish(t, c, ref, plan.ID, id)
				}
				if _, found, err := c.OperationView(ctx, ref, plan.ID); found || !errors.Is(err, ErrOperationHistoryGap) {
					t.Fatalf("live read across unrecorded revisions: found=%t err=%v", found, err)
				}
				if recorded, found, err := c.RebuildOperationView(ctx, ref, plan.ID); !found || err != nil || !reflect.DeepEqual(recorded, before) {
					t.Fatalf("rebuild before re-upgrade: found=%t err=%v view=%+v", found, err, recorded)
				}

				c = g03Restart(t, c)
				if recovery == "migrate" {
					for range 2 {
						if err := c.Migrate(ctx); err != nil {
							t.Fatal(err)
						}
					}
					view := g05Parity(t, c, ref)
					if view.Revision != 5 || view.HistoryComplete || view.Groups[1].Children[0].Status != OperationSucceeded ||
						view.Groups[1].Children[1].Control != OperationChildPaused {
						t.Fatalf("recovered snapshot after migration: %+v", view)
					}
				}

				refs := []string{"artifact:after-reupgrade"}
				if recovery == "first-write" {
					db := c.db
					fault := &w04FaultStore{Storage: db, match: func(q string, _ []any) bool {
						return strings.Contains(q, "SET wake_version=wake_version+1")
					}}
					g02SetStorage(t, c, fault)
					ok, err := c.FinishOperationChildWithEvidence(ctx, ref, plan.ID, "check-003", 1, g02Result, refs)
					g02SetStorage(t, c, db)
					if ok || err == nil || !fault.injected {
						t.Fatalf("interrupted re-upgraded finish: accepted=%t injected=%t err=%v", ok, fault.injected, err)
					}
					c = g03Restart(t, c)
					if recorded, found, err := c.RebuildOperationView(ctx, ref, plan.ID); !found || err != nil || !reflect.DeepEqual(recorded, before) {
						t.Fatalf("interrupted finish persisted a baseline or delta: found=%t err=%v view=%+v", found, err, recorded)
					}
				}
				if ok, err := c.FinishOperationChildWithEvidence(ctx, ref, plan.ID, "check-003", 1, g02Result, refs); !ok || err != nil {
					t.Fatalf("finish after re-upgrade: accepted=%t err=%v", ok, err)
				}
				c = g03Restart(t, c)
				baseline, err := c.readOperationHistory(ctx, ref, plan.ID, 5)
				if err != nil || baseline.revision != 5 || baseline.complete ||
					baseline.run.Controls["check-003"] != OperationChildPaused {
					t.Fatalf("replay at recovered revision before the finish: %+v err=%v", baseline, err)
				}
				g05PollCompletionWake(t, c, ref)
				view := g05Parity(t, c, ref)
				prior, latest := view.Groups[0].Children[0].Attempts[0], view.Groups[1].Children[1].Attempts[0]
				if view.Revision != 7 || view.HistoryComplete || !view.Joined || view.Verdict != OperationPassed ||
					view.Groups[1].Children[1].Control != "" ||
					!view.StartedAt.IsZero() || !prior.EndedAt.IsZero() || len(prior.Evidence) != 0 ||
					!latest.StartedAt.IsZero() || latest.EndedAt.IsZero() || !slices.Equal(latest.Evidence, refs) {
					t.Fatalf("joined view after re-upgrade: %+v", view)
				}
				if audit := g06Audit(t, c, ref, 0, 10); !reflect.DeepEqual(audit, []OperationInterventionRecord{pause}) {
					t.Fatalf("re-upgrade changed the existing operator audit: %+v", audit)
				}
				var revisions, baselines int
				err = c.db.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE recorded_at IS NULL)
					FROM loom_operation_history
					WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5`,
					c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, plan.ID).Scan(&revisions, &baselines)
				if err != nil || revisions != 6 || baselines != 1 {
					t.Fatalf("retained revisions=%d baselines=%d err=%v, want 6 revisions and 1 baseline", revisions, baselines, err)
				}
				w05Exec(t, c, `DELETE FROM loom_operation_runs WHERE service=$1 AND aggregate_id=$2`, c.reg.Service, ref.ID)
				if replay, found, err := c.RebuildOperationView(ctx, ref, plan.ID); !found || err != nil || !reflect.DeepEqual(replay, view) {
					t.Fatalf("rebuild after re-upgrade without run snapshot: found=%t err=%v view=%+v", found, err, replay)
				}
				w05Exec(t, c, `DELETE FROM loom_operation_history WHERE service=$1 AND aggregate_id=$2 AND revision=6`, c.reg.Service, ref.ID)
				if _, found, err := c.RebuildOperationView(ctx, ref, plan.ID); found || !errors.Is(err, ErrOperationHistoryGap) {
					t.Fatalf("missing delta after the baseline should fail replay: found=%t err=%v", found, err)
				}
			})
		}
	})
}

func g05LegacyFinish(t *testing.T, c *Client, ref ChildRef, operationID, childID string) {
	t.Helper()
	ctx := t.Context()
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	run, revision, _, err := c.readOperationRun(ctx, tx, ref, operationID)
	if err != nil || revision == 0 {
		t.Fatalf("legacy writer read: revision=%d err=%v", revision, err)
	}
	i := slices.IndexFunc(run.Children, func(child OperationChildRun) bool { return child.ID == childID })
	if i < 0 || run.Children[i].Status != OperationRunning {
		t.Fatalf("legacy writer expected running child %q", childID)
	}
	run.Children[i].Status, run.Children[i].Finish = OperationSucceeded, &g02Result
	raw, err := json.Marshal(run)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_operation_runs SET revision=revision+1, joined=false, state=$6
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5`,
		c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, operationID, raw); err != nil {
		t.Fatal(err)
	}
	if err := c.wakeLoop(ctx, tx, ref.Aggregate, ref.Namespace, ref.ID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestWorkflowG05LegacyWriterBeforeMigration(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, writer := range []string{"finish", "advance"} {
			t.Run(writer, func(t *testing.T) {
				ctx := t.Context()
				c := g02Client(t, store)
				ref := g02Seed(t, c)
				plan := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
				opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 1, Owner: "build-ops"}}
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
					return g02Look(ctx, plan, opts, nil)
				}
				pollWorkflow(t, c, 1, 1)
				g02Report(t, c, ref, "check-000", 1, g02Result, true, nil)
				legacy := g02Read(t, c, ref)

				// Keep the pre-history run and recreate the shared table by
				// migrating a different service on the same database.
				w05Exec(t, c, `DROP TABLE loom_operation_history`)
				other := w05Open(t, c, false)
				other.reg = &Registry{Service: "other-workflow"}
				if err := other.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
				assertNoHistory := func() {
					t.Helper()
					var count int
					err := c.db.QueryRow(ctx, `SELECT count(*) FROM loom_operation_history WHERE service=$1`, c.reg.Service).Scan(&count)
					if err != nil || count != 0 {
						t.Fatalf("legacy service history: rows=%d err=%v, want no rows", count, err)
					}
				}
				assertNoHistory()

				references := []string{"artifact:compatibility-report"}
				finish := func() (bool, error) {
					return c.FinishOperationChildWithEvidence(ctx, ref, plan.ID, "check-001", 1, g02Result, references)
				}
				db := c.db
				fault := &w04FaultStore{Storage: db, match: func(q string, _ []any) bool {
					if writer == "finish" {
						return strings.Contains(q, "SET wake_version=wake_version+1")
					}
					return strings.Contains(q, "UPDATE loom_loop_due SET looked_at=")
				}}
				g02SetStorage(t, c, fault)
				if writer == "finish" {
					if accepted, err := finish(); accepted || err == nil {
						t.Fatalf("interrupted finish: accepted=%t err=%v", accepted, err)
					}
				} else {
					opts.Close = &OperationClose{Mode: OperationCloseCancel}
					g05PollCompletionWake(t, c, ref)
				}
				g02SetStorage(t, c, db)
				if !fault.injected || !reflect.DeepEqual(legacy, g02Read(t, c, ref)) {
					t.Fatalf("interrupted %s changed the legacy run: injected=%t", writer, fault.injected)
				}
				assertNoHistory()

				c = g03Restart(t, c)
				if writer == "finish" {
					if accepted, err := finish(); !accepted || err != nil {
						t.Fatalf("finish before service migration: accepted=%t err=%v", accepted, err)
					}
				} else {
					g01Due(t, c, ref)
					pollWorkflow(t, c, 1, 1)
				}
				view := g05Parity(t, c, ref)
				prior, latest := view.Groups[0].Children[0], view.Groups[1].Children[0]
				if view.HistoryComplete || view.Revision != 3 || !view.StartedAt.IsZero() ||
					prior.Status != OperationSucceeded || !prior.Attempts[0].EndedAt.IsZero() ||
					!latest.Attempts[0].StartedAt.IsZero() || latest.Attempts[0].EndedAt.IsZero() {
					t.Fatalf("incorrect legacy baseline or first recorded change: %+v", view)
				}
				if writer == "finish" && (latest.Status != OperationSucceeded || !slices.Equal(latest.Attempts[0].Evidence, references)) {
					t.Fatalf("finish or evidence missing from history: %+v", latest)
				}
				if writer == "advance" && (!view.Joined || latest.Status != OperationCancelled) {
					t.Fatalf("parent close missing from history: %+v", view)
				}

				c = g03Restart(t, c)
				if err := c.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
				if after := g05Parity(t, c, ref); !reflect.DeepEqual(view, after) {
					t.Fatalf("delayed migration changed the grouped view: %+v", after)
				}
			})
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

func g05BenchmarkStores() []string {
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		return []string{"sqlite"}
	}
	return []string{"sqlite", "postgres"}
}

func BenchmarkWorkflowG05GroupedRead(b *testing.B) {
	for _, store := range g05BenchmarkStores() {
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

func BenchmarkWorkflowG05GroupedWrite(b *testing.B) {
	const size = 20
	for _, store := range g05BenchmarkStores() {
		b.Run(store, func(b *testing.B) {
			c := g02Client(b, store)
			plan := g02Plan(size, nowUTC().Add(time.Hour))
			opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: size, MaxAttempts: 1, Owner: "build-ops"}}
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				return g02Look(ctx, plan, opts, nil)
			}
			b.ReportAllocs()
			for b.Loop() {
				ref := g02Seed(b, c)
				pollWorkflow(b, c, 1, 1)
				for _, group := range plan.Groups {
					for _, child := range group.Children {
						g02Report(b, c, ref, child.ID, 1, g02Result, true, nil)
					}
				}
				g05PollCompletionWake(b, c, ref)

				b.StopTimer()
				if view := g05Parity(b, c, ref); view.Revision != size+2 || view.Verdict != OperationPassed || !view.Joined {
					b.Fatalf("incomplete grouped write: revision=%d verdict=%s joined=%t", view.Revision, view.Verdict, view.Joined)
				}
				// Retire the loop after its own join event so its follow-up
				// look cannot claim the next operation's polling slot.
				g01Due(b, c, ref)
				pollWorkflow(b, c, 1, 1)
				if _, active, err := c.LoopDue(b.Context(), ref.Aggregate, ref.Namespace, ref.ID); err != nil || active {
					b.Fatalf("joined loop did not retire: active=%t err=%v", active, err)
				}
				b.StartTimer()
			}
			b.ReportMetric(size*float64(b.N)/b.Elapsed().Seconds(), "finishes/s")
		})
	}
}
