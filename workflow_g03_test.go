package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestWorkflowG03RequiredSkip(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		plan := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
		first := plan.Groups[0].Children[0].ID
		dependent := &plan.Groups[1].Children[0]
		dependent.DependsOn = []string{first}
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 2, Owner: "test-ops"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
		pollWorkflow(t, c, 1, 1)

		// Decode a worker's skip report as a product callback would.
		var skipped OperationFinish
		if err := json.Unmarshal([]byte(`{"skip_reason":"fixture unavailable"}`), &skipped); err != nil {
			t.Fatal(err)
		}
		for _, invalid := range []OperationFinish{
			{SkipReason: " "},
			{SkipReason: skipped.SkipReason, Result: g02Result.Result},
			{SkipReason: skipped.SkipReason, Failure: g03Failure.Failure},
		} {
			if ok, err := c.FinishOperationChild(t.Context(), ref, plan.ID, first, 1, invalid); ok || err == nil {
				t.Fatalf("accepted invalid skip: %+v", invalid)
			}
		}
		g02Report(t, c, ref, first, 1, skipped, true, nil)
		g03AssertOutcome(t, c, ref, OperationBlocked,
			OperationGroupOutcome{"build", OperationBlocked, true},
			OperationGroupOutcome{"quality", OperationPending, false})
		c = g03Restart(t, c)
		pollWorkflow(t, c, 1, 1)
		run := g02Read(t, c, ref)
		if !run.Joined || len(g02Status(run, OperationSucceeded)) != 0 ||
			!slices.Equal(g02Status(run, OperationSkipped), []string{first}) ||
			run.Children[1].Reason != "dependency_failed" || run.Children[1].Attempt != 0 {
			t.Fatalf("required skip did not block its dependent: %+v", run)
		}
		if run.Children[0].Finish == nil || run.Children[0].Finish.SkipReason != skipped.SkipReason {
			t.Fatalf("skip report did not survive restart: %+v", run.Children[0])
		}
		g02Report(t, c, ref, first, 1, g02Result, false, nil)
		g03AssertOutcome(t, c, ref, OperationBlocked,
			OperationGroupOutcome{"build", OperationBlocked, true},
			OperationGroupOutcome{"quality", OperationBlocked, true})
	})
}

var g03Failure = OperationFinish{Failure: &WorkflowFailure{
	Class: FailureWork, Code: "fixture_rejected", Remedy: "inspect the fixture",
}}

func g03Restart(t *testing.T, c *Client) *Client {
	t.Helper()
	next := w05Open(t, c, true)
	next.log = c.log
	return next
}

func g03AssertOutcome(t *testing.T, c *Client, ref ChildRef, verdict OperationVerdict, groups ...OperationGroupOutcome) {
	t.Helper()
	outcome, found, err := c.OperationOutcome(t.Context(), ref, "A")
	if err != nil || !found || outcome.Verdict != verdict || !slices.Equal(outcome.Groups, groups) {
		t.Fatalf("outcome=%+v found=%t err=%v, want %s %+v", outcome, found, err, verdict, groups)
	}
}

func TestWorkflowG03GroupModes(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		plan := g02Plan(4, w08StoreTime(t, c).Add(time.Hour))
		for i := range plan.Groups {
			plan.Groups[i].Children[1].Requirement = OperationAdvisory
		}
		// Build omits the mode, like an existing G01/G02 snapshot.
		plan.Groups[1].OutcomeMode = OperationAllSettled
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 4, MaxAttempts: 1, Owner: "test-ops"}}
		var turn OperationTurn
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return g02Look(ctx, plan, opts, func(proposed OperationTurn) error {
				turn = proposed
				return nil
			})
		}
		if _, found, err := c.OperationOutcome(t.Context(), ref, plan.ID); found || err != nil {
			t.Fatalf("verdict before first advance: found=%t err=%v", found, err)
		}
		pollWorkflow(t, c, 1, 1)
		g03AssertOutcome(t, c, ref, OperationPending,
			OperationGroupOutcome{"build", OperationPending, false},
			OperationGroupOutcome{"quality", OperationPending, false})

		g02Report(t, c, ref, "check-001", 1, g02Result, true, nil)
		g02Report(t, c, ref, "check-000", 1, g02Result, true, nil)
		c = g03Restart(t, c)
		plan.Groups[1].OutcomeMode = OperationAllRequired // Only tomorrow's plan changes.
		pollWorkflow(t, c, 1, 1)
		build := OperationGroupOutcome{"build", OperationPassed, false}
		quality := OperationGroupOutcome{"quality", OperationPending, false}
		g03AssertOutcome(t, c, ref, OperationPending, build, quality)
		if turn.Joining || turn.Outcome.Verdict != OperationPending || !slices.Equal(turn.Outcome.Groups, []OperationGroupOutcome{build, quality}) {
			t.Fatalf("proposed verdict while advisory work runs: %+v", turn)
		}

		g02Report(t, c, ref, "check-003", 1, OperationFinish{SkipReason: "advisory input absent"}, true, nil)
		pollWorkflow(t, c, 1, 1)
		quality = OperationGroupOutcome{"quality", OperationPassed, true}
		g03AssertOutcome(t, c, ref, OperationPassed, build, quality)
		if turn.Joining || turn.Run.Joined {
			t.Fatal("a passing verdict joined while an advisory child was still running")
		}
		g02Report(t, c, ref, "check-002", 1, g03Failure, true, nil)
		c = g03Restart(t, c)
		pollWorkflow(t, c, 1, 1)
		build.Settled = true
		g03AssertOutcome(t, c, ref, OperationPassed, build, quality)
		if !turn.Joining || turn.Outcome.Verdict != OperationPassed {
			t.Fatalf("join with an advisory failure and skip: %+v", turn)
		}
		if _, joins := g02Actions(t, c, ref); joins != 1 {
			t.Fatalf("committed %d joins, want one", joins)
		}
		other := ref
		other.Namespace = "other"
		if _, found, err := c.OperationOutcome(t.Context(), other, plan.ID); found || err != nil {
			t.Fatalf("verdict in another namespace: found=%t err=%v", found, err)
		}
	})
}

func TestWorkflowG03BlockedWhileCancelling(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		now := w08StoreTime(t, c)
		plan := g02Plan(3, now.Add(time.Hour))
		plan.Groups[0].OutcomeMode = OperationAllSettled
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 3, MaxAttempts: 1, Owner: "test-ops"}}
		var turn OperationTurn
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return g02Look(ctx, plan, opts, func(proposed OperationTurn) error {
				turn = proposed
				return nil
			})
		}
		pollWorkflow(t, c, 1, 1)
		g02Report(t, c, ref, "check-000", 1, g03Failure, true, nil)
		build := OperationGroupOutcome{"build", OperationBlocked, false}
		quality := OperationGroupOutcome{"quality", OperationPending, false}
		g03AssertOutcome(t, c, ref, OperationBlocked, build, quality)

		deadline := now.Add(10 * time.Minute)
		opts = OperationAdvance{Close: &OperationClose{Mode: OperationCloseWait, Deadline: deadline}}
		c = g03Restart(t, c)
		pollWorkflow(t, c, 1, 1)
		if turn.Joining || turn.Outcome.Verdict != OperationBlocked || turn.Run.Close == nil {
			t.Fatalf("verdict during bounded close: %+v", turn)
		}
		c = g03Restart(t, c)
		opts = OperationAdvance{}
		g02Report(t, c, ref, "check-002", 1, g02Result, true, nil)
		g02Report(t, c, ref, "check-000", 1, g02Result, false, nil)
		pollWorkflow(t, c, 1, 1)
		build.Settled = true
		g03AssertOutcome(t, c, ref, OperationBlocked, build, quality)

		// Interrupt the terminal turn after the stop and join commands were staged.
		db := c.db
		fault := &w04FaultStore{Storage: db, match: func(q string, _ []any) bool {
			return strings.Contains(q, "UPDATE loom_loop_due SET looked_at=") || strings.Contains(q, "DELETE FROM loom_loop_due")
		}}
		g02SetStorage(t, c, fault)
		g02TurnAt(t, c, ref, deadline)
		g02SetStorage(t, c, db)
		if !fault.injected || !turn.Joining || turn.Outcome.Verdict != OperationBlocked {
			t.Fatalf("did not interrupt the proposed blocked join: injected=%t turn=%+v", fault.injected, turn)
		}
		if actions, joins := g02Actions(t, c, ref); len(actions) != 3 || joins != 0 {
			t.Fatalf("rolled-back turn leaked a stop or join: actions=%v joins=%d", actions, joins)
		}
		c = g03Restart(t, c)
		g03AssertOutcome(t, c, ref, OperationBlocked, build, quality)
		g02TurnAt(t, c, ref, deadline)
		quality = OperationGroupOutcome{"quality", OperationBlocked, true}
		g03AssertOutcome(t, c, ref, OperationBlocked, build, quality)
		if run := g02Read(t, c, ref); !run.Joined || !slices.Equal(g02Status(run, OperationCancelled), []string{"check-001"}) {
			t.Fatalf("required cancellation did not settle: %+v", run)
		}
		g02Report(t, c, ref, "check-001", 1, g02Result, false, ErrOperationAttemptInactive)
		if actions, joins := g02Actions(t, c, ref); len(actions) != 4 || joins != 1 || actions[3].Kind != OperationStopAttempt {
			t.Fatalf("committed stop and join: actions=%v joins=%d", actions, joins)
		}
		g03AssertOutcome(t, c, ref, OperationBlocked, build, quality)
	})
}

func TestWorkflowG03MissingReportAtDeadline(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		deadline := w08StoreTime(t, c).Add(time.Hour)
		plan := g02Plan(2, deadline)
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 1, Owner: "test-ops"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
		pollWorkflow(t, c, 1, 1)
		g02Report(t, c, ref, "check-000", 1, g02Result, true, nil)
		c = g03Restart(t, c)
		build := OperationGroupOutcome{"build", OperationPassed, true}
		g03AssertOutcome(t, c, ref, OperationPending, build, OperationGroupOutcome{"quality", OperationPending, false})

		db := c.db
		g02SetStorage(t, c, g02FinishClock{Storage: db, at: deadline})
		g02Report(t, c, ref, "check-001", 1, g02Result, false, ErrOperationAttemptInactive)
		g02SetStorage(t, c, db)
		g02TurnAt(t, c, ref, deadline)
		run := g02Read(t, c, ref)
		if !run.Joined || run.Children[1].Reason != "child_deadline" || run.Children[1].Finish != nil {
			t.Fatalf("missing finish should settle at deadline: %+v", run)
		}
		c = g03Restart(t, c)
		g03AssertOutcome(t, c, ref, OperationBlocked, build, OperationGroupOutcome{"quality", OperationBlocked, true})
	})
}

func TestWorkflowG03SupersededAttempt(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		now := w08StoreTime(t, c)
		plan := g02Plan(2, now.Add(time.Hour))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 2, Owner: "test-ops"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
		pollWorkflow(t, c, 1, 1)
		g02Report(t, c, ref, "check-001", 1, g02Result, true, nil)
		retry := *g03Failure.Failure
		retry.RetryAt = now.Add(10 * time.Minute)
		g02Report(t, c, ref, "check-000", 1, OperationFinish{Failure: &retry}, true, nil)
		quality := OperationGroupOutcome{"quality", OperationPassed, true}
		build := OperationGroupOutcome{"build", OperationPending, false}
		g03AssertOutcome(t, c, ref, OperationPending, build, quality)

		c = g03Restart(t, c)
		g02TurnAt(t, c, ref, retry.RetryAt)
		if child := g02Read(t, c, ref).Children[0]; child.Attempt != 2 || child.Status != OperationRunning {
			t.Fatalf("expected replacement attempt: %+v", child)
		}
		c = g03Restart(t, c)
		g02Report(t, c, ref, "check-000", 1, g02Result, false, nil)
		g03AssertOutcome(t, c, ref, OperationPending, build, quality)
		g02Report(t, c, ref, "check-000", 2, g02Result, true, nil)
		pollWorkflow(t, c, 1, 1)
		g02Report(t, c, ref, "check-000", 1, g03Failure, false, nil)
		g03AssertOutcome(t, c, ref, OperationPassed, OperationGroupOutcome{"build", OperationPassed, true}, quality)
	})
}

func TestWorkflowG03SupersededCandidate(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		deadline := w08StoreTime(t, c).Add(time.Hour)
		a, b := g02Plan(2, deadline), g02Plan(2, deadline)
		b.ID, b.InputDigest = "B", "synthetic:tree-B"
		active := a
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 1, Owner: "test-ops"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return g02Look(ctx, active, opts, nil)
		}
		pollWorkflow(t, c, 1, 1)
		active = b
		g01Due(t, c, ref)
		pollWorkflow(t, c, 1, 1)
		c = g03Restart(t, c)

		// Both candidates have check-000/1. The delivery still belongs to A.
		g02Report(t, c, ref, "check-000", 1, g02Result, true, nil)
		got, found, err := c.OperationOutcome(t.Context(), ref, b.ID)
		if err != nil || !found || got.Verdict != OperationPending || len(got.Groups) != 2 || got.Groups[0].Verdict != OperationPending {
			t.Fatalf("late success for A changed B: outcome=%+v found=%t err=%v", got, found, err)
		}
		active = a
		opts = OperationAdvance{Close: &OperationClose{Mode: OperationCloseCancel}}
		pollWorkflow(t, c, 1, 1)
		g03AssertOutcome(t, c, ref, OperationBlocked,
			OperationGroupOutcome{"build", OperationPassed, true},
			OperationGroupOutcome{"quality", OperationBlocked, true})

		active = b
		opts = OperationAdvance{}
		for _, id := range []string{"check-000", "check-001"} {
			if ok, err := c.FinishOperationChild(t.Context(), ref, b.ID, id, 1, g02Result); err != nil || !ok {
				t.Fatalf("finish of B/%s: accepted=%t err=%v", id, ok, err)
			}
		}
		pollWorkflow(t, c, 1, 1)
		got, found, err = c.OperationOutcome(t.Context(), ref, b.ID)
		if err != nil || !found || got.Verdict != OperationPassed {
			t.Fatalf("B did not pass after its own finishes: outcome=%+v found=%t err=%v", got, found, err)
		}
		if _, joins := g02Actions(t, c, ref); joins != 2 {
			t.Fatalf("committed %d joins, want one per candidate", joins)
		}
	})
}

func TestWorkflowG03RejectsUnknownMode(t *testing.T) {
	now := nowUTC()
	plan := g02Plan(2, now.Add(time.Hour))
	for _, mode := range []OperationOutcomeMode{"any", "quorum", "fail_fast"} {
		plan.Groups[0].OutcomeMode = mode
		turn := StartLook(LoopState{}, nil, nil, nil, now)
		err := FreezeOperationPlan(turn.Context(t.Context()), plan)
		if !errors.Is(err, ErrInvalidOperationPlan) || !strings.Contains(err.Error(), "unknown operation outcome mode") || turn.said.plan != nil {
			t.Fatalf("invalid mode %q: staged=%t err=%v", mode, turn.said.plan != nil, err)
		}
	}
}

func BenchmarkWorkflowG03EvaluateOutcome(b *testing.B) {
	for _, size := range []int{5, 20, 100} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			plan := g02Plan(size, nowUTC().Add(time.Hour))
			plan.Groups[1].OutcomeMode = OperationAllSettled
			var run OperationRun
			for _, group := range plan.Groups {
				for _, child := range group.Children {
					run.Children = append(run.Children, OperationChildRun{ID: child.ID, Status: OperationSucceeded, Finish: &g02Result})
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				outcome, err := evaluateOperationOutcome(plan, run)
				if err != nil || outcome.Verdict != OperationPassed {
					b.Fatalf("outcome=%+v err=%v", outcome, err)
				}
			}
			b.ReportMetric(float64(size*b.N)/b.Elapsed().Seconds(), "children/s")
		})
	}
}
