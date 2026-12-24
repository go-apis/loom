package loom

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestWorkflowG06Migration(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		plan := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 1, MaxAttempts: 2, Owner: "operations"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
		pollWorkflow(t, c, 1, 1)
		w05Exec(t, c, `DROP TABLE IF EXISTS loom_operation_interventions`)
		migration, err := c.MigrationPlan(t.Context())
		if err != nil || !slices.ContainsFunc(migration.Changes, func(change MigrationChange) bool {
			return change.Object == "loom_operation_interventions" && change.Action == "create_table"
		}) {
			t.Fatalf("missing intervention journal was not planned: status=%s changes=%v err=%v", migration.Status, migration.Changes, err)
		}
		for range 2 {
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if migration, err := c.MigrationPlan(t.Context()); err != nil || migration.Status != "current" {
			t.Fatalf("migration did not converge: %+v err=%v", migration, err)
		}
		if run := g06Read(t, c, ref); run.Version != 1 || run.Children[0].Status != OperationRunning || run.Children[1].Status != OperationQueued {
			t.Fatalf("migration changed the existing run: %+v", run)
		}
		g06Intervene(t, c, ref, "check-001", OperationPauseChild)
	})
}

func g06Setup(t testing.TB, store string, size, limit, attempts int) (*Client, ChildRef, OperationPlan) {
	t.Helper()
	c := g02Client(t, store)
	ref := g02Seed(t, c)
	plan := g02Plan(size, nowUTC().Add(time.Hour).Truncate(time.Microsecond))
	opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: limit, MaxAttempts: attempts, Owner: "operations"}}
	c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
	pollWorkflow(t, c, 1, 1)
	return c, ref, plan
}

func g06Request(action OperationInterventionAction, version int64) OperationIntervention {
	return OperationIntervention{Action: action, Actor: "operator-7", Reason: "synthetic incident", ExpectedVersion: version}
}

func g06Read(t testing.TB, c *Client, ref ChildRef) OperationControlledRun {
	t.Helper()
	run, found, err := c.OperationRunControl(t.Context(), ref, "A")
	if err != nil || !found {
		t.Fatalf("read operation controls: found=%t err=%v", found, err)
	}
	return run
}

func g06Intervene(t testing.TB, c *Client, ref ChildRef, childID string, action OperationInterventionAction) OperationInterventionRecord {
	t.Helper()
	request := g06Request(action, g06Read(t, c, ref).Version)
	record, err := c.InterveneOperationChild(t.Context(), ref, "A", childID, request)
	if err != nil || record.OperationIntervention != request || record.Version != request.ExpectedVersion+1 || record.At.IsZero() {
		t.Fatalf("%s %s: record=%+v err=%v", action, childID, record, err)
	}
	return record
}

func g06Audit(t testing.TB, c *Client, ref ChildRef, after int64, limit int) []OperationInterventionRecord {
	t.Helper()
	records, err := c.OperationInterventions(t.Context(), ref, "A", after, limit)
	if err != nil {
		t.Fatal(err)
	}
	return records
}

func TestWorkflowG06PauseResumeAcrossRestart(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref, plan := g06Setup(t, store, 2, 1, 2)
		queued := g06Intervene(t, c, ref, "check-001", OperationPauseChild)
		running := g06Intervene(t, c, ref, "check-000", OperationPauseChild)
		if queued.After.Control != OperationChildPaused || queued.After.Status != OperationQueued ||
			running.After.Control != OperationChildPaused || running.After.Status != OperationRunning || running.After.Attempt != 1 {
			t.Fatalf("pause changed dispatch state: queued=%+v running=%+v", queued, running)
		}
		pollWorkflow(t, c, 1, 1)
		if actions, joins := g02Actions(t, c, ref); len(actions) != 1 || joins != 0 {
			t.Fatalf("pause issued commands: actions=%+v joins=%d", actions, joins)
		}
		at := w08StoreTime(t, c)
		failure := *g03Failure.Failure
		failure.RetryAt = at.Add(10 * time.Minute)
		g02Report(t, c, ref, "check-000", 1, OperationFinish{Failure: &failure}, true, nil)
		c = g03Restart(t, c)
		g05PollCompletionWake(t, c, ref)
		due, active := w04Due(t, c, ref)
		if !active || !slices.ContainsFunc(due.Waits, func(wait Wait) bool {
			return wait.Name == operationWaitPrefix+plan.ID && wait.Owner == "operations" && wait.Deadline.Equal(plan.Deadline)
		}) {
			t.Fatalf("paused operation lost its managed deadline: %+v", due)
		}
		g02TurnAt(t, c, ref, failure.RetryAt)
		run := g06Read(t, c, ref)
		if run.Controls["check-000"] != OperationChildPaused || run.Children[0].Status != OperationRetryWait ||
			run.Controls["check-001"] != OperationChildPaused || run.Children[1].Attempt != 0 || run.Joined {
			t.Fatalf("paused children advanced at retry time: %+v", run)
		}
		g03AssertOutcome(t, c, ref, OperationPending,
			OperationGroupOutcome{"build", OperationPending, false}, OperationGroupOutcome{"quality", OperationPending, false})

		resumed := g06Intervene(t, c, ref, "check-000", OperationResumeChild)
		if resumed.After.Control != "" || !resumed.After.Finish.Failure.RetryAt.Equal(failure.RetryAt) {
			t.Fatalf("resume changed the stored retry schedule: %+v", resumed)
		}
		g02TurnAt(t, c, ref, at.Add(5*time.Minute))
		if run := g06Read(t, c, ref); run.Children[0].Attempt != 1 || run.Children[0].Status != OperationRetryWait {
			t.Fatalf("resume started an attempt before its retry time: %+v", run)
		}
		g02TurnAt(t, c, ref, failure.RetryAt)
		g02Report(t, c, ref, "check-000", 2, g02Result, true, nil)
		pollWorkflow(t, c, 1, 1)
		if run := g06Read(t, c, ref); run.Joined || run.Children[1].Attempt != 0 {
			t.Fatalf("sibling started without resume: %+v", run)
		}
		last := g06Intervene(t, c, ref, "check-001", OperationResumeChild)
		pollWorkflow(t, c, 1, 1)
		g02Report(t, c, ref, "check-001", 1, g02Result, true, nil)
		pollWorkflow(t, c, 1, 1)
		run = g06Read(t, c, ref)
		actions, joins := g02Actions(t, c, ref)
		if !run.Joined || joins != 1 || len(actions) != 3 || actions[1].Child.Attempt != 2 ||
			actions[2].Child.ID != "check-001" || actions[2].Child.Attempt != 1 {
			t.Fatalf("resume did not dispatch and join once: run=%+v actions=%+v joins=%d", run, actions, joins)
		}
		if page := g06Audit(t, c, ref, 0, 2); len(page) != 2 || page[0].Version != queued.Version || page[1].Version != running.Version {
			t.Fatalf("first audit page: %+v", page)
		}
		if page := g06Audit(t, c, ref, running.Version, 2); len(page) != 2 || page[0].Version != resumed.Version ||
			page[1].Version != last.Version || page[1].Before.Control != OperationChildPaused || page[1].After.Control != "" {
			t.Fatalf("second audit page: %+v", page)
		}
		if page := g06Audit(t, c, ref, last.Version, 2); len(page) != 0 {
			t.Fatalf("unexpected audit tail: %+v", page)
		}
	})
}

func TestWorkflowG06RetryRetainsFailureAndBudget(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref, _ := g06Setup(t, store, 2, 2, 2)
		g02Report(t, c, ref, "check-000", 1, g03Failure, true, nil)
		g03AssertOutcome(t, c, ref, OperationBlocked,
			OperationGroupOutcome{"build", OperationBlocked, true}, OperationGroupOutcome{"quality", OperationPending, false})
		retry := g06Intervene(t, c, ref, "check-000", OperationRetryChild)
		if retry.Before.Status != OperationFailed || retry.After.Status != OperationQueued ||
			retry.Before.Attempt != 1 || retry.After.Attempt != 1 || !retry.Before.Deadline.Equal(retry.After.Deadline) {
			t.Fatalf("unexpected retry transition: %+v", retry)
		}
		g03AssertOutcome(t, c, ref, OperationPending,
			OperationGroupOutcome{"build", OperationPending, false}, OperationGroupOutcome{"quality", OperationPending, false})
		c = g03Restart(t, c)
		g02Report(t, c, ref, "check-000", 1, g02Result, false, nil)
		pollWorkflow(t, c, 1, 1)
		if run := g06Read(t, c, ref); run.Children[0].Status != OperationRunning || run.Children[0].Attempt != 2 ||
			run.Children[0].Finish != nil || run.Children[1].Attempt != 1 {
			t.Fatalf("manual retry did not dispatch just one new attempt: %+v", run)
		}
		g02Report(t, c, ref, "check-000", 1, g02Result, false, nil)
		g02Report(t, c, ref, "check-000", 2, g02Result, true, nil)
		g02Report(t, c, ref, "check-001", 1, g03Failure, true, nil)
		second := g06Intervene(t, c, ref, "check-001", OperationRetryChild)
		pollWorkflow(t, c, 1, 1)
		g02Report(t, c, ref, "check-001", 2, g03Failure, true, nil)
		run := g06Read(t, c, ref)
		if _, err := c.InterveneOperationChild(t.Context(), ref, "A", "check-001", g06Request(OperationRetryChild, run.Version)); !errors.Is(err, ErrOperationInterventionInactive) {
			t.Fatalf("retry beyond frozen budget: %v", err)
		}
		pollWorkflow(t, c, 1, 1)
		c = g03Restart(t, c)
		run = g06Read(t, c, ref)
		actions, joins := g02Actions(t, c, ref)
		if !run.Joined || joins != 1 || len(actions) != 4 || run.Children[0].Attempt != 2 ||
			run.Children[0].Status != OperationSucceeded || run.Children[1].Attempt != 2 || run.Children[1].Status != OperationFailed {
			t.Fatalf("exhausted retry did not settle once: run=%+v actions=%+v joins=%d", run, actions, joins)
		}
		if history := g06Audit(t, c, ref, 0, 10); len(history) != 2 || history[0].Version != retry.Version || history[1].Version != second.Version ||
			history[0].Before.Finish == nil || history[0].Before.Finish.Failure == nil ||
			history[0].Before.Finish.Failure.Code != g03Failure.Failure.Code {
			t.Fatalf("retry lost terminal attempt evidence: %+v", history)
		}
		if _, err := c.InterveneOperationChild(t.Context(), ref, "A", "check-000", g06Request(OperationRetryChild, run.Version)); !errors.Is(err, ErrOperationInterventionInactive) {
			t.Fatalf("retry after join: %v", err)
		}
	})
}

func TestWorkflowG06CancelCompletionRace(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref, _ := g06Setup(t, store, 2, 1, 2)
		const child = "check-000"
		request := g06Request(OperationCancelChild, g06Read(t, c, ref).Version)
		start := make(chan struct{})
		type response struct {
			accepted bool
			err      error
		}
		finished, intervened := make(chan response, 1), make(chan response, 1)
		go func() {
			<-start
			accepted, err := c.FinishOperationChild(t.Context(), ref, "A", child, 1, g02Result)
			finished <- response{accepted, err}
		}()
		go func() {
			<-start
			record, err := c.InterveneOperationChild(t.Context(), ref, "A", child, request)
			intervened <- response{record.Version != 0, err}
		}()
		close(start)
		finish, cancel := <-finished, <-intervened
		if finish.accepted == cancel.accepted {
			t.Fatalf("completion race should accept one writer: finish=%+v cancel=%+v", finish, cancel)
		}
		c = g03Restart(t, c)
		run := g06Read(t, c, ref)
		state := run.Children[0]
		history := g06Audit(t, c, ref, 0, 10)
		if run.Version != request.ExpectedVersion+1 {
			t.Fatalf("completion race recorded more than one transition: %+v", run)
		}
		if finish.accepted {
			if finish.err != nil || !errors.Is(cancel.err, ErrOperationVersionConflict) || state.Status != OperationSucceeded ||
				state.Finish == nil || run.Controls[child] != "" || len(history) != 0 {
				t.Fatalf("completion winner: finish=%+v cancel=%+v state=%+v audit=%+v", finish, cancel, state, history)
			}
		} else if cancel.err != nil || !errors.Is(finish.err, ErrOperationAttemptInactive) || state.Status != OperationCancelled ||
			state.Finish != nil || run.Controls[child] != OperationChildStopPending || len(history) != 1 {
			t.Fatalf("cancel winner: finish=%+v cancel=%+v state=%+v audit=%+v", finish, cancel, state, history)
		}
		pollWorkflow(t, c, 1, 1)
		g02Report(t, c, ref, "check-001", 1, g02Result, true, nil)
		pollWorkflow(t, c, 1, 1)
		actions, joins := g02Actions(t, c, ref)
		wantActions := 2
		if cancel.accepted {
			wantActions++
			if len(actions) != wantActions || actions[1].Kind != OperationStopAttempt || actions[1].Child.ID != child {
				t.Fatalf("cancel winner did not stop its attempt once: actions=%+v", actions)
			}
		}
		if len(actions) != wantActions || joins != 1 {
			t.Fatalf("completion race left conflicting commands: actions=%+v joins=%d", actions, joins)
		}
	})
}

func TestWorkflowG06CancelSurvivesWriteAndSettlementFailures(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref, _ := g06Setup(t, store, 2, 1, 2)
		const child = "check-000"
		request := g06Request(OperationCancelChild, g06Read(t, c, ref).Version)
		db := c.db
		failWake := func(q string, _ []any) bool { return strings.Contains(q, "SET wake_version=wake_version+1") }
		fault := &w04FaultStore{Storage: db, match: failWake}
		g02SetStorage(t, c, fault)
		record, err := c.InterveneOperationChild(t.Context(), ref, "A", child, request)
		g02SetStorage(t, c, db)
		if !fault.injected || err == nil || record.Version != 0 {
			t.Fatalf("wake rollback: record=%+v err=%v injected=%t", record, err, fault.injected)
		}
		pollWorkflow(t, c, 1, 0) // The rolled back wake must leave the loop idle.
		if run := g06Read(t, c, ref); run.Version != request.ExpectedVersion || run.Children[0].Status != OperationRunning || len(g06Audit(t, c, ref, 0, 10)) != 0 {
			t.Fatalf("interrupted acceptance changed state or audit: %+v", run)
		}

		fault = &w04FaultStore{Storage: db, match: failWake, loseAck: true}
		g02SetStorage(t, c, fault)
		record, err = c.InterveneOperationChild(t.Context(), ref, "A", child, request)
		g02SetStorage(t, c, db)
		if !fault.injected || err == nil || record.Version != 0 {
			t.Fatalf("lost acknowledgement: record=%+v err=%v injected=%t", record, err, fault.injected)
		}
		c = g03Restart(t, c)
		if _, err := c.InterveneOperationChild(t.Context(), ref, "A", child, request); !errors.Is(err, ErrOperationVersionConflict) {
			t.Fatalf("replayed committed intervention: %v", err)
		}
		g02Report(t, c, ref, child, 1, g02Result, false, ErrOperationAttemptInactive)
		g03AssertOutcome(t, c, ref, OperationBlocked,
			OperationGroupOutcome{"build", OperationBlocked, true}, OperationGroupOutcome{"quality", OperationPending, false})
		if history := g06Audit(t, c, ref, 0, 10); len(history) != 1 || history[0].OperationIntervention != request ||
			history[0].Before.Status != OperationRunning || history[0].After.Status != OperationCancelled || history[0].After.Control != OperationChildStopPending {
			t.Fatalf("accepted cancellation missing from audit: %+v", history)
		}

		db = c.db
		fault = &w04FaultStore{Storage: db, match: func(q string, _ []any) bool {
			return strings.Contains(q, "UPDATE loom_loop_due SET looked_at=")
		}}
		g02SetStorage(t, c, fault)
		pollWorkflow(t, c, 1, 1)
		g02SetStorage(t, c, db)
		run := g06Read(t, c, ref)
		actions, joins := g02Actions(t, c, ref)
		if !fault.injected || run.Controls[child] != OperationChildStopPending || len(actions) != 1 || joins != 0 {
			t.Fatalf("interrupted settlement lost a stop or leaked commands: injected=%t run=%+v actions=%+v joins=%d", fault.injected, run, actions, joins)
		}
		c = g03Restart(t, c)
		g01Due(t, c, ref)
		pollWorkflow(t, c, 1, 1)
		run = g06Read(t, c, ref)
		actions, joins = g02Actions(t, c, ref)
		if run.Controls[child] != "" || len(actions) != 3 || joins != 0 || actions[1].Kind != OperationStopAttempt ||
			actions[1].Reason != "operator_cancel" || actions[1].Child.ID != child || actions[1].Child.Attempt != 1 ||
			actions[2].Kind != OperationStartAttempt || actions[2].Child.ID != "check-001" {
			t.Fatalf("recovered stop and replacement scheduling: run=%+v actions=%+v joins=%d", run, actions, joins)
		}
		g02Report(t, c, ref, "check-001", 1, g02Result, true, nil)
		pollWorkflow(t, c, 1, 1)
		if actions, joins := g02Actions(t, c, ref); len(actions) != 3 || joins != 1 {
			t.Fatalf("cancel recovery duplicated a command: actions=%+v joins=%d", actions, joins)
		}
	})
}

func TestWorkflowG06PauseFencesStagedDispatch(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref, plan := g06Setup(t, store, 2, 1, 2)
		g02Report(t, c, ref, "check-000", 1, g02Result, true, nil)
		writer := w05Open(t, c, false)
		called := false
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return g02Look(ctx, plan, OperationAdvance{}, func(turn OperationTurn) error {
				if called {
					return nil
				}
				called = true
				if turn.Run.Children[1].Status != OperationRunning {
					return errors.New("look failed to stage dispatch")
				}
				g06Intervene(t, writer, ref, "check-001", OperationPauseChild)
				return nil
			})
		}
		pollWorkflow(t, c, 1, 1)
		due, _ := w04Due(t, c, ref)
		run := g06Read(t, c, ref)
		if actions, joins := g02Actions(t, c, ref); !called || due.Failures != 0 || due.Leased || run.Controls["check-001"] != OperationChildPaused ||
			run.Children[1].Attempt != 0 || len(actions) != 1 || joins != 0 {
			t.Fatalf("stale dispatch settled: due=%+v run=%+v actions=%+v joins=%d", due, run, actions, joins)
		}
		c = g03Restart(t, c)
		pollWorkflow(t, c, 1, 1)
		if run := g06Read(t, c, ref); run.Children[1].Attempt != 0 || run.Controls["check-001"] != OperationChildPaused {
			t.Fatalf("recovered stale dispatch bypassed pause: %+v", run)
		}
	})
}

// Fix the external writer's clock at the same instant as the timer look.
// SQLite's clock returns microseconds while PostgreSQL's returns a timestamp.
type g06DeadlineStore struct {
	g02FinishClock
	sqlite bool
}

func (s g06DeadlineStore) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.g02FinishClock.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return g06DeadlineTx{Tx: tx, at: s.at, sqlite: s.sqlite}, nil
}

type g06DeadlineTx struct {
	Tx
	at     time.Time
	sqlite bool
}

func (tx g06DeadlineTx) QueryRow(ctx context.Context, q string, args ...any) ScanRow {
	if q == "SELECT clock_timestamp()" {
		if tx.sqlite {
			return tx.Tx.QueryRow(ctx, "SELECT $1", tx.at.UnixMicro())
		}
		return tx.Tx.QueryRow(ctx, "SELECT $1::timestamptz", tx.at)
	}
	return tx.Tx.QueryRow(ctx, q, args...)
}

func TestWorkflowG06TimeoutRacesOperatorAndCompletion(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		cutoff := w08StoreTime(t, c).Add(time.Hour)
		plan := g02Plan(2, cutoff.Add(500*time.Nanosecond))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 1, MaxAttempts: 2, Owner: "operations"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
		pollWorkflow(t, c, 1, 1)
		const running = "check-000"
		g06Intervene(t, c, ref, running, OperationPauseChild)
		g06Intervene(t, c, ref, "check-001", OperationPauseChild)
		version := g06Read(t, c, ref).Version
		writer := w05Open(t, c, false)
		clock := g06DeadlineStore{g02FinishClock{Storage: writer.db, at: cutoff}, store == "sqlite"}
		g02SetStorage(t, writer, clock)
		called := false
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return g02Look(ctx, plan, OperationAdvance{}, func(turn OperationTurn) error {
				if called {
					return nil
				}
				called = true
				if !turn.Joining {
					return errors.New("timeout join was not staged")
				}
				_, err := writer.InterveneOperationChild(ctx, ref, "A", running, g06Request(OperationCancelChild, version))
				if !errors.Is(err, ErrOperationInterventionInactive) {
					return fmt.Errorf("cancel at the deadline: %v", err)
				}
				ok, err := writer.FinishOperationChild(ctx, ref, "A", running, 1, g02Result)
				if ok || !errors.Is(err, ErrOperationAttemptInactive) {
					return fmt.Errorf("finish at the deadline: accepted=%t err=%v", ok, err)
				}
				return nil
			})
		}
		// The writers reach the stored cutoff first. The timer's timestamp
		// advances one microsecond to reach the frozen plan deadline.
		g02TurnAt(t, c, ref, cutoff.Add(time.Microsecond))
		c = g03Restart(t, c)
		run := g06Read(t, c, ref)
		actions, joins := g02Actions(t, c, ref)
		if !called || !run.Joined || run.Version != version+1 || len(actions) != 2 || joins != 1 ||
			actions[1].Kind != OperationStopAttempt || actions[1].Child.ID != running || actions[1].Reason != "child_deadline" {
			t.Fatalf("timeout failed to settle exactly once: called=%t run=%+v actions=%+v joins=%d", called, run, actions, joins)
		}
		for _, child := range run.Children {
			if child.Status != OperationFailed || child.Reason != "child_deadline" || run.Controls[child.ID] != "" || child.Finish != nil {
				t.Fatalf("timeout lost to pause, cancel, or completion: %+v", child)
			}
		}
		if history := g06Audit(t, c, ref, 0, 10); len(history) != 2 || history[0].Action != OperationPauseChild || history[1].Action != OperationPauseChild {
			t.Fatalf("rejected action leaked into the audit history: %+v", history)
		}
	})
}

func TestWorkflowG06CancelBeforeTimeout(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref, plan := g06Setup(t, store, 2, 1, 2)
		const child = "check-000"
		db := c.db
		clock := g06DeadlineStore{g02FinishClock{Storage: db, at: plan.Deadline.Add(-time.Microsecond)}, store == "sqlite"}
		g02SetStorage(t, c, clock)
		cancel := g06Intervene(t, c, ref, child, OperationCancelChild)
		g02SetStorage(t, c, db)
		c = g03Restart(t, c)
		g02TurnAt(t, c, ref, plan.Deadline)
		g02Report(t, c, ref, child, 1, g02Result, false, ErrOperationAttemptInactive)
		run := g06Read(t, c, ref)
		actions, joins := g02Actions(t, c, ref)
		if !run.Joined || run.Version != cancel.Version+1 || run.Children[0].Status != OperationCancelled ||
			run.Children[0].Reason != "operator_cancel" || run.Children[1].Reason != "child_deadline" ||
			len(actions) != 2 || joins != 1 || actions[1].Kind != OperationStopAttempt || actions[1].Reason != "operator_cancel" {
			t.Fatalf("timeout overwrote accepted cancellation: run=%+v actions=%+v joins=%d", run, actions, joins)
		}
	})
}

func TestWorkflowG06ValidationAndScope(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref, _ := g06Setup(t, store, 2, 1, 2)
		version := g06Read(t, c, ref).Version
		foreign := ref
		foreign.Namespace = "other"
		for _, tc := range []struct {
			name    string
			parent  ChildRef
			request OperationIntervention
			want    error
		}{
			{"blank actor", ref, OperationIntervention{OperationPauseChild, " ", "reason", version}, nil},
			{"blank reason", ref, OperationIntervention{OperationPauseChild, "actor", " ", version}, nil},
			{"missing version", ref, g06Request(OperationPauseChild, 0), nil},
			{"unknown action", ref, g06Request("unknown", version), nil},
			{"cross-namespace", foreign, g06Request(OperationPauseChild, version), ErrOperationInterventionInactive},
			{"stale version", ref, g06Request(OperationPauseChild, version+1), ErrOperationVersionConflict},
			{"no pause", ref, g06Request(OperationResumeChild, version), ErrOperationInterventionInactive},
			{"running retry", ref, g06Request(OperationRetryChild, version), ErrOperationInterventionInactive},
		} {
			record, err := c.InterveneOperationChild(t.Context(), tc.parent, "A", "check-000", tc.request)
			if record.Version != 0 || err == nil || (tc.want != nil && !errors.Is(err, tc.want)) {
				t.Fatalf("%s: record=%+v err=%v", tc.name, record, err)
			}
		}
		if run := g06Read(t, c, ref); run.Version != version || run.Controls["check-000"] != "" || len(g06Audit(t, c, ref, 0, 10)) != 0 {
			t.Fatalf("refused requests changed the run: %+v", run)
		}
		record := g06Intervene(t, c, ref, "check-001", OperationCancelChild)
		if record.Before.Attempt != 0 || record.After.Control != "" || record.After.Status != OperationCancelled {
			t.Fatalf("queued cancel requested a stop: %+v", record)
		}
		if history := g06Audit(t, c, foreign, 0, 10); len(history) != 0 {
			t.Fatalf("intervention visible outside its namespace: %+v", history)
		}
		reviewed := g06Read(t, c, ref).Version
		g02Report(t, c, ref, "check-000", 1, g02Result, true, nil)
		request := g06Request(OperationCancelChild, reviewed)
		if _, err := c.InterveneOperationChild(t.Context(), ref, "A", "check-000", request); !errors.Is(err, ErrOperationVersionConflict) {
			t.Fatalf("completion did not invalidate the reviewed version: %v", err)
		}
		request.ExpectedVersion++
		if _, err := c.InterveneOperationChild(t.Context(), ref, "A", "check-000", request); !errors.Is(err, ErrOperationInterventionInactive) {
			t.Fatalf("cancellation overwrote a successful completion: %v", err)
		}
		if history := g06Audit(t, c, ref, 0, 10); len(history) != 1 || history[0].Version != record.Version {
			t.Fatalf("refused cancellations changed the audit history: %+v", history)
		}
		pollWorkflow(t, c, 1, 1)
		if actions, joins := g02Actions(t, c, ref); len(actions) != 1 || joins != 1 {
			t.Fatalf("queued cancel issued an unexpected action: actions=%+v joins=%d", actions, joins)
		}
	})
}

func BenchmarkWorkflowG06Intervention(b *testing.B) {
	stores := []string{"sqlite", "postgres"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = []string{"sqlite"}
	}
	for _, store := range stores {
		for _, size := range []int{5, 20, 100} {
			b.Run(fmt.Sprintf("%s/%d", store, size), func(b *testing.B) {
				c, ref, _ := g06Setup(b, store, size, 1, 2)
				request := g06Request(OperationPauseChild, g06Read(b, c, ref).Version)
				originalVersion := request.ExpectedVersion
				b.ReportAllocs()
				for b.Loop() {
					record, err := c.InterveneOperationChild(b.Context(), ref, "A", "check-001", request)
					if err != nil || record.Version != request.ExpectedVersion+1 {
						b.Fatalf("intervention: record=%+v err=%v", record, err)
					}
					request.ExpectedVersion = record.Version
					if request.Action == OperationPauseChild {
						request.Action = OperationResumeChild
					} else {
						request.Action = OperationPauseChild
					}
				}
				run := g06Read(b, c, ref)
				tail := g06Audit(b, c, ref, run.Version-1, 1)
				if run.Version-originalVersion != int64(b.N) || len(tail) != 1 || tail[0].Version != run.Version ||
					(tail[0].After.Control == OperationChildPaused) != (b.N%2 != 0) {
					b.Fatalf("lost intervention: version=%d start=%d tail=%+v", run.Version, originalVersion, tail)
				}
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "interventions/s")
			})
		}
	}
}
