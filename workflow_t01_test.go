package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/mesh"
	"github.com/google/uuid"
)

func TestWorkflowT01RecoverySchedule(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		const seed = 280
		trace, outcome := t01RecoverySchedule(t, store, seed)
		replayedTrace, replayedOutcome := t01RecoverySchedule(t, store, seed)
		if trace != replayedTrace || outcome != replayedOutcome {
			t.Fatalf("seed %d replay differed: outcome %q vs %q\n%s\n%s", seed, outcome, replayedOutcome, trace, replayedTrace)
		}
	})
}

func t01RecoverySchedule(t *testing.T, store string, seed uint64) (string, string) {
	t.Helper()
	old := workflowClient(t, store)
	old.log = slog.New(slog.DiscardHandler)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	id := seedWorkflow(t, old, time.Now().Add(-time.Hour))
	const aggregate, namespace = "Item", "ns"
	wait := Wait{Name: "reports", Owner: "review", Deadline: time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)}
	if err := old.Wait(ctx, aggregate, namespace, id, wait); err != nil {
		t.Fatal(err)
	}

	entered, release := make(chan struct{}), make(chan struct{})
	old.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
		close(entered)
		<-release // Deliberately ignores cancellation, as a paused worker could.
		return nil, AskApproval(ctx, Approval{Name: "stale", Role: "owner", What: "approve old report",
			Deadline: wait.Deadline, AtDeadline: AtDeadlineExpire})
	}
	peer := w05Open(t, old, false)
	peer.log = old.log
	audit := CommandBase{Namespace: namespace, AggregateID: uuid.New()}
	seen := []string{}
	reviewAvailable := false
	// Give the competing client its own handler. Both use the same real store.
	peer.reg = &Registry{Service: old.reg.Service, Aggregates: []*AggregateDef{
		{Name: aggregate, Look: func(ctx context.Context) ([]Command, error) {
			told := LookingAt(ctx)
			if !told.Woken || len(told.Inbox) != 2 || !sameWaits(told.Waiting, []Wait{wait}) {
				t.Errorf("look lost a durable wake, message, or wait: %+v", told)
				return nil, fmt.Errorf("invalid look input")
			}
			ids := []string{told.Inbox[0].DeliveryID, told.Inbox[1].DeliveryID}
			seen = append(seen, strings.Join(ids, ","))
			if !reviewAvailable {
				return nil, &WorkflowFailure{Class: FailureInfrastructure, Code: "review_unavailable", Owner: "review",
					RetryAt: wait.Deadline.Add(-time.Minute), Remedy: "retry the interrupted review"}
			}
			StopWaiting(ctx, wait.Name)
			LookDone(ctx)
			return []Command{&w06RecordDecision{CommandBase: audit,
				Decision: w06Decision{Candidate: "A", Action: "report-reviewed", Findings: ids}}}, nil
		}},
		{Name: "Decision", NewState: func() AggregateState { return &retentionAggState{} }, Commands: []*CommandDef{
			{Name: "RecordWorkflowDecision", Emits: []string{"WorkflowDecision"}, Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
				return []any{&cmd.(*w06RecordDecision).Decision}, nil
			}},
		}},
	}, Events: []*EventDef{{Name: "WorkflowDecision", New: func() any { return &w06Decision{} }}}}

	s := faultschedule.New(seed, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
	var oldResult chan error
	defer func() {
		if oldResult != nil {
			close(release)
			<-oldResult
		}
	}()
	s.At(0, "pause original claimant inside look", func(time.Time) error {
		oldResult = make(chan error, 1)
		go func() {
			n, err := old.lookDue(ctx, 1)
			if err == nil && n != 1 {
				err = fmt.Errorf("original worker claimed %d looks", n)
			}
			oldResult <- err
		}()
		select {
		case <-entered:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	s.At(time.Second, "peer cannot take a live claim", func(time.Time) error {
		pollWorkflow(t, peer, 1, 0)
		return nil
	})
	deliver := func(name string, cursor int64) func(time.Time) error {
		return func(time.Time) error {
			w04Deliver(t, peer, ChildRef{aggregate, namespace, id}, w04Delivery(name), cursor)
			return nil
		}
	}
	s.Message(time.Second, "report-1", deliver("report-1", 2), 2*time.Second, 11*time.Second)
	s.Message(2*time.Second, "report-2", deliver("report-2", 1), 0, time.Second)
	s.Message(2*time.Second, "completion notification", func(time.Time) error { return fmt.Errorf("dropped notification was delivered") })
	s.At(loopLease+time.Second, "peer reclaims expired lease and records retry", func(time.Time) error {
		// Translate the logical lease boundary to a real storage precondition
		// without changing the clocks used by the runtime or waiting 30s.
		w05Exec(t, peer, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, time.Now().Add(-time.Minute), id)
		pollWorkflow(t, peer, 1, 1)
		return nil
	})
	s.At(loopLease+2*time.Second, "release stale worker and check fencing", func(time.Time) error {
		close(release)
		err := <-oldResult
		oldResult = nil
		if err != nil {
			return err
		}
		a, err := peer.Approval(ctx, aggregate, namespace, id, "stale")
		if err != nil || a != nil {
			return fmt.Errorf("stale claimant opened approval: %v, err=%v", a, err)
		}
		if db, ok := old.db.(*sqliteStorage); ok {
			return db.db.Close()
		}
		return nil
	})
	s.At(loopLease+3*time.Second, "reopen with retry and inbox on disk", func(time.Time) error {
		peer = w05Open(t, peer, true)
		peer.log = old.log
		due, ok, err := peer.LoopDue(ctx, aggregate, namespace, id)
		if err != nil || !ok || due.Failures != 1 || due.Failure == nil || due.Failure.Code != "review_unavailable" ||
			due.RetryAt == nil || !sameWaits(due.Waits, []Wait{wait}) {
			return fmt.Errorf("restart lost retry or wait: %+v, err=%v", due, err)
		}
		pollWorkflow(t, peer, 1, 0)
		return nil
	})
	const retryAfter = 59 * time.Minute
	s.At(retryAfter, "retry review and commit one decision", func(time.Time) error {
		reviewAvailable = true
		w05Exec(t, peer, `UPDATE loom_loop_due SET workflow_retry_at=$1, next_look=$1 WHERE aggregate_id=$2`, time.Now().Add(-time.Minute), id)
		pollWorkflow(t, peer, 1, 1)
		pollWorkflow(t, peer, 1, 0)
		return nil
	})
	s.Message(retryAfter+time.Second, "report-2 replay after closure", deliver("report-2", 1), 0)
	var trace strings.Builder
	if err := s.Run(func(format string, args ...any) {
		t.Logf(format, args...)
		fmt.Fprintf(&trace, format+"\n", args...)
	}); err != nil {
		t.Fatal(err)
	}
	pollWorkflow(t, peer, 1, 0)
	if !slices.Equal(seen, []string{"report-2,report-1", "report-2,report-1"}) {
		t.Fatalf("failed look and restart saw different inboxes: %v", seen)
	}
	var count int
	if err := peer.db.QueryRow(ctx, `SELECT count(*) FROM loom_events WHERE aggregate_id=$1`, audit.AggregateID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("recorded %d decisions, want one, err=%v", count, err)
	}
	if _, ok, err := peer.LoopDue(ctx, aggregate, namespace, id); ok || err != nil {
		t.Fatalf("completed workflow is still open: %t, err=%v", ok, err)
	}
	return trace.String(), fmt.Sprintf("looks=%v decisions=%d", seen, count)
}

func TestWorkflowT01RealCallbackStillExpires(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := newItemRig(t, workflowClient(t, store))
		r.poll()
		a := r.pending("build")
		s := faultschedule.New(280, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
		s.At(time.Second, "provider finishes with hook withheld", func(time.Time) error {
			hook := r.m.Hook
			r.m.Hook = nil
			defer func() { r.m.Hook = hook }()
			return r.m.Finish(t.Context(), a.JobID, json.RawMessage(`{"tree":"A"}`))
		})
		s.At(10*time.Minute, "deadline passes before delivery", func(time.Time) error {
			r.overdue(a)
			return nil
		})
		outcome := &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(`{"tree":"A"}`)}
		s.Message(time.Second, "delayed job.ended callback", func(time.Time) error {
			return r.deliver(a, a.JobID, mesh.EventJobEnded, outcome)
		}, 10*time.Minute)
		s.At(10*time.Minute+time.Second, "observe expiry", func(time.Time) error {
			if got := r.agent("build"); got.Status != AgentRequested || !got.lateEndRecorded || got.Outcome != nil || got.EndedAt != nil {
				return fmt.Errorf("late hook must record only termination before expiry: %+v", got)
			}
			r.wake()
			if got := r.agent("build"); got.Status != AgentExpired || !got.lateEndRecorded || got.Outcome != nil {
				return fmt.Errorf("late hook prevented expiry: %+v", got)
			}
			r.wait("resolve:build", "delivery")
			return nil
		})
		if err := s.Run(t.Logf); err != nil {
			t.Fatal(err)
		}
	})
}
