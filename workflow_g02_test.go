package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestWorkflowG02Migration(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref := g01Workflow(t, store)
		p := g01Plan("A", nowUTC().Add(2*LoopEvery))
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return nil, FreezeOperationPlan(ctx, p)
		}
		pollWorkflow(t, c, 1, 1)
		w05Exec(t, c, `DROP TABLE IF EXISTS loom_operation_runs`)
		plan, err := c.MigrationPlan(t.Context())
		if err != nil || !slices.ContainsFunc(plan.Changes, func(change MigrationChange) bool {
			return change.Object == "loom_operation_runs" && change.Action == "create_table"
		}) {
			t.Fatalf("legacy store migration must create loom_operation_runs: changes=%v err=%v", plan.Changes, err)
		}
		for range 2 {
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if plan, err := c.MigrationPlan(t.Context()); err != nil || plan.Status != "current" {
			t.Fatalf("migration did not converge: %+v err=%v", plan, err)
		}
		g01Read(t, c, ref, p.ID, true)
	})
}

type g02WorkCommand struct {
	CommandBase
	Action OperationAction
}

func (*g02WorkCommand) LoomCommand() string { return "RecordChildAction" }

type g02JoinedCommand struct{ CommandBase }

func (*g02JoinedCommand) LoomCommand() string { return "RecordJoin" }

type g02WorkEvent struct{ Action OperationAction }

func (*g02WorkEvent) LoomEvent() string { return "ChildActionRecorded" }

type g02JoinedEvent struct{}

func (*g02JoinedEvent) LoomEvent() string { return "OperationJoined" }

func g02Client(t testing.TB, store string) *Client {
	t.Helper()
	c := workflowClient(t, store)
	c.log = slog.New(slog.DiscardHandler)
	item := c.reg.Aggregates[0]
	item.NewState = func() AggregateState { return &handoffState{} }
	item.Commands = []*CommandDef{{
		Name: "RecordJoin", Emits: []string{"OperationJoined"},
		Handle: func(context.Context, AggregateState, Command) ([]any, error) { return []any{&g02JoinedEvent{}}, nil },
	}}
	work := &AggregateDef{
		Name:     "Work",
		NewState: func() AggregateState { return &handoffState{} },
		Commands: []*CommandDef{{
			Name: "RecordChildAction", Emits: []string{"ChildActionRecorded"},
			Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
				return []any{&g02WorkEvent{Action: cmd.(*g02WorkCommand).Action}}, nil
			},
		}},
	}
	c.reg.Aggregates = append(c.reg.Aggregates, work)
	c.reg.Events = []*EventDef{
		{Name: "OperationJoined", New: func() any { return &g02JoinedEvent{} }},
		{Name: "ChildActionRecorded", New: func() any { return &g02WorkEvent{} }},
	}
	return c
}

func g02Plan(size int, deadline time.Time) OperationPlan {
	plan := g01Plan("A", deadline)
	plan.Groups = []OperationGroup{{ID: "build", Heading: "Build"}, {ID: "quality", Heading: "Quality"}}
	for i := range size {
		group := &plan.Groups[i%2]
		group.Children = append(group.Children, OperationChild{ID: fmt.Sprintf("check-%03d", i), Requirement: OperationRequired})
	}
	return plan
}

func g02Look(ctx context.Context, plan OperationPlan, opts OperationAdvance, beforeDone func(OperationTurn) error) ([]Command, error) {
	if _, found, err := LoadOperationPlan(ctx, plan.ID); err != nil {
		return nil, err
	} else if !found {
		if err := FreezeOperationPlan(ctx, plan); err != nil {
			return nil, err
		}
	}
	looking := LookingAt(ctx)
	base := CommandBase{Namespace: looking.Namespace, AggregateID: looking.ID}
	turn, err := AdvanceOperation(ctx, plan.ID, opts, func(action OperationAction) (Command, error) {
		return &g02WorkCommand{CommandBase: base, Action: action}, nil
	})
	if err != nil {
		return nil, err
	}
	if beforeDone != nil {
		if err := beforeDone(turn); err != nil {
			return nil, err
		}
	}
	// Exercise the durable guard even when the product says it wants to
	// close early. The runtime retains the loop while a run is open.
	LookDone(ctx)
	if turn.Joining {
		return []Command{&g02JoinedCommand{CommandBase: base}}, nil
	}
	return nil, nil
}

func g02Seed(t testing.TB, c *Client) ChildRef {
	t.Helper()
	return ChildRef{Aggregate: "Item", Namespace: "ns", ID: seedWorkflow(t, c, nowUTC().Add(-time.Minute))}
}

func g02Read(t testing.TB, c *Client, ref ChildRef) OperationRun {
	t.Helper()
	run, found, err := c.OperationRun(t.Context(), ref, "A")
	if err != nil || !found {
		t.Fatalf("read operation: found=%t err=%v", found, err)
	}
	return run
}

func g02Status(run OperationRun, status OperationChildStatus) []string {
	var ids []string
	for _, child := range run.Children {
		if child.Status == status {
			ids = append(ids, child.ID)
		}
	}
	return ids
}

func g02Report(t testing.TB, c *Client, ref ChildRef, child string, attempt int, result OperationFinish, accepted bool, wantErr error) {
	t.Helper()
	ok, err := c.FinishOperationChild(t.Context(), ref, "A", child, attempt, result)
	if ok != accepted || !errors.Is(err, wantErr) {
		t.Fatalf("finish %s/%d: accepted=%t err=%v, want %t / %v", child, attempt, ok, err, accepted, wantErr)
	}
}

var g02Result = OperationFinish{Result: json.RawMessage(`{"evidence":"synthetic"}`)}

func g02Actions(t *testing.T, c *Client, ref ChildRef) (actions []OperationAction, joins int) {
	t.Helper()
	events, err := c.readLog(t.Context(), c.db, 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		if event.AggregateID != ref.ID || event.Namespace != ref.Namespace {
			continue
		}
		switch event.Type {
		case "OperationJoined":
			joins++
		case "ChildActionRecorded":
			var recorded g02WorkEvent
			if err := json.Unmarshal(event.raw, &recorded); err != nil {
				t.Fatal(err)
			}
			actions = append(actions, recorded.Action)
		}
	}
	return actions, joins
}

// A manual poll can return while the PostgreSQL notifier is still using
// c.db. Let it finish before installing or restoring a test adapter.
func g02SetStorage(t *testing.T, c *Client, storage Storage) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	awaitBackground(t, ctx, "workflow log notifier to become idle", func() bool {
		c.notifyMu.Lock()
		defer c.notifyMu.Unlock()
		if c.notifying {
			return false
		}
		c.db = storage
		return true
	})
}

func g02TurnAt(t *testing.T, c *Client, ref ChildRef, at time.Time) {
	t.Helper()
	// The claim uses the live clock before w08TurnClock supplies the
	// synthetic turn time. Use a fixed past instant so a wall-clock step
	// between scheduling and claiming cannot postpone this forced turn.
	w05Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE service=$2 AND aggregate_type=$3 AND namespace=$4 AND aggregate_id=$5`,
		time.Unix(0, 0).UTC(), c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID)
	db := c.db
	g02SetStorage(t, c, w08TurnClock{Storage: db, at: func() time.Time { return at }})
	defer g02SetStorage(t, c, db)
	pollWorkflow(t, c, 1, 1)
}

func TestWorkflowG02HundredChildrenAcrossRestart(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		const size, limit = 100, 7
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		plan := g02Plan(size, w08StoreTime(t, c).Add(time.Hour))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: limit, MaxAttempts: 2, Owner: "operations"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
		pollWorkflow(t, c, 1, 1)
		run := g02Read(t, c, ref)
		if got := len(g02Status(run, OperationQueued)); got != size-limit {
			t.Fatalf("queued %d children, want %d", got, size-limit)
		}
		g02Report(t, c, ref, "check-099", 1, g02Result, false, ErrOperationAttemptInactive)
		c = w05Open(t, c, true) // A stopped runner leaves 93 children unstarted.
		opts = OperationAdvance{}
		for done := 0; done < size; {
			run = g02Read(t, c, ref)
			running := g02Status(run, OperationRunning)
			if len(running) != min(limit, size-done) || run.Joined {
				t.Fatalf("after %d finishes: running=%v joined=%t", done, running, run.Joined)
			}
			for _, id := range slices.Backward(running) {
				g02Report(t, c, ref, id, 1, g02Result, true, nil)
				g02Report(t, c, ref, id, 1, g02Result, false, nil)
			}
			done += len(running)
			if done == 7*7 || done == size {
				c = w05Open(t, c, true) // Replies committed. The next process polls the durable wake.
			}
			pollWorkflow(t, c, 1, 1)
		}
		run = g02Read(t, c, ref)
		if !run.Joined || len(g02Status(run, OperationSucceeded)) != size {
			t.Fatalf("joined=%t succeeded=%d", run.Joined, len(g02Status(run, OperationSucceeded)))
		}
		g01Due(t, c, ref) // A parent command can generate a final look at the joined run.
		pollWorkflow(t, c, 1, 1)
		if _, active := w04Due(t, c, ref); active {
			t.Fatal("joined parent should retire")
		}
		g02Report(t, c, ref, "check-000", 1, OperationFinish{Result: json.RawMessage(`{"conflict":true}`)}, false, nil)
		actions, joins := g02Actions(t, c, ref)
		dispatched := make(map[string]bool)
		for _, action := range actions {
			if action.Kind != OperationStartAttempt || action.Child.Attempt != 1 || dispatched[action.Child.ID] {
				t.Fatalf("unexpected or duplicate action: %+v", action)
			}
			dispatched[action.Child.ID] = true
		}
		if len(actions) != size || joins != 1 {
			t.Fatalf("recorded %d starts and %d joins", len(actions), joins)
		}
	})
}

func TestWorkflowG02RetryOneChildAndDependencyFailure(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		now := w08StoreTime(t, c)
		plan := g01Plan("A", now.Add(time.Hour))
		retryAt := now.Add(10 * time.Minute)
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 2, Owner: "operations"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
		pollWorkflow(t, c, 1, 1)
		if running := g02Status(g02Read(t, c, ref), OperationRunning); !slices.Equal(running, []string{"compile", "perf"}) {
			t.Fatalf("dependency dispatch: %v", running)
		}
		failure := OperationFinish{Failure: &WorkflowFailure{
			Class: FailureInfrastructure, Code: "runner_lost", Remedy: "retry with another runner", RetryAt: retryAt,
		}}
		g02Report(t, c, ref, "perf", 1, g02Result, true, nil)
		g02Report(t, c, ref, "compile", 1, failure, true, nil)
		c = w05Open(t, c, true)
		opts = OperationAdvance{}
		pollWorkflow(t, c, 1, 1)
		run := g02Read(t, c, ref)
		due, _ := w04Due(t, c, ref)
		if !slices.Equal(g02Status(run, OperationRetryWait), []string{"compile"}) || len(g02Status(run, OperationRunning)) != 0 ||
			!sameWaits(due.Waits, []Wait{{Name: "loom.operation:A", Owner: "operations", Deadline: retryAt}}) {
			t.Fatalf("retry timer and state: run=%+v due=%+v", run, due)
		}
		g02TurnAt(t, c, ref, retryAt)
		run = g02Read(t, c, ref)
		if running := g02Status(run, OperationRunning); !slices.Equal(running, []string{"compile"}) || run.Children[0].Attempt != 2 {
			t.Fatalf("retry should start only compile/2: %+v", run)
		}
		g02Report(t, c, ref, "compile", 1, g02Result, false, nil) // old success cannot replace the failed attempt
		g02Report(t, c, ref, "compile", 2, failure, true, nil)    // budget exhausted
		c = w05Open(t, c, true)
		pollWorkflow(t, c, 1, 1)
		run = g02Read(t, c, ref)
		if !run.Joined || !slices.Equal(g02Status(run, OperationFailed), []string{"compile", "unit", "integration", "compat"}) {
			t.Fatalf("final failure must unblock the join and fail dependents: %+v", run)
		}
		for _, child := range run.Children[1:4] {
			if child.Reason != "dependency_failed" || child.Attempt != 0 {
				t.Fatalf("dependent should never dispatch: %+v", child)
			}
		}
		actions, joins := g02Actions(t, c, ref)
		if len(actions) != 3 || joins != 1 || actions[2].Child.ID != "compile" || actions[2].Child.Attempt != 2 {
			t.Fatalf("actions=%+v joins=%d", actions, joins)
		}
	})
}

func TestWorkflowG02ClosePoliciesAcrossRestart(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, mode := range []OperationCloseMode{OperationCloseCancel, OperationCloseWait, OperationCloseTransfer} {
			t.Run(string(mode), func(t *testing.T) {
				c := g02Client(t, store)
				ref := g02Seed(t, c)
				now := w08StoreTime(t, c)
				plan := g02Plan(4, now.Add(time.Hour))
				opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 2, Owner: "operations"}}
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
				pollWorkflow(t, c, 1, 1)
				c = w05Open(t, c, true)
				running := g02Status(g02Read(t, c, ref), OperationRunning)
				if len(running) != 2 {
					t.Fatalf("running before close: %v", running)
				}
				close := OperationClose{Mode: mode}
				if mode == OperationCloseTransfer {
					close.Owner = "handoff-team"
				}
				if mode == OperationCloseWait {
					close.Deadline = now.Add(20 * time.Minute)
				}
				opts = OperationAdvance{Close: &close}
				if err := c.WakeLoop(t.Context(), ref.Aggregate, ref.Namespace, ref.ID); err != nil {
					t.Fatal(err)
				}
				pollWorkflow(t, c, 1, 1)
				c = w05Open(t, c, true)
				opts = OperationAdvance{}
				run := g02Read(t, c, ref)
				if run.Close == nil || run.Close.Mode != mode || run.Close.Owner != close.Owner || !run.Close.Deadline.Equal(close.Deadline) {
					t.Fatalf("closure plan lost: %+v", run.Close)
				}
				if mode == OperationCloseWait {
					due, active := w04Due(t, c, ref)
					if !active || run.Joined || len(g02Status(run, OperationRunning)) != 2 ||
						!sameWaits(due.Waits, []Wait{{Name: "loom.operation:A", Owner: "operations", Deadline: close.Deadline}}) {
						t.Fatalf("draining wait: active=%t run=%+v due=%+v", active, run, due)
					}
					g02Report(t, c, ref, running[0], 1, g02Result, true, nil)
					pollWorkflow(t, c, 1, 1)
					if g02Read(t, c, ref).Joined {
						t.Fatal("joined before remaining running child or wait deadline")
					}
					g02TurnAt(t, c, ref, close.Deadline)
					run = g02Read(t, c, ref)
					if !slices.Equal(g02Status(run, OperationSucceeded), []string{running[0]}) || len(g02Status(run, OperationCancelled)) != 3 {
						t.Fatalf("bounded disposal: %+v", run)
					}
					g02Report(t, c, ref, running[0], 1, g02Result, false, nil)
				}
				if !run.Joined {
					t.Fatalf("close did not join: %+v", run)
				}
				g02Report(t, c, ref, running[1], 1, g02Result, false, ErrOperationAttemptInactive)
				g01Due(t, c, ref)
				pollWorkflow(t, c, 1, 1)
				if _, active := w04Due(t, c, ref); active {
					t.Fatal("closed parent should retire")
				}
				actions, joins := g02Actions(t, c, ref)
				if joins != 1 {
					t.Fatalf("got %d parent transitions", joins)
				}
				after := actions[2:]
				switch mode {
				case OperationCloseCancel:
					if len(after) != 2 || len(g02Status(run, OperationCancelled)) != 4 {
						t.Fatalf("cancel: %+v, actions=%+v", run, after)
					}
					for i, action := range after {
						if action.Kind != OperationStopAttempt || action.Child.ID != running[i] || action.Child.Attempt != 1 {
							t.Fatalf("cancel targeted wrong attempt: %+v", action)
						}
					}
				case OperationCloseWait:
					if len(after) != 1 || after[0].Kind != OperationStopAttempt || after[0].Child.ID != running[1] || after[0].Reason != "parent_wait_deadline" {
						t.Fatalf("wait: %+v", after)
					}
				case OperationCloseTransfer:
					if len(after) != 4 || len(g02Status(run, OperationTransferred)) != 4 {
						t.Fatalf("transfer: %+v, actions=%+v", run, after)
					}
					for i, action := range after {
						if action.Kind != OperationHandOffChild || action.Owner != close.Owner || action.Child.ID != run.Children[i].ID ||
							action.Child.Attempt != run.Children[i].Attempt {
							t.Fatalf("transfer lost owner, child or attempt: %+v", action)
						}
					}
				}
			})
		}
	})
}

func TestWorkflowG02RollbackAndCommitReplay(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		plan := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 1, Owner: "operations"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
		db := c.db
		fault := &w04FaultStore{Storage: db, match: func(q string, _ []any) bool {
			return strings.Contains(q, "UPDATE loom_loop_due SET looked_at=")
		}}
		g02SetStorage(t, c, fault)
		pollWorkflow(t, c, 1, 1)
		g02SetStorage(t, c, db)
		if !fault.injected {
			t.Fatal("dispatch settlement was not interrupted")
		}
		c = w05Open(t, c, true)
		g01Read(t, c, ref, plan.ID, false)
		if _, found, err := c.OperationRun(t.Context(), ref, plan.ID); found || err != nil {
			t.Fatalf("interrupted dispatch leaked a run: found=%t err=%v", found, err)
		}
		if actions, joins := g02Actions(t, c, ref); len(actions) != 0 || joins != 0 {
			t.Fatalf("interrupted dispatch leaked events: actions=%v joins=%d", actions, joins)
		}
		g01Due(t, c, ref)
		pollWorkflow(t, c, 1, 1)
		running := g02Status(g02Read(t, c, ref), OperationRunning)
		if len(running) != 2 {
			t.Fatalf("retry dispatched %v", running)
		}
		db = c.db
		fault = &w04FaultStore{Storage: db, match: func(q string, _ []any) bool {
			return strings.Contains(q, "SET wake_version=wake_version+1")
		}}
		g02SetStorage(t, c, fault)
		if ok, err := c.FinishOperationChild(t.Context(), ref, plan.ID, running[0], 1, g02Result); ok || err == nil || !fault.injected {
			t.Fatalf("finish and wake interruption: ok=%t err=%v injected=%t", ok, err, fault.injected)
		}
		g02SetStorage(t, c, db)
		if statuses := g02Status(g02Read(t, c, ref), OperationRunning); len(statuses) != 2 {
			t.Fatalf("interrupted finish was recorded: still running %v", statuses)
		}
		g02Report(t, c, ref, running[0], 1, g02Result, true, nil)
		g02Report(t, c, ref, running[1], 1, g02Result, true, nil)

		for _, loseAck := range []bool{false, true} {
			fault = &w04FaultStore{Storage: c.db, loseAck: loseAck, match: func(q string, _ []any) bool {
				return strings.Contains(q, "UPDATE loom_loop_due SET looked_at=") || strings.Contains(q, "DELETE FROM loom_loop_due")
			}}
			g02SetStorage(t, c, fault)
			pollWorkflow(t, c, 1, 1)
			g02SetStorage(t, c, fault.Storage)
			if !fault.injected {
				t.Fatalf("join fault not reached: lost ack=%t", loseAck)
			}
			c = w05Open(t, c, true)
			actions, joins := g02Actions(t, c, ref)
			wantJoins := 0
			if loseAck {
				wantJoins = 1
			}
			if len(actions) != 2 || joins != wantJoins || g02Read(t, c, ref).Joined != loseAck {
				t.Fatalf("join fault broke atomicity: lost ack=%t actions=%v joins=%d", loseAck, actions, joins)
			}
			g01Due(t, c, ref)
		}
		pollWorkflow(t, c, 1, 1)
		if actions, joins := g02Actions(t, c, ref); len(actions) != 2 || joins != 1 {
			t.Fatalf("restart duplicated a committed join: actions=%v joins=%d", actions, joins)
		}
	})
}

func TestWorkflowG02FinishRacesCloseAndDuplicate(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		plan := g02Plan(4, w08StoreTime(t, c).Add(time.Hour))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 1, Owner: "operations"}}
		var raceFinish func(OperationTurn) error
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, raceFinish) }
		pollWorkflow(t, c, 1, 1)
		running := g02Status(g02Read(t, c, ref), OperationRunning)
		if len(running) != 2 {
			t.Fatalf("before racing finish: running %v", running)
		}
		writer := w05Open(t, c, false)
		foreign := ref
		foreign.Namespace = "other"
		g02Report(t, writer, foreign, running[0], 1, g02Result, false, ErrOperationAttemptInactive)
		if _, found, err := writer.OperationRun(t.Context(), foreign, "A"); err != nil || found {
			t.Fatalf("cross-namespace read: found=%t err=%v", found, err)
		}

		opts = OperationAdvance{Close: &OperationClose{Mode: OperationCloseCancel}}
		raceFinish = func(turn OperationTurn) error {
			if !turn.Joining {
				return errors.New("close was not staged")
			}
			raceFinish = nil
			type response struct {
				ok  bool
				err error
			}
			start := make(chan struct{})
			finishes := make(chan response, 2)
			for range 2 {
				go func() {
					<-start
					ok, err := writer.FinishOperationChild(t.Context(), ref, "A", running[0], 1, g02Result)
					finishes <- response{ok, err}
				}()
			}
			close(start)
			first, second := <-finishes, <-finishes
			if first.ok == second.ok || first.err != nil || second.err != nil {
				return fmt.Errorf("duplicate finish race: %+v and %+v", first, second)
			}
			return nil
		}
		if err := c.WakeLoop(t.Context(), ref.Aggregate, ref.Namespace, ref.ID); err != nil {
			t.Fatal(err)
		}
		pollWorkflow(t, c, 1, 1)
		if raceFinish != nil {
			t.Fatal("finishes did not race the close")
		}
		due, _ := w04Due(t, c, ref)
		actions, joins := g02Actions(t, c, ref)
		if due.Failures != 0 || due.Leased || len(actions) != 2 || joins != 0 {
			t.Fatalf("stale close settled: due=%+v actions=%+v joins=%d", due, actions, joins)
		}
		c = w05Open(t, c, true)
		pollWorkflow(t, c, 1, 1)
		actions, joins = g02Actions(t, c, ref)
		run := g02Read(t, c, ref)
		if len(actions) != 3 || joins != 1 || !run.Joined || !slices.Equal(g02Status(run, OperationSucceeded), []string{running[0]}) ||
			actions[2].Kind != OperationStopAttempt || actions[2].Child.ID != running[1] {
			t.Fatalf("finish should win before retried close: run=%+v actions=%+v joins=%d", run, actions, joins)
		}
	})
}

func TestWorkflowG02ReclaimedDispatch(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		next := w05Open(t, c, false)
		plan := g02Plan(4, w08StoreTime(t, c).Add(time.Hour))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 1, MaxAttempts: 2, Owner: "operations"}}
		look := func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
		reclaimed := false
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			stale := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 3, MaxAttempts: 1, Owner: "old-worker"}}
			return g02Look(ctx, plan, stale, func(OperationTurn) error {
				w05Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, nowUTC().Add(-time.Minute), ref.ID)
				c.reg.Aggregates[0].Look = look
				pollWorkflow(t, next, 1, 1)
				reclaimed = true
				return nil
			})
		}
		pollWorkflow(t, c, 1, 1)
		run := g02Read(t, c, ref)
		actions, joins := g02Actions(t, c, ref)
		if !reclaimed || len(actions) != 1 || joins != 0 || run.Dispatch != opts.Dispatch || len(g02Status(run, OperationRunning)) != 1 {
			t.Fatalf("stale dispatcher affected a replacement: reclaimed=%t run=%+v actions=%+v joins=%d", reclaimed, run, actions, joins)
		}
	})
}

// Advance just the finish transaction's observed store clock; the child
// remains running in the real store until the parent consumes its timer.
type g02FinishClock struct {
	Storage
	at time.Time
}

func (s g02FinishClock) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return g02FinishClockTx{Tx: tx, at: s.at}, nil
}

type g02FinishClockTx struct {
	Tx
	at time.Time
}

func (tx g02FinishClockTx) QueryRow(ctx context.Context, query string, args ...any) ScanRow {
	if query == `SELECT clock_timestamp() < $1::timestamptz` {
		return tx.Tx.QueryRow(ctx, `SELECT $2::timestamptz < $1::timestamptz`, append(args, tx.at)...)
	}
	return tx.Tx.QueryRow(ctx, query, args...)
}

func TestWorkflowG02ChildDeadlineAndInvalidFinish(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		now := w08StoreTime(t, c)
		plan := g02Plan(2, now.Add(time.Hour))
		first := &plan.Groups[0].Children[0]
		first.Deadline = now.Add(10 * time.Minute)
		plan.Groups[1].Children[0].DependsOn = []string{first.ID}
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 1, MaxAttempts: 2, Owner: "operations"}}
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
		pollWorkflow(t, c, 1, 1)
		for _, invalid := range []OperationFinish{
			{}, {Result: json.RawMessage(`null`)}, {Result: json.RawMessage(`{`)},
			{Failure: &WorkflowFailure{Class: "", Code: "none", Remedy: "none"}},
			{Result: g02Result.Result, Failure: &WorkflowFailure{Class: FailureWork, Code: "bad", Remedy: "none"}},
		} {
			if ok, err := c.FinishOperationChild(t.Context(), ref, plan.ID, first.ID, 1, invalid); ok || err == nil {
				t.Fatalf("accepted invalid finish: %+v", invalid)
			}
		}
		c = w05Open(t, c, true)
		db := c.db
		g02SetStorage(t, c, g02FinishClock{Storage: db, at: first.Deadline})
		g02Report(t, c, ref, first.ID, 1, g02Result, false, ErrOperationAttemptInactive)
		g02SetStorage(t, c, db)
		if running := g02Status(g02Read(t, c, ref), OperationRunning); !slices.Equal(running, []string{first.ID}) {
			t.Fatalf("late report changed the running attempt: %v", running)
		}
		g02TurnAt(t, c, ref, first.Deadline)
		run := g02Read(t, c, ref)
		if !run.Joined || run.Children[0].Reason != "child_deadline" || run.Children[1].Reason != "dependency_failed" {
			t.Fatalf("deadline did not terminate child and dependent: %+v", run)
		}
		g02Report(t, c, ref, first.ID, 1, g02Result, false, ErrOperationAttemptInactive)
		actions, joins := g02Actions(t, c, ref)
		if len(actions) != 2 || joins != 1 || actions[1].Kind != OperationStopAttempt || actions[1].Child.ID != first.ID {
			t.Fatalf("deadline actions=%+v joins=%d", actions, joins)
		}
	})
}

func BenchmarkWorkflowG02DispatchAndJoin(b *testing.B) {
	stores := []string{"sqlite", "postgres"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = []string{"sqlite"}
	}
	for _, store := range stores {
		for _, size := range []int{5, 20, 100} {
			b.Run(fmt.Sprintf("%s/%d", store, size), func(b *testing.B) {
				c := g02Client(b, store)
				plan := g02Plan(size, nowUTC().Add(time.Hour))
				opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: size, MaxAttempts: 1, Owner: "operations"}}
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
				poll := func() {
					b.Helper()
					if n, err := c.lookDue(b.Context(), 1); n != 1 || err != nil {
						b.Fatalf("poll: claimed=%d err=%v", n, err)
					}
				}
				b.ReportAllocs()
				for b.Loop() {
					ref := g02Seed(b, c)
					poll()
					run := g02Read(b, c, ref)
					for _, child := range run.Children {
						g02Report(b, c, ref, child.ID, 1, g02Result, true, nil)
					}
					poll()
					if !g02Read(b, c, ref).Joined {
						b.Fatal("operation did not join")
					}
					w04Exec(b, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, nowUTC().Add(-time.Second), ref.ID)
					poll()
				}
				b.ReportMetric(float64(size*b.N)/b.Elapsed().Seconds(), "children/s")
			})
		}
	}
}
