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

	"github.com/google/uuid"
)

func TestWorkflowG01PlanMigration(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		w05Exec(t, c, `DROP TABLE IF EXISTS loom_operation_plans`)
		plan, err := c.MigrationPlan(t.Context())
		if err != nil || !slices.ContainsFunc(plan.Changes, func(change MigrationChange) bool {
			return change.Object == "loom_operation_plans" && change.Action == "create_table"
		}) {
			t.Fatalf("legacy store must plan creation of loom_operation_plans: status=%s changes=%v err=%v", plan.Status, plan.Changes, err)
		}
		for range 2 {
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if plan, err := c.MigrationPlan(t.Context()); err != nil || plan.Status != "current" {
			t.Fatalf("migration did not converge: %+v, err=%v", plan, err)
		}
	})
}

func g01Plan(id string, deadline time.Time) OperationPlan {
	return OperationPlan{
		ID: id, Version: OperationPlanVersion, InputDigest: "synthetic:tree-" + id,
		PolicyRevision: "p17", Policy: json.RawMessage(`{ "mode": "two reviewers", "budget": 9007199254740993 }`),
		Deadline: deadline,
		Groups: []OperationGroup{
			{ID: "build", Heading: "Build", Deadline: deadline.Add(-time.Minute), Children: []OperationChild{
				{ID: "compile", Heading: "Compile", Requirement: OperationRequired},
				{ID: "unit", Heading: "Unit tests", Requirement: OperationRequired, DependsOn: []string{"compile"}},
				{ID: "integration", Heading: "Integration tests", Requirement: OperationRequired, DependsOn: []string{"compile"}},
			}},
			{ID: "quality", Heading: "Quality", Children: []OperationChild{
				{ID: "compat", Heading: "Compatibility", Requirement: OperationRequired, DependsOn: []string{"unit", "integration"}},
				{ID: "perf", Heading: "Performance", Requirement: OperationAdvisory, Deadline: deadline.Add(-30 * time.Second)},
			}},
		},
	}
}

func TestWorkflowG01InvalidPlans(t *testing.T) {
	deadline := nowUTC().Add(time.Hour)
	for _, tc := range []struct {
		name string
		edit func(*OperationPlan)
		want string
	}{
		{"unsupported version", func(p *OperationPlan) { p.Version++ }, "unsupported version"},
		{"blank ID", func(p *OperationPlan) { p.ID = " " }, "operation ID"},
		{"missing digest", func(p *OperationPlan) { p.InputDigest = "" }, "input digest"},
		{"missing policy revision", func(p *OperationPlan) { p.PolicyRevision = "" }, "policy revision"},
		{"null policy", func(p *OperationPlan) { p.Policy = json.RawMessage(` null `) }, "non-null JSON"},
		{"malformed policy", func(p *OperationPlan) { p.Policy = json.RawMessage(`{`) }, "non-null JSON"},
		{"missing deadline", func(p *OperationPlan) { p.Deadline = time.Time{} }, "deadline"},
		{"no groups", func(p *OperationPlan) { p.Groups = nil }, "at least one group"},
		{"empty group", func(p *OperationPlan) { p.Groups[0].Children = nil }, "needs children"},
		{"late group", func(p *OperationPlan) { p.Groups[0].Deadline = deadline.Add(time.Second) }, "within the operation"},
		{"late child", func(p *OperationPlan) { p.Groups[0].Children[0].Deadline = deadline }, "after its group"},
		{"duplicate group", func(p *OperationPlan) { p.Groups[1].ID = "build" }, "duplicate"},
		{"duplicate child across groups", func(p *OperationPlan) { p.Groups[1].Children[0].ID = "compile" }, "duplicate"},
		{"group child collision", func(p *OperationPlan) { p.Groups[1].Children[0].ID = "build" }, "duplicate"},
		{"unknown dependency", func(p *OperationPlan) { p.Groups[0].Children[0].DependsOn = []string{"missing"} }, "unknown child"},
		{"heading dependency", func(p *OperationPlan) { p.Groups[0].Children[0].DependsOn = []string{"Build"} }, "unknown child"},
		{"repeated dependency", func(p *OperationPlan) { p.Groups[0].Children[1].DependsOn = []string{"compile", "compile"} }, "repeats dependency"},
		{"self cycle", func(p *OperationPlan) { p.Groups[0].Children[0].DependsOn = []string{"compile"} }, "cycle"},
		{"cross group cycle", func(p *OperationPlan) { p.Groups[0].Children[0].DependsOn = []string{"compat"} }, "cycle"},
		{"unspecified requirement", func(p *OperationPlan) { p.Groups[0].Children[0].Requirement = "" }, "required or advisory"},
		{"contradictory requirements", func(p *OperationPlan) { p.AdvisoryOnly = true }, "cannot contain required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := g01Plan("A", deadline)
			tc.edit(&plan)
			turn := StartLook(LoopState{}, nil, nil, nil, nowUTC())
			err := FreezeOperationPlan(turn.Context(t.Context()), plan)
			if !errors.Is(err, ErrInvalidOperationPlan) || !strings.Contains(err.Error(), tc.want) || turn.said.plan != nil {
				t.Fatalf("invalid plan: staged=%t err=%v, want %q", turn.said.plan != nil, err, tc.want)
			}
		})
	}
	plan := g01Plan("A", deadline)
	for i := range plan.Groups {
		for j := range plan.Groups[i].Children {
			plan.Groups[i].Children[j].Requirement = OperationAdvisory
		}
	}
	turn := StartLook(LoopState{}, nil, nil, nil, nowUTC())
	ctx := turn.Context(t.Context())
	if err := FreezeOperationPlan(ctx, plan); !errors.Is(err, ErrInvalidOperationPlan) {
		t.Fatalf("implicit advisory-only plan: %v", err)
	}
	plan.AdvisoryOnly = true
	if err := FreezeOperationPlan(ctx, plan); err != nil {
		t.Fatalf("explicit advisory-only plan: %v", err)
	}
	if err := FreezeOperationPlan(ctx, plan); err != nil {
		t.Fatalf("staged replay: %v", err)
	}
	plan.ID = "B"
	if err := FreezeOperationPlan(ctx, plan); !errors.Is(err, ErrOperationPlanConflict) {
		t.Fatalf("second plan in same turn: %v", err)
	}
	if err := FreezeOperationPlan(t.Context(), plan); err == nil {
		t.Fatal("staged outside look")
	}
	if _, _, err := LoadOperationPlan(t.Context(), plan.ID); err == nil {
		t.Fatal("look-scoped read outside look")
	}
}

type g01RecordPlan struct {
	CommandBase
	Operation string
	Refuse    bool
}

func (*g01RecordPlan) LoomCommand() string { return "RecordOperationPlan" }

type g01PlanRecorded struct{ Operation string }

func (*g01PlanRecorded) LoomEvent() string { return "OperationPlanRecorded" }

func g01Workflow(t *testing.T, store string) (*Client, ChildRef) {
	t.Helper()
	c := workflowClient(t, store)
	c.reg = retentionTestRegistry(c.reg.Service)
	c.reg.Events = append(c.reg.Events, &EventDef{Name: "OperationPlanRecorded", New: func() any { return &g01PlanRecorded{} }})
	c.reg.Aggregates[0].Commands = []*CommandDef{{
		Name: "RecordOperationPlan", Emits: []string{"OperationPlanRecorded"},
		Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
			record := cmd.(*g01RecordPlan)
			if record.Refuse {
				return nil, errors.New("fixture refused plan command")
			}
			return []any{&g01PlanRecorded{Operation: record.Operation}}, nil
		},
	}}
	id, _ := startWorkflow(t, t.Context(), c, "tenant-a", nowUTC())
	return c, ChildRef{Aggregate: "Workflow", Namespace: "tenant-a", ID: id}
}

func g01Stage(ctx context.Context, plan OperationPlan, refuse bool) ([]Command, error) {
	if err := FreezeOperationPlan(ctx, plan); err != nil {
		return nil, err
	}
	err := AskApproval(ctx, Approval{Name: "review", What: "Review candidate", Role: "reviewer", Deadline: plan.Deadline, AtDeadline: AtDeadlineReject})
	l := LookingAt(ctx)
	return []Command{&g01RecordPlan{CommandBase: CommandBase{Namespace: l.Namespace, AggregateID: l.ID}, Operation: plan.ID, Refuse: refuse}}, err
}

func g01Read(t *testing.T, c *Client, ref ChildRef, id string, found bool) OperationPlan {
	t.Helper()
	p, ok, err := c.OperationPlan(t.Context(), ref.Aggregate, ref.Namespace, ref.ID, id)
	if ok != found || err != nil {
		t.Fatalf("read %v %s: found=%t, want %t, err=%v", ref, id, ok, found, err)
	}
	return p
}

func g01Due(t testing.TB, c *Client, ref ChildRef) {
	t.Helper()
	// These tests force a turn independently of the workflow's schedule.
	// A clock step between this write and the claim must not delay it.
	w05Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE service=$2 AND aggregate_type=$3 AND namespace=$4 AND aggregate_id=$5`,
		time.Unix(0, 0).UTC(), c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID)
}

func g01AssertWrites(t *testing.T, c *Client, ref ChildRef, plan OperationPlan, committed bool) {
	t.Helper()
	g01Read(t, c, ref, plan.ID, committed)
	approvals, err := c.approvalsOf(t.Context(), ref.Aggregate, ref.Namespace, ref.ID)
	if err != nil {
		t.Fatal(err)
	}
	due, ok := w04Due(t, c, ref)
	events := countRows(t, t.Context(), c, "loom_events", "service=$1 AND namespace=$2 AND aggregate_id=$3 AND type='OperationPlanRecorded'",
		c.reg.Service, ref.Namespace, ref.ID)
	if committed {
		wait := Wait{Name: ApprovalWait("review"), Owner: "role:reviewer", Deadline: plan.Deadline}
		if !ok || len(approvals) != 1 || approvals[0].Status != ApprovalOpen || !approvals[0].Deadline.Equal(wait.Deadline) || !sameWaits(due.Waits, []Wait{wait}) || events != 1 {
			t.Fatalf("plan needs exactly one approval, wait and event: due=%+v approvals=%+v events=%d", due, approvals, events)
		}
	} else if !ok || len(approvals) != 0 || len(due.Waits) != 0 || events != 0 {
		t.Fatalf("failed turn leaked writes: due=%+v approvals=%+v events=%d", due, approvals, events)
	}
}

func TestWorkflowG01FreezeAcrossRestart(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref := g01Workflow(t, store)
		deadline := nowUTC().Truncate(time.Second).Add(time.Hour)
		a := g01Plan("A", deadline.In(time.FixedZone("fixture", 10*60*60)))
		review := Wait{Name: "review", Owner: "reviewers", Deadline: deadline}
		g01Read(t, c, ref, a.ID, false)
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			if err := FreezeOperationPlan(ctx, a); err != nil {
				return nil, err
			}
			if _, found, err := LoadOperationPlan(ctx, a.ID); err != nil || found {
				return nil, fmt.Errorf("staged plan must be invisible: found=%t err=%v", found, err)
			}
			a.Groups[0].Heading = "Compile and test"
			a.Groups[0].Children[1].DependsOn[0] = "changed dependency"
			a.Policy[2] = '!'
			return nil, WaitFor(ctx, review)
		}
		g01Due(t, c, ref)
		pollWorkflow(t, c, 1, 1)
		c = w05Open(t, c, true)
		frozen := g01Read(t, c, ref, "A", true)
		want := g01Plan("A", deadline)
		wantRaw, err := encodeOperationPlan(want)
		if err != nil {
			t.Fatal(err)
		}
		gotRaw, err := json.Marshal(frozen)
		if err != nil || string(gotRaw) != string(wantRaw) {
			t.Fatalf("A changed: got %s want %s err=%v", gotRaw, wantRaw, err)
		}
		if due, ok := w04Due(t, c, ref); !ok || !sameWaits(due.Waits, []Wait{review}) {
			t.Fatalf("plan wait did not survive: %+v", due)
		}
		foreign := ref
		foreign.Namespace = "tenant-b"
		g01Read(t, c, foreign, "A", false)
		foreign = ref
		foreign.Aggregate = "OtherWorkflow"
		g01Read(t, c, foreign, "A", false)
		foreign = ref
		foreign.ID = uuid.New()
		g01Read(t, c, foreign, "A", false)
		otherService := w05Open(t, c, false)
		otherService.reg = retentionTestRegistry("other-workflow-service")
		g01Read(t, otherService, ref, "A", false)

		b := g01Plan("B", deadline.Add(time.Hour))
		b.Groups[0].Heading = "Compile and test"
		b.Groups[0].Children[1].Requirement = OperationAdvisory
		b.PolicyRevision, b.Policy = "p18", json.RawMessage(`{"mode":"one reviewer"}`)
		var resumed bool
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			p, found, err := LoadOperationPlan(ctx, "A")
			if err != nil || !found || p.PolicyRevision != "p17" || p.Groups[0].Heading != "Build" || !p.Deadline.Equal(deadline) {
				return nil, fmt.Errorf("restart did not load the frozen A: %+v, %t, %v", p, found, err)
			}
			resumed = true
			StopWaiting(ctx, review.Name)
			LookDone(ctx)
			return nil, FreezeOperationPlan(ctx, b)
		}
		g01Due(t, c, ref)
		pollWorkflow(t, c, 1, 1)
		if _, active := w04Due(t, c, ref); active || !resumed {
			t.Fatalf("final look: resumed=%t active=%t", resumed, active)
		}
		old := g01Read(t, c, ref, "A", true)
		newPlan := g01Read(t, c, ref, "B", true)
		if !old.Deadline.Equal(deadline) || old.Groups[0].Heading != "Build" || old.Groups[0].Children[1].Requirement != OperationRequired ||
			old.PolicyRevision != "p17" || newPlan.PolicyRevision != "p18" || newPlan.Groups[0].Heading != "Compile and test" ||
			newPlan.Groups[0].Children[1].Requirement != OperationAdvisory || !newPlan.Deadline.Equal(b.Deadline) || old.InputDigest == newPlan.InputDigest {
			t.Fatalf("A and B snapshots: old=%+v new=%+v", old, newPlan)
		}
		t.Log("tenant-a → A: Build [compile, unit, integration] / Quality, policy p17 → restart → A unchanged → B: Compile and test, unit advisory, policy p18")
	})
}

func TestWorkflowG01AtomicTurnAndRestart(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, mode := range []string{"interrupted", "refused command", "lost acknowledgement"} {
			t.Run(mode, func(t *testing.T) {
				c, ref := g01Workflow(t, store)
				plan := g01Plan("A", nowUTC().Truncate(time.Second).Add(time.Hour))
				def := c.reg.Aggregates[0]
				def.Look = func(ctx context.Context) ([]Command, error) { return g01Stage(ctx, plan, mode == "refused command") }
				g01Due(t, c, ref)
				db := c.db
				fault := &w04FaultStore{Storage: db, loseAck: mode == "lost acknowledgement", match: func(q string, _ []any) bool {
					return strings.Contains(q, "UPDATE loom_loop_due SET looked_at=")
				}}
				if mode != "refused command" {
					c.db = fault
				}
				pollWorkflow(t, c, 1, 1)
				c.db = db
				if mode != "refused command" && !fault.injected {
					t.Fatal("settlement fault was not exercised")
				}
				c = w05Open(t, c, true)
				committed := mode == "lost acknowledgement"
				g01AssertWrites(t, c, ref, plan, committed)
				def.Look = func(ctx context.Context) ([]Command, error) {
					_, found, err := LoadOperationPlan(ctx, plan.ID)
					if err != nil {
						return nil, err
					}
					if found {
						return nil, FreezeOperationPlan(ctx, plan) // identical retry writes no duplicate
					}
					return g01Stage(ctx, plan, false)
				}
				g01Due(t, c, ref)
				pollWorkflow(t, c, 1, 1)
				g01AssertWrites(t, c, ref, plan, true)
				if n := countRows(t, t.Context(), c, "loom_operation_plans", "aggregate_id=$1", ref.ID); n != 1 {
					t.Fatalf("retry left %d plans", n)
				}
				if due, _ := w04Due(t, c, ref); due.Failures != 0 {
					t.Fatalf("successful retry reported failures: %+v", due)
				}
				// Resubmitting changed policy under A rolls back even command events
				// already appended in the settlement transaction.
				def.Look = func(ctx context.Context) ([]Command, error) {
					changed := g01Plan("A", plan.Deadline.Add(time.Hour))
					changed.PolicyRevision = "p18"
					changed.Groups[0].Heading = "Revised build"
					return g01Stage(ctx, changed, false)
				}
				g01Due(t, c, ref)
				pollWorkflow(t, c, 1, 1)
				g01AssertWrites(t, c, ref, plan, true)
				p := g01Read(t, c, ref, "A", true)
				due, _ := w04Due(t, c, ref)
				if p.PolicyRevision != "p17" || !p.Deadline.Equal(plan.Deadline) || p.Groups[0].Heading != "Build" ||
					due.Failures != 1 || !strings.Contains(due.LastError, ErrOperationPlanConflict.Error()) {
					t.Fatalf("conflict changed original or was not reported: plan=%+v due=%+v", p, due)
				}
			})
		}
	})
}

func TestWorkflowG01ReclaimedTurn(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c, ref := g01Workflow(t, store)
		next := w05Open(t, c, false)
		def := c.reg.Aggregates[0]
		plan := g01Plan("A", nowUTC().Truncate(time.Second).Add(time.Hour))
		def.Look = func(ctx context.Context) ([]Command, error) {
			loser := g01Plan("A", plan.Deadline.Add(time.Hour))
			loser.PolicyRevision = "stale"
			cmds, err := g01Stage(ctx, loser, false)
			if err != nil {
				return nil, err
			}
			w05Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, nowUTC().Add(-time.Hour), ref.ID)
			def.Look = func(ctx context.Context) ([]Command, error) { return g01Stage(ctx, plan, false) }
			pollWorkflow(t, next, 1, 1)
			return cmds, nil
		}
		g01Due(t, c, ref)
		pollWorkflow(t, c, 1, 1)
		g01AssertWrites(t, c, ref, plan, true)
		p := g01Read(t, c, ref, plan.ID, true)
		due, _ := w04Due(t, c, ref)
		if p.PolicyRevision != plan.PolicyRevision || !p.Deadline.Equal(plan.Deadline) || due.Failures != 0 {
			t.Fatalf("stale turn changed replacement: plan=%+v due=%+v", p, due)
		}
	})
}

func BenchmarkWorkflowG01FreezeAndRead(b *testing.B) {
	stores := []string{"sqlite", "postgres"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = []string{"sqlite"}
	}
	for _, store := range stores {
		for _, size := range []int{5, 20, 100} {
			b.Run(fmt.Sprintf("%s/%d", store, size), func(b *testing.B) {
				c := workflowClient(b, store)
				c.log = slog.New(slog.DiscardHandler)
				plan := g01Plan("A", nowUTC().Add(time.Hour))
				for i := 5; i < size; i++ {
					plan.Groups[1].Children = append(plan.Groups[1].Children, OperationChild{
						ID: fmt.Sprintf("check-%d", i), Requirement: OperationRequired, DependsOn: []string{"compat"},
					})
				}
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
					LookDone(ctx)
					return nil, FreezeOperationPlan(ctx, plan)
				}
				past := nowUTC().Add(-time.Hour)
				b.ReportAllocs()
				for b.Loop() {
					id := seedWorkflow(b, c, past)
					if n, err := c.lookDue(b.Context(), 1); n != 1 || err != nil {
						b.Fatalf("claim: n=%d err=%v", n, err)
					}
					p, ok, err := c.OperationPlan(b.Context(), "Item", "ns", id, plan.ID)
					if err != nil || !ok || len(p.Groups[0].Children)+len(p.Groups[1].Children) != size {
						b.Fatalf("read: plan=%+v ok=%t err=%v", p, ok, err)
					}
				}
				var persisted int
				if err := c.db.QueryRow(b.Context(), `SELECT count(*) FROM loom_operation_plans`).Scan(&persisted); err != nil || persisted != b.N {
					b.Fatalf("persisted %d plans, want %d: %v", persisted, b.N, err)
				}
			})
		}
	}
}
