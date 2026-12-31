package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/mesh"
)

// loopAt is a loop as one build has it.
type loopAt struct {
	name    string
	version int   // the current one, 0 for a loop that declares none
	carries []int // the others
	parent  string
}

// versionRig is one store that builds with different versions work on, one
// after another. Nothing runs by itself, and the clock is the test's.
type versionRig struct {
	*Client    // the build deployed last
	t          *testing.T
	store      e2e.ResourceStore
	clock      *faultschedule.Clock
	generation int64
	parent     uuid.UUID // of every instance of a loop with a parent

	mu    sync.Mutex
	looks []string // "Item@2" for each look, in order
	told  []Looking
	say   func(ctx context.Context, version int) ([]Command, error)
	logs  bytes.Buffer
}

func newVersionRig(t *testing.T, store e2e.ResourceStore, loops ...loopAt) *versionRig {
	t.Helper()
	r := &versionRig{t: t, store: store, parent: uuid.New(), clock: faultschedule.NewClock(time.Now().UTC().Truncate(time.Microsecond))}
	r.deploy(loops...)
	return r
}

// config is a build. "Item" is always an aggregate, with or without its loop.
func (r *versionRig) config(loops ...loopAt) Config {
	reg := &Registry{Service: "workflow", Events: []*EventDef{
		{Name: "OperationJoined", New: func() any { return &g02JoinedEvent{} }},
		{Name: "ChildActionRecorded", New: func() any { return &g02WorkEvent{} }},
	}}
	noted := []*CommandDef{{
		Name: "RecordJoin", Emits: []string{"OperationJoined"},
		Handle: func(context.Context, AggregateState, Command) ([]any, error) { return []any{&g02JoinedEvent{}}, nil },
	}}
	if !slices.ContainsFunc(loops, func(l loopAt) bool { return l.name == "Item" }) {
		reg.Aggregates = append(reg.Aggregates, &AggregateDef{Name: "Item", NewState: func() AggregateState { return &handoffState{} }, Commands: noted})
	}
	for _, l := range loops {
		look := func(version int) LookFunc {
			return func(ctx context.Context) ([]Command, error) {
				r.mu.Lock()
				r.looks, r.told = append(r.looks, fmt.Sprintf("%s@%d", l.name, version)), append(r.told, LookingAt(ctx))
				say := r.say
				r.mu.Unlock()
				if say == nil {
					return nil, nil
				}
				return say(ctx, version)
			}
		}
		def := &AggregateDef{Name: l.name, NewState: func() AggregateState { return &handoffState{} }, Version: l.version, Look: look(max(l.version, 1))}
		if l.name != "Node" { // a command names one aggregate, so a parent has none here
			def.Commands = noted
		}
		if l.version > 0 {
			def.Looks = map[int]LookFunc{l.version: def.Look}
			for _, v := range l.carries {
				def.Looks[v] = look(v)
			}
		}
		if l.parent != "" {
			def.Parent = &ParentDef{Aggregate: l.parent, ID: func(AggregateState) any { return r.parent }}
		}
		reg.Aggregates = append(reg.Aggregates, def)
	}
	reg.Aggregates = append(reg.Aggregates, &AggregateDef{Name: "Work", NewState: func() AggregateState { return &handoffState{} }, Commands: []*CommandDef{{
		Name: "RecordChildAction", Emits: []string{"ChildActionRecorded"},
		Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
			return []any{&g02WorkEvent{Action: cmd.(*g02WorkCommand).Action}}, nil
		},
	}}})
	r.generation++
	generation := r.generation
	if !r.store.Postgres() {
		generation = -1
	}
	return Config{DB: r.store.DB, SQLitePath: r.store.SQLitePath, Registry: reg, Generation: generation, Release: r.generation,
		Logger: slog.New(slog.NewTextHandler(&r.logs, nil))}
}

// deploy replaces the build by a later one, which begins as Start has it.
func (r *versionRig) deploy(loops ...loopAt) { r.t.Helper(); r.open(r.config(loops...)) }

func (r *versionRig) open(cfg Config) {
	r.t.Helper()
	c, err := newSimulatedClient(cfg, r.clock)
	if err != nil {
		r.t.Fatal(err)
	}
	if s, ok := c.db.(*workflowTestStorage).store.(*sqliteStorage); ok {
		r.t.Cleanup(func() { _ = s.db.Close() })
	}
	c.mesh, c.meshTenant = &mesh.Fake{}, "test"
	if r.Client == nil {
		if err := c.Migrate(r.t.Context()); err != nil {
			r.t.Fatal(err)
		}
	}
	r.Client = c
	c.askHolds.Store(true)
	c.checkVersionHolds(r.t.Context(), new(holdChecks))
	if c.askHolds.Load() {
		r.t.Fatalf("the check failed: %s", r.logs.String())
	}
}

// begin creates an instance by an event.
func (r *versionRig) begin(aggregate string) ChildRef {
	r.t.Helper()
	ref := ChildRef{aggregate, "ns", uuid.New()}
	r.event(ref)
	return ref
}

func (r *versionRig) event(ref ChildRef) {
	r.t.Helper()
	if err := r.Dispatch(r.t.Context(), &g02JoinedCommand{CommandBase{Namespace: ref.Namespace, AggregateID: ref.ID}}); err != nil {
		r.t.Fatal(err)
	}
}

// poll claims what is due, n rows, and answers the looks that were made.
func (r *versionRig) poll(n int) []string {
	r.t.Helper()
	r.looks, r.told = nil, nil
	pollWorkflow(r.t, r.Client, 100, n)
	return r.looks
}

func (r *versionRig) pollsTo(n int, want ...string) {
	r.t.Helper()
	got := r.poll(n)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		r.t.Fatalf("looks %v, want %v", got, want)
	}
}

// later makes every instance due that can be, a minute on.
func (r *versionRig) later() { r.clock.Jump(LoopEvery) }

func (r *versionRig) due(ref ChildRef) LoopDue {
	r.t.Helper()
	d, ok := w04Due(r.t, r.Client, ref)
	if !ok {
		r.t.Fatalf("%v has no loop", ref)
	}
	return d
}

// held checks that an instance is held, and answers it.
func (r *versionRig) held(ref ChildRef, version int, carries ...int) LoopDue {
	r.t.Helper()
	d := r.due(ref)
	if !d.Parked || d.Ready || d.Failure == nil || d.Failure.Class != FailureDependency || d.Failure.Code != "no_workflow_handler" ||
		d.Failure.Owner != "operators" || d.RetryAt != nil || d.Version != version {
		r.t.Fatalf("not held: %+v failure=%+v", d, d.Failure)
	}
	a := d.NextAction
	if a.Kind != "resolve_version" || a.Owner != "operators" || a.Wait != LoopParkedWait || a.Reason != "dependency" || a.Deadline == nil ||
		a.Hold == nil || a.Hold.Version != version || !slices.Equal(a.Hold.Carries, carries) || a.Hold.Since.IsZero() {
		r.t.Fatalf("next action %+v hold=%+v", a, a.Hold)
	}
	if want := fmt.Sprintf("deploy a build that carries version %d", version); !strings.Contains(a.Hold.Remedy, want) || a.Hold.Remedy != d.Failure.Remedy {
		r.t.Fatalf("remedy %q", a.Hold.Remedy)
	}
	return d
}

func (r *versionRig) free(ref ChildRef) LoopDue {
	r.t.Helper()
	d := r.due(ref)
	if d.Parked || d.Failure != nil || d.NextAction.Hold != nil || holdsWait(d.Waits, LoopParkedWait) {
		r.t.Fatalf("still held: %+v", d)
	}
	return d
}

// audit is what was recorded about an instance's version.
func (r *versionRig) audit(ref ChildRef) (all []string) {
	r.t.Helper()
	rows, err := r.db.Query(r.t.Context(), `SELECT action, outcome, from_version, coalesce(to_version, 0), release FROM loom_workflow_audit
		WHERE aggregate_type=$1 AND aggregate_id=$2 ORDER BY id`, ref.Aggregate, ref.ID)
	if err != nil {
		r.t.Fatal(err)
	}
	all, err = collectRows(rows, func(row ScanRow) (string, error) {
		var action, outcome string
		var from, to int
		var release int64
		err := row.Scan(&action, &outcome, &from, &to, &release)
		return fmt.Sprintf("%s %s %d>%d by %d", action, outcome, from, to, release), err
	})
	if err != nil {
		r.t.Fatal(err)
	}
	return all
}

func (r *versionRig) wantAudit(ref ChildRef, want ...string) {
	r.t.Helper()
	if got := r.audit(ref); !slices.Equal(got, want) {
		r.t.Fatalf("audit %v, want %v", got, want)
	}
}

func TestAnIncompatibleWorkflowIsHeld(t *testing.T) {
	both, first := loopAt{name: "Item", version: 2, carries: []int{1}}, loopAt{name: "Item", version: 1}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()

		t.Run("by its pinned version", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), loopAt{name: "Item"})
			legacy := r.begin("Item")
			r.deploy(first)
			old := r.begin("Item")
			r.deploy(both)
			young := r.begin("Item")
			r.pollsTo(3, "Item@1", "Item@1", "Item@2")

			r.deploy(first)
			r.later()
			r.pollsTo(3, "Item@1", "Item@1")
			at := r.clock.Now()
			d := r.held(young, 2, 1)
			if !d.NextAction.Deadline.Equal(at.Add(LoopParkFor)) || !d.NextAction.Hold.Since.Equal(at) || d.Failures != 0 {
				t.Errorf("held at %s: %+v", at, d.NextAction)
			}
			for _, ref := range []ChildRef{legacy, old} {
				if d := r.free(ref); d.Version != 1 {
					t.Errorf("version %d", d.Version)
				}
			}
			r.wantAudit(young, "hold done 2>0 by 4")
			if st, err := r.LoopsStatus(ctx); err != nil || st.Parked != 1 || len(st.ParkedLoops) != 1 || st.ParkedLoops[0].NextAction.Kind != ResolveVersion {
				t.Errorf("status %+v, %v", st, err)
			}

			// nothing but a fitting build ends it: not its input, not the review date
			r.event(young)
			r.clock.Jump(2 * LoopParkFor)
			r.pollsTo(2, "Item@1", "Item@1")
			r.held(young, 2, 1)
			if err := r.EndWait(ctx, "Item", "ns", young.ID, LoopParkedWait); !errors.Is(err, ErrWorkflowHeld) {
				t.Fatalf("EndWait answered %v", err)
			}
			r.held(young, 2, 1)

			counts, err := r.WorkflowVersions(ctx)
			if want := []WorkflowVersion{{"loop", "Item", 1, 2, 0}, {"loop", "Item", 2, 1, 1}}; err != nil || !reflect.DeepEqual(counts, want) {
				t.Errorf("counted %+v, %v", counts, err)
			}
		})

		t.Run("a build that has only later versions", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), loopAt{name: "Item"})
			legacy := r.begin("Item")
			r.deploy(loopAt{name: "Item", version: 2, carries: []int{3}})
			r.pollsTo(1)
			r.held(legacy, 1, 2, 3)
		})

		t.Run("an older Loom clears it", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), both)
			ref := r.begin("Item")
			w05Exec(t, r.Client, `UPDATE loom_loop_due SET failures=3, last_error='flaky'`)
			r.deploy(first)
			r.pollsTo(1)
			before := r.held(ref, 2, 1)
			// the EndWait of v0.223.0
			w05Exec(t, r.Client, `UPDATE loom_loop_due SET waits='[]', parked=false, failures=0, last_error='',
				next_look=clock_timestamp(), wake_version=wake_version+1, workflow_failure=NULL, workflow_retry_at=NULL`)
			r.clock.Jump(time.Second)
			r.pollsTo(1)
			if after := r.held(ref, 2, 1); !after.NextAction.Hold.Since.Equal(before.NextAction.Hold.Since) {
				t.Errorf("held since %s, then %s", before.NextAction.Hold.Since, after.NextAction.Hold.Since)
			}
			r.wantAudit(ref, "hold done 2>0 by 2")
			r.deploy(both)
			if d := r.free(ref); d.Failures != 3 || d.LastError != "flaky" {
				t.Errorf("released with %d failures, %q", d.Failures, d.LastError)
			}
		})

		t.Run("each version has its own declarations", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), first)
			old := r.begin("Item")
			cfg := r.config(both)
			holds := func(AggregateState) bool { return true }
			cfg.Registry.Aggregates[0].Deadlines = []DeadlineDef{{Name: "all", After: time.Hour, Holds: holds},
				{Name: "one", After: time.Hour, Holds: holds, Versions: []int{1}}, {Name: "two", After: time.Hour, Holds: holds, Versions: []int{2}}}
			cfg.Registry.Aggregates[0].Agents = []AgentDef{{Name: "helper", Kind: "k", Deadline: time.Hour, Versions: []int{2}}}
			r.open(cfg)
			young := r.begin("Item")
			r.say = func(ctx context.Context, version int) ([]Command, error) {
				if err := AskAgent(ctx, "helper", AgentAsk{}); (err == nil) != (version == 2) {
					t.Errorf("version %d asked the agent of version 2: %v", version, err)
				}
				return nil, nil
			}
			r.pollsTo(2, "Item@1", "Item@2")
			for ref, want := range map[ChildRef][]string{old: {"deadline:all", "deadline:one"}, young: {"agent:helper", "deadline:all", "deadline:two"}} {
				var got []string
				for _, w := range r.due(ref).Waits {
					got = append(got, w.Name)
				}
				if slices.Sort(got); !slices.Equal(got, want) {
					t.Errorf("waits %v, want %v", got, want)
				}
			}
		})
	})
}

func TestWorkflowVersionHoldIsReleasedByAFittingBuild(t *testing.T) {
	both, first := loopAt{name: "Item", version: 2, carries: []int{1}}, loopAt{name: "Item", version: 1}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()

		t.Run("with its failures", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), both)
			classified, parked, fine := r.begin("Item"), r.begin("Item"), r.begin("Item")
			r.poll(3)
			busy := &WorkflowFailure{Class: FailureCapacity, Code: "busy", Remedy: "wait", Owner: "ops", RetryAt: r.clock.Now().Add(time.Second)}
			raw, err := json.Marshal(busy)
			if err != nil {
				t.Fatal(err)
			}
			retry := r.clock.Now().Add(time.Second)
			w05Exec(t, r.Client, `UPDATE loom_loop_due SET failures=4, last_error='busy', workflow_failure=$1, workflow_retry_at=$2 WHERE aggregate_id=$3`, raw, retry, classified.ID)
			review := r.clock.Now().Add(time.Hour).UTC()
			waits, err := json.Marshal([]Wait{{Name: LoopParkedWait, Owner: LoopParkedOwner, Deadline: review}})
			if err != nil {
				t.Fatal(err)
			}
			w05Exec(t, r.Client, `UPDATE loom_loop_due SET failures=10, last_error='broken', parked=true, waits=$1 WHERE aggregate_id=$2`, waits, parked.ID)

			r.deploy(first)
			r.later()
			r.pollsTo(3)
			for ref, failures := range map[ChildRef]int{classified: 4, parked: 10, fine: 0} {
				if d := r.held(ref, 2, 1); d.Failures != failures {
					t.Errorf("%d failures while held, want %d", d.Failures, failures)
				}
			}

			// another build that does not fit leaves them, and says what it carries
			r.deploy(loopAt{name: "Item", version: 3})
			for _, ref := range []ChildRef{classified, parked, fine} {
				r.held(ref, 2, 3)
				r.wantAudit(ref, "hold done 2>0 by 2")
			}

			r.deploy(loopAt{name: "Item", version: 3, carries: []int{2}})
			for _, ref := range []ChildRef{classified, parked, fine} {
				if d := r.due(ref); !d.Ready || d.Version != 2 || d.NextAction.Hold != nil {
					t.Errorf("not released: %+v", d)
				}
				r.wantAudit(ref, "hold done 2>0 by 2", "release done 2>2 by 4")
			}
			if d := r.due(classified); d.Failures != 4 || d.LastError != "busy" || d.Parked || d.Failure == nil || d.Failure.Code != "busy" || d.RetryAt == nil || !d.RetryAt.Equal(retry) || len(d.Waits) != 0 {
				t.Errorf("the one that waited to retry: %+v %+v", d, d.Failure)
			}
			if d := r.due(parked); d.Failures != 10 || d.LastError != "broken" || !d.Parked || d.Failure != nil || len(d.Waits) != 1 || !d.Waits[0].Deadline.Equal(review) {
				t.Errorf("the one that was parked: %+v", d)
			}
			if d := r.free(fine); d.Failures != 0 || d.LastError != "" {
				t.Errorf("the one that was fine: %+v", d)
			}
			r.pollsTo(3, "Item@2", "Item@2", "Item@2")
		})

		t.Run("when it is asked for", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), both)
			ref := r.begin("Item")
			r.deploy(first)
			r.pollsTo(1)
			raw := func() (hold []byte) {
				if err := r.db.QueryRow(ctx, `SELECT version_hold FROM loom_loop_due`).Scan(&hold); err != nil {
					t.Fatal(err)
				}
				return hold
			}
			if len(raw()) == 0 {
				t.Fatal("no hold on the row")
			}

			// a service with versions asks once a minute, whoever held the row
			held := r.Client
			r.open(r.config(both))
			next := holdChecks{next: r.clock.Now().Add(LoopEvery)}
			r.free(ref)
			w05Exec(t, r.Client, `UPDATE loom_loop_due SET next_look=clock_timestamp()`)
			pollWorkflow(t, held, 10, 1)
			r.checkVersionHolds(ctx, &next)
			r.held(ref, 2, 1)
			r.later()
			r.checkVersionHolds(ctx, &next)
			r.free(ref)

			// one without versions asks only when it takes over: at Start, or when it is the newest again
			counted := &countedStorage{Storage: r.db}
			r.db = counted
			r.reg.Aggregates[0].Version = 0
			r.clock.Jump(time.Hour)
			r.checkVersionHolds(ctx, &next)
			if sent := counted.take(); len(sent) != 0 {
				t.Errorf("it asked: %v", sent)
			}
			// It goes on for a while where an older build can be at work, and
			// then never again. Each check is one query, of an empty index.
			r.askHolds.Store(true)
			var asked []time.Duration
			for began := r.clock.Now(); r.clock.Now().Sub(began) <= time.Hour; r.clock.Jump(time.Second) {
				r.checkVersionHolds(ctx, &next)
				if sent := counted.take(); len(sent) == 1 {
					asked = append(asked, r.clock.Now().Sub(began))
				} else if len(sent) > 1 {
					t.Fatalf("it sent %v, want one query", sent)
				}
			}
			want := []time.Duration{0}
			if store.Postgres() {
				for at := holdAgain; at <= holdWindow; at += holdAgain {
					want = append(want, at)
				}
			}
			if !slices.Equal(asked, want) || len(asked) > 7 {
				t.Errorf("in the hour after a takeover it asked at %v, want %v", asked, want)
			}
			if len(raw()) != 0 {
				t.Error("a released row keeps its hold")
			}
		})
	})
}

func TestWorkflowVersionHoldKeepsInput(t *testing.T) {
	both, first := loopAt{name: "Item", version: 2, carries: []int{1}}, loopAt{name: "Item", version: 1}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		r := &versionRig{t: t, store: store, clock: faultschedule.NewClock(time.Now().UTC().Truncate(time.Microsecond))}
		cfg := r.config(both)
		cfg.Registry.Aggregates[0].Agents = []AgentDef{{Name: "build", Kind: "build", Deadline: 24 * time.Hour}}
		r.open(cfg)
		start := r.clock.Now()
		plan := g02Plan(2, start.Add(100*time.Hour))
		r.say = func(ctx context.Context, _ int) ([]Command, error) {
			at := LookingAt(ctx)
			if _, found, err := LoadOperationPlan(ctx, plan.ID); err != nil {
				return nil, err
			} else if !found {
				if err := errors.Join(FreezeOperationPlan(ctx, plan), AskAgent(ctx, "build", AgentAsk{}),
					WaitFor(ctx, Wait{Name: "customer", Owner: "sales", Deadline: start.Add(time.Hour)}),
					WaitFor(ctx, Wait{Name: "audit", Owner: "legal", Deadline: start.Add(50 * time.Hour)}),
					AskApproval(ctx, Approval{Name: "ship", What: "Ship?", Role: "owner", Deadline: start.Add(50 * time.Hour), AtDeadline: AtDeadlineReject}),
					AskApproval(ctx, Approval{Name: "late", What: "Late?", Role: "owner", Deadline: start.Add(2 * time.Hour), AtDeadline: AtDeadlineReject})); err != nil {
					return nil, err
				}
			}
			_, err := AdvanceOperation(ctx, plan.ID, OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 1, MaxAttempts: 2, Owner: "build-ops"}},
				func(a OperationAction) (Command, error) {
					return &g02WorkCommand{CommandBase: CommandBase{Namespace: at.Namespace, AggregateID: at.ID}, Action: a}, nil
				})
			return nil, err
		}
		ref := r.begin("Item")
		r.pollsTo(1, "Item@2")
		if d := r.due(ref); d.Failures != 0 {
			t.Fatalf("the look failed: %s", d.LastError)
		}
		r.later()
		r.pollsTo(1, "Item@2") // consumes the events of its own commands
		w05Exec(t, r.Client, `UPDATE loom_loop_due SET failures=1, last_error='flaky'`)

		r.deploy(first)
		r.later()
		r.pollsTo(1)
		r.held(ref, 2, 1)

		r.event(ref)
		if cursor, err := r.DeliverWorkflowMessage(ctx, "Item", "ns", ref.ID, WorkflowDelivery{"crm", "1", json.RawMessage(`{"ok":true}`)}); err != nil || cursor != 1 {
			t.Fatalf("message: %d, %v", cursor, err)
		}
		if _, err := r.AnswerApproval(WithMeta(ctx, Metadata{Actor: "ann"}), "Item", "ns", ref.ID, "ship", ApprovalAnswer{Approve: true, Roles: []string{"owner"}}); err != nil {
			t.Fatal(err)
		}
		agent, err := r.Agent(ctx, "Item", "ns", ref.ID, "build")
		if err != nil || agent == nil {
			t.Fatalf("agent %+v, %v", agent, err)
		}
		if ok, err := r.settleAgent(ctx, agentRef{"workflow", "Item", "ns", ref.ID, "build", agent.Attempt}, agent.JobID, mesh.Outcome{End: "finished"}); err != nil || !ok {
			t.Fatalf("the agent's answer: %t, %v", ok, err)
		}
		g02Report(t, r.Client, ref, "check-000", 1, g02Result, true, nil)
		if err := r.EndWait(ctx, "Item", "ns", ref.ID, "audit"); err != nil {
			t.Fatal(err)
		}
		if err := r.Wait(ctx, "Item", "ns", ref.ID, Wait{Name: "refund", Owner: "sales", Deadline: start.Add(60 * time.Hour)}); err != nil {
			t.Fatal(err)
		}
		r.clock.Jump(3 * time.Hour) // the customer's wait and the late approval run out
		r.pollsTo(0)
		if d := r.held(ref, 2, 1); d.Failures != 1 || !holdsWait(d.Waits, "customer") {
			t.Fatalf("while held: %+v", d)
		}
		if a, err := r.Approval(ctx, "Item", "ns", ref.ID, "late"); err != nil || a.Status != ApprovalOpen {
			t.Errorf("the deadline of an approval was acted on during the hold: %+v, %v", a, err)
		}
		if run := g02Read(t, r.Client, ref); run.Children[0].Status != OperationSucceeded || run.Children[1].Attempt != 0 {
			t.Errorf("the operation during the hold: %+v", run.Children)
		}

		if counts, err := r.WorkflowVersions(ctx); err != nil || !reflect.DeepEqual(counts, []WorkflowVersion{{"loop", "Item", 2, 1, 1}, {"operation", "Item", 2, 1, 0}}) {
			t.Errorf("counted %+v, %v", counts, err)
		}

		cfg = r.config(both)
		cfg.Registry.Aggregates[0].Agents = []AgentDef{{Name: "build", Kind: "build", Deadline: 24 * time.Hour}}
		r.open(cfg)
		if d := r.free(ref); d.Failures != 1 || d.LastError != "flaky" {
			t.Errorf("released with %d failures, %q", d.Failures, d.LastError)
		}
		r.pollsTo(1, "Item@2")
		told := r.told[0]
		if !told.Event || !told.Woken || len(told.Inbox) != 1 || told.Inbox[0].DeliveryID != "1" {
			t.Errorf("told event=%t woken=%t inbox=%+v", told.Event, told.Woken, told.Inbox)
		}
		if a, _ := told.Approval("ship"); a.Status != ApprovalApproved || a.AnsweredBy != "ann" {
			t.Errorf("told of the answer: %+v", a)
		}
		if a, _ := told.Approval("late"); a.Status != ApprovalRejected || a.AnsweredBy != ApprovalByDeadline {
			t.Errorf("told of the late approval: %+v", a)
		}
		if a, _ := told.Agent("build"); a.Status != AgentFinished {
			t.Errorf("told of the agent: %+v", a)
		}
		if w, ok := told.ExpiredWait("customer"); !ok || w.Owner != "sales" || !w.Deadline.Equal(start.Add(time.Hour)) {
			t.Errorf("told of the wait that ran out: %+v", told.Expired)
		}
		if holdsWait(told.Waiting, "audit") || !holdsWait(told.Waiting, "refund") {
			t.Errorf("still waiting on %+v", told.Waiting)
		}
		if run := g02Read(t, r.Client, ref); run.Children[1].Status != OperationRunning || run.Children[1].Attempt != 1 {
			t.Errorf("the operation after the hold: %+v", run.Children)
		}
	})
}

func TestWorkflowVersionRemovedLoopIsHeld(t *testing.T) {
	item, other := loopAt{name: "Item"}, loopAt{name: "Node"}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()

		t.Run("held and released", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), item)
			ref := r.begin("Item")
			r.pollsTo(1, "Item@1")
			r.deploy(other)
			r.later()
			r.event(ref) // before the hold, by a build that notes nothing for the loop
			r.pollsTo(1)
			d := r.held(ref, 1)
			if !strings.Contains(d.Failure.Remedy, "this build has no loop of Item") {
				t.Errorf("remedy %q", d.Failure.Remedy)
			}
			if err := r.EndWait(ctx, "Item", "ns", ref.ID, LoopParkedWait); !errors.Is(err, ErrWorkflowHeld) {
				t.Errorf("EndWait answered %v", err)
			}
			if _, err := r.DeliverWorkflowMessage(ctx, "Item", "ns", ref.ID, WorkflowDelivery{"crm", "1", json.RawMessage(`1`)}); err != nil {
				t.Errorf("message: %v", err)
			}
			if _, err := r.DeliverWorkflowMessage(ctx, "Item", "ns", uuid.New(), WorkflowDelivery{"crm", "2", json.RawMessage(`1`)}); !errors.Is(err, ErrWorkflowInactive) {
				t.Errorf("message to nobody: %v", err)
			}
			r.later()
			r.pollsTo(0)
			r.deploy(item)
			r.free(ref)
			r.pollsTo(1, "Item@1")
			if told := r.told[0]; !told.Event || len(told.Inbox) != 1 {
				t.Errorf("told event=%t inbox=%+v", told.Event, told.Inbox)
			}
		})

		t.Run("without a generation", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), item)
			ref := r.begin("Item")
			cfg := r.config(other)
			cfg.Generation = -1
			r.open(cfg)
			r.pollsTo(1)
			if !store.Postgres() {
				r.held(ref, 1)
				return
			}
			// a newer build may have the loop: the row is left to it
			if d := r.free(ref); d.Failures != 0 || !d.NextLook.After(r.clock.Now()) || d.NextLook.After(r.clock.Now().Add(LoopEvery)) {
				t.Errorf("not rescheduled: %+v", d)
			}
			if !strings.Contains(r.logs.String(), "this build has no loop of the instance") {
				t.Errorf("nothing was logged: %s", r.logs.String())
			}
			r.wantAudit(ref)
		})

		// A build whose last loop is gone, with its runners started.
		t.Run("a build without any loop", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), item)
			ref := r.begin("Item")
			started := func(loops ...loopAt) (stop func()) {
				t.Helper()
				cfg := r.config(loops...)
				cfg.Logger = slog.New(slog.DiscardHandler)
				c, err := New(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if err := c.Start(ctx, 50*time.Millisecond); err != nil {
					t.Fatal(err)
				}
				return func() {
					t.Helper()
					end, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
					defer cancel()
					if err := c.Close(end); err != nil {
						t.Fatal(err)
					}
				}
			}
			until := func(what string, ok func() bool) {
				t.Helper()
				for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
					if time.Now().After(end) {
						t.Fatalf("not %s: %+v", what, r.due(ref))
					}
				}
			}
			stop := started()
			until("held", func() bool { return r.due(ref).Parked })
			stop()
			r.held(ref, 1)
			looked := func() int { r.mu.Lock(); defer r.mu.Unlock(); return len(r.looks) }
			before := looked()
			stop = started(item)
			until("released and looked at", func() bool { return looked() > before && !r.due(ref).Parked })
			stop()
			r.wantAudit(ref, "hold done 1>0 by 2", "release done 1>1 by 3")
		})
	})
}

func TestWorkflowVersionParentAndChild(t *testing.T) {
	node := loopAt{name: "Node", version: 1}
	part := func(version int, carries ...int) loopAt {
		return loopAt{name: "Item", version: version, carries: carries, parent: "Node"}
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()

		t.Run("a held child", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), node, part(2, 1))
			parent := ChildRef{"Node", "ns", r.parent}
			if err := r.Wait(ctx, "Node", "ns", r.parent, Wait{Name: "all", Owner: "ops", Deadline: r.clock.Now().Add(time.Hour)}); err != nil {
				t.Fatal(err)
			}
			child := r.begin("Item")
			r.pollsTo(1, "Item@2")
			unseen := r.begin("Item") // no look of it has recorded its parent
			r.deploy(node, part(1))
			r.later()
			r.pollsTo(3, "Node@1")
			// told before or after it was held, by the order of the batch
			notes, children := r.told[0].ChildNotes, r.told[0].Children
			look := func() {
				r.later()
				r.pollsTo(1, "Node@1")
				notes, children = append(notes, r.told[0].ChildNotes...), r.told[0].Children
			}
			r.say = func(ctx context.Context, _ int) ([]Command, error) {
				for _, c := range LookingAt(ctx).Children {
					RestartChild(ctx, c.ChildRef)
				}
				return nil, nil
			}
			look()
			r.event(child)
			look()
			look()
			if d := r.free(parent); d.Failures != 0 || d.Version != 1 {
				t.Errorf("the parent's look failed: %+v", d)
			}
			for _, ref := range []ChildRef{child, unseen} {
				if d := r.held(ref, 2, 1); d.RestartedAt != nil || d.Parent == nil || *d.Parent != parent {
					t.Errorf("restarted=%v parent=%v", d.RestartedAt, d.Parent)
				}
				var told []ChildNote
				for _, n := range notes {
					if n.ChildRef == ref {
						told = append(told, n)
					}
				}
				if len(told) != 1 || told[0].What != ChildParked || told[0].Failure == nil || told[0].Failure.Code != NoWorkflowHandler {
					t.Errorf("the parent was told %+v", told)
				}
				if i := slices.IndexFunc(children, func(c Child) bool { return c.ChildRef == ref }); i < 0 || children[i].Version != 2 || !children[i].Parked {
					t.Errorf("the parent's children: %+v", children)
				}
			}
			r.say = nil
			r.deploy(node, part(2, 1))
			r.pollsTo(2, "Item@2", "Item@2")
		})

		t.Run("a held parent", func(t *testing.T) {
			old := loopAt{name: "Node", version: 2, carries: []int{1}}
			r := newVersionRig(t, store.Another(t), old, part(1))
			parent := ChildRef{"Node", "ns", r.parent}
			if err := r.Wait(ctx, "Node", "ns", r.parent, Wait{Name: "all", Owner: "ops", Deadline: r.clock.Now().Add(time.Hour)}); err != nil {
				t.Fatal(err)
			}
			r.deploy(node, part(1))
			child := r.begin("Item")
			r.later()
			r.pollsTo(2, "Item@1")
			r.held(parent, 2, 1)
			r.say = func(ctx context.Context, _ int) ([]Command, error) { LookDone(ctx); return nil, nil }
			r.event(child)
			r.later()
			r.pollsTo(1, "Item@1")
			if _, there := w04Due(t, r.Client, child); there {
				t.Fatal("the child did not end")
			}
			r.later()
			r.pollsTo(0)
			r.held(parent, 2, 1)
			r.say = nil
			r.deploy(old, part(1))
			r.pollsTo(1, "Node@2")
			if n := r.told[0].ChildNotes; len(n) != 1 || n[0].ChildRef != child || n[0].What != ChildDone {
				t.Errorf("the parent was told %+v", n)
			}
		})
	})
}

func TestWorkflowVersionKeepsHeldResources(t *testing.T) {
	// The instance is from before versions, so it is at 1.
	dropped := func(cfg *Config) {
		lease := cfg.Registry.Aggregates[0]
		lease.Version, lease.Looks = 2, map[int]LookFunc{2: lease.Look}
	}
	removed := func(cfg *Config) { cfg.Registry.Aggregates[0].Look, cfg.Generation = nil, 7 }
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, lacks := range map[string]func(*Config){"no such version": dropped, "no such loop": removed} {
			build := func(cfg *Config) {
				lacks(cfg)
				if !store.Postgres() {
					cfg.Generation = -1
				}
			}
			// look makes the instance due and has the build that lacks it claim it.
			look := func(t *testing.T, h *builds) {
				t.Helper()
				before := h.looks
				execResource(t, h.Client, `UPDATE loom_loop_due SET next_look=clock_timestamp() WHERE aggregate_id=$1 AND version_hold IS NULL`, h.in.id)
				if h.look(); h.looks != before {
					t.Fatal("a handler that does not fit ran")
				}
			}
			held := func(t *testing.T, h *builds) {
				t.Helper()
				if d, ok, err := h.LoopDue(t.Context(), h.in.aggregate, h.in.namespace, h.in.id); err != nil || !ok || d.NextAction.Kind != ResolveVersion {
					t.Fatalf("not held: %+v ok=%t %v", d, ok, err)
				}
			}
			fits := func(t *testing.T, h *builds) {
				t.Helper()
				h.deploy(current)
				if err := h.releaseVersionHolds(t.Context(), true); err != nil {
					t.Fatal(err)
				}
			}

			t.Run(name+", they stay up", func(t *testing.T) {
				h := newBuilds(t, store.Another(t))
				h.running()
				h.deploy(build)
				look(t, h)
				held(t, h)
				h.want("egress/1 hold running, pod/1 hold running", "")
				h.advance(LoopEvery)
				h.work()
				h.want("egress/1 hold running, pod/1 hold running", "alive egress/1, alive pod/1")
				// an operator can release one, and it completes
				if _, err := h.ReleaseResource(t.Context(), h.target("pod", 1), "operator", "revoked"); err != nil {
					t.Fatal(err)
				}
				h.work()
				h.want("egress/1 hold running, pod/1 release released", "stop pod/1")
				held(t, h)
				fits(t, h)
				h.say = func(ctx context.Context) error { return Hold(ctx, "egress", intentSpec("proxy")) }
				before := h.looks
				if h.look(); h.looks != before+1 {
					t.Fatal("not looked at after the hold")
				}
				if !slices.Contains(h.heard, "pod/1 released") {
					t.Errorf("the loop was told %v", h.heard)
				}
				if a := h.attempt("egress", 1); a.status != ResourceRunning || a.desired != resourceHold {
					t.Errorf("the same attempt after the hold: %+v", a)
				}
			})

			t.Run(name+", an ending completes", func(t *testing.T) {
				h := newBuilds(t, store.Another(t))
				h.running()
				h.says(ended)
				h.deploy(build)
				look(t, h)
				h.work()
				h.want("egress/1 release released, pod/1 release released", "stop pod/1, stop egress/1")
				h.ended()
			})

			t.Run(name+", an ending past its time is held and goes on", func(t *testing.T) {
				h := newBuilds(t, store.Another(t))
				h.running()
				h.says(ended)
				h.deploy(build)
				h.advance(h.ending().deadline.Sub(h.schedule.Clock().Now()) + time.Second)
				look(t, h)
				held(t, h)
				h.work()
				h.want("egress/1 release released, pod/1 release released", "stop pod/1, stop egress/1")
				held(t, h)
				fits(t, h)
				h.says(ended)
				if h.live() {
					t.Fatal("the loop is still live")
				}
				h.advance(LoopSoon)
				h.look()
				// the one note of the hold, then the one of the end
				if n := h.child; len(n) != 2 || n[0].What != ChildParked || n[1].What != ChildDone {
					t.Fatalf("the parent was told %+v", n)
				}
			})
		}
	})
}
