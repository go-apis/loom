package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

// opBuild is what one build can do with the steps of a plan.
type opBuild struct {
	loop  loopAt
	kinds []string // nil for a build from before Supports
	// late has the command builder say what it cannot do, and not Supports.
	late bool
	// policies is the migrated policy revisions that it reads, and migrations
	// those that it can make.
	policies   []string
	migrations []OperationMigration
}

// operationRig is a versionRig whose loop runs a plan as Rigger does: the policy
// has the kind of each child, a start command records the request, and the step
// runs in a process reaction under OnceReconciled.
type operationRig struct {
	*versionRig
	ref   ChildRef
	plan  OperationPlan
	opts  OperationAdvance
	build opBuild
	step  func(context.Context) (int, error)

	loaded   func() // called in a look, once it has read the policy
	advanced func() // called in a look, once it has advanced the plan

	turn     OperationTurn
	asked    []string       // what the product was asked in the last look, in order
	runs     map[string]int // how often each attempt's step was submitted
	calls    map[string]int // and how often what each command asked for, as "run dns"
	lose     bool           // the next submission is accepted, and its process dies
	accepted map[string]bool
}

const opKindsBuild = "dns person zone"

func newOperationRig(t *testing.T, store e2e.ResourceStore, start time.Time, plan OperationPlan, opts OperationAdvance) *operationRig {
	t.Helper()
	r := &operationRig{plan: plan, opts: opts, runs: map[string]int{}, calls: map[string]int{}, accepted: map[string]bool{},
		versionRig: &versionRig{t: t, store: store.Another(t), parent: uuid.New(), clock: faultschedule.NewClock(start)}}
	r.say = r.look
	return r
}

// opPlan has the children "id kind dep dep ...".
func opPlan(t *testing.T, deadline time.Time, children ...string) OperationPlan {
	t.Helper()
	kinds := map[string]string{}
	plan := OperationPlan{ID: "A", Version: OperationPlanVersion, InputDigest: "sha256:declaration", PolicyRevision: "1", Deadline: deadline,
		Groups: []OperationGroup{{ID: "apply"}}}
	for _, c := range children {
		f := strings.Fields(c)
		kinds[f[0]] = f[1]
		plan.Groups[0].Children = append(plan.Groups[0].Children, OperationChild{ID: f[0], Requirement: OperationRequired, DependsOn: f[2:]})
	}
	var err error
	if plan.Policy, err = json.Marshal(kinds); err != nil {
		t.Fatal(err)
	}
	return plan
}

// deploy replaces the build. What the one before had not begun to run, it
// never does: its process is dead.
func (r *operationRig) deploy(b opBuild) {
	r.t.Helper()
	if b.loop.name == "" {
		b.loop = loopAt{name: "Item"}
	}
	r.build = b
	loops := []loopAt{b.loop}
	if b.loop.parent != "" {
		loops = append(loops, loopAt{name: b.loop.parent})
	}
	cfg := r.config(loops...)
	p := &ReactorDef{Name: "steps", From: FromOrigin, Events: []string{"ChildActionRecorded"}, Effects: []string{"step"},
		Retry: &RetryPolicy{Max: 3, Min: time.Second, MaxBackoff: time.Second}, React: r.react}
	cfg.Registry.Processes = []*ReactorDef{p}
	cfg.OperationMigrations = b.migrations
	r.open(cfg)
	r.step = w05Step(r.Client, p)
}

func (r *operationRig) kindOf(policy json.RawMessage, child string) string {
	var kinds map[string]string
	if err := json.Unmarshal(policy, &kinds); err != nil {
		r.t.Error(err)
	}
	return kinds[child]
}

func (r *operationRig) can(policy json.RawMessage, child string) error {
	if kind := r.kindOf(policy, child); r.build.kinds != nil && !slices.Contains(r.build.kinds, kind) {
		return fmt.Errorf("rigger: %w", UnsupportedChild(fmt.Sprintf("this build cannot run kind %q", kind)))
	}
	return nil
}

func (r *operationRig) look(ctx context.Context, _ int) ([]Command, error) {
	at := LookingAt(ctx)
	if at.Aggregate != "Item" {
		return nil, nil
	}
	r.asked = nil
	plan, found, err := LoadOperationPlan(ctx, r.plan.ID)
	if err != nil {
		return nil, err
	}
	if !found {
		plan = r.plan
		if err := FreezeOperationPlan(ctx, plan); err != nil {
			return nil, err
		}
	}
	base := CommandBase{Namespace: at.Namespace, AggregateID: at.ID}
	opts := r.opts
	opts.PolicyRevisions = r.build.policies
	inUse, found, err := LoadOperationPolicy(ctx, plan.ID)
	if err != nil || !found {
		return nil, fmt.Errorf("policy in use: found=%t %w", found, err)
	}
	if r.loaded != nil {
		r.loaded()
	}
	if r.build.kinds != nil && !r.build.late {
		opts.Supports = func(policy OperationPolicy, child OperationChild) error {
			r.asked = append(r.asked, "supports "+child.ID)
			if policy.Revision != inUse.Revision || (policy.Revision != "1" && !slices.Contains(r.build.policies, policy.Revision)) {
				r.t.Errorf("asked about policy revision %q, in use is %q", policy.Revision, inUse.Revision)
			}
			return r.can(policy.Policy, child.ID)
		}
	}
	r.turn, err = AdvanceOperation(ctx, plan.ID, opts, func(a OperationAction) (Command, error) {
		r.asked = append(r.asked, string(a.Kind)+" "+a.Child.ID)
		if err := r.can(inUse.Policy, a.Child.ID); err != nil {
			return nil, err
		}
		if a.Kind == OperationStartAttempt {
			a.Reason = "run " + r.kindOf(inUse.Policy, a.Child.ID) // what the command asks for
		}
		return &g02WorkCommand{CommandBase: base, Action: a}, nil
	})
	if err != nil {
		return nil, err
	}
	if r.advanced != nil {
		r.advanced()
	}
	if r.turn.Joining {
		return []Command{&g02JoinedCommand{CommandBase: base}}, nil
	}
	return nil, nil
}

func opKey(child string, attempt int) string { return fmt.Sprintf("%s/%d", child, attempt) }

// react runs one step. The ledger of what the provider accepted outlives the
// builds.
func (r *operationRig) react(ctx context.Context, evt *Event) ([]Command, error) {
	a := evt.Data.(*g02WorkEvent).Action
	if a.Kind != OperationStartAttempt {
		return nil, nil
	}
	key := fmt.Sprintf("step/%s/%s/%s", evt.AggregateID, a.OperationID, opKey(a.Child.ID, a.Child.Attempt))
	_, err := OnceReconciled(ctx, key, json.RawMessage(`{}`), func(_ context.Context, req EffectIntent) (string, error) {
		r.runs[opKey(a.Child.ID, a.Child.Attempt)]++
		r.calls[a.Reason]++
		r.accepted[req.ProviderKey] = true
		if r.lose {
			r.lose = false
			panic("killed")
		}
		return "accepted", nil
	}, func(_ context.Context, req EffectIntent) (string, EffectAcceptance, error) {
		if r.accepted[req.ProviderKey] {
			return "accepted", EffectAccepted, nil
		}
		return "", EffectAbsent, nil
	})
	return nil, err
}

// works has the process run what the committed start commands ask for.
func (r *operationRig) works() {
	r.t.Helper()
	for range 3 {
		if _, err := r.step(r.t.Context()); err != nil {
			r.t.Fatal(err)
		}
	}
	if letters, err := r.DeadLetters(r.t.Context(), 1); err != nil || len(letters) != 0 {
		r.t.Fatalf("dead letters %+v, %v", letters, err)
	}
}

// lookNow makes the instance's look, a minute on. It must not fail.
func (r *operationRig) lookNow() {
	r.t.Helper()
	r.clock.Jump(time.Minute)
	r.looks, r.told = nil, nil
	pollWorkflow(r.t, r.Client, 100, 1)
	if d := r.due(r.ref); d.Failures != 0 {
		r.t.Fatalf("the look failed: %s", d.LastError)
	}
}

func (r *operationRig) run() OperationControlledRun {
	r.t.Helper()
	run, found, err := r.OperationRunControl(r.t.Context(), r.ref, "A")
	if err != nil || !found {
		r.t.Fatalf("run found=%t %v", found, err)
	}
	return run
}

func (r *operationRig) child(id string) OperationChildRun {
	r.t.Helper()
	run := r.run()
	i := slices.IndexFunc(run.Children, func(c OperationChildRun) bool { return c.ID == id })
	return run.Children[i]
}

func (r *operationRig) is(status OperationChildStatus, want ...string) {
	r.t.Helper()
	if got := g02Status(r.run().OperationRun, status); !slices.Equal(got, want) {
		r.t.Fatalf("%s: %v, want %v", status, got, want)
	}
}

func (r *operationRig) finish(child string, finish OperationFinish) {
	r.t.Helper()
	g02Report(r.t, r.Client, r.ref, child, r.child(child).Attempt, finish, true, nil)
}

func (r *operationRig) intervene(child string, action OperationInterventionAction) {
	r.t.Helper()
	g06Intervene(r.t, r.Client, r.ref, child, action)
}

// view is the rebuilt view, which the live one must equal.
func (r *operationRig) view() OperationView {
	r.t.Helper()
	rebuilt, found, err := r.RebuildOperationView(r.t.Context(), r.ref, "A")
	if err != nil || !found {
		r.t.Fatalf("rebuilt view found=%t %v", found, err)
	}
	live, _, err := r.OperationView(r.t.Context(), r.ref, "A")
	if err != nil || !reflect.DeepEqual(live, rebuilt) {
		r.t.Fatalf("live view %+v (%v), rebuilt %+v", live, err, rebuilt)
	}
	return rebuilt
}

// actions are the commands that were committed, in order.
func (r *operationRig) actions() (all []string) {
	r.t.Helper()
	actions, _ := g02Actions(r.t, r.Client, r.ref)
	for _, a := range actions {
		all = append(all, fmt.Sprintf("%s %s by %s", a.Kind, opKey(a.Child.ID, a.Child.Attempt), a.Child.Deadline.Format(time.RFC3339Nano)))
	}
	return all
}

// ranOnce checks that each attempt has one start command and one run.
func (r *operationRig) ranOnce() {
	r.t.Helper()
	started := map[string]int{}
	actions, _ := g02Actions(r.t, r.Client, r.ref)
	for _, a := range actions {
		if a.Kind == OperationStartAttempt {
			started[opKey(a.Child.ID, a.Child.Attempt)]++
		}
	}
	for key, n := range started {
		if n != 1 {
			r.t.Errorf("attempt %s has %d start commands", key, n)
		}
	}
	if !reflect.DeepEqual(r.runs, started) {
		r.t.Errorf("runs %v, start commands %v", r.runs, started)
	}
}

// TestWorkflowVersionOperationResumesOnACompatibleBuild is Rigger's first case.
func TestWorkflowVersionOperationResumesOnACompatibleBuild(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := time.Now().UTC().Truncate(time.Microsecond)
		plan := opPlan(t, start.Add(7*24*time.Hour),
			"c01 dns", "c02 dns", "c03 dns", "c04 dns", "c05 dns", "c06 zone c05", "c07 dns c01", "c08 dns c06", "c09 dns c06 c02", "c10 dns c08",
			"c11 dns c09", "c12 dns c07 c10", "c13 dns c07", "c14 dns c06", "c15 dns c14", "c16 dns c06", "c17 dns c16 c15", "c18 dns c13", "c19 dns c12 c18", "c20 zone c19 c17")
		for i := range plan.Groups[0].Children {
			plan.Groups[0].Children[i].Deadline = start.Add(time.Duration(100+i) * time.Hour)
		}
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 4, MaxAttempts: 3, Owner: "build-ops"}}
		a, b := opBuild{}, opBuild{kinds: strings.Fields(opKindsBuild + " bucket")}

		// play runs the plan to its end. deploys says whether it ever leaves
		// build A. The clock and the finishes are the same.
		play := func(t *testing.T, deploys bool) *operationRig {
			r := newOperationRig(t, store, start, plan, opts)
			r.deploy(a)
			r.ref = r.begin("Item")
			r.lookNow()
			r.works()
			r.intervene("c07", OperationPauseChild)
			r.is(OperationRunning, "c01", "c02", "c03", "c04")
			// one attempt fails, and its number must survive the deploy
			r.finish("c02", OperationFinish{Failure: &WorkflowFailure{Class: FailureInfrastructure, Code: "lost", Remedy: "again", RetryAt: r.clock.Now().Add(time.Minute)}})
			for _, id := range []string{"c01", "c03", "c04"} {
				r.finish(id, g02Result)
			}
			r.lookNow()
			r.is(OperationRunning, "c02", "c05")
			r.works()
			r.finish("c02", g02Result)
			r.finish("c05", g02Result)
			r.lookNow()

			// 5 finished, 1 running, 1 paused and 13 queued
			r.is(OperationSucceeded, "c01", "c02", "c03", "c04", "c05")
			r.is(OperationRunning, "c06")
			run := r.run()
			if r.child("c02").Attempt != 2 || run.Controls["c07"] != OperationChildPaused || len(g02Status(run.OperationRun, OperationQueued)) != 14 {
				t.Fatalf("before the deploy: %+v", run)
			}
			if deploys {
				// Build A dies with the start command of c06 committed, and not yet run.
				if r.runs["c06/1"] != 0 {
					t.Fatal("c06 ran before its process died")
				}
				r.deploy(b)
			}
			r.works()
			if r.runs["c06/1"] != 1 {
				t.Fatalf("c06 ran %d times", r.runs["c06/1"])
			}
			r.lookNow()
			if deploys {
				var want []string
				for i := 6; i <= 20; i++ {
					want = append(want, fmt.Sprintf("supports c%02d", i))
				}
				if !slices.Equal(r.asked, want) {
					t.Fatalf("asked %v, want %v", r.asked, want)
				}
			}
			r.is(OperationRunning, "c06")
			r.finish("c06", g02Result)
			r.lookNow()
			r.is(OperationRunning, "c08", "c09", "c14", "c16")
			if deploys {
				if i := slices.Index(r.asked, "start c08"); i != 14 || slices.ContainsFunc(r.asked[i:], func(s string) bool { return strings.HasPrefix(s, "supports") }) {
					t.Fatalf("not every child was asked about first: %v", r.asked)
				}
				// The next process dies too, once the provider has a step
				// and before Loom records that.
				r.lose = true
				(&deliveryRig{t: t}).dies(func() { _, _ = r.step(t.Context()) })
				r.deploy(b)
				r.clock.Jump(effectSubmitLease)
				r.works()
				r.fires()
			} else {
				r.works()
				r.clock.Jump(effectSubmitLease)
			}
			for round := 0; !r.run().Joined; round++ {
				if round == 30 {
					t.Fatalf("not joined: %+v", r.run())
				}
				if round == 2 {
					r.intervene("c07", OperationResumeChild)
				}
				if running := g02Status(r.run().OperationRun, OperationRunning); len(running) > 0 {
					r.finish(running[len(running)-1], g02Result)
				}
				r.lookNow()
				if deploys && round%3 == 0 {
					r.deploy(b) // between the start commands of this look and their runs
				}
				r.works()
			}
			r.ranOnce()
			return r
		}
		control, deployed := play(t, false), play(t, true)

		if got, want := deployed.actions(), control.actions(); len(want) != 21 || !slices.Equal(got, want) {
			t.Errorf("start commands\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		if got, want := deployed.run(), control.run(); !reflect.DeepEqual(got, want) {
			t.Errorf("run %+v, want %+v", got, want)
		}
		got, want := deployed.view(), control.view()
		if !reflect.DeepEqual(got, want) || got.Verdict != OperationPassed || got.Hold != nil {
			t.Errorf("view %+v, want %+v", got, want)
		}
		for i, child := range got.Groups[0].Children {
			if !child.Deadline.Equal(plan.Groups[0].Children[i].Deadline) {
				t.Errorf("%s has the deadline %s", child.ID, child.Deadline)
			}
		}
	})
}

// fires fires the retries that are due.
func (r *operationRig) fires() {
	r.t.Helper()
	if _, err := r.fireDueTimers(r.t.Context(), 10); err != nil {
		r.t.Fatal(err)
	}
}

// heldFor checks what a person reads of a held operation, and answers it.
func (r *operationRig) heldFor(child, kind string, by time.Time) OperationView {
	r.t.Helper()
	view := r.view()
	h := view.Hold
	if h == nil || h.Code != "unsupported_child" || h.Child != child || h.Reason != fmt.Sprintf("this build cannot run kind %q", kind) ||
		h.Owner != "build-ops" || h.Release == 0 || !strings.Contains(h.Remedy, "deploy a build that supports it") || !h.Deadline.Equal(by) {
		r.t.Fatalf("hold %+v, want %s by %s", h, child, by)
	}
	if view.Joined || !reflect.DeepEqual(r.run().Hold, h) {
		r.t.Fatalf("joined=%t, the run's hold %+v", view.Joined, r.run().Hold)
	}
	return view
}

// TestWorkflowVersionUnsupportedChildHoldsTheOperation is Rigger's second case.
func TestWorkflowVersionUnsupportedChildHoldsTheOperation(t *testing.T) {
	fits, lacks := opBuild{kinds: strings.Fields(opKindsBuild)}, opBuild{kinds: []string{"dns", "person"}}
	opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 4, MaxAttempts: 2, Owner: "build-ops"}}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := time.Now().UTC().Truncate(time.Microsecond)

		t.Run("before its turn comes", func(t *testing.T) {
			plan := opPlan(t, start.Add(7*24*time.Hour), "done dns", "running dns", "retry dns", "late dns", "paused dns", "next dns running", "zone-1 zone next", "zone-2 zone zone-1")
			plan.Groups[0].Children[3].Deadline = start.Add(10 * time.Hour)
			r := newOperationRig(t, store, start, plan, opts)
			r.deploy(fits)
			r.ref = r.begin("Item")
			r.lookNow()
			r.works()
			r.intervene("paused", OperationPauseChild)
			r.finish("done", g02Result)
			r.finish("retry", OperationFinish{Failure: &WorkflowFailure{Class: FailureInfrastructure, Code: "lost", Remedy: "again", RetryAt: r.clock.Now().Add(time.Hour)}})
			r.lookNow()
			before, actions, was := r.run(), r.actions(), r.view()

			r.deploy(lacks)
			r.lookNow()
			held := r.clock.Now()
			view := r.heldFor("zone-1", "zone", start.Add(10*time.Hour))
			if want := []string{"supports running", "supports retry", "supports late", "supports paused", "supports next", "supports zone-1", "supports zone-2"}; !slices.Equal(r.asked, want) {
				t.Errorf("asked %v, want %v", r.asked, want)
			}
			if !view.Hold.Since.Equal(held) || view.Hold.Release != 2 || view.Revision != was.Revision+1 {
				t.Errorf("hold %+v at revision %d, held at %s after %d", view.Hold, view.Revision, held, was.Revision)
			}
			if r.turn.Held == nil || r.turn.Held.Child != "zone-1" || r.turn.Joining || !reflect.DeepEqual(r.turn.Run, before.OperationRun) {
				t.Errorf("turn %+v", r.turn)
			}
			unchanged := func(what string) {
				t.Helper()
				if run := r.run(); !reflect.DeepEqual(run.OperationRun, before.OperationRun) || !reflect.DeepEqual(run.Controls, before.Controls) {
					t.Fatalf("%s: %+v, want %+v", what, run, before)
				}
				if got := r.actions(); !slices.Equal(got, actions) {
					t.Fatalf("%s: commands %v, want %v", what, got, actions)
				}
			}
			unchanged("the first look")
			d := r.due(r.ref)
			if want := (Wait{Name: "loom.operation:A", Owner: "build-ops", Deadline: start.Add(10 * time.Hour), Reason: "unsupported_child"}); d.Parked || !sameWaits(d.Waits, []Wait{want}) ||
				d.NextAction.Reason != "unsupported_child" || d.NextAction.Owner != "build-ops" || !d.NextAction.Deadline.Equal(want.Deadline) {
				t.Errorf("due %+v", d)
			}

			// The retry's time and a deadline pass. Every look asks, and writes nothing.
			for range 12 {
				r.clock.Jump(time.Hour)
				r.lookNow()
				if len(r.asked) != 7 {
					t.Fatalf("asked %v", r.asked)
				}
			}
			unchanged("12 hours later")
			if got := r.view(); got.Revision != view.Revision {
				t.Errorf("revision %d, then %d", view.Revision, got.Revision)
			}

			// The running child finishes, once, and nothing follows from it yet.
			r.finish("running", g02Result)
			g02Report(t, r.Client, r.ref, "running", 1, g02Result, false, nil)
			g02Report(t, r.Client, r.ref, "late", 1, g02Result, false, ErrOperationAttemptInactive)
			r.lookNow()
			if got := r.heldFor("zone-1", "zone", start.Add(10*time.Hour)); got.Revision != view.Revision+1 || !got.Hold.Since.Equal(held) {
				t.Errorf("after the finish: revision %d, hold %+v", got.Revision, got.Hold)
			}
			r.is(OperationSucceeded, "done", "running")
			r.is(OperationRetryWait, "retry")
			r.is(OperationRunning, "late")
			r.is(OperationQueued, "paused", "next", "zone-1", "zone-2")
			if got := r.actions(); !slices.Equal(got, actions) {
				t.Fatalf("commands during the hold: %v", got)
			}

			r.deploy(fits)
			r.lookNow()
			if got := r.view(); got.Hold != nil || r.turn.Held != nil {
				t.Fatalf("still held: %+v", got.Hold)
			}
			if d := r.due(r.ref); d.Waits[0].Reason != "" || d.NextAction.Reason != "" {
				t.Errorf("due after the hold: %+v", d)
			}
			if late := r.child("late"); late.Status != OperationFailed || late.Reason != "child_deadline" || late.Attempt != 1 {
				t.Errorf("the child past its deadline: %+v", late)
			}
			r.is(OperationRunning, "retry", "next")
			if got := r.actions()[len(actions):]; len(got) != 3 || !strings.HasPrefix(got[0], "stop late/1") || !strings.HasPrefix(got[1], "start retry/2") || !strings.HasPrefix(got[2], "start next/1") {
				t.Errorf("commands after the hold: %v", got)
			}
			r.intervene("paused", OperationResumeChild)
			for range 5 {
				r.works()
				for _, id := range g02Status(r.run().OperationRun, OperationRunning) {
					r.finish(id, g02Result)
				}
				r.lookNow()
			}
			if run := r.run(); !run.Joined || len(g02Status(run.OperationRun, OperationSucceeded)) != 7 {
				t.Errorf("at the end: %+v", run)
			}
			r.ranOnce()
		})

		t.Run("said by the command builder", func(t *testing.T) {
			r := newOperationRig(t, store, start, opPlan(t, start.Add(7*24*time.Hour), "first dns", "zone-1 zone first", "other dns first"), opts)
			r.deploy(fits)
			r.ref = r.begin("Item")
			r.lookNow()
			r.finish("first", g02Result)
			before, actions := r.run(), r.actions()
			late := lacks
			late.late = true
			r.deploy(late)
			for range 2 {
				r.lookNow()
				if view := r.heldFor("zone-1", "zone", r.view().Hold.Since.Add(LoopParkFor)); view.Revision != before.Version+1 {
					t.Errorf("revision %d after %d", view.Revision, before.Version)
				}
				if run := r.run(); !reflect.DeepEqual(run.OperationRun, before.OperationRun) || !slices.Equal(r.actions(), actions) {
					t.Fatalf("something of the turn was kept: %+v", run)
				}
			}
			r.deploy(fits)
			r.lookNow()
			r.is(OperationRunning, "zone-1", "other")
		})

		t.Run("when it is frozen", func(t *testing.T) {
			r := newOperationRig(t, store, start, opPlan(t, start.Add(time.Hour), "first dns", "zone-1 zone"), opts)
			r.deploy(lacks)
			r.ref = r.begin("Item")
			r.lookNow()
			r.heldFor("zone-1", "zone", start.Add(time.Hour))
			r.is(OperationQueued, "first", "zone-1")
			// a person may still cancel what the build cannot run
			r.intervene("zone-1", OperationCancelChild)
			r.lookNow()
			if view := r.view(); view.Hold != nil {
				t.Fatalf("held for a finished child: %+v", view.Hold)
			}
			r.is(OperationRunning, "first")
		})

		t.Run("with the date of the children that are left", func(t *testing.T) {
			plan := opPlan(t, start.Add(7*24*time.Hour), "soon dns", "sooner dns", "zone-1 zone")
			plan.Groups[0].Children[0].Deadline, plan.Groups[0].Children[1].Deadline = start.Add(9*time.Hour), start.Add(6*time.Hour)
			r := newOperationRig(t, store, start, plan, opts)
			r.deploy(fits)
			r.ref = r.begin("Item")
			r.lookNow()
			r.deploy(lacks)
			r.lookNow()
			since := r.clock.Now()
			// each is one revision, and the date needs none of its own
			revision := r.heldFor("zone-1", "zone", start.Add(6*time.Hour)).Revision
			r.finish("sooner", g02Result)
			r.heldFor("zone-1", "zone", start.Add(9*time.Hour))
			r.intervene("soon", OperationCancelChild)
			r.heldFor("zone-1", "zone", since.Add(LoopParkFor))
			r.lookNow()
			if got := r.heldFor("zone-1", "zone", since.Add(LoopParkFor)).Revision; got != revision+2 {
				t.Errorf("revision %d after %d", got, revision)
			}
			if d := r.due(r.ref); !d.NextAction.Deadline.Equal(since.Add(LoopParkFor)) {
				t.Errorf("due %+v", d.NextAction)
			}
		})

		t.Run("and not the instance's other operations", func(t *testing.T) {
			r := newOperationRig(t, store, start, opPlan(t, start.Add(7*24*time.Hour), "zone-1 zone"), opts)
			other := opPlan(t, start.Add(7*24*time.Hour), "x dns", "y dns x")
			other.ID = "B"
			r.say = func(ctx context.Context, version int) ([]Command, error) {
				if _, found, err := LoadOperationPlan(ctx, "A"); err != nil || !found {
					return nil, errors.Join(err, FreezeOperationPlan(ctx, r.plan))
				}
				if _, found, err := LoadOperationPlan(ctx, "B"); err != nil {
					return nil, err
				} else if !found {
					if err := FreezeOperationPlan(ctx, other); err != nil {
						return nil, err
					}
				}
				at := LookingAt(ctx)
				if _, err := AdvanceOperation(ctx, "B", opts, func(a OperationAction) (Command, error) {
					return &g02WorkCommand{CommandBase: CommandBase{Namespace: at.Namespace, AggregateID: at.ID}, Action: a}, nil
				}); err != nil {
					return nil, err
				}
				return r.look(ctx, version)
			}
			r.deploy(lacks)
			r.ref = r.begin("Item")
			r.lookNow()
			r.lookNow()
			r.heldFor("zone-1", "zone", r.clock.Now().Add(LoopParkFor))
			if ok, err := r.FinishOperationChild(t.Context(), r.ref, "B", "x", 1, g02Result); !ok || err != nil {
				t.Fatalf("finish %t, %v", ok, err)
			}
			r.lookNow()
			if run, _, err := r.OperationRun(t.Context(), r.ref, "B"); err != nil || !slices.Equal(g02Status(run, OperationRunning), []string{"y"}) {
				t.Errorf("the other operation: %+v, %v", run, err)
			}
			r.is(OperationQueued, "zone-1")
		})

		t.Run("until an older Loom writes the run", func(t *testing.T) {
			r := newOperationRig(t, store, start, opPlan(t, start.Add(7*24*time.Hour), "first dns", "zone-1 zone"), opts)
			r.deploy(lacks)
			r.ref = r.begin("Item")
			r.lookNow()
			// it reads and writes the run and its history without the hold
			run := r.run()
			run.Hold, run.Version = nil, 0
			raw, err := json.Marshal(run)
			if err != nil {
				t.Fatal(err)
			}
			tx, err := r.db.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(t.Context())
			if err := errors.Join(r.updateOperationRun(t.Context(), tx, r.ref, operationRunDraft{id: "A", revision: 1, raw: raw, history: []byte(`{}`)}), tx.Commit(t.Context())); err != nil {
				t.Fatal(err)
			}
			if h := r.view().Hold; h != nil {
				t.Errorf("still shown as held: %+v", h)
			}
			r.lookNow()
			r.heldFor("zone-1", "zone", r.clock.Now().Add(LoopParkFor))
		})

		t.Run("and no other error does", func(t *testing.T) {
			r := newOperationRig(t, store, start, opPlan(t, start.Add(time.Hour), "first dns"), opts)
			broken := errors.New("the catalogue is gone")
			r.deploy(opBuild{})
			r.opts.Supports = func(OperationPolicy, OperationChild) error { return broken }
			r.ref = r.begin("Item")
			r.clock.Jump(time.Minute)
			r.pollsTo(1, "Item@1")
			if d := r.due(r.ref); d.Failures != 1 || !strings.Contains(d.LastError, broken.Error()) {
				t.Errorf("due %+v", d)
			}
			if _, found, err := r.OperationRunControl(t.Context(), r.ref, "A"); found || err != nil {
				t.Errorf("a run was written: %v", err)
			}
		})

		t.Run("and tells the parent of its date once", func(t *testing.T) {
			r := newOperationRig(t, store, start, opPlan(t, start.Add(7*24*time.Hour), "zone-1 zone"), opts)
			lacks := lacks
			lacks.loop = loopAt{name: "Item", parent: "Node"}
			r.deploy(lacks)
			r.ref = r.begin("Item")
			r.lookNow()
			if h := r.view().Hold; h == nil {
				t.Fatal("not held")
			}
			r.clock.Jump(LoopParkFor)
			expired := 0
			for range 5 {
				r.clock.Jump(time.Minute)
				r.told = nil
				if _, err := r.lookDue(t.Context(), 100); err != nil {
					t.Fatal(err)
				}
				for _, told := range r.told {
					for _, n := range told.ChildNotes {
						if n.What == ChildWaitExpired && n.Wait == "loom.operation:A" {
							expired++
						}
					}
				}
			}
			if expired != 1 {
				t.Errorf("the parent was told %d times that the date passed", expired)
			}
		})

		t.Run("and an instance without a handler holds its operations", func(t *testing.T) {
			plan := opPlan(t, start.Add(7*24*time.Hour), "first dns", "zone-1 zone first")
			r := newOperationRig(t, store, start, plan, opts)
			two, one := fits, fits
			two.loop, one.loop = loopAt{name: "Item", version: 2, carries: []int{1}}, loopAt{name: "Item", version: 1}
			r.deploy(two)
			r.ref = r.begin("Item")
			r.lookNow()
			before := r.run()
			r.deploy(one)
			r.clock.Jump(time.Minute)
			r.pollsTo(1)
			r.held(r.ref, 2, 1)
			view := r.view()
			if h := view.Hold; h == nil || h.Code != "no_workflow_handler" || h.Child != "" || h.Owner != "operators" || !strings.Contains(h.Reason, "no look of Item at version 2") ||
				!strings.Contains(h.Remedy, "deploy a build that carries version 2") || !h.Deadline.Equal(r.clock.Now().Add(LoopParkFor)) || view.Revision != before.Version+1 {
				t.Fatalf("hold %+v at revision %d", h, view.Revision)
			}
			if run := r.run(); !reflect.DeepEqual(run.OperationRun, before.OperationRun) {
				t.Errorf("run %+v, want %+v", run, before)
			}
			r.finish("first", g02Result)
			if r.view().Hold == nil {
				t.Error("a finish ended the hold")
			}
			r.deploy(two)
			if view := r.view(); view.Hold != nil {
				t.Errorf("held after the release: %+v", view.Hold)
			}
			r.lookNow()
			r.is(OperationRunning, "zone-1")
		})
	})
}

// TestWorkflowVersionPersonAnswersAfterDeploys: a step that waits 72 hours for a
// person, in a plan of 7 days. The second deploy cannot run another step, so
// the person answers a held operation.
func TestWorkflowVersionPersonAnswersAfterDeploys(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := time.Now().UTC().Truncate(time.Microsecond)
		plan := opPlan(t, start.Add(7*24*time.Hour), "approve person", "dns-1 dns", "dns-2 dns", "zone-1 zone approve")
		for name, second := range map[string]opBuild{
			"both builds fit":                {kinds: strings.Fields(opKindsBuild)},
			"the second holds the operation": {kinds: []string{"dns", "person"}},
		} {
			t.Run(name, func(t *testing.T) {
				r := newOperationRig(t, store, start, plan, OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 2, MaxAttempts: 3, Owner: "build-ops"}})
				until := func(at time.Duration) {
					t.Helper()
					for r.clock.Now().Add(time.Hour).Before(start.Add(at)) {
						r.clock.Jump(time.Hour - time.Minute)
						r.lookNow()
						r.works()
					}
				}
				r.deploy(opBuild{})
				r.ref = r.begin("Item")
				r.lookNow()
				asked := r.clock.Now()
				r.works()
				// the child that waits for a person has one of the two slots
				r.is(OperationRunning, "approve", "dns-1")
				r.is(OperationQueued, "dns-2", "zone-1")
				r.finish("dns-1", g02Result)
				r.lookNow()
				r.is(OperationRunning, "approve", "dns-2")
				r.finish("dns-2", g02Result)

				until(24 * time.Hour)
				r.deploy(opBuild{kinds: strings.Fields(opKindsBuild)})
				until(48 * time.Hour)
				r.deploy(second)
				until(73 * time.Hour)
				r.clock.Jump(asked.Add(72 * time.Hour).Sub(r.clock.Now()))
				lacks := !slices.Contains(second.kinds, "zone")
				if held := r.view().Hold != nil; held != lacks {
					t.Fatalf("held=%t", held)
				}
				if c := r.child("approve"); c.Status != OperationRunning || c.Attempt != 1 || !c.Deadline.Equal(plan.Deadline) {
					t.Fatalf("the step that waits: %+v", c)
				}
				r.finish("approve", OperationFinish{Result: json.RawMessage(`{"by":"ann"}`)})
				r.lookNow()
				if lacks {
					r.is(OperationQueued, "zone-1")
					r.heldFor("zone-1", "zone", r.view().Hold.Since.Add(LoopParkFor))
					r.deploy(opBuild{kinds: strings.Fields(opKindsBuild)})
					r.lookNow()
				}
				r.is(OperationRunning, "zone-1")
				r.works()
				r.finish("zone-1", g02Result)
				r.lookNow()
				view := r.view()
				if !view.Joined || view.Verdict != OperationPassed || !r.clock.Now().Before(plan.Deadline) {
					t.Errorf("at the end: %+v", view)
				}
				first := view.Groups[0].Children[0]
				if took, ok := first.ElapsedAt(r.clock.Now()); !ok || took != 72*time.Hour || len(first.Attempts) != 1 {
					t.Errorf("the person took %s in %d attempts", took, len(first.Attempts))
				}
				r.ranOnce()
			})
		}
	})
}
