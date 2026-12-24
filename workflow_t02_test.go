package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
)

const (
	t02PlanID     = "candidate-A"
	t02Owner      = "checks-operator"
	t02Probe      = "provider-status"
	t02EventName  = "ConformanceRecorded"
	t02Crash      = "simulated crash before provider send"
	t02ReportV1   = 1
	t02ReportV2   = 2
	t02ProbeAfter = 20 * time.Second
	t02StuckAfter = 90 * time.Second
)

type t02Attempt struct {
	Parent ChildRef
	Plan   string
	Child  string
	Number int
}

type t02Report struct {
	Attempt t02Attempt
	Version int
	Passed  bool
}

type t02Event struct {
	Kind     string
	Child    string
	Attempt  int
	Report   *t02Report
	Findings []OperationFinding
}

func (*t02Event) LoomEvent() string { return t02EventName }

type t02Record struct {
	CommandBase
	Event t02Event
}

func (*t02Record) LoomCommand() string { return "RecordConformance" }

type t02State struct{ events []t02Event }

func (s *t02State) Fold(_ string, data any) error {
	s.events = append(s.events, *data.(*t02Event))
	return nil
}

func t02Command(ref ChildRef, event t02Event) *t02Record {
	return &t02Record{CommandBase{Namespace: ref.Namespace, AggregateID: ref.ID}, event}
}

// Only the remote boundary is synthetic. Receipt lookup requires the exact
// key sent to the provider. Retain the ledger when the local clients close.
type t02Job struct {
	key, stopKey string
	finish       *t02Report
}

type t02Call struct {
	attempt t02Attempt
	kind    string
	key     string
}

type t02Provider struct {
	jobs  map[t02Attempt]*t02Job
	calls []t02Call
	// The fault affects only the first compile submission and, for a lost
	// acknowledgement, the first status lookup by its submission key.
	crashBeforeSend, loseAcknowledgement, lookupUnavailable bool
}

func (p *t02Provider) submit(kind string, attempt t02Attempt, key string) (string, error) {
	p.calls = append(p.calls, t02Call{attempt, kind, key})
	job := p.jobs[attempt]
	if kind == "stop" {
		if job == nil || job.finish != nil || (job.stopKey != "" && job.stopKey != key) {
			return "", Persistent(fmt.Errorf("unexpected stop for %+v", attempt))
		}
		job.stopKey = key
		return "stopped", nil
	}
	if attempt.Child == "compile" && p.crashBeforeSend {
		p.crashBeforeSend = false
		panic(t02Crash)
	}
	if job != nil && job.key != key {
		return "", Persistent(fmt.Errorf("second provider key for %+v", attempt))
	}
	if job == nil {
		p.jobs[attempt] = &t02Job{key: key}
	}
	if attempt.Child == "compile" && p.loseAcknowledgement {
		p.loseAcknowledgement = false
		return "", NotYet("provider accepted the job but the acknowledgement was lost")
	}
	return "accepted", nil
}

func (p *t02Provider) lookup(kind string, attempt t02Attempt, key string) (string, EffectAcceptance, error) {
	p.calls = append(p.calls, t02Call{attempt, "lookup-" + kind, key})
	if attempt.Child == "compile" && p.lookupUnavailable {
		p.lookupUnavailable = false
		return "", EffectUnknown, nil
	}
	job := p.jobs[attempt]
	if job != nil {
		if kind == "start" && job.key == key {
			return "accepted", EffectAccepted, nil
		}
		if kind == "stop" && job.stopKey == key {
			return "stopped", EffectAccepted, nil
		}
	}
	return "", EffectAbsent, nil
}

func (p *t02Provider) callKinds(attempt t02Attempt) []string {
	var kinds []string
	for _, call := range p.calls {
		if call.attempt == attempt {
			kinds = append(kinds, call.kind)
		}
	}
	return kinds
}

type t02Fixture struct {
	t        *testing.T
	schedule *faultschedule.Schedule
	start    time.Time
	config   Config
	provider t02Provider
	north    ChildRef
	south    ChildRef
	client   *Client
	close    func() error
}

func newT02Fixture(t *testing.T, store string) *t02Fixture {
	t.Helper()
	start := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	id := uuid.MustParse("10000000-0000-4000-8000-000000000002")
	f := &t02Fixture{
		t: t, start: start, schedule: faultschedule.New(202, start),
		config:   Config{Generation: -1, Logger: slog.New(slog.DiscardHandler)},
		provider: t02Provider{jobs: make(map[t02Attempt]*t02Job)},
		north:    ChildRef{"Item", "north", id},
		south:    ChildRef{"Item", "south", id},
	}
	if store == "sqlite" {
		f.config.SQLitePath = filepath.Join(t.TempDir(), "t02.db")
	} else {
		f.config.DB = checkpointPG(t, nil)
	}
	return f
}

func (f *t02Fixture) check(err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *t02Fixture) open(look func(context.Context) ([]Command, error)) (*Client, func() error) {
	f.t.Helper()
	cfg := f.config
	cfg.Registry = &Registry{
		Service: "workflow_t02",
		Aggregates: []*AggregateDef{{
			Name: "Item", Look: look, NewState: func() AggregateState { return &t02State{} },
			Commands: []*CommandDef{{
				Name: "RecordConformance", Emits: []string{t02EventName},
				Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
					return []any{&cmd.(*t02Record).Event}, nil
				},
			}},
		}},
		Events: []*EventDef{{Name: t02EventName, New: func() any { return &t02Event{} }}},
		Processes: []*ReactorDef{{
			Name: "providerDispatch", From: FromOrigin, Events: []string{t02EventName},
			Effects: []string{"provider"}, Retry: &RetryPolicy{Max: 3, Min: time.Second, MaxBackoff: time.Second},
			React: f.react,
		}},
	}
	c, _, closeStore, err := newWorkflowTestClient(cfg, f.schedule.Clock())
	f.check(err)
	f.t.Cleanup(func() { f.check(closeStore()) })
	return c, closeStore
}

func (f *t02Fixture) restart(look func(context.Context) ([]Command, error)) {
	f.t.Helper()
	if f.close != nil {
		f.check(f.close())
	}
	f.client, f.close = f.open(look)
}

func (f *t02Fixture) look(defaultVersion int, probe bool) func(context.Context) ([]Command, error) {
	return func(ctx context.Context) ([]Command, error) {
		l := LookingAt(ctx)
		ref := ChildRef{l.Aggregate, l.Namespace, l.ID}
		plan, found, err := LoadOperationPlan(ctx, t02PlanID)
		if err != nil {
			return nil, err
		}
		if !found {
			plan = OperationPlan{
				ID: t02PlanID, Version: OperationPlanVersion, InputDigest: "synthetic:A",
				PolicyRevision: fmt.Sprintf("p%d", defaultVersion),
				Policy:         json.RawMessage(fmt.Sprintf("%d", defaultVersion)),
				Deadline:       f.start.Add(3 * time.Minute),
				Groups: []OperationGroup{
					{ID: "build", Heading: "Build", Children: []OperationChild{{ID: "compile", Requirement: OperationRequired}}},
					{ID: "quality", Heading: "Quality", Children: []OperationChild{
						{ID: "review", Requirement: OperationRequired},
						{ID: "monitor", Requirement: OperationRequired, Deadline: f.start.Add(t02StuckAfter)},
					}},
				},
			}
			if err := FreezeOperationPlan(ctx, plan); err != nil {
				return nil, err
			}
			if probe && ref == f.north {
				if err := WaitFor(ctx, Wait{Name: t02Probe, Owner: t02Owner, Deadline: f.start.Add(t02ProbeAfter)}); err != nil {
					return nil, err
				}
			}
		}
		turn, err := AdvanceOperation(ctx, plan.ID, OperationAdvance{
			Dispatch: OperationDispatch{MaxConcurrent: 3, MaxAttempts: 1, Owner: t02Owner},
		}, func(action OperationAction) (Command, error) {
			return t02Command(ref, t02Event{Kind: string(action.Kind), Child: action.Child.ID, Attempt: action.Child.Attempt}), nil
		})
		if err != nil {
			return nil, err
		}
		var cmds []Command
		if _, expired := l.ExpiredWait(t02Probe); expired {
			cmds = append(cmds, t02Command(ref, t02Event{Kind: "probe", Child: "compile", Attempt: 1}))
		}
		var reportVersion int
		if err := json.Unmarshal(plan.Policy, &reportVersion); err != nil {
			return nil, err
		}
		for _, msg := range l.Inbox {
			var report t02Report
			if msg.Source == "provider" && json.Unmarshal(msg.Payload, &report) == nil &&
				report.Attempt.Parent == ref && report.Attempt.Plan == plan.ID && report.Version == reportVersion {
				cmds = append(cmds, t02Command(ref, t02Event{Kind: "report", Report: &report}))
			}
		}
		if turn.Run.Joined {
			LookDone(ctx)
		}
		if turn.Joining {
			if turn.Outcome.Verdict == OperationPassed {
				cmds = append(cmds, t02Command(ref, t02Event{Kind: "integrate"}))
			} else if slices.ContainsFunc(turn.Run.Children, func(child OperationChildRun) bool {
				return child.ID == "monitor" && child.Status == OperationFailed && child.Reason == "child_deadline"
			}) {
				repair, opening, err := RecordOperationRepair(ctx, plan.ID, []OperationFinding{
					{ID: "monitor-timeout", EvidenceRef: "fixture:A/monitor/1"},
				})
				if err != nil {
					return nil, err
				}
				if opening {
					cmds = append(cmds, t02Command(ref, t02Event{Kind: "repair", Findings: repair.Findings}))
				}
			}
		}
		return cmds, nil
	}
}

func (f *t02Fixture) react(ctx context.Context, event *Event) ([]Command, error) {
	c := ctx.Value(readerKey{}).(*Client)
	e := event.Data.(*t02Event)
	ref := ChildRef{event.AggregateType, event.Namespace, event.AggregateID}
	attempt := t02Attempt{ref, t02PlanID, e.Child, e.Attempt}
	switch e.Kind {
	case "start", "stop":
		raw, err := json.Marshal(attempt)
		if err != nil {
			return nil, err
		}
		key := fmt.Sprintf("provider/%s/%s/%s/%d", e.Kind, attempt.Plan, attempt.Child, attempt.Number)
		_, err = OnceReconciled(ctx, key, raw, func(_ context.Context, req EffectIntent) (string, error) {
			var subject t02Attempt
			if err := json.Unmarshal(req.Payload, &subject); err != nil {
				return "", Persistent(err)
			}
			if subject != attempt || req.Namespace != ref.Namespace || req.AggregateType != ref.Aggregate || req.AggregateID != ref.ID {
				return "", Persistent(errors.New("provider intent changed subject"))
			}
			return f.provider.submit(e.Kind, subject, req.ProviderKey)
		}, func(_ context.Context, req EffectIntent) (string, EffectAcceptance, error) {
			return f.provider.lookup(e.Kind, attempt, req.ProviderKey)
		})
		return nil, err
	case "report":
		_, err := t02Finish(ctx, c, *e.Report)
		return nil, err
	case "probe":
		f.provider.calls = append(f.provider.calls, t02Call{attempt: attempt, kind: "probe"})
		if job := f.provider.jobs[attempt]; job != nil && job.finish != nil {
			_, err := t02Finish(ctx, c, *job.finish)
			return nil, err
		}
	}
	return nil, nil
}

func t02Finish(ctx context.Context, c *Client, report t02Report) (bool, error) {
	attempt := report.Attempt
	finish := OperationFinish{Result: json.RawMessage(`{"verdict":"passed"}`)}
	if !report.Passed {
		finish = OperationFinish{Failure: &WorkflowFailure{Class: FailureWork, Code: "rejected", Remedy: "inspect report"}}
	}
	return c.FinishOperationChild(ctx, attempt.Parent, attempt.Plan, attempt.Child, attempt.Number, finish)
}

func (f *t02Fixture) seed(ref ChildRef) {
	f.t.Helper()
	f.check(f.client.Dispatch(f.t.Context(), t02Command(ref, t02Event{Kind: "open"})))
}

func (f *t02Fixture) stepProcess() {
	f.t.Helper()
	_, err := w05Step(f.client, f.client.reg.Processes[0])(f.t.Context())
	f.check(err)
}

func (f *t02Fixture) stepTimers(want int) {
	f.t.Helper()
	n, err := f.client.fireDueTimers(f.t.Context(), 10)
	if n != want || err != nil {
		f.t.Fatalf("timers fired %d, want %d: %v", n, want, err)
	}
}

func (f *t02Fixture) timerAt(want time.Time) {
	f.t.Helper()
	var at time.Time
	f.check(f.client.db.QueryRow(f.t.Context(), `SELECT fire_at FROM loom_timers WHERE service=$1`,
		f.client.reg.Service).Scan(&at))
	if !at.Equal(want) {
		f.t.Fatalf("durable provider retry due %s, want %s (workflow clock)", at.UTC(), want.UTC())
	}
}

func (f *t02Fixture) at(offset time.Duration, name string, run func()) {
	f.schedule.At(offset, name, func(time.Time) error {
		run()
		return nil
	})
}

func (f *t02Fixture) completedReport(ref ChildRef, child string) t02Report {
	f.t.Helper()
	attempt := t02Attempt{ref, t02PlanID, child, 1}
	job := f.provider.jobs[attempt]
	if job == nil || job.stopKey != "" || job.finish != nil {
		f.t.Fatalf("test provider cannot finish %+v: %+v", attempt, job)
	}
	report := t02Report{Attempt: attempt, Version: t02ReportV1, Passed: true}
	job.finish = &report
	return report
}

func (f *t02Fixture) events(ref ChildRef, kind string) []t02Event {
	f.t.Helper()
	state, _, err := f.client.Load(f.t.Context(), ref.Aggregate, ref.Namespace, ref.ID)
	f.check(err)
	var result []t02Event
	for _, event := range state.(*t02State).events {
		if event.Kind == kind {
			result = append(result, event)
		}
	}
	return result
}

func (f *t02Fixture) assertClosed(ref ChildRef, verdict OperationVerdict, decisions string) {
	f.t.Helper()
	ctx := f.t.Context()
	run, found, err := f.client.OperationRun(ctx, ref, t02PlanID)
	f.check(err)
	if !found || !run.Joined || len(run.Children) != 3 {
		f.t.Fatalf("%s left an open run: %+v", ref.Namespace, run)
	}
	outcome, found, err := f.client.OperationOutcome(ctx, ref, t02PlanID)
	f.check(err)
	if !found || outcome.Verdict != verdict || len(outcome.Groups) != 2 ||
		outcome.Groups[0] != (OperationGroupOutcome{ID: "build", Verdict: OperationPassed, Settled: true}) ||
		outcome.Groups[1] != (OperationGroupOutcome{ID: "quality", Verdict: verdict, Settled: true}) {
		f.t.Fatalf("%s grouped outcome: %+v", ref.Namespace, outcome)
	}
	f.t.Logf("%s final groups: Build=%s Quality=%s", ref.Namespace, outcome.Groups[0].Verdict, outcome.Groups[1].Verdict)
	for _, child := range run.Children {
		job := f.provider.jobs[t02Attempt{ref, t02PlanID, child.ID, child.Attempt}]
		if child.Attempt != 1 || job == nil {
			f.t.Fatalf("%s/%s has no provider job for attempt %d", ref.Namespace, child.ID, child.Attempt)
		}
		finished, stopped := job.finish != nil, job.stopKey != ""
		if finished == stopped {
			f.t.Fatalf("%s/%s attempt %d has no unique terminal provider disposition: %+v", ref.Namespace, child.ID, child.Attempt, job)
		}
	}
	_, found, err = f.client.LoopDue(ctx, ref.Aggregate, ref.Namespace, ref.ID)
	f.check(err)
	if found {
		f.t.Fatalf("%s left an open loop", ref.Namespace)
	}
	var recorded []string
	for _, kind := range []string{"repair", "integrate"} {
		for range f.events(ref, kind) {
			recorded = append(recorded, kind)
		}
	}
	if !slices.Equal(recorded, []string{decisions}) {
		f.t.Fatalf("%s decisions %v, want one %s", ref.Namespace, recorded, decisions)
	}
}

func (f *t02Fixture) assertNoPendingDelivery(wantEffects int) {
	f.t.Helper()
	letters, err := f.client.DeadLetters(f.t.Context(), 10)
	f.check(err)
	if len(letters) != 0 {
		f.t.Fatalf("unexpected dead letters: %+v", letters)
	}
	effects, err := f.client.Effects(f.t.Context(), "", wantEffects+1)
	f.check(err)
	if len(effects) != wantEffects || slices.ContainsFunc(effects, func(e EffectRecord) bool { return e.Status != "done" }) {
		f.t.Fatalf("expected %d settled effect rows: %+v", wantEffects, effects)
	}
	var timers int
	f.check(f.client.db.QueryRow(f.t.Context(), `SELECT count(*) FROM loom_timers WHERE service=$1`,
		f.client.reg.Service).Scan(&timers))
	if timers != 0 {
		f.t.Fatalf("left %d provider retries", timers)
	}
}

func TestWorkflowT02SubmissionRecovery(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		cases := []struct {
			name      string
			crash     bool
			retryAt   time.Duration
			recovered time.Duration
			calls     []string
		}{
			{"crash_before_send", true, effectSubmitLease, effectSubmitLease, []string{"start", "lookup-start", "start"}},
			{"accepted_unacknowledged", false, time.Second, 2 * time.Second, []string{"start", "lookup-start", "lookup-start"}},
		}
		var selected, executed, skipped int
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				selected++
				defer func() {
					if t.Skipped() {
						skipped++
					}
				}()
				f := newT02Fixture(t, store)
				look := f.look(t02ReportV1, false)
				f.restart(look)
				f.check(f.client.Migrate(t.Context()))
				f.seed(f.north)
				attempt := t02Attempt{f.north, t02PlanID, "compile", 1}
				f.provider.crashBeforeSend = tc.crash
				f.provider.loseAcknowledgement = !tc.crash
				f.provider.lookupUnavailable = !tc.crash
				f.at(0, "commit Build and Quality starts and lose the submission worker", func() {
					pollWorkflow(t, f.client, 2, 1)
					func() {
						if tc.crash {
							defer func() {
								if got := recover(); got != t02Crash {
									t.Fatalf("crash before send was not reached: %v", got)
								}
							}()
						}
						f.stepProcess()
					}()
					row := w05Record(t, f.client, "provider/start/candidate-A/compile/1")
					if row.Status != "running" || row.Attempts != 1 || row.ProviderKey == "" ||
						len(row.Result) != 0 || (f.provider.jobs[attempt] == nil) != tc.crash {
						t.Fatalf("before restart: effect=%+v provider accepted=%t", row, f.provider.jobs[attempt] != nil)
					}
					t.Logf("before restart: Build compile intent durable, provider accepted=%t, receipt absent", !tc.crash)
				})
				f.at(0, "restart and verify the durable retry", func() {
					f.restart(look)
					f.stepProcess()
					f.timerAt(f.start.Add(tc.retryAt))
					if calls := f.provider.callKinds(attempt); !slices.Equal(calls, []string{"start"}) {
						t.Fatalf("provider called before the retry was due: %v", calls)
					}
				})
				f.at(tc.retryAt-time.Microsecond, "retry is not due yet", func() { f.stepTimers(0) })
				f.at(tc.retryAt, "look up the original key before any resubmission", func() {
					f.stepTimers(1)
					if !tc.crash {
						f.timerAt(f.start.Add(tc.recovered))
						if calls := f.provider.callKinds(attempt); !slices.Equal(calls, []string{"start", "lookup-start"}) {
							t.Fatalf("uncertain lookup allowed another submit: %v", calls)
						}
						f.restart(look)
					}
				})
				if tc.recovered != tc.retryAt {
					f.at(tc.recovered, "reconcile the known acceptance after another restart", func() { f.stepTimers(1) })
				}
				f.at(tc.recovered, "finish all three jobs and commit the join", func() {
					if calls := f.provider.callKinds(attempt); !slices.Equal(calls, tc.calls) {
						t.Fatalf("compile provider calls %v, want %v", calls, tc.calls)
					}
					row := w05Record(t, f.client, "provider/start/candidate-A/compile/1")
					wantAttempts := 1
					if tc.crash {
						wantAttempts = 2
					}
					if row.Status != "done" || row.Attempts != wantAttempts || string(row.Result) != `"accepted"` {
						t.Fatalf("after restart: unsettled receipt %+v", row)
					}
					for _, call := range f.provider.calls {
						if call.attempt == attempt && call.key != row.ProviderKey {
							t.Fatalf("provider key changed across restart: %+v", call)
						}
					}
					for _, child := range []string{"compile", "review", "monitor"} {
						report := f.completedReport(f.north, child)
						if accepted, err := t02Finish(t.Context(), f.client, report); err != nil || !accepted {
							t.Fatalf("finish %s accepted=%t err=%v", child, accepted, err)
						}
					}
					pollWorkflow(t, f.client, 2, 1)
					f.stepProcess()
				})
				f.at(tc.recovered+LoopSoon, "settle the look's own decision event and close", func() {
					pollWorkflow(t, f.client, 2, 1)
					f.assertClosed(f.north, OperationPassed, "integrate")
					f.assertNoPendingDelivery(3)
					if len(f.provider.jobs) != 3 || len(f.events(f.north, "start")) != 3 {
						t.Fatal("got more or fewer starts than planned children")
					}
					t.Logf("after restart: compile receipt settled, provider calls=%v, one integration", tc.calls)
					executed++
				})
				f.check(f.schedule.Run(t.Logf))
			})
		}
		t.Logf("%s provider cases executed %d/%d selected (%d skipped, %d in matrix)", store, executed, selected, skipped, len(cases))
		if executed+skipped != selected {
			t.Errorf("provider conformance did not complete every selected case")
		}
	})
}

func (f *t02Fixture) due(ref ChildRef) (LoopDue, bool) {
	f.t.Helper()
	due, found, err := f.client.LoopDue(f.t.Context(), ref.Aggregate, ref.Namespace, ref.ID)
	f.check(err)
	return due, found
}

func (f *t02Fixture) run(ref ChildRef) OperationControlledRun {
	f.t.Helper()
	run, found, err := f.client.OperationRunControl(f.t.Context(), ref, t02PlanID)
	f.check(err)
	if !found {
		f.t.Fatalf("missing %s operation run", ref.Namespace)
	}
	return run
}

func TestWorkflowT02GroupedProviderConformance(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		f := newT02Fixture(t, store)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		f.restart(f.look(t02ReportV1, true))
		f.check(f.client.Migrate(ctx))
		f.seed(f.north)
		f.seed(f.south)
		upgraded := f.look(t02ReportV2, true)
		var completed []string
		f.at(0, "start both namespaces with the same item ID and two groups each", func() {
			pollWorkflow(t, f.client, 2, 2)
			f.stepProcess()
			if len(f.provider.jobs) != 6 {
				t.Fatalf("expected six separately addressed provider jobs, got %d", len(f.provider.jobs))
			}
			t.Log("north and south each have Build 0/1 and Quality 0/2, with three jobs running")
		})
		reports := make(map[t02Attempt]t02Report)
		f.at(time.Second, "restart with a newer report version and finish provider jobs", func() {
			f.restart(upgraded)
			for _, ref := range []ChildRef{f.north, f.south} {
				plan, found, err := f.client.OperationPlan(ctx, ref.Aggregate, ref.Namespace, ref.ID, t02PlanID)
				f.check(err)
				if !found || plan.Version != OperationPlanVersion || plan.PolicyRevision != "p1" || string(plan.Policy) != "1" ||
					!plan.Deadline.Equal(f.start.Add(3*time.Minute)) {
					t.Fatalf("restart changed the frozen plan for %s: %+v", ref.Namespace, plan)
				}
				for _, child := range []string{"compile", "review", "monitor"} {
					if ref == f.north && child == "monitor" {
						continue
					}
					report := f.completedReport(ref, child)
					reports[report.Attempt] = report
				}
			}
		})
		cursors := map[ChildRef]map[string]int64{f.north: {}, f.south: {}}
		deliver := func(target, subject ChildRef, child, deliveryID string, alter func(*t02Report)) func(time.Time) (string, error) {
			return func(time.Time) (string, error) {
				report, ok := reports[t02Attempt{subject, t02PlanID, child, 1}]
				if !ok {
					return "", fmt.Errorf("provider has no finish for %s/%s", subject.Namespace, child)
				}
				if alter != nil {
					alter(&report)
				}
				raw, err := json.Marshal(report)
				if err != nil {
					return "", err
				}
				cursor, err := f.client.DeliverWorkflowMessage(ctx, target.Aggregate, target.Namespace, target.ID,
					WorkflowDelivery{Source: "provider", DeliveryID: deliveryID, Payload: raw})
				prior, replay := cursors[target][deliveryID]
				want := int64(len(cursors[target]) + 1)
				if replay {
					want = prior
				}
				if err != nil || cursor != want {
					return "", fmt.Errorf("%s/%s cursor %d, want %d: %v", target.Namespace, deliveryID, cursor, want, err)
				}
				cursors[target][deliveryID] = cursor
				return fmt.Sprintf("cursor=%d replay=%t", cursor, replay), nil
			}
		}
		f.schedule.Message(2*time.Second, "north compile finish notification lost", nil)
		f.schedule.MessageResult(2*time.Second, "north review version 2", deliver(f.north, f.north, "review", "review-v2",
			func(r *t02Report) { r.Version, r.Passed = t02ReportV2, false }), 0)
		f.schedule.MessageResult(2*time.Second, "north review addressed to south", deliver(f.south, f.north, "review", "wrong-namespace", nil), 0)
		f.at(2*time.Second, "verify version skew and namespace isolation before valid reports arrive", func() {
			pollWorkflow(t, f.client, 2, 2)
			f.stepProcess()
			for _, ref := range []ChildRef{f.north, f.south} {
				run := f.run(ref)
				if run.Joined || len(f.events(ref, "report")) != 0 || slices.ContainsFunc(run.Children, func(child OperationChildRun) bool {
					return child.Status != OperationRunning
				}) {
					t.Fatalf("incompatible or cross-namespace report affected %s: %+v", ref.Namespace, run)
				}
			}
			completed = append(completed, "version skew")
		})
		f.schedule.MessageResult(2*time.Second, "south compile delayed", deliver(f.south, f.south, "compile", "compile", nil), time.Second)
		f.schedule.MessageResult(2500*time.Millisecond, "south review overtakes compile", deliver(f.south, f.south, "review", "review", nil), 0)
		f.schedule.MessageResult(3*time.Second, "south monitor", deliver(f.south, f.south, "monitor", "monitor", nil), 0)
		f.schedule.MessageResult(3*time.Second, "north review duplicated", deliver(f.north, f.north, "review", "review", nil), 0, 0)
		var acceptedVersion int64
		f.at(3*time.Second, "settle valid v1 reports against frozen p1", func() {
			if cursors[f.south]["review"] >= cursors[f.south]["compile"] {
				t.Fatal("delayed compile report did not arrive after review")
			}
			pollWorkflow(t, f.client, 2, 2)
			f.stepProcess()
			pollWorkflow(t, f.client, 2, 2)
			run := f.run(f.north)
			if run.Children[0].Status != OperationRunning || run.Children[1].Status != OperationSucceeded ||
				len(f.events(f.north, "report")) != 1 {
				t.Fatalf("north results before polling the provider: %+v", run.Children)
			}
			acceptedVersion = run.Version
		})
		f.schedule.MessageResult(4*time.Second, "north review conflicting finish", deliver(f.north, f.north, "review", "review-conflict",
			func(r *t02Report) { r.Passed = false }), 0)
		f.at(4*time.Second, "verify the first finish still owns the attempt", func() {
			pollWorkflow(t, f.client, 2, 2)
			f.stepProcess()
			north := f.run(f.north)
			if north.Version != acceptedVersion || north.Children[1].Status != OperationSucceeded ||
				north.Children[1].Finish == nil || north.Children[1].Finish.Failure != nil ||
				len(f.events(f.north, "report")) != 2 {
				t.Fatalf("conflicting finish changed the accepted result: %+v", north)
			}
			f.assertClosed(f.south, OperationPassed, "integrate")
			completed = append(completed, "conflicting finish")
		})
		f.at(5*time.Second, "restart while north lacks a finish notification", func() {
			f.restart(upgraded)
			pollWorkflow(t, f.client, 2, 1)
			due, found := f.due(f.north)
			if !found || !due.NextLook.Equal(f.start.Add(t02ProbeAfter)) || !slices.ContainsFunc(due.Waits, func(wait Wait) bool {
				return wait.Name == t02Probe && wait.Owner == t02Owner && wait.Deadline.Equal(due.NextLook)
			}) {
				t.Fatalf("north replacement claimant lost the owned provider poll: %+v", due)
			}
		})
		f.at(t02ProbeAfter-time.Microsecond, "provider poll is not due yet", func() {
			pollWorkflow(t, f.client, 2, 0)
		})
		f.at(t02ProbeAfter, "recover the lost finish through a durable status probe", func() {
			pollWorkflow(t, f.client, 2, 1)
			if f.run(f.north).Children[0].Status != OperationRunning || len(f.events(f.north, "probe")) != 1 {
				t.Fatal("expected one committed probe and no observed compile finish before process restart")
			}
			f.restart(upgraded)
			f.stepProcess()
			pollWorkflow(t, f.client, 2, 1)
			north := f.run(f.north)
			due, found := f.due(f.north)
			if north.Joined || north.Children[0].Status != OperationSucceeded || north.Children[2].Status != OperationRunning ||
				!found || len(due.Waits) != 1 || due.Waits[0] != (Wait{
				Name: operationWaitPrefix + t02PlanID, Owner: t02Owner, Deadline: f.start.Add(t02StuckAfter),
			}) {
				t.Fatalf("north after recovery: children=%+v due=%+v", north.Children, due)
			}
			t.Log("north after polling: Build 1/1, Quality 1/2, monitor still covered by an owned deadline")
			completed = append(completed, "lost finish")
		})
		f.at(t02ProbeAfter+LoopEvery, "periodic look preserves the stuck job's deadline", func() {
			pollWorkflow(t, f.client, 2, 1)
			due, found := f.due(f.north)
			if !found || !due.NextLook.Equal(f.start.Add(t02StuckAfter)) || len(f.events(f.north, "stop")) != 0 {
				t.Fatalf("periodic look changed the monitored deadline or stopped the job early: %+v", due)
			}
		})

		entered, release := make(chan struct{}), make(chan struct{})
		var retired chan error
		defer func() {
			if retired != nil {
				close(release)
				<-retired
			}
		}()
		var old *Client
		var closeOld func() error
		f.at(t02StuckAfter, "pause the old claimant after staging its timeout decision", func() {
			old, closeOld = f.open(func(ctx context.Context) ([]Command, error) {
				cmds, err := upgraded(ctx)
				if err != nil || len(cmds) != 1 || cmds[0].(*t02Record).Event.Kind != "repair" {
					return nil, fmt.Errorf("old claimant did not stage the repair: %v", err)
				}
				close(entered)
				<-release
				return cmds, nil
			})
			retired = make(chan error, 1)
			go func() {
				n, err := old.lookDue(ctx, 1)
				if n != 1 || err != nil {
					retired <- fmt.Errorf("old look claimed %d, want 1: %v", n, err)
					return
				}
				retired <- nil
			}()
			select {
			case <-entered:
			case err := <-retired:
				retired = nil
				t.Fatalf("old claimant exited before staging timeout: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			due, found := f.due(f.north)
			if !found || !due.Leased || due.Worker != old.loopWorker ||
				due.LeasedUntil == nil || !due.LeasedUntil.Equal(f.schedule.Clock().Now().Add(loopLease)) {
				t.Fatalf("old claimant did not hold a real lease: %+v", due)
			}
			pollWorkflow(t, f.client, 2, 0)
		})
		takeover := t02StuckAfter + loopLease + time.Microsecond
		f.at(takeover, "take over, fence the old repair and restart before the provider stop", func() {
			pollWorkflow(t, f.client, 2, 1)
			close(release)
			err := <-retired
			retired = nil
			f.check(err)
			f.check(closeOld())
			f.restart(upgraded)
			north := f.run(f.north)
			stops := f.events(f.north, "stop")
			job := f.provider.jobs[t02Attempt{f.north, t02PlanID, "monitor", 1}]
			if !north.Joined || north.Children[2].Status != OperationFailed || north.Children[2].Reason != "child_deadline" ||
				len(stops) != 1 || stops[0].Child != "monitor" || stops[0].Attempt != 1 ||
				len(f.events(f.north, "repair")) != 1 || job.finish != nil || job.stopKey != "" {
				t.Fatalf("timeout/lease takeover did not leave one durable stop and decision: children=%+v stops=%+v job=%+v",
					north.Children, stops, job)
			}
			completed = append(completed, "old lease")
			f.stepProcess()
			late := t02Report{Attempt: t02Attempt{f.north, t02PlanID, "monitor", 1}, Version: t02ReportV1, Passed: true}
			if accepted, err := t02Finish(ctx, f.client, late); accepted || !errors.Is(err, ErrOperationAttemptInactive) {
				t.Fatalf("late monitor finish accepted=%t err=%v", accepted, err)
			}
			if job.stopKey == "" || !slices.Equal(f.provider.callKinds(late.Attempt), []string{"start", "stop"}) {
				t.Fatalf("monitor did not stop exactly once: %+v", job)
			}
			completed = append(completed, "stuck job")
		})
		f.at(takeover+LoopSoon, "replay the provider feed and redeliver from the durable inbox after closure", func() {
			pollWorkflow(t, f.client, 2, 1)
			f.restart(upgraded)
			for _, ref := range []ChildRef{f.north, f.south} {
				var after int64
				for range len(cursors[ref]) {
					page, err := f.client.WorkflowInbox(ctx, ref.Aggregate, ref.Namespace, ref.ID, after, 1)
					f.check(err)
					if len(page) != 1 || page[0].Cursor != after+1 || page[0].Cursor != cursors[ref][page[0].DeliveryID] {
						t.Fatalf("%s replay after %d: %+v", ref.Namespace, after, page)
					}
					cursor, err := f.client.DeliverWorkflowMessage(ctx, ref.Aggregate, ref.Namespace, ref.ID, page[0].WorkflowDelivery)
					f.check(err)
					if cursor != page[0].Cursor {
						t.Fatalf("%s replay created cursor %d, want %d", ref.Namespace, cursor, page[0].Cursor)
					}
					after = cursor
				}
				page, err := f.client.WorkflowInbox(ctx, ref.Aggregate, ref.Namespace, ref.ID, after, 1)
				f.check(err)
				if len(page) != 0 {
					t.Fatalf("%s has unexpected accepted deliveries: %+v", ref.Namespace, page)
				}
			}
			// Rewind the ordinary process feed in this disposable store, so
			// re-delivery exercises the original effect scope and finish fence.
			callCount := len(f.provider.calls)
			f.check(saveCheckpoint(ctx, f.client.db, f.client.reg.Service, "process:providerDispatch", 0))
			f.stepProcess()
			calls := f.provider.calls[callCount:]
			if len(calls) != 1 || calls[0].kind != "probe" || calls[0].attempt.Parent != f.north {
				t.Fatalf("feed replay repeated a provider mutation or crossed namespaces: %+v", calls)
			}
			pollWorkflow(t, f.client, 2, 0)
			f.assertClosed(f.north, OperationBlocked, "repair")
			f.assertClosed(f.south, OperationPassed, "integrate")
			repair, found, err := f.client.OperationRepair(ctx, f.north, "synthetic:A")
			f.check(err)
			if !found || !slices.Equal(repair.Findings, []OperationFinding{{ID: "monitor-timeout", EvidenceRef: "fixture:A/monitor/1"}}) {
				t.Fatalf("north repair obligation: %+v", repair)
			}
			_, found, err = f.client.OperationRepair(ctx, f.south, "synthetic:A")
			f.check(err)
			if found || len(f.provider.jobs) != 6 || len(f.events(f.north, "start")) != 3 || len(f.events(f.south, "start")) != 3 {
				t.Fatal("replay created an extra or cross-namespace obligation or start")
			}
			f.assertNoPendingDelivery(7)
			completed = append(completed, "feed replay")
			t.Log("after takeover and replay: north has one repair and a confirmed monitor stop; south has one integration")
		})
		f.check(f.schedule.Run(t.Logf))
		want := []string{"version skew", "conflicting finish", "lost finish", "old lease", "stuck job", "feed replay"}
		t.Logf("%s grouped cases executed %d/%d: %v", store, len(completed), len(want), completed)
		if !slices.Equal(completed, want) {
			t.Fatalf("executed cases %v, want %v", completed, want)
		}
	})
}
