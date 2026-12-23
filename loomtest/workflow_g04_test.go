package loomtest_test

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
)

const (
	g04Policy   = "p17"
	g04Evidence = "verify"
	g04Review   = "independent"
	g04Gate     = "validate"
	g04Final    = "candidate-finalization"
	g04Repair   = "replacement-input"
)

type g04Event struct {
	Kind      string
	Candidate string
	Child     string
	Attempt   int
	Findings  []loom.OperationFinding
}

func (*g04Event) LoomEvent() string { return "ScenarioRecorded" }

type g04Record struct {
	loom.CommandBase
	Event g04Event
}

func (*g04Record) LoomCommand() string { return "RecordScenario" }

type g04State struct {
	Active string
	Events []g04Event
}

func (s *g04State) Fold(_ string, data any) error {
	event := *data.(*g04Event)
	if event.Kind == "candidate" {
		s.Active = event.Candidate
	}
	s.Events = append(s.Events, event)
	return nil
}

type g04Subject struct {
	Item      uuid.UUID
	Tenant    string
	Candidate string
	Digest    string
	Policy    string
}

type g04Report struct {
	Subject  g04Subject
	Check    string
	Attempt  int
	Finding  string
	Severity string
}

type g04Proof struct {
	Body      json.RawMessage
	Signature []byte
}

type g04Fixture struct {
	t               *testing.T
	config          loom.Config
	parent          loom.ChildRef
	a, b            loom.OperationPlan
	public          ed25519.PublicKey
	private         ed25519.PrivateKey
	investigation   bool
	commentAttempts atomic.Int32
}

func g04Plan(id string, deadline time.Time, investigation bool) loom.OperationPlan {
	headings := []string{"Build", "Review", "Quality", "Evidence", "Integration"}
	children := [][]string{
		{"compile", "unit", "integration-tests"},
		{g04Review},
		{"compatibility", "performance", "reliability"},
		{g04Evidence},
		{g04Gate},
	}
	labels := [][]string{
		{"Compile", "Unit tests", "Integration tests"},
		{"Independent review"},
		{"Compatibility", "Performance", "Reliability"},
		{"Verify signed results"},
		{"Validate merge candidate"},
	}
	if investigation {
		headings = []string{"Collection", "Peer assessment", "Analysis", "Provenance", "Case notes"}
		labels = [][]string{
			{"Read snapshots", "Compare samples", "Check sources"},
			{"Independent assessment"},
			{"Coverage", "Latency observations", "Continuity observations"},
			{"Verify source reports"},
			{"Validate investigation record"},
		}
	}
	plan := loom.OperationPlan{
		ID: id, Version: loom.OperationPlanVersion, InputDigest: "snapshot:" + id,
		PolicyRevision: g04Policy, Policy: json.RawMessage(`{"fixture":"p17"}`), Deadline: deadline,
	}
	var dependencies []string
	for i, heading := range headings {
		group := loom.OperationGroup{ID: fmt.Sprintf("group-%d", i), Heading: heading}
		for j, childID := range children[i] {
			child := loom.OperationChild{ID: childID, Heading: labels[i][j], Requirement: loom.OperationRequired}
			if childID == g04Gate {
				child.DependsOn = dependencies
			} else {
				dependencies = append(dependencies, childID)
			}
			group.Children = append(group.Children, child)
		}
		plan.Groups = append(plan.Groups, group)
	}
	return plan
}

func newG04Fixture(t *testing.T, store string, investigation bool) *g04Fixture {
	t.Helper()
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().UTC().Add(20 * time.Minute)
	f := &g04Fixture{
		t: t, investigation: investigation, public: public, private: private,
		parent: loom.ChildRef{Aggregate: "Item", Namespace: "north", ID: uuid.New()},
		a:      g04Plan("A", deadline, investigation), b: g04Plan("B", deadline, investigation),
		config: loom.Config{Generation: -1, LoopFailureLimit: 1, Logger: slog.New(slog.DiscardHandler)},
	}
	if store == "sqlite" {
		f.config.SQLitePath = loomtest.SQLitePath(t)
	} else {
		f.config.DB = loomtest.Postgres(t)
	}
	return f
}

func (f *g04Fixture) record(event g04Event) *g04Record {
	return &g04Record{
		CommandBase: loom.CommandBase{Namespace: f.parent.Namespace, AggregateID: f.parent.ID},
		Event:       event,
	}
}

func (f *g04Fixture) open() *loom.Client {
	f.t.Helper()
	cfg := f.config
	var c *loom.Client
	item := &loom.AggregateDef{
		Name: f.parent.Aggregate, NewState: func() loom.AggregateState { return &g04State{} },
		Look: func(ctx context.Context) ([]loom.Command, error) { return f.look(ctx, c) },
		Commands: []*loom.CommandDef{{
			Name: "RecordScenario", Emits: []string{"ScenarioRecorded"},
			Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
				return []any{&cmd.(*g04Record).Event}, nil
			},
		}},
	}
	cfg.Registry = &loom.Registry{
		Service: "g04fixture", Aggregates: []*loom.AggregateDef{item},
		Events: []*loom.EventDef{{Name: "ScenarioRecorded", New: func() any { return &g04Event{} }}},
		Processes: []*loom.ReactorDef{{
			Name: "commentOnRepair", Events: []string{"ScenarioRecorded"}, Effects: []string{"comment"}, From: loom.FromOrigin,
			React: func(ctx context.Context, event *loom.Event) ([]loom.Command, error) {
				if event.Data.(*g04Event).Kind != "repair" {
					return nil, nil
				}
				return nil, loom.Do(ctx, "comment", func(context.Context) error {
					f.commentAttempts.Add(1)
					return &loom.WorkflowFailure{Class: loom.FailurePermission, Code: "comment_rejected",
						Owner: "delivery", Remedy: "restore comment permission"}
				})
			},
		}},
	}
	var err error
	c, err = loom.New(cfg)
	if err != nil {
		f.t.Fatal(err)
	}
	return c
}

func (f *g04Fixture) start(c *loom.Client) func() {
	f.t.Helper()
	ctx, stop := context.WithCancel(f.t.Context())
	f.t.Cleanup(stop)
	f.check(c.Start(ctx, 25*time.Millisecond))
	return stop
}

func (f *g04Fixture) check(err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *g04Fixture) waitFor(c *loom.Client, description string, ready func() bool) {
	f.t.Helper()
	until := time.Now().Add(15 * time.Second)
	for {
		if ready() {
			return
		}
		if time.Now().After(until) {
			due, _ := f.due(c)
			f.t.Fatalf("timed out waiting for %s (last loop inspection %+v)", description, due)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Each case uses the durable read path to count work requests and decisions.
func (f *g04Fixture) events(c *loom.Client, kind, candidate string) []g04Event {
	f.t.Helper()
	current, _, err := c.Load(f.t.Context(), f.parent.Aggregate, f.parent.Namespace, f.parent.ID)
	f.check(err)
	var events []g04Event
	for _, event := range current.(*g04State).Events {
		if event.Kind == kind && (candidate == "" || event.Candidate == candidate) {
			events = append(events, event)
		}
	}
	return events
}

func (f *g04Fixture) due(c *loom.Client) (loom.LoopDue, bool) {
	f.t.Helper()
	due, found, err := c.LoopDue(f.t.Context(), f.parent.Aggregate, f.parent.Namespace, f.parent.ID)
	f.check(err)
	return due, found
}

func (f *g04Fixture) run(c *loom.Client, id string) loom.OperationRun {
	f.t.Helper()
	run, found, err := c.OperationRun(f.t.Context(), f.parent, id)
	f.check(err)
	if !found {
		f.t.Fatalf("run %s is missing", id)
	}
	return run
}

func (f *g04Fixture) subject(plan loom.OperationPlan) g04Subject {
	return g04Subject{f.parent.ID, f.parent.Namespace, plan.ID, plan.InputDigest, plan.PolicyRevision}
}

func g04ApprovalName(plan loom.OperationPlan) string {
	return "independent/" + plan.ID + "/" + plan.PolicyRevision
}

func g04Blocking(severity string) bool { return severity == "high" || severity == "critical" }

func (f *g04Fixture) owner() string {
	if f.investigation {
		return "research"
	}
	return "delivery"
}

func (f *g04Fixture) look(ctx context.Context, c *loom.Client) ([]loom.Command, error) {
	l := loom.LookingAt(ctx)
	current, _, err := c.Load(ctx, l.Aggregate, l.Namespace, l.ID)
	if err != nil {
		return nil, err
	}
	active := current.(*g04State).Active
	plan := f.a
	if active == f.b.ID {
		plan = f.b
	}
	var commands []loom.Command
	var late []loom.OperationFinding
	for _, input := range l.Inbox {
		switch input.Source {
		case "repair":
			var subject g04Subject
			if json.Unmarshal(input.Payload, &subject) != nil || active != f.a.ID || subject != f.subject(f.b) {
				continue
			}
			replacing, err := loom.StageOperationReplacement(ctx, f.a.ID, f.b)
			if err != nil {
				return nil, err
			}
			if replacing {
				plan = f.b
				commands = append(commands, f.record(g04Event{Kind: "candidate", Candidate: plan.ID}))
				loom.StopWaiting(ctx, g04Repair)
				if err := loom.WaitFor(ctx, loom.Wait{Name: g04Final, Owner: f.owner(), Deadline: l.At.Add(10 * time.Minute)}); err != nil {
					return nil, err
				}
			}
		case "findings":
			var proof g04Proof
			if json.Unmarshal(input.Payload, &proof) != nil {
				continue
			}
			report, err := f.verify(proof, f.a, "follow-up", 1)
			if err == nil && g04Blocking(report.Severity) {
				late = append(late, report.finding())
			}
		}
	}
	if active == f.a.ID && plan.ID == f.a.ID {
		if _, exists, err := loom.LoadOperationPlan(ctx, plan.ID); err != nil {
			return nil, err
		} else if !exists {
			if err := loom.FreezeOperationPlan(ctx, plan); err != nil {
				return nil, err
			}
		}
	}
	if _, exists := l.Approval(g04ApprovalName(plan)); !exists {
		if err := loom.AskApproval(ctx, loom.Approval{
			Name: g04ApprovalName(plan), What: "Review " + plan.InputDigest, Role: "reviewer",
			Deadline: plan.Deadline, AtDeadline: loom.AtDeadlineExpire,
		}); err != nil {
			return nil, err
		}
	}

	turn, err := loom.AdvanceOperation(ctx, plan.ID, loom.OperationAdvance{
		Dispatch: loom.OperationDispatch{MaxConcurrent: 8, MaxAttempts: 2, Owner: f.owner()},
	}, func(action loom.OperationAction) (loom.Command, error) {
		return f.record(g04Event{Kind: string(action.Kind), Candidate: action.OperationID,
			Child: action.Child.ID, Attempt: action.Child.Attempt}), nil
	})
	if err != nil {
		return nil, err
	}
	if _, expired := l.ExpiredWait(g04Final); plan.ID == f.b.ID && expired {
		for _, child := range turn.Run.Children {
			if child.ID == g04Evidence && child.Status == loom.OperationRunning && child.Attempt == 1 {
				return nil, &loom.WorkflowFailure{Class: loom.FailureInvalidResult, Code: "finalization_missing",
					Owner: f.owner(), Remedy: "confirm termination and obtain fresh evidence for B"}
			}
		}
	}

	if plan.ID == f.a.ID && turn.Joining && turn.Outcome.Verdict == loom.OperationBlocked {
		for _, child := range turn.Run.Children {
			if child.Finish == nil || child.Finish.Failure == nil {
				continue
			}
			severity, id, _ := strings.Cut(child.Finish.Failure.Code, "/")
			if g04Blocking(severity) {
				report := g04Report{Subject: f.subject(plan), Check: child.ID, Attempt: child.Attempt, Finding: id, Severity: severity}
				late = append(late, report.finding())
			}
		}
	}

	if len(late) != 0 {
		repair, opening, err := loom.RecordOperationRepair(ctx, f.a.ID, late)
		if err != nil {
			return nil, err
		}
		if opening {
			kind := "repair"
			if f.investigation {
				kind = "follow-up"
			}
			commands = append(commands, f.record(g04Event{Kind: kind, Candidate: f.a.ID, Findings: repair.Findings}))
			if err := loom.WaitFor(ctx, loom.Wait{Name: g04Repair, Owner: f.owner(), Deadline: l.At.Add(10 * time.Minute)}); err != nil {
				return nil, err
			}
		}
	}

	if plan.ID == f.b.ID && turn.Run.Joined && turn.Outcome.Verdict == loom.OperationPassed {
		if turn.Joining {
			kind := "integrate"
			if f.investigation {
				kind = "case-recorded"
			}
			commands = append(commands, f.record(g04Event{Kind: kind, Candidate: f.b.ID}))
		}
		loom.StopWaiting(ctx, g04Final)
		loom.LookDone(ctx)
	}
	return commands, nil
}

func (r g04Report) finding() loom.OperationFinding {
	return loom.OperationFinding{ID: r.Finding, EvidenceRef: fmt.Sprintf("fixture:%s/%s/%d", r.Subject.Candidate, r.Check, r.Attempt)}
}

func (f *g04Fixture) sign(plan loom.OperationPlan, check string, attempt int, id, severity string) g04Proof {
	f.t.Helper()
	body, err := json.Marshal(g04Report{f.subject(plan), check, attempt, id, severity})
	f.check(err)
	return g04Proof{body, ed25519.Sign(f.private, body)}
}

func (f *g04Fixture) verify(proof g04Proof, plan loom.OperationPlan, check string, attempt int) (g04Report, error) {
	var report g04Report
	if !ed25519.Verify(f.public, proof.Body, proof.Signature) {
		return report, errors.New("invalid fixture signature")
	}
	if err := json.Unmarshal(proof.Body, &report); err != nil {
		return report, err
	}
	if report.Subject != f.subject(plan) || report.Check != check || report.Attempt != attempt {
		return report, errors.New("wrong candidate, policy or attempt")
	}
	return report, nil
}

func (f *g04Fixture) submit(c *loom.Client, plan loom.OperationPlan, check string, attempt int, proof g04Proof) (bool, error) {
	report, err := f.verify(proof, plan, check, attempt)
	if err != nil {
		return false, err
	}
	finish := loom.OperationFinish{Result: proof.Body}
	if g04Blocking(report.Severity) {
		finish = loom.OperationFinish{Failure: &loom.WorkflowFailure{
			Class: loom.FailureWork, Code: report.Severity + "/" + report.Finding, Remedy: "inspect verified finding",
		}}
	}
	return c.FinishOperationChild(f.t.Context(), f.parent, plan.ID, check, attempt, finish)
}

type g04Verification struct {
	Verified int
	Blocking int
}

func (f *g04Fixture) evidence(c *loom.Client, plan loom.OperationPlan, attempt int, final g04Proof, bundles map[string]g04Proof) {
	f.t.Helper()
	_, err := f.verify(final, plan, g04Evidence, attempt)
	f.check(err)
	snapshot := g04Verification{}
	for _, group := range plan.Groups[:3] {
		for _, expected := range group.Children {
			report, err := f.verify(bundles[expected.ID], plan, expected.ID, 1)
			f.check(err)
			snapshot.Verified++
			if g04Blocking(report.Severity) {
				snapshot.Blocking++
			}
		}
	}
	raw, err := json.Marshal(snapshot)
	f.check(err)
	ok, err := c.FinishOperationChild(f.t.Context(), f.parent, plan.ID, g04Evidence, attempt, loom.OperationFinish{Result: raw})
	f.check(err)
	if !ok {
		f.t.Fatal("evidence was not accepted")
	}
}

func (f *g04Fixture) reviewProof(plan loom.OperationPlan, approval *loom.ApprovalRecord) (g04Proof, error) {
	if approval == nil || approval.Name != g04ApprovalName(plan) || approval.Namespace != f.parent.Namespace ||
		approval.Aggregate != f.parent.Aggregate || approval.ID != f.parent.ID || approval.What != "Review "+plan.InputDigest ||
		approval.Status != loom.ApprovalApproved || approval.AnsweredBy == loom.ApprovalByDeadline {
		return g04Proof{}, errors.New("candidate needs a fresh approval")
	}
	return f.sign(plan, g04Review, 1, "", ""), nil
}

func (f *g04Fixture) approve(c *loom.Client, plan loom.OperationPlan) *loom.ApprovalRecord {
	f.t.Helper()
	ctx := loom.WithMeta(f.t.Context(), loom.Metadata{Actor: "synthetic-reviewer"})
	answer, err := c.AnswerApproval(ctx, f.parent.Aggregate, f.parent.Namespace, f.parent.ID,
		g04ApprovalName(plan), loom.ApprovalAnswer{Approve: true, Roles: []string{"reviewer"}})
	f.check(err)
	return answer
}

func (f *g04Fixture) finishChecks(c *loom.Client, plan loom.OperationPlan, approval *loom.ApprovalRecord, checks ...string) map[string]g04Proof {
	f.t.Helper()
	proofs := make(map[string]g04Proof, len(checks))
	for _, check := range checks {
		proof := f.sign(plan, check, 1, "", "")
		if check == g04Review {
			var err error
			proof, err = f.reviewProof(plan, approval)
			f.check(err)
		}
		ok, err := f.submit(c, plan, check, 1, proof)
		f.check(err)
		if !ok {
			f.t.Fatalf("%s/%s report was not accepted", plan.ID, check)
		}
		proofs[check] = proof
	}
	return proofs
}

func (f *g04Fixture) deliver(c *loom.Client, source, id string, payload any) {
	f.t.Helper()
	raw, err := json.Marshal(payload)
	f.check(err)
	_, err = c.DeliverWorkflowMessage(f.t.Context(), f.parent.Aggregate, f.parent.Namespace, f.parent.ID,
		loom.WorkflowDelivery{Source: source, DeliveryID: id, Payload: raw})
	f.check(err)
}

func (f *g04Fixture) expireLease(c *loom.Client) {
	f.t.Helper()
	// Simulate a crashed holder using the same representation as each store.
	// The production runner reclaims the row and applies the real lease fence.
	ctx := f.t.Context()
	at := time.Now().UTC().Add(-time.Second)
	query := `UPDATE loom_loop_due SET leased_until=$1, lease_worker_until=$1, lease_worker='interrupted'
		WHERE service=$2 AND aggregate_type=$3 AND namespace=$4 AND aggregate_id=$5`
	args := []any{at, c.Registry().Service, f.parent.Aggregate, f.parent.Namespace, f.parent.ID}
	if f.config.DB != nil {
		_, err := f.config.DB.Exec(ctx, query, args...)
		f.check(err)
	} else {
		db, err := sql.Open("sqlite", "file:"+f.config.SQLitePath+"?_busy_timeout=5000")
		f.check(err)
		defer db.Close()
		args[0], args[4] = at.UnixMicro(), f.parent.ID.String()
		_, err = db.ExecContext(ctx, query, args...)
		f.check(err)
	}
	due, found := f.due(c)
	if !found || !due.LeaseExpired || due.Leased {
		f.t.Fatalf("expected expired workflow lease: %+v", due)
	}
}

func (f *g04Fixture) timelineA(run loom.OperationRun) {
	f.t.Helper()
	// The user-facing timeline is derived from committed child rows in plan order.
	for _, group := range f.a.Groups {
		var passed, blocking int
		var checks []string
		for _, planned := range group.Children {
			index := slices.IndexFunc(run.Children, func(c loom.OperationChildRun) bool { return c.ID == planned.ID })
			if index < 0 {
				f.t.Fatalf("missing timeline child %s", planned.ID)
			}
			child := run.Children[index]
			status := string(child.Status)
			switch {
			case child.Status == loom.OperationSucceeded:
				passed++
				status = "passed"
			case child.Finish != nil && child.Finish.Failure != nil:
				status, _, _ = strings.Cut(child.Finish.Failure.Code, "/")
				if g04Blocking(status) {
					blocking++
				}
			case child.Reason == "dependency_failed":
				status = "blocked"
			}
			checks = append(checks, fmt.Sprintf("%s %s", planned.Heading, status))
		}
		summary := fmt.Sprintf("%d/%d passed", passed, len(checks))
		if blocking != 0 {
			summary += fmt.Sprintf(" · %d blocking findings", blocking)
		}
		if group.Children[0].ID == g04Gate && passed == 0 {
			summary = fmt.Sprintf("%d/%d waiting", passed, len(checks))
		}
		f.t.Logf("A · %s · %s", group.Heading, summary)
		for _, check := range checks {
			f.t.Logf("  %s", check)
		}
	}
}

func TestWorkflowG04Acceptance(t *testing.T) {
	stores := []string{"sqlite", "postgres"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = []string{"sqlite"}
	}
	for _, store := range stores {
		t.Run(store, func(t *testing.T) {
			for _, scenario := range []struct {
				name          string
				recover       bool
				investigation bool
			}{
				{"recovered", true, false}, {"held", false, false}, {"investigation", true, true},
			} {
				t.Run(scenario.name, func(t *testing.T) {
					newG04Fixture(t, store, scenario.investigation).acceptance(scenario.recover)
				})
			}
		})
	}
}

func (f *g04Fixture) acceptance(recover bool) {
	t, ctx := f.t, f.t.Context()
	repairKind, completionKind := "repair", "integrate"
	if f.investigation {
		repairKind, completionKind = "follow-up", "case-recorded"
	}
	c := f.open()
	f.check(c.Migrate(ctx))
	f.check(c.Dispatch(ctx, f.record(g04Event{Kind: "candidate", Candidate: "A"})))
	stop := f.start(c)
	f.waitFor(c, "eight starts for A", func() bool { return len(f.events(c, "start", "A")) == 8 })
	if starts := f.events(c, "start", "A"); slices.ContainsFunc(starts, func(e g04Event) bool { return e.Child == g04Gate }) {
		t.Fatal("A integration started without its prerequisites")
	}
	stop()

	approvalA := f.approve(c, f.a)
	aProofs := f.finishChecks(c, f.a, approvalA, "compile", "unit", "integration-tests", g04Review, "compatibility")
	aProofs["performance"] = f.sign(f.a, "performance", 1, "F1", "high")
	aProofs["reliability"] = f.sign(f.a, "reliability", 1, "F2", "critical")
	f.evidence(c, f.a, 1, f.sign(f.a, g04Evidence, 1, "", ""), aProofs)

	// No live runner or completion notification. These callbacks persist
	// their results and timer wakes. Simultaneous reports include a replay.
	type result struct {
		accepted bool
		err      error
	}
	results, begin := make(chan result, 3), make(chan struct{})
	for _, check := range []string{"performance", "reliability", "performance"} {
		go func() {
			<-begin
			accepted, err := f.submit(c, f.a, check, 1, aProofs[check])
			results <- result{accepted, err}
		}()
	}
	close(begin)
	accepted := 0
	for range 3 {
		got := <-results
		f.check(got.err)
		if got.accepted {
			accepted++
		}
	}
	if accepted != 2 || len(f.events(c, repairKind, "")) != 0 {
		t.Fatalf("before restart: accepted=%d repair decisions=%v", accepted, f.events(c, repairKind, ""))
	}
	before, found := f.due(c)
	if !found || !before.Ready || !slices.ContainsFunc(before.Waits, func(w loom.Wait) bool { return w.Name == "loom.operation:A" }) {
		t.Fatalf("persisted results lost their wake or wait: %+v", before)
	}
	t.Log("Before restart: 2/3 parallel blocking deliveries accepted, 0 repair decisions, 0 integrations, A wait and wake persisted")

	c = f.open()
	stop = f.start(c)
	f.waitFor(c, "A's repair record", func() bool { return len(f.events(c, repairKind, "A")) == 1 })
	aRepair := f.events(c, repairKind, "A")
	wantInitial := []loom.OperationFinding{
		{ID: "F1", EvidenceRef: "fixture:A/performance/1"},
		{ID: "F2", EvidenceRef: "fixture:A/reliability/1"},
	}
	if !slices.Equal(aRepair[0].Findings, wantInitial) || len(f.events(c, "integrate", "")) != 0 {
		t.Fatalf("A decisions: repair=%+v integration=%+v", aRepair, f.events(c, "integrate", ""))
	}
	runA := f.run(c, "A")
	if !runA.Joined || runA.Children[8].Status != loom.OperationFailed || runA.Children[8].Reason != "dependency_failed" ||
		runA.Children[8].Attempt != 0 || runA.Children[7].Finish == nil {
		t.Fatalf("A joined without its evidence or with an eligible integration: %+v", runA)
	}
	var verified g04Verification
	f.check(json.Unmarshal(runA.Children[7].Finish.Result, &verified))
	if verified.Verified != 7 || verified.Blocking != 2 {
		t.Fatalf("signature verification must allow a blocking outcome: %+v", verified)
	}
	due, _ := f.due(c)
	if !slices.ContainsFunc(due.Waits, func(w loom.Wait) bool {
		return w.Name == g04Repair && w.Owner == f.owner() && !w.Deadline.IsZero()
	}) {
		t.Fatalf("repair was committed without its owned wait: %+v", due.Waits)
	}
	f.timelineA(runA)

	var commentID int64
	if !f.investigation {
		f.waitFor(c, "independent comment dead letter", func() bool {
			letters, err := c.DeadLetters(ctx, 10)
			f.check(err)
			if len(letters) == 0 {
				return false
			}
			if len(letters) != 1 || letters[0].Failure == nil || letters[0].Failure.Code != "comment_rejected" {
				t.Fatalf("unexpected comment disposition: %+v", letters)
			}
			commentID = letters[0].ID
			return true
		})
	}
	t.Logf("After restart: one %s for A with F1 and F2, 0 integrations, comment dead letter=%t", repairKind, commentID != 0)

	f.deliver(c, "repair", "replacement-B", f.subject(f.b))
	f.waitFor(c, "eight starts for B", func() bool { return len(f.events(c, "start", "B")) == 8 })
	f.deliver(c, "repair", "replacement-B-replay", f.subject(f.b))
	f.deliver(c, "findings", "A-extra-finding", f.sign(f.a, "follow-up", 1, "F3", "high"))
	f.waitFor(c, "late F3 on A after B starts", func() bool {
		repair, found, err := c.OperationRepair(ctx, f.parent, f.a.InputDigest)
		f.check(err)
		return found && repair.ReplacementID == f.b.ID && slices.Equal(repair.Findings, append(slices.Clone(wantInitial),
			loom.OperationFinding{ID: "F3", EvidenceRef: "fixture:A/follow-up/1"}))
	})
	if count := len(f.events(c, "candidate", "B")); count != 1 {
		t.Fatalf("B started %d times", count)
	}
	stop()

	acceptedLate, err := f.submit(c, f.a, "performance", 1, f.sign(f.a, "performance", 1, "", ""))
	f.check(err)
	if acceptedLate {
		t.Fatal("late A success replaced its blocking result")
	}
	if _, err := f.reviewProof(f.b, approvalA); err == nil {
		t.Fatal("A's approval was accepted for B")
	}
	approvalB, err := c.Approval(ctx, f.parent.Aggregate, f.parent.Namespace, f.parent.ID, g04ApprovalName(f.b))
	f.check(err)
	if approvalB == nil || approvalB.Status != loom.ApprovalOpen {
		t.Fatalf("expected B's own open approval: %+v", approvalB)
	}
	bProofs := f.finishChecks(c, f.b, f.approve(c, f.b), "compile", "unit", "integration-tests", g04Review, "compatibility", "performance", "reliability")
	if got := f.events(c, "start", "B"); len(got) != 8 || slices.ContainsFunc(got, func(e g04Event) bool { return e.Child == g04Gate }) {
		t.Fatalf("B became eligible without fresh final evidence: %v", got)
	}
	f.check(c.Wait(ctx, f.parent.Aggregate, f.parent.Namespace, f.parent.ID, loom.Wait{
		Name: g04Final, Owner: f.owner(), Deadline: time.Now().UTC().Add(-time.Second),
	}))
	f.expireLease(c)

	c = f.open()
	stop = f.start(c)
	f.waitFor(c, "B's operator hold", func() bool {
		due, _ := f.due(c)
		return due.Parked
	})
	stop()
	c = f.open()
	held, _ := f.due(c)
	hold := held.NextAction
	if held.Leased || held.Ready || !held.Parked || held.Failure == nil || held.Failure.Code != "finalization_missing" ||
		hold.Kind != "review_park" || hold.Owner != f.owner() || hold.Deadline == nil || held.Failure.Remedy == "" {
		t.Fatalf("missing durable hold: %+v", held)
	}
	if got := f.events(c, "start", "B"); len(got) != 8 || len(f.events(c, completionKind, "")) != 0 {
		t.Fatalf("hold launched extra work: starts=%v decisions=%v", got, f.events(c, completionKind, ""))
	}
	wantComments := int32(1)
	if f.investigation {
		wantComments = 0
	}
	if len(f.events(c, repairKind, "")) != 1 || f.commentAttempts.Load() != wantComments {
		t.Fatal("late finding, stale approval or failed comment repeated repair work")
	}
	t.Logf("B: late A success and stale approval rejected, F3 attached to A, expired lease reclaimed, 0 integrations")
	t.Logf("B: hold · owner=%s · reason=%s · next action=%s (%s) · deadline=%s", hold.Owner,
		held.Failure.Code, hold.Kind, held.Failure.Remedy, hold.Deadline.Format(time.RFC3339))

	f.check(c.WakeLoop(ctx, f.parent.Aggregate, f.parent.Namespace, f.parent.ID))
	if due, _ := f.due(c); due.Ready || !due.Parked || due.Failures != 1 || !due.Looked.Equal(held.Looked) {
		t.Fatalf("wake cleared the hold without recovery: %+v", due)
	}
	if !recover {
		t.Log("B: unresolved hold survives restart and another wake, 8 starts, 0 integration decisions")
		return
	}

	// Recovery first confirms that attempt 1 ended without a final report.
	// Its retry is durable, but requires a separate authorized resume.
	retry := &loom.WorkflowFailure{Class: loom.FailureInfrastructure, Code: "confirmed_interruption",
		Remedy: "recover evidence collection", RetryAt: time.Now().UTC().Add(-time.Millisecond)}
	ok, err := c.FinishOperationChild(ctx, f.parent, f.b.ID, g04Evidence, 1, loom.OperationFinish{Failure: retry})
	f.check(err)
	if due, _ := f.due(c); !ok || !due.Parked || due.Ready {
		t.Fatalf("reconciliation bypassed the hold: accepted=%t due=%+v", ok, due)
	}
	f.check(c.EndWait(ctx, f.parent.Aggregate, f.parent.Namespace, f.parent.ID, loom.LoopParkedWait))
	stop = f.start(c)
	defer stop()
	f.waitFor(c, "only B evidence to restart", func() bool { return len(f.events(c, "start", "B")) == 9 })
	starts := f.events(c, "start", "B")
	if retry := starts[8]; retry.Child != g04Evidence || retry.Attempt != 2 {
		t.Fatalf("recovered the wrong attempt: %+v", retry)
	}
	if ok, err := f.submit(c, f.b, g04Evidence, 2, f.sign(f.a, g04Evidence, 2, "", "")); ok || err == nil {
		t.Fatalf("A proof accepted for B attempt 2: accepted=%t err=%v", ok, err)
	}
	if ok, err := f.submit(c, f.b, g04Evidence, 1, f.sign(f.b, g04Evidence, 1, "", "")); ok || err != nil {
		t.Fatalf("superseded B proof: accepted=%t err=%v", ok, err)
	}
	if len(f.events(c, "start", "B")) != 9 || len(f.events(c, completionKind, "")) != 0 {
		t.Fatal("stale proof made B eligible")
	}
	f.evidence(c, f.b, 2, f.sign(f.b, g04Evidence, 2, "", ""), bProofs)
	f.waitFor(c, "B validation", func() bool { return len(f.events(c, "start", "B")) == 10 })
	if got := f.events(c, "start", "B")[9]; got.Child != g04Gate || got.Attempt != 1 {
		t.Fatalf("wrong action after fresh evidence: %+v", got)
	}
	f.finishChecks(c, f.b, nil, g04Gate)
	f.waitFor(c, "B terminal decision", func() bool { return len(f.events(c, completionKind, "B")) == 1 })
	// The decision's own event can bring one more look. That look retires
	// the already joined run without returning the decision again.
	f.waitFor(c, "B's joined loop to retire", func() bool {
		_, found := f.due(c)
		return !found
	})
	stop()
	c = f.open()
	if _, found := f.due(c); found {
		t.Fatal("B retained a loop after commit of the decision")
	}
	if ok, err := f.submit(c, f.b, g04Gate, 1, f.sign(f.b, g04Gate, 1, "", "")); ok || err != nil {
		t.Fatalf("replay of terminal report: accepted=%t err=%v", ok, err)
	}
	if len(f.events(c, completionKind, "")) != 1 || len(f.events(c, repairKind, "")) != 1 {
		t.Fatal("restart or replay duplicated a decision")
	}
	if f.investigation {
		if len(f.events(c, "integrate", "")) != 0 || len(f.events(c, "repair", "")) != 0 || f.commentAttempts.Load() != 0 {
			t.Fatal("read-only investigation performed delivery actions")
		}
	} else {
		letters, err := c.DeadLetters(ctx, 10)
		f.check(err)
		if len(letters) != 1 || letters[0].ID != commentID {
			t.Fatalf("comment failure was lost or coupled to B's completion: %+v", letters)
		}
	}
	t.Logf("B: fresh evidence attempt 2, 7 other checks reused, one %s decision, A still has one %s", completionKind, repairKind)
}
