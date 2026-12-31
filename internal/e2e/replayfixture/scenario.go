// Package replayfixture is the workflow of the committed replay fixtures. It
// uses only API that v0.223.0 has, so that the same file runs in that release,
// which made testdata (see the README there), and in this one.
package replayfixture

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
	"github.com/go-apis/loom/mesh"
)

const (
	Service   = "replay"
	Namespace = "north"
	Driver    = "fake"
	Reviewer  = "reviewer"
	Customer  = "Ada Example" // a @pii field: sealed but in the outbox
)

var (
	Installation = uuid.MustParse("5f0e8a34-6c1b-4a55-9d2b-0d6b2f6f1a01")
	Release      = loom.ChildRef{Aggregate: "Release", Namespace: Namespace, ID: uuid.MustParse("5f0e8a34-6c1b-4a55-9d2b-0d6b2f6f1a02")}
	Step         = loom.ChildRef{Aggregate: "Step", Namespace: Namespace, ID: uuid.MustParse("5f0e8a34-6c1b-4a55-9d2b-0d6b2f6f1a03")}
	// Bystander is an instance that no fixture of Release may hold a row of.
	Bystander = loom.ChildRef{Aggregate: "Release", Namespace: Namespace, ID: uuid.MustParse("5f0e8a34-6c1b-4a55-9d2b-0d6b2f6f1a04")}
)

// Noted is the one event of both aggregates.
type Noted struct {
	Kind     string    `json:"kind"`
	Text     string    `json:"text"`
	Customer string    `json:"customer"`
	Release  uuid.UUID `json:"release"` // of a step
	At       time.Time `json:"at"`      // when the release was opened
}

func (*Noted) LoomEvent() string { return "Noted" }

type StepNoted Noted

func (*StepNoted) LoomEvent() string { return "StepNoted" }

type Note struct {
	loom.CommandBase
	Noted
}

func (*Note) LoomCommand() string { return "Note" }

type NoteStep struct {
	loom.CommandBase
	StepNoted
}

func (*NoteStep) LoomCommand() string { return "NoteStep" }

type State struct {
	Opened    time.Time `json:"opened"`
	Customer  string    `json:"customer"`
	Candidate string    `json:"candidate"`
	Release   uuid.UUID `json:"release"`
	Kinds     []string  `json:"kinds"`
}

func (s *State) Fold(_ string, data any) error {
	n, ok := data.(*Noted)
	if step, is := data.(*StepNoted); is {
		n, ok = (*Noted)(step), true
	}
	if !ok {
		return fmt.Errorf("unexpected %T", data)
	}
	switch n.Kind {
	case "opened":
		s.Opened, s.Customer, s.Candidate, s.Release = n.At, n.Customer, "A", n.Release
	case "candidate":
		s.Candidate = n.Text
	}
	s.Kinds = append(s.Kinds, n.Kind)
	return nil
}

// Seen is a read model of releases.
type Seen struct {
	Last  string `json:"last"`
	Count int    `json:"count"`
}

func (s *Seen) Fold(_ string, data any) error {
	s.Last, s.Count = data.(*Noted).Kind, s.Count+1
	return nil
}

// Outside is everything the workflow calls. Its fakes answer, and count.
type Outside struct {
	Mesh   *mesh.Fake
	Driver *loomtest.FakeDriver
	// Answer is the text of the command that answers a question: what a
	// changed build changes.
	Answer string

	mu      sync.Mutex
	calls   map[string]int
	holding []string // the results that the audit was given for its first effect
}

func NewOutside(now time.Time) *Outside {
	return &Outside{Mesh: &mesh.Fake{}, Answer: "yes", calls: map[string]int{},
		Driver: loomtest.NewFakeDriver(loomtest.FakeDriverConfig{ReplaySafe: true, StartAt: now})}
}

func (o *Outside) called(what string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.calls[what]++
}

// Calls is how often each thing outside was called, but for Mesh and the
// driver, which count for themselves.
func (o *Outside) Calls() map[string]int {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := map[string]int{}
	for k, n := range o.calls {
		out[k] = n
	}
	return out
}

// Held is what each reaction to a repair was given for its settled effect.
func (o *Outside) Held() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.holding)
}

// Publish and Subscribe make Outside the bus.
func (o *Outside) Publish(context.Context, *loom.Envelope) error { o.called("publish"); return nil }
func (o *Outside) Subscribe(context.Context, string, func(context.Context, *loom.Envelope) error) error {
	o.called("subscribe")
	return nil
}

// Config is the service's, without a store.
func (o *Outside) Config() (loom.Config, error) {
	keys, err := loom.LocalKeys([]byte("a master key of tests, 32 bytes."))
	return loom.Config{
		Registry: o.Registry(), Keys: keys, Bus: o, Mesh: o.Mesh, MeshTenant: "north", Generation: -1,
		Logger:                 slog.New(slog.DiscardHandler),
		ResourceDrivers:        map[string]loom.ResourceDriver{Driver: o.Driver},
		ResourceInstallationID: Installation, ResourceRunner: true,
	}, err
}

func note(kind, text string) *Note {
	return &Note{loom.CommandBase{Namespace: Namespace, AggregateID: Release.ID}, Noted{Kind: kind, Text: text}}
}

func plan(id string, deadline time.Time) loom.OperationPlan {
	child := func(id string) loom.OperationChild {
		return loom.OperationChild{ID: id, Heading: id, Requirement: loom.OperationRequired}
	}
	return loom.OperationPlan{
		ID: id, Version: loom.OperationPlanVersion, InputDigest: "sha256:" + id, PolicyRevision: "p1",
		Policy: json.RawMessage(`{"gate":"all"}`), Deadline: deadline,
		Groups: []loom.OperationGroup{{ID: "checks", Heading: "Checks", Children: []loom.OperationChild{child("compile"), child("unit"), child("soak")}}},
	}
}

func (o *Outside) Registry() *loom.Registry {
	handle := func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
		if step, ok := cmd.(*NoteStep); ok {
			return []any{&step.StepNoted}, nil
		}
		return []any{&cmd.(*Note).Noted}, nil
	}
	pii := []string{"customer"}
	return &loom.Registry{
		Service: Service,
		Events: []*loom.EventDef{
			{Name: "Noted", SchemaVersion: 1, Publish: true, PII: pii, New: func() any { return &Noted{} }},
			{Name: "StepNoted", SchemaVersion: 1, New: func() any { return &StepNoted{} }},
		},
		Aggregates: []*loom.AggregateDef{
			{
				Name: "Release", SnapshotEvery: 2, StatePII: pii, NewState: func() loom.AggregateState { return &State{} }, Look: o.look,
				Agents:    []loom.AgentDef{{Name: "review", Kind: "review", Deadline: 24 * time.Hour}, {Name: "signoff", Kind: "signoff", Deadline: 24 * time.Hour}},
				Resources: []loom.ResourceDef{{Name: "preview", Driver: Driver, StartTimeout: time.Minute, StopTimeout: time.Minute}},
				Commands:  []*loom.CommandDef{{Name: "Note", New: func() loom.Command { return &Note{} }, Emits: []string{"Noted"}, PII: pii, Handle: handle}},
			},
			{
				Name: "Step", NewState: func() loom.AggregateState { return &State{} }, Look: lookStep,
				Parent:   &loom.ParentDef{Aggregate: "Release", ID: func(s loom.AggregateState) any { return s.(*State).Release }},
				Commands: []*loom.CommandDef{{Name: "NoteStep", New: func() loom.Command { return &NoteStep{} }, Emits: []string{"StepNoted"}, Handle: handle}},
			},
		},
		Processes: []*loom.ReactorDef{
			{Name: "charging", Events: []string{"Noted"}, From: loom.FromOrigin, Effects: []string{"charge"}, React: o.charge},
			{Name: "announcing", Events: []string{"Noted"}, From: loom.FromOrigin, Effects: []string{"announce"}, React: o.announce},
			{Name: "auditing", Events: []string{"Noted"}, From: loom.FromOrigin, Effects: []string{"hold", "audit"}, React: o.audit},
			{Name: "invoicing", Events: []string{"Noted"}, From: loom.FromOrigin, React: invoice,
				Retry: &loom.RetryPolicy{Max: 5, Min: 6 * time.Hour, MaxBackoff: 24 * time.Hour}},
		},
		Projections: []*loom.ProjectionDef{{Name: "seen", Events: []string{"Noted"}, Entity: "Seen",
			NewState: func() loom.EntityState { return &Seen{} }, EntityID: func(e *loom.Event) uuid.UUID { return e.AggregateID }}},
		Settings: []*loom.SettingDef{{Name: "freeze", Type: "bool", Default: false}},
	}
}

func (o *Outside) look(ctx context.Context) ([]loom.Command, error) {
	l := loom.LookingAt(ctx)
	if l.ID != Release.ID {
		return nil, nil
	}
	loaded, _, err := loom.Load(ctx, l.Aggregate, l.Namespace, l.ID)
	if err != nil {
		return nil, err
	}
	s := loaded.(*State)
	active := plan(s.Candidate, s.Opened.Add(96*time.Hour))
	var cmds []loom.Command

	if s.Candidate == "A" {
		if _, frozen, err := loom.LoadOperationPlan(ctx, "A"); err != nil {
			return nil, err
		} else if !frozen {
			// the first look opens everything that a release waits for
			if err := errors.Join(
				loom.FreezeOperationPlan(ctx, active),
				loom.WaitFor(ctx, loom.Wait{Name: "customer", Owner: "sales", Deadline: s.Opened.Add(72 * time.Hour)}),
				loom.AskApproval(ctx, loom.Approval{Name: "ship", What: "Ship the release", Role: Reviewer, Deadline: s.Opened.Add(48 * time.Hour), AtDeadline: loom.AtDeadlineExpire}),
				loom.AskAgent(ctx, "review", loom.AgentAsk{Refs: json.RawMessage(`{"change":"A"}`)}),
				loom.Hold(ctx, "preview", loomtest.FakeResourceSpec{Template: "preview"}),
			); err != nil {
				return nil, err
			}
			reminder := note("reminded", "the customer has not answered")
			reminder.Customer = s.Customer
			step := &NoteStep{loom.CommandBase{Namespace: Namespace, AggregateID: Step.ID}, StepNoted{Kind: "opened", Release: Release.ID, At: s.Opened}}
			cmds = append(cmds, loom.At(reminder, s.Opened.Add(36*time.Hour)), step)
		}
	}
	for _, m := range l.Inbox {
		switch m.Source {
		case "candidate":
			next := plan("B", s.Opened.Add(96*time.Hour))
			staged, err := loom.StageOperationReplacement(ctx, "A", next)
			if err != nil {
				return nil, err
			}
			if staged {
				active, cmds = next, append(cmds, note("candidate", "B"))
			}
		case "question":
			cmds = append(cmds, note("answered", o.Answer))
			if err := loom.AskAgent(ctx, "signoff", loom.AgentAsk{}); err != nil {
				return nil, err
			}
		}
	}
	turn, err := loom.AdvanceOperation(ctx, active.ID, loom.OperationAdvance{
		Dispatch: loom.OperationDispatch{MaxConcurrent: 2, MaxAttempts: 2, Owner: "ci"},
	}, func(a loom.OperationAction) (loom.Command, error) {
		return note("check-"+string(a.Kind), a.OperationID+"/"+a.Child.ID), nil
	})
	if err != nil {
		return nil, err
	}
	if active.ID == "A" && turn.Joining && turn.Outcome.Verdict == loom.OperationBlocked {
		if _, opened, err := loom.RecordOperationRepair(ctx, "A", []loom.OperationFinding{{ID: "F1", EvidenceRef: "log:unit/1"}}); err != nil {
			return nil, err
		} else if opened {
			cmds = append(cmds, note("repair", "F1"))
		}
	}
	return cmds, nil
}

func lookStep(ctx context.Context) ([]loom.Command, error) {
	l := loom.LookingAt(ctx)
	loaded, _, err := loom.Load(ctx, l.Aggregate, l.Namespace, l.ID)
	if err != nil {
		return nil, err
	}
	return nil, loom.WaitFor(ctx, loom.Wait{Name: "bake", Owner: "ci", Deadline: loaded.(*State).Opened.Add(60 * time.Hour)})
}

type receipt struct {
	Receipt string `json:"receipt"`
}

// charge settles its effect for the release that was opened, and asks for
// another once a question is answered.
func (o *Outside) charge(ctx context.Context, e *loom.Event) ([]loom.Command, error) {
	n := e.Data.(*Noted)
	if n.Kind != "opened" && n.Kind != "answered" || e.AggregateID != Release.ID {
		return nil, nil
	}
	r, err := loom.Once(ctx, "charge", func(context.Context) (receipt, error) {
		o.called("charge")
		return receipt{"r-1"}, nil
	})
	if err != nil {
		return nil, err
	}
	return []loom.Command{note("charged", r.Receipt)}, nil
}

// announce loses the provider's answer, so its effect stays in doubt.
func (o *Outside) announce(ctx context.Context, e *loom.Event) ([]loom.Command, error) {
	n := e.Data.(*Noted)
	if n.Kind != "candidate" && n.Kind != "answered" {
		return nil, nil
	}
	_, err := loom.OnceReconciled(ctx, "announce", json.RawMessage(`{"candidate":`+fmt.Sprintf("%q", n.Text)+`}`),
		func(context.Context, loom.EffectIntent) (receipt, error) {
			o.called("announce")
			return receipt{}, errors.New("the connection was lost")
		},
		func(context.Context, loom.EffectIntent) (receipt, loom.EffectAcceptance, error) {
			o.called("announce lookup")
			return receipt{}, loom.EffectUnknown, nil
		})
	return nil, err
}

// audit settles one effect and is then killed in the middle of the next.
func (o *Outside) audit(ctx context.Context, e *loom.Event) ([]loom.Command, error) {
	if e.Data.(*Noted).Kind != "repair" {
		return nil, nil
	}
	held, err := loom.Once(ctx, "hold", func(context.Context) (receipt, error) {
		o.called("hold")
		return receipt{"h-1"}, nil
	})
	if err != nil {
		return nil, err
	}
	o.mu.Lock()
	o.holding = append(o.holding, held.Receipt)
	o.mu.Unlock()
	return nil, loom.Do(ctx, "audit", func(ctx context.Context) error {
		o.called("audit")
		<-ctx.Done()
		runtime.Goexit() // as in a process that dies: nothing settles the claim
		return nil
	})
}

func invoice(_ context.Context, e *loom.Event) ([]loom.Command, error) {
	if e.Data.(*Noted).Kind != "opened" || e.AggregateID != Release.ID {
		return nil, nil
	}
	return nil, loom.NotYet("the invoice needs a delivered release")
}

// Play brings the release to where the fixtures have it. c is migrated, its
// resource store is trusted, and it is not started: Play starts it on running.
// stop is called once: it stops the client's work, waits for it to end, and answers a client on the
// same store that is not started, which gets what is still unhandled.
func Play(ctx, running context.Context, c *loom.Client, stop func() (*loom.Client, error)) error {
	opened := note("opened", "")
	opened.Customer, opened.At = Customer, time.Now().UTC().Truncate(time.Second)
	bystander := note("opened", "")
	bystander.AggregateID = Bystander.ID
	if err := errors.Join(c.SetSetting(ctx, Namespace, "freeze", true, "a release is under way"), c.Dispatch(ctx, opened), c.Dispatch(ctx, bystander)); err != nil {
		return err
	}
	if err := c.Start(running, 100*time.Millisecond); err != nil {
		return err
	}
	finish := func(operation, child string, f loom.OperationFinish) error {
		ok, err := c.FinishOperationChild(ctx, Release, operation, child, 1, f)
		if err == nil && !ok {
			err = fmt.Errorf("%s/%s was not accepted", operation, child)
		}
		return err
	}
	passed := loom.OperationFinish{Result: json.RawMessage(`{"ok":true}`)}
	refused := loom.OperationFinish{Failure: &loom.WorkflowFailure{Class: loom.FailureWork, Code: "unit_failed", Remedy: "repair the candidate"}}

	for _, step := range []struct {
		await string
		until func() (bool, error)
		then  func() error
	}{
		{"the checks of A", attempts(ctx, c, "A", "compile", "unit"), func() error { return finish("A", "compile", passed) }},
		{"the last check of A", attempts(ctx, c, "A", "unit", "soak"), func() error {
			return errors.Join(finish("A", "unit", refused), finish("A", "soak", passed))
		}},
		{"the repair", kinds(ctx, c, "repair", "charged"), func() error {
			_, err := c.DeliverWorkflowMessage(ctx, Release.Aggregate, Namespace, Release.ID, loom.WorkflowDelivery{Source: "candidate", DeliveryID: "d-1", Payload: json.RawMessage(`{"id":"B"}`)})
			return err
		}},
		{"the checks of B", attempts(ctx, c, "B", "compile", "unit"), func() error {
			run, _, err := c.OperationRunControl(ctx, Release, "B")
			if err != nil {
				return err
			}
			if _, err := c.InterveneOperationChild(ctx, Release, "B", "soak", loom.OperationIntervention{Action: loom.OperationPauseChild, Actor: "operator", Reason: "the rig is in use", ExpectedVersion: run.Version}); err != nil {
				return err
			}
			return finish("B", "compile", passed)
		}},
		{"what the processes and the runner do", func() (bool, error) { return settled(ctx, c) }, func() error { return nil }},
	} {
		if err := await(ctx, step.until); err != nil {
			return fmt.Errorf("waiting for %s: %w", step.await, err)
		}
		if err := step.then(); err != nil {
			return fmt.Errorf("after %s: %w", step.await, err)
		}
	}
	c, err := stop()
	if err != nil {
		return err
	}
	// Nothing runs any more: these are left for whoever carries on.
	if _, err := c.DeliverWorkflowMessage(ctx, Release.Aggregate, Namespace, Release.ID, loom.WorkflowDelivery{Source: "question", DeliveryID: "d-2", Payload: json.RawMessage(`{"question":"when?"}`)}); err != nil {
		return err
	}
	if err := c.Dispatch(ctx, note("visited", "")); err != nil {
		return err
	}
	other := note("batched", "")
	other.AggregateID = Bystander.ID
	if _, err := c.EnqueueBatch(ctx, Namespace, []loom.Command{note("batched", ""), other}); err != nil {
		return err
	}
	_, err = c.Plan(ctx, note("planned", ""), 24*time.Hour)
	return err
}

func await(ctx context.Context, until func() (bool, error)) error {
	for end := time.Now().Add(90 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		ok, err := until()
		if ok || err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if time.Now().After(end) {
			return errors.New("it did not happen")
		}
	}
}

func attempts(ctx context.Context, c *loom.Client, operation string, children ...string) func() (bool, error) {
	return func() (bool, error) {
		run, found, err := c.OperationRun(ctx, Release, operation)
		if err != nil || !found {
			return false, err
		}
		n := 0
		for _, child := range run.Children {
			if child.Status == loom.OperationRunning && slices.Contains(children, child.ID) {
				n++
			}
		}
		return n == len(children), nil
	}
}

func kinds(ctx context.Context, c *loom.Client, want ...string) func() (bool, error) {
	return func() (bool, error) {
		s, _, err := c.Load(ctx, Release.Aggregate, Namespace, Release.ID)
		if err != nil {
			return false, err
		}
		for _, k := range want {
			if !slices.Contains(s.(*State).Kinds, k) {
				return false, nil
			}
		}
		return true, nil
	}
}

// settled: the announcement is parked in doubt, the audit is in the middle of
// its call, the agent has its job, the preview runs and the step is waited for.
func settled(ctx context.Context, c *loom.Client) (bool, error) {
	letters, err := c.DeadLetters(ctx, 10)
	if err != nil || len(letters) == 0 {
		return false, err
	}
	effects, err := c.Effects(ctx, "running", 10)
	if err != nil || len(effects) != 2 {
		return false, err
	}
	agent, err := c.Agent(ctx, Release.Aggregate, Namespace, Release.ID, "review")
	if err != nil || agent == nil || agent.JobID == "" {
		return false, err
	}
	resources, err := c.Resources(ctx, Release.Aggregate, Namespace, Release.ID)
	if err != nil || len(resources) != 1 || resources[0].Status != loom.ResourceRunning {
		return false, err
	}
	step, found, err := c.LoopDue(ctx, Step.Aggregate, Namespace, Step.ID)
	if err != nil || !found || len(step.Waits) != 1 {
		return false, err
	}
	run, _, err := c.OperationRunControl(ctx, Release, "B")
	return err == nil && len(run.Controls) == 1, err
}
