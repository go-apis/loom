package loomtest_test

import (
	"context"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
	"github.com/go-apis/loom/providers/podman"
)

// The look in the guide's "A complete look" is the text between the two guide
// markers below. TestHeldLeaseLook compares the two and runs this one. What the
// guide's service would have generated stands here by hand.

// LeaseResourcePod is what loom generate names the resource "pod" of Lease.
const LeaseResourcePod = "pod"

type Lease struct {
	Running    int
	Unproven   int
	UnprovenAt time.Time
	Closed     bool
}

func (l *Lease) Fold(_ string, event any) error {
	switch e := event.(type) {
	case *leaseRunning:
		l.Running = e.Attempt
	case *leaseUnproven:
		l.Unproven, l.UnprovenAt = e.Attempt, e.At
	case *leaseClosed:
		l.Closed = true
	}
	return nil
}

type MarkLeaseRunning struct {
	loom.CommandBase
	Attempt int
}

type MarkLeaseUnproven struct {
	loom.CommandBase
	Attempt int
	At      time.Time
}

type CloseLease struct{ loom.CommandBase }

type leaseRunning struct{ Attempt int }

type leaseUnproven struct {
	Attempt int
	At      time.Time
}

type leaseClosed struct{}

func (*MarkLeaseRunning) LoomCommand() string  { return "MarkLeaseRunning" }
func (*MarkLeaseUnproven) LoomCommand() string { return "MarkLeaseUnproven" }
func (*CloseLease) LoomCommand() string        { return "CloseLease" }
func (*leaseRunning) LoomEvent() string        { return "LeaseRunning" }
func (*leaseUnproven) LoomEvent() string       { return "LeaseUnproven" }
func (*leaseClosed) LoomEvent() string         { return "LeaseClosed" }

// guide:begin
var job = podman.Spec{Template: "job"}

// unprovenLimit is how long an attempt may stay without proof that it ever
// ran. It must exceed the start_timeout of the schema, here 2m.
const unprovenLimit = 5 * time.Minute

type Look struct {
	// Repeatable says that the job may run twice, even if the first run did
	// part of its work or all of it. Leave it false if you are not sure.
	Repeatable bool
}

// LookLease runs one job in a pod, and closes the lease when it has ended.
func (l *Look) LookLease(ctx context.Context) ([]loom.Command, error) {
	told := loom.LookingAt(ctx)
	state, _, err := loom.Load(ctx, told.Aggregate, told.Namespace, told.ID)
	if err != nil {
		return nil, err
	}
	lease, this := state.(*Lease), loom.CommandBase{Namespace: told.Namespace, AggregateID: told.ID}

	// 1. Nothing is wanted any more: release the pod and end the loop.
	if lease.Closed {
		loom.LookDone(ctx)
		return nil, nil
	}

	// 2. The attempt has ended. Decide, because Hold never starts it again.
	pod, _ := told.Resource(LeaseResourcePod)
	unproven := pod.StartedAt == nil && lease.Unproven == pod.Attempt // see 3
	switch pod.Status {
	case loom.ResourceExited, loom.ResourceGone, loom.ResourceStartFailed, loom.ResourceReleased:
		if pod.Status == loom.ResourceReleased && !unproven {
			break // an operator took it away: 4 asks for it again
		}
		if l.mayRunAgain(pod) {
			return nil, loom.Restart(ctx, LeaseResourcePod, job)
		}
		return []loom.Command{&CloseLease{CommandBase: this}}, nil // the next look is at 1
	}

	// 3. There is an instance, and no proof that it ever ran: it may have been
	// created and never started. Give it up after a time, and decide at 2 once
	// Loom confirms that it is gone. One that has run has a StartedAt, and is
	// waited for.
	if pod.Status == loom.ResourceUnknown && pod.Error == loom.ResourceDriverError && pod.StartedAt == nil {
		if !unproven {
			return []loom.Command{&MarkLeaseUnproven{CommandBase: this, Attempt: pod.Attempt, At: told.At}}, nil
		}
		if told.At.Sub(lease.UnprovenAt) >= unprovenLimit {
			return nil, loom.Release(ctx, LeaseResourcePod)
		}
	}

	// 4. Say on every look that it is wanted. Only the first one opens it.
	if err := loom.Hold(ctx, LeaseResourcePod, job); err != nil {
		return nil, err
	}

	// 5. Wait. Loom looks again when the pod's state changes.
	if pod.Status != loom.ResourceRunning {
		return nil, nil
	}

	// 6. It runs. Act on that once for each attempt.
	if lease.Running != pod.Attempt {
		return []loom.Command{&MarkLeaseRunning{CommandBase: this, Attempt: pod.Attempt}}, nil
	}
	return nil, nil
}

// mayRunAgain is this job's own rule: three attempts, and none after one that
// may have done its work.
func (l *Look) mayRunAgain(pod loom.ResourceRecord) bool {
	if pod.Attempt >= 3 {
		return false
	}
	switch pod.Status {
	case loom.ResourceStartFailed:
		return true // proved never to have run
	case loom.ResourceExited:
		return pod.Last != nil && pod.Last.ExitCode != nil && *pod.Last.ExitCode != 0
	case loom.ResourceReleased:
		return l.Repeatable // given up at 3, and it may have run after all
	}
	return false // gone: how it ended is not known
}

// guide:end

func leaseRegistry(look func(context.Context) ([]loom.Command, error), driver string) *loom.Registry {
	return &loom.Registry{
		Service: "lease",
		Events: []*loom.EventDef{
			{Name: "LeaseRunning", SchemaVersion: 1, New: func() any { return &leaseRunning{} }},
			{Name: "LeaseUnproven", SchemaVersion: 1, New: func() any { return &leaseUnproven{} }},
			{Name: "LeaseClosed", SchemaVersion: 1, New: func() any { return &leaseClosed{} }},
		},
		Aggregates: []*loom.AggregateDef{{
			Name: "Lease", NewState: func() loom.AggregateState { return &Lease{} }, Look: look,
			Resources: []loom.ResourceDef{{Name: LeaseResourcePod, Driver: driver, StartTimeout: 2 * time.Minute, StopTimeout: 30 * time.Second}},
			Commands: []*loom.CommandDef{{
				Name: "MarkLeaseRunning", New: func() loom.Command { return &MarkLeaseRunning{} }, Emits: []string{"LeaseRunning"},
				Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
					return []any{&leaseRunning{Attempt: cmd.(*MarkLeaseRunning).Attempt}}, nil
				},
			}, {
				Name: "MarkLeaseUnproven", New: func() loom.Command { return &MarkLeaseUnproven{} }, Emits: []string{"LeaseUnproven"},
				Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
					c := cmd.(*MarkLeaseUnproven)
					return []any{&leaseUnproven{Attempt: c.Attempt, At: c.At}}, nil
				},
			}, {
				Name: "CloseLease", New: func() loom.Command { return &CloseLease{} }, Emits: []string{"LeaseClosed"},
				Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) {
					return []any{&leaseClosed{}}, nil
				},
			}},
		}},
	}
}

func TestHeldLeaseLook(t *testing.T) {
	t.Run("the guide shows this code", func(t *testing.T) {
		source, err := os.ReadFile("held_lease_test.go")
		if err != nil {
			t.Fatal(err)
		}
		guide, err := os.ReadFile("../docs/notes/held-resources.md")
		if err != nil {
			t.Fatal(err)
		}
		_, code, begun := strings.Cut(string(source), "\n// guide:begin\n")
		code, _, ended := strings.Cut(code, "\n// guide:end\n")
		_, section, found := strings.Cut(string(guide), "\n### A complete look\n")
		if !begun || !ended || !found {
			t.Fatalf("markers %t and %t, section %t", begun, ended, found)
		}
		section, _, _ = strings.Cut(section, "\n## ")
		blocks := regexp.MustCompile("(?ms)^```go\n(.*?)^```$").FindAllStringSubmatch(section, -1)
		if len(blocks) != 1 || strings.TrimSpace(blocks[0][1]) != strings.TrimSpace(code) {
			t.Fatalf("docs/notes/held-resources.md, \"A complete look\", is not the code in loomtest/held_lease_test.go: copy it from there.\nguide:\n%s", blocks)
		}
	})

	// Podman validates the spec, as in the guide. Nothing connects to it.
	driver, err := podman.New(podman.Config{Socket: "/nonexistent/podman.sock", Containers: map[string]podman.ContainerTemplate{
		"job": {Container: podman.Container{Image: "localhost/job:1"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	this := loom.CommandBase{Namespace: "ns", AggregateID: id}
	scenario := func(t *testing.T, look func(context.Context) ([]loom.Command, error), lease Lease, records ...loom.ResourceRecord) *loomtest.LoopScenario {
		t.Helper()
		return loomtest.LoopOf(t, leaseRegistry(look, "podman"), "Lease", "ns", id).
			Reading((&loomtest.Reader{}).AddAggregate("Lease", "ns", id, &lease)).
			ResourceDrivers(map[string]loom.ResourceDriver{"podman": driver}).Resources(records...)
	}
	wants := func(t *testing.T, s *loomtest.LoopScenario, action string, cmds ...loom.Command) {
		t.Helper()
		s.Then(cmds...)
		got := s.ResourceIntents()
		switch {
		case action == "" && len(got) == 0:
		case len(got) == 1 && got[0].Name == LeaseResourcePod && got[0].Action == action &&
			(action == "release" || string(got[0].Spec) == `{"template":"job"}`):
		default:
			t.Fatalf("intents %+v, want %q", got, action)
		}
	}
	pod := func(attempt int, status string) loom.ResourceRecord {
		return loom.ResourceRecord{Name: LeaseResourcePod, Attempt: attempt, Status: status}
	}
	exited := func(attempt, code int) loom.ResourceRecord {
		r := pod(attempt, loom.ResourceExited)
		r.Last = &loom.ResourceStatus{State: loom.ResourceExited, ExitCode: &code}
		return r
	}
	queued := pod(2, loom.ResourceRequested)
	queued.Queued = true
	look := (&Look{}).LookLease
	closing, running := &CloseLease{CommandBase: this}, &MarkLeaseRunning{CommandBase: this, Attempt: 1}

	for name, tc := range map[string]struct {
		records []loom.ResourceRecord
		action  string
		cmds    []loom.Command
	}{
		"nothing held":                   {nil, "hold", nil},
		"requested":                      {[]loom.ResourceRecord{pod(1, loom.ResourceRequested)}, "hold", nil},
		"starting":                       {[]loom.ResourceRecord{pod(1, loom.ResourceStarting)}, "hold", nil},
		"unknown":                        {[]loom.ResourceRecord{pod(1, loom.ResourceUnknown)}, "hold", nil},
		"stopping":                       {[]loom.ResourceRecord{pod(1, loom.ResourceStopping)}, "hold", nil},
		"released":                       {[]loom.ResourceRecord{pod(1, loom.ResourceReleased)}, "hold", nil},
		"running":                        {[]loom.ResourceRecord{pod(1, loom.ResourceRunning)}, "hold", []loom.Command{running}},
		"exited, done":                   {[]loom.ResourceRecord{exited(1, 0)}, "", []loom.Command{closing}},
		"exited, failed":                 {[]loom.ResourceRecord{exited(1, 1)}, "restart", nil},
		"exited, failed for the last":    {[]loom.ResourceRecord{exited(3, 1)}, "", []loom.Command{closing}},
		"exited, code not known":         {[]loom.ResourceRecord{pod(1, loom.ResourceExited)}, "", []loom.Command{closing}},
		"gone":                           {[]loom.ResourceRecord{pod(1, loom.ResourceGone)}, "", []loom.Command{closing}},
		"start failed":                   {[]loom.ResourceRecord{pod(1, loom.ResourceStartFailed)}, "restart", nil},
		"start failed for the last time": {[]loom.ResourceRecord{pod(3, loom.ResourceStartFailed)}, "", []loom.Command{closing}},
		// The oldest attempt not released is the one that counts.
		"stopping before its successor": {[]loom.ResourceRecord{pod(1, loom.ResourceStopping), queued}, "hold", nil},
	} {
		t.Run(name, func(t *testing.T) {
			s := scenario(t, look, Lease{}, tc.records...).Look(noon)
			wants(t, s, tc.action, tc.cmds...)
			if s.Done() {
				t.Fatal("ended the loop")
			}
		})
	}

	t.Run("from a failure to the end", func(t *testing.T) {
		at := noon
		s := scenario(t, look, Lease{}, exited(1, 1)).Look(at)
		next := func(records ...loom.ResourceRecord) *loomtest.LoopScenario {
			t.Helper()
			at = at.Add(time.Minute)
			return s.Resources(records...).Look(at)
		}
		wants(t, s, "restart")
		wants(t, next(pod(1, loom.ResourceStopping), queued), "hold")
		wants(t, next(pod(2, loom.ResourceStarting)), "hold")
		wants(t, next(pod(2, loom.ResourceRunning)), "hold", &MarkLeaseRunning{CommandBase: this, Attempt: 2})
		wants(t, next(pod(2, loom.ResourceRunning)), "hold") // told once
		wants(t, next(exited(2, 0)), "", closing)
		if wants(t, next(exited(2, 0)), ""); s.Done() {
			t.Fatal("ended with the pod not released")
		}
		if wants(t, next(pod(2, loom.ResourceReleased)), ""); !s.Done() {
			t.Fatal("LookDone did not end the loop")
		}
	})

	t.Run("a closed lease that still runs", func(t *testing.T) {
		s := scenario(t, look, Lease{Closed: true}, pod(1, loom.ResourceRunning)).Look(noon)
		if wants(t, s, ""); s.Done() {
			t.Fatal("ended with the pod not released")
		}
		s.Resources(pod(1, loom.ResourceReleased)).Look(noon.Add(time.Minute))
		if wants(t, s, ""); !s.Done() {
			t.Fatal("LookDone did not end the loop")
		}
	})

	// Created and never started, as far as anybody can tell.
	unproven := func(attempt int) loom.ResourceRecord {
		r := pod(attempt, loom.ResourceUnknown)
		r.Error = loom.ResourceDriverError
		return r
	}
	t.Run("an attempt without proof that it ran", func(t *testing.T) {
		if start := leaseRegistry(look, "podman").Aggregates[0].Resources[0].StartTimeout; unprovenLimit <= start {
			t.Fatalf("the limit of %s does not exceed the start timeout of %s", unprovenLimit, start)
		}
		for name, tc := range map[string]struct {
			repeatable bool
			attempt    int
			action     string // once it is released
			cmds       []loom.Command
		}{
			"may run twice":                   {true, 1, "restart", nil},
			"may run twice, for the last try": {true, 3, "", []loom.Command{closing}},
			"may not run twice":               {false, 1, "", []loom.Command{closing}},
		} {
			t.Run(name, func(t *testing.T) {
				s := scenario(t, (&Look{Repeatable: tc.repeatable}).LookLease, Lease{}, unproven(tc.attempt)).Look(noon)
				wants(t, s, "", &MarkLeaseUnproven{CommandBase: this, Attempt: tc.attempt, At: noon})
				for at := time.Minute; at < unprovenLimit; at += time.Minute {
					wants(t, s.Look(noon.Add(at)), "hold")
				}
				wants(t, s.Look(noon.Add(unprovenLimit)), "release")
				// Nothing follows until the release is confirmed.
				wants(t, s.Look(noon.Add(unprovenLimit+time.Minute)), "release")
				wants(t, s.Resources(pod(tc.attempt, loom.ResourceStopping)).Look(noon.Add(unprovenLimit+2*time.Minute)), "hold")
				wants(t, s.Resources(pod(tc.attempt, loom.ResourceReleased)).Look(noon.Add(unprovenLimit+3*time.Minute)), tc.action, tc.cmds...)
				if s.Done() {
					t.Fatal("ended the loop")
				}
			})
		}
	})

	t.Run("an attempt that is not given up", func(t *testing.T) {
		began := noon.Add(-time.Hour)
		ran := unproven(1)
		ran.StartedAt = &began
		unresolved := unproven(1) // no instance is found: a release could not be confirmed either
		unresolved.Error = loom.ResourceStartUnresolved
		taken := pod(1, loom.ResourceReleased)
		taken.StartedAt = &began
		late := pod(1, loom.ResourceRunning)
		late.StartedAt = &noon
		for name, tc := range map[string]struct {
			record loom.ResourceRecord
			cmds   []loom.Command
		}{
			"ran, and cannot be reached":          {ran, nil},
			"no instance is found":                {unresolved, nil},
			"started late":                        {late, []loom.Command{running}},
			"ran, and an operator took it away":   {taken, nil},
			"never ran, and it is another's turn": {pod(2, loom.ResourceReleased), nil},
		} {
			t.Run(name, func(t *testing.T) {
				for _, lease := range []Lease{{}, {Unproven: 1, UnprovenAt: began}} {
					look := (&Look{Repeatable: true}).LookLease
					wants(t, scenario(t, look, lease, tc.record).Look(noon), "hold", tc.cmds...)
				}
			})
		}
	})

	// Why the look never restarts anything but a settled end.
	t.Run("a restart of an unresolved attempt is refused", func(t *testing.T) {
		restart := func(ctx context.Context) ([]loom.Command, error) {
			return nil, loom.Restart(ctx, LeaseResourcePod, job)
		}
		for name, records := range map[string][]loom.ResourceRecord{
			"starting": {pod(1, loom.ResourceStarting)},
			"unknown":  {pod(1, loom.ResourceUnknown)},
			"stopping": {pod(1, loom.ResourceStopping)},
			"queued":   {pod(1, loom.ResourceExited), queued},
		} {
			if s := scenario(t, restart, Lease{}, records...).Look(noon); s.Failures() != 1 || len(s.ResourceIntents()) != 0 {
				t.Errorf("%s: %d failures, intents %+v", name, s.Failures(), s.ResourceIntents())
			}
		}
	})
}
