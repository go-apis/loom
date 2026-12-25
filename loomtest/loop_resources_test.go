package loomtest_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
)

// A scenario tells a look its resources and reads back what it wants.
func TestLoopScenarioResources(t *testing.T) {
	look := func(ctx context.Context) ([]loom.Command, error) {
		told := loom.LookingAt(ctx)
		pod, held := told.Resource("pod")
		switch {
		case held && pod.Status == loom.ResourceExited:
			return nil, loom.Restart(ctx, "pod", loomtest.FakeResourceSpec{Template: "retry"})
		case len(told.ResourceNotes) > 0:
			loom.LookDone(ctx)
			return nil, nil
		}
		return nil, loom.Hold(ctx, "pod", loomtest.FakeResourceSpec{Template: "job"})
	}
	reg := &loom.Registry{Service: "lease", Aggregates: []*loom.AggregateDef{{
		Name: "Lease", Look: look, Resources: []loom.ResourceDef{{Name: "pod", Driver: "fake"}},
	}}}
	s := loomtest.LoopOf(t, reg, "Lease", "ns", uuid.New())
	if s.Look(noon); s.Failures() != 1 || len(s.ResourceIntents()) != 0 {
		t.Fatalf("a spec nothing validates was accepted: %+v", s.ResourceIntents())
	}
	s.ResourceDrivers(map[string]loom.ResourceDriver{"fake": loomtest.NewFakeDriver(loomtest.FakeDriverConfig{})})
	want := func(action, spec string) {
		t.Helper()
		got := s.ResourceIntents()
		if s.Failures() != 0 || len(got) != 1 || got[0].Name != "pod" || got[0].Action != action || string(got[0].Spec) != spec {
			t.Fatalf("failures=%d intents=%+v", s.Failures(), got)
		}
	}
	s.Look(noon.Add(time.Minute))
	want("hold", `{"template":"job"}`)
	s.Resources(loom.ResourceRecord{Name: "pod", Attempt: 1, Status: loom.ResourceExited})
	s.Look(noon.Add(2 * time.Minute))
	want("restart", `{"template":"retry"}`)

	running := loom.ResourceRecord{Name: "pod", Attempt: 2, Status: loom.ResourceRunning}
	s.Resources(running).ResourceNotes(loom.ResourceNote{ID: "1", Name: "pod", Attempt: 2, What: "started"})
	if s.Look(noon.Add(3 * time.Minute)); s.Done() {
		t.Fatal("done with a resource still held")
	}
	s.Look(noon.Add(4 * time.Minute)) // the note was acknowledged
	want("hold", `{"template":"job"}`)
	running.Status = "released"
	s.Resources(running).ResourceNotes(loom.ResourceNote{ID: "2", Name: "pod", Attempt: 2, What: "released"})
	if s.Look(noon.Add(5 * time.Minute)); !s.Done() {
		t.Fatal("not done after the last release")
	}
}
