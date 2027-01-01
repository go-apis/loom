package loomtest_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e/clock"
	clockgen "github.com/go-apis/loom/internal/e2e/clock/loomgen"
	"github.com/go-apis/loom/loomtest"
)

// anvilLook is a look over one anvil, as a @loop aggregate's Look method
// would be written: it reads how the anvil stands and says the one next
// step. A struck anvil that has not been recorded cool is recorded
// cool; one whose smith has not answered by the wait's deadline is
// struck again; otherwise there is nothing to do.
type anvilLook struct {
	anvil loom.CommandBase
}

func (l anvilLook) LookAnvil(ctx context.Context) ([]loom.Command, error) {
	if _, late := loom.LookingAt(ctx).ExpiredWait("smith"); late {
		return []loom.Command{&clockgen.StrikeAnvil{CommandBase: l.anvil}}, nil
	}
	state, version, err := loom.Load(ctx, "Anvil", l.anvil.Namespace, l.anvil.AggregateID)
	if err != nil {
		return nil, err
	}
	if version == 0 || state.(*clockgen.Anvil).Cool {
		return nil, nil
	}
	return []loom.Command{&clockgen.RecordAnvilCool{CommandBase: l.anvil}}, nil
}

func struckAnvil(t *testing.T) (anvilLook, *loomtest.Reader) {
	t.Helper()
	clock.Brittle.Store(false)
	look := anvilLook{anvil: loom.CommandBase{Namespace: "forge", AggregateID: uuid.New()}}
	// struck, and not yet cool
	reader := (&loomtest.Reader{}).AddAggregate("Anvil", "forge", look.anvil.AggregateID, &clockgen.Anvil{Cool: false})
	return look, reader
}

var noon = time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)

// TestLoopIsLookedAtWithinAMinuteAndWithinASecondOfAnEvent: a declared
// loop with no event is looked at within 60s of its last look, and
// within 1s of an event that arrives after it. A loop never looked at
// is due at once, and an event already seen brings nothing forward.
func TestLoopIsLookedAtWithinAMinuteAndWithinASecondOfAnEvent(t *testing.T) {
	look, reader := struckAnvil(t)
	loop := func() *loomtest.LoopScenario {
		return loomtest.Loop(t, clock.NewRegistry(), look.LookAnvil).Reading(reader)
	}

	if next := loop().NextLook(); !next.IsZero() {
		t.Errorf("a loop never looked at is next looked at %s, want at once", next)
	}
	quiet := loop().LookedAt(noon).NextLook()
	if wait := quiet.Sub(noon); wait <= 0 || wait > 60*time.Second {
		t.Errorf("with no event the next look is %s after the last, want within 60s", wait)
	}
	event := noon.Add(20 * time.Second)
	after := loop().LookedAt(noon).EventAt(event).NextLook()
	if wait := after.Sub(event); wait < 0 || wait > time.Second {
		t.Errorf("after an event the next look is %s after it, want within 1s", wait)
	}
	// an event that arrived before the last look was seen by it
	seen := loop().LookedAt(noon).EventAt(noon.Add(-5 * time.Second)).NextLook()
	if !seen.Equal(quiet) {
		t.Errorf("an event already seen moves the next look to %s, want %s", seen, quiet)
	}
	// an event in the last second of the minute does not push the look
	// past the minute
	late := loop().LookedAt(noon).EventAt(noon.Add(59500 * time.Millisecond)).NextLook()
	if late.After(noon.Add(60 * time.Second)) {
		t.Errorf("a late event pushes the next look to %s, past the minute", late)
	}
	// the look itself is told an event arrived
	if told := loop().LookedAt(noon).EventAt(event).Look(after).Told(); !told.Event || !told.At.Equal(after) {
		t.Errorf("the look after an event was told %+v", told)
	}
}

// TestAnExpiredWaitCallsTheLoopWithTheWaitExpired: a loop waiting on
// someone is looked at when the wait's deadline passes, sooner than its
// minute, and the look is told the wait has expired. Before the
// deadline the look is told it is still waiting. Once told, the wait is
// done with: it brings no further look forward.
func TestAnExpiredWaitCallsTheLoopWithTheWaitExpired(t *testing.T) {
	look, reader := struckAnvil(t)
	reader.AddAggregate("Anvil", "forge", look.anvil.AggregateID, &clockgen.Anvil{Cool: true})
	deadline := noon.Add(10 * time.Second)
	smith := loom.Wait{Name: "smith", Owner: "user:smith", Deadline: deadline}
	loop := loomtest.Loop(t, clock.NewRegistry(), look.LookAnvil).Reading(reader).LookedAt(noon).Waiting(smith)

	if next := loop.NextLook(); !next.Equal(deadline) {
		t.Fatalf("a loop waiting until %s is next looked at %s", deadline, next)
	}
	// looked at early: still waiting, nothing to do
	early := noon.Add(5 * time.Second)
	if told := loop.Look(early).ThenNothing().Told(); len(told.Expired) != 0 || len(told.Waiting) != 1 {
		t.Errorf("before the deadline the look was told %+v", told)
	}
	if next := loop.NextLook(); !next.Equal(deadline) {
		t.Errorf("after an early look the next is %s, want the deadline %s", next, deadline)
	}
	// at the deadline: told the wait expired, and it acts on that
	told := loop.Look(deadline).Then(&clockgen.StrikeAnvil{CommandBase: look.anvil}).Told()
	if w, ok := told.ExpiredWait("smith"); !ok || w.Owner != "user:smith" || len(told.Waiting) != 0 {
		t.Errorf("at the deadline the look was told %+v", told)
	}
	// the wait is spent: the next look is the minute's
	if next := loop.NextLook(); !next.Equal(deadline.Add(60 * time.Second)) {
		t.Errorf("after the wait expired the next look is %s, want a minute on", next)
	}
}

// TestLookingTwiceOnUnchangedStateEmitsNothingNew: the first look at a
// struck anvil records it cool; a second look, with nothing changed but
// what the first did, dispatches nothing and emits nothing.
func TestLookingTwiceOnUnchangedStateEmitsNothingNew(t *testing.T) {
	look, reader := struckAnvil(t)
	loop := loomtest.Loop(t, clock.NewRegistry(), look.LookAnvil).Reading(reader)

	first := loop.Look(noon).Then(&clockgen.RecordAnvilCool{CommandBase: look.anvil}).Emitted()
	if len(first) != 1 || first[0].(loom.DomainEvent).LoomEvent() != "AnvilCooled" {
		t.Fatalf("the first look emitted %v, want AnvilCooled", first)
	}
	loop.Look(noon.Add(time.Minute)).ThenNothing()
	loop.Look(noon.Add(2 * time.Minute)).ThenNothing()
}

// TestLoopBacksOffDoublingFromOneSecond: after failed looks in a row a
// loop is looked at again 1s after the last, then 2s, then 4s, doubling
// and never past the minute; an event still brings it within LoopSoon.
func TestLoopBacksOffDoublingFromOneSecond(t *testing.T) {
	look, reader := struckAnvil(t)
	loop := func() *loomtest.LoopScenario {
		return loomtest.Loop(t, clock.NewRegistry(), look.LookAnvil).Reading(reader).LookedAt(noon)
	}
	for _, c := range []struct {
		failures int
		want     time.Duration
	}{
		{0, time.Minute},
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{6, 32 * time.Second},
		{7, time.Minute}, // 64s, held to the minute
		{1000, time.Minute},
	} {
		if got := loop().Failing(c.failures).NextLook().Sub(noon); got != c.want {
			t.Errorf("after %d failures in a row the next look is %s after the last, want %s", c.failures, got, c.want)
		}
		if got := loom.LoopBackoff(c.failures); got != c.want {
			t.Errorf("LoopBackoff(%d) = %s, want %s", c.failures, got, c.want)
		}
	}
	// an event sooner than the backoff still brings the look to within LoopSoon
	event := noon.Add(5 * time.Second)
	if got := loop().Failing(5).EventAt(event).NextLook(); !got.Equal(event.Add(loom.LoopSoon)) {
		t.Errorf("an event while backing off brings the next look to %s, want %s", got, event.Add(loom.LoopSoon))
	}
}

// TestALookThatSucceedsAfterFailuresResetsThem: each look that errs
// adds one to the failures in a row, and the first that does not clears
// them, so the loop is back to its minute.
func TestALookThatSucceedsAfterFailuresResetsThem(t *testing.T) {
	look, reader := struckAnvil(t)
	failing := 3
	flaky := func(ctx context.Context) ([]loom.Command, error) {
		if failing > 0 {
			failing--
			return nil, errBlip
		}
		return look.LookAnvil(ctx)
	}
	loop := loomtest.Loop(t, clock.NewRegistry(), flaky).Reading(reader)
	at := noon
	for want := 1; want <= 3; want++ {
		loop.Look(at)
		if got := loop.Failures(); got != want {
			t.Fatalf("after failed look %d the failures in a row are %d, want %d", want, got, want)
		}
		next := loop.NextLook()
		if wait, backoff := next.Sub(at), time.Second<<(want-1); wait != backoff {
			t.Errorf("after failure %d the next look is %s after it, want %s", want, wait, backoff)
		}
		at = next
	}
	loop.Look(at)
	if got := loop.Failures(); got != 0 {
		t.Errorf("after a look that succeeded the failures in a row are %d, want 0", got)
	}
	if wait := loop.NextLook().Sub(at); wait != time.Minute {
		t.Errorf("after a look that succeeded the next look is %s after it, want the minute", wait)
	}
}

func TestWorkflowW04BScenarioRetriesPendingEvent(t *testing.T) {
	var events []bool
	loop := loomtest.Loop(t, clock.NewRegistry(), func(ctx context.Context) ([]loom.Command, error) {
		events = append(events, loom.LookingAt(ctx).Event)
		if len(events) <= 2 {
			return nil, errBlip
		}
		return nil, nil
	}).LookedAt(noon).EventAt(noon.Add(time.Second))

	at := loop.NextLook()
	for i, backoff := range []time.Duration{time.Second, 2 * time.Second, time.Minute} {
		loop.Look(at)
		next := loop.NextLook()
		if !next.Equal(at.Add(backoff)) {
			t.Fatalf("after turn %d next look is in %s, want %s", i+1, next.Sub(at), backoff)
		}
		at = next
	}
	loop.Look(at)
	if want := []bool{true, true, true, false}; !slices.Equal(events, want) {
		t.Fatalf("Event flags: %v, want %v", events, want)
	}
}

var errBlip = errors.New("store blip")

// TestLoopScenarioIsAtTheCurrentVersion: a scenario's instance is a new one, so
// a deadline that is declared @in an older version is not its.
func TestLoopScenarioIsAtTheCurrentVersion(t *testing.T) {
	look, reader := struckAnvil(t)
	reg := clock.NewRegistry()
	holds := func(loom.AggregateState) bool { return true }
	for _, a := range reg.Aggregates {
		if a.Name == "Anvil" {
			a.Version, a.Looks = 2, map[int]loom.LookFunc{1: look.LookAnvil, 2: look.LookAnvil}
			a.Deadlines = []loom.DeadlineDef{{Name: "old", After: time.Minute, Holds: holds, Versions: []int{1}}, {Name: "new", After: time.Minute, Holds: holds, Versions: []int{2}}}
		}
	}
	s := loomtest.Loop(t, reg, look.LookAnvil).Reading(reader).Instance("Anvil", "forge", look.anvil.AggregateID).LookedAt(noon)
	names := []string{}
	for _, w := range s.Look(noon.Add(time.Second)).State().Waits {
		names = append(names, w.Name)
	}
	if !slices.Contains(names, "deadline:new") || slices.Contains(names, "deadline:old") {
		t.Errorf("waits %v", names)
	}
}

// selfishError panics with itself when it is asked for its text.
type selfishError struct{}

func (e *selfishError) Error() string { panic(e) }

// A look that panics has failed, also if what it panics with has no text.
func TestALookThatPanicsHasFailed(t *testing.T) {
	for want, with := range map[string]any{
		"the look panicked: the kiln cracked":         "the kiln cracked",
		"the look panicked: a *loomtest_test.selfish": &selfishError{},
	} {
		loop := loomtest.Loop(t, clock.NewRegistry(), func(context.Context) ([]loom.Command, error) { panic(with) }).Look(noon)
		if loop.Failures() != 1 || !strings.Contains(loop.State().LastError, want) {
			t.Errorf("%d failures, the last with %q, want %q", loop.Failures(), loop.State().LastError, want)
		}
	}
}
