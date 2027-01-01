package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/replayfixture"
	"github.com/go-apis/loom/loomtest"
)

// The acceptance of ADR 0022 on the fixtures that v0.223.0 made (V09). Their
// workflow, replayfixture/scenario.go, is what ran in v0.223.0. A build here is
// that code, as it is or as version 1 beside a version 2 that decides otherwise
// in every look and every reaction.

// versionedBuild is one deploy of the service: the version at which its loops
// begin, and each process. 0 declares none. A build that declares versions
// carries 1 and 2.
type versionedBuild struct {
	name      string
	loops     int
	processes map[string]int
}

var (
	// oldHandler is the scenario as v0.223.0 ran it.
	oldHandler = versionedBuild{name: "the old handler"}
	// firstDeploy carries version 2 of everything, and begins no work at it.
	firstDeploy = versionedBuild{"the first deploy", 1, map[string]int{"charging": 1, "announcing": 1, "auditing": 1, "invoicing": 1}}
	// newBuild begins new work at 2. Its charging and announcing still begin at
	// 1: a delivery that begins after the upgrade would rightly be another.
	newBuild = versionedBuild{"the new build", 2, map[string]int{"charging": 1, "announcing": 1, "auditing": 2, "invoicing": 2}}
	// allAtTwo has no such reserve.
	allAtTwo = versionedBuild{"everything at 2", 2, map[string]int{"charging": 2, "announcing": 2, "auditing": 2, "invoicing": 2}}
)

// second is an instance that begins after the upgrade, so at version 2.
var second = loom.ChildRef{Aggregate: "Release", Namespace: replayfixture.Namespace, ID: uuid.MustParse("5f0e8a34-6c1b-4a55-9d2b-0d6b2f6f1a05")}

func releaseNote(id uuid.UUID, kind string) *replayfixture.Note {
	return &replayfixture.Note{CommandBase: loom.CommandBase{Namespace: replayfixture.Namespace, AggregateID: id}, Noted: replayfixture.Noted{Kind: kind}}
}

// registry is the scenario's at this build. Each look and reaction of version 2
// adds to ran what it was given.
func (b versionedBuild) registry(o *replayfixture.Outside, ran *[]string) *loom.Registry {
	reg := o.Registry()
	if b.loops == 0 {
		return reg
	}
	for _, a := range reg.Aggregates {
		old := a.Look
		newer := func(ctx context.Context) ([]loom.Command, error) {
			l := loom.LookingAt(ctx)
			*ran = append(*ran, fmt.Sprintf("look at %s %s", l.Aggregate, l.ID))
			err := loom.WaitFor(ctx, loom.Wait{Name: "review of 2", Owner: "reviewers", Deadline: madeAt.Add(90 * time.Hour)})
			if l.ID == second.ID {
				return nil, err
			}
			return []loom.Command{releaseNote(replayfixture.Release.ID, "looked at by 2")}, err
		}
		a.Version, a.Looks = b.loops, map[int]loom.LookFunc{1: old, 2: newer}
		a.Look = a.Looks[b.loops]
	}
	for _, p := range reg.Processes {
		old := loom.ReactionDef{Version: 1, Events: p.Events, Effects: p.Effects, React: p.React}
		renamed := map[string]string{"charging": "capture", "announcing": "proclaim", "auditing": "examine", "invoicing": "bill"}[p.Name]
		newer := loom.ReactionDef{Version: 2, Events: p.Events, Effects: []string{renamed}, React: func(ctx context.Context, e *loom.Event) ([]loom.Command, error) {
			kind := e.Data.(*replayfixture.Noted).Kind
			kinds := map[string][]string{"charging": {"opened", "answered"}, "announcing": {"candidate", "answered"}, "auditing": {"repair"}, "invoicing": {"opened"}}[p.Name]
			if e.AggregateID != replayfixture.Release.ID || !slices.Contains(kinds, kind) {
				return nil, nil
			}
			*ran = append(*ran, p.Name+" of "+kind)
			never := func(context.Context) (string, error) { return "", errors.New("a live call") }
			if p.Name != "announcing" {
				_, err := loom.Once(ctx, renamed, never)
				return nil, err
			}
			_, err := loom.OnceReconciled(ctx, renamed, json.RawMessage(`{}`),
				func(ctx context.Context, _ loom.EffectIntent) (string, error) { return never(ctx) },
				func(ctx context.Context, _ loom.EffectIntent) (string, loom.EffectAcceptance, error) {
					return "", loom.EffectUnknown, nil
				})
			return nil, err
		}}
		current, carried := old, newer
		if b.processes[p.Name] == 2 {
			current, carried = newer, old
		}
		p.Version, p.Effects, p.React, p.Carried = current.Version, current.Effects, current.React, []loom.ReactionDef{carried}
	}
	return reg
}

// resumed is a build at work on a fixture.
type resumed struct {
	*loomtest.Replay
	t       *testing.T
	outside *replayfixture.Outside
	hooked  []string
	ran     []string // by version 2
}

func (b versionedBuild) resume(t *testing.T, s e2e.ResourceStore, f *loom.InstanceFixture) *resumed {
	t.Helper()
	r := &resumed{t: t, outside: replayfixture.NewOutside(f.At)}
	cfg := on(replayConfig(t, r.outside, &r.hooked), s.Another(t))
	cfg.Registry = b.registry(r.outside, &r.ran)
	var err error
	if r.Replay, err = loomtest.OpenReplay(t.Context(), cfg, f); err != nil {
		t.Fatalf("%s: %v", b.name, err)
	}
	t.Cleanup(func() {
		if err := r.Close(context.Background()); err != nil {
			t.Errorf("closing a replay: %v", err)
		}
	})
	return r
}

func (r *resumed) run(span time.Duration) {
	r.t.Helper()
	if err := r.Run(r.t.Context(), span); err != nil {
		r.t.Fatal(err)
	}
}

// record is what the build did. It has made no live call.
func (r *resumed) record() *loomtest.ReplayRecord {
	r.t.Helper()
	rec, err := r.Record(r.t.Context())
	if err != nil {
		r.t.Fatal(err)
	}
	untouched(r.t, r.outside, r.hooked)
	if len(rec.Refused) == 0 {
		r.t.Error("no live call was even asked for: nothing says that they are refused")
	}
	if len(rec.Failures) > 0 {
		r.t.Errorf("failures: %+v", rec.Failures)
	}
	return rec
}

// handOver is the store as this build leaves it, for the next one.
func (r *resumed) handOver(at time.Time) *loom.InstanceFixture {
	r.t.Helper()
	in := replayfixture.Release
	f, err := r.Client.CaptureFixture(r.t.Context(), loom.CaptureOptions{Aggregate: in.Aggregate, Namespace: in.Namespace, ID: in.ID, Also: []loom.ChildRef{second}, At: at})
	if err != nil {
		r.t.Fatal(err)
	}
	return throughFile(r.t, f)
}

// begin starts an instance.
func (r *resumed) begin(in loom.ChildRef) {
	r.t.Helper()
	if err := r.Client.Dispatch(r.t.Context(), releaseNote(in.ID, "opened")); err != nil {
		r.t.Fatal(err)
	}
}

// redrive looks up the effect that v0.223.0 left in doubt.
func (r *resumed) redrive() {
	r.t.Helper()
	letters, err := r.Client.DeadLetters(r.t.Context(), 10)
	if err != nil || len(letters) != 1 {
		r.t.Fatalf("%d dead letters, %v: want the announcement of v0.223.0", len(letters), err)
	}
	if err := r.Client.RedriveDeadLetter(r.t.Context(), letters[0].ID); !errors.Is(err, loom.ErrLiveCallRefused) {
		r.t.Errorf("looking up an effect in doubt: %v", err)
	}
}

func (r *resumed) children() map[string]loom.OperationChildStatus {
	r.t.Helper()
	run, found, err := r.Client.OperationRun(r.t.Context(), replayfixture.Release, "B")
	if err != nil || !found {
		r.t.Fatalf("no run of B: %v", err)
	}
	out := map[string]loom.OperationChildStatus{}
	for _, child := range run.Children {
		out[child.ID] = child.Status
	}
	return out
}

// unpause resumes the child that an operator had paused before the capture.
func (r *resumed) unpause() {
	r.t.Helper()
	run, _, err := r.Client.OperationRunControl(r.t.Context(), replayfixture.Release, "B")
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.Client.InterveneOperationChild(r.t.Context(), replayfixture.Release, "B", "soak",
		loom.OperationIntervention{Action: loom.OperationResumeChild, Actor: "operator", Reason: "the rig is free", ExpectedVersion: run.Version}); err != nil {
		r.t.Fatal(err)
	}
}

func (r *resumed) finish(child string) {
	r.t.Helper()
	ok, err := r.Client.FinishOperationChild(r.t.Context(), replayfixture.Release, "B", child, 1, loom.OperationFinish{Result: json.RawMessage(`{"ok":true}`)})
	if err != nil || !ok {
		r.t.Fatalf("the finish of %s: accepted %t, %v", child, ok, err)
	}
}

// same fails for each place where the two records differ.
func same(t *testing.T, what string, was, is *loomtest.ReplayRecord) {
	t.Helper()
	found, err := was.Compare(is)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range found {
		t.Errorf("%s: %s", what, d)
	}
}

// without is a record without what is recorded of one instance.
func without(rec *loomtest.ReplayRecord, in loom.ChildRef) *loomtest.ReplayRecord {
	out := *rec
	out.Commands = slices.DeleteFunc(slices.Clone(rec.Commands), func(c loomtest.ReplayCommand) bool { return c.Target == in.ID.String() })
	out.Deadlines = slices.DeleteFunc(slices.Clone(rec.Deadlines), func(d loomtest.ReplayDeadline) bool { return d.ID == in.ID.String() })
	return &out
}

// The moments of the fixture at which something comes due.
var fixtureDeadlines = []struct {
	what string
	at   time.Time
}{
	{"the retry of the invoice", time.Date(2026, 3, 2, 15, 0, 0, 0, time.UTC)},
	{"the agent's deadline", time.Date(2026, 3, 3, 9, 0, 0, 0, time.UTC)},
	{"the timer", time.Date(2026, 3, 3, 21, 0, 0, 0, time.UTC)},
	{"the approval's deadline", time.Date(2026, 3, 4, 9, 0, 0, 0, time.UTC)},
	{"the step's deadline", time.Date(2026, 3, 4, 21, 0, 0, 0, time.UTC)},
	{"the customer's deadline", time.Date(2026, 3, 5, 9, 0, 0, 0, time.UTC)},
	{"the plan's deadline", time.Date(2026, 3, 6, 9, 0, 0, 0, time.UTC)},
}

// TestWorkflowVersionUpgrade: what v0.223.0 left goes on under a new build as it
// does under the old handler: the same commands, deadlines, effects with their
// keys, and repairs, and no live call.
func TestWorkflowVersionUpgrade(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// work goes on from the capture, with an operator who redrives,
		// unpauses, and reports the checks until the operation joins.
		work := func(t *testing.T, b versionedBuild) (*resumed, *loomtest.ReplayRecord) {
			t.Helper()
			r := b.resume(t, store, committed(t))
			r.run(0)
			r.redrive()
			r.unpause()
			r.run(time.Minute)
			r.finish("unit")
			r.run(time.Minute)
			r.finish("soak")
			r.run(time.Minute)
			return r, r.record()
		}
		_, was := work(t, oldHandler)
		saysSomething(t, was)

		for _, b := range []versionedBuild{firstDeploy, newBuild} {
			t.Run(b.name, func(t *testing.T) {
				r, is := work(t, b)
				same(t, b.name, was, is)
				if len(r.ran) > 0 {
					t.Errorf("version 2 was given old work: %v", r.ran)
				}
				for _, in := range []loom.ChildRef{replayfixture.Release, replayfixture.Step} {
					if due, ok, err := r.Client.LoopDue(t.Context(), in.Aggregate, in.Namespace, in.ID); err != nil || !ok || due.Version != 1 || due.Parked {
						t.Errorf("%s is at version %d, parked %t, %v", in.Aggregate, due.Version, due.Parked, err)
					}
				}
			})
		}

		t.Run("at each deadline", func(t *testing.T) {
			for _, due := range fixtureDeadlines {
				at := func(b versionedBuild) *loomtest.ReplayRecord {
					f := committed(t)
					f.At = due.at.Add(-90 * time.Second)
					r := b.resume(t, store, f)
					r.run(3 * time.Minute)
					if len(r.ran) > 0 {
						t.Errorf("%s: version 2 was given old work: %v", due.what, r.ran)
					}
					return r.record()
				}
				was := at(oldHandler)
				if !slices.ContainsFunc(was.Deadlines, func(d loomtest.ReplayDeadline) bool { return d.At.Truncate(time.Minute).Equal(due.at) }) {
					t.Errorf("nothing is recorded of %s", due.what)
				}
				same(t, due.what, was, at(newBuild))
			}
		})

		// What begins after the upgrade begins at version 2. That is all that
		// differs if every process begins at 2: the effects in doubt keep their keys.
		t.Run(allAtTwo.name, func(t *testing.T) {
			r, is := work(t, allAtTwo)
			if want := []string{"charging of answered", "announcing of answered"}; !slices.Equal(r.ran, want) {
				t.Errorf("version 2 was given %v, want %v", r.ran, want)
			}
			same(t, allAtTwo.name, renamedNew(was), renamedNew(is))
		})
	})
}

// renamedNew is a record in which the effects that no journal has yet, those of
// deliveries that began in the replay, have the names of version 2. The provider
// keys of the renamed one follow from its name, and are left out.
func renamedNew(rec *loomtest.ReplayRecord) *loomtest.ReplayRecord {
	names := map[string]string{"charge": "capture", "announce": "proclaim"}
	out := *rec
	out.Effects, out.Refused = slices.Clone(rec.Effects), slices.Clone(rec.Refused)
	for i := range out.Effects {
		e := &out.Effects[i]
		if e.Status != "new" {
			continue
		}
		for j := range out.Refused {
			if call := &out.Refused[j]; call.Key == e.Scope+" "+e.Key && names[e.Key] != "" {
				call.Name, call.Key = names[e.Key], e.Scope+" "+names[e.Key]
			}
		}
		if names[e.Key] != "" {
			e.Key = names[e.Key]
		}
		e.ProviderKey = ""
	}
	out.Sort()
	return &out
}

// saysSomething: a comparison of two empty records would prove nothing.
func saysSomething(t *testing.T, rec *loomtest.ReplayRecord) {
	t.Helper()
	for _, text := range []string{`"check-start","text":"B/soak"`, `"answered"`} {
		if !slices.ContainsFunc(rec.Commands, func(c loomtest.ReplayCommand) bool { return c.Error == "" && strings.Contains(string(c.Data), text) }) {
			t.Errorf("no command with %s", text)
		}
	}
	kinds, effects := map[string]bool{}, map[string]string{}
	for _, d := range rec.Deadlines {
		kinds[d.Kind] = true
	}
	for _, kind := range []string{"look", "wait", "approval", "agent", "timer", "operation"} {
		if !kinds[kind] {
			t.Errorf("no deadline of kind %q", kind)
		}
	}
	for _, e := range rec.Effects {
		effects[e.Key+" "+e.Status] = e.ProviderKey
	}
	for _, want := range []string{"hold done", "charge done", "charge new", "audit running", "announce running", "announce new"} {
		if key, ok := effects[want]; !ok || strings.HasPrefix(want, "announce") != (key != "") {
			t.Errorf("effect %q: found %t, provider key %q", want, ok, key)
		}
	}
	if len(rec.Repairs) != 1 || rec.Repairs[0].OperationID != "A" || rec.Repairs[0].InputDigest != "sha256:A" ||
		rec.Repairs[0].ReplacementID != "B" || rec.Repairs[0].ReplacementDigest != "sha256:B" {
		t.Errorf("repairs: %+v", rec.Repairs)
	}
}

// TestWorkflowVersionRollback: the new build works on what v0.223.0 left, the
// old handler takes over from it, and the new build comes back. At each stage
// the old work goes on as in a control that never left the old handler. An
// instance that began at version 2 is held in between.
func TestWorkflowVersionRollback(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// The three stages, by the build of each.
		type stage struct {
			*resumed
			rec *loomtest.ReplayRecord
		}
		stages := func(t *testing.T, builds ...versionedBuild) (out []stage) {
			t.Helper()
			f := committed(t)
			for i, do := range []struct {
				at   time.Time
				work func(*resumed)
			}{
				{madeAt, func(r *resumed) {
					r.run(0)
					r.redrive()
					r.begin(second)
					r.unpause()
					r.run(2 * time.Minute)
				}},
				// over the timer of the reminder: unit and soak are running
				{time.Date(2026, 3, 3, 20, 59, 0, 0, time.UTC), func(r *resumed) {
					r.run(0)
					r.redrive()
					r.finish("unit") // begun by v0.223.0
					r.run(2 * time.Minute)
					if ok, err := r.Client.FinishOperationChild(t.Context(), replayfixture.Release, "B", "unit", 1, loom.OperationFinish{Result: json.RawMessage(`{"ok":false}`)}); err != nil || ok {
						t.Errorf("a second finish of unit: accepted %t, %v", ok, err)
					}
				}},
				// over the end of the approval
				{time.Date(2026, 3, 4, 8, 59, 0, 0, time.UTC), func(r *resumed) {
					r.run(0)
					r.finish("soak")
					r.run(2 * time.Minute)
				}},
			} {
				f.At = do.at
				r := builds[i].resume(t, store, f)
				do.work(r)
				out = append(out, stage{r, r.record()})
				f = r.handOver(do.at)
			}
			return out
		}
		control := stages(t, oldHandler, oldHandler, oldHandler)
		if got := control[2].children(); got["compile"] != loom.OperationSucceeded || got["unit"] != loom.OperationSucceeded || got["soak"] != loom.OperationSucceeded {
			t.Errorf("the control ended with %v", got)
		}
		starts := 0
		for i, text := range []string{"B/soak", "the customer has not answered"} {
			for _, c := range control[i].rec.Commands {
				if strings.Contains(string(c.Data), text) && c.Error == "" {
					starts++
				}
			}
		}
		if starts != 2 {
			t.Errorf("%d commands that start soak and remind, want one of each", starts)
		}

		asControl := func(t *testing.T, got []stage) {
			t.Helper()
			for i := range got {
				same(t, fmt.Sprintf("stage %d", i+1), without(control[i].rec, second), without(got[i].rec, second))
			}
		}
		dueOf := func(t *testing.T, r *resumed) loom.LoopDue {
			t.Helper()
			due, ok, err := r.Client.LoopDue(t.Context(), second.Aggregate, second.Namespace, second.ID)
			if err != nil || !ok {
				t.Fatalf("the second instance: found %t, %v", ok, err)
			}
			return due
		}

		t.Run("to the old handler", func(t *testing.T) {
			got := stages(t, newBuild, oldHandler, newBuild)
			asControl(t, got)
			look := "look at Release " + second.ID.String()
			for i, r := range got {
				for _, ran := range r.ran {
					if ran != look {
						t.Errorf("stage %d: version 2 was given old work: %s", i+1, ran)
					}
				}
			}
			waits := func(due loom.LoopDue) bool {
				return slices.ContainsFunc(due.Waits, func(w loom.Wait) bool { return w.Name == "review of 2" && w.Owner == "reviewers" })
			}
			if due := dueOf(t, got[0].resumed); due.Version != 2 || due.Parked || !waits(due) || len(got[0].ran) == 0 {
				t.Errorf("on the new build: %+v", due)
			}

			due := dueOf(t, got[1].resumed)
			if due.Version != 2 || !due.Parked || !waits(due) || due.NextAction.Kind != loom.ResolveVersion || due.NextAction.Owner != loom.LoopParkedOwner ||
				due.NextAction.Deadline == nil || due.NextAction.Hold == nil || !slices.Equal(due.NextAction.Hold.Carries, []int{1}) {
				t.Errorf("on the old handler it is not held: %+v", due)
			}
			if n := slices.IndexFunc(got[1].rec.Commands, func(c loomtest.ReplayCommand) bool { return c.Target == second.ID.String() }); n >= 0 {
				t.Errorf("a held instance was given %+v", got[1].rec.Commands[n])
			}

			if due := dueOf(t, got[2].resumed); due.Version != 2 || due.Parked || !waits(due) || len(got[2].ran) == 0 {
				t.Errorf("the new build did not go on with it: %+v", due)
			}
			records, err := got[2].Client.WorkflowRecords(t.Context(), second, 0, 10)
			if err != nil {
				t.Fatal(err)
			}
			var actions []string
			for _, r := range records {
				actions = append(actions, fmt.Sprintf("%s %d", r.Action, r.From))
			}
			if want := []string{"hold 2", "release 2"}; !slices.Equal(actions, want) {
				t.Errorf("records %v, want %v", actions, want)
			}
		})

		t.Run("to the first deploy", func(t *testing.T) {
			got := stages(t, newBuild, firstDeploy, newBuild)
			asControl(t, got)
			for i, r := range got {
				if due := dueOf(t, r.resumed); due.Version != 2 || due.Parked || len(r.ran) == 0 {
					t.Errorf("stage %d: %+v after %v", i+1, due, r.ran)
				}
			}
		})
	})
}
