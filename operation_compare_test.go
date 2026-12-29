package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/replay"
)

// command is what the looks of the rig make of an action (operationRig.look).
func (r *operationRig) command(policy OperationPolicy, a OperationAction) (Command, error) {
	if a.Kind == OperationStartAttempt {
		a.Reason = "run " + r.kindOf(policy.Policy, a.Child.ID)
	}
	return &g02WorkCommand{CommandBase: CommandBase{Namespace: r.ref.Namespace, AggregateID: r.ref.ID}, Action: a}, nil
}

func (r *operationRig) compare(c *Client, trial OperationPolicyTrial) OperationPolicyComparison {
	r.t.Helper()
	if trial.Build == nil {
		trial.Build = r.command
	}
	got, err := c.CompareOperationPolicy(r.t.Context(), r.ref, "A", trial)
	if err != nil {
		r.t.Fatal(err)
	}
	return got
}

// replays loads the operation as it was captured into an empty store, with the
// same build on it.
func (r *operationRig) replays() (*Client, *replay.Driver) {
	r.t.Helper()
	f := r.fixture()
	cfg := r.config(loopAt{name: "Item"})
	empty := r.store.Another(r.t)
	cfg.DB, cfg.SQLitePath, cfg.OperationMigrations = empty.DB, empty.SQLitePath, r.build.migrations
	cfg.Registry.Processes = []*ReactorDef{{Name: "steps", From: FromOrigin, Events: []string{"ChildActionRecorded"}, Effects: []string{"step"}, React: r.react}}
	c, driver, err := newReplayClient(r.t.Context(), cfg, f)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() {
		if err := c.Close(context.Background()); err != nil {
			r.t.Error(err)
		}
	})
	return c, driver
}

// fixture is all that the store has of the instance.
func (r *operationRig) fixture() *InstanceFixture {
	r.t.Helper()
	f, err := r.CaptureFixture(r.t.Context(), CaptureOptions{Aggregate: r.ref.Aggregate, Namespace: r.ref.Namespace, ID: r.ref.ID, At: r.clock.Now()})
	if err != nil {
		r.t.Fatal(err)
	}
	return f
}

// differences is a report in short: "zone-1 start 1: run zone, run zone2".
func differences(t *testing.T, got OperationPolicyComparison) (all []string) {
	t.Helper()
	ask := func(cmds []ComparedCommand) string {
		if len(cmds) == 0 {
			return "nothing"
		}
		var cmd g02WorkCommand
		if err := json.Unmarshal(cmds[0].Data, &cmd); err != nil || len(cmds) != 1 || cmds[0].Command != "RecordChildAction" {
			t.Errorf("commands %+v, %v", cmds, err)
		}
		return cmd.Action.Reason
	}
	for _, child := range got.Children {
		for _, c := range child.Commands {
			s := fmt.Sprintf("%s %s %d: %s, %s", child.Child, c.Action, c.Attempt, ask(c.Recorded), ask(c.Compared))
			if c.Unsupported != "" {
				s += " (" + c.Unsupported + ")"
			}
			all = append(all, s)
		}
	}
	return all
}

func wantDifferences(t *testing.T, got OperationPolicyComparison, want ...string) {
	t.Helper()
	if all := differences(t, got); !slices.Equal(all, want) {
		t.Errorf("the report has\n  %s\nwant\n  %s", strings.Join(all, "\n  "), strings.Join(want, "\n  "))
	}
}

// rebuilds checks that the comparison asks for the very commands that the looks
// committed: each recorded action once, with what the policy of its time says.
func (r *operationRig) rebuilds(trial OperationPolicyTrial) {
	r.t.Helper()
	line := func(a OperationAction) string {
		raw, err := json.Marshal(a)
		if err != nil {
			r.t.Fatal(err)
		}
		return string(raw)
	}
	var committed, rebuilt []string
	actions, _ := g02Actions(r.t, r.Client, r.ref)
	for _, a := range actions {
		committed = append(committed, line(a))
	}
	n := 0
	trial.Build = func(policy OperationPolicy, a OperationAction) (Command, error) {
		cmd, err := r.command(policy, a)
		if n++; n%2 == 1 { // the recorded one is asked for first
			rebuilt = append(rebuilt, line(cmd.(*g02WorkCommand).Action))
		}
		return cmd, err
	}
	if got := r.compare(r.Client, trial); got.Actions != len(actions) || len(actions) == 0 {
		r.t.Errorf("compared %d actions of %d", got.Actions, len(actions))
	}
	slices.Sort(committed) // a look stops before it starts
	slices.Sort(rebuilt)
	if !slices.Equal(rebuilt, committed) {
		r.t.Errorf("rebuilt\n  %s\ncommitted\n  %s", strings.Join(rebuilt, "\n  "), strings.Join(committed, "\n  "))
	}
}

// finishAll finishes what runs, and starts what is ready, until the join.
func (r *operationRig) finishAll() {
	r.t.Helper()
	for range 50 {
		run := r.run()
		if run.Joined {
			r.works()
			return
		}
		for _, id := range g02Status(run.OperationRun, OperationRunning) {
			r.finish(id, g02Result)
		}
		r.lookNow()
	}
	r.t.Fatalf("the operation does not end: %+v", r.run())
}

func (r *operationRig) fails(child string, retry bool) {
	r.t.Helper()
	failure := &WorkflowFailure{Class: FailureInfrastructure, Code: "lost", Remedy: "again"}
	if retry {
		failure.RetryAt = r.clock.Now().Add(time.Minute)
	}
	r.finish(child, OperationFinish{Failure: failure})
}

// riggerRun is a finished operation of Rigger's shape: 20 steps in the order of
// their dependencies, four at a time, with a retry, a pause, a cancelled
// attempt, a step that a person does, and a failure that ends what needs it.
func riggerRun(t *testing.T, store e2e.ResourceStore, build opBuild) *operationRig {
	t.Helper()
	start := time.Now().UTC().Truncate(time.Microsecond)
	r := newOperationRig(t, store, start, opPlan(t, start.Add(7*24*time.Hour),
		"c01 dns", "c02 zone", "c03 zone", "c04 person", "c05 dns c01", "c06 zone c05", "c07 dns c01", "c08 zone c02", "c09 dns c08", "c10 dns c09",
		"c11 dns c10", "c12 dns c11", "c13 zone c12", "c14 dns c13", "c15 dns c04", "c16 dns c15", "c17 zone c03", "c18 dns c17", "c19 dns c06", "c20 zone c19"), policyDispatch)
	r.deploy(build)
	r.ref = r.begin("Item")
	r.lookNow()
	r.is(OperationRunning, "c01", "c02", "c03", "c04")
	r.works()
	r.intervene("c07", OperationPauseChild)
	r.fails("c02", true)                     // and a second attempt passes
	r.intervene("c03", OperationCancelChild) // it is told to stop, and c17 and c18 never start
	r.finish("c01", g02Result)
	r.lookNow()
	r.lookNow()
	r.works()
	r.intervene("c07", OperationResumeChild)
	r.clock.Jump(70 * time.Hour) // the person takes their time
	r.finish("c04", g02Result)
	r.finishAll()
	if r.child("c02").Attempt != 2 || r.child("c03").Status != OperationCancelled || r.child("c17").Attempt != 0 || r.child("c20").Status != OperationSucceeded {
		t.Fatalf("run %+v", r.run())
	}
	return r
}

// TestReplayComparesPolicyRevisions: a finished operation is replayed against
// its history under policy revision 2, which gives each zone another kind. The
// report has exactly the zones that got a command, with both commands. The test
// of the same name in internal/e2e does it on the fixture of v0.223.0.
func TestReplayComparesPolicyRevisions(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := time.Now().UTC().Truncate(time.Microsecond)
		begun := func(t *testing.T, children ...string) *operationRig {
			r := newOperationRig(t, store, start, opPlan(t, start.Add(7*24*time.Hour), children...), policyDispatch)
			r.deploy(policyBuildB)
			r.ref = r.begin("Item")
			r.lookNow()
			return r
		}

		t.Run("of a Rigger plan", func(t *testing.T) {
			r := riggerRun(t, store, policyBuildB)
			got := r.compare(r.Client, OperationPolicyTrial{To: "2"})
			wantDifferences(t, got,
				"c02 start 1: run zone, run zone2",
				"c02 start 2: run zone, run zone2",
				"c03 start 1: run zone, run zone2", // and not its stop, which is the same
				"c06 start 1: run zone, run zone2",
				"c08 start 1: run zone, run zone2",
				"c13 start 1: run zone, run zone2",
				"c20 start 1: run zone, run zone2",
			) // and not c17, a zone that never got a command
			if len(got.Unsupported) != 0 || got.OperationID != "A" || got.Tried.Revision != "2" || r.kindOf(got.Tried.Policy, "c02") != "zone2" {
				t.Errorf("report %+v", got)
			}

			// Both commands are whole, and the recorded one is what was sent.
			d := got.Children[0].Commands[0]
			var sent OperationAction
			for _, a := range startsOf(r) {
				if a.Child.ID == "c02" && a.Child.Attempt == 1 {
					sent = a
				}
			}
			for side, cmds := range map[string][]ComparedCommand{"run zone": d.Recorded, "run zone2": d.Compared} {
				sent.Reason = side
				want, err := json.Marshal(&g02WorkCommand{CommandBase{Namespace: "ns", AggregateID: r.ref.ID}, sent})
				if err != nil {
					t.Fatal(err)
				}
				if len(cmds) != 1 || string(cmds[0].Data) != string(want) || cmds[0].How != replay.CommandRun ||
					cmds[0].Namespace != "ns" || cmds[0].Target != r.ref.ID.String() || !cmds[0].At.Equal(d.At) {
					t.Errorf("%s: %+v\n%s\nwant\n%s", side, cmds, cmds[0].Data, want)
				}
			}
			if d.Version != 1 || d.PolicyRevision != "1" || !d.At.Equal(r.view().StartedAt) {
				t.Errorf("the first difference %+v", d)
			}
			r.rebuilds(OperationPolicyTrial{To: "2"})

			// The captured operation on an empty store gives the same report.
			c, _ := r.replays()
			if replayed := r.compare(c, OperationPolicyTrial{To: "2"}); !reflect.DeepEqual(replayed, got) {
				t.Errorf("on the fixture\n%+v\non the store\n%+v", replayed, got)
			}
			// The frozen policy differs in nothing.
			if same := r.compare(r.Client, OperationPolicyTrial{To: "1"}); len(same.Children) != 0 || same.Actions != got.Actions {
				t.Errorf("revision 1 against itself: %+v", same)
			}
		})

		t.Run("that was migrated on the way", func(t *testing.T) {
			r := begun(t, "first zone", "second zone first")
			r.finish("first", g02Result)
			r.migrated(nil)
			r.finishAll()
			r.rebuilds(OperationPolicyTrial{To: "2"})
			wantDifferences(t, r.compare(r.Client, OperationPolicyTrial{To: "2"}), "first start 1: run zone, run zone2")
			back := r.compare(r.Client, OperationPolicyTrial{To: "1"})
			wantDifferences(t, back, "second start 1: run zone2, run zone")
			if back.Children[0].Commands[0].PolicyRevision != "2" {
				t.Errorf("report %+v", back)
			}
		})

		for name, close := range map[string]OperationClose{
			"cancelled":   {Mode: OperationCloseCancel},
			"waited for":  {Mode: OperationCloseWait, Deadline: start.Add(time.Hour)},
			"handed over": {Mode: OperationCloseTransfer, Owner: "people"},
			"out of time": {},
		} {
			t.Run("that was "+name, func(t *testing.T) {
				r := begun(t, "failed zone", "running zone", "retrying zone", "waiting zone running")
				r.fails("failed", false)
				r.fails("retrying", true)
				if close.Mode != "" {
					r.opts.Close = &close
				} else {
					r.clock.Jump(8 * 24 * time.Hour)
				}
				r.lookNow()
				r.clock.Jump(2 * time.Hour)
				if !r.run().Joined {
					r.lookNow()
				}
				actions, _ := g02Actions(t, r.Client, r.ref)
				if want := map[OperationCloseMode]int{OperationCloseTransfer: 6}[close.Mode]; !r.run().Joined || len(actions) != max(want, 4) {
					t.Fatalf("%d actions, run %+v", len(actions), r.run())
				}
				r.rebuilds(OperationPolicyTrial{To: "2"})
				wantDifferences(t, r.compare(r.Client, OperationPolicyTrial{To: "2"}),
					"failed start 1: run zone, run zone2", "running start 1: run zone, run zone2", "retrying start 1: run zone, run zone2")
			})
		}

		t.Run("one of which the build cannot run", func(t *testing.T) {
			r := begun(t, "first dns", "broken dns", "zone-1 zone first", "never zone broken")
			r.fails("broken", false)
			r.finishAll()
			no := func(policy OperationPolicy, child string) error {
				if r.kindOf(policy.Policy, child) == "zone2" {
					return fmt.Errorf("rigger: %w", UnsupportedChild("no zone2 here"))
				}
				return nil
			}
			got := r.compare(r.Client, OperationPolicyTrial{To: "2", Supports: func(p OperationPolicy, c OperationChild) error { return no(p, c.ID) }})
			wantDifferences(t, got, "zone-1 start 1: run zone, nothing (no zone2 here)")
			if want := []UnsupportedOperationPolicy{{"zone-1", "no zone2 here"}, {"never", "no zone2 here"}}; !slices.Equal(got.Unsupported, want) {
				t.Errorf("unsupported %+v", got.Unsupported)
			}
			build := func(p OperationPolicy, a OperationAction) (Command, error) {
				if err := no(p, a.Child.ID); err != nil {
					return nil, err
				}
				return r.command(p, a)
			}
			wantDifferences(t, r.compare(r.Client, OperationPolicyTrial{To: "2", Build: build}), "zone-1 start 1: run zone, nothing (no zone2 here)")
		})

		t.Run("whatever kind of command it is", func(t *testing.T) {
			r := begun(t, "first dns", "zone-1 zone")
			r.finishAll()
			at := r.view().StartedAt
			// what Build makes up is ignored if it is named
			made := func(p OperationPolicy, a OperationAction) (Command, error) {
				a.OperationID = uuid.NewString()
				return r.command(p, a)
			}
			if got := r.compare(r.Client, OperationPolicyTrial{To: "1", Build: made}); len(got.Children) != 2 {
				t.Errorf("report %+v", got)
			}
			wantDifferences(t, r.compare(r.Client, OperationPolicyTrial{To: "2", Build: made, Ignore: []string{"commands.data.Action.OperationID"}}),
				"zone-1 start 1: run zone, run zone2")

			later := func(p OperationPolicy, a OperationAction) (Command, error) {
				cmd, err := r.command(OperationPolicy{Policy: r.plan.Policy}, a)
				if r.kindOf(p.Policy, a.Child.ID) == "zone2" {
					return After(cmd, 2*time.Hour), err
				}
				return After(cmd, time.Hour), err
			}
			got := r.compare(r.Client, OperationPolicyTrial{To: "2", Build: later})
			if len(got.Children) != 1 || got.Children[0].Child != "zone-1" {
				t.Fatalf("report %+v", got)
			}
			if d := got.Children[0].Commands[0]; d.Compared[0].How != replay.CommandSchedule ||
				!d.Recorded[0].FireAt.Equal(at.Add(time.Hour)) || !d.Compared[0].FireAt.Equal(at.Add(2*time.Hour)) {
				t.Errorf("the timers %+v", d)
			}

			batch := func(p OperationPolicy, a OperationAction) (Command, error) {
				cmd, err := r.command(OperationPolicy{Policy: r.plan.Policy}, a)
				if r.kindOf(p.Policy, a.Child.ID) == "zone2" {
					return AsBatch(cmd, cmd), err
				}
				return AsBatch(cmd), err
			}
			got = r.compare(r.Client, OperationPolicyTrial{To: "2", Build: batch})
			if len(got.Children) != 1 || len(got.Children[0].Commands[0].Recorded) != 1 || len(got.Children[0].Commands[0].Compared) != 2 {
				t.Errorf("report %+v", got)
			}
		})

		t.Run("or says why it cannot", func(t *testing.T) {
			r := begun(t, "first dns", "zone-1 zone first")
			broken := errors.New("no such script")
			fails := func(why string, target error, id string, trial OperationPolicyTrial) {
				t.Helper()
				got, err := r.CompareOperationPolicy(t.Context(), r.ref, id, trial)
				if err == nil || !strings.Contains(err.Error(), why) || (target != nil && !errors.Is(err, target)) || !reflect.DeepEqual(got, OperationPolicyComparison{}) {
					t.Errorf("got %+v, %v, want %q", got, err, why)
				}
			}
			fails("has not finished", nil, "A", OperationPolicyTrial{To: "2", Build: r.command})
			r.finishAll()
			fails("a command builder", nil, "A", OperationPolicyTrial{To: "2"})
			fails("a policy revision", nil, "A", OperationPolicyTrial{Build: r.command})
			fails("plan is missing", ErrOperationNotFrozen, "B", OperationPolicyTrial{To: "2", Build: r.command})
			fails("no migration of Item", ErrOperationMigrationRefused, "A", OperationPolicyTrial{To: "3", Build: r.command})
			fails("no such script", broken, "A", OperationPolicyTrial{To: "2", Build: r.command, Supports: func(OperationPolicy, OperationChild) error { return broken }})
			for _, revision := range []string{"1", "2"} {
				fails(fmt.Sprintf(`start of attempt 1 of child "first" under policy revision %q`, revision), broken, "A", OperationPolicyTrial{To: "2",
					Build: func(p OperationPolicy, a OperationAction) (Command, error) {
						if p.Revision == revision {
							return nil, broken
						}
						return r.command(p, a)
					}})
			}
			fails("needs a command", nil, "A", OperationPolicyTrial{To: "2", Build: func(OperationPolicy, OperationAction) (Command, error) { return nil, nil }})
			fails("unsupported type", nil, "A", OperationPolicyTrial{To: "2", Build: func(OperationPolicy, OperationAction) (Command, error) { return &unencodable{}, nil }})
			// a run from before history: only its last state is known
			w05Exec(t, r.Client, `DELETE FROM loom_operation_history WHERE aggregate_id=$1`, r.ref.ID)
			if err := r.migrateOperationHistory(t.Context()); err != nil {
				t.Fatal(err)
			}
			fails("were not recorded", ErrOperationHistoryGap, "A", OperationPolicyTrial{To: "2", Build: r.command})
		})
	})
}

type unencodable struct {
	CommandBase
	Do func()
}

func (*unencodable) LoomCommand() string { return "Unencodable" }

// TestReplayComparisonDispatchesNothing: the steps of the operation submit,
// notify and deploy, and the fakes behind them count. A comparison under a
// policy that changes all three calls none of them, on the service's own client
// and on that of a replay, and leaves nothing behind that would.
func TestReplayComparisonDispatchesNothing(t *testing.T) {
	changed := OperationMigration{Aggregate: "Item", From: "1", To: "2", Migrate: func(_ OperationPlan, policy OperationPolicy) (json.RawMessage, error) {
		return json.RawMessage(strings.ReplaceAll(string(policy.Policy), `",`, `-2",`)), nil
	}}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := time.Now().UTC().Truncate(time.Microsecond)
		r := newOperationRig(t, store, start, opPlan(t, start.Add(7*24*time.Hour), "a submit", "b notify a", "c deploy b", "z submit"), policyDispatch)
		r.deploy(opBuild{migrations: []OperationMigration{changed}})
		r.ref = r.begin("Item")
		r.lookNow()
		r.fails("z", true)
		r.finishAll()
		live := map[string]int{"run submit": 3, "run notify": 1, "run deploy": 1}
		if !maps.Equal(r.calls, live) {
			t.Fatalf("the fakes counted %v in the live run, want %v", r.calls, live)
		}

		stored := func() string {
			raw, err := json.Marshal(r.fixture()) // events, timers, batches, effects, outbox, runs and history
			if err != nil {
				t.Fatal(err)
			}
			return string(raw)
		}
		before := stored()
		check := func(c *Client) {
			t.Helper()
			wantDifferences(t, r.compare(c, OperationPolicyTrial{To: "2"}), "a start 1: run submit, run submit-2", "b start 1: run notify, run notify-2", "c start 1: run deploy, run deploy-2")
		}
		check(r.Client)
		if after := stored(); after != before {
			t.Errorf("the comparison changed the store from\n%s\nto\n%s", before, after)
		}
		// Whatever was dispatched after all would run now.
		r.lookNow()
		r.works()
		r.fires()
		r.ranOnce()

		c, driver := r.replays()
		check(c)
		if err := driver.Run(t.Context(), 10*time.Minute); err != nil {
			t.Fatal(err)
		}
		rec, err := driver.Record(t.Context())
		if err != nil || len(rec.Commands) != 0 || len(rec.Refused) != 0 || len(rec.Failures) != 0 {
			t.Errorf("the replay dispatched %+v, asked for %+v and failed with %+v, %v", rec.Commands, rec.Refused, rec.Failures, err)
		}
		if !maps.Equal(r.calls, live) {
			t.Errorf("the fakes counted %v, and %v before the comparison", r.calls, live)
		}
	})
}

// overwrite puts another text of the same length into the bytes it was given,
// as product code may that works in place.
func overwrite(raw []byte, old, new string) {
	copy(raw, bytes.ReplaceAll(raw, []byte(old), []byte(new)))
}

// TestCompareSeesAnInPlaceMigration: the product's functions change the policy,
// the child and the finish that they are given. A comparison still has every
// difference, and a migration and a look record what they would have without.
func TestCompareSeesAnInPlaceMigration(t *testing.T) {
	inPlace := OperationMigration{Aggregate: "Item", From: "1", To: "2", Migrate: func(plan OperationPlan, policy OperationPolicy) (json.RawMessage, error) {
		overwrite(plan.Policy, "zone", "lost")
		overwrite(policy.Policy, "zone", "area")
		return policy.Policy, nil
	}}
	build := opBuild{kinds: strings.Fields(opKindsBuild + " area"), policies: []string{"2"}, migrations: []OperationMigration{inPlace}}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := time.Now().UTC().Truncate(time.Microsecond)
		begun := func(t *testing.T, b opBuild, children ...string) *operationRig {
			r := newOperationRig(t, store, start, opPlan(t, start.Add(7*24*time.Hour), children...), policyDispatch)
			r.deploy(b)
			r.ref = r.begin("Item")
			r.lookNow()
			return r
		}
		want := []string{"a start 1: run zone, run area", "b start 1: run zone, run area"}

		t.Run("the migration", func(t *testing.T) {
			r := begun(t, build, "a zone", "b zone a", "c dns b")
			r.finishAll()
			got := r.compare(r.Client, OperationPolicyTrial{To: "2"})
			wantDifferences(t, got, want...)
			if r.kindOf(got.Tried.Policy, "a") != "area" {
				t.Errorf("tried %s", got.Tried.Policy)
			}
			r.planIsFrozen()
		})

		t.Run("the command builder", func(t *testing.T) {
			r := begun(t, build, "a zone", "b zone a", "c dns b")
			r.fails("a", true)
			r.finishAll()
			got := r.compare(r.Client, OperationPolicyTrial{To: "2", Build: func(policy OperationPolicy, a OperationAction) (Command, error) {
				cmd, err := r.command(policy, a)
				overwrite(policy.Policy, "zone", "lost")
				overwrite(policy.Policy, "area", "lost")
				return cmd, err
			}})
			wantDifferences(t, got, want[0], "a start 2: run zone, run area", want[1])
			if r.kindOf(got.Tried.Policy, "a") != "area" {
				t.Errorf("tried %s", got.Tried.Policy)
			}
		})

		t.Run("the question what is supported", func(t *testing.T) {
			r := begun(t, build, "a zone", "b zone a", "c dns b")
			r.finishAll()
			got := r.compare(r.Client, OperationPolicyTrial{To: "2", Supports: func(policy OperationPolicy, child OperationChild) error {
				if r.kindOf(policy.Policy, child.ID) == "lost" {
					return UnsupportedChild("lost")
				}
				overwrite(policy.Policy, "area", "lost")
				return nil
			}})
			wantDifferences(t, got, want...)
			if r.kindOf(got.Tried.Policy, "a") != "area" {
				t.Errorf("tried %s", got.Tried.Policy)
			}
		})

		t.Run("a finish, by the command builder", func(t *testing.T) {
			r := begun(t, build, "a zone", "b dns")
			r.fails("a", true)
			r.opts.Close = &OperationClose{Mode: OperationCloseTransfer, Owner: "people"} // before the second attempt
			r.lookNow()
			seen := 0
			got := r.compare(r.Client, OperationPolicyTrial{To: "1", Build: func(policy OperationPolicy, a OperationAction) (Command, error) {
				if a.Child.Finish != nil && a.Child.Finish.Failure != nil {
					seen++
					a.Child.Finish.Failure.Code += "+"
				}
				return r.command(policy, a)
			}})
			if wantDifferences(t, got); seen == 0 {
				t.Error("no action had a finish")
			}
		})

		t.Run("a migration of the operation", func(t *testing.T) {
			r := begun(t, build, "a zone", "b zone a", "c dns b")
			var twice bool
			dry, err := r.migrate(func(req *OperationMigrationRequest) { req.DryRun = true })
			if err != nil {
				t.Fatal(err)
			}
			for _, supports := range []func(OperationPolicy, OperationChild) error{nil, func(policy OperationPolicy, child OperationChild) error {
				twice = twice || r.kindOf(policy.Policy, child.ID) == "lost"
				overwrite(policy.Policy, "area", "lost")
				return nil
			}} {
				again, err := r.migrate(func(req *OperationMigrationRequest) { req.DryRun, req.Supports = true, supports })
				if again.At = dry.At; err != nil || !reflect.DeepEqual(again, dry) {
					t.Errorf("a dry run says\n%+v, %v\nand said\n%+v", again, err, dry)
				}
			}
			if twice {
				t.Error("one child's question changed the policy of the next")
			}
			got := r.migrated(nil)
			if got.FromDigest == got.ToDigest || got.FromDigest != dry.FromDigest || got.ToDigest != dry.ToDigest || r.kindOf(got.Policy, "a") != "area" {
				t.Errorf("migrated %+v, the dry run said %+v", got, dry)
			}
			if records := r.records(); len(records) != 1 || !reflect.DeepEqual(records[0], got) {
				t.Errorf("records %+v, want %+v", records, got)
			}
			r.planIsFrozen()
			r.finishAll()
			wantDifferences(t, r.compare(r.Client, OperationPolicyTrial{To: "1"}), "b start 1: run area, run zone")
		})
	})
}
