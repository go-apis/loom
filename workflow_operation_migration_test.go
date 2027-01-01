package loom

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// policyV1ToV2 gives each zone the kind zone2.
var policyV1ToV2 = OperationMigration{Aggregate: "Item", From: "1", To: "2", Migrate: func(plan OperationPlan, policy OperationPolicy) (json.RawMessage, error) {
	if plan.PolicyRevision != "1" || policy.Revision != "1" {
		return nil, fmt.Errorf("asked to move revision %q of a plan of %q", policy.Revision, plan.PolicyRevision)
	}
	kinds := map[string]string{}
	if err := json.Unmarshal(policy.Policy, &kinds); err != nil {
		return nil, err
	}
	for id, kind := range kinds {
		if kind == "zone" {
			kinds[id] = "zone2"
		}
	}
	// What it does to its arguments is lost.
	plan.Groups[0].Children[0].ID, plan.Policy = "other", nil
	return json.MarshalIndent(kinds, "", "  ")
}}

var (
	policyDispatch = OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 4, MaxAttempts: 3, Owner: "build-ops"}}
	policyBuildA   = opBuild{kinds: strings.Fields(opKindsBuild)}
	policyBuildB   = opBuild{kinds: strings.Fields(opKindsBuild + " zone2"), policies: []string{"2"}, migrations: []OperationMigration{policyV1ToV2}}
)

// migrate asks for a migration of the run as it is, as ann.
func (r *operationRig) migrate(change func(*OperationMigrationRequest)) (OperationMigrationResult, error) {
	r.t.Helper()
	req := OperationMigrationRequest{From: "1", To: "2", Reason: "script format 2", ExpectedVersion: r.run().Version}
	if change != nil {
		change(&req)
	}
	return r.MigrateOperation(WithMeta(r.t.Context(), Metadata{Actor: "ann"}), r.ref, "A", req)
}

func (r *operationRig) migrated(change func(*OperationMigrationRequest)) OperationMigrationRecord {
	r.t.Helper()
	got, err := r.migrate(change)
	if err != nil {
		r.t.Fatal(err)
	}
	return got.OperationMigrationRecord
}

func toFrozen(req *OperationMigrationRequest) {
	req.From, req.To, req.Reason = "2", "1", "build B is withdrawn"
}

func (r *operationRig) records() []OperationMigrationRecord {
	r.t.Helper()
	records, err := r.OperationMigrations(r.t.Context(), r.ref, "A", 0, 100)
	if err != nil {
		r.t.Fatal(err)
	}
	return records
}

func (r *operationRig) planBytes() []byte {
	r.t.Helper()
	raw, err := r.readOperationPlan(r.t.Context(), r.db, r.ref.Aggregate, r.ref.Namespace, r.ref.ID, "A")
	if err != nil {
		r.t.Fatal(err)
	}
	return raw
}

// planIsFrozen checks that the stored plan has the bytes that were frozen.
func (r *operationRig) planIsFrozen() {
	r.t.Helper()
	want, err := encodeOperationPlan(r.plan)
	if err != nil {
		r.t.Fatal(err)
	}
	if got := r.planBytes(); !bytes.Equal(got, want) {
		r.t.Errorf("the frozen plan is\n%s\nand was\n%s", got, want)
	}
}

// stored is everything that a migration could change.
func (r *operationRig) stored() string {
	r.t.Helper()
	var out bytes.Buffer
	for _, q := range []string{
		`SELECT CAST(revision AS text) || ' ' || coalesce(policy_revision, 'null'), state FROM loom_operation_runs WHERE aggregate_id=$1`,
		`SELECT coalesce(CAST(definition_version AS text), 'null'), plan FROM loom_operation_plans WHERE aggregate_id=$1`,
		`SELECT CAST(revision AS text), delta FROM loom_operation_history WHERE aggregate_id=$1 ORDER BY revision`,
		`SELECT CAST(revision AS text) || ' ' || actor || ' ' || reason, policy FROM loom_operation_migrations WHERE aggregate_id=$1 ORDER BY revision`,
		`SELECT CAST(wake_version AS text) || ' ' || CAST(next_look AS text), NULL FROM loom_loop_due WHERE aggregate_id=$1`,
	} {
		rows, err := r.db.Query(r.t.Context(), q, r.ref.ID)
		if err != nil {
			r.t.Fatal(err)
		}
		if _, err := collectRows(rows, func(row ScanRow) (struct{}, error) {
			var a string
			var b []byte
			err := row.Scan(&a, &b)
			fmt.Fprintf(&out, "%s %s\n", a, b)
			return struct{}{}, err
		}); err != nil {
			r.t.Fatal(err)
		}
	}
	return out.String()
}

// refused checks that a request is refused with a reason, and changes nothing.
func (r *operationRig) refused(why string, change func(*OperationMigrationRequest)) error {
	r.t.Helper()
	before := r.stored()
	_, err := r.migrate(change)
	r.wantRefused(err, why, before)
	return err
}

func (r *operationRig) wantRefused(err error, why, before string) {
	r.t.Helper()
	if !errors.Is(err, ErrOperationMigrationRefused) || !strings.Contains(err.Error(), why) {
		r.t.Errorf("got %v, want a refusal with %q", err, why)
	}
	if after := r.stored(); after != before {
		r.t.Errorf("a refusal (%s) changed\n%s\nto\n%s", why, before, after)
	}
}

func policyDigest(policy []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(policy)) }

func startsOf(r *operationRig) (all []OperationAction) {
	r.t.Helper()
	actions, _ := g02Actions(r.t, r.Client, r.ref)
	for _, a := range actions {
		if a.Kind == OperationStartAttempt {
			all = append(all, a)
		}
	}
	return all
}

// TestWorkflowVersionPolicyMigrationIsRecorded is Rigger's third case.
func TestWorkflowVersionPolicyMigrationIsRecorded(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := time.Now().UTC().Truncate(time.Microsecond)
		begun := func(t *testing.T, build opBuild, children ...string) *operationRig {
			r := newOperationRig(t, store, start, opPlan(t, start.Add(7*24*time.Hour), children...), policyDispatch)
			r.deploy(build)
			r.ref = r.begin("Item")
			r.lookNow()
			return r
		}

		t.Run("next to the plan", func(t *testing.T) {
			r := begun(t, policyBuildA, "running dns", "first dns", "zone-1 zone first", "last zone zone-1 running")
			r.finish("first", g02Result)
			r.deploy(policyBuildB)
			frozen, before := r.planBytes(), r.run()

			want := json.RawMessage(`{"first":"dns","last":"zone2","running":"dns","zone-1":"zone2"}`)
			was := r.stored()
			dry, err := r.migrate(func(req *OperationMigrationRequest) {
				req.DryRun = true
				req.Supports = func(policy OperationPolicy, child OperationChild) error {
					if policy.Revision != "2" || !bytes.Equal(policy.Policy, want) || child.ID == "other" {
						t.Errorf("asked about %+v %s", policy, child.ID)
					}
					if r.kindOf(policy.Policy, child.ID) == "zone2" {
						return UnsupportedChild("no zone2 here")
					}
					return nil
				}
			})
			if err != nil || !bytes.Equal(dry.Policy, want) || dry.Version != 0 || dry.ToDigest != policyDigest(want) ||
				!slices.Equal(dry.Unsupported, []UnsupportedOperationPolicy{{"zone-1", "no zone2 here"}, {"last", "no zone2 here"}}) {
				t.Errorf("dry run %+v, %v", dry, err)
			}
			if got := r.stored(); got != was {
				t.Errorf("a dry run changed\n%s\nto\n%s", was, got)
			}

			r.clock.Jump(time.Second)
			at := r.clock.Now()
			got := r.migrated(nil)
			record := OperationMigrationRecord{From: "1", To: "2", FromDigest: policyDigest(r.plan.Policy), ToDigest: policyDigest(want), Policy: want,
				Actor: "ann", Reason: "script format 2", Version: before.Version + 1, Release: 2, At: at}
			if !reflect.DeepEqual(got, record) {
				t.Errorf("answered %+v, want %+v", got, record)
			}
			if stored := r.records(); !reflect.DeepEqual(stored, []OperationMigrationRecord{record}) {
				t.Errorf("stored %+v, want %+v", stored, record)
			}

			// The plan is what it was, and so is every child.
			if now := r.planBytes(); !bytes.Equal(now, frozen) {
				t.Errorf("the frozen plan changed from\n%s\nto\n%s", frozen, now)
			}
			if plan, _, err := r.OperationPlan(t.Context(), "Item", "ns", r.ref.ID, "A"); err != nil || plan.PolicyRevision != "1" || !bytes.Equal(plan.Policy, r.plan.Policy) {
				t.Errorf("plan %+v, %v", plan, err)
			}
			after := r.run()
			if !reflect.DeepEqual(after.OperationRun, before.OperationRun) || after.PolicyRevision != "2" || after.Version != before.Version+1 {
				t.Errorf("run %+v, was %+v", after, before)
			}
			if v := r.view(); v.PolicyRevision != "2" || v.Revision != after.Version || v.Hold != nil {
				t.Errorf("view %+v", v)
			}
			if d := r.due(r.ref); d.NextLook.After(at) {
				t.Errorf("the parent was not woken: next look %s at %s", d.NextLook, at)
			}
			// the same request again is about a run that is gone
			err = r.refused("version changed", func(req *OperationMigrationRequest) { req.ExpectedVersion = before.Version })
			if !errors.Is(err, ErrOperationVersionConflict) {
				t.Errorf("got %v", err)
			}

			// The attempt that runs keeps the revision that it began with.
			r.lookNow()
			if a, b := r.child("running"), r.child("zone-1"); a.Attempt != 1 || a.PolicyRevision != "" || b.Status != OperationRunning || b.PolicyRevision != "2" {
				t.Errorf("running %+v, zone-1 %+v", a, b)
			}
			r.finish("running", g02Result)
			r.finish("zone-1", g02Result)
			r.lookNow()
			r.finish("last", g02Result)
			r.lookNow()
			r.works()
			r.ranOnce()
			var starts []string
			for _, a := range startsOf(r) {
				starts = append(starts, fmt.Sprintf("%s %s at %q", a.Reason, a.Child.ID, a.Child.PolicyRevision))
			}
			if want := []string{`run dns running at ""`, `run dns first at ""`, `run zone2 zone-1 at "2"`, `run zone2 last at "2"`}; !slices.Equal(starts, want) {
				t.Errorf("starts %v, want %v", starts, want)
			}
			v := r.view()
			if c := v.Groups[0].Children; !v.Joined || c[0].Attempts[0].PolicyRevision != "" || c[2].Attempts[0].PolicyRevision != "2" {
				t.Errorf("view at the end %+v", v)
			}
			r.refused("has ended", func(req *OperationMigrationRequest) { req.From, req.To = "2", "1" })
			if now := r.planBytes(); !bytes.Equal(now, frozen) || len(r.records()) != 1 {
				t.Errorf("at the end: plan %s, records %+v", now, r.records())
			}
		})

		t.Run("or refused", func(t *testing.T) {
			build := policyBuildB
			broken := errors.New("no such script")
			answers := func(to, policy string, err error) OperationMigration {
				return OperationMigration{Aggregate: "Item", From: "1", To: to, Migrate: func(OperationPlan, OperationPolicy) (json.RawMessage, error) {
					return json.RawMessage(policy), err
				}}
			}
			build.migrations = []OperationMigration{policyV1ToV2, answers("fails", `{}`, broken), answers("null", ` null `, nil), answers("text", `{`, nil), answers("none", ``, nil)}
			r := begun(t, build, "first dns", "zone-1 zone first")
			for _, dry := range []bool{false, true} {
				for name, change := range map[string]func(*OperationMigrationRequest){
					"needs a reason":                          func(req *OperationMigrationRequest) { req.Reason = " " },
					"version changed":                         func(req *OperationMigrationRequest) { req.ExpectedVersion++ },
					"the run's version":                       func(req *OperationMigrationRequest) { req.ExpectedVersion = 0 },
					"two different policy revisions":          func(req *OperationMigrationRequest) { req.To = "1" },
					`uses policy revision "1", not "2"`:       toFrozen,
					`no migration of Item from policy`:        func(req *OperationMigrationRequest) { req.To = "3" },
					broken.Error():                            func(req *OperationMigrationRequest) { req.To = "fails" },
					`revision "null" is not non-null JSON`:    func(req *OperationMigrationRequest) { req.To = "null" },
					`revision "text" is not non-null JSON`:    func(req *OperationMigrationRequest) { req.To = "text" },
					`the policy at revision "none" is not no`: func(req *OperationMigrationRequest) { req.To = "none" },
				} {
					r.refused(name, func(req *OperationMigrationRequest) { req.DryRun = dry; change(req) })
				}
				before := r.stored()
				for _, actor := range []string{"", " "} {
					_, err := r.MigrateOperation(WithMeta(t.Context(), Metadata{Actor: actor}), r.ref, "A",
						OperationMigrationRequest{From: "1", To: "2", Reason: "script format 2", ExpectedVersion: r.run().Version, DryRun: dry})
					r.wantRefused(err, "needs an actor", before)
				}
				_, err := r.MigrateOperation(WithMeta(t.Context(), Metadata{Actor: "ann"}), r.ref, "B",
					OperationMigrationRequest{From: "1", To: "2", Reason: "script format 2", ExpectedVersion: 1, DryRun: dry})
				r.wantRefused(err, "plan is missing", before)
			}
			// A build without the function, and a run that is closing.
			r.deploy(policyBuildA)
			r.refused("this build has no migration", nil)
			r.deploy(build)
			r.opts.Close = &OperationClose{Mode: OperationCloseWait, Deadline: start.Add(24 * time.Hour)}
			r.lookNow()
			if run := r.run(); run.Close == nil || run.Joined {
				t.Fatalf("run %+v", run)
			}
			r.refused("is closing", nil)
			if len(r.records()) != 0 {
				t.Errorf("records %+v", r.records())
			}
		})

		t.Run("and ends the hold of a child that the build could not run", func(t *testing.T) {
			build := policyBuildB
			build.kinds = []string{"dns", "zone2"}
			r := begun(t, build, "first dns", "zone-1 zone")
			r.heldFor("zone-1", "zone", r.view().Hold.Since.Add(LoopParkFor))
			r.migrated(nil)
			if r.view().Hold == nil {
				t.Error("the migration ended the hold, and not the look")
			}
			r.lookNow()
			if h := r.view().Hold; h != nil {
				t.Errorf("held: %+v", h)
			}
			r.is(OperationRunning, "first", "zone-1")
		})

		t.Run("and an older Loom's write keeps it", func(t *testing.T) {
			r := begun(t, policyBuildB, "first dns", "zone-1 zone first")
			r.migrated(nil)
			// it writes the state without the fields that it does not know
			w05Exec(t, r.Client, `UPDATE loom_operation_runs SET state=$1 WHERE aggregate_id=$2`,
				bytes.ReplaceAll(r.state(), []byte(`,"policy_revision":"2"`), nil), r.ref.ID)
			if run, v := r.run(), r.view(); run.PolicyRevision != "2" || v.PolicyRevision != "2" {
				t.Errorf("run %+v, view %+v", run, v)
			}
			r.finish("first", g02Result)
			r.lookNow()
			if c := r.child("zone-1"); c.PolicyRevision != "2" {
				t.Errorf("zone-1 %+v", c)
			}
		})
	})

	t.Run("a registration", func(t *testing.T) {
		do := policyV1ToV2.Migrate
		for why, migrations := range map[string][]OperationMigration{
			"no such aggregate": {{Aggregate: "Itme", From: "1", To: "2", Migrate: do}},
			"needs two":         {{Aggregate: "Item", From: "1", To: "1", Migrate: do}},
			"and a function":    {{Aggregate: "Item", From: "1", To: "2"}},
			"registered twice":  {policyV1ToV2, policyV1ToV2},
		} {
			_, err := New(Config{SQLitePath: t.TempDir() + "/x.db", OperationMigrations: migrations,
				Registry: &Registry{Service: "workflow", Aggregates: []*AggregateDef{{Name: "Item"}}}})
			if err == nil || !strings.Contains(err.Error(), why) {
				t.Errorf("got %v, want %q", err, why)
			}
		}
	})
}

func (r *operationRig) state() []byte {
	r.t.Helper()
	_, _, raw, err := r.readOperationRun(r.t.Context(), r.db, r.ref, "A")
	if err != nil {
		r.t.Fatal(err)
	}
	return raw
}

// TestWorkflowVersionPolicyMigrationRacesALook: whichever commits first, no
// command follows from the policy that was replaced.
func TestWorkflowVersionPolicyMigrationRacesALook(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := time.Now().UTC().Truncate(time.Microsecond)
		ready := func(t *testing.T) *operationRig {
			r := newOperationRig(t, store, start, opPlan(t, start.Add(7*24*time.Hour), "first dns", "zone-1 zone first"), policyDispatch)
			r.deploy(policyBuildB)
			r.ref = r.begin("Item")
			r.lookNow()
			r.finish("first", g02Result)
			return r
		}
		// lost checks that the look which decided by revision 1 left nothing,
		// and that the next one decides by revision 2.
		lost := func(t *testing.T, r *operationRig) {
			t.Helper()
			if run := r.run(); run.PolicyRevision != "2" || len(startsOf(r)) != 1 || !slices.Equal(g02Status(run.OperationRun, OperationQueued), []string{"zone-1"}) {
				t.Fatalf("the look that lost committed: %+v, %v", run, r.actions())
			}
			r.lookNow()
			if starts := startsOf(r); len(starts) != 2 || starts[1].Reason != "run zone2" || starts[1].Child.PolicyRevision != "2" || starts[1].Child.Attempt != 1 {
				t.Errorf("starts %+v", starts)
			}
			if records := r.records(); len(records) != 1 {
				t.Errorf("records %+v", records)
			}
			r.works()
			if r.runs["zone-1/1"] != 1 {
				t.Errorf("runs %v", r.runs)
			}
		}

		t.Run("that has decided", func(t *testing.T) {
			r := ready(t)
			r.advanced = func() {
				r.advanced = nil
				if !slices.Equal(g02Status(r.turn.Run, OperationRunning), []string{"zone-1"}) {
					t.Errorf("the turn starts nothing: %+v", r.turn)
				}
				r.migrated(nil)
			}
			r.lookNow()
			lost(t, r)
		})

		t.Run("that has only read the policy", func(t *testing.T) {
			r := ready(t)
			r.loaded = func() { r.loaded = nil; r.migrated(nil) }
			r.lookNow()
			lost(t, r)
		})

		t.Run("that commits first", func(t *testing.T) {
			r := ready(t)
			reviewed := r.run().Version
			r.lookNow()
			err := r.refused("version changed", func(req *OperationMigrationRequest) { req.ExpectedVersion = reviewed })
			if !errors.Is(err, ErrOperationVersionConflict) {
				t.Errorf("got %v", err)
			}
			if starts := startsOf(r); len(starts) != 2 || starts[1].Reason != "run zone" {
				t.Errorf("starts %+v", starts)
			}
		})

		t.Run("that commits while the function runs", func(t *testing.T) {
			r := ready(t)
			build := policyBuildB
			looks := policyV1ToV2
			looks.Migrate = func(plan OperationPlan, policy OperationPolicy) (json.RawMessage, error) {
				r.lookNow()
				return policyV1ToV2.Migrate(plan, policy)
			}
			build.migrations = []OperationMigration{looks}
			r.deploy(build)
			if _, err := r.migrate(nil); !errors.Is(err, ErrOperationMigrationRefused) || !errors.Is(err, ErrOperationVersionConflict) {
				t.Errorf("got %v", err)
			}
			if run := r.run(); run.PolicyRevision != "" || len(r.records()) != 0 || !slices.Equal(g02Status(run.OperationRun, OperationRunning), []string{"zone-1"}) {
				t.Errorf("run %+v, records %+v", run, r.records())
			}
		})

		t.Run("and another migration", func(t *testing.T) {
			r := ready(t)
			ctx := WithMeta(t.Context(), Metadata{Actor: "ann"})
			req := OperationMigrationRequest{From: "1", To: "2", Reason: "script format 2", ExpectedVersion: r.run().Version}
			errs := make(chan error, 4)
			for range cap(errs) {
				go func(ctx context.Context) { _, err := r.MigrateOperation(ctx, r.ref, "A", req); errs <- err }(ctx)
			}
			won := 0
			for range cap(errs) {
				if err := <-errs; err == nil {
					won++
				} else if !errors.Is(err, ErrOperationVersionConflict) {
					t.Errorf("got %v", err)
				}
			}
			if won != 1 || len(r.records()) != 1 || r.run().Version != req.ExpectedVersion+1 {
				t.Errorf("%d won, records %+v", won, r.records())
			}
		})
	})
}

// TestWorkflowVersionOperationRollback is Rigger's fourth case, without a
// migration: A, then B, then A, and a control that ran only A.
func TestWorkflowVersionOperationRollback(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := time.Now().UTC().Truncate(time.Microsecond)
		plan := opPlan(t, start.Add(7*24*time.Hour), "long person", "c1 dns", "c2 dns c1", "c3 zone c1", "c4 dns c2", "c5 zone c4 c3", "c6 dns long c5")
		plan.Groups[0].Children[0].Deadline = start.Add(80 * time.Hour)
		play := func(t *testing.T, deploys bool) *operationRig {
			r := newOperationRig(t, store, start, plan, policyDispatch)
			to := func(b opBuild) {
				if deploys {
					r.deploy(b)
				}
			}
			r.deploy(policyBuildA)
			r.ref = r.begin("Item")
			r.lookNow()
			r.works()
			r.is(OperationRunning, "long", "c1")

			to(policyBuildB) // it could migrate, and nobody asks it to
			r.finish("c1", g02Result)
			r.lookNow()
			r.is(OperationRunning, "long", "c2", "c3")
			r.finish("c3", OperationFinish{Failure: &WorkflowFailure{Class: FailureInfrastructure, Code: "lost", Remedy: "again", RetryAt: r.clock.Now().Add(90 * time.Second)}})
			r.intervene("c5", OperationPauseChild)
			r.lookNow()

			to(policyBuildA) // c2 began under B, long under the first A, and c3 waits to be retried
			r.works()
			r.finish("c2", g02Result)
			for range 3 { // whichever build it reaches, one finish counts
				g02Report(t, r.Client, r.ref, "c2", 1, g02Result, false, nil)
				g02Report(t, r.Client, r.ref, "c1", 1, g02Result, false, nil)
			}
			r.lookNow()
			r.is(OperationRunning, "long", "c3", "c4")
			r.works()
			r.finish("long", g02Result)
			g02Report(t, r.Client, r.ref, "long", 1, g02Result, false, nil)
			r.finish("c3", g02Result)
			r.finish("c4", g02Result)
			r.lookNow()
			r.is(OperationQueued, "c5", "c6")
			r.intervene("c5", OperationResumeChild)
			for _, id := range []string{"c5", "c6"} {
				r.lookNow()
				r.works()
				r.finish(id, g02Result)
			}
			r.lookNow()
			r.ranOnce()
			return r
		}
		control, back := play(t, false), play(t, true)

		got, joins := g02Actions(t, back.Client, back.ref)
		want, once := g02Actions(t, control.Client, control.ref)
		if len(want) != 8 || joins != once || !reflect.DeepEqual(got, want) {
			t.Errorf("%d joins, commands\n%+v\nwant\n%+v", joins, got, want)
		}
		if got, want := back.run(), control.run(); !want.Joined || !reflect.DeepEqual(got, want) {
			t.Errorf("run %+v, want %+v", got, want)
		}
		if !bytes.Equal(back.state(), control.state()) {
			t.Errorf("state %s, want %s", back.state(), control.state())
		}
		if got, want := back.view(), control.view(); !reflect.DeepEqual(got, want) || got.Verdict != OperationPassed || got.PolicyRevision != "1" {
			t.Errorf("view %+v, want %+v", got, want)
		}
		if n := len(back.records()); n != 0 {
			t.Errorf("%d migrations", n)
		}
	})
}

// TestWorkflowVersionRollbackAfterPolicyMigration is Rigger's fourth case with a
// migration: A holds the operation, until B is back or the policy is.
func TestWorkflowVersionRollbackAfterPolicyMigration(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := time.Now().UTC().Truncate(time.Microsecond)
		plan := opPlan(t, start.Add(7*24*time.Hour), "old dns", "c1 dns", "zone-1 zone c1", "zone-2 zone zone-1", "zone-3 zone zone-2 old")
		plan.Groups[0].Children[2].Deadline = start.Add(20 * time.Hour)

		// play runs the plan on A, or on B with a migration. Either way old
		// began under revision 1, and zone-1 runs at the end.
		play := func(t *testing.T, migrates bool) *operationRig {
			r := newOperationRig(t, store, start, plan, policyDispatch)
			r.deploy(policyBuildA)
			r.ref = r.begin("Item")
			r.lookNow()
			r.works()
			if migrates {
				r.deploy(policyBuildB)
				r.migrated(nil)
			}
			r.finish("c1", g02Result)
			r.lookNow()
			r.works()
			r.is(OperationRunning, "old", "zone-1")
			return r
		}
		// end finishes what runs until the operation joins.
		end := func(r *operationRig) {
			r.t.Helper()
			for range 5 {
				r.lookNow()
				r.works()
				for _, id := range g02Status(r.run().OperationRun, OperationRunning) {
					r.finish(id, g02Result)
				}
			}
			r.ranOnce()
			r.planIsFrozen()
			if v := r.view(); !v.Joined || v.Verdict != OperationPassed || v.Hold != nil {
				r.t.Errorf("at the end: %+v", v)
			}
		}
		// back is the rollback to A after the migration.
		back := func(t *testing.T) *operationRig {
			r := play(t, true)
			r.planIsFrozen()
			before, actions := r.run(), r.actions()
			r.deploy(policyBuildA)
			for range 2 {
				r.lookNow()
				h := r.view().Hold
				if h == nil || h.Code != "policy_revision" || h.Child != "" || h.Owner != "build-ops" || h.Release != 3 ||
					h.Reason != `this build does not read policy revision "2", which a migration introduced` || !strings.Contains(h.Remedy, `back to revision "1"`) {
					t.Fatalf("hold %+v", h)
				}
				if len(r.asked) != 0 || r.turn.Held == nil {
					t.Errorf("asked %v, turn %+v", r.asked, r.turn)
				}
			}
			run := r.run()
			if run.Version != before.Version+1 || !reflect.DeepEqual(run.OperationRun, before.OperationRun) || !slices.Equal(r.actions(), actions) {
				t.Fatalf("A changed what it does not read: %+v, was %+v", run, before)
			}
			if d := r.due(r.ref); d.NextAction.Reason != "policy_revision" || d.NextAction.Owner != "build-ops" {
				t.Errorf("due %+v", d.NextAction)
			}
			// The one that began under revision 1 finishes, and once.
			r.finish("old", g02Result)
			g02Report(t, r.Client, r.ref, "old", 1, g02Result, false, nil)
			r.lookNow()
			if r.view().Hold == nil || !slices.Equal(r.actions(), actions) {
				t.Fatalf("after a finish: %+v", r.view().Hold)
			}
			return r
		}
		starts := func(r *operationRig, ids ...string) (all []OperationAction) {
			r.t.Helper()
			for _, a := range startsOf(r) {
				if slices.Contains(ids, a.Child.ID) {
					all = append(all, a)
				}
			}
			return all
		}

		t.Run("rolling forward", func(t *testing.T) {
			r := back(t)
			r.finish("zone-1", g02Result)
			r.lookNow()
			r.is(OperationQueued, "zone-2", "zone-3")
			r.deploy(policyBuildB)
			r.lookNow()
			if h := r.view().Hold; h != nil {
				t.Fatalf("B holds it: %+v", h)
			}
			r.is(OperationRunning, "zone-2")
			end(r)
			for _, a := range starts(r, "zone-1", "zone-2", "zone-3") {
				if a.Reason != "run zone2" || a.Child.PolicyRevision != "2" || a.Child.Attempt != 1 {
					t.Errorf("start %+v", a)
				}
			}
			if len(r.records()) != 1 {
				t.Errorf("records %+v", r.records())
			}
		})

		t.Run("returning to the frozen revision", func(t *testing.T) {
			r := back(t)
			first := r.records()
			r.refused(`attempt 1 of child "zone-1" began under policy revision "2" and can still finish`, toFrozen)
			r.finish("zone-1", g02Result)
			g02Report(t, r.Client, r.ref, "zone-1", 1, g02Result, false, nil)
			record := r.migrated(toFrozen) // A has no function
			if record.From != "2" || record.To != "1" || record.Actor != "ann" || record.Reason != "build B is withdrawn" || record.Release != 3 ||
				record.FromDigest != first[0].ToDigest || record.ToDigest != first[0].FromDigest || !bytes.Equal(record.Policy, plan.Policy) {
				t.Errorf("record %+v after %+v", record, first)
			}
			if got := r.records(); !reflect.DeepEqual(got, append(first, record)) {
				t.Errorf("records %+v", got)
			}
			if got := storedPolicyRevision(t, r); got != "null" {
				t.Errorf("the run is at %s", got)
			}
			if v := r.view(); v.PolicyRevision != "1" {
				t.Errorf("view at %q", v.PolicyRevision)
			}
			r.lookNow()
			if h := r.view().Hold; h != nil {
				t.Fatalf("A still holds it: %+v", h)
			}
			end(r)

			control := play(t, false)
			control.finish("old", g02Result)
			control.finish("zone-1", g02Result)
			end(control)
			got, want := starts(r, "zone-2", "zone-3"), starts(control, "zone-2", "zone-3")
			if len(want) != 2 || want[0].Reason != "run zone" || !reflect.DeepEqual(got, want) {
				t.Errorf("A's commands for the children that were left\n%+v\nwant\n%+v", got, want)
			}
			if c := r.child("zone-1"); c.Status != OperationSucceeded || c.PolicyRevision != "2" || c.Attempt != 1 {
				t.Errorf("what finished under revision 2: %+v", c)
			}
			// each accepted finish is one revision of its child
			for _, child := range r.view().Groups[0].Children {
				if len(child.Attempts) != 1 || child.Status != OperationSucceeded {
					t.Errorf("child %+v", child)
				}
			}
		})

		t.Run("returning with a retry to come", func(t *testing.T) {
			r := back(t)
			r.finish("zone-1", OperationFinish{Failure: &WorkflowFailure{Class: FailureInfrastructure, Code: "lost", Remedy: "again", RetryAt: r.clock.Now().Add(time.Minute)}})
			r.migrated(toFrozen)
			r.lookNow()
			r.lookNow()
			got := starts(r, "zone-1")
			if len(got) != 2 || got[0].Reason != "run zone2" || got[1].Reason != "run zone" || got[1].Child.Attempt != 2 || got[1].Child.PolicyRevision != "" {
				t.Errorf("starts %+v", got)
			}
			end(r)
		})

		t.Run("returning once the attempt is out of time", func(t *testing.T) {
			r := back(t)
			r.clock.Jump(plan.Groups[0].Children[2].Deadline.Sub(r.clock.Now()) - time.Microsecond)
			r.refused("can still finish", toFrozen)
			r.clock.Jump(time.Microsecond)
			g02Report(t, r.Client, r.ref, "zone-1", 1, g02Result, false, ErrOperationAttemptInactive)
			r.migrated(toFrozen)
			r.lookNow()
			if c := r.child("zone-1"); c.Status != OperationFailed || c.Reason != "child_deadline" {
				t.Errorf("zone-1 %+v", c)
			}
		})
	})
}

func storedPolicyRevision(t *testing.T, r *operationRig) string {
	t.Helper()
	var v *string
	if err := r.db.QueryRow(t.Context(), `SELECT policy_revision FROM loom_operation_runs WHERE aggregate_id=$1`, r.ref.ID).Scan(&v); err != nil {
		t.Fatal(err)
	}
	if v == nil {
		return "null"
	}
	return *v
}
