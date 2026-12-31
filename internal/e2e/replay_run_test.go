package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/replayfixture"
	"github.com/go-apis/loom/loomtest"
)

// replayConfig is the service's configuration with every hook set. The hooks
// add to hooked, as a fake that is reached would count.
func replayConfig(t *testing.T, o *replayfixture.Outside, hooked *[]string) loom.Config {
	t.Helper()
	cfg, err := o.Config()
	if err != nil {
		t.Fatal(err)
	}
	called := func(hook string) { *hooked = append(*hooked, hook) }
	cfg.OnDeadLetter = func(context.Context, loom.DeadLetter) { called("OnDeadLetter") }
	cfg.OnRunnerLag = func(context.Context, loom.RunnerLag) { called("OnRunnerLag") }
	cfg.OnLoopActing = func(context.Context, loom.LoopActing) { called("OnLoopActing") }
	cfg.OnEffectInDoubt = func(context.Context, loom.EffectRecord) { called("OnEffectInDoubt") }
	cfg.Reconcile = map[string]loom.ReconcileFunc{"audit": func(context.Context, string, string) (json.RawMessage, bool, error) {
		called("Reconcile")
		return json.RawMessage(`{}`), true, nil
	}}
	return cfg
}

func openReplay(t *testing.T, cfg loom.Config) *loomtest.Replay {
	t.Helper()
	r, err := loomtest.OpenReplay(t.Context(), cfg, committed(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(context.Background()); err != nil {
			t.Errorf("closing a replay: %v", err)
		}
	})
	return r
}

// replayed runs the committed fixture on a fresh store for span, from the time
// given: a run goes through every look of it, one a minute for each instance.
func replayed(t *testing.T, s e2e.ResourceStore, o *replayfixture.Outside, from time.Time, span time.Duration) *loomtest.ReplayRecord {
	t.Helper()
	f := committed(t)
	f.At = from
	var hooked []string
	rec, err := loomtest.ReplayFixture(t.Context(), on(replayConfig(t, o, &hooked), s), f, span)
	if err != nil {
		t.Fatal(err)
	}
	untouched(t, o, hooked)
	return rec
}

// untouched: no call reached a fake.
func untouched(t *testing.T, o *replayfixture.Outside, hooked []string) {
	t.Helper()
	if calls := o.Calls(); len(calls) > 0 {
		t.Errorf("effects or the bus were called: %v", calls)
	}
	if offers := o.Mesh.Offers(); len(offers) > 0 {
		t.Errorf("Mesh was offered %v", offers)
	}
	if len(hooked) > 0 {
		t.Errorf("hooks were called: %v", hooked)
	}
}

// TestReplayRefusesLiveCalls: this build is run on the fixture that v0.223.0
// made. It attempts a live call of every kind, and no fake is reached. The
// test of the same name in the root package makes the calls of each kind that
// this workflow has no use for.
func TestReplayRefusesLiveCalls(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		o := replayfixture.NewOutside(madeAt)
		var hooked []string
		// The fake backend has what the fixture says is running: a call that
		// got through would succeed, and count.
		var preview struct {
			Installation string `json:"installation"`
			Driver       string `json:"driver"`
			Outside      string `json:"outside"`
			Owner        string `json:"owner_digest"`
			Spec         string `json:"spec_digest"`
		}
		raw, err := json.Marshal(committed(t).Tables["loom_resources"][0])
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &preview); err != nil {
			t.Fatal(err)
		}
		handle, err := o.Driver.PlantKey(loom.ResourceKey{
			Scope: loom.ResourceScope{InstallationID: preview.Installation, Service: replayfixture.Service, Driver: preview.Driver},
			Name:  preview.Outside, OwnerDigest: preview.Owner, SpecDigest: preview.Spec,
		})
		if err != nil {
			t.Fatal(err)
		}
		before := o.Driver.Counts(handle.Key)

		r := openReplay(t, on(replayConfig(t, o, &hooked), store))
		if !r.Now().Equal(madeAt) {
			t.Errorf("the replay starts at %s, not when the fixture was captured", r.Now())
		}
		if err := r.Run(t.Context(), 0); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Client.InspectResourceInventory(t.Context()); err == nil {
			t.Error("the backend was listed")
		}
		letters, err := r.Client.DeadLetters(t.Context(), 10)
		if err != nil || len(letters) != 1 {
			t.Fatalf("%d dead letters, %v: want the announcement of v0.223.0", len(letters), err)
		}
		if err := r.Client.RedriveDeadLetter(t.Context(), letters[0].ID); !errors.Is(err, loom.ErrLiveCallRefused) {
			t.Errorf("looking up an effect in doubt: %v", err)
		}
		if err := r.Client.Start(t.Context(), time.Second); err == nil {
			t.Error("the client of a replay was started")
		}

		rec, err := r.Record(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		refused := map[string]int{}
		for _, call := range rec.Refused {
			refused[call.Kind+" "+call.Name] += call.Count
		}
		if want := map[string]int{
			"effect.once charge":                   1,
			"effect.submit announce":               1, // OnceReconciled, for a new effect
			"effect.lookup announce":               1, // and for the one in doubt
			"mesh.offer signoff":                   1,
			"resource.alive fake":                  1,
			"resource.list fake":                   1,
			"bus.publish Noted":                    3,
			"hook.OnDeadLetter process:announcing": 1,
			"hook.OnEffectInDoubt announce":        1,
			"hook.Reconcile audit":                 1,
		}; !reflect.DeepEqual(refused, want) {
			t.Errorf("refused\n  %v\nwant\n  %v", refused, want)
		}
		untouched(t, o, hooked)
		if after := o.Driver.Counts(handle.Key); after != before {
			t.Errorf("the driver was called: %+v, then %+v", before, after)
		}

		// The reaction whose first effect had settled was given its recorded
		// result: a fake that is called says so in Calls.
		if got := o.Held(); !slices.Equal(got, []string{"h-1"}) {
			t.Errorf("the settled effect returned %q", got)
		}
		if i := slices.IndexFunc(rec.Effects, func(e loomtest.ReplayEffect) bool { return e.Key == "hold" }); i < 0 ||
			!rec.Effects[i].Replayed || rec.Effects[i].Refused || rec.Effects[i].Status != "done" {
			t.Errorf("the record does not say that the settled effect was replayed: %+v", rec.Effects)
		}
		if len(rec.Failures) > 0 {
			t.Errorf("failures: %+v", rec.Failures)
		}
	})
}

// TestReplayRecordsAreEqual: a fixture replayed twice on each kind of store
// gives one record, at the capture and around the deadlines that it holds.
func TestReplayRecordsAreEqual(t *testing.T) {
	timer, approval := time.Date(2026, 3, 3, 21, 0, 0, 0, time.UTC), time.Date(2026, 3, 4, 9, 0, 0, 0, time.UTC)
	starts := []time.Time{madeAt, timer.Add(-3 * time.Minute), approval.Add(-3 * time.Minute)}
	records := make([]*loomtest.ReplayRecord, len(starts)) // the first of each
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for i, from := range starts {
			var here *loomtest.ReplayRecord
			for range 2 {
				rec := replayed(t, store.Another(t), replayfixture.NewOutside(from), from, 5*time.Minute)
				if here == nil {
					here = rec
				}
				if !reflect.DeepEqual(here, rec) {
					t.Errorf("from %s: two replays on one kind of store are not equal", from)
				}
				if records[i] == nil {
					records[i] = rec
				}
				if found, err := records[i].Compare(rec); err != nil || len(found) > 0 {
					t.Errorf("from %s: a replay differs: %v, %v", from, found, err)
				}
			}
		}
	})
	if t.Failed() {
		return
	}

	// They are records of something: the timer that was waiting fired at its
	// time, with its sealed field opened, and the approval ran out at its own.
	i := slices.IndexFunc(records[1].Commands, func(c loomtest.ReplayCommand) bool {
		return strings.Contains(string(c.Data), "the customer has not answered")
	})
	if i < 0 {
		t.Fatalf("the timer did not fire: %+v", records[1].Commands)
	}
	if c := records[1].Commands[i]; !c.At.Equal(timer) || !strings.Contains(string(c.Data), replayfixture.Customer) || c.Error != "" {
		t.Errorf("the timer's command: %+v %s", c, c.Data)
	}
	if !slices.ContainsFunc(records[2].Deadlines, func(d loomtest.ReplayDeadline) bool {
		return d.Kind == "approval" && d.Status == loom.ApprovalExpired && !d.Seen.Before(approval) && d.Seen.Before(approval.Add(2*time.Minute))
	}) {
		t.Error("the approval did not expire at its deadline")
	}
	first := records[0]
	kinds := map[string]bool{}
	for _, d := range first.Deadlines {
		kinds[d.Kind] = true
	}
	for _, kind := range []string{"look", "wait", "approval", "agent", "timer", "operation"} {
		if !kinds[kind] {
			t.Errorf("no deadline of kind %q", kind)
		}
	}
	if len(first.Repairs) != 1 || first.Repairs[0].ID != replayfixture.Release.ID.String() ||
		first.Repairs[0].InputDigest != "sha256:A" || first.Repairs[0].ReplacementID != "B" || !slices.Equal(first.Repairs[0].Findings, []string{"F1"}) {
		t.Errorf("repairs: %+v", first.Repairs)
	}
	for _, e := range first.Effects {
		if e.Scope == "" || e.Key == "" || (e.Key == "announce") != (e.ProviderKey != "") {
			t.Errorf("an effect without its keys: %+v", e)
		}
	}
}

// TestReplayShowsChangedCommand: a build that answers differently differs in
// that command, and Compare says where.
func TestReplayShowsChangedCommand(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		changed := replayfixture.NewOutside(madeAt)
		changed.Answer = "no"
		was, is := replayed(t, store, replayfixture.NewOutside(madeAt), madeAt, 0), replayed(t, store.Another(t), changed, madeAt, 0)
		found, err := was.Compare(is)
		if err != nil {
			t.Fatal(err)
		}
		if want := (loomtest.ReplayDifference{Path: "commands[0].data.text", A: `"yes"`, B: `"no"`}); !slices.Contains(found, want) {
			t.Errorf("the changed command is not among %v", found)
		}
		// Its text is also in the effect's input, and so in its provider key,
		// but no other command and no deadline is affected.
		found, err = was.Compare(is, "commands.data.text", "effects.provider_key")
		if err != nil || len(found) > 0 {
			t.Errorf("other differences: %v, %v", found, err)
		}
	})
}
