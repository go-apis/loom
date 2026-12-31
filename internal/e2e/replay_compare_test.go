package e2e_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/replayfixture"
)

// compareFixture replays the finished operation A of the committed fixture
// under policy revision p2, by the public API alone. Of its three checks, p2
// changes that of unit. Nothing may be dispatched, and no fake called.
func compareFixture(t *testing.T, store e2e.ResourceStore) loom.OperationPolicyComparison {
	t.Helper()
	o := replayfixture.NewOutside(madeAt)
	var hooked []string
	cfg := on(replayConfig(t, o, &hooked), store)
	cfg.OperationMigrations = []loom.OperationMigration{{Aggregate: "Release", From: "p1", To: "p2",
		Migrate: func(loom.OperationPlan, loom.OperationPolicy) (json.RawMessage, error) {
			return json.RawMessage(`{"gate":"all","race":"unit"}`), nil
		}}}
	r := openReplay(t, cfg)
	got, err := r.Client.CompareOperationPolicy(t.Context(), replayfixture.Release, "A", loom.OperationPolicyTrial{To: "p2",
		Build: func(policy loom.OperationPolicy, a loom.OperationAction) (loom.Command, error) {
			var p struct{ Race string }
			err := json.Unmarshal(policy.Policy, &p)
			text := a.OperationID + "/" + a.Child.ID
			if p.Race == a.Child.ID {
				text += " -race"
			}
			return &replayfixture.Note{
				CommandBase: loom.CommandBase{Namespace: replayfixture.Namespace, AggregateID: replayfixture.Release.ID},
				Noted:       replayfixture.Noted{Kind: "check-" + string(a.Kind), Text: text},
			}, err
		}})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := r.Record(t.Context())
	if err != nil || len(rec.Commands) != 0 || len(rec.Refused) != 0 || len(rec.Failures) != 0 {
		t.Errorf("the comparison dispatched %+v, asked for %+v and failed with %+v, %v", rec.Commands, rec.Refused, rec.Failures, err)
	}
	untouched(t, o, hooked)
	return got
}

// TestReplayComparesPolicyRevisions: see the test of the same name in the root
// package, which has a plan of Rigger's shape.
func TestReplayComparesPolicyRevisions(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		got := compareFixture(t, store)
		if got.Actions != 3 || len(got.Children) != 1 || got.Children[0].Child != "unit" || len(got.Children[0].Commands) != 1 {
			t.Fatalf("report %+v", got)
		}
		d := got.Children[0].Commands[0]
		if !strings.Contains(string(d.Recorded[0].Data), `"text":"A/unit"`) || !strings.Contains(string(d.Compared[0].Data), `"text":"A/unit -race"`) ||
			d.At.Before(madeAt.Add(-time.Hour)) || d.At.After(madeAt) {
			t.Errorf("the command of unit: %+v", d)
		}
	})
}
