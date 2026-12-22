package loomtest_test

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
	"github.com/go-apis/loom/mesh"
	"github.com/google/uuid"
)

func TestWorkflowW06ReadOnlyInvestigation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		fake := &mesh.Fake{}
		const inquiry = "investigate"
		reg := &loom.Registry{Service: "reports", Aggregates: []*loom.AggregateDef{{
			Name: "Inquiry", Agents: []loom.AgentDef{{Name: inquiry, Kind: inquiry, Deadline: 10 * time.Minute}},
		}}}
		look := func(ctx context.Context) ([]loom.Command, error) {
			a, ok := loom.LookingAt(ctx).Agent(inquiry)
			if !ok {
				return nil, loom.AskAgent(ctx, inquiry, loom.AgentAsk{Refs: json.RawMessage(`{"snapshot":"r4"}`)})
			}
			if !a.Settled() {
				return nil, nil
			}
			var report struct {
				Snapshot string `json:"snapshot"`
				Evidence string `json:"evidence"`
			}
			if err := a.Result(&report); err != nil || report.Snapshot != "r4" || report.Evidence == "" {
				return nil, &loom.WorkflowFailure{Class: loom.FailureInvalidResult, Code: "investigation_incomplete",
					Owner: "research", Remedy: "attach evidence for snapshot r4"}
			}
			loom.LookDone(ctx)
			return nil, nil
		}
		loop := loomtest.Loop(t, reg, look).Instance("Inquiry", "research", uuid.New()).Mesh(fake, "research")
		loop.Look(time.Now()).ThenNothing()
		a := loop.Agents()[inquiry]
		if err := fake.Finish(ctx, a.JobID, json.RawMessage("null")); err != nil {
			t.Fatal(err)
		}
		loop.Look(time.Now())
		if f := loop.State().Failure; !loop.Parked() || loop.Done() || f == nil || f.Owner != "research" {
			t.Fatalf("investigation did not wait for evidence: %+v", loop.State())
		}
		turns := len(loop.Looks())
		loop.RunFor(48 * time.Hour)
		if len(loop.Looks()) != turns || len(fake.Offers()) != 1 {
			t.Fatal("expired operator deadline generated a repeat investigation")
		}

		// The product reconciles evidence for the same snapshot before an
		// operator resumes the read-only inquiry.
		a.Status = loom.AgentFinished
		a.Outcome = &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(`{"snapshot":"r4","evidence":"report-ref"}`)}
		loop.AgentAnswered(a).EndWait(loom.LoopParkedWait).RunFor(0).ThenNothing()
		if !loop.Done() || len(loop.Emitted()) != 0 || len(fake.Offers()) != 1 {
			t.Fatal("a read-only inquiry produced work or repeated the provider request")
		}
	})
}
