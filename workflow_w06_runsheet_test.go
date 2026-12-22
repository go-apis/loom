package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/go-apis/loom/mesh"
	"github.com/google/uuid"
)

type w06Observation struct {
	Item      uuid.UUID   `json:"item"`
	Tenant    string      `json:"tenant"`
	Candidate string      `json:"candidate"`
	Policy    string      `json:"policy"`
	Group     string      `json:"group"`
	Finding   itemFinding `json:"finding"`
}

type w06Decision struct {
	Candidate string   `json:"candidate"`
	Action    string   `json:"action"`
	Findings  []string `json:"findings,omitempty"`
}

func (*w06Decision) LoomEvent() string { return "WorkflowDecision" }

type w06RecordDecision struct {
	CommandBase
	Decision w06Decision
}

func (*w06RecordDecision) LoomCommand() string { return "RecordWorkflowDecision" }

func TestWorkflowW06RunsheetCandidateRecovery(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, tc := range []struct {
			mode, group string
		}{
			{"absent", "Quality"}, {"malformed", "Source review"}, {"hung", "Investigation"},
		} {
			t.Run(tc.mode, func(t *testing.T) {
				w06CandidateRecovery(t, store, tc.mode, tc.group)
			})
		}
	})
}

func w06CandidateRecovery(t *testing.T, store, mode, group string) {
	t.Helper()
	ctx := t.Context()
	r := newItemRig(t, workflowClient(t, store))
	c := r.c
	audit := CommandBase{Namespace: "ns", AggregateID: uuid.New()}
	c.reg.Events = []*EventDef{{Name: "WorkflowDecision", New: func() any { return &w06Decision{} }}}
	c.reg.Aggregates = append(c.reg.Aggregates, &AggregateDef{
		Name: "Decision", NewState: func() AggregateState { return &retentionAggState{} },
		Commands: []*CommandDef{{
			Name: "RecordWorkflowDecision", Emits: []string{"WorkflowDecision"},
			Handle: func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
				c := cmd.(*w06RecordDecision)
				return []any{&c.Decision}, nil
			},
		}},
	})
	const policy = "p17"
	pinned := func(msg WorkflowMessage, tree string) (w06Observation, bool) {
		var observation w06Observation
		err := json.Unmarshal(msg.Payload, &observation)
		return observation, err == nil && observation.Item == r.id && observation.Tenant == "ns" &&
			observation.Policy == policy && observation.Candidate == tree && observation.Group == group
	}
	record := func(action, candidate string, findingIDs []string) []Command {
		return []Command{&w06RecordDecision{CommandBase: audit, Decision: w06Decision{
			Candidate: candidate, Action: action, Findings: findingIDs,
		}}}
	}
	c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
		l := LookingAt(ctx)
		build, _ := l.Agent("build")
		nft, _ := l.Agent("nft")
		if build.Attempt == 1 && nft.Attempt == 1 && !nft.Settled() {
			messages, err := r.c.WorkflowInbox(ctx, "Item", "ns", r.id, 0, 100)
			if err != nil {
				return nil, err
			}
			var findings []itemFinding
			for _, msg := range messages {
				o, ok := pinned(msg, "A")
				// The fixture owns both required observations and the severity policy.
				if ok && (o.Finding.Severity == "high" || o.Finding.Severity == "critical") {
					findings = append(findings, o.Finding)
				}
			}
			if len(findings) == 2 {
				brief, err := json.Marshal(map[string]any{"rejected_tree": "A", "findings": findings})
				if err != nil {
					return nil, err
				}
				ids := []string{findings[0].ID, findings[1].ID}
				slices.Sort(ids)
				return record("repair", "A", ids), AskAgent(ctx, "build", AgentAsk{Refs: brief})
			}
		}
		if build.Attempt == 2 && nft.Attempt >= 2 {
			if !nft.Settled() {
				return nil, nil
			}
			var report itemReport
			resultErr := nft.Result(&report)
			if resultErr == nil && report.Tree == "B" && report.Evidence != "" && report.Passed != nil && *report.Passed && len(report.Findings) == 0 && report.Findings != nil {
				LookDone(ctx)
				return record("integration", "B", nil), nil
			}
			for _, msg := range l.Inbox {
				if _, ok := pinned(msg, "B"); ok && msg.Source == "recovery" && nft.Attempt == 2 {
					return nil, AskAgent(ctx, "nft", AgentAsk{Refs: json.RawMessage(`{"tree":"B"}`)})
				}
			}
			class, code := FailureInvalidResult, "invalid_candidate_finalization"
			if failure := classifiedWorkflowFailure(resultErr); failure != nil {
				class, code = failure.Class, failure.Code
			}
			return nil, &WorkflowFailure{Class: class, Code: code, Owner: "delivery",
				Remedy: "obtain fresh finalization for B"}
		}
		return itemLook(ctx)
	}

	commentCalls := 0
	comment := &ReactorDef{Name: "announceRepair", Events: []string{"WorkflowDecision"}, Effects: []string{"notify"}, From: FromOrigin,
		React: func(ctx context.Context, evt *Event) ([]Command, error) {
			if evt.Data.(*w06Decision).Action != "repair" {
				return nil, nil
			}
			return nil, Do(ctx, "notify", func(context.Context) error {
				commentCalls++
				if commentCalls == 1 {
					return &WorkflowFailure{Class: FailurePermission, Code: "comment_rejected", Owner: "delivery",
						Remedy: "restore comment access"}
				}
				return nil
			})
		},
	}
	c.reg.Processes = append(c.reg.Processes, comment)

	r.poll()
	r.throughReview("A")
	a := r.pending("nft")
	// The provider finished A, but its completion delivery is dropped.
	hook := r.m.Hook
	r.m.Hook = nil
	if err := r.m.Finish(ctx, a.JobID, json.RawMessage(itemProof("A"))); err != nil {
		t.Fatal(err)
	}
	r.m.Hook = hook
	payload := func(candidate string, finding itemFinding) json.RawMessage {
		t.Helper()
		raw, err := json.Marshal(w06Observation{Item: r.id, Tenant: "ns", Candidate: candidate, Policy: policy, Group: group, Finding: finding})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	first := WorkflowDelivery{Source: "quality", DeliveryID: "performance", Payload: payload("A", itemFinding{ID: "F1", Severity: "high"})}
	second := WorkflowDelivery{Source: "quality", DeliveryID: "reliability", Payload: payload("A", itemFinding{ID: "F2", Severity: "critical"})}
	deliver := func(d WorkflowDelivery) error {
		_, err := r.c.DeliverWorkflowMessage(ctx, "Item", "ns", r.id, d)
		return err
	}
	errs := make(chan error, 3)
	for _, d := range []WorkflowDelivery{first, second, first} {
		go func() { errs <- deliver(d) }()
	}
	for range 3 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	r.restart()
	r.poll()
	b := r.agent("build")
	if b.Attempt != 2 || b.Status != AgentRequested || b.JobID == "" {
		t.Fatalf("A's two findings failed to create one repair: %+v", b)
	}
	assertDecisions := func(want ...w06Decision) {
		t.Helper()
		rows, err := r.c.db.Query(ctx, `SELECT data FROM loom_events WHERE aggregate_id=$1 ORDER BY version`, audit.AggregateID)
		if err != nil {
			t.Fatal(err)
		}
		got, err := collectRows(rows, func(row ScanRow) (w06Decision, error) {
			var raw []byte
			var decision w06Decision
			if err := row.Scan(&raw); err != nil {
				return decision, err
			}
			err := json.Unmarshal(raw, &decision)
			return decision, err
		})
		if err != nil || !slices.EqualFunc(got, want, func(a, b w06Decision) bool {
			return a.Action == b.Action && a.Candidate == b.Candidate && slices.Equal(a.Findings, b.Findings)
		}) {
			t.Fatalf("decisions: got %+v, want %+v: %v", got, want, err)
		}
	}
	repair := w06Decision{Action: "repair", Candidate: "A", Findings: []string{"F1", "F2"}}
	assertDecisions(repair)
	if _, err := w05Step(r.c, comment)(ctx); err != nil {
		t.Fatal(err)
	}
	letters, err := r.c.DeadLetters(ctx, 10)
	if err != nil || len(letters) != 1 || letters[0].Failure == nil || letters[0].Failure.Code != "comment_rejected" || commentCalls != 1 {
		t.Fatalf("comment did not park separately: %+v calls=%d err=%v", letters, commentCalls, err)
	}
	t.Logf("%s A → duplicate deliveries coalesced → one repair with F1 and F2, zero integrations; comment parked", group)

	if err := r.deliver(a, a.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(itemProof("A"))}); err != nil {
		t.Fatal(err)
	}
	r.throughReview("B")
	gate := r.pending("nft")
	switch mode {
	case "absent":
		r.finish("nft", "")
	case "malformed":
		r.finish("nft", `{"tree":"B","passed":true}`)
	case "hung":
		r.overdue(gate)
		r.poll()
	default:
		t.Fatal("unknown finalization fixture")
	}
	assertDecisions(repair)
	r.restart()
	due, ok, err := r.c.LoopDue(ctx, "Item", "ns", r.id)
	hold := slices.IndexFunc(due.Waits, func(w Wait) bool { return w.Name == LoopParkedWait })
	if err != nil || !ok || !due.Parked || due.Failures != 1 || due.Failure == nil || due.Failure.Owner != "delivery" ||
		hold < 0 || due.Waits[hold].Owner != "delivery" || due.Waits[hold].Deadline.IsZero() {
		t.Fatalf("B lacks a durable hold: %+v %v", due, err)
	}
	if err := r.c.WakeLoop(ctx, "Item", "ns", r.id); err != nil {
		t.Fatal(err)
	}
	pollWorkflow(t, r.c, 1, 0)
	if r.agent("build").Attempt != 2 || len(r.m.Offers()) != 8 {
		t.Fatal("B's bad finalization counted as another repair")
	}
	t.Logf("B → %s finalization → zero integrations; %s holds for %s by %s",
		mode, due.Failure.Owner, due.Failure.Code, due.Waits[hold].Deadline)

	if err := deliver(WorkflowDelivery{Source: "recovery", DeliveryID: "evidence-B", Payload: payload("B", itemFinding{})}); err != nil {
		t.Fatal(err)
	}
	pollWorkflow(t, r.c, 1, 0)
	if err := r.c.EndWait(ctx, "Item", "ns", r.id, LoopParkedWait); err != nil {
		t.Fatal(err)
	}
	r.poll()
	if fresh := r.pending("nft"); fresh.Attempt != 3 || fresh.JobID == gate.JobID {
		t.Fatalf("expected only the interrupted gate to retry: %+v", fresh)
	}
	if err := r.deliver(gate, gate.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(itemProof("B"))}); err != nil {
		t.Fatal(err)
	}
	r.pending("nft")
	r.finish("nft", itemProof("B"))
	r.assertReady()
	if err := r.c.RedriveDeadLetter(ctx, letters[0].ID); err != nil || commentCalls != 2 {
		t.Fatalf("comment recovery calls=%d: %v", commentCalls, err)
	}
	assertDecisions(repair, w06Decision{Action: "integration", Candidate: "B"})
	if len(r.m.Offers()) != 9 {
		t.Fatalf("recovered more than the interrupted job: %d offers", len(r.m.Offers()))
	}
	t.Log("fresh B evidence → one integration; independent comment redrive succeeded")
}

func TestWorkflowW06AgentOfferBudgetAndLateReceipt(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := newItemRig(t, workflowClient(t, store))
		// Mesh accepts the first request but the reply is lost. Subsequent
		// authorization failures may not resolve that ambiguity.
		r.m.loseReceipt = true
		r.poll()
		r.m.loseReceipt = false
		r.m.offerErr = &mesh.APIError{Status: 403}
		r.restart()
		for range AgentOfferLimit - 1 {
			w06FireOfferTimer(t, r)
		}
		for range AgentOfferLimit + 2 {
			r.wake()
		}
		a := r.agent("build")
		if a.Status != AgentRequested || a.OfferAttempts != AgentOfferLimit || !a.OfferUncertain ||
			a.OfferFailure == nil || a.OfferFailure.Class != FailurePermission || a.Failure().Code != "offer_acceptance_unknown" ||
			len(r.m.Offers()) != 1 || len(r.m.keys) != AgentOfferLimit {
			t.Fatalf("after lost receipt and spent budget: %+v keys=%d offers=%d", a, len(r.m.keys), len(r.m.Offers()))
		}
		for _, key := range r.m.keys {
			if key != a.IdempotencyKey(r.c.reg.Service) {
				t.Fatal("transport retry changed the operation key")
			}
		}
		r.wait(AgentWait("build"), AgentOwner)
		r.m.offerErr = nil
		if err := r.m.Finish(t.Context(), "job-1", json.RawMessage(itemProof("A"))); err != nil {
			t.Fatal(err)
		}
		r.poll()
		a = r.agent("build")
		if a.Status != AgentFinished || a.OfferUncertain || a.Failure() != nil || a.JobID != "job-1" || a.Attempt != 1 {
			t.Fatalf("signed finalization could not settle the spent offer: %+v", a)
		}
		r.pending("check")
	})
}

func TestWorkflowW06AgentFailureClasses(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, tc := range []struct {
			end, cause string
			class      WorkflowFailureClass
		}{
			{mesh.EndFailed, "work", FailureWork},
			{mesh.EndFailed, "runner_lost", FailureInfrastructure},
			{mesh.EndHeldOut, "held_out", FailureCapacity},
			{mesh.EndFailed, "stopped_by_rule", FailurePermission},
			{mesh.EndCancelled, "aborted", FailureCancellation},
			{"unknown", "invalid", FailureInvalidResult},
		} {
			t.Run(fmt.Sprintf("%s/%s", tc.end, tc.cause), func(t *testing.T) {
				r := newItemRig(t, workflowClient(t, store))
				r.poll()
				a := r.pending("build")
				if err := r.deliver(a, a.JobID, mesh.EventJobEnded, &mesh.Outcome{End: tc.end, Cause: tc.cause}); err != nil {
					t.Fatal(err)
				}
				// A competing successful finalization cannot change the first
				// terminal result or resurrect an older attempt.
				if err := r.deliver(a, a.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(itemProof("A"))}); err != nil {
					t.Fatal(err)
				}
				r.restart()
				r.poll()
				var f *WorkflowFailure
				if err := r.agent("build").Result(&itemReport{}); !errors.As(err, &f) || f.Class != tc.class || f.Code != tc.cause || f.Remedy == "" {
					t.Fatalf("terminal provider failure: %+v %v", f, err)
				}
				r.wait("resolve:build", "delivery")
			})
		}
	})
}

type w06BlockingOffer struct {
	*faultMesh
	started chan struct{}
	release chan struct{}
}

func (m *w06BlockingOffer) OfferJob(ctx context.Context, offer mesh.Offer) (mesh.Offered, error) {
	got, err := m.faultMesh.OfferJob(ctx, offer)
	close(m.started)
	<-m.release
	return got, err
}

func TestWorkflowW06ExpiryRacesOfferReceipt(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := newItemRig(t, workflowClient(t, store))
		blocking := &w06BlockingOffer{faultMesh: r.m, started: make(chan struct{}), release: make(chan struct{})}
		r.c.mesh = blocking
		released := false
		defer func() {
			if !released {
				close(blocking.release)
			}
		}()
		finished := make(chan error, 1)
		go func() {
			n, err := r.c.lookDue(t.Context(), 1)
			if err == nil && n != 1 {
				err = fmt.Errorf("initial turn claimed %d loops", n)
			}
			finished <- err
		}()
		select {
		case <-blocking.started:
		case err := <-finished:
			t.Fatalf("offer did not start: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("offer did not start")
		}
		a := r.agent("build")
		if a.OfferRetryAt == nil || !a.Failure().RetryAt.Equal(*a.OfferRetryAt) {
			t.Fatalf("in-flight offer has no durable recovery time: %+v", a)
		}
		r.wake()
		r.overdue(a)
		r.poll()
		if a = r.agent("build"); a.Status != AgentExpired || !a.OfferUncertain || a.JobID != "" || a.OfferRetryAt != nil {
			t.Fatalf("expiry guessed outcome of in-flight offer: %+v", a)
		}
		close(blocking.release)
		released = true
		select {
		case err := <-finished:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("offer did not finish")
		}
		r.restart()
		a = r.agent("build")
		if a.Status != AgentExpired || a.JobID != "job-1" || a.Attempt != 1 {
			t.Fatalf("receipt resurrected the expired request: %+v", a)
		}
		if _, cancelled := r.m.Cancelled(a.JobID); !cancelled {
			t.Fatal("late receipt did not trigger cancellation")
		}
		if err := r.deliver(a, a.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(itemProof("A"))}); err != nil {
			t.Fatal(err)
		}
		r.wake()
		if a = r.agent("build"); a.Status != AgentExpired || a.Failure().Code != "finalization_timeout" {
			t.Fatalf("late finalization changed cancellation outcome: %+v", a)
		}
	})
}
