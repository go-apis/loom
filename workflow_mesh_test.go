package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/mesh"
	"github.com/google/uuid"
)

// Model one Runsheet-style item. These are product rules, not Loom rules:
// a completed job without usable evidence for this exact tree can't advance.
// Re-read every stage from durable agent records, never a test-side cursor.
var itemStages = []string{"build", "check", "review", "nft"}

type itemFinding struct {
	ID       string `json:"id"`
	Severity string `json:"severity"`
	Issue    string `json:"issue"`
}
type itemReport struct {
	Tree     string        `json:"tree"`
	Passed   *bool         `json:"passed"`
	Evidence string        `json:"evidence"`
	Findings []itemFinding `json:"findings"`
}

// Use one attempt per stage per candidate. A new build invalidates all
// earlier checks; a late answer cannot satisfy the new attempt.
func itemLook(ctx context.Context) ([]Command, error) {
	l := LookingAt(ctx)
	var tree string
	var round int
	for _, stage := range itemStages {
		a, ok := l.Agent(stage)
		if !ok || a.Attempt < round {
			return nil, AskAgent(ctx, stage, AgentAsk{Refs: json.RawMessage(fmt.Sprintf(`{"tree":%q}`, tree))})
		}
		if !a.Settled() {
			return nil, nil
		}
		var proof itemReport
		if a.Result(&proof) != nil || proof.Tree == "" || proof.Passed == nil || proof.Evidence == "" {
			return nil, resolveItem(ctx, a)
		}
		if stage == "build" {
			var brief struct {
				Rejected string `json:"rejected_tree"`
			}
			if json.Unmarshal(a.Ask.Refs, &brief) != nil || brief.Rejected == proof.Tree {
				return nil, resolveItem(ctx, a)
			}
			tree, round = proof.Tree, a.Attempt
		}
		if proof.Tree != tree || a.Attempt != round {
			return nil, resolveItem(ctx, a)
		}
		if stage == "nft" {
			return nil, nftDecision(ctx, a, proof)
		}
		if !*proof.Passed {
			return nil, resolveItem(ctx, a)
		}
	}
	return nil, errors.New("missing NFT gate")
}

func nftDecision(ctx context.Context, a AgentRecord, report itemReport) error {
	if report.Findings == nil {
		return resolveItem(ctx, a)
	}
	var blocking []itemFinding
	for _, f := range report.Findings {
		switch strings.ToLower(strings.TrimSpace(f.Severity)) {
		case "critical", "high":
			blocking = append(blocking, f)
		case "medium", "low": // advisory
		default:
			return resolveItem(ctx, a)
		}
	}
	if len(blocking) != 0 && a.Attempt < 3 {
		brief, err := json.Marshal(map[string]any{"rejected_tree": report.Tree, "findings": blocking, "evidence": report.Evidence})
		if err != nil {
			return err
		}
		return AskAgent(ctx, "build", AgentAsk{Refs: brief})
	}
	if len(blocking) != 0 || !*report.Passed {
		return resolveItem(ctx, a)
	}
	LookDone(ctx)
	return nil
}

func resolveItem(ctx context.Context, a AgentRecord) error {
	// Keep the recovery owner and the ORIGINAL deadline across polls.
	l := LookingAt(ctx)
	name := "resolve:" + a.Name
	if _, expired := l.ExpiredWait(name); expired {
		return fmt.Errorf("%s: unresolved %s", a.Name, a.Status)
	}
	for _, w := range l.Waiting {
		if w.Name == name {
			return nil
		}
	}
	return WaitFor(ctx, Wait{Name: name, Owner: "delivery", Deadline: l.At.Add(time.Hour)})
}

const validProof = `{"tree":"candidate","passed":true,"evidence":"signed-report-ref","findings":[]}`

// faultMesh keeps the real idempotency behaviour of mesh.Fake. It can fail
// before acceptance, lose a receipt afterwards, or refuse a cancellation.
type faultMesh struct {
	mesh.Fake
	offerErr, cancelErr error
	loseReceipt         bool
	keys                []string
}

func (m *faultMesh) OfferJob(ctx context.Context, o mesh.Offer) (mesh.Offered, error) {
	m.keys = append(m.keys, o.IdempotencyKey)
	if m.offerErr != nil {
		return mesh.Offered{}, m.offerErr
	}
	r, err := m.Fake.OfferJob(ctx, o)
	if m.loseReceipt && err == nil {
		return mesh.Offered{}, context.DeadlineExceeded
	}
	return r, err
}
func (m *faultMesh) CancelJob(ctx context.Context, id, why string) error {
	if m.cancelErr != nil {
		return m.cancelErr
	}
	return m.Fake.CancelJob(ctx, id, why)
}

type itemRig struct {
	t  *testing.T
	c  *Client
	m  *faultMesh
	id uuid.UUID
}

func newItemRig(t *testing.T, c *Client) *itemRig {
	t.Helper()
	if _, err := c.db.Exec(t.Context(), `DELETE FROM loom_loop_due WHERE service=$1`, c.reg.Service); err != nil {
		t.Fatal(err)
	}
	m := &faultMesh{Fake: mesh.Fake{Secret: []byte("test-only"), Hook: c.MeshHook()}}
	c.mesh, c.meshTenant, c.meshSecret = m, "test", m.Secret
	def := c.reg.Aggregates[0]
	def.Look = itemLook
	def.Agents = nil
	for _, stage := range itemStages {
		def.Agents = append(def.Agents, AgentDef{Name: stage, Kind: stage, Deadline: 10 * time.Minute})
	}
	return &itemRig{t, c, m, seedWorkflow(t, c, time.Now().Add(-time.Minute))}
}
func (r *itemRig) poll() { r.t.Helper(); pollWorkflow(r.t, r.c, 1, 1) }
func (r *itemRig) wake() {
	r.t.Helper()
	// Force this test turn unambiguously into the past. Two separate
	// transactions sampling now() need not see a monotonic wall clock.
	tag, err := r.c.db.Exec(r.t.Context(), `UPDATE loom_loop_due SET next_look=$2 WHERE aggregate_id=$1`, r.id, time.Now().UTC().Add(-time.Minute))
	if err != nil {
		r.t.Fatal(err)
	}
	if tag.RowsAffected() != 1 {
		r.t.Fatalf("wake updated %d rows, want one", tag.RowsAffected())
	}
	r.poll()
}
func (r *itemRig) agent(stage string) *AgentRecord {
	r.t.Helper()
	a, err := r.c.Agent(r.t.Context(), "Item", "ns", r.id, stage)
	if err != nil || a == nil {
		r.t.Fatalf("%s: request=%v err=%v", stage, a, err)
	}
	return a
}
func (r *itemRig) wait(name, owner string) Wait {
	r.t.Helper()
	d, ok, err := r.c.LoopDue(r.t.Context(), "Item", "ns", r.id)
	if err != nil || !ok || len(d.Waits) != 1 || d.Waits[0].Name != name || d.Waits[0].Owner != owner || d.Waits[0].Deadline.IsZero() || d.NextLook.After(d.Waits[0].Deadline) {
		r.t.Fatalf("want one bounded %s wait owned by %s, got %+v (err=%v)", name, owner, d, err)
	}
	return d.Waits[0]
}
func (r *itemRig) pending(stage string) *AgentRecord {
	r.t.Helper()
	a := r.agent(stage)
	w := r.wait(AgentWait(stage), AgentOwner)
	if a.Status != AgentRequested || a.JobID == "" || !a.Deadline.Equal(w.Deadline) {
		r.t.Fatalf("inconsistent %s: %+v wait=%+v", stage, a, w)
	}
	return a
}
func (r *itemRig) finish(stage, result string) {
	r.t.Helper()
	a := r.pending(stage)
	if err := r.m.Finish(r.t.Context(), a.JobID, json.RawMessage(result)); err != nil {
		r.t.Fatal(err)
	}
	r.poll()
}
func (r *itemRig) deliver(a *AgentRecord, id, event string, outcome *mesh.Outcome) error {
	r.t.Helper()
	o, ok := r.m.Offer(a.JobID)
	if !ok {
		r.t.Fatalf("missing job %s", a.JobID)
	}
	body, err := json.Marshal(mesh.JobChange{Seq: 42, Event: event, Job: mesh.JobRef{ID: id, Refs: o.Refs, Kind: o.Kind, Subject: o.Subject, Tenant: o.Tenant}, Outcome: outcome})
	if err != nil {
		r.t.Fatal(err)
	}
	return mesh.Deliver(r.t.Context(), r.c.MeshHook(), r.m.Secret, event, "redelivered", body)
}

// Move both durable clocks past the deadline, without sleeping for ten minutes.
func (r *itemRig) overdue(a *AgentRecord) {
	r.t.Helper()
	ctx := r.t.Context()
	at := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	tx, err := r.c.db.Begin(ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `UPDATE loom_agents SET deadline=$1 WHERE aggregate_id=$2 AND name=$3`, at, r.id, a.Name); err != nil {
		r.t.Fatal(err)
	}
	if err := r.c.changeWaitsTx(ctx, tx, "Item", "ns", r.id, false, func(s LoopState) (LoopState, bool) {
		return s.Waited(Wait{Name: AgentWait(a.Name), Owner: AgentOwner, Deadline: at}), false
	}); err != nil {
		r.t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		r.t.Fatal(err)
	}
}

func TestWorkflowMesh(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			t.Run("build check review NFT with redelivery", func(t *testing.T) {
				r := newItemRig(t, c)
				r.poll()
				for i, stage := range itemStages {
					a := r.pending(stage)
					r.finish(stage, validProof)
					for _, end := range []string{mesh.EndFinished, mesh.EndFailed} {
						if err := r.deliver(a, a.JobID, mesh.EventJobEnded, &mesh.Outcome{End: end}); err != nil {
							t.Fatal(err)
						}
					}
					if got := r.agent(stage); got.Status != AgentFinished || got.Attempt != 1 || got.Outcome == nil || len(got.Outcome.Result) == 0 {
						t.Fatalf("redelivery overwrote %s: %+v", stage, got)
					}
					if r.m.Offers()[i].Kind != stage {
						t.Fatalf("out of order: %v", r.m.Offers())
					}
				}
				pollWorkflow(t, c, 1, 0)
				if _, ok, err := c.LoopDue(t.Context(), "Item", "ns", r.id); err != nil || ok || len(r.m.Offers()) != len(itemStages) {
					t.Fatalf("done=%t jobs=%d err=%v", !ok, len(r.m.Offers()), err)
				}
			})
			// Mesh service/meshgen/job_types_gen.go HandBackCause. A lease ending
			// is NOT a job ending: a new node may still finish that same offer.
			for _, cause := range []string{"cannot_run", "pod_killed", "stalled", "node_update", "node_restart", "panic", "revoked", "parked", "product", "platform", "infrastructure", "expired", "cancelled", "no_finish", "credential_timeout", "tool_unavailable", "account_refused", "model_rate_limited"} {
				t.Run("handback/"+cause, func(t *testing.T) {
					r := newItemRig(t, c)
					r.poll()
					a := r.pending("build")
					if err := r.deliver(a, a.JobID, mesh.EventJobHandedBack, &mesh.Outcome{Status: "queued", Handbacks: 1, Cause: cause}); err != nil {
						t.Fatal(err)
					}
					r.wake()
					again := r.pending("build")
					if again.JobID != a.JobID || !again.Deadline.Equal(a.Deadline) || len(r.m.keys) != 1 {
						t.Fatalf("handback restarted work: %+v", again)
					}
					r.finish("build", validProof)
					r.pending("check")
				})
			}
			for _, tc := range []struct{ end, cause string }{
				{mesh.EndFailed, "work"}, {mesh.EndFailed, "stopped_by_rule"}, {mesh.EndFailed, "credential_exposed"}, {mesh.EndHeldOut, "held_out"}, {mesh.EndNoLongerNeeded, "superseded"}, {mesh.EndCancelled, "cancelled"}, {mesh.EndCancelled, "proven"}, {mesh.EndCancelled, "covered"},
			} {
				t.Run("end/"+tc.end+"/"+tc.cause, func(t *testing.T) {
					r := newItemRig(t, c)
					r.poll()
					a := r.pending("build")
					if err := r.m.End(t.Context(), a.JobID, mesh.Outcome{End: tc.end, Cause: tc.cause, Reason: "test failure"}); err != nil {
						t.Fatal(err)
					}
					r.poll()
					got := r.agent("build")
					if got.Status != AgentFailed || got.Outcome == nil || got.Outcome.End != tc.end || got.Outcome.Cause != tc.cause || got.Outcome.Reason != "test failure" || len(r.m.keys) != 1 {
						t.Fatalf("outcome=%+v", got)
					}
					r.wait("resolve:build", "delivery")
				})
			}
			for _, tc := range []struct{ name, result string }{
				{"no result", ""}, {"null", "null"}, {"empty", "{}"}, {"wrong shape", `"ok"`}, {"no verdict", `{"tree":"candidate","evidence":"report"}`}, {"wrong revision", `{"tree":"old","passed":true,"evidence":"report"}`}, {"no evidence", `{"tree":"candidate","passed":true}`}, {"negative verdict", `{"tree":"candidate","passed":false,"evidence":"report"}`},
			} {
				t.Run("bad finalization/"+tc.name, func(t *testing.T) {
					r := newItemRig(t, c)
					r.poll()
					r.finish("build", validProof)
					r.finish("check", validProof)
					r.finish("review", tc.result)
					w := r.wait("resolve:review", "delivery")
					r.wake()
					if !r.wait(w.Name, w.Owner).Deadline.Equal(w.Deadline) || len(r.m.keys) != 3 {
						t.Fatal("bad review silently restarted work or reset its deadline")
					}
				})
			}
			for _, mode := range []string{"silence", "taken", "parked", "held", "limit wait", "lost hook", "cancel error", "finish after deadline before poll"} {
				t.Run("timeout/"+mode, func(t *testing.T) {
					r := newItemRig(t, c)
					r.poll()
					a := r.pending("build")
					switch mode {
					case "taken", "parked", "held", "limit wait":
						event := map[string]string{"taken": mesh.EventJobTaken, "parked": mesh.EventJobParked, "held": mesh.EventJobHeld, "limit wait": "job.limit_wait"}[mode]
						if err := r.deliver(a, a.JobID, event, nil); err != nil {
							t.Fatal(err)
						}
					case "lost hook":
						r.m.Hook = nil
						if err := r.m.Finish(t.Context(), a.JobID, json.RawMessage(validProof)); err != nil {
							t.Fatal(err)
						}
					case "cancel error":
						r.m.cancelErr = errors.New("Mesh unreachable")
					}
					r.pending("build")
					r.overdue(a)
					late := &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(validProof)}
					if mode == "finish after deadline before poll" {
						if err := r.deliver(a, a.JobID, mesh.EventJobEnded, late); err != nil {
							t.Fatal(err)
						}
					}
					r.poll()
					if got := r.agent("build"); got.Status != AgentExpired {
						t.Fatalf("timeout settled as %s", got.Status)
					}
					if _, ok := r.m.Cancelled(a.JobID); mode != "cancel error" && !ok {
						t.Fatal("no cancellation")
					}
					if err := r.deliver(a, a.JobID, mesh.EventJobEnded, late); err != nil {
						t.Fatal(err)
					}
					r.wait("resolve:build", "delivery")
					if r.agent("build").Status != AgentExpired || len(r.m.keys) != 1 {
						t.Fatal("late answer revived job")
					}
				})
			}
			for _, mode := range []string{"lost receipt", "timeout", "rate limited", "rejected", "unavailable"} {
				t.Run("offer/"+mode, func(t *testing.T) {
					r := newItemRig(t, c)
					switch mode {
					case "lost receipt":
						r.m.loseReceipt = true
					case "timeout":
						r.m.offerErr = context.DeadlineExceeded
					default:
						r.m.offerErr = &mesh.APIError{Status: map[string]int{"rate limited": 429, "rejected": 400, "unavailable": 503}[mode]}
					}
					r.poll()
					r.wait(AgentWait("build"), AgentOwner)
					if r.agent("build").JobID != "" {
						t.Fatal("unexpected receipt")
					}
					r.m.loseReceipt = false
					r.m.offerErr = nil
					r.wake()
					if a := r.agent("build"); a.JobID != "" || a.OfferAttempts != 1 {
						t.Fatalf("wake bypassed offer pacing: %+v", a)
					}
					w06FireOfferTimer(t, r)
					r.pending("build")
					if len(r.m.keys) != 2 || r.m.keys[0] != r.m.keys[1] || len(r.m.Offers()) != 1 {
						t.Fatalf("non-idempotent retry: %v", r.m.keys)
					}
				})
			}
			for _, mode := range []string{"wrong job", "missing job", "missing outcome", "empty end"} {
				t.Run("invalid finish/"+mode, func(t *testing.T) {
					r := newItemRig(t, c)
					r.poll()
					a := r.pending("build")
					id := a.JobID
					o := &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(validProof)}
					switch mode {
					case "wrong job":
						id = "other"
					case "missing job":
						id = ""
					case "missing outcome":
						o = nil
					case "empty end":
						o.End = ""
					}
					if err := r.deliver(a, id, mesh.EventJobEnded, o); err != nil {
						t.Fatal(err)
					}
					r.pending("build")
					r.finish("build", validProof)
					r.pending("check")
				})
			}
		})
	}
}

// Losing ownership between the callback and settlement must not leave an
// open request with no matching wait. A hung callback must have a smaller
// budget than the time left on its lease, and its result must be discarded.
func TestWorkflowLeaseBoundary(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			t.Run("expired without replacement", func(t *testing.T) {
				r := newItemRig(t, c)
				ctx := t.Context()
				// The old worker unpauses before its peer claims the expired row.
				// Its token still matches, but it no longer owns settlement.
				end := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
				if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, end, r.id); err != nil {
					t.Fatal(err)
				}
				l := dueLook{aggregate: "Item", namespace: "ns", id: r.id, leaseTo: end}
				approval := Approval{Name: "accept", What: "ship", Role: "owner", Deadline: end.Add(time.Hour), AtDeadline: AtDeadlineExpire}
				said := &lookSaid{approvals: []Approval{approval}, waits: []Wait{approval.wait()}}
				after, err := c.looked(ctx, l, end.Add(-time.Second), Looking{}, said, nil, true, nil, nil, 0)
				if err != nil || !after.superseded {
					t.Errorf("expired lease accepted: superseded=%t err=%v", after.superseded, err)
				}
				if a, err := c.Approval(ctx, "Item", "ns", r.id, "accept"); err != nil || a != nil {
					t.Fatalf("late approval survived: %+v err=%v", a, err)
				}
				after, err = c.looked(ctx, l, end.Add(-time.Second), Looking{}, &lookSaid{done: true}, nil, true, nil, nil, 0)
				if err != nil || !after.superseded || after.done {
					t.Fatalf("late completion: %+v err=%v", after, err)
				}
				r.poll()
				r.pending("build")
			})
			t.Run("superseded requests", func(t *testing.T) {
				r := newItemRig(t, c)
				ctx := t.Context()
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
					if err := AskAgent(ctx, "build", AgentAsk{}); err != nil {
						t.Fatal(err)
					}
					if err := AskApproval(ctx, Approval{Name: "accept", What: "ship", Role: "owner", Deadline: time.Now().Add(time.Hour), AtDeadline: AtDeadlineExpire}); err != nil {
						t.Fatal(err)
					}
					if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, time.Now().Add(time.Hour), r.id); err != nil {
						t.Fatal(err)
					}
					return nil, nil
				}
				r.poll()
				a, err := c.Agent(ctx, "Item", "ns", r.id, "build")
				if err != nil || a != nil || len(r.m.keys) != 0 {
					t.Errorf("orphan agent: %+v err=%v", a, err)
				}
				ap, err := c.Approval(ctx, "Item", "ns", r.id, "accept")
				if err != nil || ap != nil {
					t.Errorf("orphan approval: %+v err=%v", ap, err)
				}
			})
			t.Run("callback stalled", func(t *testing.T) {
				r := newItemRig(t, c)
				ctx := t.Context()
				end := time.Now().UTC().Add(500 * time.Millisecond).Truncate(time.Microsecond)
				if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, end, r.id); err != nil {
					t.Fatal(err)
				}
				called := false
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
					called = true
					if deadline, ok := ctx.Deadline(); !ok || !deadline.Before(end) {
						t.Fatal("callback can outlive lease")
					}
					<-ctx.Done()
					LookDone(ctx)
					return nil, nil
				}
				err := c.runLook(ctx, dueLook{aggregate: "Item", namespace: "ns", id: r.id, leaseTo: end}, time.Now(), time.Now())
				if !called || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("stalled callback returned %v", err)
				}
				d, ok, err := c.LoopDue(ctx, "Item", "ns", r.id)
				if err != nil || !ok || d.Failures != 1 {
					t.Fatalf("lost timeout: %+v err=%v", d, err)
				}
			})
		})
	}
}

// Put a new approval exactly between the deadline reader and its write.
type approvalRaceStore struct {
	Storage
	replace func()
}

func (s *approvalRaceStore) Exec(ctx context.Context, query string, args ...any) (CommandTag, error) {
	if s.replace != nil && strings.Contains(query, "UPDATE loom_approvals") {
		replace := s.replace
		s.replace = nil
		replace()
	}
	return s.Storage.Exec(ctx, query, args...)
}

type failedApprovalRead struct{ Storage }

func (s failedApprovalRead) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	if strings.Contains(query, "FROM loom_approvals") {
		return nil, errors.New("test approval read failed")
	}
	return s.Storage.Query(ctx, query, args...)
}

func TestWorkflowOwnership(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ctx := t.Context()
			def := c.reg.Aggregates[0]
			approval := Approval{Name: "ship", What: "release", Role: "owner", Deadline: time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond), AtDeadline: AtDeadlineReject}
			for _, action := range []string{"done", "stop", "end"} {
				t.Run("open requests/"+action, func(t *testing.T) {
					r := newItemRig(t, c)
					r.poll()
					r.pending("build")
					if err := c.AskApproval(ctx, "Item", "ns", r.id, approval); err != nil {
						t.Fatal(err)
					}
					def.Look = func(ctx context.Context) ([]Command, error) {
						switch action {
						case "done":
							LookDone(ctx)
						case "stop":
							StopWaiting(ctx, AgentWait("build"))
							StopWaiting(ctx, approvalWait("ship"))
						case "end":
							for _, name := range []string{AgentWait("build"), approvalWait("ship")} {
								if err := c.EndWait(ctx, "Item", "ns", r.id, name); err == nil {
									t.Errorf("removed managed wait %s", name)
								}
							}
						}
						return nil, nil
					}
					r.wake()
					d, ok, err := c.LoopDue(ctx, "Item", "ns", r.id)
					if err != nil || !ok || !holdsWait(d.Waits, AgentWait("build")) || !holdsWait(d.Waits, approvalWait("ship")) {
						t.Fatalf("managed waits lost: %v (%v)", d.Waits, err)
					}
				})
			}
			t.Run("preparation errors park", func(t *testing.T) {
				r := newItemRig(t, c)
				db := c.db
				defer func() { c.db = db }()
				c.db = failedApprovalRead{db}
				r.poll()
				r.wake()
				d, ok, err := c.LoopDue(ctx, "Item", "ns", r.id)
				if err != nil || !ok || !d.Parked || d.Failures != 2 || !strings.Contains(d.LastError, "approval read failed") {
					t.Fatalf("not parked: %+v err=%v", d, err)
				}
			})
			t.Run("finish wins over stale reask", func(t *testing.T) {
				r := newItemRig(t, c)
				r.poll()
				a := r.pending("build")
				def.Look = func(ctx context.Context) ([]Command, error) {
					if err := AskAgent(ctx, "build", AgentAsk{}); err != nil {
						return nil, err
					}
					if err := r.m.Finish(ctx, a.JobID, json.RawMessage(validProof)); err != nil {
						t.Fatal(err)
					}
					return nil, nil
				}
				r.wake()
				if got := r.agent("build"); got.Status != AgentFinished || got.Attempt != 1 || len(r.m.Offers()) != 1 {
					t.Fatalf("completion replaced: %+v", got)
				}
			})
			t.Run("answer wins over stale reask", func(t *testing.T) {
				r := newItemRig(t, c)
				if err := c.AskApproval(ctx, "Item", "ns", r.id, approval); err != nil {
					t.Fatal(err)
				}
				def.Look = func(ctx context.Context) ([]Command, error) {
					if err := AskApproval(ctx, approval); err != nil {
						return nil, err
					}
					_, err := c.AnswerApproval(WithMeta(ctx, Metadata{Actor: "reviewer"}), "Item", "ns", r.id, "ship", ApprovalAnswer{Approve: true, Roles: []string{"owner"}})
					if err != nil {
						t.Fatal(err)
					}
					return nil, nil
				}
				r.poll()
				a, err := c.Approval(ctx, "Item", "ns", r.id, "ship")
				if err != nil || a == nil || a.Status != ApprovalApproved || a.AnsweredBy != "reviewer" {
					t.Fatalf("answer lost: %+v (%v)", a, err)
				}
				if d, ok, err := c.LoopDue(ctx, "Item", "ns", r.id); err != nil || !ok || len(d.Waits) != 0 {
					t.Fatalf("stale wait: %+v (%v)", d, err)
				}
			})
			t.Run("deadline cannot approve replacement", func(t *testing.T) {
				r := newItemRig(t, c)
				old := approval
				old.Deadline = time.Now().UTC().Add(-time.Hour)
				old.AtDeadline = AtDeadlineApprove
				if err := c.AskApproval(ctx, "Item", "ns", r.id, old); err != nil {
					t.Fatal(err)
				}
				db := c.db
				defer func() { c.db = db }()
				c.db = &approvalRaceStore{Storage: db, replace: func() {
					if err := c.AskApproval(ctx, "Item", "ns", r.id, approval); err != nil {
						t.Fatal(err)
					}
				}}
				if err := c.settleAtDeadline(ctx, "Item", "ns", r.id, time.Now(), []Wait{old.wait()}); err != nil {
					t.Fatal(err)
				}
				a, err := c.Approval(ctx, "Item", "ns", r.id, "ship")
				if err != nil || a == nil || a.Status != ApprovalOpen || !a.Deadline.Equal(approval.Deadline) {
					t.Fatalf("replacement changed: %+v (%v)", a, err)
				}
			})
			t.Run("slow batch tail", func(t *testing.T) {
				r := newItemRig(t, c)
				end := time.Now().UTC().Add(3 * time.Second).Truncate(time.Microsecond)
				if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, end, r.id); err != nil {
					t.Fatal(err)
				}
				called := false
				def.Look = func(ctx context.Context) ([]Command, error) {
					called = true
					deadline, ok := ctx.Deadline()
					if !ok || time.Until(deadline) < loopLease/2 {
						t.Error("inherited spent lease")
					}
					LookDone(ctx)
					return nil, nil
				}
				if err := c.look(ctx, dueLook{aggregate: "Item", namespace: "ns", id: r.id, leaseTo: end}); err != nil || !called {
					t.Fatalf("tail not processed: %v", err)
				}
				r.assertReady()
			})
			t.Run("invalid request backs off", func(t *testing.T) {
				r := newItemRig(t, c)
				def.Look = func(ctx context.Context) ([]Command, error) {
					return nil, AskAgent(ctx, "build", AgentAsk{Refs: json.RawMessage(`{`)})
				}
				r.poll()
				if d, ok, err := c.LoopDue(ctx, "Item", "ns", r.id); err != nil || !ok || d.Failures != 1 || d.LastError == "" {
					t.Fatalf("missing failure: %+v (%v)", d, err)
				}
			})
		})
	}
}

// PostgreSQL rejects NUL in JSONB and text even though encoding/json accepts
// it. An unsuccessful settlement must not roll back its own retry counter.
func TestWorkflowRejectedWrite(t *testing.T) {
	c := workflowClient(t, "postgres")
	for _, kind := range []string{"agent", "approval"} {
		t.Run(kind, func(t *testing.T) {
			r := newItemRig(t, c)
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				if kind == "approval" {
					return nil, AskApproval(ctx, Approval{Name: "check", What: "bad\x00data", Role: "owner", Deadline: time.Now().Add(time.Hour), AtDeadline: AtDeadlineExpire})
				}
				return nil, AskAgent(ctx, "build", AgentAsk{Refs: json.RawMessage(`{"bad":"\u0000"}`)})
			}
			for attempt := 1; attempt <= 2; attempt++ {
				r.wake()
				d, ok, err := c.LoopDue(t.Context(), "Item", "ns", r.id)
				if err != nil || !ok || d.Failures != attempt || d.LastError == "" || d.Parked != (attempt == 2) || len(r.m.keys) != 0 {
					t.Fatalf("attempt %d: %+v err=%v", attempt, d, err)
				}
			}
		})
	}
}

// The claim clock just reached the deadline. Subsequent database reads are
// behind it, as after a backwards clock step. The wait and its request must
// expire together even if a later read would still consider the job open.
func TestWorkflowAgentExpiryClockStep(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			ctx := t.Context()
			c := workflowClient(t, store)
			r := newItemRig(t, c)
			r.poll()
			a := r.pending("build")
			d, ok, err := c.LoopDue(ctx, "Item", "ns", r.id)
			if err != nil || !ok {
				t.Fatalf("read due: %v %v", ok, err)
			}
			start := a.Deadline
			claim := dueLook{aggregate: "Item", namespace: "ns", id: r.id, state: d.LoopState, leaseTo: start.Add(loopLease)}
			if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, claim.leaseTo, r.id); err != nil {
				t.Fatal(err)
			}
			if err := c.runLook(ctx, claim, start, time.Now()); err != nil {
				t.Fatal(err)
			}
			if got := r.agent("build"); got.Status != AgentExpired || got.EndedAt == nil || !got.EndedAt.Equal(start) {
				d, _, _ := c.LoopDue(ctx, "Item", "ns", r.id)
				t.Fatalf("after deadline: status=%s ended=%v waits=%v", got.Status, got.EndedAt, d.Waits)
			}
			r.wait("resolve:build", "delivery")
			if _, ok := r.m.Cancelled(a.JobID); !ok {
				t.Fatal("job not cancelled")
			}
		})
	}
}
