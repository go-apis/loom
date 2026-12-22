package loom

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/go-apis/loom/mesh"
)

// Synthetic reports only. Evidence is a reference, not an attestation verifier.
func itemProof(tree string) string {
	return fmt.Sprintf(`{"tree":%q,"evidence":"report","passed":true,"findings":[]}`, tree)
}
func nftProof(tree, severity string, passed bool) string {
	return fmt.Sprintf(`{"tree":%q,"passed":%t,"evidence":"nft-report","findings":[{"id":"F0","severity":"low"},{"id":"F1","severity":%q,"issue":"latency over budget"}]}`, tree, passed, severity)
}

func (r *itemRig) throughReview(tree string) {
	r.t.Helper()
	for _, stage := range []string{"build", "check", "review"} {
		r.finish(stage, itemProof(tree))
	}
}
func (r *itemRig) assertReady() {
	r.t.Helper()
	if _, ok, err := r.c.LoopDue(r.t.Context(), "Item", "ns", r.id); err != nil || ok {
		r.t.Fatalf("item not ready for integration: active=%v err=%v", ok, err)
	}
}

// Recreate the client on the same store. The only durable input to the new
// runner is what the previous one committed, not a remembered next action.
func (r *itemRig) restart() {
	r.t.Helper()
	old := r.c
	cfg := Config{Registry: old.reg, Generation: -1, DB: old.pool, SQLitePath: old.sqlitePath, Mesh: r.m, MeshTenant: "test", MeshHookSecret: r.m.Secret, LoopFailureLimit: 2}
	next, err := New(cfg)
	if err != nil {
		r.t.Fatal(err)
	}
	if s, ok := next.db.(*sqliteStorage); ok {
		r.t.Cleanup(func() { s.db.Close() })
	}
	r.c = next
	r.m.Hook = next.MeshHook()
}

func TestWorkflowNFT(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			for _, severity := range []string{"high", " CRITICAL "} {
				t.Run(strings.TrimSpace(severity)+" returns to build", func(t *testing.T) {
					r := newItemRig(t, c)
					r.poll()
					r.throughReview("candidate")
					nft := r.pending("nft")
					// Even a reviewer reporting passed:true cannot waive a blocking finding.
					red := json.RawMessage(nftProof("candidate", severity, true))
					if err := r.m.Finish(t.Context(), nft.JobID, red); err != nil {
						t.Fatal(err)
					}
					// No notification, PR comment or in-memory continuation is required.
					r.restart()
					r.poll()
					build := r.pending("build")
					if build.Attempt != 2 || len(r.m.Offers()) != 5 {
						t.Fatalf("wanted one repair build: %+v", build)
					}
					var brief struct {
						RejectedTree string `json:"rejected_tree"`
						Findings     []struct{ ID, Issue string }
					}
					if err := json.Unmarshal(r.m.Offers()[4].Refs, &brief); err != nil || brief.RejectedTree != "candidate" || len(brief.Findings) != 1 || brief.Findings[0].ID != "F1" || brief.Findings[0].Issue != "latency over budget" {
						t.Fatalf("repair brief: %+v err=%v", brief, err)
					}
					if err := r.deliver(nft, nft.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFinished, Result: red}); err != nil {
						t.Fatal(err)
					}
					r.wake()
					if r.pending("build").JobID != build.JobID || len(r.m.keys) != 5 {
						t.Fatal("duplicate red created another repair")
					}
					r.throughReview("fixed")
					fresh := r.pending("nft")
					if fresh.Attempt != 2 || fresh.JobID == nft.JobID {
						t.Fatal("reused old verdict")
					}
					if err := r.deliver(nft, nft.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(itemProof("candidate"))}); err != nil {
						t.Fatal(err)
					}
					r.pending("nft")
					r.finish("nft", itemProof("fixed"))
					r.assertReady()
					if len(r.m.Offers()) != 8 {
						t.Fatalf("expected exactly two rounds, got %d jobs", len(r.m.Offers()))
					}
				})
			}
			for _, tc := range []struct{ name, result string }{
				{"no report", ""}, {"no verdict", `{"tree":"candidate","evidence":"report","findings":[]}`},
				{"findings omitted", `{"tree":"candidate","evidence":"report","passed":true}`},
				{"unknown severity", nftProof("candidate", "unknown", true)},
				{"stale red", nftProof("obsolete", "critical", false)}, {"stale green", itemProof("obsolete")},
			} {
				t.Run(tc.name, func(t *testing.T) {
					r := newItemRig(t, c)
					r.poll()
					r.throughReview("candidate")
					r.finish("nft", tc.result)
					r.wait("resolve:nft", "delivery")
					if len(r.m.Offers()) != 4 {
						t.Fatal("invalid report caused a blind retry")
					}
				})
			}
			t.Run("advisory findings", func(t *testing.T) {
				r := newItemRig(t, c)
				r.poll()
				r.throughReview("candidate")
				r.finish("nft", nftProof("candidate", "medium", true))
				r.assertReady()
			})
			t.Run("unchanged repair", func(t *testing.T) {
				r := newItemRig(t, c)
				r.poll()
				r.throughReview("candidate")
				r.finish("nft", nftProof("candidate", "high", false))
				r.finish("build", itemProof("candidate"))
				r.wait("resolve:build", "delivery")
				if len(r.m.Offers()) != 5 {
					t.Fatal("retested an unchanged tree")
				}
			})
			t.Run("bounded rework", func(t *testing.T) {
				r := newItemRig(t, c)
				r.poll()
				for _, tree := range []string{"candidate", "repair1", "repair2"} {
					r.throughReview(tree)
					r.finish("nft", nftProof(tree, "critical", false))
				}
				r.wait("resolve:nft", "delivery")
				r.restart()
				r.wake()
				r.wait("resolve:nft", "delivery")
				if len(r.m.Offers()) != 12 {
					t.Fatal("third red must escalate, not retry")
				}
			})
			t.Run("nft did not finalize", func(t *testing.T) {
				r := newItemRig(t, c)
				r.poll()
				r.throughReview("candidate")
				a := r.pending("nft")
				r.overdue(a)
				r.poll()
				r.wait("resolve:nft", "delivery")
				if r.agent("build").Attempt != 1 {
					t.Fatal("missing report charged to builder")
				}
			})
		})
	}
}
