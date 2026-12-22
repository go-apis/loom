package loom

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/go-apis/loom/mesh"
)

func TestWorkflowW06AgentOfferRapidWakes(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := newItemRig(t, workflowClient(t, store))
		r.m.offerErr = &mesh.APIError{Status: http.StatusTooManyRequests}
		r.poll()
		retryAt := w06OfferTimer(t, r)
		r.restart()
		for range AgentOfferLimit + 2 {
			if err := r.c.WakeLoop(t.Context(), "Item", "ns", r.id); err != nil {
				t.Fatal(err)
			}
			r.poll()
		}
		a := r.agent("build")
		if a.OfferAttempts != 1 || len(r.m.keys) != 1 {
			t.Fatalf("rapid wakes spent the offer budget: attempts=%d calls=%d, want 1 each", a.OfferAttempts, len(r.m.keys))
		}
		if f := a.Failure(); f == nil || f.Class != FailureCapacity || !f.RetryAt.Equal(retryAt) || !w06OfferTimer(t, r).Equal(retryAt) {
			t.Fatalf("wakes changed the retry schedule: %+v", a)
		}
	})
}

func TestWorkflowW06AgentOfferRecovery(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, tc := range []struct {
			name      string
			err       error
			uncertain bool
		}{
			{"definite refusal", &mesh.APIError{Status: http.StatusForbidden}, false},
			{"outage", errors.New("synthetic provider outage"), true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := newItemRig(t, workflowClient(t, store))
				r.m.offerErr = tc.err
				r.poll()
				original := r.agent("build")
				for range AgentOfferLimit - 1 {
					w06FireOfferTimer(t, r)
				}
				a := r.agent("build")
				if a.OfferAttempts != AgentOfferLimit || a.JobID != "" || a.OfferUncertain != tc.uncertain {
					t.Fatalf("retry budget did not exhaust: %+v", a)
				}
				if f := a.Failure(); f == nil || f.Owner != AgentOwner || !f.RetryAt.Equal(w06OfferTimer(t, r)) ||
					(tc.uncertain && f.Code != "offer_acceptance_unknown") || (!tc.uncertain && f.Class != FailurePermission) {
					t.Fatalf("incorrect failure after fast retries: %v", f)
				}
				if wait := time.Until(*a.OfferRetryAt); wait < 20*time.Second || wait > 31*time.Second {
					t.Fatalf("slow probe is due in %s, want about 30s", wait)
				}
				if tc.uncertain {
					// The outage outlives three eligible looks and one slow probe.
					w06FireOfferTimer(t, r)
					if latest := r.agent("build"); !latest.OfferUncertain || latest.OfferAttempts != AgentOfferLimit+1 || latest.JobID != "" {
						t.Fatalf("exhaustion resolved external ambiguity: %+v", latest)
					}
				}
				retryAt := w06OfferTimer(t, r)
				r.restart()
				r.m.offerErr = nil
				r.wake()
				if recovered := r.agent("build"); recovered.JobID != "" || !w06OfferTimer(t, r).Equal(retryAt) {
					t.Fatalf("probe ran ahead of its durable timer: %+v", recovered)
				}
				w06FireOfferTimer(t, r)
				a = r.agent("build")
				if a.JobID == "" || a.Attempt != original.Attempt || !a.Deadline.Equal(original.Deadline) || len(r.m.Offers()) != 1 ||
					a.OfferUncertain || a.OfferFailure != nil || a.OfferRetryAt != nil {
					t.Fatalf("open offer did not recover before its deadline on the same attempt: job=%q attempt=%d calls=%d", a.JobID, a.Attempt, len(r.m.keys))
				}
				for _, key := range r.m.keys {
					if key != original.IdempotencyKey(r.c.reg.Service) {
						t.Fatal("recovery changed the provider key")
					}
				}
				if next, err := r.c.Agent(t.Context(), "Item", "ns", r.id, "check"); err != nil || next != nil {
					t.Fatalf("offer receipt advanced the candidate: %+v %v", next, err)
				}
				r.finish("build", itemProof("A"))
				r.pending("check")
				t.Log("offer failed → paced retries → same key accepted after restart → valid finalization started the next check")
			})
		}
	})
}

func w06OfferTimer(t *testing.T, r *itemRig) time.Time {
	t.Helper()
	a := r.agent("build")
	due, ok, err := r.c.LoopDue(t.Context(), "Item", "ns", r.id)
	if err != nil || !ok || due.Failures != 0 || due.Parked || a.OfferRetryAt == nil || !due.NextLook.Equal(*a.OfferRetryAt) || !due.NextLook.Before(a.Deadline) {
		t.Fatalf("want a durable offer retry before the deadline: agent=%+v loop=%+v err=%v", a, due, err)
	}
	return due.NextLook
}

func w06FireOfferTimer(t *testing.T, r *itemRig) {
	t.Helper()
	w06OfferTimer(t, r)
	// Simulate both clocks crossing the recorded time and let the normal
	// loop poll recover it, without a wake, event or deadline change.
	past := nowUTC().Add(-time.Minute)
	w05Exec(t, r.c, `UPDATE loom_agents SET offer_retry_at=$1 WHERE aggregate_id=$2 AND name='build'`, past, r.id)
	w05Exec(t, r.c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, r.id)
	r.poll()
}

type w06TokenSource func(context.Context) (string, error)

func (f w06TokenSource) Token(ctx context.Context) (string, error) { return f(ctx) }

type w06Transport func(*http.Request) (*http.Response, error)

func (f w06Transport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestWorkflowW06AgentOfferTokenFailure(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := newItemRig(t, workflowClient(t, store))
		cause := errors.New("synthetic token failure")
		r.c.mesh = &mesh.HTTPClient{
			BaseURL: "https://mesh.invalid",
			Tokens:  w06TokenSource(func(context.Context) (string, error) { return "", cause }),
			HTTP: &http.Client{Transport: w06Transport(func(*http.Request) (*http.Response, error) {
				t.Error("request reached the transport after token acquisition failed")
				return nil, errors.New("unexpected transmission")
			})},
		}
		r.poll()
		r.restart()
		a := r.agent("build")
		if f := a.Failure(); a.OfferUncertain || a.JobID != "" || f == nil || f.Class != FailurePermission || f.Code != "offer_product_token" || !f.RetryAt.Equal(w06OfferTimer(t, r)) {
			t.Fatalf("pre-send token failure: uncertain=%t failure=%v, want definite permission failure", a.OfferUncertain, f)
		}
	})
}

func TestWorkflowW06AgentOfferRetryMigration(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := newItemRig(t, workflowClient(t, store))
		r.m.offerErr = &mesh.APIError{Status: http.StatusForbidden}
		r.poll()
		for range AgentOfferLimit - 1 {
			w06FireOfferTimer(t, r)
		}
		original := r.agent("build")
		w05Exec(t, r.c, `ALTER TABLE loom_agents DROP COLUMN offer_retry_at`)
		r.restart()
		for range 2 {
			if err := r.c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		a := r.agent("build")
		if f := a.Failure(); a.OfferRetryAt != nil || a.OfferAttempts != AgentOfferLimit || f == nil || f.Class != FailurePermission {
			t.Fatalf("migration changed the prior provider observation: %+v", a)
		}
		r.m.offerErr = nil
		r.wake()
		a = r.pending("build")
		if a.Attempt != original.Attempt || !a.Deadline.Equal(original.Deadline) || len(r.m.Offers()) != 1 ||
			r.m.keys[len(r.m.keys)-1] != original.IdempotencyKey(r.c.reg.Service) {
			t.Fatalf("migration lost the exhausted offer: %+v", a)
		}
	})
}

func BenchmarkWorkflowW06AgentOffer(b *testing.B) {
	stores := []string{"sqlite", "postgres"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = []string{"sqlite"}
	}
	for _, store := range stores {
		b.Run(store, func(b *testing.B) {
			for _, rejected := range []bool{false, true} {
				name := "accepted"
				if rejected {
					name = "paced"
				}
				b.Run(name, func(b *testing.B) {
					c := workflowClient(b, store)
					provider := &faultMesh{}
					c.mesh, c.meshTenant = provider, "test"
					def := c.reg.Aggregates[0]
					def.Agents = []AgentDef{{Name: "build", Kind: "build", Deadline: 10 * time.Minute}}
					def.Look = func(ctx context.Context) ([]Command, error) { return nil, AskAgent(ctx, "build", AgentAsk{}) }
					past := nowUTC().Add(-time.Minute)
					id := seedWorkflow(b, c, past)
					if rejected {
						provider.offerErr = &mesh.APIError{Status: http.StatusTooManyRequests}
						// Keep the expected setup warning out of the benchmark result line.
						logger := c.log
						c.log = slog.New(slog.DiscardHandler)
						pollWorkflow(b, c, 1, 1)
						c.log = logger
						w05Exec(b, c, `UPDATE loom_agents SET offer_retry_at=$1 WHERE aggregate_id=$2`, nowUTC().Add(5*time.Minute), id)
					}
					b.ReportAllocs()
					for b.Loop() {
						if rejected {
							w05Exec(b, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, id)
						} else {
							seedWorkflow(b, c, past)
						}
						pollWorkflow(b, c, 1, 1)
					}
					if rejected && len(provider.keys) != 1 {
						b.Fatalf("paced look sent %d offers, want 1 total", len(provider.keys))
					}
				})
			}
		})
	}
}
