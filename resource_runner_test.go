package loom

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

func (d *fenceBackend) Alive(ctx context.Context, h ResourceHandle) (ResourceStatus, error) {
	if d.onAlive != nil {
		return d.onAlive(ctx, h)
	}
	return ResourceStatus{State: ResourceRunning}, nil
}

// A committed look wakes the runner. One that failed does not.
func TestAResourceTurnWakesTheRunner(t *testing.T) {
	forIntentTurns(t, func(t *testing.T, h *intentTurns) {
		in := newResourceTestInstance()
		h.run(t, in, func(ctx context.Context) ([]Command, error) {
			return h.commands(in, false), errors.Join(holdPod("job")(ctx), errors.New("failed"))
		})
		if n := len(h.resourceNudge); n != 0 {
			t.Fatal("a failed look woke the runner")
		}
		h.turn(t, in, holdPod("job"))
		if n := len(h.resourceNudge); n != 1 {
			t.Fatal("a committed look did not wake the runner")
		}
		<-h.resourceNudge
	})
}

func TestResourceLaunchClaims(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()

		t.Run("a long call keeps a short claim", func(t *testing.T) {
			defer func(d time.Duration) { resourceLease = d }(resourceLease)
			resourceLease = 100 * time.Millisecond
			f := newFence(t, store)
			f.backend.onStart = func(ResourceKey) {
				first := *f.now(t).leaseUntil
				if left := time.Until(first); left > resourceLease+resourceClaimMargin+time.Second {
					t.Errorf("an abandoned claim would last %s", left)
				}
				for deadline := time.Now().Add(20 * time.Second); !f.now(t).leaseUntil.After(first); time.Sleep(20 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Error("never renewed")
						return
					}
				}
			}
			if !f.work(t, f.Client, f.a, true, fenceStart) {
				t.Fatal("refused")
			}

			// Superseded, the call is canceled and its answer refused.
			f = newFence(t, store)
			if f.work(t, f.Client, f.a, true, func(ctx context.Context, _ ResourceDriver, _ resourceAttempt) resourceAnswer {
				f.release(t)
				select {
				case <-ctx.Done():
				case <-time.After(20 * time.Second):
					t.Error("not canceled")
				}
				return resourceAnswer{status: ResourceStarting, uncertain: true}
			}) {
				t.Fatal("a superseded start published")
			}
		})

		t.Run("a barrier stops a safe replay", func(t *testing.T) {
			f := newFence(t, store)
			f.backend.replay = true
			f.begin(t, f.claim(t, f.Client))
			f.expire(t)
			f.barrier(t, func(tx Tx) (int64, error) { return f.other.barResource(ctx, tx, f.in, "pod") })
			if ok, err := f.advanceResource(ctx, f.now(t)); ok || err != nil {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			// The claim is given up, and the loop told once.
			f.want(t, "hold/unknown epoch=3 claimed=false uncertain=true handle=false due=false notes=[unknown] wakes=1", "starts=0 creations=0 stops=0")
			if a := f.now(t); a.err != ResourceStartUnresolved {
				t.Fatalf("error %q", a.err)
			}
		})

		t.Run("too little time for another try", func(t *testing.T) {
			f := newFence(t, store)
			f.backend.startErr = &ResourceNotStarted{}
			tried := func(ago string) {
				execResource(t, f.Client, `UPDATE loom_resources SET retry_at=NULL, first_start_at=clock_timestamp() - `+ago+` * interval '1 microsecond' WHERE outside=$1`, f.a.outside)
				if ok, err := f.advanceResource(ctx, f.now(t)); !ok || err != nil {
					t.Fatalf("ok=%v err=%v", ok, err)
				}
			}
			tried("299700000") // of the default 5m
			f.want(t, "hold/requested epoch=1 claimed=false uncertain=false handle=false due=false notes=[] wakes=0", "starts=0 creations=0 stops=0")
			tried("300000000")
			f.want(t, "hold/start_failed epoch=2 claimed=false uncertain=false handle=false due=true notes=[start_failed] wakes=1", "starts=0 creations=0 stops=0")
		})

		t.Run("an unresolved start shows its action and deadline", func(t *testing.T) {
			f := newFence(t, store)
			// Its registry has the loop, or an operator would have to release it.
			f.reg.Aggregates[0].Look = func(context.Context) ([]Command, error) { return nil, nil }
			f.begin(t, f.claim(t, f.Client))
			f.expire(t)
			for _, c := range []struct{ ago, action string }{{"60", ResourceActionReconcile}, {"301", ResourceActionResolve}} {
				execResource(t, f.Client, `UPDATE loom_resources SET retry_at=NULL, first_start_at=clock_timestamp() - `+c.ago+` * interval '1 second' WHERE outside=$1`, f.a.outside)
				if ok, err := f.advanceResource(ctx, f.now(t)); !ok || err != nil {
					t.Fatalf("ok=%v err=%v", ok, err)
				}
				all, err := f.Resources(ctx, f.in.aggregate, f.in.namespace, f.in.id)
				if err != nil || len(all) != 1 {
					t.Fatalf("%+v %v", all, err)
				}
				a := f.now(t)
				if r := all[0]; r.Status != ResourceUnknown || r.Error != ResourceStartUnresolved || r.NextAction != c.action ||
					r.Deadline == nil || !r.Deadline.Equal(a.firstStartAt.Add(resourceStartTimeout)) {
					t.Fatalf("after %ss: %+v", c.ago, r)
				}
				// It is looked for again, at most LoopEvery from now.
				if a.retryAt == nil || time.Until(*a.retryAt) > LoopEvery+time.Second {
					t.Fatalf("next probe %v", a.retryAt)
				}
			}
			f.want(t, "hold/unknown epoch=3 claimed=false uncertain=true handle=false due=false notes=[unknown] wakes=1", "starts=0 creations=0 stops=0")
		})

		t.Run("a restored instance is only probed", func(t *testing.T) {
			f := newFence(t, store)
			execResource(t, f.Client, `UPDATE loom_resources SET status='unknown', handle='{"id":9}' WHERE outside=$1`, f.a.outside)
			if ok, err := f.advanceResource(ctx, f.now(t)); !ok || err != nil {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			f.want(t, "hold/running epoch=1 claimed=false uncertain=false handle=true due=false notes=[started] wakes=1", "starts=0 creations=0 stops=0")
		})

		t.Run("the lanes", func(t *testing.T) {
			f := newFence(t, store)
			lanes := func() string {
				var in []string
				for i, only := range resourceLanes {
					due, err := f.dueResourceAttempts(ctx, 1000, only)
					if err != nil {
						t.Fatal(err)
					}
					for _, a := range due {
						if a.outside == f.a.outside {
							in = append(in, []string{"launch", "reconcile", "release"}[i])
						}
					}
				}
				return strings.Join(in, " ")
			}
			if got := lanes(); got != "launch" {
				t.Fatalf("requested: %q", got)
			}
			f.begin(t, f.claim(t, f.Client))
			f.expire(t)
			if got := lanes(); got != "reconcile" {
				t.Fatalf("abandoned: %q", got)
			}
			f.release(t)
			if got := lanes(); got != "release" {
				t.Fatalf("released: %q", got)
			}
		})
	})
}
