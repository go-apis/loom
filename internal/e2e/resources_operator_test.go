package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/loomtest"
)

// Whole controllers here, through the public API alone and on a simulated clock. The
// refusals, and the states that need a hand on the clock, are tested under
// the same names beside the runtime.

var errBrokenLook = &loom.WorkflowFailure{Class: loom.FailureDependency, Code: "broken", Remedy: "fix the look"}

func broken(context.Context) error { return errBrokenLook }

func (h *heldLease) owner(resource string) loom.ResourceOwner {
	return loom.ResourceOwner{Aggregate: "Lease", Namespace: h.base.Namespace, InstanceID: h.base.AggregateID, Resource: resource}
}

func targetOf(r loom.ResourceInspection) loom.ResourceTarget {
	return loom.ResourceTarget{
		ResourceOwner: loom.ResourceOwner{Aggregate: r.Aggregate, Namespace: r.Namespace, InstanceID: uuid.MustParse(r.InstanceID), Resource: r.Name},
		Incarnation:   uuid.MustParse(r.Incarnation), Attempt: r.Attempt,
	}
}

func (h *heldLease) authority(t *testing.T, c *loom.Client, evidence string) loom.ResourceAuthority {
	t.Helper()
	b, ok, err := c.ResourceBinding(t.Context())
	if err != nil || !ok {
		t.Fatalf("binding ok=%v, %v", ok, err)
	}
	return loom.ResourceAuthority{InstallationID: heldInstallation, Incarnation: b.Incarnation, Actor: "operator", Reason: "test", Evidence: evidence}
}

// attempt is the lease's attempt of this name and number, if it is retained.
func (h *heldLease) attempt(t *testing.T, c *loom.Client, name string, n int) (loom.ResourceInspection, bool) {
	t.Helper()
	for _, r := range h.attempts(t, c) {
		if r.Name == name && r.Attempt == n {
			return r, true
		}
	}
	return loom.ResourceInspection{}, false
}

func (h *heldLease) status(t *testing.T, c *loom.Client, name string, n int) string {
	t.Helper()
	r, _ := h.attempt(t, c, name, n)
	return r.Status
}

func (h *heldLease) parks(t *testing.T, c *loom.Client) {
	t.Helper()
	h.until(t, "the lease to park", func() bool {
		due, ok, err := c.LoopDue(t.Context(), "Lease", h.base.Namespace, h.base.AggregateID)
		return err == nil && ok && due.Parked
	})
}

func (h *supervised) letRestart(yes bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.restart = yes
}

func TestResourceParkedRelease(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newSupervised(t, store.Own(t))
		ctx := t.Context()
		// The node revokes the pod from its own look, by the operator's path.
		var client *loom.Client
		revoke := make(chan loom.ResourceTarget, 1)
		revoked := make(chan error, 1)
		extend := h.extend
		h.extend = func(r *loom.Registry) {
			extend(r)
			node := r.Aggregates[len(r.Aggregates)-1]
			look := node.Look
			node.Look = func(ctx context.Context) ([]loom.Command, error) {
				select {
				case target := <-revoke:
					_, err := client.ReleaseResource(ctx, target, "Node", "lease revoked")
					revoked <- err
				default:
				}
				return look(ctx)
			}
		}
		c, stop := h.open(t, true)
		client = c
		h.both(t)
		h.say(broken)
		h.parks(t, c)
		looks := h.looksMade()
		pod, _ := h.attempt(t, c, "pod", 1)
		revoke <- targetOf(pod)
		if err := await(t, h.heldLease, "the revocation", revoked); err != nil {
			t.Fatal(err)
		}
		h.until(t, "the pod to be released", func() bool { return h.status(t, c, "pod", 1) == "released" })
		if n := h.looksMade(); n != looks {
			t.Fatalf("%d looks at a parked lease", n-looks)
		}

		stop()
		c = h.client(t, true)
		client = c
		h.start(t, c)
		h.say(holdEgressAndPod)
		h.letRestart(true)
		h.until(t, "refused holds", func() bool { return h.looksMade() >= looks+2 })
		h.letRestart(false)
		if _, opened := h.attempt(t, c, "pod", 2); opened || h.status(t, c, "egress", 1) != loom.ResourceRunning {
			t.Fatalf("after RestartChild %+v", h.attempts(t, c))
		}
		barrier, err := c.ResourceBarrier(ctx, h.owner("pod"))
		if err != nil || !barrier.Barred || barrier.Generation != 1 {
			t.Fatalf("barrier %+v, %v", barrier, err)
		}
		if _, err := c.ReauthorizeResource(ctx, h.owner("pod"), barrier.Generation+1, h.authority(t, c, "grant-1")); err == nil {
			t.Fatal("cleared with another generation")
		}
		if _, err := c.ReauthorizeResource(ctx, h.owner("pod"), barrier.Generation, h.authority(t, c, "grant-1")); err != nil {
			t.Fatal(err)
		}
		h.letRestart(true)
		h.until(t, "the next attempt to run", func() bool { return h.status(t, c, "pod", 2) == loom.ResourceRunning })
		if n := h.backend.starts(); n != 3 {
			t.Fatalf("%d starts, want the egress and two pods", n)
		}
	})
}

func TestResourceOperator(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newSupervised(t, store.Own(t))
		h.timeout = 4 * time.Second // the start's deadline, with time for a wrong replay
		ctx := t.Context()
		h.backend.start = func(context.Context, int, loom.ResourceKey, json.RawMessage) (loom.ResourceHandle, error) {
			return loom.ResourceHandle{}, errors.New("sentinel: lost reply")
		}
		h.say(holdPod)
		c, _ := h.open(t, true)
		h.until(t, "the start to need an operator", func() bool {
			pod, _ := h.attempt(t, c, "pod", 1)
			return pod.Status == "unknown" && pod.NextAction == loom.ResourceActionResolve
		})
		h.say(done)
		h.until(t, "the lease to be ending", func() bool {
			h.heldLease.mu.Lock()
			defer h.heldLease.mu.Unlock()
			return h.told.Aggregate != "" && len(h.told.Resources) == 1 && h.told.Resources[0].Status == "unknown"
		})
		h.pass(t, 2*loom.LoopSoon)
		held, err := c.HeldResources(ctx, "fake")
		if err != nil || len(held) != 1 || held[0].Status != "unknown" || held[0].Error != loom.ResourceStartUnresolved {
			t.Fatalf("held %+v, %v", held, err)
		}
		if !h.live(t, c) {
			t.Fatal("ended with an unresolved start")
		}
		auth := h.authority(t, c, "case-1")
		resolution := func() loom.ResourceResolution {
			pod, _ := h.attempt(t, c, "pod", 1)
			return loom.ResourceResolution{ResourceTarget: targetOf(pod), ClaimEpoch: pod.ClaimEpoch, Terminated: true, NoPendingLaunch: true}
		}
		unproven := resolution()
		unproven.NoPendingLaunch = false
		if err := c.ResolveResource(ctx, unproven, auth); err == nil {
			t.Fatal("resolved without proof")
		}
		// The runner goes on looking, so an epoch can be stale once read.
		h.until(t, "the resolution", func() bool { err = c.ResolveResource(ctx, resolution(), auth); return err == nil })
		h.until(t, "the lease to end", func() bool { return !h.live(t, c) })
		h.until(t, "the node to hear of it", func() bool { return strings.Join(h.childNotes(), " ") == loom.ChildDone })
		if held, err := c.HeldResources(ctx, ""); err != nil || len(held) != 0 {
			t.Fatalf("held %+v, %v", held, err)
		}
		if got := h.backend.Counts(h.backend.key(t)); got.Creations != 0 || got.Stops != 0 || h.backend.starts() != 1 {
			t.Fatalf("%+v; calls: %s", got, h.backend.log())
		}
	})
}

func TestResourceRetention(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newSupervised(t, store.Own(t))
		h.retain = time.Millisecond // everything settled is past it
		ctx := t.Context()
		c, stop := h.open(t, true)
		first := h.both(t)
		archive := func() {
			t.Helper()
			h.pass(t, 10*time.Millisecond)
			if _, err := c.ArchiveEvents(ctx, "Lease"); err != nil {
				t.Fatal(err)
			}
		}
		restarted := false // one look at a time uses it
		h.say(func(ctx context.Context) error {
			if restarted {
				return errBrokenLook
			}
			restarted = true
			return loom.Restart(ctx, "pod", loomtest.FakeResourceSpec{Template: "next"})
		})
		h.parks(t, c)
		h.until(t, "the second pod to run", func() bool { return h.status(t, c, "pod", 2) == loom.ResourceRunning })

		// The first pod is released, but nobody has been told so.
		kept := func() {
			t.Helper()
			archive()
			pod, ok := h.attempt(t, c, "pod", 1)
			if !ok || pod.Status != "released" || len(pod.Notes) != 1 || pod.Notes[0].What != "released" {
				t.Fatalf("kept %+v", h.attempts(t, c))
			}
			if _, err := c.DeleteStream(ctx, h.base.Namespace, h.base.AggregateID); err == nil {
				t.Fatal("deleted a stream that holds resources")
			}
			if h.status(t, c, "pod", 2) != loom.ResourceRunning || h.status(t, c, "egress", 1) != loom.ResourceRunning {
				t.Fatalf("held %+v", h.attempts(t, c))
			}
		}
		kept()
		stop()
		c = h.client(t, true)
		h.start(t, c)
		kept()

		h.say(holdEgressAndPod)
		h.letRestart(true)
		h.heard(t, "started", "started", "released", "started")
		archive()
		if all := h.attempts(t, c); len(all) != 2 || all[1].Attempt != 2 {
			t.Fatalf("after its note was delivered %+v", all)
		}

		h.say(done)
		h.until(t, "the lease to end", func() bool { return !h.live(t, c) })
		archive()
		if all := h.attempts(t, c); len(all) != 0 {
			t.Fatalf("a finished lease keeps %+v", all)
		}
		if _, err := c.DeleteStream(ctx, h.base.Namespace, h.base.AggregateID); err != nil {
			t.Fatal(err)
		}
		// The same id again: another attempt, under another outside name.
		h.say(holdPod)
		if err := c.Dispatch(ctx, &takeLease{h.base}); err != nil {
			t.Fatal(err)
		}
		h.until(t, "the third pod to run", func() bool { return h.status(t, c, "pod", 3) == loom.ResourceRunning })
		third, _ := h.attempt(t, c, "pod", 3)
		if all := h.attempts(t, c); len(all) != 1 || third.Outside == first.Outside {
			t.Fatalf("recreated with %+v", all)
		}
	})
}
