package e2e_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/loomtest"
)

// TestResourcesOnRealTime stays on real time to prove that the timers a
// service really has do fire: a client from loom.New, the store's own clock,
// and nothing that moves time on. Every step below waits for one of them. The
// other resource tests here simulate time, and would pass if none fired.
// With TestAWatchedExitWakesTheLoop these are all that wait in real time.
func TestResourcesOnRealTime(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newRealTimeLease(t, store.Own(t), time.Minute, false)
		h.fresh = 0 // the default, so that looks observe
		h.stop = 10 * time.Second
		h.backend.FailStarts(1)
		var stops atomic.Int64
		h.backend.stop = func(context.Context, loom.ResourceHandle) error {
			if stops.Add(1) == 1 {
				return errors.New("not yet")
			}
			return nil
		}
		c, _ := h.open(t, true)

		// Start: the first try fails, and only the runner's ticker brings the
		// second, once the store's clock has passed the retry time.
		pod := h.sees(t, loom.ResourceRunning)
		if took := pod.StartedAt.Sub(pod.OpenedAt); took < loom.LoopBackoff(1) {
			t.Fatalf("running after %s: the retry did not wait %s", took, loom.LoopBackoff(1))
		}
		h.heard(t, "started")
		h.backend.want(t, 2, 1)

		// Observe: no watcher hints at the exit, so only looks that the loop
		// runner's ticker brings can find it.
		h.backend.Kill(pod.Outside, 3)
		wantExit(t, h.sees(t, loom.ResourceExited), 3)

		// Release: the first stop fails, and only the runner's ticker brings
		// the second. The next attempt starts after that.
		h.say(func(ctx context.Context) error {
			if pod, _ := loom.LookingAt(ctx).Resource("pod"); pod.Attempt == 1 {
				return loom.Restart(ctx, "pod", loomtest.FakeResourceSpec{Template: "next"})
			}
			return nil
		})
		h.until(t, "the next pod to run", func() bool { return h.status(t, c, "pod", 2) == loom.ResourceRunning })
		if n := stops.Load(); n != 2 {
			t.Fatalf("%d stops of the first pod, want a failure and a success", n)
		}
		h.say(done)
		h.until(t, "the lease to end", func() bool {
			_, live, err := c.LoopDue(t.Context(), "Lease", h.base.Namespace, h.base.AggregateID)
			return err == nil && !live
		})
		if n := stops.Load(); n != 3 {
			t.Fatalf("%d stops, want one more", n)
		}
		for _, a := range h.attempts(t, c) {
			if a.Status != "released" {
				t.Fatalf("ended with %+v", a)
			}
		}
	})
}
