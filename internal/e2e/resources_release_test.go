package e2e_test

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/loomtest"
)

// Whole controllers release, restart and finish here, on a simulated clock. The
// states and times that need a hand on the clock are tested under the same
// names beside the runtime.

// supervised is a lease with an egress beside its pod and a node over it.
type supervised struct {
	*heldLease
	node loom.CommandBase

	mu      sync.Mutex
	child   []loom.ChildNote // every note the node was told
	restart bool             // the node restarts a parked lease
	stopped []string         // resource names, as each Stop began
	names   map[string]string
}

func newSupervised(t *testing.T, store e2e.ResourceStore) *supervised {
	h := &supervised{heldLease: newHeldLease(t, store, time.Minute, false), names: map[string]string{}}
	h.node = loom.CommandBase{Namespace: h.base.Namespace, AggregateID: uuid.New()}
	h.extend = func(r *loom.Registry) {
		lease := r.Aggregates[0]
		lease.Resources = append(lease.Resources, loom.ResourceDef{Name: "egress", Driver: "fake", StartTimeout: h.timeout, StopTimeout: cmp.Or(h.stop, time.Second)})
		lease.Parent = &loom.ParentDef{Aggregate: "Node", ID: func(loom.AggregateState) any { return h.node.AggregateID }}
		r.Events = append(r.Events, &loom.EventDef{Name: "NodeOpened", SchemaVersion: 1, New: func() any { return &nodeOpened{} }})
		r.Aggregates = append(r.Aggregates, &loom.AggregateDef{
			Name: "Node", NewState: func() loom.AggregateState { return &nodeState{} },
			Look: func(ctx context.Context) ([]loom.Command, error) {
				h.mu.Lock()
				defer h.mu.Unlock()
				told := loom.LookingAt(ctx)
				h.child = append(h.child, told.ChildNotes...)
				for _, child := range told.Children {
					if child.Parked && h.restart {
						loom.RestartChild(ctx, child.ChildRef)
					}
				}
				loom.LookAgain(ctx, 200*time.Millisecond)
				return nil, nil
			},
		})
	}
	h.backend.stop = func(_ context.Context, r loom.ResourceHandle) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.stopped = append(h.stopped, h.names[r.Key.Name])
		return nil
	}
	h.say(holdEgressAndPod)
	return h
}

func holdEgressAndPod(ctx context.Context) error {
	return errors.Join(loom.Hold(ctx, "egress", loomtest.FakeResourceSpec{Template: "proxy"}), holdPod(ctx))
}

func done(ctx context.Context) error { loom.LookDone(ctx); return nil }

// both waits until both resources run.
func (h *supervised) both(t *testing.T) (pod loom.ResourceRecord) {
	t.Helper()
	h.until(t, "both to run", func() bool {
		h.heldLease.mu.Lock()
		defer h.heldLease.mu.Unlock()
		running := 0
		for _, r := range h.told.Resources {
			if r.Status == loom.ResourceRunning {
				running++
			}
		}
		return running == 2
	})
	h.heldLease.mu.Lock()
	defer h.heldLease.mu.Unlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.told.Resources {
		h.names[r.Outside] = r.Name
	}
	pod, _ = h.told.Resource("pod")
	return pod
}

func (h *supervised) live(t *testing.T, c *loom.Client) bool {
	t.Helper()
	_, ok, err := c.LoopDue(t.Context(), "Lease", h.base.Namespace, h.base.AggregateID)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func (h *supervised) looksMade() int {
	h.heldLease.mu.Lock()
	defer h.heldLease.mu.Unlock()
	return h.looks
}

// childNotes is what the node was told of the lease, in order.
func (h *supervised) childNotes() (what []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, n := range h.child {
		what = append(what, n.What)
	}
	return what
}

// ends waits for the lease to end, and checks that everything was released
// by then, in this order of stops, and that the node hears of it once.
func (h *supervised) ends(t *testing.T, c *loom.Client, stops []string, notes ...string) {
	t.Helper()
	h.until(t, "the lease to end", func() bool { return !h.live(t, c) })
	for _, a := range h.attempts(t, c) {
		if a.Status != "released" || a.EndedAt == nil {
			t.Fatalf("ended with %+v", a)
		}
	}
	h.until(t, "the node to hear of it", func() bool { return len(h.childNotes()) >= len(notes) })
	h.pass(t, 2*loom.LoopSoon)
	if got := h.childNotes(); !slices.Equal(got, notes) {
		t.Fatalf("the node was told %v, want %v", got, notes)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !slices.Equal(h.stopped, stops) {
		t.Fatalf("stopped %v, want %v", h.stopped, stops)
	}
	left, err := h.backend.List(t.Context(), loom.ResourceScope{InstallationID: heldInstallation.String(), Service: h.service, Driver: "fake"})
	if err != nil || len(left) != 0 {
		t.Fatalf("left behind %v, %v", left, err)
	}
}

func TestRestartStopsThenStartsTheNextAttempt(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newHeldLease(t, store.Own(t), time.Minute, false)
		c, _ := h.open(t, true)
		first := h.sees(t, loom.ResourceRunning)
		stopping, resume := make(chan struct{}), make(chan struct{})
		h.backend.mu.Lock()
		h.backend.stop = func(ctx context.Context, _ loom.ResourceHandle) error {
			defer h.backend.blocks(ctx, false)()
			close(stopping)
			<-resume
			return nil
		}
		h.backend.mu.Unlock()

		var once sync.Once
		h.say(func(ctx context.Context) (err error) {
			restarted := false
			once.Do(func() { restarted, err = true, loom.Restart(ctx, "pod", loomtest.FakeResourceSpec{Template: "next"}) })
			if restarted {
				return err
			}
			return holdPod(ctx)
		})
		await(t, h, "the stop", stopping)
		// The first is stopping and the second waits for it.
		all := h.attempts(t, c)
		if len(all) != 2 || all[0].Status != "stopping" || !all[1].Queued || all[1].NextAction != loom.ResourceActionWait || h.backend.starts() != 1 {
			t.Fatalf("during the stop %+v; calls: %s", all, h.backend.log())
		}
		close(resume)
		var second loom.ResourceRecord
		h.until(t, "the second attempt to run", func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			second, _ = h.told.Resource("pod")
			return second.Attempt == 2 && second.Status == loom.ResourceRunning
		})
		h.heard(t, "started", "released", "started")
		if second.Outside == first.Outside {
			t.Fatalf("both are %s", first.Outside)
		}
		// The sweep that a controller begins with may list the instances just before the first start,
		// and read the attempts just after it. Then it has that one probed, once.
		if got := h.backend.log(); got != "start stop start" && got != "start alive stop start" {
			t.Fatalf("calls: %s", got)
		}
		h.backend.mu.Lock()
		keys := slices.Clone(h.backend.keys)
		h.backend.mu.Unlock()
		for i, key := range keys {
			if got := h.backend.Counts(key); got.Creations != 1 || got.Stops != 1-i {
				t.Fatalf("attempt %d: %+v", i+1, got)
			}
		}
		all = h.attempts(t, c)
		if len(all) != 2 || all[1].StartedAt.Before(*all[0].EndedAt) {
			t.Fatalf("attempts %+v", all)
		}
	})
}

func TestLookDoneReleasesInReverse(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newSupervised(t, store.Own(t))
		h.heldLease.stop = 10 * time.Second
		c, _ := h.open(t, true)
		h.both(t)
		var after atomic.Int64
		h.say(func(ctx context.Context) error {
			after.Store(int64(h.looksMade()))
			return done(ctx)
		})
		h.until(t, "the lease to end", func() bool { return !h.live(t, c) })
		h.ends(t, c, []string{"pod", "egress"}, loom.ChildDone)
		if n := h.looksMade() - int(after.Load()) - 1; n != 0 {
			t.Fatalf("%d looks after LookDone", n)
		}
	})
}

func TestAStopThatFailsComesBackToTheLoop(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newSupervised(t, store.Own(t))
		h.fails = 3
		c, _ := h.open(t, true)
		pod := h.both(t)
		h.backend.Wedge(pod.Outside)

		// Once told, its looks fail until it is parked.
		var mu sync.Mutex
		var failed []loom.Looking
		asked := 0
		h.say(func(ctx context.Context) error {
			told := loom.LookingAt(ctx)
			mu.Lock()
			defer mu.Unlock()
			if len(told.ResourceNotes) == 0 {
				asked++
				return done(ctx)
			}
			failed = append(failed, told)
			return errors.New("the pod does not stop")
		})
		h.until(t, "the lease to park", func() bool {
			due, ok, err := c.LoopDue(t.Context(), "Lease", h.base.Namespace, h.base.AggregateID)
			return err == nil && ok && due.Parked
		})
		mu.Lock()
		if asked != 1 || len(failed) != h.fails {
			t.Fatalf("%d looks said LookDone and %d failed", asked, len(failed))
		}
		for _, told := range failed { // each is told again
			n := told.ResourceNotes[0]
			r, _ := told.Resource("pod")
			if len(told.ResourceNotes) != 1 || n.What != loom.ResourceStopFailed || n.Name != "pod" || r.Status != "stopping" || r.Error != loom.ResourceStopFailed {
				t.Fatalf("told %+v and %+v", told.ResourceNotes, told.Resources)
			}
		}
		mu.Unlock()
		h.until(t, "the node to hear of it", func() bool { return len(h.childNotes()) == 1 })
		if got := h.childNotes(); got[0] != loom.ChildParked {
			t.Fatalf("the node was told %v", got)
		}
		// Nothing is given up for that. The egress waits for its turn.
		for _, a := range h.attempts(t, c) {
			if a.Status != "stopping" || a.NextAction != loom.ResourceActionRelease || a.EndedAt != nil {
				t.Fatalf("parked with %+v", a)
			}
		}
		// Restarted by the node, the lease says LookDone again, which has the
		// stop tried at once.
		h.backend.Unwedge(pod.Outside)
		h.say(done)
		h.mu.Lock()
		h.restart = true
		h.mu.Unlock()
		h.until(t, "the lease to end", func() bool { return !h.live(t, c) })
		h.mu.Lock()
		stops := slices.Clone(h.stopped)
		h.mu.Unlock()
		if n := len(stops); n < 3 || stops[n-1] != "egress" || slices.Index(stops, "egress") != n-1 {
			t.Fatalf("stopped %v", stops)
		}
		h.ends(t, c, stops, loom.ChildParked, loom.ChildDone)
	})
}

func TestResourceReleaseDuringStart(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, how := range []string{"release", "LookDone"} {
			t.Run(how, func(t *testing.T) {
				h := newHeldLease(t, apart(t, store), 3*time.Second, false)
				// The first start creates its instance only when the test lets
				// it, long after its context has ended.
				blocked := make(chan *loomtest.FakeStartBarrier, 1)
				h.backend.start = func(ctx context.Context, try int, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
					if try == 1 {
						blocked <- h.backend.BeforeCreate(key, true)
						defer h.backend.blocks(ctx, false)()
					}
					return h.backend.FakeDriver.Start(ctx, key, spec)
				}
				c, _ := h.open(t, true)
				barrier := await(t, h, "the start", blocked)
				defer barrier.Release()
				<-barrier.Reached
				key := h.backend.key(t)

				// The loop wants it gone, and then another. It has neither
				// before the first is accounted for.
				released := false
				h.say(func(ctx context.Context) error {
					if how == "LookDone" {
						return done(ctx)
					}
					if released {
						return holdPod(ctx)
					}
					released = true
					return loom.Release(ctx, "pod")
				})
				h.until(t, "it to be looked for past its deadline", func() bool {
					all := h.attempts(t, c)
					return all[0].Status == "unknown" && all[0].NextAction == loom.ResourceActionResolve
				})
				h.until(t, "two tries to find it", func() bool { return h.backend.Counts(key).Finds >= 2 })
				if p := h.pod(t, c); p.EndedAt != nil || h.backend.Counts(key).Stops != 0 || h.backend.starts() != 1 {
					t.Fatalf("released early: %+v; calls: %s", p, h.backend.log())
				}
				if _, ok, err := c.LoopDue(t.Context(), "Lease", h.base.Namespace, h.base.AggregateID); err != nil || !ok {
					t.Fatalf("ended early: ok=%v err=%v", ok, err)
				}

				barrier.Release() // it arrives after all
				h.until(t, "its release", func() bool { return h.attempts(t, c)[0].Status == "released" })
				if got := h.backend.Counts(key); got.Creations != 1 || got.Stops != 1 {
					t.Fatalf("the first: %+v", got)
				}
				if _, found, err := h.backend.FakeDriver.Find(t.Context(), key); err != nil || found {
					t.Fatalf("found=%v err=%v", found, err)
				}
				if how == "LookDone" {
					h.until(t, "the lease to end", func() bool {
						_, ok, err := c.LoopDue(t.Context(), "Lease", h.base.Namespace, h.base.AggregateID)
						return err == nil && !ok
					})
					if n := h.backend.starts(); n != 1 {
						t.Fatalf("%d starts", n)
					}
					return
				}
				h.until(t, "its successor", func() bool {
					all := h.attempts(t, c)
					return len(all) == 2 && all[1].Status == loom.ResourceRunning
				})
				if n := h.backend.starts(); n != 2 {
					t.Fatalf("%d starts", n)
				}
			})
		}
	})
}

func TestResourceEndingRecovery(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newSupervised(t, store.Own(t))
		// The killed controller's claim outlasts its call by a margin. The
		// ending has to outlast that.
		h.heldLease.stop = 10 * time.Second
		c, kill := h.open(t, true)
		pod := h.both(t)
		// The pod's Stop takes effect, but never returns to the first
		// controller, which therefore records nothing more, as if killed.
		took, resume := make(chan struct{}), make(chan struct{})
		defer close(resume)
		note := h.backend.stop
		h.backend.mu.Lock()
		h.backend.stop = func(ctx context.Context, r loom.ResourceHandle) error {
			_ = note(ctx, r)
			h.mu.Lock()
			first := len(h.stopped) == 1
			h.mu.Unlock()
			if first {
				if err := h.backend.FakeDriver.Stop(ctx, r); err != nil {
					t.Error(err)
				}
				defer h.backend.blocks(ctx, false)()
				close(took)
				<-resume
			}
			return nil
		}
		h.backend.mu.Unlock()
		h.say(done)
		await(t, h.heldLease, "the stop", took)
		looks := h.looksMade()
		kill()
		for _, a := range h.attempts(t, c) {
			if a.EndedAt != nil || a.Outside == pod.Outside && a.Status != "stopping" {
				t.Fatalf("after the crash %+v", a)
			}
		}
		if !h.live(t, c) || len(h.childNotes()) != 0 {
			t.Fatalf("ended by a controller that was killed; the node was told %v", h.childNotes())
		}

		c = h.client(t, true)
		h.start(t, c)
		h.ends(t, c, []string{"pod", "pod", "egress"}, loom.ChildDone)
		if n := h.looksMade(); n != looks {
			t.Fatalf("%d looks while ending", n-looks)
		}
	})
}
