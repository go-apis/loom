package loom

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

// watchedBackend is a fenceBackend that can be watched.
type watchedBackend struct {
	*fenceBackend
	watch func(context.Context, ResourceScope) (<-chan ResourceHandle, error)
}

func (d watchedBackend) Watch(ctx context.Context, scope ResourceScope) (<-chan ResourceHandle, error) {
	return d.watch(ctx, scope)
}

// newRunningFence is a fence whose attempt runs and is next due in an hour.
// It withdraws whatever earlier cases left in the store, so that a runner
// works on this one's attempts alone.
func newRunningFence(t *testing.T, store e2e.ResourceStore) *fence {
	t.Helper()
	return newFence(t, store).withStarted(t)
}

func (f *fence) withStarted(t *testing.T) *fence {
	t.Helper()
	execResource(t, f.other, `UPDATE loom_resources SET desired='release', status='released' WHERE outside<>$1`, f.a.outside)
	if !f.work(t, f.Client, f.a, true, fenceStart) {
		t.Fatal("refused")
	}
	f.want(t, runningFence, "starts=1 creations=1 stops=0")
	return f
}

const runningFence = "hold/running epoch=1 claimed=false uncertain=false handle=true due=false notes=[started] wakes=1"

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// running runs the resource runner. The returned function cancels it, and
// fails unless it returns with nothing of it left running.
func (f *fence) running(t *testing.T) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	f.clock.Go(ctx, func(ctx context.Context) { defer close(done); f.runResources(ctx) })
	stop = sync.OnceFunc(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(4 * time.Second): // less than a probe may take
			t.Fatal("the runner did not stop")
		}
		stacks := make([]byte, 1<<20)
		stacks = stacks[:runtime.Stack(stacks, true)]
		for _, left := range []string{"runResources", "watchResources", "followResources", "workDueResource", "sweepResources"} {
			if strings.Contains(string(stacks), "(*Client)."+left) {
				t.Fatalf("%s outlived the runner:\n%s", left, stacks)
			}
		}
	})
	t.Cleanup(stop)
	return stop
}

// The cases that need a hand on the store or the goroutines. Whole
// controllers are tested under the same name in internal/e2e.
func TestResourceObservationLoss(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		due := func(t *testing.T, f *fence) {
			t.Helper()
			execResource(t, f.other, `UPDATE loom_resources SET retry_at=NULL WHERE outside=$1`, f.a.outside)
		}

		t.Run("an old probe", func(t *testing.T) {
			// It is overtaken by another's observation of the exit.
			f := newRunningFence(t, store)
			due(t, f)
			code := 3
			f.backend.onAlive = func(context.Context, ResourceHandle) (ResourceStatus, error) {
				f.expire(t)
				if !f.complete(t, f.claim(t, f.other), resourceAnswer{status: ResourceExited, last: &ResourceStatus{State: ResourceExited, ExitCode: &code}}) {
					t.Error("refused")
				}
				return ResourceStatus{State: ResourceRunning}, nil
			}
			if ok, err := f.advanceResource(ctx, f.now(t)); ok || err != nil {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			f.want(t, "hold/exited epoch=3 claimed=false uncertain=false handle=true due=true notes=[started exited] wakes=2", "starts=1 creations=1 stops=0")

			// It is overtaken by a release.
			f = newRunningFence(t, store)
			due(t, f)
			f.backend.onAlive = func(context.Context, ResourceHandle) (ResourceStatus, error) {
				f.release(t)
				return ResourceStatus{State: ResourceExited}, nil
			}
			if ok, err := f.advanceResource(ctx, f.now(t)); ok || err != nil {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			f.want(t, "release/running epoch=2 claimed=false uncertain=false handle=true due=true notes=[started] wakes=1", "starts=1 creations=1 stops=0")
		})

		t.Run("failed probes back off", func(t *testing.T) {
			f := newRunningFence(t, store)
			confirmed := f.now(t).observedAt
			fail := func(context.Context, ResourceHandle) (ResourceStatus, error) {
				return ResourceStatus{State: ResourceGone}, context.DeadlineExceeded // the error counts
			}
			f.backend.onAlive = fail
			for i := 1; i <= 8; i++ {
				if i == 4 { // a driver that panics tells no more
					f.backend.onAlive = func(context.Context, ResourceHandle) (ResourceStatus, error) { panic("secret") }
				}
				due(t, f)
				from := time.Now()
				if ok, err := f.advanceResource(ctx, f.now(t)); !ok || err != nil {
					t.Fatalf("ok=%v err=%v", ok, err)
				}
				a := f.now(t)
				if wait := a.retryAt.Sub(from); wait < LoopBackoff(i)-time.Second || wait > LoopBackoff(i)+5*time.Second {
					t.Fatalf("after %d failures the next probe is in %s", i, wait)
				}
				if a.last.State != ResourceRunning || !a.observedAt.Equal(*confirmed) {
					t.Fatalf("a failed probe replaced the last confirmed state: %+v at %v", a.last, a.observedAt)
				}
			}
			f.want(t, "hold/unknown epoch=9 claimed=false uncertain=false handle=true due=false notes=[started unknown] wakes=2", "starts=1 creations=1 stops=0")
			f.backend.onAlive = nil
			due(t, f)
			if ok, err := f.advanceResource(ctx, f.now(t)); !ok || err != nil {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			f.want(t, "hold/running epoch=10 claimed=false uncertain=false handle=true due=false notes=[started unknown recovered] wakes=3", "starts=1 creations=1 stops=0")
			if wait := f.resourceMisses.again(f.a.outside); wait != LoopBackoffFirst {
				t.Fatalf("a new failure waits %s", wait)
			}
		})

		t.Run("shutdown", func(t *testing.T) {
			f := newRunningFence(t, store)
			probing, closed := make(chan struct{}), make(chan struct{})
			var once sync.Once
			f.backend.onAlive = func(ctx context.Context, _ ResourceHandle) (ResourceStatus, error) {
				once.Do(func() { close(probing) })
				<-ctx.Done()
				return ResourceStatus{}, ctx.Err()
			}
			f.resourceDrivers["fake"] = watchedBackend{f.backend, func(ctx context.Context, _ ResourceScope) (<-chan ResourceHandle, error) {
				context.AfterFunc(ctx, func() { close(closed) })
				return make(chan ResourceHandle), nil // which it never closes
			}}
			stop := f.running(t) // it probes everything as it begins
			<-probing
			stop()
			<-closed
			// The canceled probe is no news. The next controller makes its own.
			f.want(t, "hold/running epoch=2 claimed=false uncertain=false handle=true due=true notes=[started] wakes=1", "starts=1 creations=1 stops=0")
		})

		t.Run("shutdown while reconnecting", func(t *testing.T) {
			clock := faultschedule.NewClock(time.Now().UTC().Truncate(time.Microsecond))
			f := newFenceOn(t, store, openResourceTestOn(clock)).withStarted(t)
			var tries atomic.Int32
			f.resourceDrivers["fake"] = watchedBackend{f.backend, func(context.Context, ResourceScope) (<-chan ResourceHandle, error) {
				tries.Add(1)
				return nil, errors.New("refused")
			}}
			stop := f.running(t)
			timerAdvance(t, clock, 3*time.Second) // after 1s and 2s more
			if n := tries.Load(); n != 3 {
				t.Fatalf("%d tries in 3s, want 3", n) // the next is 4s away
			}
			stop()
		})

		t.Run("superseded", func(t *testing.T) {
			clock := faultschedule.NewClock(time.Now().UTC().Truncate(time.Microsecond))
			f := newFenceOn(t, store, openResourceTestOn(clock)).withStarted(t)
			var open, opened atomic.Int32
			f.resourceDrivers["fake"] = watchedBackend{f.backend, func(ctx context.Context, _ ResourceScope) (<-chan ResourceHandle, error) {
				open.Add(1)
				opened.Add(1)
				context.AfterFunc(ctx, func() { open.Add(-1) })
				return make(chan ResourceHandle), nil
			}}
			f.running(t)
			eventually(t, "a subscription", func() bool { return open.Load() == 1 })
			f.superseded.Store(true)
			timerAdvance(t, clock, LoopSoon) // its next turn, and what was under way is over
			eventually(t, "it to end", func() bool { return open.Load() == 0 })
			before := f.now(t)
			due(t, f)
			timerAdvance(t, clock, 2*LoopSoon)
			if a := f.now(t); a.claimEpoch != before.claimEpoch {
				t.Fatal("a superseded controller probed")
			}
			f.superseded.Store(false)
			timerAdvance(t, clock, LoopSoon)
			eventually(t, "another", func() bool { return open.Load() == 1 && opened.Load() == 2 })
		})

		t.Run("hints", func(t *testing.T) {
			f := newRunningFence(t, store)
			// While its attempt is in work a hint is kept: the probe may be
			// older. The same goes for a hint at everything.
			due(t, f)
			claim := f.claim(t, f.Client)
			for _, name := range []string{f.a.outside, ""} {
				f.resourceHints.add("fake", name)
				if err := f.hastenHintedResources(ctx); err != nil {
					t.Fatal(err)
				}
				if got := fmt.Sprint(f.resourceHints.take()); got != fmt.Sprintf("map[fake:map[%s:true]]", f.a.outside) {
					t.Fatalf("kept %s", got)
				}
			}
			if !f.complete(t, claim, resourceAnswer{status: ResourceRunning, retry: time.Hour}) {
				t.Fatal("refused")
			}
			f.want(t, strings.Replace(runningFence, "epoch=1", "epoch=2", 1), "starts=1 creations=1 stops=0")
			f.resourceHints.add("fake", "nobody's", f.a.outside)
			if err := f.hastenHintedResources(ctx); err != nil || f.resourceHints.pending() {
				t.Fatalf("err=%v pending=%v", err, f.resourceHints.pending())
			}
			if f.now(t).retryAt != nil {
				t.Fatal("a hint did not make its attempt due")
			}
			// What the store refuses is not lost, and a flood has a bound.
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			f.resourceHints.add("fake", "a", "b")
			if err := f.hastenHintedResources(canceled); err == nil || len(f.resourceHints.hinted["fake"]) != 2 {
				t.Fatalf("err=%v kept %v", err, f.resourceHints.hinted)
			}
			for i := range 2 * resourceHintNames {
				f.resourceHints.add("fake", fmt.Sprint(i))
			}
			if got := fmt.Sprint(f.resourceHints.take()); got != "map[fake:map[:true]]" {
				t.Fatalf("a flood left %s", got)
			}
		})

		t.Run("subscriptions", func(t *testing.T) {
			// On a clock that is moved: a call that hangs is ended after
			// resourceCallTimeout, and no other needs any time.
			clock := faultschedule.NewClock(time.Now().UTC().Truncate(time.Microsecond))
			f := newFenceOn(t, store, openResourceTestOn(clock)).withStarted(t)
			type watch = func(context.Context, ResourceScope) (<-chan ResourceHandle, error)
			for name, w := range map[string]watch{
				"refused": func(context.Context, ResourceScope) (<-chan ResourceHandle, error) { return nil, errors.New("refused") },
				"nothing": func(context.Context, ResourceScope) (<-chan ResourceHandle, error) { return nil, nil },
				"panics":  func(context.Context, ResourceScope) (<-chan ResourceHandle, error) { panic("secret") },
				"hangs": func(ctx context.Context, _ ResourceScope) (<-chan ResourceHandle, error) {
					f.clock.Idle(ctx)
					<-ctx.Done()
					return nil, ctx.Err()
				},
			} {
				// In real time, from the start of the call and with the clock's steps.
				const limit = resourceCallTimeout + 2*time.Second
				from, late, ended := time.Now(), time.After(limit), make(chan error, 1)
				f.clock.Go(ctx, func(ctx context.Context) { ended <- f.followResources(ctx, "fake", watchedBackend{f.backend, w}) })
				if name == "hangs" {
					timerAdvance(t, clock, resourceCallTimeout-time.Millisecond)
					if len(ended) != 0 {
						t.Fatalf("%s ended before its time: %v", name, <-ended)
					}
					timerAdvance(t, clock, time.Millisecond)
				}
				select {
				case err := <-ended:
					if took := time.Since(from); took > limit {
						t.Fatalf("%s took %s", name, took)
					}
					if !errors.Is(err, errResourceWatch) || f.resourceHints.pending() {
						t.Fatalf("%s: %v", name, err)
					}
				case <-late:
					t.Fatalf("%s took longer than %s", name, limit)
				}
			}
			// Hints from outside the scope are not this controller's.
			events := make(chan ResourceHandle, 2)
			own := resourceTestHandle(f.now(t), `{"id":1}`)
			foreign := own
			foreign.Key.Scope.InstallationID, foreign.Key.Name = "other", "other"
			events <- foreign
			events <- own
			close(events)
			watching := watchedBackend{f.backend, func(context.Context, ResourceScope) (<-chan ResourceHandle, error) {
				f.resourceHints.take()
				return events, nil
			}}
			if err := f.followResources(ctx, "fake", watching); !errors.Is(err, errResourceWatch) {
				t.Fatal(err)
			}
			if got := fmt.Sprint(f.resourceHints.take()); got != "map[fake:map[:true]]" { // having just subscribed
				t.Fatalf("hinted %s", got)
			}
		})

		t.Run("a look reuses a fresh observation", func(t *testing.T) {
			f := newRunningFence(t, store)
			var probes atomic.Int32
			f.backend.onAlive = func(context.Context, ResourceHandle) (ResourceStatus, error) {
				probes.Add(1)
				return ResourceStatus{State: ResourceRunning}, nil
			}
			look := func(want int32) {
				t.Helper()
				if err := f.refreshLookResources(ctx, f.in); err != nil || probes.Load() != want {
					t.Fatalf("%d probes, want %d; err=%v", probes.Load(), want, err)
				}
			}
			age := func() {
				execResource(t, f.other, `UPDATE loom_resources SET observed_at=clock_timestamp() - 2 * interval '1 second' WHERE outside=$1`, f.a.outside)
			}
			f.resourceFreshness = time.Minute
			age()
			look(0) // this client does not call drivers
			f.resourceRunner = true
			look(0)
			f.resourceFreshness = LoopSoon
			look(1)
			f.resourceFreshness = time.Minute
			look(1)
			f.want(t, strings.Replace(runningFence, "epoch=1", "epoch=2", 1), "starts=1 creations=1 stops=0")
		})

		t.Run("probes are bounded", func(t *testing.T) {
			f := newRunningFence(t, store)
			f.resourceRunner, f.backend.local = true, true // a remote driver waits for an election
			var now, most atomic.Int32
			resume := make(chan struct{})
			f.backend.onAlive = func(ctx context.Context, _ ResourceHandle) (ResourceStatus, error) {
				if end, ok := ctx.Deadline(); !ok || time.Until(end) > resourceCallTimeout {
					t.Error("a probe has no bound")
				}
				n := now.Add(1)
				defer now.Add(-1)
				for old := most.Load(); n > old && !most.CompareAndSwap(old, n); old = most.Load() {
				}
				select {
				case <-resume:
					return ResourceStatus{State: ResourceRunning}, nil
				case <-ctx.Done():
					return ResourceStatus{}, ctx.Err()
				}
			}
			many := []resourceAttempt{f.a}
			for range 2 * resourceProbes {
				a := openResource(t, f.other, newResourceTestInstance(), "pod")
				execResource(t, f.other, `UPDATE loom_resources SET status='running', handle='{"id":1}' WHERE outside=$1`, a.outside)
				many = append(many, a)
			}
			due(t, f)
			stop := f.running(t)
			eventually(t, "every slot to be in use", func() bool { return now.Load() == resourceProbes })
			// A look waits a little for a slot, and then goes on without.
			execResource(t, f.other, `UPDATE loom_resources SET observed_at=clock_timestamp() - 3600 * interval '1 second' WHERE desired='hold'`)
			from := time.Now()
			for _, a := range many[len(many)-2:] {
				if err := f.refreshLookResources(ctx, a.instance); err != nil {
					t.Fatal(err)
				}
			}
			if took := time.Since(from); took > 2*LoopSoon+time.Second {
				t.Fatalf("two looks waited %s", took)
			}
			close(resume)
			eventually(t, "every probe", func() bool {
				return countResource(t, f.other, `SELECT count(*) FROM loom_resources WHERE desired='hold' AND (claim_epoch=0 OR retry_at IS NULL)`) == 0
			})
			stop()
			f.resourceRefreshes.Wait()
			if n := most.Load(); n != resourceProbes {
				t.Fatalf("%d probes at once", n)
			}
		})
	})
}
