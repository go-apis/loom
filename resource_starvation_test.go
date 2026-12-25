package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

// hangingBackend never ends the stop of an instance in hangs: the call lasts
// until its context does.
type hangingBackend struct {
	*sweepBackend
	clock *faultschedule.Clock

	mu    sync.Mutex
	hangs map[string]bool        // by outside name
	stops map[string][]time.Time // when each was tried
	stall func()                 // stands in for the wait, when set
}

func (d *hangingBackend) Stop(ctx context.Context, h ResourceHandle) error {
	d.mu.Lock()
	hangs, stall := d.hangs[h.Key.Name], d.stall
	d.stops[h.Key.Name] = append(d.stops[h.Key.Name], d.clock.Now())
	d.mu.Unlock()
	if !hangs {
		return d.sweepBackend.Stop(ctx, h)
	}
	if stall != nil {
		stall()
	} else {
		resume := d.clock.Park(ctx, true)
		<-ctx.Done()
		resume()
	}
	return errors.Join(ctx.Err(), errors.New(sweepSecret))
}

func (d *hangingBackend) tried(h ResourceHandle) []time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.stops[h.Key.Name])
}

// newHungSweeps is a service whose clock, the controller's and the store's,
// only Advance moves. n orphans of the first driver hang when they are
// stopped. The healthy one is the other driver's, which sorts after them.
func newHungSweeps(t *testing.T, store e2e.ResourceStore, stopTimeout time.Duration, n int) (h *sweeps, d *hangingBackend, hung []ResourceHandle, healthy ResourceHandle) {
	t.Helper()
	d = &hangingBackend{hangs: map[string]bool{}, stops: map[string][]time.Time{}}
	h = newSweeps(t, store, func(cfg *Config) {
		d.sweepBackend = cfg.ResourceDrivers["fake"].(*sweepBackend)
		cfg.ResourceDrivers["fake"] = d
		for i := range cfg.Registry.Aggregates[0].Resources {
			cfg.Registry.Aggregates[0].Resources[i].StopTimeout = stopTimeout
		}
	})
	d.clock = h.clock.Clock()
	h.Client.clock = runnerClock{d.clock}
	for range n {
		orphan := h.fake.plant(h.key("fake"))
		d.hangs[orphan.Key.Name] = true
		hung = append(hung, orphan)
	}
	return h, d, hung, h.other.plant(h.key("other"))
}

func TestAHangingStopDoesNotStarveOtherOrphans(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, tc := range []struct {
			stopTimeout time.Duration
			hung        int
		}{
			{time.Minute, 4}, {time.Minute, 6}, {2 * time.Minute, 2}, {4 * time.Minute, 1}, {5 * time.Minute, 1},
		} {
			t.Run(fmt.Sprintf("%s and %d", tc.stopTimeout, tc.hung), func(t *testing.T) {
				h, d, hung, healthy := newHungSweeps(t, store, tc.stopTimeout, tc.hung)
				ctx, cancel := context.WithCancel(t.Context())
				var sweeping sync.WaitGroup
				sweeping.Add(1)
				d.clock.Go(ctx, func(ctx context.Context) {
					defer sweeping.Done()
					h.sweepResources(ctx)
				})
				defer sweeping.Wait()
				defer cancel()
				advance := func(d time.Duration) {
					t.Helper()
					if err := h.clock.Clock().Advance(d); err != nil {
						t.Fatal(err)
					}
				}

				// The bound: at worst every hanging orphan is tried once
				// first, after the grace that all of them wait together. One
				// more LoopEvery is until the next sweep.
				bound := defaultResourceOrphanGrace + time.Duration(tc.hung)*tc.stopTimeout + LoopEvery
				advance(defaultResourceOrphanGrace - time.Second)
				if !h.other.has(healthy) {
					t.Fatal("stopped within its grace")
				}
				advance(bound - defaultResourceOrphanGrace + time.Second)
				if h.other.has(healthy) {
					t.Fatalf("the healthy orphan is still there after %s\n%s", bound, h.logs)
				}
				// Nor are the hanging ones forgotten, or tried out of turn.
				advance(3 * bound)
				fewest, most := len(d.tried(hung[0])), 0
				for _, orphan := range hung {
					n := len(d.tried(orphan))
					fewest, most = min(fewest, n), max(most, n)
				}
				if fewest < 3 || most > fewest+1 {
					t.Fatalf("the hanging orphans were tried from %d to %d times", fewest, most)
				}
				// The first of them to recover goes, too.
				d.mu.Lock()
				d.hangs[hung[tc.hung-1].Key.Name] = false
				d.mu.Unlock()
				advance(bound)
				if h.fake.has(hung[tc.hung-1]) {
					t.Fatal("not stopped once its stop works")
				}
			})
		}

		// Each case is about the sweep after one that spent stop_timeout on an
		// orphan that hangs, with a healthy one eligible.
		const timeout = 5 * time.Minute
		stalled := func(t *testing.T, stall func(*sweeps, *hangingBackend)) (*sweeps, *hangingBackend, ResourceHandle) {
			t.Helper()
			h, d, _, healthy := newHungSweeps(t, store, timeout, 1)
			for range 2 {
				h.run("", 0)
				h.pass(LoopEvery)
			}
			d.stall = func() { stall(h, d) }
			if r := h.sweep.sweep(t.Context()); r.outcome != "" || r.matured != 2 || r.removed != 0 {
				t.Fatalf("%+v", r)
			}
			if h.fake.count("find") != 1 || h.other.count("find") != 0 {
				t.Fatal("it went on from an inventory older than LoopEvery")
			}
			return h, d, healthy
		}
		hang := func(h *sweeps, _ *hangingBackend) { h.pass(timeout) }

		t.Run("the stop itself is no gap", func(t *testing.T) {
			h, _, healthy := stalled(t, hang)
			h.pass(resourceSweepGap) // and what may pass without one still may
			if r := h.run("", 1); r.matured != 1 || h.other.has(healthy) {
				t.Fatalf("%+v", r)
			}
		})
		for name, tc := range map[string]struct {
			stall func(*sweeps, *hangingBackend)
			after func(*sweeps)
		}{
			"a gap after it": {hang, func(h *sweeps) { h.pass(resourceSweepGap + time.Second) }},
			"a restart":      {hang, func(h *sweeps) { h.restart() }},
			"an inventory that fails": {hang, func(h *sweeps) {
				h.other.onList = func([]ResourceHandle) ([]ResourceHandle, error) { return nil, errors.New(sweepSecret) }
				h.run("refused_inventory", 0)
				h.other.onList = nil
			}},
			"not listed once": {hang, func(h *sweeps) {
				h.other.onList = func([]ResourceHandle) ([]ResourceHandle, error) { return nil, nil }
				h.run("", 0)
				h.other.onList = nil
			}},
			"another binding": {hang, func(h *sweeps) {
				execResource(h.t, h.Client, `UPDATE loom_resource_bindings SET revision=revision+2 WHERE service=$1`, h.reg.Service)
			}},
			"a controller that stood still during it": {func(h *sweeps, _ *hangingBackend) { h.pass(timeout + time.Hour) }, func(*sweeps) {}},
			"the store's clock set forward during it": {func(h *sweeps, _ *hangingBackend) {
				h.ownClock(timeout)
				h.pass(timeout + resourceSweepGap + time.Second)
			}, func(*sweeps) {}},
			"the store's clock set back during it": {func(h *sweeps, _ *hangingBackend) {
				h.ownClock(timeout)
				h.pass(time.Minute)
			}, func(*sweeps) {}},
		} {
			t.Run(name, func(t *testing.T) {
				h, d, healthy := stalled(t, tc.stall)
				tc.after(h)
				began := d.clock.Now()
				if r := h.sweep.sweep(t.Context()); r.outcome != "" || r.orphans != 2 || r.matured != 0 {
					t.Fatalf("%+v", r)
				}
				h.pass(LoopEvery)
				h.sweep.sweep(t.Context())
				if !h.other.has(healthy) {
					t.Fatal("stopped without a whole new grace")
				}
				// Then the one that was never tried is first. A controller
				// that restarted has forgotten that, and needs one more turn.
				h.pass(LoopEvery)
				r := h.sweep.sweep(t.Context())
				if name == "a restart" && r.removed == 0 {
					r = h.sweep.sweep(t.Context())
				}
				if r.removed != 1 || h.other.has(healthy) {
					t.Fatalf("%+v after %s", r, d.clock.Now().Sub(began))
				}
			})
		}
	})
}

// pass moves the store's clock, and with it the controller's unless ownClock
// has parted them.
func (h *sweeps) pass(d time.Duration) {
	h.t.Helper()
	if err := h.clock.Clock().Advance(d); err != nil {
		h.t.Fatal(err)
	}
}

// ownClock gives the controller a clock of its own, d later than the store's.
func (h *sweeps) ownClock(d time.Duration) {
	h.Client.clock = runnerClock{faultschedule.NewClock(h.clock.Clock().Now().Add(d))}
}
