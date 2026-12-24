package e2e_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/loomtest"
)

// orphanKey is the complete identity of an attempt no store has a row for.
func (h *heldLease) orphanKey() loom.ResourceKey {
	digest := func() string { return strings.ReplaceAll(uuid.NewString()+uuid.NewString(), "-", "") }
	owner := digest()
	return loom.ResourceKey{
		Scope: loom.ResourceScope{InstallationID: heldInstallation.String(), Service: h.service, Driver: "fake"},
		Name:  "loom-pod-" + owner, OwnerDigest: owner, SpecDigest: digest(),
	}
}

// Whole controllers sweep here, on real time: at startup and a LoopEvery
// later. Everything that needs a hand on the clock is tested under the same
// name beside the runtime.
func TestAnOrphanIsStoppedAndAnOwnedOneKept(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Parallel() // each store waits a LoopEvery
		migrateShared(t, store)
		for name, cleanup := range map[string]bool{"cleanup": true, "report only": false} {
			t.Run(name, func(t *testing.T) {
				h := newHeldLease(t, apart(t, store), time.Minute, false)
				h.cleanup, h.grace, h.patience = cleanup, time.Millisecond, 2*loom.LoopEvery
				c, stop := h.open(t, true)
				h.sees(t, loom.ResourceRunning)
				first := h.backend.key(t)
				h.say(func(ctx context.Context) error {
					if pod, _ := loom.LookingAt(ctx).Resource("pod"); pod.Attempt == 1 {
						return loom.Restart(ctx, "pod", loomtest.FakeResourceSpec{Template: "next"})
					}
					return nil
				})
				h.until(t, "the second attempt to run", func() bool {
					all := h.attempts(t, c)
					return len(all) == 2 && all[0].Status == "released" && all[1].Status == loom.ResourceRunning
				})
				stop()

				// One has no row, and one the row of the released attempt.
				unrecorded, err := h.backend.PlantKey(h.orphanKey())
				if err != nil {
					t.Fatal(err)
				}
				released, err := h.backend.PlantKey(first)
				if err != nil {
					t.Fatal(err)
				}
				live := func(key loom.ResourceKey) bool {
					_, found, err := h.backend.FakeDriver.Find(t.Context(), key)
					if err != nil {
						t.Fatal(err)
					}
					return found
				}
				before := h.backend.Counts(first).Stops
				c = h.client(t, true)
				h.start(t, c)
				began := time.Now()
				if cleanup {
					h.until(t, "the orphans to be stopped", func() bool { return !live(unrecorded.Key) && !live(released.Key) })
					if took := time.Since(began); took < loom.LoopEvery-loom.LoopSoon {
						t.Fatalf("stopped after %s, on one observation", took)
					}
				} else {
					time.Sleep(loom.LoopEvery + 5*loom.LoopSoon)
				}
				stops := 0
				if cleanup {
					stops = 1
				}
				if a, b := h.backend.Counts(unrecorded.Key).Stops, h.backend.Counts(first).Stops-before; a != stops || b != stops {
					t.Fatalf("%d and %d stops, want %d of each", a, b, stops)
				}
				if !cleanup && (!live(unrecorded.Key) || !live(released.Key)) {
					t.Fatal("a report stopped an orphan")
				}
				h.backend.mu.Lock()
				owned := h.backend.keys[len(h.backend.keys)-1]
				h.backend.mu.Unlock()
				if got := h.backend.Counts(owned); !live(owned) || got.Stops != 0 || got.Creations != 1 {
					t.Fatalf("the owned pod: %+v", got)
				}
				if all := h.attempts(t, c); len(all) != 2 || all[1].Status != loom.ResourceRunning {
					t.Fatalf("attempts %+v", all)
				}
			})
		}
	})
}
