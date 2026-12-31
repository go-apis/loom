package e2e_test

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/loomtest"
)

// Whole controllers of different builds follow each other here. The states
// that need a hand on the clock are tested under the same names beside the
// runtime.

// nextBuild changes what the clients opened from now on are built from.
func (h *heldLease) nextBuild(registry func(*loom.Registry), config func(*loom.Config)) *lockedBuffer {
	was := h.extend
	h.extend = func(r *loom.Registry) {
		if was != nil {
			was(r)
		}
		registry(r)
	}
	h.config = config
	logs := &lockedBuffer{}
	h.logs = logs
	return logs
}

func declaresNothing(r *loom.Registry) { r.Aggregates[0].Resources = nil }

func sameConfig(*loom.Config) {}

func renamedDriver(r *loom.Registry) {
	for i := range r.Aggregates[0].Resources {
		r.Aggregates[0].Resources[i].Driver = "other"
	}
}

func renamedRegistration(cfg *loom.Config) {
	cfg.ResourceDrivers = map[string]loom.ResourceDriver{"other": cfg.ResourceDrivers["fake"]}
}

// shift moves these times of the service's attempts an hour ahead, as if the
// store's clock had stepped back by that much.
func (h *heldLease) shift(t *testing.T, columns ...string) {
	t.Helper()
	for _, column := range columns {
		var err error
		if h.store.DB != nil {
			_, err = h.store.DB.Exec(t.Context(), `UPDATE loom_resources SET `+column+`=`+column+` + interval '1 hour' WHERE service=$1`, h.service)
		} else {
			var db *sql.DB
			if db, err = sql.Open("sqlite", "file:"+h.store.SQLitePath+"?_pragma=busy_timeout(5000)"); err == nil {
				_, err = db.ExecContext(t.Context(), `UPDATE loom_resources SET `+column+`=`+column+` + 3600000000 WHERE service=?`, h.service)
				db.Close()
			}
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestAnUndeclaredResourceIsNotAbandoned(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("the next build works on it", func(t *testing.T) {
			h := newSupervised(t, apart(t, store))
			_, stop := h.open(t, true)
			h.both(t)
			stop()

			h.nextBuild(declaresNothing, sameConfig)
			h.say(func(context.Context) error { return nil })
			c := h.client(t, true)
			before := strings.Count(h.backend.log(), "alive") // the controller may probe before start returns
			h.start(t, c)
			h.until(t, "a probe", func() bool { return strings.Count(h.backend.log(), "alive") > before+1 })
			if all := h.attempts(t, c); len(all) != 2 || all[0].Status != "running" || all[0].NextAction != loom.ResourceActionObserve {
				t.Fatalf("inspected %+v", all)
			}
			h.say(done)
			h.ends(t, c, []string{"pod", "egress"}, loom.ChildDone)
		})

		t.Run("a build without drivers leaves it to one that has them", func(t *testing.T) {
			h := newSupervised(t, apart(t, store))
			_, stop := h.open(t, true)
			h.both(t)
			stop()

			declared := h.extend
			logs := h.nextBuild(declaresNothing, func(cfg *loom.Config) {
				cfg.ResourceDrivers, cfg.ResourceInstallationID = nil, uuid.Nil
			})
			h.say(done)
			old := h.client(t, false)
			stop = h.start(t, old)
			h.pass(t, 2*loom.LoopEvery)
			if !h.live(t, old) || len(h.childNotes()) != 0 {
				t.Fatalf("live=%v, the node was told %v", h.live(t, old), h.childNotes())
			}
			for _, a := range h.attempts(t, old) {
				if a.Status != "stopping" || a.NextAction != loom.ResourceActionDriver {
					t.Fatalf("inspected %+v", a)
				}
			}
			if text := logs.String(); strings.Count(text, "level=ERROR") != 1 || !strings.Contains(text, "2 attempts") {
				t.Fatalf("logged:\n%s", text)
			}
			stop()

			h.extend, h.config = declared, nil
			c := h.client(t, true)
			h.start(t, c)
			h.ends(t, c, []string{"pod", "egress"}, loom.ChildDone)
		})

		t.Run("it was opened after this build had started", func(t *testing.T) {
			h := newSupervised(t, apart(t, store))
			declared := h.extend
			h.nextBuild(declaresNothing, sameConfig)
			h.again = 5 * loom.LoopSoon
			// This build has its share of the looks, and may take a minute to learn
			// that there are resources to tell them of.
			h.patience = 3 * loom.LoopEvery
			h.say(func(context.Context) error { return nil })
			late := h.client(t, true)
			if err := late.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			h.start(t, late) // the service has no resources yet

			h.extend = func(r *loom.Registry) {
				declared(r)
				look := r.Aggregates[0].Look
				r.Aggregates[0].Look = func(ctx context.Context) ([]loom.Command, error) {
					if err := holdEgressAndPod(ctx); err != nil {
						return nil, err
					}
					return look(ctx)
				}
			}
			_, stop := h.open(t, true)
			h.both(t)
			stop()
			h.say(done)
			h.ends(t, late, []string{"pod", "egress"}, loom.ChildDone)
		})
	})
}

func TestARenamedDriverIsNotSilent(t *testing.T) {
	const said = `msg="resources are held by drivers this client does not register`
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("a client that starts beside it", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			h.patience = 10 * loom.LoopEvery
			_, stop := h.open(t, true)
			h.sees(t, loom.ResourceRunning)
			stop()

			known, knownConfig := h.extend, h.config
			logs := h.nextBuild(renamedDriver, renamedRegistration)
			if err := h.client(t, true).Start(t.Context(), time.Second); err == nil || !strings.Contains(err.Error(), `driver "fake" holds 1 attempt and is not registered`) {
				t.Fatalf("a runner's Start answered %v", err)
			}
			web := h.client(t, false)
			stopWeb := h.start(t, web)
			if n := strings.Count(logs.String(), said); n != 1 || !strings.Contains(logs.String(), "level=ERROR") {
				t.Fatalf("%d reports at the start:\n%s", n, logs)
			}
			// The loop is told that nobody knows, once.
			pod := h.sees(t, loom.ResourceUnknown)
			if pod.Error != loom.ResourceDriverMissing {
				t.Fatalf("told %+v", pod)
			}
			var refused error
			h.say(func(ctx context.Context) error {
				refused = loom.Restart(ctx, "pod", loomtest.FakeResourceSpec{Template: "next"})
				return nil
			})
			h.pass(t, 22*loom.LoopEvery)
			h.heard(t, "started", "unknown")
			h.mu.Lock()
			if refused == nil || !strings.Contains(refused.Error(), `"fake"`) {
				t.Errorf("Restart answered %v", refused)
			}
			h.mu.Unlock()
			// About every ten minutes, not every one.
			if n := strings.Count(logs.String(), said); n < 2 || n > 4 {
				t.Fatalf("%d reports in 25 minutes:\n%s", n, logs)
			}
			list, err := web.ListResources(t.Context(), loom.ResourceFilter{Driver: "fake"})
			if err != nil || list.Total != 1 || list.Items[0].NextAction != loom.ResourceActionDriver || list.Items[0].Status != loom.ResourceUnknown {
				t.Fatalf("listed %+v, %v", list, err)
			}
			stopWeb()

			// With the driver back it is probed again and was never lost.
			h.extend, h.config = known, knownConfig
			h.say(holdPod)
			h.start(t, h.client(t, true))
			h.sees(t, loom.ResourceRunning)
			h.heard(t, "started", "unknown", "recovered")
			h.backend.want(t, 1, 1)
		})

		t.Run("one that appears later", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			h.patience = 10 * loom.LoopEvery
			h.again = 5 * loom.LoopSoon
			h.provision(t, h.client(t, false))
			known, knownConfig := h.extend, h.config
			logs := h.nextBuild(func(r *loom.Registry) {
				renamedDriver(r)
				look := r.Aggregates[0].Look
				r.Aggregates[0].Look = func(ctx context.Context) ([]loom.Command, error) {
					if len(loom.LookingAt(ctx).Resources) == 0 {
						loom.LookAgain(ctx, h.again)
						return nil, nil // the older build's to open
					}
					return look(ctx)
				}
			}, renamedRegistration)
			h.start(t, h.client(t, true)) // it holds nothing yet
			h.extend, h.config, h.logs = known, knownConfig, nil
			old := h.client(t, false)
			stop := h.start(t, old)
			if err := old.Dispatch(t.Context(), &takeLease{h.base}); err != nil {
				t.Fatal(err)
			}
			h.until(t, "the older build to hold the pod", func() bool { return len(h.attempts(t, old)) == 1 })
			stop()
			h.pass(t, 5*loom.LoopEvery)
			if n := strings.Count(logs.String(), said); n != 1 {
				t.Fatalf("%d reports:\n%s", n, logs)
			}
		})
	})
}

func TestABackwardStoreClockDoesNotStallResources(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newHeldLease(t, store.Own(t), time.Minute, false)
		h.patience = 3 * loom.LoopEvery
		c, _ := h.open(t, true)
		h.sees(t, loom.ResourceRunning)

		// Probes go on, although the runner was at work when the clock stepped.
		h.shift(t, "retry_at", "observed_at")
		before := strings.Count(h.backend.log(), "alive")
		h.until(t, "a probe", func() bool { return strings.Count(h.backend.log(), "alive") > before })

		// So does a stop that failed.
		h.backend.mu.Lock()
		h.backend.stop = func(context.Context, loom.ResourceHandle) error { return context.DeadlineExceeded }
		h.backend.mu.Unlock()
		h.say(func(ctx context.Context) error { return loom.Release(ctx, "pod") })
		h.until(t, "a failed stop", func() bool { return slices.Contains(strings.Fields(h.backend.log()), "stop") })
		h.until(t, "its record", func() bool { return h.pod(t, c).Error != "" })
		h.shift(t, "retry_at", "first_stop_at")
		h.backend.mu.Lock()
		h.backend.stop = nil
		h.backend.mu.Unlock()
		h.until(t, "the stop", func() bool { return h.pod(t, c).Status == "released" })
	})
}
