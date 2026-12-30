package loom

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// Trust, a failed inventory and what a sweep decides belong to one driver of
// an installation. The fault of one neither holds up its peers nor lets
// anything be decided on what that driver listed.
func TestProductGapG10(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("one driver fails its list", func(t *testing.T) {
			for name, answer := range map[string]func([]ResourceHandle) ([]ResourceHandle, error){
				"with a part": func(all []ResourceHandle) ([]ResourceHandle, error) {
					return all[:1], errors.New("page 2: " + sweepSecret)
				},
				"with everything": func(all []ResourceHandle) ([]ResourceHandle, error) { return all, errors.New(sweepSecret) },
				"with nothing":    func([]ResourceHandle) ([]ResourceHandle, error) { return nil, errors.New(sweepSecret) },
				"with a panic":    func([]ResourceHandle) ([]ResourceHandle, error) { panic(sweepSecret) },
			} {
				t.Run(name, func(t *testing.T) {
					h := newSweeps(t, store)
					orphan, failed := h.ripe()
					h.other.onList = answer
					r := h.run("refused_inventory", 1)
					if h.fake.has(orphan) {
						t.Fatal("the trusted peer did not complete its sweep")
					}
					if r.listed != 1 || r.orphans != 1 || !h.other.has(failed) || h.other.count("stop")+h.other.count("find") != 0 {
						t.Fatalf("the failed driver's inventory was used: %+v", r)
					}
					h.wantAudit("%driver=other%", "refused_inventory cleanup")
					if logs := h.logs.String(); !strings.Contains(logs, "decision=refused_inventory") || !strings.Contains(logs, "driver=other") {
						t.Fatalf("the failed driver is not reported:\n%s", logs)
					}
				})
			}
		})
		t.Run("the drivers are listed at once", func(t *testing.T) {
			h := newSweeps(t, store)
			orphan, _ := h.ripe()
			asked := make(chan struct{})
			h.other.onList = func([]ResourceHandle) ([]ResourceHandle, error) {
				select {
				case <-asked: // its peer is not held up by it
				case <-time.After(10 * time.Second):
					t.Error("one driver waits for the other's list")
				}
				return nil, errors.New(sweepSecret)
			}
			h.fake.onList = func(all []ResourceHandle) ([]ResourceHandle, error) { close(asked); return all, nil }
			h.run("refused_inventory", 1)
			if h.fake.has(orphan) {
				t.Fatal("the trusted peer did not complete its sweep")
			}
		})
		t.Run("a doubt is one driver's", func(t *testing.T) {
			for name, tc := range map[string]struct {
				disturb           func(h *sweeps, failed ResourceHandle)
				outcome, evidence string
			}{
				"ownership": {
					func(h *sweeps, failed ResourceHandle) { h.other.plant(failed.Key) },
					"refused_ownership", "refused_ownership driver=other",
				},
				"the limit": {
					func(h *sweeps, _ ResourceHandle) { h.other.plant(h.key("other")) },
					sweepOverLimit, "orphans=2 limit=1 driver=other",
				},
				"the last look at an orphan": {
					func(h *sweeps, _ ResourceHandle) {
						h.other.onFind = func(ResourceHandle, bool) (ResourceHandle, bool, error) {
							return ResourceHandle{}, false, errResourceIdentity
						}
					},
					"refused_ownership", "refused_ownership driver=other",
				},
			} {
				t.Run(name, func(t *testing.T) {
					h := newSweeps(t, store, func(cfg *Config) { cfg.ResourceSweepMax = 1 })
					orphan, failed := h.ripe()
					tc.disturb(h, failed)
					h.run(tc.outcome, 1)
					h.keptBy(h.other, orphan, failed)
					h.wantAudit(tc.evidence, tc.outcome+" cleanup")
				})
			}
		})
		t.Run("a failure is told once, and only its driver's grace starts over", func(t *testing.T) {
			h := newSweeps(t, store)
			_, failed := h.ripe()
			refuse := func([]ResourceHandle) ([]ResourceHandle, error) { return nil, errors.New(sweepSecret) }
			told := func(driver string, want int) {
				t.Helper()
				if n := strings.Count(h.logs.String(), "decision=refused_inventory driver="+driver); n != want {
					t.Fatalf("%d warnings of %s, want %d:\n%s", n, driver, want, h.logs)
				}
			}
			h.other.onList = refuse
			h.run("refused_inventory", 1)
			h.advance(LoopEvery)
			h.run("refused_inventory", 0)
			told("other", 1)
			h.wantAudit("refused_inventory driver=other", "refused_inventory cleanup")

			h.fake.onList = refuse // the second to fail is news, and the first is not
			h.advance(LoopEvery)
			h.run("refused_inventory", 0)
			told("fake", 1)
			told("other", 1)
			h.wantAudit("refused_inventory driver=fake, refused_inventory driver=other", "refused_inventory cleanup")

			h.fake.onList, h.other.onList = nil, nil
			h.advance(LoopEvery)
			h.run("", 0)
			h.wantAudit("", "complete cleanup")
			h.advance(LoopEvery)
			h.run("", 0)
			if !h.other.has(failed) {
				t.Fatal("stopped within the grace that started over")
			}
			h.advance(LoopEvery)
			h.run("", 1)
		})
		t.Run("trust", func(t *testing.T) {
			for name, tc := range map[string]struct {
				disturb func(h *sweeps) (repair func())
				refusal string
				names   int // of instances that are unaccounted for
			}{
				"without an inventory": {func(h *sweeps) func() {
					h.other.onList = func(all []ResourceHandle) ([]ResourceHandle, error) { return all, errors.New(sweepSecret) }
					return func() { h.other.onList = nil }
				}, "refused_inventory", 0},
				"with an instance unaccounted for": {func(h *sweeps) func() {
					orphan := h.other.plant(h.key("other"))
					return func() { _ = h.other.Stop(context.Background(), orphan) }
				}, "refused_unaccounted", 1},
			} {
				t.Run(name, func(t *testing.T) { trustByDriver(t, store, tc.disturb, tc.refusal, tc.names) })
			}
		})
		t.Run("trust of a store", func(t *testing.T) {
			h := newSweeps(t, store)
			want := func(c *Client, drivers ...string) ResourceBinding {
				t.Helper()
				b, ok, err := c.ResourceBinding(t.Context())
				if err != nil || !ok || !slices.Equal(c.trustedDrivers(b), drivers) || b.Trusted != (len(drivers) == len(c.resourceDrivers)) {
					t.Fatalf("binding %+v, %v, %v: want %q trusted", b, ok, err, drivers)
				}
				return b
			}
			b := want(h.Client, "fake", "other")

			// One registered later was never accounted for.
			later := h.connect(func(cfg *Config) { cfg.ResourceDrivers["later"] = &sweepBackend{} })
			want(later, "fake", "other")
			if report, err := later.TrustResources(t.Context(), resourceTestAuthority(later, b.Incarnation)); err != nil || !slices.Equal(report.Trusted, []string{"later"}) {
				t.Fatalf("%+v, %v", report, err)
			}
			want(later, "fake", "later", "other")

			if _, err := h.ResetResourceTrust(t.Context(), resourceTestAuthority(h.Client, b.Incarnation)); err != nil {
				t.Fatal(err)
			}
			want(h.Client)
			h.run("refused_quarantined", 0)
		})
		t.Run("trust by a build from before it was by driver", func(t *testing.T) {
			h := newSweeps(t, store)
			fake, other := h.ripe()
			later := h.connect(func(cfg *Config) { cfg.ResourceDrivers["later"] = &sweepBackend{} })
			trusts := func(c *Client, drivers ...string) (b ResourceBinding) {
				t.Helper()
				b, ok, err := c.ResourceBinding(t.Context())
				if err != nil || !ok || !slices.Equal(c.trustedDrivers(b), drivers) || b.Trusted != (len(drivers) == len(c.resourceDrivers)) {
					t.Fatalf("binding %+v, %v, %v: want %q trusted", b, ok, err, drivers)
				}
				return b
			}

			// It says of no driver that its inventory was accounted for.
			execResource(t, h.Client, `UPDATE loom_resource_bindings SET trusted=$2, trusted_drivers='' WHERE service=$1`, h.reg.Service, true)
			trusts(h.Client)
			trusts(later)
			h.run("refused_quarantined", 0)
			h.kept(fake, other)
			if err := inResourceTx(t, h.Client, func(tx Tx) error {
				_, err := h.openResourceAttempt(t.Context(), tx, newResourceTestInstance(), "pod", "fake", json.RawMessage(`{"template":"job"}`), 0)
				return err
			}); !errors.Is(err, errResourceQuarantined) {
				t.Fatal(err)
			}

			// Nor does it once it is taken for a whole store that is trusted in part.
			h.fake.live = nil
			auth := resourceTestAuthority(h.Client, resourceIncarnation(t, h.Client))
			if report, err := h.TrustResources(t.Context(), auth); ResourceRefusal(err) != "refused_unaccounted" || !slices.Equal(report.Trusted, []string{"fake"}) {
				t.Fatalf("%+v, %v", report, err)
			}
			execResource(t, h.Client, `UPDATE loom_resource_bindings SET trusted=$2, revision=revision+1 WHERE service=$1`, h.reg.Service, true)
			trusts(h.Client, "fake")
			trusts(later, "fake")

			h.other.live = nil
			if report, err := h.TrustResources(t.Context(), auth); err != nil || !slices.Equal(report.Trusted, []string{"other"}) {
				t.Fatalf("%+v, %v", report, err)
			}
			trusts(h.Client, "fake", "other")
			trusts(later, "fake", "other")

			// Its reset is one of every driver.
			execResource(t, h.Client, `UPDATE loom_resource_bindings SET trusted=$2, incarnation=$3, revision=revision+1 WHERE service=$1`, h.reg.Service, false, uuid.New())
			trusts(h.Client)
			execResource(t, h.Client, `UPDATE loom_resource_bindings SET trusted=$2, revision=revision+1 WHERE service=$1`, h.reg.Service, true)
			trusts(h.Client)
		})
		t.Run("trusting one driver leaves the sweep of another alone", func(t *testing.T) {
			// Only "fake" is trusted, and has an orphan at the end of its grace.
			ripe := func(t *testing.T) (h *sweeps, orphan ResourceHandle, trust func()) {
				h = newSweeps(t, store)
				b, err := h.ResetResourceTrust(t.Context(), resourceTestAuthority(h.Client, resourceIncarnation(t, h.Client)))
				if err != nil {
					t.Fatal(err)
				}
				auth := resourceTestAuthority(h.Client, b.Incarnation)
				h.other.onList = func([]ResourceHandle) ([]ResourceHandle, error) { return nil, errors.New(sweepSecret) }
				if report, err := h.TrustResources(t.Context(), auth); !slices.Equal(report.Trusted, []string{"fake"}) {
					t.Fatalf("%+v, %v", report, err)
				}
				h.other.onList = nil
				orphan = h.fake.plant(h.key("fake"))
				h.run("refused_quarantined", 0)
				h.advance(LoopEvery)
				h.run("refused_quarantined", 0)
				h.advance(LoopEvery)
				return h, orphan, sync.OnceFunc(func() {
					if report, err := h.TrustResources(t.Context(), auth); err != nil || !slices.Equal(report.Trusted, []string{"other"}) {
						t.Errorf("%+v, %v", report, err)
					}
				})
			}
			for name, tc := range map[string]struct {
				during  func(h *sweeps, trust func())
				outcome string
			}{
				"between sweeps": {func(_ *sweeps, trust func()) { trust() }, ""},
				"during its inventory": {func(h *sweeps, trust func()) {
					h.fake.onList = func(all []ResourceHandle) ([]ResourceHandle, error) {
						h.fake.onList = nil // trust lists it too
						trust()
						return all, nil
					}
				}, "refused_quarantined"},
				"during the last look at its orphan": {func(h *sweeps, trust func()) {
					h.fake.onFind = func(found ResourceHandle, ok bool) (ResourceHandle, bool, error) { trust(); return found, ok, nil }
				}, "refused_quarantined"},
			} {
				t.Run(name, func(t *testing.T) {
					h, orphan, trust := ripe(t)
					tc.during(h, trust)
					h.run(tc.outcome, 1)
					if h.fake.has(orphan) {
						t.Fatal("its grace started over")
					}
					// The one trusted now has a whole grace of its own.
					young := h.other.plant(h.key("other"))
					h.run("", 0)
					h.advance(LoopEvery)
					h.run("", 0)
					h.keptBy(h.other, orphan, young)
					h.advance(LoopEvery)
					h.run("", 1)
				})
			}
			for name, during := range map[string]func(h *sweeps, reset func()){
				"but a reset during the inventory ends it": func(h *sweeps, reset func()) {
					h.fake.onList = func(all []ResourceHandle) ([]ResourceHandle, error) { reset(); return all, nil }
				},
				"but a reset during the last look ends it": func(h *sweeps, reset func()) {
					h.fake.onFind = func(found ResourceHandle, ok bool) (ResourceHandle, bool, error) { reset(); return found, ok, nil }
				},
			} {
				t.Run(name, func(t *testing.T) {
					h, orphan, _ := ripe(t)
					during(h, sync.OnceFunc(func() { rebindResources(t, h.Client) }))
					h.run("refused_stale", 0)
					h.fake.onList, h.fake.onFind = nil, nil
					h.run("", 0)
					h.kept(orphan)
				})
			}
		})
		t.Run("a later attempt needs the inventory of the earlier one's driver", func(t *testing.T) {
			h := newSweeps(t, store)
			in := newResourceTestInstance()
			earlier := openResourceOf(t, h.Client, in, "pod", "other")
			execResource(t, h.Client, `UPDATE loom_resources SET status='released', uncertain_start=$2 WHERE outside=$1`, earlier.outside, false)
			later := openResourceOf(t, h.Client, in, "pod", "fake")
			live := h.fake.plant(later.key(h.reg.Service))
			h.set(later, ResourceRunning, live.Ref)
			h.set(earlier, ResourceRunning, json.RawMessage(`{"id":"gone"}`)) // as a backup has it
			b, err := h.ResetResourceTrust(t.Context(), resourceTestAuthority(h.Client, resourceIncarnation(t, h.Client)))
			if err != nil {
				t.Fatal(err)
			}
			h.other.onList = func([]ResourceHandle) ([]ResourceHandle, error) { return nil, errors.New(sweepSecret) }
			report, err := h.TrustResources(t.Context(), resourceTestAuthority(h.Client, b.Incarnation))
			if ResourceRefusal(err) != "refused_inventory" || len(report.Trusted)+len(report.Superseded) != 0 {
				t.Fatalf("%+v, %v", report, err)
			}
			if a := reloadResource(t, h.Client, earlier); a.status != ResourceRunning || a.desired != resourceHold {
				t.Fatalf("withdrawn without an inventory: %+v", a)
			}
			h.other.onList = nil
			report, err = h.TrustResources(t.Context(), resourceTestAuthority(h.Client, b.Incarnation))
			if err != nil || !slices.Equal(report.Trusted, []string{"fake", "other"}) || !slices.Equal(report.Superseded, []string{earlier.outside}) {
				t.Fatalf("%+v, %v", report, err)
			}
		})
		t.Run("the report", func(t *testing.T) {
			h := newSweeps(t, store)
			orphan := h.fake.plant(h.key("fake"))
			unseen := openResourceOf(t, h.Client, newResourceTestInstance(), "egress", "other")
			h.set(unseen, ResourceRunning, json.RawMessage(`{"id":"unseen"}`))
			h.other.onList = func(all []ResourceHandle) ([]ResourceHandle, error) { return all, errors.New(sweepSecret) }
			report, err := h.InspectResourceInventory(t.Context())
			if ResourceRefusal(err) != "refused_inventory" || !strings.Contains(err.Error(), `driver "other"`) || strings.Contains(err.Error(), sweepSecret) {
				t.Fatal(err)
			}
			if !slices.Equal(report.Refused, []string{"other"}) || !slices.Equal(report.Compared, []string{"fake"}) ||
				len(report.Orphaned) != 1 || report.Orphaned[0].Outside != orphan.Key.Name || len(report.Missing) != 0 {
				t.Fatalf("%+v", report)
			}
			h.other.onList = nil
			if report, err = h.InspectResourceInventory(t.Context()); err != nil || len(report.Refused)+len(report.Compared) != 0 || len(report.Missing) != 1 {
				t.Fatalf("%+v, %v", report, err)
			}
		})
	})
}

func openResourceOf(t *testing.T, c *Client, in loopInstance, name, driver string) (a resourceAttempt) {
	t.Helper()
	if err := inResourceTx(t, c, func(tx Tx) (err error) {
		a, err = c.openResourceAttempt(t.Context(), tx, in, name, driver, json.RawMessage(`{"template":"job"}`), 0)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return a
}

func resourceIncarnation(t *testing.T, c *Client) uuid.UUID {
	t.Helper()
	b, ok, err := c.ResourceBinding(t.Context())
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	return b.Incarnation
}

// trustByDriver has "other" refused while "fake" is trusted, and then repaired.
// Every gate goes by the driver in between.
func trustByDriver(t *testing.T, store e2e.ResourceStore, disturb func(*sweeps) (repair func()), refusal string, names int) {
	ctx := t.Context()
	h := newSweeps(t, store)
	drivers := map[string]*sweepBackend{"fake": h.fake, "other": h.other}
	resources := map[string]string{"fake": "pod", "other": "egress"}
	held, old := map[string]resourceAttempt{}, map[string]resourceAttempt{}
	for driver, name := range resources {
		a := openResourceOf(t, h.Client, newResourceTestInstance(), name, driver)
		h.set(a, ResourceRunning, drivers[driver].plant(a.key(h.reg.Service)).Ref)
		held[driver] = a
		a = openResourceOf(t, h.Client, newResourceTestInstance(), name, driver)
		execResource(t, h.Client, `UPDATE loom_resources SET status='released', uncertain_start=$2, ended_at=clock_timestamp() WHERE outside=$1`, a.outside, false)
		old[driver] = a
	}
	b, err := h.ResetResourceTrust(ctx, resourceTestAuthority(h.Client, resourceIncarnation(t, h.Client)))
	if err != nil {
		t.Fatal(err)
	}
	repair := disturb(h)
	auth := resourceTestAuthority(h.Client, b.Incarnation)
	report, err := h.TrustResources(ctx, auth)
	if ResourceRefusal(err) != refusal || !strings.Contains(err.Error(), `driver "other"`) || strings.Contains(err.Error(), `driver "fake"`) {
		t.Fatalf("%v, want %s of other alone", err, refusal)
	}
	if !slices.Equal(report.Trusted, []string{"fake"}) || !slices.Equal(report.Adopted, []string{held["fake"].outside}) || len(report.Unaccounted) != names {
		t.Fatalf("%+v", report)
	}
	if n := countResource(t, h.Client, `SELECT count(*) FROM loom_resource_audit WHERE service=$1 AND action='trust' AND outcome=$2 AND reason='test driver=other'`,
		h.reg.Service, refusal); n != 1 {
		t.Fatalf("%d records of the refusal", n)
	}

	gates := func(driver string, open bool) {
		t.Helper()
		check := func(gate string, err error) {
			t.Helper()
			if open && err != nil || !open && !errors.Is(err, errResourceQuarantined) {
				t.Fatalf("%s of %s: %v, want it open: %v", gate, driver, err, open)
			}
		}
		check("opening", inResourceTx(t, h.Client, func(tx Tx) error {
			_, err := h.openResourceAttempt(ctx, tx, newResourceTestInstance(), resources[driver], driver, json.RawMessage(`{"template":"job"}`), 0)
			return err
		}))
		a := reloadResource(t, h.Client, held[driver])
		_, _, err := h.claimResourceAttempt(ctx, a, "worker", time.Minute)
		check("claiming", err)
		_, _, err = h.claimResourceCleanup(ctx, ResourceHandle{Key: h.key(driver), Ref: json.RawMessage(`{"id":"x"}`)}, "worker", time.Minute)
		check("cleaning up", err)

		// The store knows every attempt of a trusted driver, and only of that.
		_, err = h.ReleaseResource(ctx, ResourceTarget{
			ResourceOwner: ResourceOwner{"Lease", "ns", uuid.New(), resources[driver]}, Incarnation: b.Incarnation, Attempt: 1,
		}, "operator", "test")
		if open != errors.Is(err, errResourceTarget) || !open && err != nil {
			t.Fatalf("releasing a forgotten attempt of %s: %v", driver, err)
		}
		if err := h.archiveResources(ctx, "Lease", time.Now().Add(24*time.Hour)); err != nil {
			t.Fatal(err)
		}
		if n := countResource(t, h.Client, `SELECT count(*) FROM loom_resource_archive WHERE outside=$1`, old[driver].outside); (n == 1) != open {
			t.Fatalf("%d archived of %s", n, driver)
		}
	}
	gates("fake", true)
	gates("other", false)

	// The sweep neither asks the quarantined driver nor concludes anything of it.
	orphan := h.fake.plant(h.key("fake"))
	h.other.calls = nil
	h.run("refused_quarantined", 0)
	h.advance(LoopEvery)
	h.run("refused_quarantined", 0)
	h.advance(LoopEvery)
	h.run("refused_quarantined", 1)
	if h.fake.has(orphan) || len(h.other.calls) != 0 {
		t.Fatalf("the orphan is left: %v, calls of the quarantined driver %q", h.fake.has(orphan), h.other.calls)
	}

	repair()
	if report, err = h.TrustResources(ctx, auth); err != nil || !slices.Equal(report.Trusted, []string{"other"}) || !slices.Equal(report.Adopted, []string{held["other"].outside}) {
		t.Fatalf("%+v, %v", report, err)
	}
	gates("other", true)
	if _, err := h.TrustResources(ctx, auth); ResourceRefusal(err) != "refused_trusted" {
		t.Fatal(err)
	}
}
