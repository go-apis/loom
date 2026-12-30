package loom

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The inventories here are synthetic: sweepBackend holds handles in memory
// and reaches no host.

// sweepSecret is in every backend identity and error. It must stay there.
const sweepSecret = "sekret"

type sweepBackend struct {
	ResourceDriver // any other call panics

	mu     sync.Mutex
	live   []ResourceHandle // in every scope
	calls  []string
	onList func([]ResourceHandle) ([]ResourceHandle, error) // changes the answer
	onFind func(ResourceHandle, bool) (ResourceHandle, bool, error)
	onStop func() error
}

func (d *sweepBackend) Local() bool                        { return false }
func (d *sweepBackend) ReplaySafe() bool                   { return false }
func (d *sweepBackend) ValidateSpec(json.RawMessage) error { return nil }

func (d *sweepBackend) called(call string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls = append(d.calls, call)
}

func (d *sweepBackend) List(_ context.Context, scope ResourceScope) ([]ResourceHandle, error) {
	d.called("list")
	d.mu.Lock()
	var all []ResourceHandle
	for _, h := range d.live {
		if h.Key.Scope == scope {
			all = append(all, h)
		}
	}
	d.mu.Unlock()
	if d.onList != nil {
		return d.onList(all)
	}
	return all, nil
}

func (d *sweepBackend) Find(_ context.Context, key ResourceKey) (h ResourceHandle, found bool, err error) {
	d.called("find")
	d.mu.Lock()
	if i := slices.IndexFunc(d.live, func(h ResourceHandle) bool { return h.Key == key }); i >= 0 {
		h, found = d.live[i], true
	}
	d.mu.Unlock()
	if d.onFind != nil {
		return d.onFind(h, found)
	}
	return h, found, nil
}

func (d *sweepBackend) Stop(_ context.Context, h ResourceHandle) error {
	d.called("stop")
	if d.onStop != nil {
		if err := d.onStop(); err != nil {
			return err
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.live = slices.DeleteFunc(d.live, func(live ResourceHandle) bool { return string(live.Ref) == string(h.Ref) })
	return nil
}

func (d *sweepBackend) plant(key ResourceKey) ResourceHandle {
	d.mu.Lock()
	defer d.mu.Unlock()
	h := ResourceHandle{Key: key, Ref: json.RawMessage(fmt.Sprintf(`{"id":"%s-%s"}`, sweepSecret, uuid.New()))}
	d.live = append(d.live, h)
	return h
}

func (d *sweepBackend) count(call string) (n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.calls {
		if c == call {
			n++
		}
	}
	return n
}

func (d *sweepBackend) has(h ResourceHandle) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.ContainsFunc(d.live, func(live ResourceHandle) bool { return string(live.Ref) == string(h.Ref) })
}

// sweeps is a service of its own with a trusted store and two drivers. The
// store's clock moves only by advance.
type sweeps struct {
	*Client
	t           *testing.T
	fake, other *sweepBackend
	sweep       *resourceSweep
	clock       *faultschedule.Schedule
	elapsed     time.Duration
	logs        *bytes.Buffer
	connect     func(change ...func(*Config)) *Client // another controller
}

func newSweeps(t *testing.T, store e2e.ResourceStore, change ...func(*Config)) *sweeps {
	t.Helper()
	h := &sweeps{
		t: t, fake: &sweepBackend{}, other: &sweepBackend{}, logs: &bytes.Buffer{},
		clock: faultschedule.New(0, time.Now().UTC().Truncate(time.Microsecond)),
	}
	log := slog.New(slog.NewTextHandler(h.logs, nil))
	service := "sweep-" + uuid.NewString()[:8]
	h.connect = func(change ...func(*Config)) *Client {
		cfg := resourceTestConfig(store, h.fake)
		cfg.ResourceDrivers["other"] = h.other
		cfg.Registry.Service = service
		cfg.Registry.Aggregates[0].Resources[1].Driver = "other"
		cfg.Logger = log
		cfg.ResourceSweepCleanup = true
		for _, f := range change {
			f(&cfg)
		}
		c := openResourceTest(t, cfg)
		c.db = &workflowTestStorage{workflowTestSQL{c.db, h.clock.Clock(), c.pool == nil}, c.db}
		return c
	}
	h.Client = h.connect(change...)
	provisionResources(t, h.Client)
	h.fake.calls, h.other.calls = nil, nil
	h.restart()
	t.Cleanup(func() {
		if strings.Contains(h.logs.String(), sweepSecret) {
			t.Errorf("a log holds backend text:\n%s", h.logs)
		}
		if audit := strings.Join(h.audit("%"), "\n"); strings.Contains(audit, sweepSecret) {
			t.Errorf("the audit holds backend text:\n%s", audit)
		}
	})
	return h
}

func (h *sweeps) restart() { h.sweep = h.newResourceSweep() }

func (h *sweeps) advance(d time.Duration) {
	h.t.Helper()
	h.elapsed += d
	h.clock.At(h.elapsed, "advance", func(time.Time) error { return nil })
	if err := h.clock.Run(nil); err != nil {
		h.t.Fatal(err)
	}
}

// audit is the sweep decisions on record for an outside name, or for all
// with "%", as "outcome mode [driver] [resource/attempt]".
func (h *sweeps) audit(outside string) (all []string) {
	h.t.Helper()
	ctx := context.WithoutCancel(h.t.Context())
	rows, err := h.db.Query(ctx, `SELECT outcome, reason, name, attempt, evidence, actor FROM loom_resource_audit
		WHERE service=$1 AND action='sweep' AND evidence LIKE $2 ORDER BY id`, h.reg.Service, outside)
	if err != nil {
		h.t.Error(err)
		return nil
	}
	defer rows.Close()
	for rows.Next() {
		var outcome, reason, name, evidence, actor string
		var attempt int
		if err := rows.Scan(&outcome, &reason, &name, &attempt, &evidence, &actor); err != nil {
			h.t.Error(err)
			return nil
		}
		if !strings.HasPrefix(actor, "controller ") {
			h.t.Errorf("%s by %q", outcome, actor)
		}
		line := outcome + " " + reason
		if name != "" {
			line += fmt.Sprintf(" %s/%d", name, attempt)
		}
		if outside == "%" {
			line += " " + evidence
		}
		all = append(all, line)
	}
	return all
}

func (h *sweeps) wantAudit(outside string, want ...string) {
	h.t.Helper()
	if got := h.audit(outside); !slices.Equal(got, want) {
		h.t.Fatalf("audit\ngot  %q\nwant %q", got, want)
	}
}

// key is the full identity of an attempt this store has no row for.
func (h *sweeps) key(driver string) ResourceKey {
	h.t.Helper()
	key, err := newResourceKey(h.resourceScope(driver), uuid.New(), "Lease", "ns", uuid.New(), "pod", 1, json.RawMessage(`{"template":"job"}`))
	if err != nil {
		h.t.Fatal(err)
	}
	return key
}

func (h *sweeps) set(a resourceAttempt, status string, ref json.RawMessage) {
	h.t.Helper()
	execResource(h.t, h.Client, `UPDATE loom_resources SET status=$2, handle=$3 WHERE outside=$1`, a.outside, status, jsonText(ref))
}

// held opens an attempt and gives it an instance that runs.
func (h *sweeps) held() (resourceAttempt, ResourceHandle) {
	h.t.Helper()
	a := openResource(h.t, h.Client, newResourceTestInstance(), "pod")
	live := h.fake.plant(a.key(h.reg.Service))
	h.set(a, ResourceRunning, live.Ref)
	return a, live
}

func (h *sweeps) run(outcome string, removed int) resourceSweepReport {
	h.t.Helper()
	stops := h.fake.count("stop") + h.other.count("stop")
	r := h.sweep.sweep(h.t.Context())
	stops = h.fake.count("stop") + h.other.count("stop") - stops
	if r.outcome != outcome || r.removed != removed || stops != removed {
		h.t.Fatalf("sweep %+v with %d stops, want outcome %q and %d removed\n%s", r, stops, outcome, removed, h.logs)
	}
	return r
}

// ripe plants an orphan of each driver that the next sweep would stop.
func (h *sweeps) ripe() (fake, other ResourceHandle) {
	h.t.Helper()
	fake, other = h.fake.plant(h.key("fake")), h.other.plant(h.key("other"))
	h.run("", 0)
	h.advance(LoopEvery)
	h.run("", 0)
	h.advance(LoopEvery)
	return fake, other
}

func (h *sweeps) kept(handles ...ResourceHandle) {
	h.t.Helper()
	for _, live := range handles {
		if !h.fake.has(live) && !h.other.has(live) {
			h.t.Fatalf("%s was stopped", live.Key.Name)
		}
	}
	if n := h.fake.count("stop") + h.other.count("stop"); n != 0 {
		h.t.Fatalf("%d stops", n)
	}
}

// keptBy is kept for one driver, while the orphan of its peer was stopped.
func (h *sweeps) keptBy(driver *sweepBackend, peers ResourceHandle, handles ...ResourceHandle) {
	h.t.Helper()
	for _, live := range handles {
		if !driver.has(live) {
			h.t.Fatalf("%s was stopped", live.Key.Name)
		}
	}
	if n := driver.count("stop"); n != 0 {
		h.t.Fatalf("%d stops", n)
	}
	if h.fake.has(peers) || h.other.has(peers) {
		h.t.Fatal("the other driver's orphan is still there")
	}
}

func TestAnOrphanIsStoppedAndAnOwnedOneKept(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("after opt-in and grace", func(t *testing.T) {
			h := newSweeps(t, store)
			var owned []ResourceHandle
			openResource(t, h.Client, newResourceTestInstance(), "pod") // requested, with no instance yet
			for _, status := range []string{"requested", "starting", "running", "unknown", "exited", "gone", "start_failed", "stopping"} {
				for _, recorded := range []bool{true, false} {
					a, live := h.held()
					ref := live.Ref
					if !recorded {
						ref = nil
					}
					h.set(a, status, ref)
					owned = append(owned, live)
				}
			}
			unrecorded := h.fake.plant(h.key("fake"))
			second := h.other.plant(h.key("other"))
			a, released := h.held()
			h.set(a, ResourceReleased, released.Ref)

			if r := h.run("", 0); r.orphans != 3 || r.matured != 0 || r.listed != len(owned)+3 {
				t.Fatalf("first sweep %+v", r)
			}
			h.wantAudit(unrecorded.Key.Name) // once is not yet worth a record
			h.advance(LoopEvery)
			h.run("", 0)
			h.advance(LoopEvery - time.Microsecond)
			if r := h.run("", 0); r.matured != 0 { // the third sweep, and just short of the grace
				t.Fatalf("matured early: %+v", r)
			}
			h.advance(time.Microsecond)
			if r := h.run("", 3); r.matured != 3 {
				t.Fatalf("at the grace %+v", r)
			}
			for _, gone := range []ResourceHandle{unrecorded, released, second} {
				if h.fake.has(gone) || h.other.has(gone) {
					t.Fatalf("%s is still there", gone.Key.Name)
				}
			}
			for _, live := range owned {
				if !h.fake.has(live) {
					t.Fatalf("an owned instance was stopped: %s", live.Key.Name)
				}
			}
			if finds := h.fake.count("find") + h.other.count("find"); finds != 3 {
				t.Fatalf("%d finds", finds)
			}
			h.wantAudit(unrecorded.Key.Name, "quarantined cleanup driver=fake", "stopping cleanup driver=fake", "removed cleanup driver=fake")
			h.wantAudit(released.Key.Name, "quarantined cleanup driver=fake pod/1", "stopping cleanup driver=fake pod/1", "removed cleanup driver=fake pod/1")
			logged := map[string]int{} // by level, text and decision
			for line := range strings.Lines(h.logs.String()) {
				if m := regexp.MustCompile(`(level=\w+ msg="resource orphan [^"]*") .*(decision=\w+)`).FindStringSubmatch(line); m != nil {
					logged[m[1]+" "+m[2]]++
				}
			}
			if want := map[string]int{
				`level=WARN msg="resource orphan suspected" decision=quarantined`:                                 3,
				`level=WARN msg="resource orphan removed: its driver confirmed that it is gone" decision=removed`: 3,
			}; !maps.Equal(logged, want) {
				t.Errorf("logged %v, want %v", logged, want)
			}
			if n := countResource(t, h.Client, `SELECT count(*) FROM loom_resource_cleanups WHERE service=$1 AND purpose='cleanup' AND outcome='removed' AND claim_id IS NULL`, h.reg.Service); n != 3 {
				t.Fatalf("%d settled claims", n)
			}
			h.advance(LoopEvery)
			h.run("", 0)
		})

		t.Run("report only by default", func(t *testing.T) {
			h := newSweeps(t, store, func(cfg *Config) { cfg.ResourceSweepCleanup = Config{}.ResourceSweepCleanup })
			fake, other := h.ripe()
			for range 5 {
				if r := h.run("", 0); r.matured != 2 {
					t.Fatalf("%+v", r)
				}
				h.advance(LoopEvery)
			}
			h.kept(fake, other)
			if h.fake.count("find") != 0 || countResource(t, h.Client, `SELECT count(*) FROM loom_resource_cleanups WHERE service=$1`, h.reg.Service) != 0 {
				t.Fatal("a report claimed or looked for an instance")
			}
			h.wantAudit(fake.Key.Name, "quarantined report_only driver=fake", "would_stop report_only driver=fake")
			h.wantAudit(other.Key.Name, "quarantined report_only driver=other", "would_stop report_only driver=other")
		})

		t.Run("a configured grace", func(t *testing.T) {
			h := newSweeps(t, store, func(cfg *Config) { cfg.ResourceOrphanGrace = time.Nanosecond })
			h.fake.plant(h.key("fake"))
			h.run("", 0) // however short the grace, one sweep is not enough
			h.advance(time.Microsecond)
			h.run("", 1)

			for _, change := range []func(*Config){
				func(cfg *Config) { cfg.ResourceOrphanGrace = -1 },
				func(cfg *Config) { cfg.ResourceSweepMax = -1 },
			} {
				cfg := resourceTestConfig(store, h.fake)
				change(&cfg)
				if _, err := New(cfg); err == nil {
					t.Fatal("a negative setting was accepted")
				}
			}
		})

		t.Run("a stop that fails", func(t *testing.T) {
			h := newSweeps(t, store)
			fake, _ := h.ripe()
			h.fake.onStop = func() error { return errors.New(sweepSecret) }
			r := h.sweep.sweep(t.Context())
			if r.outcome != "" || r.removed != 1 || h.fake.count("stop") != 1 || h.other.count("stop") != 1 {
				t.Fatalf("%+v", r) // the other driver's is not held up
			}
			h.fake.onStop = func() error { panic(sweepSecret) }
			h.advance(LoopEvery)
			h.run("", 0) // it waits its grace again
			h.advance(2 * LoopEvery)
			if h.sweep.sweep(t.Context()); h.fake.count("stop") != 2 {
				t.Fatal("not tried again")
			}
			h.fake.onStop = nil
			h.run("", 0)
			h.advance(2 * LoopEvery)
			h.run("", 1)
			h.wantAudit(fake.Key.Name, "quarantined cleanup driver=fake", "stopping cleanup driver=fake", "stop_failed cleanup driver=fake",
				"stopping cleanup driver=fake", "stop_failed cleanup driver=fake", "stopping cleanup driver=fake", "removed cleanup driver=fake")
		})
	})
}

func TestTheSweepStopsAtItsLimit(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		plant := func(h *sweeps, fake, other int) {
			for range fake {
				h.fake.plant(h.key("fake"))
			}
			for range other {
				h.other.plant(h.key("other"))
			}
		}
		for _, tc := range []struct {
			name        string
			fake, other int
			limit       int // 0 is the default, 50
			removed     int
			over        string // what is on record of the drivers above it
		}{
			{name: "60 of two drivers", fake: 30, other: 30, removed: 60},
			{name: "one above", fake: 1, other: 51, removed: 1, over: "orphans=51 limit=50 driver=other"},
			{name: "at the limit", fake: 50, other: 1, removed: 51},
			{name: "one above a configured limit", fake: 3, other: 2, limit: 2, removed: 2, over: "orphans=3 limit=2 driver=fake"},
			{name: "two above it", fake: 3, other: 4, limit: 2, over: "orphans=3 limit=2 driver=fake, orphans=4 limit=2 driver=other"},
			{name: "at a configured limit", fake: 2, other: 2, limit: 2, removed: 4},
		} {
			t.Run(tc.name, func(t *testing.T) {
				h := newSweeps(t, store, func(cfg *Config) { cfg.ResourceSweepMax = tc.limit })
				plant(h, tc.fake, tc.other)
				outcome := ""
				if tc.over != "" {
					outcome = sweepOverLimit
				}
				h.run(outcome, 0)
				h.advance(2 * LoopEvery)
				if r := h.run(outcome, tc.removed); r.matured != tc.fake+tc.other {
					t.Fatalf("%+v", r)
				}
				if tc.over == "" {
					return
				}
				h.advance(LoopEvery)
				h.run(outcome, 0)
				if h.fake.count("find")+h.other.count("find") != tc.removed {
					t.Fatal("a sweep above its limit went on to an instance")
				}
				// The alert repeats, its record does not.
				if n := strings.Count(h.logs.String(), "level=ERROR"); n != 3 {
					t.Fatalf("%d alerts:\n%s", n, h.logs)
				}
				h.wantAudit(tc.over, "over_limit cleanup")
				// Nothing else is on record but the stops of a driver within the limit.
				want := map[string]int{"over_limit cleanup " + tc.over: 1}
				for driver, n := range map[string]int{"fake": tc.fake, "other": tc.other} {
					if n <= cmp.Or(tc.limit, 50) {
						want["stopping cleanup driver="+driver], want["removed cleanup driver="+driver] = n, n
					}
				}
				got := map[string]int{}
				for _, line := range h.audit("%") {
					if i := strings.LastIndex(line, " "); strings.Contains(line, " cleanup driver=") {
						line = line[:i] // without the instance's name
					}
					got[line]++
				}
				if !maps.Equal(got, want) {
					t.Fatalf("records %v, want %v", got, want)
				}
			})
		}

		t.Run("suspects in their grace count", func(t *testing.T) {
			h := newSweeps(t, store, func(cfg *Config) { cfg.ResourceSweepMax = 1 })
			h.ripe()
			late := h.fake.plant(h.key("fake"))
			if r := h.run(sweepOverLimit, 1); r.matured != 2 || r.orphans != 3 {
				t.Fatalf("%+v", r)
			}
			// An operator removed it: the others were suspected all along.
			if err := h.fake.Stop(t.Context(), late); err != nil {
				t.Fatal(err)
			}
			h.advance(LoopEvery)
			h.fake.calls = nil
			h.run("", 1)
		})

		t.Run("reporting alerts too", func(t *testing.T) {
			h := newSweeps(t, store, func(cfg *Config) { cfg.ResourceSweepMax, cfg.ResourceSweepCleanup = 2, false })
			plant(h, 3, 1)
			h.run(sweepOverLimit, 0)
			h.wantAudit("orphans=3 limit=2 driver=fake", "over_limit report_only")
		})
	})
}

// Each case disturbs a sweep that would otherwise stop an orphan of each
// driver, and nothing may be stopped of a driver that it is about.
func TestResourceSweepQuarantine(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		partial := func(all []ResourceHandle) ([]ResourceHandle, error) {
			return all[:len(all)/2], errors.New("page 2: " + sweepSecret)
		}

		t.Run("undisturbed", func(t *testing.T) {
			h := newSweeps(t, store)
			h.ripe()
			h.run("", 2)
		})

		t.Run("empty store", func(t *testing.T) {
			h := newSweeps(t, store)
			fake, other := h.ripe()
			execResource(t, h.Client, `DELETE FROM loom_resource_bindings WHERE service=$1`, h.reg.Service)
			lists := h.fake.count("list")
			h.run("refused_unbound", 0)
			// Bound anew, but not trusted.
			if _, err := h.BindResources(ctx, resourceTestAuthority(h.Client, uuid.Nil)); err != nil {
				t.Fatal(err)
			}
			h.run("refused_quarantined", 0)
			h.advance(2 * LoopEvery)
			h.run("refused_quarantined", 0)
			if h.fake.count("list") != lists {
				t.Fatal("inventory taken for a store that proves nothing")
			}
			h.kept(fake, other)
		})

		t.Run("wrong store", func(t *testing.T) {
			h := newSweeps(t, store)
			fake, other := h.ripe()
			for outcome, change := range map[string]func(*Config){
				"refused_installation_mismatch": func(cfg *Config) { cfg.ResourceInstallationID = uuid.New() },
				"refused_host_mismatch":         func(cfg *Config) { cfg.ResourceHostID = "host-2" },
			} {
				if r := h.connect(change).newResourceSweep().sweep(ctx); r.outcome != outcome || r.listed != 0 {
					t.Fatalf("%+v, want %s", r, outcome)
				}
			}
			h.kept(fake, other)
		})

		t.Run("restored store", func(t *testing.T) {
			h := newSweeps(t, store)
			lost := openResource(t, h.Client, newResourceTestInstance(), "pod")
			live := h.fake.plant(lost.key(h.reg.Service))
			h.set(lost, ResourceRunning, live.Ref)
			fake, other := h.ripe()
			// The backup is from before the attempt.
			execResource(t, h.Client, `DELETE FROM loom_resources WHERE outside=$1`, lost.outside)
			b, _, err := h.ResourceBinding(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if b, err = h.ResetResourceTrust(ctx, resourceTestAuthority(h.Client, b.Incarnation)); err != nil {
				t.Fatal(err)
			}
			h.run("refused_quarantined", 0)
			h.kept(live, fake, other)
			// It cannot be trusted with the orphans, which an operator removes,
			// nor without evidence of the lost attempt.
			h.fake.live, h.other.live = []ResourceHandle{live}, nil
			auth := resourceTestAuthority(h.Client, b.Incarnation)
			if _, err := h.TrustResources(ctx, auth); !errors.Is(err, errResourceUnaccounted) {
				t.Fatal(err)
			}
			if _, err := h.TrustResources(ctx, auth, ResourceOwnership{
				Driver: "fake", Aggregate: lost.instance.aggregate, Namespace: lost.instance.namespace, InstanceID: lost.instance.id,
				Resource: lost.name, Attempt: lost.attempt, Incarnation: lost.incarnation, Spec: lost.spec,
			}); err != nil {
				t.Fatal(err)
			}
			for range 4 {
				if r := h.run("", 0); r.orphans != 0 || r.listed != 1 {
					t.Fatalf("adopted work is suspected: %+v", r)
				}
				h.advance(LoopEvery)
			}
			h.kept(live)
			h.wantAudit("", "refused_quarantined cleanup", "complete cleanup")
		})

		t.Run("trust reset and restored between sweeps", func(t *testing.T) {
			h := newSweeps(t, store)
			fake, other := h.ripe()
			rebindResources(t, h.Client)
			h.run("", 0) // the grace starts over
			h.kept(fake, other)
		})

		t.Run("binding changed during the inventory", func(t *testing.T) {
			h := newSweeps(t, store)
			fake, other := h.ripe()
			h.other.onList = func(all []ResourceHandle) ([]ResourceHandle, error) {
				rebindResources(t, h.Client)
				return all, nil
			}
			h.run("refused_stale", 0)
			h.kept(fake, other)
		})

		t.Run("incomplete list", func(t *testing.T) {
			for name, answer := range map[string]func([]ResourceHandle) ([]ResourceHandle, error){
				"partial": partial,
				"error with everything": func(all []ResourceHandle) ([]ResourceHandle, error) {
					return all, errors.New(sweepSecret)
				},
				"panic": func([]ResourceHandle) ([]ResourceHandle, error) { panic(sweepSecret) },
			} {
				t.Run(name, func(t *testing.T) {
					h := newSweeps(t, store)
					fake, other := h.ripe()
					h.other.onList = answer
					h.run("refused_inventory", 1)
					h.other.onList = nil
					h.advance(time.Second)
					h.run("", 0)
					h.advance(2*LoopEvery - time.Second)
					h.run("", 0)
					h.keptBy(h.other, fake, other)
					h.advance(time.Second)
					h.run("", 1) // a whole grace after the fault
				})
			}
		})

		t.Run("a driver with attempts and no registration", func(t *testing.T) {
			h := newSweeps(t, store)
			a, _ := h.held()
			fake, other := h.ripe()
			execResource(t, h.Client, `UPDATE loom_resources SET driver='retired' WHERE outside=$1`, a.outside)
			// What the attempt was moved from now lists an instance without one.
			h.run("refused_inventory", 2)
			if h.fake.has(fake) || h.other.has(other) {
				t.Fatal("the drivers that are registered were not swept")
			}
			h.wantAudit("%driver=retired%", "refused_inventory cleanup")
		})

		t.Run("interrupted grace", func(t *testing.T) {
			for name, interrupt := range map[string]func(*sweeps){
				"restart": func(h *sweeps) { h.restart() },
				"gap":     func(h *sweeps) { h.advance(resourceSweepGap) },
				"clock set back": func(h *sweeps) {
					h.sweep.ended = h.sweep.ended.Add(time.Hour)
				},
				"not listed once": func(h *sweeps) {
					h.fake.onList = func([]ResourceHandle) ([]ResourceHandle, error) { return nil, nil }
					h.other.onList = h.fake.onList
					h.run("", 0)
					h.fake.onList, h.other.onList = nil, nil
				},
			} {
				t.Run(name, func(t *testing.T) {
					h := newSweeps(t, store)
					fake, other := h.ripe()
					interrupt(h)
					if r := h.run("", 0); r.orphans != 2 || r.matured != 0 {
						t.Fatalf("%+v", r)
					}
					h.kept(fake, other)
				})
			}
		})

		t.Run("another installation", func(t *testing.T) {
			// It shares the backend and the service's name. Its twin has the
			// same everything but the installation.
			h := newSweeps(t, store)
			mine := h.key("fake")
			twin := mine
			twin.Scope.InstallationID = uuid.NewString()
			theirs := h.fake.plant(twin)
			h.run("", 0)
			h.advance(2 * LoopEvery)
			if r := h.run("", 0); r.listed != 0 || r.orphans != 0 {
				t.Fatalf("%+v", r)
			}
			own := h.fake.plant(mine)
			h.run("", 0)
			h.advance(2 * LoopEvery)
			h.run("", 1)
			if h.fake.has(own) || !h.fake.has(theirs) {
				t.Fatal("stopped by name")
			}
		})

		t.Run("ownership in doubt", func(t *testing.T) {
			for name, tc := range map[string]struct {
				change  func(*sweeps, *ResourceHandle)
				outcome string
			}{
				"another installation listed": {func(_ *sweeps, l *ResourceHandle) { l.Key.Scope.InstallationID = uuid.NewString() }, "refused_inventory"},
				"another service listed":      {func(_ *sweeps, l *ResourceHandle) { l.Key.Scope.Service = "x" }, "refused_inventory"},
				"another driver listed":       {func(_ *sweeps, l *ResourceHandle) { l.Key.Scope.Driver = "other" }, "refused_inventory"},
				"only a name":                 {func(_ *sweeps, l *ResourceHandle) { l.Key.OwnerDigest, l.Key.SpecDigest = "", "" }, "refused_ownership"},
				"no spec digest":              {func(_ *sweeps, l *ResourceHandle) { l.Key.SpecDigest = "" }, "refused_ownership"},
				"another owner's name":        {func(h *sweeps, l *ResourceHandle) { l.Key.Name = h.key("fake").Name }, "refused_ownership"},
				"a shortened digest":          {func(_ *sweeps, l *ResourceHandle) { l.Key.OwnerDigest = l.Key.OwnerDigest[:12] }, "refused_ownership"},
				"text in the name":            {func(_ *sweeps, l *ResourceHandle) { l.Key.Name = "loom-" + sweepSecret + " x-" + l.Key.OwnerDigest }, "refused_ownership"},
				"no backend identity":         {func(_ *sweeps, l *ResourceHandle) { l.Ref = json.RawMessage(`{}`) }, "refused_ownership"},
			} {
				t.Run(name, func(t *testing.T) {
					h := newSweeps(t, store)
					fake, other := h.ripe()
					odd := h.fake.plant(h.key("fake"))
					tc.change(h, &odd)
					h.fake.onList = func(all []ResourceHandle) ([]ResourceHandle, error) {
						return append(all[:len(all)-1:len(all)-1], odd), nil
					}
					h.run(tc.outcome, 1)
					h.keptBy(h.fake, other, fake)
				})
			}
			for name, add := range map[string]func(*sweeps){
				"one name twice": func(h *sweeps) { h.fake.plant(h.fake.live[0].Key) },
				"one instance under two names": func(h *sweeps) {
					h.fake.live = append(h.fake.live, ResourceHandle{Key: h.key("fake"), Ref: h.fake.live[0].Ref})
				},
				"another instance than its attempt's": func(h *sweeps) {
					a, _ := h.held()
					h.set(a, ResourceRunning, json.RawMessage(`"replaced"`))
				},
				"another spec than its attempt's": func(h *sweeps) {
					a, _ := h.held()
					execResource(t, h.Client, `UPDATE loom_resources SET status='released', spec_digest='x' WHERE outside=$1`, a.outside)
				},
			} {
				t.Run(name, func(t *testing.T) {
					h := newSweeps(t, store)
					fake, other := h.ripe()
					add(h)
					h.run("refused_ownership", 1)
					h.keptBy(h.fake, other, fake)
				})
			}
		})

		t.Run("ownership changed", func(t *testing.T) {
			h := newSweeps(t, store)
			a, live := h.held()
			h.set(a, ResourceReleased, live.Ref)
			h.run("", 0)
			h.advance(2 * LoopEvery)
			// Its row went between two sweeps: they do not agree.
			execResource(t, h.Client, `DELETE FROM loom_resources WHERE outside=$1`, a.outside)
			h.run("", 0)
			h.kept(live)
		})

		// What happens after the inventory was found in order: before the
		// claim, or during the last look at the instance.
		t.Run("races", func(t *testing.T) {
			lose := func(h *sweeps, orphan ResourceHandle, outcome string) {
				t.Helper()
				h.run(outcome, 0)
				h.kept(orphan)
				if n := countResource(t, h.Client, `SELECT count(*) FROM loom_resource_audit WHERE service=$1 AND outcome='stopping'`, h.reg.Service); n != 0 {
					t.Fatal("a stop is on record")
				}
			}
			// released is a ripe orphan with a released attempt.
			released := func(h *sweeps) (resourceAttempt, ResourceHandle) {
				a, live := h.held()
				h.set(a, ResourceReleased, live.Ref)
				h.run("", 0)
				h.advance(2 * LoopEvery)
				return a, live
			}
			during := func(h *sweeps, f func()) {
				h.fake.onFind = func(l ResourceHandle, ok bool) (ResourceHandle, bool, error) { f(); return l, ok, nil }
			}

			t.Run("adopted before the claim", func(t *testing.T) {
				h := newSweeps(t, store)
				a, live := released(h)
				var r resourceSweepReport
				if err := h.sweep.observe(ctx, &r); err != nil || r.matured != 1 {
					t.Fatalf("%+v %v", r, err)
				}
				h.set(a, ResourceRunning, live.Ref)
				if err := h.sweep.decide(ctx, &r, time.Now()); err != nil || !errors.Is(r.refused["fake"], errResourceClaimed) {
					t.Fatalf("%v, refused %v", err, r.refused)
				}
				h.kept(live)
			})
			t.Run("owned during the last look", func(t *testing.T) {
				h := newSweeps(t, store)
				a, live := released(h)
				during(h, func() { h.set(a, ResourceRunning, live.Ref) })
				lose(h, live, "refused_claimed")
				h.wantAudit(live.Key.Name, "refused_claimed cleanup driver=fake pod/1")
			})
			t.Run("adoption is kept out", func(t *testing.T) {
				h := newSweeps(t, store)
				in, incarnation, spec := newResourceTestInstance(), uuid.New(), json.RawMessage(`{"template":"job"}`)
				key, err := newResourceKey(h.resourceScope("fake"), incarnation, in.aggregate, in.namespace, in.id, "pod", 1, spec)
				if err != nil {
					t.Fatal(err)
				}
				live := h.fake.plant(key)
				h.run("", 0)
				h.advance(2 * LoopEvery)
				during(h, func() {
					b, _, err := h.ResourceBinding(ctx)
					if err != nil {
						t.Error(err)
					}
					if b, err = h.ResetResourceTrust(ctx, resourceTestAuthority(h.Client, b.Incarnation)); err != nil {
						t.Error(err)
					}
					_, err = h.TrustResources(ctx, resourceTestAuthority(h.Client, b.Incarnation), ResourceOwnership{
						Driver: "fake", Aggregate: in.aggregate, Namespace: in.namespace, InstanceID: in.id, Resource: "pod", Attempt: 1, Incarnation: incarnation, Spec: spec,
					})
					if !errors.Is(err, errResourceUnaccounted) {
						t.Errorf("adopted under a cleanup claim: %v", err)
					}
				})
				lose(h, live, "refused_quarantined")
			})
			t.Run("another cleanup", func(t *testing.T) {
				h := newSweeps(t, store)
				_, live := released(h)
				if _, ok, err := h.claimResourceCleanup(ctx, live, "another", time.Minute); err != nil || !ok {
					t.Fatal(ok, err)
				}
				lose(h, live, "refused_claimed")
			})
			t.Run("the claim ran out", func(t *testing.T) {
				h := newSweeps(t, store)
				_, live := released(h)
				during(h, func() { h.advance(time.Minute) })
				lose(h, live, "refused_claimed")
			})
			t.Run("its name reused", func(t *testing.T) {
				h := newSweeps(t, store)
				_, live := released(h)
				h.fake.onFind = func(l ResourceHandle, _ bool) (ResourceHandle, bool, error) {
					l.Ref = json.RawMessage(`"another"`)
					return l, true, nil
				}
				lose(h, live, "refused_ownership")
			})
			t.Run("its owner changed", func(t *testing.T) {
				h := newSweeps(t, store)
				_, live := released(h)
				h.fake.onFind = func(l ResourceHandle, _ bool) (ResourceHandle, bool, error) {
					l.Key.SpecDigest = h.key("fake").OwnerDigest
					return l, true, nil
				}
				lose(h, live, "refused_ownership")
			})
			for decision, answer := range map[string]func(ResourceHandle, bool) (ResourceHandle, bool, error){
				sweepMissing:     func(ResourceHandle, bool) (ResourceHandle, bool, error) { return ResourceHandle{}, false, nil },
				sweepUnconfirmed: func(l ResourceHandle, _ bool) (ResourceHandle, bool, error) { return l, true, errors.New(sweepSecret) },
				sweepUnconfirmed + " after a panic": func(ResourceHandle, bool) (ResourceHandle, bool, error) {
					panic(sweepSecret)
				},
			} {
				t.Run(decision, func(t *testing.T) {
					h := newSweeps(t, store)
					_, live := released(h)
					h.fake.onFind = answer
					lose(h, live, "")
					decision, _, _ := strings.Cut(decision, " ")
					h.wantAudit(live.Key.Name, decision+" cleanup driver=fake pod/1")
					h.fake.onFind = nil
					h.run("", 0) // it has to wait its grace again
					h.kept(live)
				})
			}
			t.Run("a commit that is not acknowledged", func(t *testing.T) {
				h := newSweeps(t, store)
				_, live := released(h)
				h.db = &fenceStore{Storage: h.db, commit: func(sql string) commitFault {
					if strings.Contains(sql, "UPDATE loom_resource_cleanups SET lease_until") {
						return commitLost
					}
					return commitKept
				}}
				lose(h, live, sweepFailed)
			})
			t.Run("shutdown", func(t *testing.T) {
				h := newSweeps(t, store)
				_, live := released(h)
				ctx, cancel := context.WithCancel(ctx)
				during(h, cancel)
				if r := h.sweep.sweep(ctx); r.outcome != sweepInterrupted {
					t.Fatalf("%+v", r)
				}
				h.kept(live)
				h.wantAudit(live.Key.Name, "interrupted cleanup driver=fake pod/1")
			})
			t.Run("two controllers", func(t *testing.T) {
				h := newSweeps(t, store)
				second := h.connect().newResourceSweep()
				h.fake.plant(h.key("fake"))
				h.sweep.sweep(ctx)
				second.sweep(ctx)
				h.advance(2 * LoopEvery)
				var both sync.WaitGroup
				both.Go(func() { h.sweep.sweep(ctx) })
				both.Go(func() { second.sweep(ctx) })
				both.Wait()
				if n := h.fake.count("stop"); n != 1 {
					t.Fatalf("%d stops of one instance", n)
				}
			})
		})

		t.Run("not listed is not dead", func(t *testing.T) {
			h := newSweeps(t, store)
			a, live := h.held()
			before := reloadResource(t, h.Client, a)
			h.fake.onList = func([]ResourceHandle) ([]ResourceHandle, error) { return nil, nil }
			for range 3 {
				if r := h.run("", 0); r.missing != 1 {
					t.Fatalf("%+v", r)
				}
				h.advance(LoopEvery)
			}
			if hints := h.resourceHints.take(); !hints["fake"][a.outside] || len(hints["fake"]) != 1 {
				t.Fatalf("no probe was asked for: %v", hints)
			}
			if after := reloadResource(t, h.Client, a); !reflect.DeepEqual(after, before) {
				t.Fatal("absence from a list changed the attempt")
			}
			h.kept(live)
		})

		if store.DB == nil {
			return // SQLite has one controller by nature
		}
		t.Run("leadership", func(t *testing.T) {
			// hold has the client hold a lease of the service until stop.
			hold := func(t *testing.T, h *sweeps, l lease) (stop func()) {
				ctx, cancel := context.WithCancel(ctx)
				done := make(chan struct{})
				go func() { defer close(done); _, _, _ = h.Client.lead(ctx, l, time.Hour) }()
				stop = sync.OnceFunc(func() { cancel(); <-done })
				t.Cleanup(stop)
				eventually(t, "the lead", l.flag.Load)
				return stop
			}
			lead := func(t *testing.T, h *sweeps) (stop func()) { return hold(t, h, h.resourceLead()) }
			elected := func(cfg *Config) { cfg.ResourceRunner = true }

			t.Run("never had", func(t *testing.T) {
				h := newSweeps(t, store, elected)
				h.fake.plant(h.key("fake"))
				h.run("refused_leadership", 0)
				if h.fake.count("list") != 0 {
					t.Fatal("a follower took an inventory")
				}
			})
			t.Run("only of the processes", func(t *testing.T) {
				h := newSweeps(t, store, elected)
				hold(t, h, h.processLead())
				h.restart()
				h.fake.plant(h.key("fake"))
				h.run("refused_leadership", 0)
			})
			t.Run("of another", func(t *testing.T) {
				h := newSweeps(t, store, elected)
				stop := lead(t, h)
				h.restart()
				fake, other := h.ripe()
				// Another process has sessions of its own.
				pool, err := pgxpool.NewWithConfig(ctx, store.DB.Config())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(pool.Close)
				// The next leader has the lock, and this one has not noticed.
				h.fake.onFind = func(l ResourceHandle, ok bool) (ResourceHandle, bool, error) {
					stop()
					next := h.connect(elected, func(cfg *Config) { cfg.DB = pool })
					hold(t, &sweeps{Client: next}, next.resourceLead())
					h.resourceLeader.Store(true)
					return l, ok, nil
				}
				h.run("refused_leadership", 0)
				h.kept(fake, other)
			})
			t.Run("held", func(t *testing.T) {
				h := newSweeps(t, store, elected)
				lead(t, h)
				h.restart()
				h.ripe()
				h.run("", 2)
			})
			t.Run("lost and regained", func(t *testing.T) {
				h := newSweeps(t, store, elected)
				stop := lead(t, h)
				h.restart()
				fake, other := h.ripe()
				stop()
				lead(t, h)
				h.run("refused_leadership", 0)
				h.run("", 0)
				h.kept(fake, other)
			})
			t.Run("lost during the inventory", func(t *testing.T) {
				h := newSweeps(t, store, elected)
				stop := lead(t, h)
				h.restart()
				fake, other := h.ripe()
				h.fake.onList = func(all []ResourceHandle) ([]ResourceHandle, error) { stop(); return all, nil }
				h.run("refused_leadership", 0)
				h.kept(fake, other)
			})
			t.Run("lost during the last look", func(t *testing.T) {
				h := newSweeps(t, store, elected)
				stop := lead(t, h)
				h.restart()
				fake, other := h.ripe()
				h.fake.onFind = func(l ResourceHandle, ok bool) (ResourceHandle, bool, error) { stop(); return l, ok, nil }
				h.run("refused_leadership", 0)
				h.kept(fake, other)
			})
			t.Run("lost without knowing", func(t *testing.T) {
				h := newSweeps(t, store, elected)
				lead(t, h)
				h.restart()
				fake, other := h.ripe()
				// The session is gone, and the leader has not noticed.
				var ended bool
				if err := h.db.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, h.resourceLeader.pid.Load()).Scan(&ended); err != nil || !ended {
					t.Fatal(ended, err)
				}
				eventually(t, "the session to end", func() bool {
					held, err := h.holdsResourceLease(ctx, h.db)
					return err == nil && !held
				})
				if !h.leadsResources() {
					t.Fatal("it noticed")
				}
				h.run("refused_leadership", 0)
				h.kept(fake, other)
			})
		})
	})
}

// What the last whole sweep on record said is what counts, whoever wrote it
// and whatever was decided about single orphans since.
func TestTheEndOfARefusedSweepIsRecorded(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		refuse := func([]ResourceHandle) ([]ResourceHandle, error) { return nil, errors.New(sweepSecret) }

		t.Run("before decisions about orphans", func(t *testing.T) {
			// A version without a record of the end left these behind.
			h := newSweeps(t, store)
			h.fake.onList = refuse
			h.run("refused_inventory", 0)
			h.fake.onList = nil
			orphan := &resourceOrphan{id: resourceInstanceID{driver: "fake", outside: "loom-pod-x"}}
			if err := h.sweep.tell(ctx, orphan, sweepQuarantined); err != nil {
				t.Fatal(err)
			}
			h.restart()
			h.run("", 0)
			h.run("", 0)
			h.wantAudit("%", "refused_inventory cleanup refused_inventory driver=fake", "quarantined cleanup driver=fake loom-pod-x", "complete cleanup ")
		})
		t.Run("a refusal of one orphan", func(t *testing.T) {
			h := newSweeps(t, store)
			orphan := &resourceOrphan{id: resourceInstanceID{driver: "fake", outside: "loom-pod-x"}}
			if err := h.sweep.tell(ctx, orphan, "refused_claimed"); err != nil {
				t.Fatal(err)
			}
			h.run("", 0)
			h.wantAudit("")
		})
		t.Run("after the limit, in another mode", func(t *testing.T) {
			h := newSweeps(t, store, func(cfg *Config) { cfg.ResourceSweepMax = 1 })
			first, _ := h.fake.plant(h.key("fake")), h.fake.plant(h.key("fake"))
			h.run(sweepOverLimit, 0)
			if err := h.fake.Stop(ctx, first); err != nil {
				t.Fatal(err)
			}
			reports := h.connect(func(cfg *Config) { cfg.ResourceSweepCleanup = false }).newResourceSweep()
			for range 2 {
				if r := reports.sweep(ctx); r.outcome != "" {
					t.Fatalf("%+v", r)
				}
			}
			h.wantAudit("orphans=2 limit=1 driver=fake", "over_limit cleanup")
			h.wantAudit("", "complete report_only")
		})
		t.Run("a record that fails", func(t *testing.T) {
			h := newSweeps(t, store)
			h.run("", 0)
			whole := h.db
			// The refusal lands, and its controller does not know.
			h.db = &fenceStore{Storage: whole, commit: func(sql string) commitFault {
				if strings.Contains(sql, "INSERT INTO loom_resource_audit") {
					return commitUnacked
				}
				return commitKept
			}}
			h.fake.onList = refuse
			h.run("refused_inventory", 0)
			h.db, h.fake.onList = whole, nil
			h.run("", 0)
			h.run("", 0)
			h.wantAudit("%", "refused_inventory cleanup refused_inventory driver=fake", "complete cleanup ")
		})
	})
}
