package e2e_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/loomtest"
)

// What only happens between the replicas of a service, on PostgreSQL: a build
// that learns of resources while it runs, the connections a replica keeps, and
// runners that do not have the same drivers.

const (
	unregisteredSaid = `level=ERROR msg="resources are held by drivers this client does not register`
	// noticedWithin is how long an old replica may take to log what a newer
	// build left, on the clients' clock.
	noticedWithin = loom.LoopEvery + 5*time.Second
)

// sqlSeen counts the statements a pool's sessions make that name a part.
type sqlSeen struct {
	part string
	mu   sync.Mutex
	n    int
}

func (s *sqlSeen) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if strings.Contains(q.SQL, s.part) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.n++
	}
	return ctx
}

func (s *sqlSeen) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (s *sqlSeen) take() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.n
	s.n = 0
	return n
}

// ownPool gives a client a pool of its own.
func (h *heldLease) ownPool(t *testing.T, conns int32, tracer pgx.QueryTracer) *pgxpool.Pool {
	t.Helper()
	cfg := h.store.DB.Config()
	cfg.MaxConns = conns
	cfg.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// before starts a client of a build from before the service had resources, on
// a store nobody has bound. What it holds is for the build after it.
func (h *heldLease) before(t *testing.T, runner bool, build func(*loom.Registry), config func(*loom.Config)) (*loom.Client, *lockedBuffer) {
	t.Helper()
	h.patience, h.again = 10*loom.LoopEvery, 5*loom.LoopSoon
	h.say(func(context.Context) error { return nil })
	logs := h.nextBuild(build, config)
	c := h.client(t, runner)
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	h.start(t, c)
	h.extend, h.config, h.logs = nil, nil, nil
	return c, logs
}

// aborted has the first build with resources open the pod, and go away.
func (h *heldLease) aborted(t *testing.T) {
	t.Helper()
	h.extend = func(r *loom.Registry) {
		look := r.Aggregates[0].Look
		r.Aggregates[0].Look = func(ctx context.Context) ([]loom.Command, error) {
			if err := holdPod(ctx); err != nil {
				return nil, err
			}
			return look(ctx)
		}
	}
	c, stop := h.open(t, true)
	h.until(t, "the pod to run", func() bool {
		all := h.attempts(t, c)
		return len(all) == 1 && all[0].Status == loom.ResourceRunning
	})
	stop()
	h.extend = nil
}

// notices waits for the first line that has text, and bounds the wait.
func (h *heldLease) notices(t *testing.T, logs *lockedBuffer, text string, within time.Duration) {
	t.Helper()
	since := h.clock.Now()
	h.until(t, "the log line", func() bool { return strings.Contains(logs.String(), text) })
	if took := h.clock.Now().Sub(since); took > within {
		t.Fatalf("logged after %s, want at most %s:\n%s", took, within, logs)
	}
}

func withoutDrivers(cfg *loom.Config) {
	cfg.ResourceDrivers, cfg.ResourceInstallationID = nil, uuid.Nil
}

func TestAnAbortedRolloutIsNoticed(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // a SQLite store has one client by nature
		}
		t.Run("by a replica without the driver", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			old, logs := h.before(t, false, declaresNothing, withoutDrivers)
			h.aborted(t)
			h.notices(t, logs, unregisteredSaid, noticedWithin)
			if !strings.Contains(logs.String(), `driver \"fake\" holds 1 attempt`) {
				t.Fatalf("the driver is not named:\n%s", logs)
			}
			// From here on it is as if it had known at Start.
			if pod := h.sees(t, loom.ResourceUnknown); pod.Error != loom.ResourceDriverMissing {
				t.Fatalf("told %+v", pod)
			}
			if p := h.pod(t, old); p.NextAction != loom.ResourceActionDriver {
				t.Fatalf("inspected %+v", p)
			}
			h.pass(t, 22*loom.LoopEvery)
			h.heard(t, "started", "unknown")
			if n := strings.Count(logs.String(), unregisteredSaid); n < 2 || n > 4 {
				t.Fatalf("%d reports in about 25 minutes:\n%s", n, logs)
			}
		})

		t.Run("by a runner with the driver", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			old, logs := h.before(t, true, declaresNothing, sameConfig)
			h.aborted(t)
			probes := h.backend.Counts(h.backend.key(t)).Probes
			since := h.clock.Now()
			h.until(t, "a probe", func() bool { return h.backend.Counts(h.backend.key(t)).Probes > probes })
			if took := h.clock.Now().Sub(since); took > noticedWithin {
				t.Fatalf("probed after %s", took)
			}
			h.say(done)
			h.until(t, "the pod to be stopped", func() bool { return h.pod(t, old).Status == loom.ResourceReleased })
			if got := h.backend.Counts(h.backend.key(t)); got.Stops != 1 {
				t.Fatalf("released with %+v", got)
			}
			if text := logs.String(); strings.Contains(text, "level=ERROR") {
				t.Fatalf("logged:\n%s", text)
			}
		})

		// A service without any loop has no loop runner either.
		for name, runner := range map[string]bool{"without the driver": false, "that runs resources": true} {
			t.Run("by a replica without a loop, "+name, func(t *testing.T) {
				h := newHeldLease(t, apart(t, store), time.Minute, false)
				config := withoutDrivers
				if runner {
					config = sameConfig
				}
				_, logs := h.before(t, runner, withoutLoop, config)
				h.aborted(t)
				h.notices(t, logs, looplessSaid, noticedWithin)
				h.pass(t, 5*loom.LoopEvery)
				if n := strings.Count(logs.String(), looplessSaid); n != 1 {
					t.Fatalf("%d reports:\n%s", n, logs)
				}
			})
		}

		t.Run("a runner that would need the controller lock says so", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			local := loomtest.NewFakeDriver(loomtest.FakeDriverConfig{Local: true,
				Scope: loom.ResourceScope{InstallationID: heldInstallation.String(), Service: h.service, Driver: "fake"}})
			_, logs := h.before(t, true, declaresNothing, func(cfg *loom.Config) {
				cfg.ResourceDrivers = map[string]loom.ResourceDriver{"fake": local}
				cfg.ResourceStateDir = t.TempDir()
			})
			h.aborted(t)
			calls := h.backend.log()
			h.notices(t, logs, `level=ERROR msg="this store has held resources since this client started`, noticedWithin)
			h.pass(t, 5*loom.LoopEvery)
			if now := h.backend.log(); now != calls || !strings.Contains(logs.String(), "resource work is due and no client does it") {
				t.Fatalf("calls %s\nwere %s\n%s", now, calls, logs)
			}
		})

		t.Run("after a query that failed", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			// A newer generation is alive until its row goes.
			_, logs := h.before(t, false, declaresNothing, func(cfg *loom.Config) {
				withoutDrivers(cfg)
				cfg.Generation = genEarlier
			})
			newer := uuid.New()
			if _, err := h.store.DB.Exec(t.Context(), `INSERT INTO loom_instances (service, instance, generation, revision, seen_at)
				VALUES ($1, $2, $3, '', now() + interval '1 day')`, h.service, newer, genLater); err != nil {
				t.Fatal(err)
			}
			real := func(what string, ok func() bool) {
				t.Helper()
				for deadline := time.Now().Add(20 * time.Second); !ok(); time.Sleep(20 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("timed out waiting for %s:\n%s", what, logs)
					}
				}
			}
			real("it to stand down", func() bool { return strings.Contains(logs.String(), "a newer generation is alive") })
			h.aborted(t)
			if _, err := h.store.DB.Exec(t.Context(), `ALTER TABLE loom_resource_bindings RENAME TO gone_for_now`); err != nil {
				t.Fatal(err)
			}
			if _, err := h.store.DB.Exec(t.Context(), `DELETE FROM loom_instances WHERE instance=$1`, newer); err != nil {
				t.Fatal(err)
			}
			const failed = `level=WARN msg="looking for held resources that another build may have opened`
			real("the failure", func() bool { return strings.Contains(logs.String(), failed) })
			h.pass(t, 3*loom.LoopEvery)
			if text := logs.String(); strings.Contains(text, unregisteredSaid) || strings.Count(text, failed) > 2 {
				t.Fatalf("logged:\n%s", text)
			}
			if _, err := h.store.DB.Exec(t.Context(), `ALTER TABLE gone_for_now RENAME TO loom_resource_bindings`); err != nil {
				t.Fatal(err)
			}
			h.notices(t, logs, unregisteredSaid, noticedWithin)
		})

		// The price of it, and that nobody hears of it.
		for name, tables := range map[string]bool{"a service that never has any": true, "nor has the tables": false} {
			t.Run(name, func(t *testing.T) {
				h := newHeldLease(t, apart(t, store), time.Minute, false)
				h.patience, h.again = 10*loom.LoopEvery, loom.LoopSoon
				h.say(func(context.Context) error { return nil })
				seen := &sqlSeen{part: "loom_resource"}
				logs := h.nextBuild(declaresNothing, func(cfg *loom.Config) {
					withoutDrivers(cfg)
					cfg.DB = h.ownPool(t, replicaConns, seen)
				})
				c := h.client(t, true) // ResourceRunner alone does nothing
				if err := c.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				if !tables {
					h.dropResourceTables(t)
				}
				h.start(t, c)
				if err := c.Dispatch(t.Context(), &takeLease{h.base}); err != nil {
					t.Fatal(err)
				}
				h.until(t, "a look", func() bool { return h.looksSoFar() > 0 })
				h.pass(t, 2*loom.LoopEvery)
				seen.take()
				looks := h.looksSoFar()
				h.pass(t, 30*loom.LoopEvery)
				if n := seen.take(); n < 29 || n > 31 {
					t.Errorf("%d statements about resources in 30 minutes, want one a minute", n)
				}
				if n := h.looksSoFar() - looks; n < 500 {
					t.Errorf("only %d looks", n)
				}
				for line := range strings.Lines(logs.String()) {
					if strings.Contains(line, "resource") || !strings.Contains(line, "level=INFO") {
						t.Errorf("logged %s", line)
					}
				}
				stacks := goroutinesOf(t, h.service)
				for _, name := range []string{"runResources", "watchUnworkedResources", "watchUnregisteredResources", "learnResources"} {
					if strings.Contains(stacks, name) {
						t.Errorf("%s runs", name)
					}
				}
			})
		}
	})
}

// dropResourceTables makes the store one from before held resources.
func (h *heldLease) dropResourceTables(t *testing.T) {
	t.Helper()
	rows, err := h.store.DB.Query(t.Context(), `SELECT tablename FROM pg_tables WHERE schemaname=current_schema() AND tablename LIKE 'loom\_resource%'`)
	if err != nil {
		t.Fatal(err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(names) == 0 {
		t.Fatalf("tables %v, %v", names, err)
	}
	if _, err := h.store.DB.Exec(t.Context(), `DROP TABLE `+strings.Join(names, ", ")+` CASCADE`); err != nil {
		t.Fatal(err)
	}
}

func TestASmallPoolIsRefused(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // SQLite has no pool
		}
		runs := func(cfg *loom.Config) {}
		local := func(cfg *loom.Config) {
			watches(cfg)
			cfg.ResourceDrivers = map[string]loom.ResourceDriver{"fake": loomtest.NewFakeDriver(loomtest.FakeDriverConfig{Local: true,
				Scope: loom.ResourceScope{InstallationID: heldInstallation.String(), Service: cfg.Registry.Service, Driver: "fake"}})}
			cfg.ResourceStateDir, cfg.ResourceHostID = t.TempDir(), "host-1"
		}
		for _, is := range []struct {
			name     string
			runner   bool
			registry func(*loom.Registry)
			config   func(*loom.Config)
			least    int32 // the smallest pool that Start accepts
		}{
			{"a runner that also leads processes", true, reacts, runs, 5},
			{"a runner that also has a hook", true, nil, watches, 5},
			{"a runner alone", true, nil, runs, 4},
			{"a runner with a local driver takes no lease", true, nil, local, 4},
			{"a runner that may find resources later", true, declaresNothing, watches, 5},
			{"a replica without the runner", false, nil, watches, 4},
			{"a service without resources", true, declaresNothing, func(cfg *loom.Config) { watches(cfg); withoutDrivers(cfg) }, 4},
		} {
			t.Run(is.name, func(t *testing.T) {
				h := newRealTimeLease(t, apart(t, store), time.Minute, false)
				h.extend = is.registry
				var conns int32
				pools := func(cfg *loom.Config) {
					is.config(cfg)
					cfg.DB = h.ownPool(t, conns, nil)
				}
				conns, h.config = 6, pools
				first := h.client(t, is.runner)
				if err := first.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(is.name, "ervice without") && !strings.Contains(is.name, "later") {
					host := ""
					if strings.Contains(is.name, "local") {
						host = "host-1"
					}
					auth := loom.ResourceAuthority{InstallationID: heldInstallation, HostID: host, Actor: "operator", Reason: "test", Evidence: "record-1"}
					if _, err := first.BindResources(t.Context(), auth); err != nil {
						t.Fatal(err)
					}
				}
				for conns = 1; conns <= is.least; conns++ {
					ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
					err := h.client(t, is.runner).Start(ctx, time.Second)
					stop()
					if conns == is.least {
						if err != nil {
							t.Fatalf("a pool of %d was refused: %v", conns, err)
						}
					} else if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("MaxConns is %d", conns)) ||
						!strings.Contains(err.Error(), fmt.Sprintf("at least %d", is.least)) {
						t.Fatalf("a pool of %d: %v", conns, err)
					}
				}
			})
		}

		// One connection is left for a timer, and one for all other work.
		for name, gen := range map[string]int64{"the smallest pool works under load": -1, "also with a generation": genEarlier} {
			t.Run(name, func(t *testing.T) {
				h := newRealTimeLease(t, apart(t, store), time.Minute, false)
				h.patience, h.fresh, h.cleanup, h.grace = 90*time.Second, 100*time.Millisecond, true, time.Millisecond
				logs := &lockedBuffer{}
				h.extend, h.logs = reacts, logs
				h.config = func(cfg *loom.Config) {
					watches(cfg)
					cfg.DB, cfg.Generation = h.ownPool(t, 5, nil), gen
				}
				c := h.client(t, true)
				h.provision(t, c)
				h.start(t, c)
				h.until(t, "both leads", func() bool {
					return c.Leading() && strings.Contains(logs.String(), `msg="resource lease acquired"`)
				})

				const leases = 25
				ids := make([]uuid.UUID, leases)
				for i := range ids {
					ids[i] = uuid.New()
				}
				ctx, cancel := context.WithTimeout(t.Context(), h.patience)
				defer cancel()
				var callers sync.WaitGroup
				failed := make(chan error, 2*leases)
				for _, id := range ids {
					callers.Go(func() {
						for range 5 {
							if err := c.Dispatch(ctx, &takeLease{loom.CommandBase{Namespace: "ns", AggregateID: id}}); err != nil {
								failed <- err
								return
							}
							if _, _, err := c.Load(ctx, "Lease", "ns", id); err != nil {
								failed <- err
								return
							}
						}
					})
				}
				callers.Wait()
				count := func(status string) int {
					n := 0
					for _, id := range ids {
						all, err := c.Resources(ctx, "Lease", "ns", id)
						if err != nil {
							t.Fatal(err)
						}
						for _, a := range all {
							if a.Status == status {
								n++
							}
						}
					}
					return n
				}
				h.until(t, "every pod to run", func() bool { return count(loom.ResourceRunning) == leases })
				h.say(func(ctx context.Context) error { return loom.Release(ctx, "pod") })
				h.until(t, "every pod to be stopped", func() bool { return count(loom.ResourceReleased) == leases })
				close(failed)
				for err := range failed {
					t.Error(err)
				}
				if !c.Leading() || strings.Contains(logs.String(), "lease released") {
					t.Errorf("a lead was lost:\n%s", logs)
				}
			})
		}
	})
}

// partial is a replica that registers only some of two drivers, "fake" and
// "other". Its calls name the driver.
type partial struct {
	*loom.Client
	stop   context.CancelFunc
	logs   *lockedBuffer
	probes map[string]*probed
	// lookless is set while it is to make no look.
	lookless atomic.Bool
}

// TraceQueryStart refuses the claim of due looks (lookDue) while lookless is set.
func (r *partial) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	if r.lookless.Load() && strings.Contains(q.SQL, "UPDATE loom_loop_due d SET leased_until") {
		ended, end := context.WithCancel(ctx)
		end()
		return ended
	}
	return ctx
}

func (*partial) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// probed is a driver that remembers when its instances were probed.
type probed struct {
	loom.ResourceDriver
	h     *heldLease
	mu    sync.Mutex
	times []time.Time
	lists int
}

func (p *probed) Alive(ctx context.Context, h loom.ResourceHandle) (loom.ResourceStatus, error) {
	p.mu.Lock()
	p.times = append(p.times, p.h.now())
	p.mu.Unlock()
	return p.ResourceDriver.Alive(ctx, h)
}

func (p *probed) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.times)
}

// twoDrivers is a lease that holds a pod of "fake" and a proxy of "other".
type twoDrivers struct {
	*heldLease
	other *loomtest.FakeDriver
	holds bool // whether the builds that declare the proxy hold it
}

func newTwoDrivers(t *testing.T, store e2e.ResourceStore) *twoDrivers {
	h := &twoDrivers{heldLease: newHeldLease(t, apartReplicated(t, store), time.Minute, false)}
	h.patience, h.again = 5*loom.LoopEvery, 5*loom.LoopSoon
	h.other = loomtest.NewFakeDriver(loomtest.FakeDriverConfig{
		Scope: loom.ResourceScope{InstallationID: heldInstallation.String(), Service: h.service, Driver: "other"},
	})
	h.say(func(context.Context) error { return nil })
	return h
}

// runner starts a replica with ResourceRunner whose build has these drivers,
// and resources of them alone. Their looks hold them.
func (h *twoDrivers) runner(t *testing.T, drivers ...string) *partial {
	t.Helper()
	r := &partial{logs: &lockedBuffer{}, probes: map[string]*probed{}}
	registered := map[string]loom.ResourceDriver{}
	for _, name := range drivers {
		var d loom.ResourceDriver = struct{ loom.ResourceDriver }{h.backend}
		if name == "other" {
			d = struct{ loom.ResourceDriver }{h.other}
		}
		r.probes[name] = &probed{ResourceDriver: d, h: h.heldLease}
		registered[name] = r.probes[name]
	}
	h.logs = r.logs
	h.extend = func(reg *loom.Registry) {
		lease := reg.Aggregates[0]
		pod := lease.Resources[0]
		lease.Resources = nil
		look := lease.Look
		if registered["fake"] != nil {
			lease.Resources = append(lease.Resources, pod)
		}
		if registered["other"] != nil {
			proxy := pod
			proxy.Name, proxy.Driver = "proxy", "other"
			lease.Resources = append(lease.Resources, proxy)
		}
		lease.Look = func(ctx context.Context) ([]loom.Command, error) {
			if r.lookless.Load() {
				t.Error("a runner looks that is to make no look")
			}
			h.mu.Lock()
			holds := h.holds
			h.mu.Unlock()
			for _, def := range lease.Resources {
				if holds || def.Name == "pod" {
					if err := loom.Hold(ctx, def.Name, loomtest.FakeResourceSpec{Template: "job"}); err != nil {
						return nil, err
					}
				}
			}
			return look(ctx)
		}
	}
	h.config = func(cfg *loom.Config) {
		cfg.DB, cfg.ResourceDrivers = h.ownPool(t, replicaConns, r), registered
	}
	r.Client = h.client(t, true)
	if h.replicas++; h.replicas == 1 {
		h.provision(t, r.Client)
	}
	r.stop = h.start(t, r.Client)
	return r
}

func (h *twoDrivers) hold(holds bool) { h.mu.Lock(); defer h.mu.Unlock(); h.holds = holds }

func (h *twoDrivers) running(t *testing.T, c *loom.Client, name string) bool {
	t.Helper()
	for _, a := range h.attempts(t, c) {
		if a.Name == name && a.Status == loom.ResourceRunning {
			return true
		}
	}
	return false
}

func (r *partial) leads() bool {
	text := r.logs.String()
	return strings.Count(text, `msg="resource lease acquired"`) > strings.Count(text, `msg="resource lease released"`)
}

// yields is how often it gave the lead up because it lacks a driver.
func (r *partial) yields() int {
	return strings.Count(r.logs.String(), `msg="resource lease given up for a while`)
}

// longestGap is the longest time without a probe between from and to, by any
// of them.
func longestGap(from, to time.Time, by ...*probed) time.Duration {
	var all []time.Time
	for _, p := range by {
		p.mu.Lock()
		for _, at := range p.times {
			if at.After(from) && at.Before(to) {
				all = append(all, at)
			}
		}
		p.mu.Unlock()
	}
	all = append(all, to)
	slices.SortFunc(all, time.Time.Compare)
	var longest time.Duration
	last := from
	for _, at := range all {
		longest = max(longest, at.Sub(last))
		last = at
	}
	return longest
}

func TestARunnerWithoutADriverYields(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // nothing is elected on SQLite
		}
		t.Run("to one that has it", func(t *testing.T) {
			h := newTwoDrivers(t, store)
			began := h.clock.Now() // the older build looks for missing drivers every LoopEvery from here
			old := h.runner(t, "fake")
			h.until(t, "the old build to lead", old.leads)
			next := h.runner(t, "fake", "other")
			if err := next.Dispatch(t.Context(), &takeLease{h.base}); err != nil {
				t.Fatal(err)
			}
			h.until(t, "the pod to run", func() bool { return h.running(t, next.Client, "pod") })
			h.pass(t, 3*loom.LoopEvery)
			if !old.leads() || next.leads() || old.yields() != 0 {
				t.Fatalf("the lead moved without a reason:\n%s", old.logs)
			}

			// Only a look of the newer build holds the proxy. Which of the two makes the next look is chance,
			// and if the older one made each until its turn, that turn would find nothing to yield for and
			// the next would come LoopEvery later. So the older one makes none until the proxy is held.
			old.lookless.Store(true)
			h.hold(true)
			since := h.clock.Now()
			h.until(t, "the proxy to be held", func() bool { _, held := h.attempt(t, next.Client, "proxy", 1); return held })
			old.lookless.Store(false)
			h.until(t, "the proxy to run", func() bool { return h.running(t, next.Client, "proxy") })
			if took := h.clock.Now().Sub(since); took > 2*loom.LoopEvery {
				t.Fatalf("started after %s", took)
			}
			// And it yields in its first turn with the proxy there, wherever in the two minutes that falls.
			// Then the lead is given up, taken and used, each at a poll of a second.
			proxy, _ := h.attempt(t, next.Client, "proxy", 1)
			turn := began.Add(proxy.OpenedAt.Sub(began).Truncate(loom.LoopEvery) + loom.LoopEvery)
			if late := proxy.StartedAt.Sub(turn); late < 0 || late > 10*time.Second {
				t.Fatalf("started %s after the first turn that could yield", late)
			}
			// It stays there: that one can do all of the work.
			from := h.clock.Now()
			h.pass(t, 15*loom.LoopEvery)
			if old.leads() || !next.leads() || old.yields() != 1 || next.yields() != 0 {
				t.Fatalf("the lead moved again:\n%s\n%s", old.logs, next.logs)
			}
			for name, p := range next.probes {
				if gap := longestGap(from, h.clock.Now(), p); gap > loom.LoopEvery+10*time.Second {
					t.Errorf("no probe of %s for %s", name, gap)
				}
			}
			h.backend.want(t, 1, 1)
		})

		t.Run("and leads again soon if nobody takes it", func(t *testing.T) {
			h := newTwoDrivers(t, store)
			old := h.runner(t, "fake")
			h.until(t, "the old build to lead", old.leads)
			next := h.runner(t, "fake", "other")
			if err := next.Dispatch(t.Context(), &takeLease{h.base}); err != nil {
				t.Fatal(err)
			}
			h.hold(true)
			h.until(t, "the proxy to run", func() bool { return h.running(t, next.Client, "proxy") })
			next.stop() // a rollout taken back
			h.until(t, "the old build to lead again", old.leads)
			from, yields := h.clock.Now(), old.yields()
			h.pass(t, 40*loom.LoopEvery)
			if gap := longestGap(from, h.clock.Now(), old.probes["fake"]); gap > loom.LoopEvery+10*time.Second {
				t.Errorf("no probe of its own for %s", gap)
			}
			if n := old.yields() - yields; n < 3 || n > 8 {
				t.Errorf("gave the lead up %d times in 40 minutes", n)
			}
			// It still offers it: one that has the driver gets it.
			back := h.runner(t, "fake", "other")
			since := h.clock.Now()
			h.patience = 15 * loom.LoopEvery
			h.until(t, "the one with the driver to lead", back.leads)
			if took := h.clock.Now().Sub(since); took > 12*loom.LoopEvery {
				t.Errorf("only after %s", took)
			}
			h.until(t, "a probe of the proxy", func() bool { return back.probes["other"].count() > 0 })
		})

		t.Run("two that each lack one take turns", func(t *testing.T) {
			h := newTwoDrivers(t, store)
			a := h.runner(t, "fake")
			b := h.runner(t, "other")
			if err := a.Dispatch(t.Context(), &takeLease{h.base}); err != nil {
				t.Fatal(err)
			}
			h.hold(true)
			h.until(t, "both to run", func() bool { return h.running(t, a.Client, "pod") && h.running(t, a.Client, "proxy") })
			from, before := h.clock.Now(), a.yields()+b.yields()
			h.pass(t, 30*loom.LoopEvery)
			for name, p := range map[string]*probed{"the pod": a.probes["fake"], "the proxy": b.probes["other"]} {
				if gap := longestGap(from, h.clock.Now(), p); gap > 3*loom.LoopEvery {
					t.Errorf("no probe of %s for %s", name, gap)
				}
			}
			if n := a.yields() + b.yields() - before; n < 10 || n > 60 {
				t.Errorf("the lead moved %d times in 30 minutes", n)
			}
			h.heard(t, "started", "started") // and neither is ever in doubt
			// No sweep can be made, which each says once and not in every turn.
			if n := strings.Count(a.logs.String()+b.logs.String(), "resource sweep refused"); n > 4 {
				t.Errorf("%d refused sweeps logged:\n%s\n%s", n, a.logs, b.logs)
			}
		})
	})
}
