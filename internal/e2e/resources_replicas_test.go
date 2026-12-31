package e2e_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
)

// replica is one of several clients of the lease's service. It is the driver
// its client calls, and counts those calls apart from the others'.
type replica struct {
	*loom.Client
	loom.ResourceDriver
	stop context.CancelFunc
	logs *lockedBuffer

	mu    sync.Mutex
	calls []string
}

func (r *replica) called(call string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, call)
}

func (r *replica) made(call string) (n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.calls {
		if c == call {
			n++
		}
	}
	return n
}

func (r *replica) idle(t *testing.T, who string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.calls) > 0 {
		t.Fatalf("%s called its driver: %v", who, r.calls)
	}
}

func (r *replica) Start(ctx context.Context, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
	r.called("start")
	return r.ResourceDriver.Start(ctx, key, spec)
}

func (r *replica) Alive(ctx context.Context, h loom.ResourceHandle) (loom.ResourceStatus, error) {
	r.called("alive")
	return r.ResourceDriver.Alive(ctx, h)
}

func (r *replica) Stop(ctx context.Context, h loom.ResourceHandle) error {
	r.called("stop")
	return r.ResourceDriver.Stop(ctx, h)
}

func (r *replica) List(ctx context.Context, scope loom.ResourceScope) ([]loom.ResourceHandle, error) {
	r.called("list")
	return r.ResourceDriver.List(ctx, scope)
}

// replicaConns is the least that Start accepts: the listener, both leases, a
// timer and one at work.
const replicaConns = 5

// replicated bounds the PostgreSQL cases with replicas that run at once. What
// their replicas connect comes on top of what the fixture allows for.
var replicated = make(chan struct{}, 2)

// apartReplicated is apart for a case with replicas.
func apartReplicated(t *testing.T, store e2e.ResourceStore) e2e.ResourceStore {
	t.Helper()
	t.Parallel()
	if store.Postgres() {
		replicated <- struct{}{}
		t.Cleanup(func() { <-replicated })
	}
	return store.Own(t)
}

// replicate starts one more client of the service, on connections of its own,
// as another process has. The first one provisions the store and takes the
// lease.
func (h *heldLease) replicate(t *testing.T, runner bool, change ...func(*loom.Config)) *replica {
	t.Helper()
	r := &replica{ResourceDriver: struct{ loom.ResourceDriver }{h.backend}, logs: &lockedBuffer{}}
	h.driver, h.logs = r, r.logs
	h.config = func(cfg *loom.Config) {
		if cfg.DB != nil {
			own := h.store.DB.Config()
			own.MaxConns = replicaConns
			pool, err := pgxpool.NewWithConfig(t.Context(), own)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)
			cfg.DB = pool
		}
		for _, f := range change {
			f(cfg)
		}
	}
	r.Client = h.client(t, runner)
	first := h.replicas == 0
	if h.replicas++; first {
		h.provision(t, r.Client)
		r.calls = nil // provisioning takes an inventory
	}
	r.stop = h.start(t, r.Client)
	if first {
		if err := r.Dispatch(t.Context(), &takeLease{h.base}); err != nil {
			t.Fatal(err)
		}
	}
	return r
}

// watches has a client contest the process lease without a local process.
func watches(cfg *loom.Config) { cfg.OnRunnerLag = func(context.Context, loom.RunnerLag) {} }

func generation(n int64) func(*loom.Config) { return func(cfg *loom.Config) { cfg.Generation = n } }

// reacts gives the service a process of its own events.
func reacts(r *loom.Registry) {
	r.Processes = append(r.Processes, &loom.ReactorDef{
		Name: "onLease", Events: []string{"LeaseTaken"}, Subs: []loom.SubscriptionDef{{Event: "LeaseTaken"}},
		React: func(context.Context, *loom.Event) ([]loom.Command, error) { return nil, nil },
	})
}

func (h *heldLease) releases(t *testing.T, c *loom.Client) {
	t.Helper()
	h.say(func(ctx context.Context) error { return loom.Release(ctx, "pod") })
	h.until(t, "the pod to be released", func() bool { return h.pod(t, c).Status == "released" })
}

// endSession ends the session that leads the service's resource work, as a
// lost connection does. It answers once the lead is free.
func (h *heldLease) endSession(t *testing.T) {
	t.Helper()
	var ended int
	if err := h.store.DB.QueryRow(t.Context(), `
		SELECT count(*) FILTER (WHERE pg_terminate_backend(pid, 10000)) FROM pg_locks
		WHERE locktype='advisory' AND granted AND objsubid=1
		AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
		AND classid=((hashtext('loom_resources_' || $1)::bigint >> 32) & 4294967295)::oid
		AND objid=(hashtext('loom_resources_' || $1)::bigint & 4294967295)::oid`, h.service).Scan(&ended); err != nil {
		t.Fatal(err)
	}
	if ended != 1 {
		t.Fatalf("%d sessions lead the resource work, want one", ended)
	}
}

// Only clients with ResourceRunner contest the lead for resource work. One
// without it may lead the processes, or be of a newer build, and the
// resources are worked on all the same.
func TestAWebReplicaDoesNotBlockResources(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // a SQLite store has one client by nature
		}
		for name, process := range map[string]bool{"a web replica with a hook leads": false, "a web replica with a process leads": true} {
			t.Run(name, func(t *testing.T) {
				h := newHeldLease(t, apartReplicated(t, store), time.Minute, false)
				h.cleanup, h.grace, h.patience = true, time.Millisecond, 4*loom.LoopEvery
				h.again = 5 * loom.LoopSoon
				var change []func(*loom.Config)
				if process {
					h.extend = reacts
				} else {
					change = append(change, watches)
				}
				web := h.replicate(t, false, change...)
				h.until(t, "the web replica to lead", web.Leading)
				worker := h.replicate(t, true)

				h.sees(t, loom.ResourceRunning)
				orphan, err := h.backend.PlantOrphan("pod")
				if err != nil {
					t.Fatal(err)
				}
				h.until(t, "a probe", func() bool { return worker.made("alive") > 0 })
				h.until(t, "the orphan to be stopped", func() bool { return h.backend.Counts(orphan.Key).Stops == 1 })
				if got := h.backend.Counts(h.backend.key(t)); got.Stops != 0 || got.Creations != 1 {
					t.Fatalf("the owned pod: %+v", got)
				}
				h.releases(t, worker.Client)
				if got := h.backend.Counts(h.backend.key(t)); got.Stops != 1 {
					t.Fatalf("the released pod: %+v", got)
				}
				if !web.Leading() || worker.Leading() {
					t.Fatal("the process lease moved")
				}
				web.idle(t, "the web replica")
			})
		}

		t.Run("two runners have one sweeper", func(t *testing.T) {
			h := newHeldLease(t, apartReplicated(t, store), time.Minute, false)
			h.again, h.patience = 5*loom.LoopSoon, 2*loom.LoopEvery
			web := h.replicate(t, false, watches)
			h.until(t, "the web replica to lead", web.Leading)
			// only checks that of two runners just the first sweeps.
			only := func(what string, sweeper, other *replica) {
				t.Helper()
				h.until(t, what, func() bool { return sweeper.made("list") > 0 })
				mine, others := sweeper.made("list"), other.made("list")
				h.pass(t, 3*loom.LoopEvery)
				if a, b := sweeper.made("list")-mine, other.made("list")-others; a != 3 || b != 0 {
					t.Fatalf("%s: %d sweeps by it and %d by the other in three periods", what, a, b)
				}
			}
			first := h.replicate(t, true)
			h.until(t, "the first runner to sweep", func() bool { return first.made("list") > 0 })
			second := h.replicate(t, true)
			only("the first sweeps", first, second)
			second.idle(t, "the runner that follows")

			first.stop()
			only("the second takes over", second, first)

			third := h.replicate(t, true)
			only("the second keeps the lead", second, third)
			h.endSession(t)
			only("the third takes over from a lost session", third, second)
			h.releases(t, third.Client)
			if second.made("stop") != 0 || third.made("stop") != 1 {
				t.Fatalf("stops by the one that lost its session: %d, by the leader: %d", second.made("stop"), third.made("stop"))
			}
			web.idle(t, "the web replica")
		})

		// Generations hand over by notification, which takes real time.
		t.Run("a newer generation takes over", func(t *testing.T) {
			h := newRealTimeLease(t, apartReplicated(t, store), time.Minute, false)
			web := h.replicate(t, false, watches, generation(genEarlier))
			h.until(t, "the web replica to lead", web.Leading)
			older := h.replicate(t, true, generation(genEarlier))
			h.sees(t, loom.ResourceRunning)
			h.until(t, "the older runner to sweep", func() bool { return older.made("list") > 0 })

			newer := h.replicate(t, true, generation(genLater))
			h.until(t, "the newer runner to take over", func() bool { return newer.made("list") > 0 })
			swept := older.made("list")
			if !strings.Contains(older.logs.String(), "resource lease yielding to a newer generation") {
				t.Fatalf("the older runner did not yield:\n%s", older.logs)
			}
			h.releases(t, newer.Client)
			if older.made("stop") != 0 || newer.made("stop") != 1 || older.made("list") != swept {
				t.Fatalf("the older runner went on: %v; the newer: %v", older.calls, newer.calls)
			}
			// An older one has the work back only when the newer has gone.
			newer.stop()
			h.until(t, "the older runner to take over again", func() bool { return older.made("list") > swept })
			web.idle(t, "the web replica")
		})
		t.Run("a newer web replica takes nothing over", func(t *testing.T) {
			h := newRealTimeLease(t, apartReplicated(t, store), time.Minute, false)
			web := h.replicate(t, false, watches, generation(genLater))
			h.until(t, "the web replica to lead", web.Leading)
			worker := h.replicate(t, true, generation(genEarlier))
			h.sees(t, loom.ResourceRunning)
			h.until(t, "a sweep", func() bool { return worker.made("list") > 0 })
			h.releases(t, worker.Client)
			if !web.Leading() {
				t.Fatal("the process lease moved")
			}
			web.idle(t, "the web replica")
		})
	})
}

// Without a client that has ResourceRunner nothing is done, and nothing but
// the log can say so.
func TestUnworkedResourcesAreReported(t *testing.T) {
	const warning = `level=WARN msg="resource work is due and no client does it`
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, leads := range map[string]bool{"a leader": true, "no leader": false} {
			t.Run(name, func(t *testing.T) {
				h := newHeldLease(t, apartReplicated(t, store), time.Minute, false)
				h.again, h.patience = 5*loom.LoopSoon, 3*loom.LoopEvery
				if h.store.DB == nil {
					// Clients of one file take turns.
					h.again = loom.LoopEvery
				}
				var change []func(*loom.Config)
				if leads {
					change = append(change, watches)
				}
				web := h.replicate(t, false, change...)
				warned := func(what string, want int) {
					t.Helper()
					if n := strings.Count(web.logs.String(), warning); n != want {
						t.Fatalf("%s: %d warnings, want %d\n%s", what, n, want, web.logs)
					}
				}
				h.until(t, "an intent", func() bool { return len(h.attempts(t, web.Client)) == 1 })
				if leads {
					h.until(t, "the replica to lead", web.Leading)
				}
				h.pass(t, loom.LoopEvery/2)
				warned("work that has just become due", 0)
				h.pass(t, 4*loom.LoopEvery)
				warned("one episode", 1)

				worker := h.replicate(t, true)
				h.sees(t, loom.ResourceRunning)
				h.pass(t, 2*loom.LoopEvery)
				warned("while a runner works", 1)
				if strings.Contains(worker.logs.String(), warning) {
					t.Fatal("a runner warned of itself")
				}
				worker.stop()
				h.pass(t, 4*loom.LoopEvery)
				warned("a second episode", 2)
			})
		}

		t.Run("one of two replicas warns", func(t *testing.T) {
			if !store.Postgres() {
				return // a SQLite store has one client by nature
			}
			h := newHeldLease(t, apartReplicated(t, store), time.Minute, false)
			h.again = 5 * loom.LoopSoon
			a := h.replicate(t, false, watches)
			b := h.replicate(t, false, watches)
			h.pass(t, 5*loom.LoopEvery)
			if n := strings.Count(a.logs.String()+b.logs.String(), warning); n != 1 {
				t.Fatalf("%d warnings, want one from the leader", n)
			}
		})
		t.Run("nothing is due", func(t *testing.T) {
			h := newHeldLease(t, apartReplicated(t, store), time.Minute, false)
			h.again = 5 * loom.LoopSoon
			h.look = func(context.Context) error { return nil }
			web := h.replicate(t, false, watches)
			h.pass(t, 3*loom.LoopEvery)
			if strings.Contains(web.logs.String(), warning) {
				t.Fatalf("warned of nothing:\n%s", web.logs)
			}
		})
	})
}

// What resources need costs a service without them nothing: one election as
// before, and no goroutine that looks for resource work.
func TestAServiceWithoutResourcesHasOneElection(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // nothing is elected on SQLite
		}
		h := newRealTimeLease(t, store.Own(t), time.Minute, false)
		h.extend = func(r *loom.Registry) {
			reacts(r)
			r.Aggregates[0].Resources = nil
		}
		h.config = func(cfg *loom.Config) {
			cfg.ResourceDrivers, cfg.ResourceInstallationID = nil, uuid.Nil
		}
		c := h.client(t, true) // ResourceRunner alone does nothing
		if err := c.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		h.start(t, c)
		h.until(t, "it to lead", c.Leading)
		var locks int
		if err := h.store.DB.QueryRow(t.Context(), `SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid
			WHERE l.locktype='advisory' AND l.granted AND a.state='idle'
			AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database())`).Scan(&locks); err != nil {
			t.Fatal(err)
		}
		stacks := goroutinesOf(t, h.service)
		if n := strings.Count(stacks, ".runElection+"); locks != 1 || n != 1 {
			t.Fatalf("%d session locks and %d elections, want one of each\n%s", locks, n, stacks)
		}
		for _, name := range []string{"runResources", "watchUnworkedResources"} {
			if strings.Contains(stacks, name) {
				t.Errorf("%s runs", name)
			}
		}
	})
}
