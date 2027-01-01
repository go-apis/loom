//go:build unix

package loom

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// What the runtime itself costs a service that holds resources (spec §11).
// The stores are real and disposable. The resources are not: benchBackend
// answers from memory at once, so nothing here says how long a real instance
// takes to start, answer or stop. Its calls are reported as fake-*/op.
// docs/measurements/held-resources.md has the commands and results.

const (
	benchMaxAttempts  = 10_000
	benchMaxInventory = 100_000
	benchMaxClaimants = 128
)

// The defaults are small. Each flag names the largest size of a series.
var (
	benchAttempts  = flag.Int("resource.attempts", 100, "held attempts: 100, then tenfold up to this (at most 10000)")
	benchInventory = flag.Int("resource.inventory", 1000, "inventory entries: 100, then tenfold up to this (at most 100000)")
	benchClaimants = flag.Int("resource.claimants", 8, "concurrent claimants: 2, then fourfold up to this (at most 128)")
	benchWindow    = flag.Duration("resource.window", time.Second, "how long one idle operation watches a controller; from 1m on, exits found by polling are measured too")
	benchExplain   = flag.Bool("resource.explain", false, "print the plans of the runner's due queries, with every attempt due")
	benchNoDue     = flag.Bool("resource.without-due-indexes", false, "drop the indexes of the due queries from the throwaway store, to compare")
	benchPatience  = flag.Duration("resource.patience", 9*time.Minute, "how long one operation may take before it fails")
)

func benchSizes(b *testing.B, name string, from, by, to, limit int) (sizes []int) {
	b.Helper()
	if to < from || to > limit {
		b.Fatalf("-resource.%s=%d: want %d to %d", name, to, from, limit)
	}
	for n := from; n < to; n *= by {
		sizes = append(sizes, n)
	}
	return append(sizes, to)
}

func attemptSizes(b *testing.B) []int {
	return benchSizes(b, "attempts", 100, 10, *benchAttempts, benchMaxAttempts)
}

// benchBackend is a driver without a backend. Lists share one slice, so what
// is allocated is Loom's.
type benchBackend struct {
	mu     sync.Mutex
	live   map[string]ResourceHandle // by outside name
	exited map[string]bool
	all    []ResourceHandle
	events chan ResourceHandle

	starts, finds, alives, stops, lists, watches atomic.Int64
}

func (d *benchBackend) Local() bool                        { return false }
func (d *benchBackend) ReplaySafe() bool                   { return false }
func (d *benchBackend) ValidateSpec(json.RawMessage) error { return nil }

func (d *benchBackend) Start(context.Context, ResourceKey, json.RawMessage) (ResourceHandle, error) {
	d.starts.Add(1)
	return ResourceHandle{}, &ResourceNotStarted{} // no case may start anything
}

func (d *benchBackend) Find(_ context.Context, key ResourceKey) (ResourceHandle, bool, error) {
	d.finds.Add(1)
	d.mu.Lock()
	defer d.mu.Unlock()
	h, ok := d.live[key.Name]
	return h, ok, nil
}

func (d *benchBackend) Alive(_ context.Context, h ResourceHandle) (ResourceStatus, error) {
	d.alives.Add(1)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.exited[h.Key.Name] {
		return ResourceStatus{State: ResourceExited}, nil
	}
	return ResourceStatus{State: ResourceRunning}, nil
}

func (d *benchBackend) Stop(context.Context, ResourceHandle) error { d.stops.Add(1); return nil }

func (d *benchBackend) List(context.Context, ResourceScope) ([]ResourceHandle, error) {
	d.lists.Add(1)
	return d.all, nil
}

func (d *benchBackend) Watch(context.Context, ResourceScope) (<-chan ResourceHandle, error) {
	d.watches.Add(1)
	return d.events, nil
}

// unwatched is the same backend for a runtime that cannot watch it.
func (d *benchBackend) unwatched() ResourceDriver { return struct{ ResourceDriver }{d} }

// exit ends instances, and tells a watcher if there is one.
func (d *benchBackend) exit(hint bool, attempts []resourceAttempt) {
	d.mu.Lock()
	for _, a := range attempts {
		d.exited[a.outside] = true
	}
	d.mu.Unlock()
	if hint {
		for _, a := range attempts {
			d.events <- d.live[a.outside]
		}
	}
}

func (d *benchBackend) calls() [5]int64 {
	return [5]int64{d.starts.Load(), d.finds.Load(), d.alives.Load(), d.stops.Load(), d.lists.Load()}
}

// resourceBench is a store with a number of held, running attempts, two to
// a loop instance.
type resourceBench struct {
	*Client
	store    e2e.ResourceStore
	backend  *benchBackend
	attempts []resourceAttempt
}

// benchStores runs bench on both stores. A missing PostgreSQL server fails:
// a result that lacks a store must not look complete.
func benchStores(b *testing.B, bench func(*testing.B, func(testing.TB) e2e.ResourceStore)) {
	if os.Getenv("LOOM_TEST_STORE") != "sqlite" {
		b.Run("postgres", func(b *testing.B) {
			conn, err := pgx.Connect(b.Context(), testPG())
			if err != nil {
				b.Fatalf("resource benchmarks need a live PostgreSQL server, at LOOM_TEST_PG or the default address: %v", err)
			}
			_ = conn.Close(b.Context())
			bench(b, func(t testing.TB) e2e.ResourceStore { return e2e.ResourceStore{DB: checkpointPG(t, nil)} })
		})
	}
	b.Run("sqlite", func(b *testing.B) {
		bench(b, func(t testing.TB) e2e.ResourceStore {
			return e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
		})
	})
}

// benchHeld runs bench for each number of held attempts, on a store of its own.
func benchHeld(b *testing.B, sizes []int, bench func(*testing.B, *resourceBench)) {
	benchStores(b, func(b *testing.B, open func(testing.TB) e2e.ResourceStore) {
		for _, n := range sizes {
			b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) { bench(b, newResourceBench(b, open(b), n)) })
		}
	})
}

// newResourceBenchStore has no attempts yet.
func newResourceBenchStore(b testing.TB, store e2e.ResourceStore) *resourceBench {
	b.Helper()
	h := &resourceBench{store: store, backend: &benchBackend{
		live: map[string]ResourceHandle{}, exited: map[string]bool{}, events: make(chan ResourceHandle),
	}}
	h.Client = h.open(b, h.backend.unwatched())
	provisionResources(b, h.Client)
	return h
}

func newResourceBench(b testing.TB, store e2e.ResourceStore, n int) *resourceBench {
	b.Helper()
	h := newResourceBenchStore(b, store)
	if *benchNoDue {
		h.dropDueIndexes(b)
	}
	h.seed(b, n)
	execResource(b, h.Client, `ANALYZE`) // not left to when autovacuum gets there
	if *benchExplain {
		h.explain(b, resourceHold)
		h.explain(b, resourceRelease)
		h.reset(b)
	}
	return h
}

// dueResourceIndexes are the indexes of resourceLanes, in their order.
var dueResourceIndexes = [len(resourceLanes)]string{"loom_resources_launch", "loom_resources_observe", "loom_resources_release"}

func (h *resourceBench) dropDueIndexes(b testing.TB) {
	b.Helper()
	for _, name := range dueResourceIndexes {
		execResource(b, h.Client, `DROP INDEX `+name)
	}
}

// open is another controller of the store.
func (h *resourceBench) open(b testing.TB, driver ResourceDriver, change ...func(*Config)) *Client {
	b.Helper()
	cfg := resourceTestConfig(h.store, driver)
	cfg.Logger = slog.New(slog.DiscardHandler)
	cfg.Registry.Aggregates[0].NewState = func() AggregateState { return &intentState{} }
	cfg.Registry.Aggregates[0].Look = func(context.Context) ([]Command, error) { return nil, nil }
	for _, f := range change {
		f(&cfg)
	}
	return openResourceTest(b, cfg)
}

// withoutResources is a service that declares none.
func withoutResources(cfg *Config) {
	cfg.Registry.Aggregates[0].Resources = nil
	cfg.ResourceDrivers, cfg.ResourceInstallationID, cfg.ResourceRunner = nil, uuid.Nil, false
}

// seed writes the rows that n committed holds and starts leave. They are not
// due for an hour. No loop is due either, so looks take no part in a case
// that does not make its own.
func (h *resourceBench) seed(b testing.TB, n int) {
	b.Helper()
	ctx := b.Context()
	binding, ok, err := h.ResourceBinding(ctx)
	if err != nil || !ok {
		b.Fatal(ok, err)
	}
	spec := json.RawMessage(`{"template":"job"}`)
	var in loopInstance
	for len(h.attempts) < n {
		if err := inResourceTx(b, h.Client, func(tx Tx) error {
			for range min(1000, n-len(h.attempts)) {
				i := len(h.attempts)
				name := []string{"pod", "egress"}[i%2]
				if i%2 == 0 {
					in = newResourceTestInstance()
				}
				key, err := newResourceKey(h.resourceScope("fake"), binding.Incarnation, in.aggregate, in.namespace, in.id, name, 1, spec)
				if err != nil {
					return err
				}
				a := resourceAttempt{
					installation: h.resourceInstallationID, incarnation: binding.Incarnation, instance: in, name: name, attempt: 1, seq: int64(i%2 + 1),
					driver: "fake", outside: key.Name, ownerDigest: key.OwnerDigest, specDigest: key.SpecDigest, spec: spec,
					desired: resourceHold, status: ResourceRunning, ref: json.RawMessage(strconv.Itoa(i + 1)),
				}
				if _, err := h.nextResourceSeq(ctx, tx, in); err != nil {
					return err
				}
				if err := h.raiseResourceAttempt(ctx, tx, in, name, 1); err != nil {
					return err
				}
				if err := h.insertResourceAttempt(ctx, tx, a); err != nil {
					return err
				}
				handle := ResourceHandle{Key: key, Ref: a.ref}
				h.backend.live[key.Name] = handle
				h.backend.all = append(h.backend.all, handle)
				h.attempts = append(h.attempts, a)
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	h.reset(b)
}

// explain prints the plan of each lane's due query, while every attempt is due
// to be observed or to be released.
func (h *resourceBench) explain(b testing.TB, desired string) {
	b.Helper()
	execResource(b, h.Client, `UPDATE loom_resources SET retry_at=NULL, desired=$1`, desired)
	execResource(b, h.Client, `ANALYZE loom_resources`)
	for lane, only := range resourceLanes {
		fmt.Printf("plan n=%d, all to %s, lane %d:\n%s\n", len(h.attempts), desired, lane, dueResourcePlan(b, h.Client, "BUFFERS, COSTS OFF", false, only))
	}
}

// reset has every seeded attempt run again, observed now.
func (h *resourceBench) reset(b testing.TB) {
	b.Helper()
	h.backend.mu.Lock()
	clear(h.backend.exited)
	h.backend.mu.Unlock()
	execResource(b, h.Client, `UPDATE loom_resources SET desired='hold', status='running', uncertain_start=false, last='{"state":"running"}', error='', notes='[]',
		started_at=clock_timestamp(), observed_at=clock_timestamp(), ended_at=NULL, first_stop_at=NULL, stop_tries=0,
		claim_id=NULL, claimed_by=NULL, lease_until=NULL, retry_at=clock_timestamp() + 3600 * interval '1 second'`)
}

func (h *resourceBench) clock(b *testing.B) time.Time {
	b.Helper()
	at, err := h.agentClock(b.Context(), h.db)
	if err != nil {
		b.Fatal(err)
	}
	return at
}

// control runs a client's resource runner, without the rest of a service or
// its election. The returned function ends it and waits for it.
func control(b *testing.B, c *Client) (stop func()) {
	ctx, cancel := context.WithCancel(b.Context())
	done := make(chan struct{})
	go func() { defer close(done); c.runResources(ctx) }()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	b.Cleanup(stop)
	return stop
}

// until waits for a count of rows to become zero.
func (h *resourceBench) until(b *testing.B, count string, args ...any) {
	b.Helper()
	deadline := time.Now().Add(*benchPatience)
	for {
		began := time.Now()
		n := countResource(b, h.Client, count, args...)
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			b.Fatalf("%d attempts left after %s; driver calls %v", n, *benchPatience, h.backend.calls())
		}
		// Asking must not become a load of its own.
		time.Sleep(max(time.Millisecond, 9*time.Since(began)))
	}
}

// settled waits until a controller that began at from has nothing left to do.
// Its takeover has to be over first: that makes every attempt due in one
// update, and until this commits the store looks as if nothing were.
//
// A controller that needs longer than LoopEvery for a round is never without
// work. For it the takeover is enough.
func (h *resourceBench) settled(b *testing.B, c *Client, from time.Time) {
	b.Helper()
	began := time.Now()
	h.until(b, `SELECT count(*) FROM loom_resources WHERE observed_at <= $1`, from)
	for quiet, last := 0, h.backend.calls(); quiet < 5; {
		asked := time.Now()
		if countResource(b, h.Client, `SELECT count(*) FROM loom_resources WHERE claim_id IS NOT NULL OR retry_at IS NULL AND status IN ('running', 'stopping')`) != 0 {
			if time.Since(began) > LoopEvery {
				return
			}
			time.Sleep(max(time.Millisecond, 9*time.Since(asked)))
			continue
		}
		time.Sleep(20 * time.Millisecond)
		if now := h.backend.calls(); now != last || c.resourceHints.pending() {
			quiet, last = 0, now
			continue
		}
		quiet++
	}
}

// since is how long after from a time column of each row was set.
func (h *resourceBench) since(b *testing.B, from time.Time, column, where string, args ...any) (all []time.Duration) {
	b.Helper()
	rows, err := h.db.Query(b.Context(), `SELECT `+column+` FROM loom_resources WHERE `+where, args...)
	if err != nil {
		b.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var at time.Time
		if err := rows.Scan(&at); err != nil {
			b.Fatal(err)
		}
		all = append(all, at.Sub(from))
	}
	if err := rows.Err(); err != nil {
		b.Fatal(err)
	}
	return all
}

// benchMeter measures what happens between start and stop. The rest of an
// iteration is preparation.
type benchMeter struct {
	b         *testing.B
	backend   *benchBackend
	from      time.Time
	cpu, used time.Duration
	before    [5]int64
	calls     [5]int64
	latencies []time.Duration
}

func newMeter(b *testing.B, backend *benchBackend) *benchMeter {
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer()
	return &benchMeter{b: b, backend: backend}
}

func processCPU(b *testing.B) time.Duration {
	var u syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &u); err != nil {
		b.Fatal(err)
	}
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}

func (m *benchMeter) start() {
	m.before, m.cpu, m.from = m.backend.calls(), processCPU(m.b), time.Now()
	m.b.StartTimer()
}

func (m *benchMeter) stop() (took time.Duration) {
	m.b.StopTimer()
	took = time.Since(m.from)
	m.used += processCPU(m.b) - m.cpu
	for i, n := range m.backend.calls() {
		m.calls[i] += n - m.before[i]
	}
	return took
}

func (m *benchMeter) add(latencies ...time.Duration) { m.latencies = append(m.latencies, latencies...) }

// report adds to Go's own columns: the process's CPU time, the heap still in
// use after a collection, the calls to the fake driver, and nearest-rank
// percentiles of the latencies added. items is what one operation handles.
func (m *benchMeter) report(items int) {
	b, n := m.b, float64(m.b.N)
	for i, call := range []string{"start", "find", "alive", "stop", "list"} {
		b.ReportMetric(float64(m.calls[i])/n, "fake-"+call+"/op")
	}
	b.ReportMetric(float64(m.used)/n/1e6, "cpu-ms/op")
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	b.ReportMetric(float64(mem.HeapAlloc)/(1<<20), "live-heap-MB")
	if items > 0 {
		b.ReportMetric(float64(items)*n/b.Elapsed().Seconds(), "items/s")
	}
	if len(m.latencies) > 0 {
		slices.Sort(m.latencies)
		rank := func(p int) float64 {
			return float64(m.latencies[(len(m.latencies)*p+99)/100-1]) / 1e6
		}
		b.ReportMetric(rank(50), "p50-ms")
		b.ReportMetric(rank(95), "p95-ms")
		b.ReportMetric(rank(99), "p99-ms")
		b.ReportMetric(rank(100), "max-ms")
		b.ReportMetric(float64(len(m.latencies)), "samples")
	}
	if m.backend.starts.Load() != 0 {
		b.Fatal("a benchmark started an instance")
	}
}

// want fails for a number of driver calls that cannot be right.
func (m *benchMeter) want(call int, least, most int64) {
	m.b.Helper()
	if n := m.calls[call]; n < least*int64(m.b.N) || n > most*int64(m.b.N) {
		m.b.Fatalf("driver calls %v in %d operations, want %d to %d of number %d in each", m.calls, m.b.N, least, most, call)
	}
}

const (
	benchFind = iota + 1
	benchAlive
	benchStop
	benchList
)

// BenchmarkResourceRegister is one turn of a loop, from claiming its look to
// settling it, with n attempts of other loops in the store.
func BenchmarkResourceRegister(b *testing.B) {
	benchHeld(b, attemptSizes(b), func(b *testing.B, h *resourceBench) {
		holdBoth := func(ctx context.Context) error {
			return errors.Join(Hold(ctx, "pod", intentSpec("job")), Hold(ctx, "egress", intentSpec("job")))
		}
		for _, bc := range []struct {
			name   string
			change []func(*Config)
			held   bool // the loop holds both already
			opens  int
			say    func(context.Context) error
		}{
			{name: "disabled", change: []func(*Config){withoutResources}, say: nothing}, // the service declares none
			{name: "empty", say: nothing},             // declared, and none held
			{name: "held", held: true, say: holdBoth}, // held again, as each look does
			{name: "hold", opens: 2, say: holdBoth},   // two attempts opened
		} {
			b.Run(bc.name, func(b *testing.B) {
				var failed error
				c := h.open(b, h.backend.unwatched(), append(bc.change, func(cfg *Config) {
					cfg.Registry.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
						err := bc.say(ctx)
						failed = errors.Join(failed, err)
						return nil, err
					}
				})...)
				count := func() int { return countResource(b, h.Client, `SELECT count(*) FROM loom_resources`) }
				before := count()
				m := newMeter(b, h.backend)
				for i := range b.N {
					in := newResourceTestInstance()
					if bc.held {
						in = h.attempts[2*i%len(h.attempts)].instance
					}
					execResource(b, h.Client, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look) VALUES ('Lease',$1,$2,$3,$4)`,
						in.aggregate, in.namespace, in.id, time.Now().Add(-time.Hour))
					m.start()
					n, err := c.lookDue(b.Context(), 1)
					m.add(m.stop())
					if err != nil || n != 1 || failed != nil {
						b.Fatalf("%d looks: %v", n, errors.Join(err, failed))
					}
					execResource(b, h.Client, `DELETE FROM loom_loop_due`)
				}
				m.report(1)
				if n := count() - before; n != bc.opens*b.N {
					b.Fatalf("%d attempts opened in %d turns", n, b.N)
				}
				execResource(b, h.Client, `DELETE FROM loom_resources WHERE status='requested'`)
			})
		}
	})
}

// BenchmarkResourceLookup reads attempts, with n of them in the store.
func BenchmarkResourceLookup(b *testing.B) {
	benchHeld(b, attemptSizes(b), func(b *testing.B, h *resourceBench) {
		look := func(ctx context.Context, in loopInstance) (int, error) {
			told, said := Looking{Aggregate: in.aggregate, Namespace: in.namespace, ID: in.id}, lookResources{}
			err := h.prepareLookResources(ctx, &told, &said, h.reg.Aggregates[0].Resources)
			return len(told.Resources), err
		}
		for _, bc := range []struct {
			name string
			want int
			read func(context.Context, loopInstance) (int, error)
		}{
			{"empty", 0, func(ctx context.Context, _ loopInstance) (int, error) { return look(ctx, newResourceTestInstance()) }},
			{"look", 2, look}, // what a look is told
			{"instance", 2, func(ctx context.Context, in loopInstance) (int, error) {
				all, err := h.Resources(ctx, in.aggregate, in.namespace, in.id)
				return len(all), err
			}},
			{"all", len(h.attempts), func(ctx context.Context, _ loopInstance) (int, error) {
				all, err := h.HeldResources(ctx, "")
				return len(all), err
			}},
		} {
			b.Run(bc.name, func(b *testing.B) {
				m := newMeter(b, h.backend)
				for i := range b.N {
					in := h.attempts[2*i%len(h.attempts)].instance
					m.start()
					n, err := bc.read(b.Context(), in)
					m.add(m.stop())
					if err != nil || n != bc.want {
						b.Fatalf("read %d attempts, want %d: %v", n, bc.want, err)
					}
				}
				m.report(bc.want)
			})
		}
	})
}

// BenchmarkResourceClaim has claimants claim at the same moment, all of them
// one attempt or each its own. One operation is one such round. It is over
// when every claimant knows whether it won.
func BenchmarkResourceClaim(b *testing.B) {
	claimants := benchSizes(b, "claimants", 2, 4, *benchClaimants, benchMaxClaimants)
	benchHeld(b, []int{max(100, *benchClaimants)}, func(b *testing.B, h *resourceBench) {
		for _, w := range claimants {
			for _, same := range []bool{true, false} {
				name, winners := "each=own", w
				if same {
					name, winners = "all=one", 1
				}
				b.Run(fmt.Sprintf("claimants=%d/%s", w, name), func(b *testing.B) {
					var failed int
					m := newMeter(b, h.backend)
					for range b.N {
						execResource(b, h.Client, `UPDATE loom_resources SET claim_id=NULL, claimed_by=NULL, lease_until=NULL, retry_at=NULL`)
						targets := make([]resourceAttempt, w)
						for i := range targets {
							if targets[i] = h.attempts[i]; same {
								targets[i] = h.attempts[0]
							}
							targets[i] = reloadResource(b, h.Client, targets[i])
						}
						took, won, errs := make([]time.Duration, w), make([]bool, w), make([]error, w)
						begin := make(chan struct{})
						var ready, done sync.WaitGroup
						for i := range w {
							ready.Add(1)
							done.Go(func() {
								ready.Done()
								<-begin
								from := time.Now()
								_, won[i], errs[i] = h.claimResourceAttempt(b.Context(), targets[i], fmt.Sprint("claimant-", i), time.Minute)
								took[i] = time.Since(from)
							})
						}
						ready.Wait()
						m.start()
						close(begin)
						done.Wait()
						m.stop()
						m.add(took...)
						n, lost := 0, 0
						for i := range w {
							if errs[i] != nil {
								lost++
								b.Logf("claimant %d after %s: %v", i, took[i], errs[i])
							} else if won[i] {
								n++
							}
						}
						if failed += lost; n > winners || n+lost < winners {
							b.Fatalf("%d claimants won and %d failed, want %d to win", n, lost, winners)
						}
					}
					m.report(w)
					b.ReportMetric(float64(failed)/float64(b.N), "errors/op")
				})
			}
		}
		h.reset(b)
	})
}

// BenchmarkResourceAdopt has a new controller find out how the n instances
// stand that the last one left. An operation ends when all are on record.
func BenchmarkResourceAdopt(b *testing.B) {
	benchHeld(b, attemptSizes(b), func(b *testing.B, h *resourceBench) {
		n := int64(len(h.attempts))
		for _, recorded := range []bool{true, false} {
			name := "recorded" // each instance is known, and probed
			if !recorded {
				name = "uncertain" // each start was cut short: it is looked for, and probed
			}
			b.Run(name, func(b *testing.B) {
				m := newMeter(b, h.backend)
				for range b.N {
					h.reset(b)
					if !recorded {
						execResource(b, h.Client, `UPDATE loom_resources SET status='starting', uncertain_start=true, handle=NULL, last=NULL, observed_at=NULL,
							started_at=NULL, start_tries=1, first_start_at=clock_timestamp(), retry_at=NULL`)
					}
					from := h.clock(b)
					m.start()
					stop := control(b, h.open(b, h.backend.unwatched()))
					h.until(b, `SELECT count(*) FROM loom_resources WHERE status<>'running' OR observed_at IS NULL OR observed_at <= $1`, from)
					m.stop()
					stop()
					m.add(h.since(b, from, "observed_at", `status='running'`)...)
				}
				if m.want(benchAlive, n, 2*n+resourceWorkers); !recorded {
					m.want(benchFind, n, n)
				}
				m.report(int(n))
			})
		}
		h.reset(b)
	})
}

// BenchmarkResourceInventory is one report-only sweep: it lists n instances
// and compares them with the store.
func BenchmarkResourceInventory(b *testing.B) {
	benchStores(b, func(b *testing.B, open func(testing.TB) e2e.ResourceStore) {
		sizes := benchSizes(b, "inventory", 100, 10, *benchInventory, benchMaxInventory)
		for _, bc := range []struct {
			name    string
			held    func(n int) int // how many of the n an attempt accounts for
			outcome string
		}{
			{"empty", func(int) int { return 0 }, ""},
			{"owned", func(n int) int { return n }, ""},
			{"orphans=90%", func(n int) int { return n / 10 }, sweepOverLimit},
		} {
			for _, n := range sizes {
				if bc.name == "empty" {
					if n != sizes[0] {
						continue
					}
					n = 0
				}
				if bc.held(n) > benchMaxAttempts {
					continue // §11 asks for no more held attempts
				}
				b.Run(fmt.Sprintf("%s/n=%d", bc.name, n), func(b *testing.B) {
					h := newResourceBench(b, open(b), bc.held(n))
					for i := len(h.backend.all); i < n; i++ {
						key, err := newResourceKey(h.resourceScope("fake"), uuid.New(), "Lease", "ns", uuid.New(), "pod", 1, json.RawMessage(`{"template":"job"}`))
						if err != nil {
							b.Fatal(err)
						}
						h.backend.all = append(h.backend.all, ResourceHandle{Key: key, Ref: json.RawMessage(strconv.Itoa(i + 1))})
					}
					sweep := h.newResourceSweep()
					m := newMeter(b, h.backend)
					for range b.N {
						m.start()
						r := sweep.sweep(b.Context())
						m.add(m.stop())
						if r.outcome != bc.outcome || r.listed != n || r.orphans != n-bc.held(n) || r.missing != 0 || r.removed != 0 {
							b.Fatalf("sweep %+v", r)
						}
					}
					m.want(benchList, 1, 1)
					m.want(benchStop, 0, 0)
					m.report(n)
				})
			}
		}
	})
}

// BenchmarkResourceRelease has a running controller stop n instances, both
// of each loop in reverse order. An operation ends with the last release.
// The planner's statistics are from before anything was to be released.
// PostgreSQL may renew them in the middle (stop), not at all (stale) or as soon
// as all are to be released (analyzed). SQLite renews them only when told to.
func BenchmarkResourceRelease(b *testing.B) {
	benchHeld(b, attemptSizes(b), func(b *testing.B, h *resourceBench) {
		n := int64(len(h.attempts))
		for _, name := range []string{"stop", "stale", "analyzed"} {
			if name == "stale" && h.pool == nil {
				continue // as stop
			}
			b.Run(name, func(b *testing.B) {
				h.reset(b)
				execResource(b, h.Client, `ANALYZE`)
				if name != "stop" && h.pool != nil {
					execResource(b, h.Client, `ALTER TABLE loom_resources SET (autovacuum_enabled=false)`)
					defer execResource(b, h.Client, `ALTER TABLE loom_resources RESET (autovacuum_enabled)`)
				}
				c := h.open(b, h.backend.unwatched())
				from := h.clock(b)
				stop := control(b, c)
				h.settled(b, c, from)
				m := newMeter(b, h.backend)
				for i := range b.N {
					h.reset(b)
					if i > 0 {
						execResource(b, h.Client, `ANALYZE`)
					}
					from := h.clock(b)
					m.start()
					// As releaseResourceAttempt leaves them.
					execResource(b, h.Client, `UPDATE loom_resources SET desired='release', retry_at=NULL`)
					if name == "analyzed" {
						execResource(b, h.Client, `ANALYZE loom_resources`)
					}
					c.nudgeResources()
					h.until(b, `SELECT count(*) FROM loom_resources WHERE status<>'released'`)
					m.stop()
					m.add(h.since(b, from, "ended_at", `status='released'`)...)
					if bad := countResource(b, h.Client, `SELECT count(*) FROM loom_resources pod JOIN loom_resources egress ON pod.aggregate_id=egress.aggregate_id
						WHERE pod.name='pod' AND egress.name='egress' AND pod.first_stop_at < egress.ended_at`); bad != 0 {
						b.Fatalf("%d loops released out of order", bad)
					}
				}
				m.want(benchStop, n, n)
				m.report(int(n))
				stop()
			})
		}
		h.reset(b)
	})
}

// BenchmarkResourceWrite is one write to an attempt, with n held in the store
// and nothing else going on: a claim, its renewal, the recorded answer of a
// probe, the intent to release, and the recorded answer of a stop. On
// PostgreSQL it reports how many of the updates were heap-only.
func BenchmarkResourceWrite(b *testing.B) {
	benchHeld(b, attemptSizes(b), func(b *testing.B, h *resourceBench) {
		claim := func(b *testing.B, a resourceAttempt) resourceAttempt {
			b.Helper()
			claimed, ok, err := h.claimResourceAttempt(b.Context(), a, "bench", time.Hour)
			if err != nil || !ok {
				b.Fatal(ok, err)
			}
			return claimed
		}
		release := func(b *testing.B, a resourceAttempt) {
			b.Helper()
			if err := inResourceTx(b, h.Client, func(tx Tx) error {
				_, err := h.releaseResourceAttempt(b.Context(), tx, a)
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
		answer := func(b *testing.B, a resourceAttempt, r resourceAnswer) {
			b.Helper()
			if ok, err := h.completeResourceClaim(b.Context(), a, r); err != nil || !ok {
				b.Fatal(ok, err)
			}
		}
		for _, bc := range []struct {
			name    string
			prepare func(*testing.B, resourceAttempt) resourceAttempt // not measured
			write   func(*testing.B, resourceAttempt)
		}{
			{"claim", nil, func(b *testing.B, a resourceAttempt) { claim(b, a) }},
			{"renew", claim, func(b *testing.B, a resourceAttempt) {
				if tag, err := h.extendResourceLease(b.Context(), a, 2*time.Hour); err != nil || tag.RowsAffected() != 1 {
					b.Fatal(tag, err)
				}
			}},
			{"observe", claim, func(b *testing.B, a resourceAttempt) {
				answer(b, a, resourceAnswer{status: ResourceRunning, last: &ResourceStatus{State: ResourceRunning}, retry: LoopEvery})
			}},
			{"intent", nil, release},
			{"release", func(b *testing.B, a resourceAttempt) resourceAttempt {
				release(b, a)
				return claim(b, reloadResource(b, h.Client, a))
			}, func(b *testing.B, a resourceAttempt) { answer(b, a, resourceAnswer{status: ResourceReleased}) }},
		} {
			b.Run(bc.name, func(b *testing.B) {
				m := newMeter(b, h.backend)
				var updated, hot int
				for left := b.N; left > 0; {
					h.reset(b)
					execResource(b, h.Client, `UPDATE loom_resources SET retry_at=NULL`)
					execResource(b, h.Client, `VACUUM`) // so that a page has room for another version
					batch := make([]resourceAttempt, min(left, len(h.attempts)/2))
					for i := range batch {
						// One of each loop, as two are not stopped at once.
						batch[i] = reloadResource(b, h.Client, h.attempts[2*i+1])
						if bc.prepare != nil {
							batch[i] = bc.prepare(b, batch[i])
						}
					}
					u, hu := h.updates(b)
					for _, a := range batch {
						m.start()
						bc.write(b, a)
						m.add(m.stop())
					}
					u2, hu2 := h.updates(b)
					updated, hot, left = updated+u2-u, hot+hu2-hu, left-len(batch)
				}
				m.report(1)
				if h.pool != nil {
					b.ReportMetric(float64(updated)/float64(b.N), "updates/op")
					b.ReportMetric(100*float64(hot)/float64(updated), "hot-%")
				}
			})
		}
		// One operation claims and observes every attempt once, one by one. The
		// sizes are of all indexes of the table and of those of the due queries,
		// as built from scratch and after the last operation.
		b.Run("sizes", func(b *testing.B) {
			h.reset(b)
			rebuild := `VACUUM`
			if h.pool != nil {
				rebuild = `VACUUM FULL loom_resources`
			}
			execResource(b, h.Client, rebuild)
			all, due := h.indexBytes(b)
			m := newMeter(b, h.backend)
			for range b.N {
				execResource(b, h.Client, `UPDATE loom_resources SET retry_at=NULL`)
				for _, a := range h.attempts {
					a = reloadResource(b, h.Client, a)
					m.start()
					a = claim(b, a)
					answer(b, a, resourceAnswer{status: ResourceRunning, last: &ResourceStatus{State: ResourceRunning}, retry: LoopEvery})
					m.stop()
				}
			}
			m.report(len(h.attempts))
			b.ReportMetric(float64(all)/1024, "built-index-KB")
			b.ReportMetric(float64(due)/1024, "built-due-KB")
			all, due = h.indexBytes(b)
			b.ReportMetric(float64(all)/1024, "used-index-KB")
			b.ReportMetric(float64(due)/1024, "used-due-KB")
		})
		h.reset(b)
	})
}

// updates counts the updates of loom_resources so far, and the heap-only ones,
// on PostgreSQL. Each connection keeps its own count until it is told to
// report it.
func (h *resourceBench) updates(b *testing.B) (all, hot int) {
	b.Helper()
	if h.pool == nil {
		return 0, 0
	}
	for _, conn := range h.pool.AcquireAllIdle(b.Context()) {
		_, err := conn.Exec(b.Context(), `SELECT pg_stat_force_next_flush()`)
		conn.Release()
		if err != nil {
			b.Fatal(err)
		}
	}
	if err := h.db.QueryRow(b.Context(), `SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables WHERE relname='loom_resources'`).Scan(&all, &hot); err != nil {
		b.Fatal(err)
	}
	return all, hot
}

// indexBytes is the size of all indexes of loom_resources, and of those of the
// due queries.
func (h *resourceBench) indexBytes(b *testing.B) (all, due int) {
	b.Helper()
	sizes := `SELECT indexrelname, pg_relation_size(indexrelid) FROM pg_stat_user_indexes WHERE relname='loom_resources'`
	if h.pool == nil {
		sizes = `SELECT m.name, sum(s.pgsize) FROM sqlite_master m JOIN dbstat s ON s.name=m.name WHERE m.type='index' AND m.tbl_name='loom_resources' GROUP BY m.name`
	}
	rows, err := h.db.Query(b.Context(), sizes)
	if err != nil {
		b.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var n int
		if err := rows.Scan(&name, &n); err != nil {
			b.Fatal(err)
		}
		all += n
		if slices.Contains(dueResourceIndexes[:], name) {
			due += n
		}
	}
	if err := rows.Err(); err != nil {
		b.Fatal(err)
	}
	return all, due
}

// exits has some instances exit, and measures how long each takes to be on
// record.
func (h *resourceBench) exits(b *testing.B, m *benchMeter, hint bool, exited []resourceAttempt) {
	b.Helper()
	from := h.clock(b)
	m.start()
	h.backend.exit(hint, exited)
	if len(exited) == 1 {
		h.until(b, `SELECT count(*) FROM loom_resources WHERE installation=$1 AND service='Lease' AND driver='fake' AND outside=$2 AND status<>'exited'`,
			h.resourceInstallationID, exited[0].outside)
	} else {
		h.until(b, `SELECT count(*) FROM loom_resources WHERE status<>'exited'`)
	}
	m.stop()
	m.add(h.since(b, from, "ended_at", `status='exited'`)...)
}

// BenchmarkResourcePoll is observation without a watcher.
func BenchmarkResourcePoll(b *testing.B) {
	benchHeld(b, attemptSizes(b), func(b *testing.B, h *resourceBench) {
		n := int64(len(h.attempts))
		// What a look pays: its two resources are probed if their last
		// observation is stale, and read if it is fresh.
		for _, stale := range []bool{false, true} {
			name, probes := "look=fresh", int64(0)
			if stale {
				name, probes = "look=stale", 2
			}
			b.Run(name, func(b *testing.B) {
				c := h.open(b, h.backend.unwatched(), func(cfg *Config) { cfg.ResourceRunner, cfg.ResourceFreshness = true, time.Hour })
				m := newMeter(b, h.backend)
				for i := range b.N {
					in := h.attempts[2*i%len(h.attempts)].instance
					if stale {
						execResource(b, h.Client, `UPDATE loom_resources SET observed_at=clock_timestamp() - 7200 * interval '1 second' WHERE aggregate_id=$1`, in.id)
					}
					m.start()
					err := c.refreshLookResources(b.Context(), in)
					m.add(m.stop())
					c.resourceRefreshes.Wait()
					if err != nil {
						b.Fatal(err)
					}
				}
				m.want(benchAlive, probes, probes)
				m.report(1)
			})
		}
		// Every held attempt is probed once each LoopEvery. This is one such
		// round, with all of them due at once.
		b.Run("round", func(b *testing.B) {
			h.reset(b)
			c := h.open(b, h.backend.unwatched())
			from := h.clock(b)
			stop := control(b, c)
			m := newMeter(b, h.backend)
			most := n
			for range b.N {
				h.settled(b, c, from)
				from := h.clock(b)
				m.start()
				execResource(b, h.Client, `UPDATE loom_resources SET retry_at=NULL`)
				c.nudgeResources()
				h.until(b, `SELECT count(*) FROM loom_resources WHERE observed_at <= $1`, from)
				if m.stop() > LoopEvery {
					most = 2 * n // the first are due again before the last are probed
				}
				m.add(h.since(b, from, "observed_at", `status='running'`)...)
			}
			m.want(benchAlive, n, most)
			m.report(int(n))
			stop()
		})
		if *benchWindow < LoopEvery {
			return // finding every exit takes a LoopEvery
		}
		b.Run("exit=all", func(b *testing.B) {
			h.reset(b)
			c := h.open(b, h.backend.unwatched())
			from := h.clock(b)
			stop := control(b, c)
			m := newMeter(b, h.backend)
			for range b.N {
				h.settled(b, c, from)
				h.reset(b)
				// The next probes are spread evenly, as over time they are.
				if err := inResourceTx(b, h.Client, func(tx Tx) error {
					for i, a := range h.attempts {
						if _, err := tx.Exec(b.Context(), `UPDATE loom_resources SET retry_at=clock_timestamp() + $9 * interval '1 microsecond' WHERE `+resourceAttemptIs,
							h.resourceAttemptArgs(a, LoopEvery.Microseconds()*int64(i)/n)...); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
				h.exits(b, m, false, h.attempts)
			}
			m.want(benchAlive, n, n)
			m.report(int(n))
			stop()
		})
		h.reset(b)
	})
}

// BenchmarkResourceWatch is an exit that a watcher hints at, from the exit
// until it is on record.
func BenchmarkResourceWatch(b *testing.B) {
	benchHeld(b, attemptSizes(b), func(b *testing.B, h *resourceBench) {
		n := len(h.attempts)
		for _, all := range []bool{false, true} {
			name, each := "exit=1", 1
			if all {
				name, each = "exit=all", n
			}
			b.Run(name, func(b *testing.B) {
				h.reset(b)
				c := h.open(b, h.backend)
				from := h.clock(b)
				stop := control(b, c)
				m := newMeter(b, h.backend)
				for i := range b.N {
					h.settled(b, c, from)
					h.reset(b)
					from := i * each % n
					h.exits(b, m, true, h.attempts[from:from+each])
				}
				// Past resourceHintNames everything is looked at, which can
				// probe one instance twice before its exit is on record.
				m.want(benchAlive, int64(each), 2*int64(each))
				m.report(each)
				stop()
			})
		}
		h.reset(b)
	})
}

// BenchmarkResourceIdle watches a whole controller, as Client.Start runs it,
// while nothing happens. One operation lasts -resource.window. The first
// inventory and round of probes are over before it begins.
func BenchmarkResourceIdle(b *testing.B) {
	idle := func(b *testing.B, h *resourceBench, driver ResourceDriver, change ...func(*Config)) {
		h.reset(b)
		c := h.open(b, driver, append([]func(*Config){func(cfg *Config) { cfg.ResourceRunner = true }}, change...)...)
		from, lists := h.clock(b), h.backend.lists.Load()
		if err := startResourceTest(b, b.Context(), c, time.Second); err != nil {
			b.Fatal(err)
		}
		if c.resourceRunner {
			for h.backend.lists.Load() == lists {
				time.Sleep(10 * time.Millisecond)
			}
			h.settled(b, c, from)
		} else {
			time.Sleep(time.Second)
		}
		m := newMeter(b, h.backend)
		for range b.N {
			m.start()
			time.Sleep(*benchWindow)
			m.stop()
		}
		m.report(0)
		b.ReportMetric(100*m.used.Seconds()/b.Elapsed().Seconds(), "cpu-%")
		b.ReportMetric(float64(runtime.NumGoroutine()), "goroutines")
	}
	benchStores(b, func(b *testing.B, open func(testing.TB) e2e.ResourceStore) {
		b.Run("disabled", func(b *testing.B) { // the service declares no resource
			h := newResourceBench(b, open(b), 0)
			idle(b, h, h.backend.unwatched(), withoutResources)
		})
		b.Run("empty", func(b *testing.B) { // declared, and none held
			h := newResourceBench(b, open(b), 0)
			idle(b, h, h.backend.unwatched())
		})
		for _, n := range attemptSizes(b) {
			b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
				h := newResourceBench(b, open(b), n)
				b.Run("polled", func(b *testing.B) { idle(b, h, h.backend.unwatched()) })
				b.Run("watched", func(b *testing.B) { idle(b, h, h.backend) })
			})
		}
	})
}
