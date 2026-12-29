package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

// What becomes of attempts that a later build does not know: its schema no
// longer declares them, or it does not register their driver. Whole
// controllers are tested under the same names in internal/e2e.

// builds is a releases whose controllers can be of different builds.
type builds struct {
	*releases
	change func(*Config)
}

func newBuilds(t *testing.T, store e2e.ResourceStore) *builds {
	b := &builds{change: func(*Config) {}}
	b.releases = newReleases(t, store, func(cfg *Config) { b.change(cfg) })
	return b
}

// deploy replaces the controller by one of another build.
func (b *builds) deploy(change func(*Config)) {
	b.t.Helper()
	b.change = change
	b.Client = b.client()
	// As Start does. A client that did not start learns it at a LookDone.
	if _, err := b.findResourcesAtStart(b.t.Context()); err != nil {
		b.t.Fatal(err)
	}
}

func current(*Config) {}

// undeclared declares nothing any more. The driver stays registered.
func undeclared(cfg *Config) { cfg.Registry.Aggregates[0].Resources = nil }

// withoutAnything is a build from before the service had resources.
func withoutAnything(cfg *Config) {
	undeclared(cfg)
	cfg.ResourceDrivers, cfg.ResourceInstallationID = nil, uuid.Nil
}

// renamed registers the driver under another key.
func renamed(cfg *Config) {
	for i := range cfg.Registry.Aggregates[0].Resources {
		cfg.Registry.Aggregates[0].Resources[i].Driver = "other"
	}
	cfg.ResourceDrivers = map[string]ResourceDriver{"other": cfg.ResourceDrivers["fake"]}
}

// statements records the statements made on a store.
type statements struct {
	Storage
	mu  sync.Mutex
	all []string
}

func (s *statements) said(sql string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.all = append(s.all, sql)
}

// resources takes those that name a resource table.
func (s *statements) resources() (named []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sql := range s.all {
		if strings.Contains(sql, "loom_resource") {
			named = append(named, sql)
		}
	}
	s.all = nil
	return named
}

func (s *statements) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.said(sql)
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *statements) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.said(sql)
	return s.Storage.Query(ctx, sql, args...)
}

func (s *statements) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.said(sql)
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *statements) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return &statementsTx{tx, s}, err
}

type statementsTx struct {
	Tx
	to *statements
}

func (tx *statementsTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	tx.to.said(sql)
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx *statementsTx) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	tx.to.said(sql)
	return tx.Tx.Query(ctx, sql, args...)
}

func (tx *statementsTx) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	tx.to.said(sql)
	return tx.Tx.QueryRow(ctx, sql, args...)
}

// beforeBeginStore runs hook before each transaction.
type beforeBeginStore struct {
	Storage
	hook func()
}

func (s *beforeBeginStore) Begin(ctx context.Context) (Tx, error) {
	s.hook()
	return s.Storage.Begin(ctx)
}

func TestAnUndeclaredResourceIsNotAbandoned(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()

		t.Run("its driver is registered", func(t *testing.T) {
			h := newBuilds(t, store)
			h.running()
			h.deploy(undeclared)

			// It is probed, shown and told as before.
			h.advance(LoopEvery)
			h.work()
			h.want("egress/1 hold running, pod/1 hold running", "alive egress/1, alive pod/1")
			all, err := h.Resources(ctx, h.in.aggregate, h.in.namespace, h.in.id)
			if err != nil || len(all) != 2 || all[0].NextAction != ResourceActionObserve || all[0].Status != ResourceRunning {
				t.Fatalf("inspected %+v, %v", all, err)
			}
			h.says(nothing)
			if r, ok := h.told.Resource("pod"); !ok || r.Status != ResourceRunning {
				t.Fatalf("the look was told %+v", h.told.Resources)
			}
			h.backend.took()

			// The loop ends only once both are stopped, with the default
			// stop_timeout: the schema that had another is gone.
			h.says(ended)
			if !h.live() || len(h.child) != 0 {
				t.Fatalf("the loop is over while its resources run; the parent was told %+v", h.child)
			}
			if e := h.ending(); e.deadline.Sub(e.startedAt) != 2*resourceStopWindow*time.Minute {
				t.Fatalf("the ending has %s", e.deadline.Sub(e.startedAt))
			}
			h.work()
			h.want("egress/1 release released, pod/1 release released", "stop pod/1, stop egress/1")
			h.ended()
		})

		t.Run("no driver is registered at all", func(t *testing.T) {
			h := newBuilds(t, store)
			h.running()
			h.deploy(withoutAnything)
			h.says(ended)
			if !h.live() || len(h.child) != 0 {
				t.Fatalf("the loop is over while its resources run; the parent was told %+v", h.child)
			}
			h.want("egress/1 release running, pod/1 release running", "")

			// Nobody can stop them. The loop is told when the time is over,
			// and saying it again does not end it either.
			h.say = nothing
			h.advance(2*resourceStopWindow*time.Minute + time.Second)
			before := h.looks
			if h.look(); h.looks != before+1 || !slices.Contains(h.heard, "pod/1 stop_failed") {
				t.Fatalf("%d looks, heard %v", h.looks-before, h.heard)
			}
			h.says(ended)
			if !h.live() || len(h.child) != 0 {
				t.Fatal("the second LookDone ended the loop")
			}

			// The build that knows them takes over and finishes.
			h.deploy(current)
			h.work()
			h.want("egress/1 release released, pod/1 release released", "stop pod/1, stop egress/1")
			h.ended()
		})

		t.Run("another resource is still declared", func(t *testing.T) {
			h := newBuilds(t, store)
			h.running()
			h.deploy(func(cfg *Config) {
				lease := cfg.Registry.Aggregates[0]
				lease.Resources = lease.Resources[:1]
			})
			h.says(ended)
			h.work()
			h.want("egress/1 release released, pod/1 release released", "stop pod/1, stop egress/1")
			h.ended()
		})

		t.Run("news from outside during the ending", func(t *testing.T) {
			h := newBuilds(t, store)
			h.running()
			h.deploy(withoutAnything)
			h.says(ended)
			if err := h.Wait(ctx, h.in.aggregate, h.in.namespace, h.in.id, Wait{Name: "answer", Owner: "a person", Deadline: h.schedule.Clock().Now().Add(time.Hour)}); err != nil {
				t.Fatal(err)
			}
			h.deploy(current)
			h.say = nothing
			h.work()
			before := h.looks
			if h.look(); !h.live() || h.looks != before+1 {
				t.Fatalf("live=%v after %d looks: the wait was lost", h.live(), h.looks-before)
			}
		})

		t.Run("a supervisor", func(t *testing.T) {
			h := newBuilds(t, store)
			node := loopInstance{"Node", h.in.namespace, h.parent}
			a := openResource(t, h.Client, node, "pod")
			h.backend.names[a.outside] = "pod/1"
			h.backend.create(a.key("Lease"))
			execResource(t, h.Client, `UPDATE loom_resources SET status='running', handle='1' WHERE outside=$1`, a.outside)
			execResource(t, h.Client, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look)
				VALUES ('Lease','Node',$1,$2,clock_timestamp())`, node.namespace, node.id)
			h.deploy(func(cfg *Config) {
				undeclared(cfg)
				cfg.Registry.Aggregates[1].Look = func(ctx context.Context) ([]Command, error) { return nil, ended(ctx) }
			})
			h.say = nothing
			h.look()
			if _, ok, err := h.LoopDue(ctx, "Node", node.namespace, node.id); err != nil || !ok {
				t.Fatalf("live=%v, %v: the supervisor ended while its resource runs", ok, err)
			}
			h.work()
			if a := reloadResource(t, h.Client, a); a.status != ResourceReleased {
				t.Fatalf("%s/%s", a.desired, a.status)
			}
			if _, ok, err := h.LoopDue(ctx, "Node", node.namespace, node.id); err != nil || ok {
				t.Fatalf("live=%v, %v after the release", ok, err)
			}
		})

		t.Run("a service that never had any", func(t *testing.T) {
			for _, migrated := range []bool{true, false} {
				t.Run(fmt.Sprintf("migrated=%v", migrated), func(t *testing.T) {
					cfg := resourceTestConfig(store.Another(t), nil)
					withoutAnything(&cfg)
					cfg.Logger = slog.New(slog.DiscardHandler)
					say := nothing
					looks := 0
					cfg.Registry.Aggregates[0].NewState = func() AggregateState { return &intentState{} }
					cfg.Registry.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { looks++; return nil, say(ctx) }
					c := openResourceTest(t, cfg)
					if err := c.Migrate(ctx); err != nil {
						t.Fatal(err)
					}
					if !migrated {
						for _, table := range resourceTables {
							execResource(t, c, `DROP TABLE `+table)
						}
					}
					in := newResourceTestInstance()
					execResource(t, c, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look)
						VALUES ('Lease',$1,$2,$3,clock_timestamp())`, in.aggregate, in.namespace, in.id)
					log := &statements{Storage: c.db}
					c.db = log
					turn := func() {
						t.Helper()
						execResource(t, c, `UPDATE loom_loop_due SET next_look=clock_timestamp()`)
						was := looks
						if _, err := c.lookDue(ctx, 10); err != nil || looks != was+1 {
							t.Fatalf("%d looks, %v", looks-was, err)
						}
					}
					turn()
					turn()
					if asked := log.resources(); len(asked) != 0 {
						t.Fatalf("a look asked for resources:\n%s", strings.Join(asked, "\n"))
					}
					say = ended
					turn()
					if _, live, err := c.LoopDue(ctx, in.aggregate, in.namespace, in.id); err != nil || live {
						t.Fatalf("live=%v, %v after LookDone", live, err)
					}
				})
			}
		})
	})
}

func TestARenamedDriverIsNotSilent(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()

		t.Run("a runner refuses to start", func(t *testing.T) {
			h := newBuilds(t, store)
			h.running()
			for name, build := range map[string]func(*Config){"renamed": renamed, "undeclared": undeclared, "gone": withoutAnything} {
				h.deploy(func(cfg *Config) {
					build(cfg)
					if name == "undeclared" {
						cfg.ResourceDrivers = nil
					}
					cfg.ResourceRunner = true
				})
				run, stop := context.WithCancel(ctx)
				err := h.Start(run, time.Hour)
				stop()
				if err == nil || !strings.Contains(err.Error(), `"fake"`) || !strings.Contains(err.Error(), "2 attempts") {
					t.Fatalf("%s: Start answered %v, want the driver and its 2 attempts", name, err)
				}
			}
			// TrustResources says the same.
			h.deploy(renamed)
			b, _, err := h.ResourceBinding(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if b, err = h.ResetResourceTrust(ctx, resourceTestAuthority(h.Client, b.Incarnation)); err != nil {
				t.Fatal(err)
			}
			_, err = h.TrustResources(ctx, resourceTestAuthority(h.Client, b.Incarnation))
			if err == nil || !strings.Contains(err.Error(), `"fake"`) || !strings.Contains(err.Error(), "2 attempts") {
				t.Fatalf("TrustResources answered %v", err)
			}
		})

		t.Run("what an operator sees", func(t *testing.T) {
			h := newBuilds(t, store)
			h.running()
			for name, build := range map[string]func(*Config){"renamed": renamed, "no driver": withoutAnything} {
				m := measure(t)
				h.deploy(build)
				list, err := h.ListResources(ctx, ResourceFilter{})
				if err != nil || list.Total != 2 {
					t.Fatalf("%s: listed %+v, %v", name, list, err)
				}
				for _, r := range list.Items {
					if r.NextAction != "driver" || r.Scope.Driver != "fake" {
						t.Fatalf("%s: listed %+v", name, r)
					}
				}
				m.want("held fake running 2")
			}
		})

		t.Run("a restart is refused", func(t *testing.T) {
			h := newBuilds(t, store)
			h.running()
			h.deploy(renamed)
			var refused error
			h.says(func(ctx context.Context) error {
				refused = Restart(ctx, "pod", intentSpec("next"))
				return nil
			})
			if !errors.Is(refused, errResourceUnresolved) || !strings.Contains(refused.Error(), "driver") {
				t.Fatalf("Restart answered %v", refused)
			}
			h.want("egress/1 hold running, pod/1 hold running", "")
		})

		// More than two batches of running attempts that nobody has probed.
		many := func(t *testing.T) *builds {
			h := newBuilds(t, store)
			if err := inResourceTx(t, h.Client, func(tx Tx) error {
				for range 205 {
					if _, err := h.openResourceAttempt(ctx, tx, newResourceTestInstance(), "pod", "fake", intentSpec("job"), 0); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			execResource(t, h.Client, `UPDATE loom_resources SET status='running', handle='1' WHERE desired='hold'`)
			h.advance(2 * resourceUnattended)
			h.deploy(renamed)
			return h
		}
		doubted := func(t *testing.T, h *builds) int {
			return countResource(t, h.Client, `SELECT count(*) FROM loom_resources WHERE desired='hold' AND status='unknown' AND error='driver_missing'`)
		}
		doubt := func(t *testing.T, h *builds) (asked int) {
			t.Helper()
			held, err := h.resourcesHeldByDriver(ctx, h.db)
			if err != nil {
				t.Fatal(err)
			}
			log := &statements{Storage: h.db}
			h.db = log
			short, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			if err := h.doubtUnattendedResources(short, h.unregistered(held)); err != nil {
				t.Fatalf("after %d statements: %v", len(log.resources()), err)
			}
			return len(log.resources())
		}

		t.Run("many are told in one turn", func(t *testing.T) {
			h := many(t)
			doubt(t, h)
			if n := doubted(t, h); n != 205 {
				t.Fatalf("%d of 205 are unknown", n)
			}
		})

		t.Run("many, and trust is withdrawn meanwhile", func(t *testing.T) {
			h := many(t)
			trust := func(yes bool) {
				execResource(t, h.Client, `UPDATE loom_resource_bindings SET trusted=$1`, yes)
			}
			defer trust(true)
			h.db = &beforeBeginStore{h.db, sync.OnceFunc(func() { trust(false) })}
			doubt(t, h) // it ends, although nothing it read can be changed
			if n := doubted(t, h); n != 0 {
				t.Fatalf("%d attempts of a quarantined store were changed", n)
			}
		})

		t.Run("many in a quarantined store", func(t *testing.T) {
			h := many(t)
			b, _, err := h.ResourceBinding(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if b, err = h.ResetResourceTrust(ctx, resourceTestAuthority(h.Client, b.Incarnation)); err != nil {
				t.Fatal(err)
			}
			// Later cases share the store.
			defer func() {
				execResource(t, h.Client, `UPDATE loom_resource_bindings SET trusted=true`)
			}()
			if asked := doubt(t, h); asked > 10 {
				t.Errorf("%d statements for a store that may not be changed", asked)
			}
			if n := doubted(t, h); n != 0 {
				t.Fatalf("%d attempts of a quarantined store were changed", n)
			}

			// The log goes on: at once, and again every ten minutes.
			var out bytes.Buffer
			h.log = slog.New(slog.NewTextHandler(&out, nil))
			var said unregisteredReport
			for turn, want := range []int{1, 1, 2, 2} {
				if turn == 2 {
					said.at = said.at.Add(-resourceReportEvery)
				}
				if err := h.checkUnregisteredResources(ctx, &said); err != nil {
					t.Fatal(err)
				}
				if n := strings.Count(out.String(), "205 attempts"); n != want {
					t.Fatalf("turn %d: %d reports, want %d\n%s", turn, n, want, out.String())
				}
			}
		})

		t.Run("others behind it say what they wait for", func(t *testing.T) {
			h := newBuilds(t, store)
			h.running()
			h.deploy(func(cfg *Config) {
				renamed(cfg)
				cfg.Registry.Aggregates[0].Resources[1].Driver = "fake"
				cfg.ResourceDrivers["fake"] = cfg.ResourceDrivers["other"]
			})
			// The pod was opened last, by a driver nobody has now.
			execResource(t, h.Client, `UPDATE loom_resources SET driver='lost' WHERE outside=$1`, h.attempt("pod", 1).outside)
			h.says(ended)
			h.work()
			h.want("egress/1 release running, pod/1 release running", "")
			raw, err := h.ListResources(ctx, ResourceFilter{})
			if err != nil {
				t.Fatal(err)
			}
			shown, err := json.Marshal(raw)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(shown), `"waits_for":"`+h.attempt("pod", 1).outside+`"`) {
				t.Fatalf("the egress waits without a reason: %s", shown)
			}
		})
	})
}

// Two of its cases wait resourceClaimMargin in real time, as it is a
// controller's real clock that ends its tries. So its cases run beside each
// other, and beside other tests.
func TestAProvenRefusalSurvivesALostCommit(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		// refusing has a driver that proves every start did not happen, and a
		// store that loses the first n commits of an answer.
		refusing := func(t *testing.T, n int, fault commitFault) (*fence, *atomic.Int32) {
			f := newFence(t, store.Own(t))
			f.backend.startErr = &ResourceNotStarted{}
			var lost atomic.Int32
			f.store.commit = func(sql string) commitFault {
				if !strings.Contains(sql, completeWrite) || int(lost.Load()) >= n {
					return commitKept
				}
				lost.Add(1)
				return fault
			}
			return f, &lost
		}
		const refused = "hold/requested epoch=1 claimed=false uncertain=false handle=false due=false notes=[] wakes=0"

		t.Run("the recording is retried", func(t *testing.T) {
			t.Parallel()
			for name, fault := range map[string]commitFault{"lost": commitLost, "unacknowledged": commitUnacked} {
				f, lost := refusing(t, 3, fault)
				ok, err := f.advanceResource(ctx, f.a)
				if err != nil || !ok {
					t.Fatalf("%s: ok=%v err=%v after %d faults; %s", name, ok, err, lost.Load(), f.state(t))
				}
				f.want(t, refused, "starts=1 creations=0 stops=0")
			}
		})

		t.Run("time that runs out during a try hides no cause", func(t *testing.T) {
			t.Parallel()
			f, _ := refusing(t, 0, commitKept)
			broken, tries := errors.New("the store is read only"), 0
			f.store.before = func(sql string) error {
				if !strings.Contains(sql, completeWrite) {
					return nil
				}
				if tries++; tries == 1 {
					return broken
				}
				time.Sleep(resourceClaimMargin)
				return nil // and the write finds its time over
			}
			if ok, err := f.advanceResource(ctx, f.a); ok || !errors.Is(err, broken) || tries != 2 {
				t.Fatalf("ok=%v err=%v after %d tries", ok, err, tries)
			}
		})

		t.Run("reconciliation uses the kept proof", func(t *testing.T) {
			t.Parallel()
			f, lost := refusing(t, 1<<30, commitLost)
			from := time.Now()
			if ok, err := f.advanceResource(ctx, f.a); ok || !errors.Is(err, errFenceCommit) {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			if took := time.Since(from); lost.Load() < 2 || took > 2*resourceClaimMargin {
				t.Fatalf("%d tries in %s", lost.Load(), took)
			}
			f.store.commit = nil
			f.want(t, "hold/starting epoch=1 claimed=true uncertain=true handle=false due=true notes=[] wakes=0", "starts=1 creations=0 stops=0")
			f.expire(t)
			if ok, err := f.advanceResource(ctx, f.now(t)); !ok || err != nil {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			f.want(t, strings.Replace(refused, "epoch=1", "epoch=2", 1), "starts=1 creations=0 stops=0")
			if a := f.now(t); a.err != ResourceStartRefused {
				t.Fatalf("error %q", a.err)
			}
			// So it can be started again, and the loop never heard of it.
			f.backend.startErr = nil
			execResource(t, f.other, `UPDATE loom_resources SET retry_at=NULL WHERE outside=$1`, f.a.outside)
			if ok, err := f.advanceResource(ctx, f.now(t)); !ok || err != nil {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			f.want(t, "hold/running epoch=3 claimed=false uncertain=false handle=true due=false notes=[started] wakes=1", "starts=2 creations=1 stops=0")
		})

		t.Run("only for the try it is of", func(t *testing.T) {
			t.Parallel()
			f, _ := refusing(t, 0, commitKept)
			// Its answer is never recorded, however often it tries.
			f.store.before = func(sql string) error {
				if strings.Contains(sql, completeWrite) {
					return errKilled
				}
				return nil
			}
			if ok, err := f.advanceResource(ctx, f.a); ok || !errors.Is(err, errKilled) {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			f.store.before = nil
			f.expire(t)
			// Another controller has tried since, and what came of that is open.
			execResource(t, f.other, `UPDATE loom_resources SET start_tries=start_tries+1 WHERE outside=$1`, f.a.outside)
			if ok, err := f.advanceResource(ctx, f.now(t)); !ok || err != nil {
				t.Fatalf("ok=%v err=%v", ok, err)
			}
			f.want(t, "hold/unknown epoch=2 claimed=false uncertain=true handle=false due=false notes=[unknown] wakes=1", "starts=1 creations=0 stops=0")
		})
	})
}

func TestAPanickingFindIsToldToTheLoop(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		h := newReleases(t, store)
		var log bytes.Buffer
		h.log = slog.New(slog.NewTextHandler(&log, nil))
		holds := func(ctx context.Context) error { return Hold(ctx, "pod", intentSpec("job")) }
		h.backend.start = func(ResourceKey) (ResourceHandle, error) { return ResourceHandle{}, errStop }
		h.backend.find = func(string) error { panic("secret-backend.internal") }
		h.says(holds)
		h.workDueResource(ctx, h.attempt("pod", 1), func(ctx context.Context, a resourceAttempt) (bool, error) { return h.one(h.Client, a), nil })
		look := func(context.Context) error { return nil }
		step := func() {
			t.Helper()
			h.advance(LoopSoon)
			all, err := h.dueResourceAttempts(ctx, 10)
			if err != nil {
				t.Fatal(err)
			}
			for _, a := range all {
				h.workDueResource(ctx, a, h.advanceResource) // as the runner does
			}
		}
		for range 5 {
			step()
		}
		a := h.attempt("pod", 1)
		if a.status != ResourceUnknown || a.err != ResourceDriverError || !a.uncertainStart || a.claimID != nil || a.retryAt == nil {
			t.Fatalf("%s %q claimed=%v retry=%v", a.status, a.err, a.claimID != nil, a.retryAt)
		}
		h.says(look)
		h.says(look)
		h.notes("pod/1 unknown") // once
		if strings.Contains(log.String(), "secret-backend") || !strings.Contains(log.String(), "resource driver panicked") {
			t.Fatalf("logged %s", log.String())
		}

		// It is looked for ever less often.
		h.backend.took()
		h.advance(10 * time.Minute)
		h.work()
		h.want("pod/1 hold unknown", "find pod/1")
		h.advance(LoopEvery / 2)
		h.work()
		h.want("pod/1 hold unknown", "")

		// So is one to release, and the lookup's recovery settles it.
		h.says(releasePod)
		h.work()
		h.want("pod/1 release unknown", "find pod/1")
		h.backend.find = nil
		h.backend.create(h.attempt("pod", 1).key("Lease"))
		h.advance(LoopEvery)
		h.work()
		h.want("pod/1 release released", "find pod/1, stop pod/1")
	})
}

func TestABackwardStoreClockDoesNotStallResources(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		const ahead = `clock_timestamp() + 3600 * interval '1 second'`
		late := func(t *testing.T, f *fence, columns ...string) {
			t.Helper()
			for _, column := range columns {
				execResource(t, f.other, `UPDATE loom_resources SET `+column+`=`+ahead+` WHERE outside=$1`, f.a.outside)
			}
		}

		t.Run("a stop to retry", func(t *testing.T) {
			f := newRunningFence(t, store)
			f.release(t)
			late(t, f, "retry_at", "first_stop_at")
			f.running(t)
			eventually(t, "the stop", func() bool { return f.now(t).status == ResourceReleased })
		})

		// A look holds the row for a moment, and may do so at each turn. So the
		// next turn is not a minute away.
		t.Run("a row that is locked", func(t *testing.T) {
			if store.DB == nil {
				t.Skip("SQLite has one writer")
			}
			f := newRunningFence(t, store)
			late(t, f, "retry_at", "observed_at")
			tx, err := f.other.db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(ctx)
			if _, err := tx.Exec(ctx, `SELECT 1 FROM loom_resources WHERE outside=$1 FOR UPDATE`, f.a.outside); err != nil {
				t.Fatal(err)
			}
			for _, locked := range []bool{true, false} {
				if skipped, err := f.other.boundResourceTimes(ctx); err != nil || skipped != locked {
					t.Fatalf("locked %t: skipped %t, %v", locked, skipped, err)
				}
				if waits := f.now(t).retryAt != nil; waits != locked {
					t.Fatalf("locked %t: put off %t", locked, waits)
				}
				if err := tx.Rollback(ctx); err != nil && locked {
					t.Fatal(err)
				}
			}
		})

		t.Run("every time is bounded", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			h.backend.stop = func(string) error { return errStop }
			h.says(ended)
			h.advance(LoopSoon)
			if h.one(h.Client, h.attempt("pod", 1)); h.attempt("pod", 1).retryAt == nil {
				t.Fatal("the stop did not fail")
			}
			window := h.ending().deadline.Sub(h.ending().startedAt)
			var claim resourceInstanceClaim
			if err := inResourceTx(t, h.Client, func(tx Tx) (err error) {
				claim, _, err = h.takeResourceInstance(ctx, tx, ResourceHandle{Key: h.attempt("pod", 1).key("Lease"), Ref: json.RawMessage(`7`)}, resourceCleanup, "sweep", 5*time.Minute)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			token := uuid.New()
			execResource(t, h.Client, `UPDATE loom_resources SET claim_id=$2, lease_until=clock_timestamp() + 60 * interval '1 second' WHERE outside=$1`, h.attempt("egress", 1).outside, token)

			// What is right is left alone.
			bound := func() {
				t.Helper()
				if skipped, err := h.boundResourceTimes(ctx); err != nil || skipped {
					t.Fatal(skipped, err)
				}
			}
			pod, egress, ending := h.attempt("pod", 1), h.attempt("egress", 1), h.ending()
			bound()
			if got := h.attempt("pod", 1); !got.retryAt.Equal(*pod.retryAt) || !h.attempt("egress", 1).leaseUntil.Equal(*egress.leaseUntil) || !h.ending().deadline.Equal(ending.deadline) {
				t.Fatalf("a proper time was changed: %+v", got)
			}

			// The step: every time is now an hour ahead.
			const hour = ` + 3600 * interval '1 second'`
			execResource(t, h.Client, `UPDATE loom_resources SET retry_at=retry_at`+hour+`, first_start_at=first_start_at`+hour+`,
				first_stop_at=first_stop_at`+hour+`, observed_at=observed_at`+hour+`, lease_until=lease_until`+hour+` WHERE aggregate_id=$1`, h.in.id)
			execResource(t, h.Client, `UPDATE loom_resource_endings SET started_at=started_at`+hour+`, deadline=deadline`+hour+` WHERE aggregate_id=$1`, h.in.id)
			execResource(t, h.Client, `UPDATE loom_loop_due SET next_look=next_look`+hour+` WHERE aggregate_id=$1`, h.in.id)
			execResource(t, h.Client, `UPDATE loom_resource_cleanups SET updated_at=updated_at`+hour+`, lease_until=lease_until`+hour+` WHERE backend_id=$1`, claim.backend)
			bound()
			now := h.schedule.Clock().Now()
			pod, egress, ending = h.attempt("pod", 1), h.attempt("egress", 1), h.ending()
			for what, at := range map[string]*time.Time{"first start": pod.firstStartAt, "first stop": pod.firstStopAt, "observation": pod.observedAt} {
				if at == nil || at.After(now) {
					t.Errorf("the %s is at %v, now %v", what, at, now)
				}
			}
			if pod.retryAt != nil {
				t.Errorf("retried at %v, now %v", pod.retryAt, now)
			}
			// The claim stays its holder's, for as long as any can last.
			if left := egress.leaseUntil.Sub(now); left != longestResourceLease() || egress.claimID == nil || *egress.claimID != token {
				t.Errorf("the claim has %s left", left)
			}
			if !ending.startedAt.Equal(now) || ending.deadline.Sub(now) != window {
				t.Errorf("the ending is from %v to %v, now %v", ending.startedAt, ending.deadline, now)
			}
			if due, _, err := h.LoopDue(ctx, h.in.aggregate, h.in.namespace, h.in.id); err != nil || due.NextLook.After(ending.deadline) {
				t.Errorf("looked at %v, %v", due.NextLook, err)
			}
			if n := countResource(t, h.Client, `SELECT count(*) FROM loom_resource_cleanups WHERE backend_id=$1 AND claim_id=$2
				AND lease_until > clock_timestamp() + 299 * interval '1 second' AND lease_until <= clock_timestamp() + 300 * interval '1 second'`, claim.backend, claim.id); n != 1 {
				t.Error("the sweep's claim has another length than it was given")
			}
		})

		t.Run("an abandoned claim", func(t *testing.T) {
			// Given back once the runner has ended, which reads it.
			lease := resourceLease
			t.Cleanup(func() { resourceLease = lease })
			resourceLease = 200 * time.Millisecond
			clock := faultschedule.NewClock(time.Now().UTC().Truncate(time.Microsecond))
			f := newFenceOn(t, store, openResourceTestOn(clock)).withStarted(t)
			f.release(t)
			f.claim(t, f.other) // by a controller that died
			late(t, f, "lease_until")
			f.running(t)
			// It gets all the time a claim can have, counted from the step: the
			// lease and 5s. The number is the test's own, not the code's.
			const longest = 5200 * time.Millisecond
			timerAdvance(t, clock, longest-time.Millisecond)
			if a := f.now(t); a.claimEpoch != 2 || a.claimID == nil {
				t.Fatalf("taken over too soon: %s", f.state(t))
			}
			timerAdvance(t, clock, LoopSoon)
			if a := f.now(t); a.status != ResourceReleased {
				t.Fatalf("not taken over: %s", f.state(t))
			}
		})

		t.Run("a holder that still works", func(t *testing.T) {
			// On a clock that stands still, what the runner does as it begins
			// is over before the answer comes.
			clock := faultschedule.NewClock(time.Now().UTC().Truncate(time.Microsecond))
			f := newFenceOn(t, store, openResourceTestOn(clock))
			execResource(t, f.other, `UPDATE loom_resources SET desired='release', status='released' WHERE outside<>$1`, f.a.outside)
			called, resume := make(chan struct{}), make(chan struct{})
			f.backend.onStart = func(ResourceKey) { close(called); <-resume }
			worked := make(chan error, 1)
			go func() {
				ok, err := f.other.advanceResource(ctx, f.a)
				if err == nil && !ok {
					err = errors.New("the answer was refused")
				}
				worked <- err
			}()
			<-called
			late(t, f, "lease_until")
			stop := f.running(t)
			if err := clock.Settle(); err != nil {
				t.Fatal(err)
			}
			// The lease of a minute and 5s, by the test's own number.
			if a := f.now(t); a.claimID == nil || a.claimEpoch != 1 || a.leaseUntil.Sub(clock.Now()) != 65*time.Second {
				t.Fatalf("epoch %d, %s left", a.claimEpoch, a.leaseUntil.Sub(clock.Now()))
			}
			close(resume)
			if err := <-worked; err != nil {
				t.Fatal(err)
			}
			stop()
			f.want(t, runningFence, "starts=1 creations=1 stops=0")
		})
	})
}
