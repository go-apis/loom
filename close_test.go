package loom

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// These tests run in real time, with a short poll: most of the runners they
// wait for tick on real tickers and not on Client.clock, and Close waits on the
// caller's own context. None of them sleeps to give something time to happen.
// What must not have happened yet is held at a closeGate, and Close is called
// with a context that has ended already: it answers what runs at that instant.

const closePoll = 10 * time.Millisecond

// closeGate holds whoever comes to it until it is opened, whatever becomes of
// their context.
type closeGate struct {
	entered, opened chan struct{}
	enter, open     sync.Once
	left            atomic.Bool // somebody went through
}

func newCloseGate(t *testing.T) *closeGate {
	g := &closeGate{entered: make(chan struct{}), opened: make(chan struct{})}
	t.Cleanup(g.release)
	return g
}

func (g *closeGate) wait()    { g.enter.Do(func() { close(g.entered) }); <-g.opened; g.left.Store(true) }
func (g *closeGate) release() { g.open.Do(func() { close(g.opened) }) }

func (g *closeGate) reached(t *testing.T, what string) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(30 * time.Second):
		t.Fatalf("%s was not reached", what)
	}
}

func endedContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

// closeRunning is what Close says still runs at this moment.
func closeRunning(t *testing.T, c *Client) []string {
	t.Helper()
	err := c.Close(endedContext())
	if err == nil {
		return nil
	}
	var still *CloseError
	if !errors.As(err, &still) || !errors.Is(err, context.Canceled) {
		t.Fatalf("Close answered %v", err)
	}
	for _, name := range still.Running {
		if !strings.Contains(err.Error(), name) {
			t.Fatalf("%q does not name %s", err, name)
		}
	}
	return still.Running
}

func closeConfig(store e2e.ResourceStore) Config {
	return Config{
		DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1, Bus: NewMemoryBus(),
		Logger: slog.New(slog.DiscardHandler),
		Registry: &Registry{
			Service: "Lease",
			Aggregates: []*AggregateDef{{
				Name: "Lease", NewState: func() AggregateState { return &intentState{} },
				Commands: []*CommandDef{{
					Name: "NoteLease", New: func() Command { return &intentCommand{} }, Emits: []string{"LeaseNoted"},
					Handle: func(context.Context, AggregateState, Command) ([]any, error) { return []any{&intentEvent{}}, nil },
				}},
			}},
			Events: []*EventDef{{Name: "LeaseNoted", SchemaVersion: 1, New: func() any { return &intentEvent{} }}},
		},
	}
}

func openCloseTest(t *testing.T, cfg Config) *Client {
	t.Helper()
	c := openResourceTest(t, cfg)
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

// startCloseTest starts c on a context that nobody cancels, so only Close ends
// it. The test fails for any goroutine of Start's that is left behind.
func startCloseTest(t *testing.T, c *Client) {
	t.Helper()
	var err error
	pprof.Do(context.Background(), goroutinesEnd(t), func(ctx context.Context) { err = c.Start(ctx, closePoll) })
	if err != nil {
		t.Fatal(err)
	}
}

func noteLease() Command {
	return &intentCommand{CommandBase: CommandBase{Namespace: "ns", AggregateID: uuid.New()}}
}

func closeEvents(t *testing.T, cfg Config) int {
	t.Helper()
	return countResource(t, openResourceTest(t, cfg), `SELECT count(*) FROM loom_events WHERE service='Lease'`)
}

func TestClientClose(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		note := func(t *testing.T, c *Client) {
			t.Helper()
			if err := c.Dispatch(t.Context(), noteLease()); err != nil {
				t.Fatal(err)
			}
		}
		// Each case has work of one kind blocked in code of the service's own,
		// which does not heed its context.
		for name, test := range map[string]struct {
			running string
			set     func(*testing.T, *Config, *closeGate)
			begin   func(*testing.T, *Client, *closeGate) // once started
			after   func(*testing.T, Config)
		}{
			"look": {running: "loops", begin: func(t *testing.T, c *Client, _ *closeGate) { note(t, c) },
				set: func(_ *testing.T, cfg *Config, g *closeGate) {
					cfg.Registry.Aggregates[0].Look = func(context.Context) ([]Command, error) { g.wait(); return nil, nil }
				}},
			"timer": {running: "timers"}, // Client.Every, below
			"reaction": {running: "process:react", begin: func(t *testing.T, c *Client, _ *closeGate) { note(t, c) },
				set: func(_ *testing.T, cfg *Config, g *closeGate) {
					cfg.Registry.Processes = []*ReactorDef{{Name: "react", Events: []string{"LeaseNoted"},
						React: func(context.Context, *Event) ([]Command, error) { g.wait(); return nil, nil }}}
				}},
			"command of a batch": {running: "batches",
				set: func(_ *testing.T, cfg *Config, g *closeGate) {
					cfg.Registry.Aggregates[0].Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) { g.wait(); return nil, nil }
				},
				begin: func(t *testing.T, c *Client, _ *closeGate) {
					if _, err := c.EnqueueBatch(t.Context(), "ns", []Command{noteLease()}); err != nil {
						t.Fatal(err)
					}
				}},
			"resource call": {running: "resource runner", begin: func(t *testing.T, c *Client, _ *closeGate) { note(t, c) },
				set: func(_ *testing.T, cfg *Config, g *closeGate) {
					driver := &fenceBackend{live: map[string]ResourceHandle{}, onStart: func(ResourceKey) { g.wait() }}
					held := resourceTestConfig(e2e.ResourceStore{}, driver)
					cfg.ResourceInstallationID, cfg.ResourceDrivers, cfg.ResourceRunner = held.ResourceInstallationID, held.ResourceDrivers, true
					cfg.Registry.Aggregates[0].Resources = held.Registry.Aggregates[0].Resources
					cfg.Registry.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return nil, holdPod("job")(ctx) }
				}},
			// A delivery is the transport's, so Close does not cancel it. What
			// its reaction decided is still dispatched, and is on record.
			"delivery": {running: "subscription:billed",
				set: func(_ *testing.T, cfg *Config, g *closeGate) {
					cfg.Registry.Events = append(cfg.Registry.Events, &EventDef{Name: "Paid", Service: "billing", SchemaVersion: 1, New: func() any { return &batchSummary{} }})
					cfg.Registry.Processes = []*ReactorDef{{Name: "billed", Events: []string{"Paid"},
						React: func(context.Context, *Event) ([]Command, error) { g.wait(); return []Command{noteLease()}, nil }}}
				},
				begin: func(t *testing.T, c *Client, _ *closeGate) {
					awaitBackground(t, t.Context(), "the first beat", c.newest)
					published := make(chan error, 1)
					go func() {
						published <- c.bus.Publish(context.Background(), &Envelope{Type: "Paid", Service: "billing", Namespace: "ns", AggregateType: "Bill",
							AggregateID: uuid.NewString(), Version: 1, GlobalSeq: 7, SchemaVersion: 1, At: time.Now().Format(time.RFC3339Nano), Data: []byte(`{}`)})
					}()
					t.Cleanup(func() {
						if err := <-published; err != nil {
							t.Errorf("the delivery failed: %v", err)
						}
					})
				},
				after: func(t *testing.T, cfg Config) {
					if n := closeEvents(t, cfg); n != 1 {
						t.Errorf("%d events of the delivery's command, want 1", n)
					}
				}},
			// So is a caller's own Dispatch that was under way.
			"dispatch": {running: "dispatch",
				set: func(_ *testing.T, cfg *Config, g *closeGate) {
					cfg.Registry.Aggregates[0].Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) {
						g.wait()
						return []any{&intentEvent{}}, nil
					}
				},
				begin: func(t *testing.T, c *Client, _ *closeGate) {
					done := make(chan error, 1)
					go func() { done <- c.Dispatch(context.Background(), noteLease()) }()
					t.Cleanup(func() {
						if err := <-done; err != nil {
							t.Errorf("the dispatch failed: %v", err)
						}
					})
				},
				after: func(t *testing.T, cfg Config) {
					if n := closeEvents(t, cfg); n != 1 {
						t.Errorf("%d events, want 1", n)
					}
				}},
		} {
			t.Run(name, func(t *testing.T) {
				cfg, g := closeConfig(store.Another(t)), newCloseGate(t)
				if test.set != nil {
					test.set(t, &cfg, g)
				}
				c := openCloseTest(t, cfg)
				if cfg.ResourceRunner {
					provisionResources(t, c)
				}
				if name == "timer" {
					if err := c.Every("tick", time.Hour, func(context.Context) error { g.wait(); return nil }); err != nil {
						t.Fatal(err)
					}
				}
				startCloseTest(t, c)
				if test.begin != nil {
					test.begin(t, c, g)
				}
				t.Cleanup(g.release) // before the cleanups of begin
				g.reached(t, name)
				if running := closeRunning(t, c); !slices.Contains(running, test.running) {
					t.Fatalf("Close waits for %v, want %s", running, test.running)
				}
				closed := make(chan error, 1)
				go func() {
					err := c.Close(context.Background())
					if !g.left.Load() {
						err = errors.Join(err, errors.New("Close returned before the work had ended"))
					}
					closed <- err
				}()
				if running := closeRunning(t, c); !slices.Contains(running, test.running) {
					t.Fatalf("Close waits for %v, want %s", running, test.running)
				}
				g.release()
				if err := <-closed; err != nil {
					t.Fatal(err)
				}
				if len(c.work.running) != 0 {
					t.Errorf("left running: %v", c.work.running)
				}
				if test.after != nil {
					test.after(t, cfg)
				}
			})
		}

		// Every runner is held at its next use of the store. Close must name
		// each, and nothing else once the others have ended.
		runners := func(name string, held map[string]string, set func(*Config)) {
			t.Run(name, func(t *testing.T) {
				cfg := closeConfig(store.Another(t))
				if store.DB == nil {
					delete(held, "listener")
				}
				r := cfg.Registry
				r.Aggregates[0].Look = func(context.Context) ([]Command, error) { return nil, nil }
				r.Aggregates[0].ArchiveDays = 1
				r.Processes = []*ReactorDef{{Name: "react", Events: []string{"LeaseNoted"}, React: func(context.Context, *Event) ([]Command, error) { return nil, nil }}}
				r.Projections = []*ProjectionDef{{Name: "notes", Entity: "Note", Events: []string{"LeaseNoted"},
					EntityID: func(e *Event) uuid.UUID { return e.AggregateID }, NewState: func() EntityState { return &intentState{} }}}
				cfg.OnRunnerLag = func(context.Context, RunnerLag) {}
				cfg.CheckpointEvery = closePoll
				if set != nil {
					set(&cfg)
				}
				c := openCloseTest(t, cfg)
				// Its loop runs for any series with @retain. No table is made.
				c.series["readings"] = &seriesSQL{def: &SeriesDef{Name: "readings", Table: "none", RetainDays: 1}}
				gates := map[string]*closeGate{}
				var want []string
				for running, f := range held {
					gates[f] = newCloseGate(t)
					want = append(want, running)
				}
				if held["process:react"] != "" && held["process lease"] == "" {
					want = append(want, "process lease") // which it keeps until that step has ended (drain)
				}
				slices.Sort(want)
				c.db = &heldStorage{c.db, gates}
				startCloseTest(t, c)
				for f, g := range gates {
					g.reached(t, f)
				}
				// A flush keeps the positions of the runners that are in no step. One
				// that begins a step meanwhile waits for it, and Close names it too.
				left := func() []string {
					return slices.DeleteFunc(closeRunning(t, c), func(running string) bool {
						return held["checkpoints"] != "" && (running == "projection:notes" || running == "process:react")
					})
				}
				deadline := time.Now().Add(20 * time.Second)
				for running := left(); !slices.Equal(running, want); running = left() {
					if time.Now().After(deadline) {
						t.Fatalf("Close waits for %v, want %v", running, want)
					}
					runtime.Gosched()
				}
				for _, g := range gates {
					g.release()
				}
				if err := c.Close(t.Context()); err != nil {
					t.Fatal(err)
				}
				for f, g := range gates {
					if !g.left.Load() {
						t.Errorf("Close returned before %s", f)
					}
				}
			})
		}
		runners("runners", map[string]string{
			"relay": "StartRelay", "timers": "startTimerRunner", "batches": "startBatchRunner", "loops": "startLoopRunner",
			"projection:notes": "projectionStep", "process:react": "processStep", "watchdog": "runWatchdog", "listener": "listenLoop",
			"log reader": "runReader", "retention": "runRetention", "series maintenance": "runSeriesMaintenance",
		}, nil)
		runners("election", map[string]string{"process lease": "runElection", "checkpoints": "runCheckpointFlusher"}, nil)
		if store.DB != nil { // SQLite has no other instance to tell
			runners("beat", map[string]string{"instance beat": "runInstances"}, func(cfg *Config) { cfg.Generation = 1 })
		}
	})
}

// heldStorage holds each call made from below one of the named methods of
// Client at that method's gate.
type heldStorage struct {
	Storage
	gates map[string]*closeGate
}

func (s *heldStorage) hold() {
	pcs := make([]uintptr, 64)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for {
		f, more := frames.Next()
		// A closure's name has those of all methods it was inlined into.
		for _, method := range strings.Split(f.Function, ".") {
			if g := s.gates[method]; g != nil {
				g.wait()
				return
			}
		}
		if !more {
			return
		}
	}
}

func (s *heldStorage) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.hold()
	return s.Storage.Query(ctx, sql, args...)
}

func (s *heldStorage) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.hold()
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *heldStorage) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.hold()
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *heldStorage) Begin(ctx context.Context) (Tx, error) {
	s.hold()
	return s.Storage.Begin(ctx)
}

func (s *heldStorage) Acquire(ctx context.Context) (Conn, error) {
	s.hold()
	return s.Storage.Acquire(ctx)
}

func TestClientCloseTimeout(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// closed checks what holds for a closed client, whatever came before.
		closed := func(t *testing.T, c *Client) {
			t.Helper()
			for _, ctx := range []context.Context{t.Context(), endedContext()} {
				if err := c.Close(ctx); err != nil {
					t.Errorf("a repeated Close: %v", err)
				}
			}
			if err := c.Dispatch(t.Context(), noteLease()); !errors.Is(err, ErrClosed) {
				t.Errorf("Dispatch after Close: %v", err)
			}
			// Nor may work that somehow outlived the client.
			if err := c.Dispatch(c.ownWork(t.Context()), noteLease()); !errors.Is(err, ErrClosed) {
				t.Errorf("Dispatch by its own work after Close: %v", err)
			}
			if err := c.Start(t.Context(), closePoll); !errors.Is(err, ErrClosed) {
				t.Errorf("Start after Close: %v", err)
			}
			c.StartRelay(t.Context(), closePoll)
			if len(c.work.running) != 0 {
				t.Errorf("runs after Close: %v", c.work.running)
			}
			if c.pool != nil {
				if err := c.pool.Ping(t.Context()); err != nil {
					t.Errorf("Close closed the caller's pool: %v", err)
				}
			} else if _, err := c.Head(t.Context()); !errors.Is(err, ErrClosed) {
				t.Errorf("a read of the closed database: %v", err)
			}
		}

		t.Run("a look hangs", func(t *testing.T) {
			cfg, g := closeConfig(store.Another(t)), newCloseGate(t)
			cfg.Registry.Aggregates[0].Look = func(context.Context) ([]Command, error) { g.wait(); return nil, nil }
			c := openCloseTest(t, cfg)
			startCloseTest(t, c)
			if err := c.Dispatch(t.Context(), noteLease()); err != nil {
				t.Fatal(err)
			}
			g.reached(t, "the look")
			short, cancel := context.WithTimeout(t.Context(), closePoll)
			defer cancel()
			var still *CloseError
			if err := c.Close(short); !errors.As(err, &still) || !errors.Is(err, context.DeadlineExceeded) || !slices.Contains(still.Running, "loops") {
				t.Fatalf("Close answered %v", err)
			}
			if err := c.Dispatch(t.Context(), noteLease()); !errors.Is(err, ErrClosed) {
				t.Errorf("Dispatch while closing: %v", err)
			}
			if _, err := c.Head(t.Context()); err != nil {
				t.Errorf("the store was not kept: %v", err)
			}
			// Several may wait at once, and all of them learn of the end.
			answers := make(chan error)
			for range 8 {
				go func() { answers <- c.Close(context.Background()) }()
			}
			g.release()
			for range 8 {
				if err := <-answers; err != nil {
					t.Errorf("Close at the same time as others: %v", err)
				}
			}
			closed(t, c)
		})

		t.Run("before Start", func(t *testing.T) {
			c := openCloseTest(t, closeConfig(store.Another(t)))
			if err := c.Close(endedContext()); err != nil { // nothing to wait for
				t.Fatal(err)
			}
			closed(t, c)
		})

		t.Run("after a failed Start", func(t *testing.T) {
			c := openResourceTest(t, closeConfig(store.Another(t))) // not migrated
			if err := c.Start(t.Context(), closePoll); err == nil || errors.Is(err, ErrClosed) {
				t.Fatalf("Start answered %v", err)
			}
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			closed(t, c)
		})

		t.Run("during Start", func(t *testing.T) {
			c, g := openCloseTest(t, closeConfig(store.Another(t))), newCloseGate(t)
			c.db = &heldStorage{c.db, map[string]*closeGate{"Start": g}}
			started := make(chan error, 1)
			go func() { started <- c.Start(context.Background(), closePoll) }()
			g.reached(t, "Start")
			if running := closeRunning(t, c); !slices.Equal(running, []string{"start"}) {
				t.Fatalf("Close waits for %v", running)
			}
			g.release()
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := <-started; !errors.Is(err, ErrClosed) {
				t.Errorf("Start answered %v", err)
			}
			closed(t, c)
		})

		t.Run("a relay of its own", func(t *testing.T) {
			c := openCloseTest(t, closeConfig(store.Another(t)))
			c.StartRelay(context.Background(), closePoll)
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			closed(t, c)
		})
	})
}

// lateStop has Close's cancellation of the client's work wait at a gate, as it
// can on a busy machine. Close itself goes on.
func lateStop(t *testing.T, c *Client) *closeGate {
	g, w := newCloseGate(t), &c.work
	w.mu.Lock()
	defer w.mu.Unlock()
	w.prepare()
	stop := w.stop
	w.stop = func() { go func() { g.wait(); stop() }() }
	return g
}

// A Start that Close finds under way answers ErrClosed, wherever it is and
// whenever the cancellation gets to it.
func TestStartReportsClose(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		start := func(t *testing.T, ctx context.Context, c *Client) <-chan error {
			started, labels := make(chan error, 1), goroutinesEnd(t)
			go pprof.Do(ctx, labels, func(ctx context.Context) { started <- c.Start(ctx, closePoll) })
			return started
		}
		// waits checks that Close waits for what a Start that lost has launched.
		waits := func(t *testing.T, c *Client) {
			t.Helper()
			if running := closeRunning(t, c); !slices.Contains(running, "log reader") || slices.Contains(running, "start") {
				t.Errorf("Close waits for %v", running)
			}
		}
		ended := func(t *testing.T, c *Client) {
			t.Helper()
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(c.work.running) != 0 {
				t.Errorf("left running: %v", c.work.running)
			}
		}

		t.Run("the cancellation comes after Start", func(t *testing.T) {
			c, g := openCloseTest(t, closeConfig(store.Another(t))), newCloseGate(t)
			c.db = &heldStorage{c.db, map[string]*closeGate{"Start": g}}
			late := lateStop(t, c)
			started := start(t, context.Background(), c)
			g.reached(t, "Start")
			if running := closeRunning(t, c); !slices.Equal(running, []string{"start"}) {
				t.Fatalf("Close waits for %v", running)
			}
			g.release()
			if err := <-started; !errors.Is(err, ErrClosed) {
				t.Errorf("Start answered %v", err)
			}
			waits(t, c)
			late.release()
			ended(t, c)
		})

		// Start is held where it has launched the first of its work, and looks
		// at its context no more.
		t.Run("Close comes after the last look", func(t *testing.T) {
			c, g := openCloseTest(t, closeConfig(store.Another(t))), newCloseGate(t)
			c.db = &heldStorage{c.db, map[string]*closeGate{"StartRelay": g}}
			c.fan.mu.Lock()
			unlock := sync.OnceFunc(c.fan.mu.Unlock)
			t.Cleanup(unlock)
			started := start(t, context.Background(), c)
			g.reached(t, "the relay")
			if running := closeRunning(t, c); !slices.Contains(running, "start") {
				t.Fatalf("Close waits for %v", running)
			}
			unlock()
			if err := <-started; !errors.Is(err, ErrClosed) {
				t.Errorf("Start answered %v", err)
			}
			if running := closeRunning(t, c); !slices.Contains(running, "relay") {
				t.Errorf("Close waits for %v", running)
			}
			g.release()
			ended(t, c)
		})

		t.Run("its context is canceled as well", func(t *testing.T) {
			c, g := openCloseTest(t, closeConfig(store.Another(t))), newCloseGate(t)
			c.db = &heldStorage{c.db, map[string]*closeGate{"Start": g}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			started := start(t, ctx, c)
			g.reached(t, "Start")
			cancel()
			closeRunning(t, c)
			g.release()
			if err := <-started; !errors.Is(err, ErrClosed) || !errors.Is(err, context.Canceled) {
				t.Errorf("Start answered %v", err)
			}
			ended(t, c)
		})

		t.Run("Start had returned", func(t *testing.T) {
			c := openCloseTest(t, closeConfig(store.Another(t)))
			late := lateStop(t, c)
			if err := <-start(t, context.Background(), c); err != nil {
				t.Fatalf("Start answered %v", err)
			}
			waits(t, c)
			late.release()
			ended(t, c)
		})
	})
}

// mainFileEvents counts the events in a copy of the main database file alone.
// It answers -1 if that cannot be read.
func mainFileEvents(t *testing.T, path string) (n int) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	alone := filepath.Join(t.TempDir(), "copy.db")
	if err := os.WriteFile(alone, raw, 0600); err != nil {
		t.Fatal(err)
	}
	db, err := openSQLite("file:" + alone + "?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.QueryRow(`SELECT count(*) FROM loom_events`).Scan(&n); err != nil {
		return -1
	}
	return n
}

func TestClientCloseFoldsTheSQLiteLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loom.db")
	c := openCloseTest(t, closeConfig(e2e.ResourceStore{SQLitePath: path}))
	startCloseTest(t, c)
	const events = 3
	for range events {
		if err := c.Dispatch(t.Context(), noteLease()); err != nil {
			t.Fatal(err)
		}
	}
	if n := mainFileEvents(t, path); n == events {
		t.Fatal("the main file has every event before Close, so this shows nothing")
	}
	// A read under way would keep its connection, and with it the log.
	rows, err := c.db.Query(t.Context(), `SELECT global_seq FROM loom_events`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	deadline := time.Now().Add(20 * time.Second)
	for running := closeRunning(t, c); !slices.Equal(running, []string{"store queries"}); running = closeRunning(t, c) {
		if time.Now().After(deadline) {
			t.Fatalf("Close waits for %v", running)
		}
		runtime.Gosched()
	}
	rows.Close()
	if err := c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := mainFileEvents(t, path); n != events {
		t.Errorf("the main file alone has %d events, want %d", n, events)
	}
	if _, err := os.Stat(path + "-wal"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the write-ahead log is still there: %v", err)
	}
}

func TestClientCloseGivesUpTheControllerLock(t *testing.T) {
	setup := func(t *testing.T) (c *Client, g *closeGate, second func() error) {
		cfg := closeConfig(e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")})
		held := resourceTestConfig(e2e.ResourceStore{}, &fenceBackend{inventoryTestDriver: inventoryTestDriver{local: true}, live: map[string]ResourceHandle{}})
		cfg.ResourceInstallationID, cfg.ResourceDrivers = held.ResourceInstallationID, held.ResourceDrivers
		cfg.ResourceRunner, cfg.ResourceStateDir = true, filepath.Join(t.TempDir(), "state")
		cfg.Registry.Aggregates[0].Resources = held.Registry.Aggregates[0].Resources
		cfg.Registry.Aggregates[0].Look = func(context.Context) ([]Command, error) { return nil, nil }
		c, g = openResourceTest(t, cfg), newCloseGate(t)
		provisionResources(t, c)
		if err := c.Every("tick", time.Hour, func(context.Context) error { g.wait(); return nil }); err != nil {
			t.Fatal(err)
		}
		return c, g, func() error {
			next := openResourceTest(t, cfg)
			err := next.Start(t.Context(), closePoll)
			return errors.Join(err, next.Close(context.Background()))
		}
	}

	t.Run("closed", func(t *testing.T) {
		c, g, second := setup(t)
		startCloseTest(t, c)
		g.reached(t, "the timer")
		// Its loops and driver calls end, which is when a canceled client gives
		// the lock up. The timer goes on, so this one keeps it.
		deadline := time.Now().Add(20 * time.Second)
		for running := closeRunning(t, c); !slices.Equal(running, []string{"timers"}); running = closeRunning(t, c) {
			if time.Now().After(deadline) {
				t.Fatalf("Close waits for %v", running)
			}
			runtime.Gosched()
		}
		if err := second(); !errors.Is(err, errResourceControllerBusy) {
			t.Fatalf("a second controller while a timer runs: %v", err)
		}
		// The lock outlasts the last use of the database.
		conn, err := c.db.Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		g.release()
		for running := closeRunning(t, c); !slices.Equal(running, []string{"store queries"}); running = closeRunning(t, c) {
			if time.Now().After(deadline) {
				t.Fatalf("Close waits for %v", running)
			}
			runtime.Gosched()
		}
		if err := second(); !errors.Is(err, errResourceControllerBusy) {
			t.Fatalf("a second controller while the store is open: %v", err)
		}
		conn.Release()
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if n := c.sqlite.Stats().OpenConnections; n != 0 {
			t.Errorf("%d connections are open", n)
		}
		if err := second(); err != nil {
			t.Fatalf("a second controller after Close: %v", err)
		}
	})

	// A Start that Close overtook has launched its work, so the lock is Close's
	// to give up, not Start's.
	t.Run("closed during Start", func(t *testing.T) {
		c, g, second := setup(t)
		held := newCloseGate(t)
		c.db = &heldStorage{c.db, map[string]*closeGate{"Start": held}}
		late := lateStop(t, c)
		started := make(chan error, 1)
		go func() { started <- c.Start(context.Background(), closePoll) }()
		held.reached(t, "Start")
		closeRunning(t, c)
		held.release()
		if err := <-started; !errors.Is(err, ErrClosed) {
			t.Errorf("Start answered %v", err)
		}
		g.reached(t, "the timer")
		if err := second(); !errors.Is(err, errResourceControllerBusy) {
			t.Errorf("a second controller while a timer runs: %v", err)
		}
		late.release()
		g.release()
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := second(); err != nil {
			t.Fatalf("a second controller after Close: %v", err)
		}
	})

	// A service that only cancels its context behaves as it always did: the
	// lock goes with the loops and driver calls, and the database stays open.
	t.Run("canceled", func(t *testing.T) {
		c, g, second := setup(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		if err := c.Start(ctx, closePoll); err != nil {
			t.Fatal(err)
		}
		g.reached(t, "the timer")
		cancel()
		deadline := time.Now().Add(20 * time.Second)
		for err := second(); err != nil; err = second() {
			if !errors.Is(err, errResourceControllerBusy) || time.Now().After(deadline) {
				t.Fatalf("a second controller after the cancellation: %v", err)
			}
		}
		if err := c.Dispatch(t.Context(), noteLease()); err != nil {
			t.Errorf("Dispatch after the cancellation: %v", err)
		}
		// It can still be closed.
		g.release()
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}
