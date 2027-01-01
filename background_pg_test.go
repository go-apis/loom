package loom

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func backgroundClient(t *testing.T, pool *pgxpool.Pool, reg *Registry, bus Bus) *Client {
	t.Helper()
	c, err := New(Config{DB: pool, Registry: reg, Bus: bus, Generation: -1,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func awaitBackground(t *testing.T, ctx context.Context, what string, f func() bool) {
	t.Helper()
	for ctx.Err() == nil {
		if f() {
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Fatalf("waiting for %s: %v", what, ctx.Err())
}

func TestListenerRefreshesOnConnectAndDiscardsSessionOnCancel(t *testing.T) {
	pool := checkpointPG(t, nil)
	cfg := pool.Config()
	cfg.MaxConns = 1
	cfg.MinConns = 0
	listener, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	c := backgroundClient(t, listener, &Registry{Service: "listen_cleanup"}, nil)
	c.deks["ns/id"] = &dataKey{dek: []byte("stale plaintext key")}
	c.keyHomes["ns/id"] = "old-home"
	c.fan.ingest([]*Event{fanEvent(1, "T")})
	c.beatNudge = make(chan struct{}, 1)
	wake, unwatch := c.Watch()
	defer unwatch()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.listenOnce(ctx, "loom_listen_cleanup") }()
	select {
	case <-wake:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	c.dekMu.Lock()
	stale := len(c.deks) != 0 || len(c.keyHomes) != 0
	c.dekMu.Unlock()
	if stale {
		t.Error("subscription refresh retained potentially stale data keys")
	}
	if _, covered := c.fan.tail(0, 10); covered {
		t.Error("subscription refresh retained decrypted log tail")
	}
	if len(c.beatNudge) != 1 {
		t.Error("subscription refresh did not recheck generations")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("listen error=%v", err)
	}
	// MaxConns=1 guarantees this would be the same session if it were
	// released without cleanup. Requests must not inherit its LISTEN state.
	check, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	var listening int
	if err := listener.QueryRow(check, `SELECT count(*) FROM pg_listening_channels()`).Scan(&listening); err != nil {
		t.Fatal(err)
	}
	if listening != 0 {
		t.Fatalf("request session still listens on %d channels", listening)
	}
}

func TestListenerReconnectRefreshesMissedNotifications(t *testing.T) {
	pool := checkpointPG(t, nil)
	cfg := pool.Config()
	cfg.MaxConns = 1
	cfg.MinConns = 0
	// Its own name: pg_stat_activity shows every session of the server, and
	// another run's listener must not be the one ended below.
	name := "loom-reconnect-" + uuid.NewString()
	cfg.ConnConfig.RuntimeParams["application_name"] = name
	listener, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	c := backgroundClient(t, listener, &Registry{Service: "reconnect"}, nil)
	wake, unwatch := c.Watch()
	defer unwatch()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); c.listenLoop(ctx) }()
	defer func() { cancel(); <-done }()
	select {
	case <-wake:
	case <-ctx.Done():
		t.Fatal("initial LISTEN: ", ctx.Err())
	}
	var pid int32
	if err := pool.QueryRow(ctx, `SELECT pid FROM pg_stat_activity WHERE application_name=$1`, name).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `SELECT pg_terminate_backend($1)`, pid); err != nil {
		t.Fatal(err)
	}
	// Wait until the old session is gone; the reconnect delay leaves a gap
	// in which Postgres cannot retain a NOTIFY for this listener.
	awaitBackground(t, ctx, "listener disconnect", func() bool { return listener.Stat().AcquiredConns() == 0 })
	c.dekMu.Lock()
	c.deks["ns/id"] = &dataKey{dek: []byte("key shredded while disconnected")}
	c.keyHomes["ns/id"] = "stale-home"
	c.dekMu.Unlock()
	c.fan.ingest([]*Event{fanEvent(1, "T")})
	if _, err := pool.Exec(ctx, `SELECT pg_notify('loom_reconnect', 'shred:ns:id')`); err != nil {
		t.Fatal(err)
	}
	// No subsequent event is required: reconnect itself refreshes all data.
	select {
	case <-wake:
	case <-ctx.Done():
		t.Fatal("reconnect never refreshed Watch: ", ctx.Err())
	}
	c.dekMu.Lock()
	stale := len(c.deks) != 0 || len(c.keyHomes) != 0
	c.dekMu.Unlock()
	if stale {
		t.Error("missed shred/alias notification survived reconnect")
	}
	if _, covered := c.fan.tail(0, 10); covered {
		t.Error("old plaintext tail survived reconnect")
	}
	// The replacement subscription also receives ordinary remote writes.
	if _, err := pool.Exec(ctx, `SELECT pg_notify('loom_reconnect', '')`); err != nil {
		t.Fatal(err)
	}
	select {
	case <-wake:
	case <-ctx.Done():
		t.Fatal("replacement LISTEN not delivering: ", ctx.Err())
	}
}

func TestStartFailureLaunchesNoWorkersAndCanRetry(t *testing.T) {
	trace := &statementCounter{}
	pool := checkpointPG(t, trace)
	c := backgroundClient(t, pool, &Registry{Service: "startup"}, nil)
	// No migration: the head read fails. Before the fix, relay, timers,
	// batches and LISTEN had all been launched by this point.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Start(ctx, time.Hour); err == nil {
		t.Fatal("Start without schema succeeded")
	}
	time.Sleep(50 * time.Millisecond)
	for _, sql := range trace.take() {
		// Start itself asks once whether the store has resources, and which
		// deliveries are under way.
		if !strings.Contains(strings.ToLower(sql), "max(global_seq)") && sql != `SELECT to_regclass('loom_resources') IS NOT NULL` &&
			!strings.HasPrefix(sql, `SELECT process, event_key FROM loom_delivery_versions`) {
			t.Errorf("worker ran despite startup failure: %s", sql)
		}
	}
	if c.started.Load() {
		t.Error("failed start remained marked started")
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(ctx, time.Hour); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if err := c.Start(ctx, time.Hour); !errors.Is(err, ErrStarted) {
		t.Fatalf("duplicate start: %v", err)
	}
}

type startupBus struct {
	calls    int
	lifetime context.Context
	handler  func(context.Context, *Envelope) error
	err      error
}

func (*startupBus) Publish(context.Context, *Envelope) error { return nil }
func (b *startupBus) Subscribe(ctx context.Context, _ string, h func(context.Context, *Envelope) error) error {
	b.calls++
	if b.calls == 2 {
		return b.err
	}
	b.lifetime, b.handler = ctx, h
	return nil
}

func TestStartCancelsPartiallyRegisteredSubscriptions(t *testing.T) {
	pool := checkpointPG(t, nil)
	reg := &Registry{Service: "startup_bus", Events: []*EventDef{{Name: "Remote", Service: "other"}},
		Processes: []*ReactorDef{{Name: "first", Events: []string{"Remote"}}, {Name: "second", Events: []string{"Remote"}}}}
	bus := &startupBus{err: errors.New("subscribe failed")}
	c := backgroundClient(t, pool, reg, bus)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(ctx, time.Hour); !errors.Is(err, bus.err) {
		t.Fatalf("Start=%v", err)
	}
	if bus.lifetime.Err() == nil {
		t.Error("partial subscription lifetime was not cancelled")
	}
	if err := bus.handler(ctx, &Envelope{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("orphan handler accepted delivery: %v", err)
	}
	if len(c.positions) != 0 || len(c.fan.runners) != 0 {
		t.Error("local workers registered on failed start")
	}
}

func TestStartConcurrentCallsOnlyLaunchOnce(t *testing.T) {
	pool := checkpointPG(t, nil)
	c := backgroundClient(t, pool, &Registry{Service: "start_once"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	results := make(chan error, 10)
	for range 10 {
		wg.Go(func() { results <- c.Start(ctx, time.Hour) })
	}
	wg.Wait()
	close(results)
	successes := 0
	for err := range results {
		if err == nil {
			successes++
		} else if !errors.Is(err, ErrStarted) {
			t.Fatal(err)
		}
	}
	if successes != 1 {
		t.Fatalf("started %d worker sets", successes)
	}
}

func TestNotifierGoesIdleAndCanRunAgain(t *testing.T) {
	pool := checkpointPG(t, nil)
	c := backgroundClient(t, pool, &Registry{Service: "notify_idle"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for range 3 {
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() { c.notifyLog() })
		}
		wg.Wait()
		awaitBackground(t, ctx, "notifier quiescence", func() bool {
			c.notifyMu.Lock()
			defer c.notifyMu.Unlock()
			return !c.notifying && !c.notifyPending
		})
	}
	// A client that never Start'ed must not retain an idle notifier after
	// the pool closes (the old once-started goroutine waited forever).
	pool.Close()
	c.notifyLog()
	awaitBackground(t, ctx, "closed-pool notifier exit", func() bool {
		c.notifyMu.Lock()
		defer c.notifyMu.Unlock()
		return !c.notifying
	})
}

func TestFailedFirstInstanceBeatDoesNotEnableWork(t *testing.T) {
	pool := checkpointPG(t, nil)
	c := backgroundClient(t, pool, &Registry{Service: "first_beat"}, nil)
	c.gen = generation{n: 10}
	rw := c.fan.register("projection:beat-recovery", nil)
	ready := make(chan struct{})
	c.setBeatReady(ready)
	c.beatNudge = make(chan struct{}, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); c.runInstances(ctx, 100*time.Millisecond, ready) }()
	defer func() { cancel(); <-done }()
	// No schema yet: the first beat fails, but the worker barrier is closed.
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if c.newest() {
		t.Fatal("failed first generation check enabled work")
	}
	// Consume the guaranteed startup wake, including when it arrives after
	// ready closes. A non-blocking drain could mistake it for recovery.
	select {
	case <-rw.ch:
	case <-ctx.Done():
		t.Fatal("no startup wake")
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	awaitBackground(t, ctx, "successful generation refresh", c.newest)
	select {
	case <-rw.ch:
	case <-ctx.Done():
		t.Fatal("recovery left an idle runner asleep")
	}
}

func TestForeignReactionCanCheckpointDuringShutdownDrain(t *testing.T) {
	pool := checkpointPG(t, nil)
	bus := &startupBus{}
	reg := &Registry{Service: "foreign_drain", Events: []*EventDef{{Name: "Remote", Service: "other", SchemaVersion: 1, New: func() any { return &spreadPayload{} }}}}
	c := backgroundClient(t, pool, reg, bus)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	life, stop := context.WithCancel(ctx)
	defer stop()
	entered, finish := make(chan struct{}), make(chan struct{})
	p := &ReactorDef{Name: "react", Events: []string{"Remote"}, React: func(ctx context.Context, _ *Event) ([]Command, error) {
		close(entered)
		select {
		case <-finish:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	if err := c.subscribeForeign(life, p, []string{"Remote"}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- bus.handler(ctx, &Envelope{Service: "other", Type: "Remote", SchemaVersion: 1, GlobalSeq: 1, Data: []byte(`{"n":1}`)})
	}()
	<-entered
	stop()
	time.Sleep(20 * time.Millisecond)
	close(finish)
	if err := <-done; err != nil {
		t.Fatalf("in-flight foreign reaction failed on shutdown: %v", err)
	}
	ok, err := c.alreadyProcessed(ctx, p.Name, "other:1")
	if err != nil || !ok {
		t.Fatalf("completed reaction not deduplicated: %v %v", ok, err)
	}
}

func TestFailedSubscriptionStartupDoesNotDisableStandaloneWork(t *testing.T) {
	pool := checkpointPG(t, nil)
	reg := &Registry{Service: "failed_barrier", Events: []*EventDef{{Name: "Remote", Service: "other"}}, Processes: []*ReactorDef{{Name: "first", Events: []string{"Remote"}}, {Name: "second", Events: []string{"Remote"}}}}
	bus := &startupBus{err: errors.New("subscribe failed")}
	c := backgroundClient(t, pool, reg, bus)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(ctx, time.Hour); !errors.Is(err, bus.err) {
		t.Fatalf("Start=%v", err)
	}
	if !c.newest() {
		t.Fatal("failed Start left standalone relay work behind an unopened barrier")
	}
	// A second attempt must create a usable barrier, not close an old one twice.
	bus.calls = 0
	bus.err = nil
	if err := c.Start(ctx, time.Hour); err != nil {
		t.Fatalf("retry=%v", err)
	}
}

type waitingStartupBus struct{ entered, release chan struct{} }

func (*waitingStartupBus) Publish(context.Context, *Envelope) error { return nil }
func (b *waitingStartupBus) Subscribe(context.Context, string, func(context.Context, *Envelope) error) error {
	close(b.entered)
	<-b.release
	return nil
}
func TestStatusAndStartCanRunConcurrently(t *testing.T) {
	pool := checkpointPG(t, nil)
	bus := &waitingStartupBus{entered: make(chan struct{}), release: make(chan struct{})}
	reg := &Registry{Service: "status_start", Events: []*EventDef{{Name: "Remote", Service: "other"}}, Processes: []*ReactorDef{{Name: "react", Events: []string{"Remote"}}}}
	c := backgroundClient(t, pool, reg, bus)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- c.Start(ctx, time.Hour) }()
	<-bus.entered
	st, err := c.Status(ctx)
	if err != nil {
		t.Error(err)
	} else if st.HereNewest {
		t.Error("Status reports work enabled while Start is still initializing")
	}
	var readers sync.WaitGroup
	for range 10 {
		readers.Go(func() {
			for range 10000 {
				c.newest()
				c.generationStale()
			}
		})
	}
	close(bus.release)
	readers.Wait()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
