package e2e_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/loomtest"
)

// resourceBackend is a FakeDriver that logs the calls made to it and can
// interfere with a Start. It outlives the controllers that use it.
type resourceBackend struct {
	*loomtest.FakeDriver
	clock *faultschedule.Clock // the controllers' clock, nil for real time

	mu     sync.Mutex
	wedged map[string]bool // outside names
	calls  []string
	keys   []loom.ResourceKey // of each Start, in order
	twice  []string           // outside names that a Start created again
	// start stands in for the fake's Start when set. try counts from 1.
	start func(ctx context.Context, try int, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error)
	// watch stands in for the fake's Watch when set. try counts from 1.
	watch   func(ctx context.Context, try int, scope loom.ResourceScope) (<-chan loom.ResourceHandle, error)
	watches int
	// stop runs before the fake's Stop when set. Its error is the Stop's.
	stop func(ctx context.Context, h loom.ResourceHandle) error
}

func (b *resourceBackend) called(call string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = append(b.calls, call)
}

func (b *resourceBackend) log() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Join(b.calls, " ")
}

// blocks says that the driver call of ctx waits for the test, so time passes
// meanwhile. Call the answer when it goes on. With heeds the call's own
// deadline ends it as well.
func (b *resourceBackend) blocks(ctx context.Context, heeds bool) (resume func()) {
	if b.clock == nil {
		return func() {}
	}
	return b.clock.Park(ctx, heeds)
}

func (b *resourceBackend) Wedge(outside string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.wedged == nil {
		b.wedged = map[string]bool{}
	}
	b.wedged[outside] = true
	b.FakeDriver.Wedge(outside)
}

func (b *resourceBackend) Unwedge(outside string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.wedged, outside)
	b.FakeDriver.Unwedge(outside)
}

// entering is blocks for a call that a wedge holds up, if one does.
func (b *resourceBackend) entering(ctx context.Context, outside string) (resume func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.wedged[outside] {
		return func() {}
	}
	return b.blocks(ctx, true)
}

func (b *resourceBackend) key(t *testing.T) loom.ResourceKey {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.keys) == 0 {
		t.Fatal("nothing was started")
	}
	for _, k := range b.keys {
		if k != b.keys[0] {
			t.Fatalf("started under two keys: %+v", b.keys)
		}
	}
	return b.keys[0]
}

// starts counts the calls, including those the fake never saw.
func (b *resourceBackend) starts() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.keys)
}

// want checks the Start calls and, apart from them, the actual creations.
func (b *resourceBackend) want(t *testing.T, starts, creations int) {
	t.Helper()
	got := b.Counts(b.key(t))
	if n := b.starts(); n != starts || got.Creations != creations || got.Stops != 0 {
		t.Fatalf("%d starts and %+v, want %d starts, %d creations and no stop; calls: %s", n, got, starts, creations, b.log())
	}
}

func (b *resourceBackend) Start(ctx context.Context, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
	b.called("start")
	b.mu.Lock()
	b.keys = append(b.keys, key)
	try, start := len(b.keys), b.start
	b.mu.Unlock()
	defer func() {
		if b.Counts(key).Creations > 1 {
			b.mu.Lock()
			defer b.mu.Unlock()
			b.twice = append(b.twice, key.Name)
		}
	}()
	if start != nil {
		return start(ctx, try, key, spec)
	}
	return b.FakeDriver.Start(ctx, key, spec)
}

// once fails the test if a Start created an attempt's instance again, which
// no test here allows.
func (b *resourceBackend) once(t *testing.T) {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.twice) > 0 {
		t.Fatalf("double creation of %v; calls: %s", b.twice, strings.Join(b.calls, " "))
	}
}

func (b *resourceBackend) Find(ctx context.Context, key loom.ResourceKey) (loom.ResourceHandle, bool, error) {
	b.called("find")
	return b.FakeDriver.Find(ctx, key)
}

func (b *resourceBackend) Alive(ctx context.Context, h loom.ResourceHandle) (loom.ResourceStatus, error) {
	b.called("alive")
	defer b.entering(ctx, h.Key.Name)()
	return b.FakeDriver.Alive(ctx, h)
}

func (b *resourceBackend) Stop(ctx context.Context, h loom.ResourceHandle) error {
	b.called("stop")
	b.mu.Lock()
	stop := b.stop
	b.mu.Unlock()
	if stop != nil {
		if err := stop(ctx, h); err != nil {
			return err
		}
	}
	defer b.entering(ctx, h.Key.Name)()
	return b.FakeDriver.Stop(ctx, h)
}

func (b *resourceBackend) Watch(ctx context.Context, scope loom.ResourceScope) (<-chan loom.ResourceHandle, error) {
	b.mu.Lock()
	b.watches++
	try, watch := b.watches, b.watch
	b.mu.Unlock()
	if watch != nil {
		return watch(ctx, try, scope)
	}
	return b.FakeDriver.Watch(ctx, scope)
}

type leaseState struct{}

func (*leaseState) Fold(string, any) error { return nil }

type takeLease struct{ loom.CommandBase }

func (*takeLease) LoomCommand() string { return "TakeLease" }

type leaseTaken struct{}

func (*leaseTaken) LoomEvent() string { return "LeaseTaken" }

// heldLease is a service with one lease, whose loop holds a pod.
type heldLease struct {
	clock   *faultschedule.Clock // nil for real time
	store   e2e.ResourceStore
	service string
	timeout time.Duration
	backend *resourceBackend
	base    loom.CommandBase
	fresh   time.Duration        // Config.ResourceFreshness
	extend  func(*loom.Registry) // changes the registry before it is used
	stop    time.Duration        // stop_timeout, a second if zero
	fails   int                  // Config.LoopFailureLimit
	cleanup bool                 // Config.ResourceSweepCleanup
	grace   time.Duration        // Config.ResourceOrphanGrace
	retain  time.Duration        // Config.Retention
	refs    []string             // Config.ResourceSecretRefs
	driver  loom.ResourceDriver  // stands in front of the backend when set
	logs    io.Writer            // gets the client's log when set
	config  func(*loom.Config)   // changes the configuration last

	replicas int // how many clients replicate has started

	watched  bool          // the client sees that the backend can be watched
	again    time.Duration // until the next look; 0 waits for LoopEvery or a wake-up
	patience time.Duration // how long until waits, on the lease's clock

	mu    sync.Mutex
	look  func(context.Context) error
	looks int
	told  loom.Looking
	notes []loom.ResourceNote // delivered to a successful look
}

var heldInstallation = uuid.MustParse("6f0f3f0e-6f0a-4b57-9d5e-0a4f9c2f5b11")

// newHeldLease is a lease whose controllers and store run on a simulated
// clock. It moves only in until and pass, and what waits on them.
func newHeldLease(t *testing.T, store e2e.ResourceStore, timeout time.Duration, replaySafe bool) *heldLease {
	h := newRealTimeLease(t, store, timeout, replaySafe)
	// Ahead of real time, so that no code reading the real clock takes one of
	// its deadlines for past, and a mix of the two clocks shows.
	h.clock = faultschedule.NewClock(time.Now().UTC().Truncate(time.Microsecond).Add(time.Hour))
	h.backend.clock = h.clock
	return h
}

// newRealTimeLease is a lease on real time and the store's own clock. Only
// TestAWatchedExitWakesTheLoop and TestResourcesOnRealTime use it.
func newRealTimeLease(t *testing.T, store e2e.ResourceStore, timeout time.Duration, replaySafe bool) *heldLease {
	service := "lease-" + uuid.NewString()[:8] // cases share a store
	return &heldLease{
		store: store, service: service, timeout: timeout,
		backend: &resourceBackend{FakeDriver: loomtest.NewFakeDriver(loomtest.FakeDriverConfig{
			ReplaySafe: replaySafe,
			Scope:      loom.ResourceScope{InstallationID: heldInstallation.String(), Service: service, Driver: "fake"},
		})},
		base: loom.CommandBase{Namespace: "ns", AggregateID: uuid.New()},
		// Long enough that looks cause no probes, unless a test wants them.
		fresh: time.Hour, again: 200 * time.Millisecond, patience: 40 * time.Second,
		look: holdPod,
	}
}

// apart lets a case run beside the others, on a store of its own: it mostly
// waits.
func apart(t *testing.T, store e2e.ResourceStore) e2e.ResourceStore {
	t.Helper()
	t.Parallel()
	return store.Own(t)
}

func holdPod(ctx context.Context) error {
	return loom.Hold(ctx, "pod", loomtest.FakeResourceSpec{Template: "job"})
}

func (h *heldLease) say(look func(context.Context) error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.look = look
}

func (h *heldLease) client(t *testing.T, runner bool) *loom.Client {
	t.Helper()
	aggregate := &loom.AggregateDef{
		Name: "Lease", NewState: func() loom.AggregateState { return &leaseState{} },
		Resources: []loom.ResourceDef{{Name: "pod", Driver: "fake", StartTimeout: h.timeout, StopTimeout: cmp.Or(h.stop, time.Second)}},
		Look: func(ctx context.Context) ([]loom.Command, error) {
			h.mu.Lock()
			look := h.look
			h.mu.Unlock()
			err := look(ctx)
			h.mu.Lock()
			defer h.mu.Unlock()
			h.looks++
			h.told = loom.LookingAt(ctx)
			if err == nil {
				h.notes = append(h.notes, h.told.ResourceNotes...)
				if h.again > 0 {
					loom.LookAgain(ctx, h.again)
				}
			}
			return nil, err
		},
		Commands: []*loom.CommandDef{{
			Name: "TakeLease", New: func() loom.Command { return &takeLease{} }, Emits: []string{"LeaseTaken"},
			Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) {
				return []any{&leaseTaken{}}, nil
			},
		}},
	}
	registry := &loom.Registry{
		Service: h.service, Aggregates: []*loom.AggregateDef{aggregate},
		Events: []*loom.EventDef{{Name: "LeaseTaken", SchemaVersion: 1, New: func() any { return &leaseTaken{} }}},
	}
	if h.extend != nil {
		h.extend(registry)
	}
	var driver loom.ResourceDriver = h.backend
	if !h.watched {
		driver = struct{ loom.ResourceDriver }{h.backend}
	}
	if h.driver != nil {
		driver = h.driver
	}
	logs := io.Discard
	if h.logs != nil {
		logs = h.logs
	}
	cfg := loom.Config{
		Registry: registry,
		DB:       h.store.DB, SQLitePath: h.store.SQLitePath, Generation: -1,
		Logger:                 slog.New(slog.NewTextHandler(logs, nil)),
		ResourceDrivers:        map[string]loom.ResourceDriver{"fake": driver},
		ResourceInstallationID: heldInstallation,
		ResourceRunner:         runner,
		ResourceFreshness:      h.fresh,
		LoopFailureLimit:       h.fails,
		ResourceSweepCleanup:   h.cleanup,
		ResourceOrphanGrace:    h.grace,
		Retention:              h.retain,
		ResourceSecretRefs:     h.refs,
	}
	if h.config != nil {
		h.config(&cfg)
	}
	open := func() (*loom.Client, error) { return loom.New(cfg) }
	if h.clock != nil {
		open = func() (*loom.Client, error) {
			return faultschedule.OpenController[loom.Config, loom.Client](cfg, h.clock)
		}
	}
	c, err := open()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// start runs a controller. The returned function stops it. However the test
// ends, every goroutine the controller started has to end with it.
func (h *heldLease) start(t *testing.T, c *loom.Client) context.CancelFunc {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	controller := h.service + "/" + uuid.NewString()
	t.Cleanup(func() {
		stop()
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			left := goroutinesOf(t, controller)
			if left == "" {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("a stopped controller left goroutines:\n%s", left)
				return
			}
		}
	})
	// Goroutines inherit the labels of the one that starts them.
	poll := 200 * time.Millisecond
	if h.clock != nil {
		// The election's is simulated. The log, timer, batch and outbox pollers
		// stay on real time. No lease has work for them, so they poll seldom.
		poll = time.Second
	}
	var err error
	pprof.Do(ctx, pprof.Labels("controller", controller), func(ctx context.Context) {
		if err = c.Start(ctx, poll); err == nil && goroutinesOf(t, controller) == "" {
			t.Error("the leak check does not see a running controller")
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return stop
}

// goroutinesOf is the stacks of the goroutines a controller started, but not
// of the calling one.
func goroutinesOf(t *testing.T, controller string) string {
	t.Helper()
	var all bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&all, 1); err != nil {
		t.Error(err)
	}
	var left []string
	for _, stack := range strings.Split(all.String(), "\n\n") {
		if strings.Contains(stack, controller) && !strings.Contains(stack, "e2e_test.goroutinesOf") {
			left = append(left, stack)
		}
	}
	return strings.Join(left, "\n\n")
}

// open provisions the store, starts a controller and takes the lease.
func (h *heldLease) open(t *testing.T, runner bool) (*loom.Client, context.CancelFunc) {
	t.Helper()
	c := h.client(t, runner)
	h.provision(t, c)
	stop := h.start(t, c)
	if err := c.Dispatch(t.Context(), &takeLease{h.base}); err != nil {
		t.Fatal(err)
	}
	return c, stop
}

// provision migrates, binds and trusts the store.
func (h *heldLease) provision(t *testing.T, c *loom.Client) {
	t.Helper()
	ctx := t.Context()
	if _, bound, err := c.ResourceBinding(ctx); err != nil || !bound { // perhaps not migrated yet
		if err := c.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	auth := loom.ResourceAuthority{InstallationID: heldInstallation, Actor: "operator", Reason: "test", Evidence: "record-1"}
	b, err := c.BindResources(ctx, auth)
	if err != nil {
		t.Fatal(err)
	}
	auth.Incarnation = b.Incarnation
	if _, err := c.TrustResources(ctx, auth); err != nil {
		t.Fatal(err)
	}
}

// attempts reads the lease's attempts as an operator does.
func (h *heldLease) attempts(t *testing.T, c *loom.Client) []loom.ResourceInspection {
	t.Helper()
	all, err := c.Resources(t.Context(), "Lease", h.base.Namespace, h.base.AggregateID)
	if err != nil {
		t.Fatal(err)
	}
	return all
}

// pod is the only attempt there is.
func (h *heldLease) pod(t *testing.T, c *loom.Client) loom.ResourceInspection {
	t.Helper()
	all := h.attempts(t, c)
	if len(all) != 1 || all[0].Attempt != 1 {
		t.Fatalf("attempts %+v, want one", all)
	}
	return all[0]
}

func (h *heldLease) now() time.Time {
	if h.clock == nil {
		return time.Now()
	}
	return h.clock.Now()
}

// loopPoll is how often the runtime asks for due looks.
const loopPoll = 250 * time.Millisecond

// tick lets a little time pass. On the simulated clock, every controller has
// acted on it when tick returns.
func (h *heldLease) tick(t *testing.T) {
	t.Helper()
	if h.clock == nil {
		time.Sleep(20 * time.Millisecond)
		return
	}
	if err := h.clock.Step(loopPoll); err != nil {
		t.Fatalf("%v; calls: %s\n%s", err, h.backend.log(), goroutinesOf(t, h.service))
	}
}

// pass moves the simulated clock on by d, for a test that nothing happens by
// then. It fails unless a controller that runs has polled for due looks and
// for due resource work, and finished with what it found, all the way.
func (h *heldLease) pass(t *testing.T, d time.Duration) {
	t.Helper()
	failed := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%v; calls: %s\n%s", err, h.backend.log(), goroutinesOf(t, h.service))
		}
	}
	failed(h.clock.Settle()) // a controller that was just killed is gone now
	before := map[time.Duration]int{}
	for _, period := range []time.Duration{loopPoll, loom.LoopSoon, loom.LoopEvery} {
		if h.clock.Ticking(period) {
			before[period] = h.clock.Handled(period)
		}
	}
	failed(h.clock.Advance(d))
	h.backend.once(t)
	for period, was := range before {
		if acted, want := h.clock.Handled(period)-was, int(d/period); acted < want {
			t.Fatalf("in %s a controller acted on %d ticks of %s, want %d", d, acted, period, want)
		}
	}
}

// await waits until the test's hooks send on ch or close it.
func await[T any](t *testing.T, h *heldLease, what string, ch <-chan T) (got T) {
	t.Helper()
	h.until(t, what, func() bool {
		select {
		case got = <-ch:
			return true
		default:
			return false
		}
	})
	return got
}

func (h *heldLease) until(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := h.now().Add(h.patience); ; h.tick(t) {
		reached := ok()
		h.backend.once(t)
		if reached {
			return
		}
		if h.now().After(deadline) {
			h.mu.Lock()
			defer h.mu.Unlock()
			t.Fatalf("timed out waiting for %s; told %+v, notes %+v; calls: %s", what, h.told.Resources, h.notes, h.backend.log())
		}
	}
}

// sees waits until a look is told the pod has this status, and answers it.
func (h *heldLease) sees(t *testing.T, status string) (pod loom.ResourceRecord) {
	t.Helper()
	h.until(t, "a look to see "+status, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		pod, _ = h.told.Resource("pod")
		return pod.Status == status
	})
	return pod
}

// more waits for n further looks.
func (h *heldLease) more(t *testing.T, n int) {
	t.Helper()
	made := func() int { h.mu.Lock(); defer h.mu.Unlock(); return h.looks }
	from := made()
	h.until(t, "more looks", func() bool { return made() >= from+n })
}

// heard is what the notes said so far, in order.
func (h *heldLease) heard(t *testing.T, want ...string) {
	t.Helper()
	h.more(t, 3)
	h.mu.Lock()
	defer h.mu.Unlock()
	var got []string
	for _, n := range h.notes {
		got = append(got, n.What)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("notes %v, want %v", got, want)
	}
}

func TestAHeldResourceStartsOnce(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		store = store.Own(t)
		h := newHeldLease(t, store, time.Minute, false)
		c, _ := h.open(t, true)
		if store.DB != nil {
			h.start(t, h.client(t, true)) // a second controller competes
		}
		pod := h.sees(t, loom.ResourceRunning)
		h.more(t, 10) // each holds it again
		h.heard(t, "started")
		h.backend.want(t, 1, 1)
		if pod.Attempt != 1 || pod.StartedAt == nil || pod.Outside != h.backend.key(t).Name || pod.Error != "" {
			t.Fatalf("running %+v", pod)
		}
		handle, found, err := h.backend.FakeDriver.Find(t.Context(), h.backend.key(t))
		if err != nil || !found {
			t.Fatalf("found=%v err=%v", found, err)
		}
		h.mu.Lock()
		told, err := json.Marshal(map[string]any{"resources": h.told.Resources, "notes": h.notes})
		h.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		for _, private := range []string{`"handle"`, `"ref"`, `"Ref"`, `"spec"`, handle.Key.SpecDigest} {
			if strings.Contains(string(told), private) {
				t.Fatalf("a look was told %s: %s", private, told)
			}
		}
		if p := h.pod(t, c); p.NextAction != loom.ResourceActionObserve || p.Deadline != nil || p.LastConfirmedAt == nil {
			t.Fatalf("inspected %+v", p)
		}
	})
}

func TestACrashAfterTheTurnStillStarts(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		store = store.Own(t)
		h := newHeldLease(t, store, time.Minute, false)
		// Without the runner, which is off by default, the first controller
		// commits the turn and never claims what it asked for.
		c, crash := h.open(t, false)
		h.sees(t, "requested")
		h.more(t, 8) // past a LoopSoon
		if p := h.pod(t, c); p.ClaimEpoch != 0 || p.NextAction != loom.ResourceActionStart || h.backend.log() != "" {
			t.Fatalf("claimed by a client without a runner: %+v; calls: %s", p, h.backend.log())
		}
		crash()

		h.start(t, h.client(t, true))
		h.sees(t, loom.ResourceRunning)
		h.heard(t, "started")
		h.backend.want(t, 1, 1)
	})
}

func TestACrashDuringStartDoesNotStartTwice(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		store = store.Own(t)
		h := newHeldLease(t, store, 2*time.Second, false)
		// A Start that ignores its context never returns to the first
		// controller, which therefore records nothing more, as if killed.
		blocked := make(chan *loomtest.FakeStartBarrier, 1)
		h.backend.start = func(ctx context.Context, _ int, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
			b := h.backend.AfterCreate(key, true)
			blocked <- b
			defer h.backend.blocks(ctx, false)()
			return h.backend.FakeDriver.Start(ctx, key, spec)
		}
		_, kill := h.open(t, true)
		barrier := await(t, h, "the start", blocked)
		defer barrier.Release()
		<-barrier.Reached
		kill()

		c := h.client(t, true)
		if p := h.pod(t, c); p.Status != "starting" || p.Deadline == nil {
			t.Fatalf("after the crash %+v", p)
		}
		// The dead controller's claim outlasts its call by five seconds. A
		// controller that starts before that has everything probed as it
		// takes over, and again if the claim runs out in that very moment.
		// Past it, the calls are exactly these. TestResourceEndingRecovery
		// takes over from a claim that is still live.
		h.pass(t, h.timeout+5*time.Second+loom.LoopSoon)
		if p := h.pod(t, c); p.Status != "starting" || h.backend.log() != "start" {
			t.Fatalf("with no controller %+v; calls: %s", p, h.backend.log())
		}
		h.start(t, c)
		h.sees(t, loom.ResourceRunning)
		h.backend.want(t, 1, 1)
		if got := h.backend.log(); got != "start find alive" {
			t.Fatalf("calls: %s", got)
		}
		before := h.pod(t, c)
		barrier.Release() // the dead controller's answer changes nothing, and at most has the instance probed
		h.heard(t, "started")
		if after := h.pod(t, c); after.Status != loom.ResourceRunning || after.ClaimEpoch > before.ClaimEpoch+1 || !after.StartedAt.Equal(*before.StartedAt) {
			t.Fatalf("a late answer changed %+v to %+v", before, after)
		}
		h.backend.want(t, 1, 1)
	})
}

// How long a new controller waits for the claim of one that died during a
// start. The guide's "Stale claim" gives these numbers.
func TestACrashDuringStartWaitsForItsClaim(t *testing.T) {
	const margin = 5 * time.Second
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, tc := range map[string]struct {
			timeout     time.Duration // start_timeout
			into        time.Duration // how far into the start the controller dies
			least, most time.Duration // from then until the claim runs out
		}{
			"default":                     {0, 0, time.Minute + margin, time.Minute + margin},
			"two minutes":                 {2 * time.Minute, 0, time.Minute + margin, time.Minute + margin},
			"two minutes, half way":       {2 * time.Minute, time.Minute, 40 * time.Second, time.Minute + margin},
			"two minutes, near their end": {2 * time.Minute, 115 * time.Second, 0, 5*time.Second + margin},
			"half a minute":               {30 * time.Second, 0, 30*time.Second + margin, 30*time.Second + margin},
		} {
			t.Run(name, func(t *testing.T) {
				h := newHeldLease(t, apart(t, store), tc.timeout, false)
				h.patience = 3 * time.Minute
				blocked := make(chan *loomtest.FakeStartBarrier, 1)
				h.backend.start = func(ctx context.Context, _ int, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
					b := h.backend.AfterCreate(key, true)
					blocked <- b
					defer h.backend.blocks(ctx, false)()
					return h.backend.FakeDriver.Start(ctx, key, spec)
				}
				_, kill := h.open(t, true)
				barrier := await(t, h, "the start", blocked)
				defer barrier.Release()
				<-barrier.Reached
				if tc.into > 0 {
					h.pass(t, tc.into)
				}
				kill()
				died := h.now()
				c := h.client(t, true)
				h.start(t, c)
				h.until(t, "the takeover", func() bool { return h.pod(t, c).Status == loom.ResourceRunning })
				if took := h.now().Sub(died); took < tc.least-loom.LoopSoon || took > tc.most+2*loom.LoopSoon {
					t.Fatalf("taken over after %s, want %s to %s", took, tc.least, tc.most)
				}
				h.backend.want(t, 1, 1)
			})
		}
	})
}

func TestANewControllerAdoptsLiveResources(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		store = store.Own(t)
		h := newHeldLease(t, store, time.Minute, false)
		_, stop := h.open(t, true)
		first := h.sees(t, loom.ResourceRunning)
		h.heard(t, "started")
		stop()
		h.mu.Lock()
		h.told = loom.Looking{}
		h.mu.Unlock()

		c := h.client(t, true)
		h.start(t, c)
		again := h.sees(t, loom.ResourceRunning)
		h.more(t, 8)
		if again.Outside != first.Outside || again.Attempt != 1 || !again.StartedAt.Equal(*first.StartedAt) {
			t.Fatalf("was %+v, now %+v", first, again)
		}
		h.pod(t, c)
		h.heard(t, "started")
		h.backend.want(t, 1, 1)
	})
}

func TestStartFailuresRetryThenFail(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("retried within its budget", func(t *testing.T) {
			store := apart(t, store)
			h := newHeldLease(t, store, time.Minute, false)
			h.backend.FailStarts(2)
			h.open(t, true)
			pod := h.sees(t, loom.ResourceRunning)
			if took, least := pod.StartedAt.Sub(pod.OpenedAt), loom.LoopBackoff(1)+loom.LoopBackoff(2); took < least {
				t.Fatalf("running after %s: the retries did not back off %s", took, least)
			}
			h.heard(t, "started") // the retries are no news
			h.backend.want(t, 3, 1)
			if got := h.backend.log(); strings.Contains(got, "find") {
				t.Fatalf("a proven failure was reconciled: %s", got)
			}
		})
		t.Run("out of time", func(t *testing.T) {
			store := apart(t, store)
			h := newHeldLease(t, store, 4*time.Second, false)
			h.backend.FailStarts(-1)
			c, _ := h.open(t, true)
			pod := h.sees(t, "start_failed")
			if pod.Error != loom.ResourceStartRefused || pod.EndedAt == nil {
				t.Fatalf("failed %+v", pod)
			}
			if took := pod.EndedAt.Sub(pod.OpenedAt); took < h.timeout {
				t.Fatalf("failed after %s of %s", took, h.timeout)
			}
			tries := h.backend.starts()
			if tries < 2 {
				t.Fatalf("%d tries", tries)
			}
			// The loop holds it all along, and nothing starts it again.
			h.backend.FailStarts(0)
			h.more(t, 10)
			h.heard(t, "start_failed")
			h.backend.want(t, tries, 0)
			if p := h.pod(t, c); p.NextAction != loom.ResourceActionDecide {
				t.Fatalf("inspected %+v", p)
			}
		})
	})
}

func TestResourceUncertainStart(t *testing.T) {
	errLost := errors.New("connection reset by secret-backend.internal")
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// lose has the first Start create the instance, runs then on it, and
		// loses the response.
		lose := func(h *heldLease, then func(outside string)) {
			h.backend.start = func(ctx context.Context, try int, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
				handle, err := h.backend.FakeDriver.Start(ctx, key, spec)
				if try > 1 || err != nil {
					return handle, err
				}
				then(key.Name)
				return loom.ResourceHandle{}, errLost
			}
		}
		// refuse has the first Start fail before it creates anything, which
		// the driver cannot prove.
		refuse := func(h *heldLease) {
			h.backend.start = func(ctx context.Context, try int, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
				if try == 1 {
					return loom.ResourceHandle{}, errLost
				}
				return h.backend.FakeDriver.Start(ctx, key, spec)
			}
		}

		// The budgets of the cases that are never replayed leave time for a
		// replay after the first backoff, so that a wrong one would show.
		for _, replaySafe := range []bool{false, true} {
			t.Run(fmt.Sprintf("the instance survives, replay safe %v", replaySafe), func(t *testing.T) {
				store := apart(t, store)
				h := newHeldLease(t, store, time.Minute, replaySafe)
				lose(h, func(string) {})
				h.open(t, true)
				h.sees(t, loom.ResourceRunning)
				h.heard(t, "started")
				h.backend.want(t, 1, 1)
				if got := h.backend.log(); got != "start find alive" {
					t.Fatalf("calls: %s", got)
				}
			})
		}

		t.Run("the job already exited", func(t *testing.T) {
			store := apart(t, store)
			h := newHeldLease(t, store, time.Minute, false)
			lose(h, func(outside string) { h.backend.Kill(outside, 3) })
			c, _ := h.open(t, true)
			pod := h.sees(t, loom.ResourceExited)
			h.heard(t, "exited")
			if pod.Last == nil || pod.Last.ExitCode == nil || *pod.Last.ExitCode != 3 {
				t.Fatalf("exited %+v", pod)
			}
			if p := h.pod(t, c); p.NextAction != loom.ResourceActionDecide {
				t.Fatalf("inspected %+v", p)
			}
			h.backend.want(t, 1, 1) // it ran, and is not run again
		})

		t.Run("the job already exited and is gone", func(t *testing.T) {
			store := apart(t, store)
			h := newHeldLease(t, store, 4*time.Second, false)
			lose(h, func(outside string) { h.backend.Lose(outside) })
			h.open(t, true)
			if pod := h.sees(t, "unknown"); pod.Error != loom.ResourceStartUnresolved {
				t.Fatalf("unknown %+v", pod)
			}
			h.more(t, 15)
			h.pass(t, h.timeout) // past its deadline
			h.heard(t, "unknown")
			h.backend.want(t, 1, 1)

			// A driver that remembers the whole attempt says so itself.
			h = newHeldLease(t, store, time.Minute, true)
			lose(h, func(outside string) { h.backend.Lose(outside) })
			h.open(t, true)
			h.sees(t, loom.ResourceGone)
			h.heard(t, "gone")
			h.backend.want(t, 2, 1) // called twice, created once
			if got := h.backend.log(); got != "start find start alive" {
				t.Fatalf("calls: %s", got)
			}
		})

		t.Run("nothing found, safe to replay", func(t *testing.T) {
			store := apart(t, store)
			h := newHeldLease(t, store, time.Minute, true)
			refuse(h)
			h.open(t, true)
			h.sees(t, loom.ResourceRunning)
			h.heard(t, "started")
			h.backend.want(t, 2, 1)
			if got := h.backend.log(); got != "start find start alive" {
				t.Fatalf("calls: %s", got)
			}
		})

		t.Run("nothing found, not safe to replay", func(t *testing.T) {
			store := apart(t, store)
			h := newHeldLease(t, store, 4*time.Second, false)
			refuse(h)
			c, _ := h.open(t, true)
			h.sees(t, "unknown")
			p := h.pod(t, c)
			if p.Error != loom.ResourceStartUnresolved || p.Deadline == nil {
				t.Fatalf("unresolved %+v", p)
			}
			h.until(t, "the deadline to pass", func() bool { return h.pod(t, c).NextAction == loom.ResourceActionResolve })
			if after := h.pod(t, c); after.Status != "unknown" || !after.Deadline.Equal(*p.Deadline) {
				t.Fatalf("past its deadline %+v, before %+v", after, p)
			}
			// No restart replaces it.
			var refused error
			h.say(func(ctx context.Context) error {
				refused = loom.Restart(ctx, "pod", loomtest.FakeResourceSpec{Template: "other"})
				return nil
			})
			h.more(t, 2)
			h.say(holdPod)
			h.more(t, 2)
			if refused == nil || !strings.Contains(refused.Error(), "unresolved") {
				t.Fatalf("restart: %v", refused)
			}
			h.heard(t, "unknown") // once, however often it was looked for
			h.backend.want(t, 1, 0)

			// The start takes effect after all, and is adopted.
			if _, err := h.backend.PlantKey(h.backend.key(t)); err != nil {
				t.Fatal(err)
			}
			h.sees(t, loom.ResourceRunning)
			h.heard(t, "unknown", "started")
			h.backend.want(t, 1, 1)
			if told, err := json.Marshal(h.attempts(t, c)); err != nil || strings.Contains(string(told), "secret-backend") {
				t.Fatalf("a backend error is public: %s %v", told, err)
			}
		})

		t.Run("released while unresolved", func(t *testing.T) {
			store := apart(t, store)
			h := newHeldLease(t, store, 4*time.Second, false)
			refuse(h)
			c, _ := h.open(t, true)
			h.sees(t, "unknown")
			h.say(func(ctx context.Context) error { return loom.Release(ctx, "pod") })
			h.more(t, 2)
			// Neither the release nor time settles it, so no hold succeeds it.
			h.say(holdPod)
			h.more(t, 15)
			h.pass(t, h.timeout) // past its deadline
			if p := h.pod(t, c); p.Status != "unknown" || p.EndedAt != nil || p.NextAction != loom.ResourceActionResolve {
				t.Fatalf("released %+v", p)
			}
			h.heard(t, "unknown")
			h.backend.want(t, 1, 0)
		})

		t.Run("another owner has the name", func(t *testing.T) {
			store := apart(t, store)
			h := newHeldLease(t, store, time.Minute, true)
			h.backend.start = func(ctx context.Context, _ int, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
				other := key
				other.OwnerDigest = "other"
				if _, err := h.backend.PlantKey(other); err != nil {
					t.Error(err)
				}
				return h.backend.FakeDriver.Start(ctx, key, spec)
			}
			h.open(t, true)
			if pod := h.sees(t, "unknown"); pod.Error != loom.ResourceDriverError {
				t.Fatalf("conflict %+v", pod)
			}
			h.heard(t, "unknown")
			h.backend.want(t, 1, 0)
		})
	})
}

func TestARolledBackTurnContactsNoDriver(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		store = store.Own(t)
		h := newHeldLease(t, store, time.Minute, false)
		h.say(func(ctx context.Context) error { return errors.Join(holdPod(ctx), errors.New("the look fails")) })
		c, _ := h.open(t, true)
		h.more(t, 2)
		h.pass(t, 2*loom.LoopSoon)
		if all := h.attempts(t, c); len(all) != 0 || h.backend.log() != "" {
			t.Fatalf("attempts %+v; calls: %s", all, h.backend.log())
		}
		h.say(holdPod)
		h.sees(t, loom.ResourceRunning)
		h.backend.want(t, 1, 1)
	})
}
