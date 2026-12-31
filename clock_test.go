package loom

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

// These tests stop a goroutine of the client in the middle of its work, and look
// whether the simulated clock waits for it. They run in a bubble, so
// synctest.Wait says for certain that the clock has gone as far as it can.

// workGate stops whoever comes to pass until the test lets them go on.
type workGate struct {
	came chan struct{}
	next chan struct{}
	open chan struct{} // closed once nobody is to be stopped any more
}

func newWorkGate() *workGate {
	return &workGate{make(chan struct{}), make(chan struct{}), make(chan struct{})}
}

func (g *workGate) pass() {
	select {
	case g.came <- struct{}{}:
	case <-g.open:
		return
	}
	select {
	case <-g.next:
	case <-g.open:
	}
}

// stopped fails the test unless somebody stands at the gate, and the clock at want.
func (g *workGate) stopped(t *testing.T, clock *faultschedule.Clock, what string, want time.Time) {
	t.Helper()
	synctest.Wait()
	select {
	case <-g.came:
	default:
		t.Fatalf("nobody came to %s", what)
	}
	synctest.Wait()
	if now := clock.Now(); !now.Equal(want) {
		t.Fatalf("the clock went on by %s without waiting for %s", now.Sub(want), what)
	}
}

// A timer runner that waits for the first beat does not hold up the clock. From then on the
// clock waits for it until it waits for its next tick, so it loses none.
func TestTheClockWaitsForATimerRunnerThatBegins(t *testing.T) {
	// One store is enough: the runner's own goroutine is the same on both. All clients of a process that
	// migrate SQLite take turns by one channel, which no bubble may have for itself.
	store := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
	if err := openTimerTest(t, timerConfig(store), faultschedule.NewClock(timerTestStart)).Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		clock := faultschedule.NewClock(timerTestStart)
		c, err := newSimulatedClient(timerConfig(store), clock)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := c.Close(context.Background()); err != nil {
				t.Error(err)
			}
		}()
		gate := newWorkGate()
		c.db = &statementHook{Storage: c.db, before: gate.pass}
		beat := make(chan struct{})
		c.setBeatReady(beat)
		ctx, cancel := context.WithCancel(context.WithValue(context.Background(), hookedKey{}, true))
		defer cancel()
		defer close(gate.open)

		c.startTimerRunner(ctx, timerTestPoll, 1)
		timerAdvance(t, clock, timerTestPoll)
		began := clock.Now()
		close(beat)
		synctest.Wait() // it is at its first statement

		const ticks = 3
		advanced := make(chan error, 1)
		go func() { advanced <- clock.Advance(ticks * timerTestPoll) }()
		for _, what := range []string{"the lanes to be widened", "the schedules to be written", "the first page to be read"} {
			gate.stopped(t, clock, what, began)
			gate.next <- struct{}{}
		}
		// From here on each statement is let through once the clock has stood still for it.
		for {
			synctest.Wait()
			select {
			case <-gate.came:
				gate.next <- struct{}{}
				continue
			case err := <-advanced:
				if err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatal("the clock stands still, and nobody is at work")
			}
			break
		}
		if n := clock.Handled(timerTestPoll); n != ticks {
			t.Fatalf("the timer runner acted on %d ticks, want %d", n, ticks)
		}
	})
}

// gatedLog stops whoever logs a line at the gate.
type gatedLog struct {
	slog.Handler
	gate *workGate
}

func (gatedLog) Enabled(context.Context, slog.Level) bool { return true }

func (l gatedLog) Handle(context.Context, slog.Record) error { l.gate.pass(); return nil }

// A watcher whose subscription stands does not hold up the clock. When that ends, the clock
// waits for it until it waits for the time of its next try, so that comes when it should.
func TestTheClockWaitsForAWatcherThatLostItsSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := faultschedule.NewClock(timerTestStart)
		gate := newWorkGate()
		c := &Client{clock: runnerClock{clock}, reg: &Registry{Service: "Lease"}, log: slog.New(gatedLog{slog.DiscardHandler, gate})}
		var subscribed []time.Time
		events := make(chan ResourceHandle)
		driver := watchedBackend{watch: func(context.Context, ResourceScope) (<-chan ResourceHandle, error) {
			subscribed = append(subscribed, clock.Now())
			if len(subscribed) > 1 {
				return make(chan ResourceHandle), nil // this one stands
			}
			return events, nil
		}}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		defer close(gate.open)

		clock.Go(ctx, func(ctx context.Context) { c.watchResources(ctx, "fake", driver) })
		timerAdvance(t, clock, time.Second)
		events <- ResourceHandle{Key: ResourceKey{Scope: c.resourceScope("fake"), Name: "pod"}}
		timerAdvance(t, clock, time.Second) // also after a hint
		lost := clock.Now()
		close(events)
		synctest.Wait() // it is at its line in the log

		advanced := make(chan error, 1)
		go func() { advanced <- clock.Advance(LoopBackoff(1)) }()
		gate.stopped(t, clock, "the loss to be logged", lost)
		gate.next <- struct{}{}
		synctest.Wait()
		select {
		case err := <-advanced:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("the clock waits for a watcher that waits for it")
		}
		if want := lost.Add(LoopBackoff(1)); len(subscribed) != 2 || !subscribed[1].Equal(want) {
			t.Fatalf("subscribed at %v, want the second time at %v", subscribed, want)
		}
	})
}
