package loomtest

import (
	"context"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/faultschedule"
)

// Stepper runs a service's processes and timers when the test says so, by a
// clock that the test moves. The store is a real one, and the steps are those
// of the runners that Client.Start would start: a failed reaction is tried
// three times, its @retry waits in the timer table, effects go through the
// journal, and each process has its checkpoint.
//
// Three things differ from a started client. The immediate attempts follow
// each other without a pause. Projections, loops, batches and the relay do not
// run, so events of other services do not arrive. And no lease is taken: the
// test must not start another client of the same service on the store.
type Stepper struct {
	// Client dispatches and inspects. Reopen replaces it. Do not start it, and close
	// the Stepper instead of it.
	Client *loom.Client

	t      testing.TB
	config loom.Config
	clock  *faultschedule.Clock
	steps  *faultschedule.Stepper
}

// OpenStepper migrates the store that cfg names and opens a stepper on it,
// which the test's cleanup closes. For PostgreSQL the stepper has a pool of its
// own, configured as Config.DB. Its clock starts at the present and then stands
// still. Config.ProcessConcurrency is refused.
//
//	s := loomtest.OpenStepper(t, loom.Config{SQLitePath: loomtest.SQLitePath(t), Registry: NewRegistry()})
//	_ = s.Client.Dispatch(ctx, cmd)
//	_, _ = s.PollProcesses(ctx) // the reaction fails, and is to be retried
//	s.Advance(time.Minute)
//	_, _ = s.PollTimers(ctx, 10) // it is
func OpenStepper(t testing.TB, cfg loom.Config) *Stepper {
	t.Helper()
	s := &Stepper{t: t, config: cfg, clock: faultschedule.NewClock(time.Now().UTC().Truncate(time.Microsecond))}
	s.open()
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("close stepper: %v", err)
		}
	})
	return s
}

func (s *Stepper) open() {
	s.t.Helper()
	c, steps, err := faultschedule.OpenStepper[loom.Config, loom.Client](context.Background(), s.config, s.clock, s.steps)
	if err != nil {
		s.t.Fatalf("open stepper: %v", err)
	}
	s.Client, s.steps = c, steps
}

// Now is the time on the stepper's clock. Events, timers, retries and the
// effect journal are dated by it, and loom.After counts from it.
func (s *Stepper) Now() time.Time { return s.clock.Now() }

// Advance moves the clock on by d. Nothing runs until the next poll.
func (s *Stepper) Advance(d time.Duration) {
	s.t.Helper()
	if err := s.clock.Advance(d); err != nil {
		s.t.Fatalf("advance stepper: %v", err)
	}
}

// PollProcesses has every process take one step, in the registry's order: it
// reads up to a batch of events after its checkpoint, reacts to them and saves
// the checkpoint. It returns how many events were read, counting an event once
// for each process, and also those that a process does not subscribe to. At 0
// all of them have caught up. A reaction that fails is not an error here: look
// for its retry with Client.Status, or its dead letter.
func (s *Stepper) PollProcesses(ctx context.Context) (int, error) { return s.steps.Processes(ctx) }

// PollTimers fires up to limit of the timers that are due by the clock, oldest
// first, and returns how many. Those are the timers of loom.At and loom.After,
// the @retry of processes, and the schedules.
func (s *Stepper) PollTimers(ctx context.Context, limit int) (int, error) {
	return s.steps.Timers(ctx, limit)
}

// Reopen closes the stepper and opens a new client, with connections of its
// own, on the same store by the same clock, as when a process restarts.
func (s *Stepper) Reopen() {
	s.t.Helper()
	if err := s.Close(); err != nil {
		s.t.Fatalf("reopen stepper: %v", err)
	}
	s.open()
}

// Close cancels the polls under way and waits for them, closes the store's
// connections, and returns once every goroutine that the stepper started has
// ended. Later polls return loom.ErrClosed. End your own use of Client first,
// and do not call Close from a handler, which it would wait for. After an
// error, such as from a handler that does not heed its context, call it again.
func (s *Stepper) Close() error { return s.steps.Close() }
