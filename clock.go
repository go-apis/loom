package loom

import (
	"context"
	"time"

	"github.com/go-apis/loom/internal/faultschedule"
)

// runnerClock is the time that the loop runner, the resource runner and the
// election act on. Its zero value, which every client from New has, is real
// time. Only newSimulatedClient sets another, for this module's own tests and for
// replays.
//
// Waits for the database or for another transaction are not on it: they take
// real time whatever the clock says. The store's times are those of
// workflowTestStorage where the clock is simulated.
type runnerClock struct{ simulated *faultschedule.Clock }

func (k runnerClock) Now() time.Time {
	if k.simulated != nil {
		return k.simulated.Now()
	}
	return time.Now()
}

func (k runnerClock) Since(t time.Time) time.Duration { return k.Now().Sub(t) }
func (k runnerClock) Until(t time.Time) time.Duration { return t.Sub(k.Now()) }

// runnerTicks is a ticker or a timer. Call C for each wait: a simulated
// clock takes the call to mean that the work before it is done.
type runnerTicks interface {
	C() <-chan time.Time
	Stop()
}

type realTicker struct{ t *time.Ticker }

func (r realTicker) C() <-chan time.Time { return r.t.C }
func (r realTicker) Stop()               { r.t.Stop() }

type realTimer struct{ t *time.Timer }

func (r realTimer) C() <-chan time.Time { return r.t.C }
func (r realTimer) Stop()               { r.t.Stop() }

func (k runnerClock) NewTicker(ctx context.Context, period time.Duration) runnerTicks {
	if k.simulated != nil {
		return k.simulated.NewTicker(ctx, period)
	}
	return realTicker{time.NewTicker(period)}
}

func (k runnerClock) NewTimer(ctx context.Context, wait time.Duration) runnerTicks {
	if k.simulated != nil {
		return k.simulated.NewTimer(ctx, wait)
	}
	return realTimer{time.NewTimer(wait)}
}

func (k runnerClock) AfterFunc(ctx context.Context, wait time.Duration, f func()) (stop func() bool) {
	if k.simulated != nil {
		return k.simulated.AfterFunc(ctx, wait, f)
	}
	return time.AfterFunc(wait, f).Stop
}

func (k runnerClock) WithDeadline(ctx context.Context, at time.Time) (context.Context, context.CancelFunc) {
	if k.simulated != nil {
		return k.simulated.WithDeadline(ctx, at)
	}
	return context.WithDeadline(ctx, at)
}

func (k runnerClock) WithTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return k.WithDeadline(ctx, k.Now().Add(d))
}

// Go is the go statement. A simulated clock does not move on while f works.
func (k runnerClock) Go(ctx context.Context, f func(context.Context)) {
	if k.simulated != nil {
		k.simulated.Go(ctx, f)
		return
	}
	go f(ctx)
}

// Park says that the goroutine of ctx now waits for others that the same clock
// started. The last of them calls resume before it ends. It does nothing in
// real time.
func (k runnerClock) Park(ctx context.Context) (resume func()) {
	if k.simulated != nil {
		return k.simulated.Park(ctx, false)
	}
	return func() {}
}

// Idle says that the goroutine of ctx now waits for something other than
// time. It does nothing in real time.
func (k runnerClock) Idle(ctx context.Context) {
	if k.simulated != nil {
		k.simulated.Park(ctx, false)
	}
}

// Waits is Idle for a wait that ends before the goroutine's next tick, or that no
// tick follows. The returned function says that it goes on.
func (k runnerClock) Waits(ctx context.Context) (goesOn func()) {
	if k.simulated != nil {
		return k.simulated.Park(ctx, false)
	}
	return func() {}
}
