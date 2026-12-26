package faultschedule

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Clock is a simulated clock. A Schedule moves its own to each of its steps
// and drives what it tests by hand. A clock from NewClock can also run whole
// controllers (ControllerOpener): their tickers, timers and deadlines are on
// it, and Step moves it to the next of them. It moves only once the
// goroutines started by Go have acted on the time as it stands, so however
// slow the machine is, no controller falls behind it.
type Clock struct {
	start  time.Time
	offset atomic.Int64

	mu      sync.Mutex
	changed chan struct{} // closed when a goroutine may have come to rest
	tasks   map[*task]struct{}
	alarms  []*alarm
	handled map[time.Duration]int // ticks acted on, by the ticker's period
}

func NewClock(start time.Time) *Clock { return &Clock{start: start} }

func (c *Clock) Now() time.Time { return c.start.Add(time.Duration(c.offset.Load())) }

// task is one goroutine the clock waits for, unless it waits for the clock
// or is parked.
type task struct {
	ctx             context.Context
	waiting, parked bool
	heeds           bool // parked, but its next deadline wakes it
}

type taskKey struct{}

func taskOf(ctx context.Context) *task { t, _ := ctx.Value(taskKey{}).(*task); return t }

// rests reports that a task has nothing left to do at this instant. One
// whose context has ended is about to notice.
func (t *task) rests() bool { return t.parked || t.waiting && t.ctx.Err() == nil }

// alarm is something due at an instant: a tick, or the end of a context.
type alarm struct {
	at     time.Time
	period time.Duration
	ring   func()
	owner  *task
}

// note tells Settle to look again. The caller holds the lock.
func (c *Clock) note() {
	if c.changed != nil {
		close(c.changed)
		c.changed = nil
	}
}

func (c *Clock) set(a *alarm) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.alarms = append(c.alarms, a)
}

func (c *Clock) unset(a *alarm) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.alarms = slices.DeleteFunc(c.alarms, func(b *alarm) bool { return a == b })
	c.note()
}

// Go runs f in a goroutine that the clock waits for. f passes the context it
// is given to whatever it starts or waits on.
func (c *Clock) Go(ctx context.Context, f func(context.Context)) {
	t := &task{ctx: ctx}
	c.mu.Lock()
	if c.tasks == nil {
		c.tasks = map[*task]struct{}{}
	}
	c.tasks[t] = struct{}{}
	c.mu.Unlock()
	go func() {
		defer func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			delete(c.tasks, t)
			c.note()
		}()
		f(context.WithValue(ctx, taskKey{}, t))
	}()
}

// Park says that ctx's goroutine waits for something other than time, so the
// clock may move meanwhile. With heeds it also wakes at its own deadline.
// The returned function says that it goes on.
func (c *Clock) Park(ctx context.Context, heeds bool) (resume func()) {
	t := taskOf(ctx)
	if t == nil {
		return func() {}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	t.parked, t.heeds = true, heeds
	c.note()
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		t.parked = false
	}
}

// Ticker is a time.Ticker, or with no period a time.Timer, on a Clock. Its
// goroutine calls C anew for each wait: that says it has acted on everything
// before.
type Ticker struct {
	clock *Clock
	alarm *alarm
	ch    chan time.Time
	acts  bool // a tick was received and C has not been called since
}

func (c *Clock) NewTicker(ctx context.Context, period time.Duration) *Ticker {
	return c.newTicker(ctx, period, period)
}

func (c *Clock) NewTimer(ctx context.Context, wait time.Duration) *Ticker {
	return c.newTicker(ctx, wait, 0)
}

func (c *Clock) newTicker(ctx context.Context, wait, period time.Duration) *Ticker {
	t := &Ticker{clock: c, ch: make(chan time.Time, 1)}
	t.alarm = &alarm{at: c.Now().Add(wait), period: period, owner: taskOf(ctx)}
	t.alarm.ring = func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if owner := t.alarm.owner; owner != nil {
			owner.waiting = false
		}
		select {
		case t.ch <- c.Now():
			t.acts = true
		default: // like a time.Ticker, it drops what nobody is ready for
		}
	}
	c.set(t.alarm)
	return t
}

func (t *Ticker) C() <-chan time.Time {
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(t.ch) == 0 {
		if t.acts {
			t.acts = false
			if c.handled == nil {
				c.handled = map[time.Duration]int{}
			}
			c.handled[t.alarm.period]++
		}
		if t.alarm.owner != nil {
			t.alarm.owner.waiting, t.alarm.owner.parked = true, false
		}
		c.note()
	}
	return t.ch
}

func (t *Ticker) Stop() {
	t.clock.mu.Lock()
	if t.alarm.owner != nil {
		t.alarm.owner.waiting = false
	}
	t.clock.mu.Unlock()
	t.clock.unset(t.alarm)
}

// AfterFunc calls f at the instant wait from now. stop reports whether it
// came before that.
func (c *Clock) AfterFunc(ctx context.Context, wait time.Duration, f func()) (stop func() bool) {
	var once sync.Once
	a := &alarm{at: c.Now().Add(wait), owner: taskOf(ctx)}
	a.ring = func() { once.Do(f) }
	c.set(a)
	return func() (stopped bool) {
		once.Do(func() { stopped = true })
		c.unset(a)
		return stopped
	}
}

// deadlineContext ends at an instant of a Clock. Its done channel is its own,
// so contexts derived from it take their error from Err.
type deadlineContext struct {
	context.Context
	at   time.Time
	done chan struct{}
	mu   sync.Mutex
	err  error
}

func (d *deadlineContext) Deadline() (time.Time, bool) { return d.at, true }
func (d *deadlineContext) Done() <-chan struct{}       { return d.done }

func (d *deadlineContext) Err() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.err
}

func (d *deadlineContext) end(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err == nil {
		d.err = err
		close(d.done)
	}
}

// WithDeadline is context.WithDeadline on this clock.
func (c *Clock) WithDeadline(parent context.Context, at time.Time) (context.Context, context.CancelFunc) {
	if earlier, ok := parent.Deadline(); ok && earlier.Before(at) {
		at = earlier
	}
	d := &deadlineContext{Context: parent, at: at, done: make(chan struct{})}
	if err := parent.Err(); err != nil {
		d.end(err)
		return d, func() {}
	}
	if !at.After(c.Now()) {
		d.end(context.DeadlineExceeded)
		return d, func() {}
	}
	detach := context.AfterFunc(parent, func() { d.end(parent.Err()) })
	owner := taskOf(parent)
	a := &alarm{at: at, owner: owner, ring: func() {
		c.mu.Lock()
		if owner != nil && owner.parked && owner.heeds {
			owner.parked = false
		}
		c.mu.Unlock()
		d.end(context.DeadlineExceeded)
	}}
	c.set(a)
	return d, func() { detach(); c.unset(a); d.end(context.Canceled) }
}

// settleWithin bounds in real time how long Settle waits. It is reached only
// if a goroutine waits for something the clock does not know of.
const settleWithin = time.Minute

// Settle returns once every goroutine started by Go has acted on the time as
// it stands.
func (c *Clock) Settle() error {
	late := time.NewTimer(settleWithin)
	defer late.Stop()
	for {
		c.mu.Lock()
		busy := 0
		for t := range c.tasks {
			if !t.rests() {
				busy++
			}
		}
		if busy == 0 {
			c.mu.Unlock()
			return nil
		}
		if c.changed == nil {
			c.changed = make(chan struct{})
		}
		changed := c.changed
		c.mu.Unlock()
		select {
		case <-changed:
		case <-late.C:
			return fmt.Errorf("simulated clock: after %s, %d goroutines have not acted on %s", settleWithin, busy, c.Now().Format(time.RFC3339Nano))
		}
	}
}

// Step moves the clock to the next instant at which something is due, but no
// further than most, and returns once that has been acted on.
func (c *Clock) Step(most time.Duration) error {
	if err := c.Settle(); err != nil {
		return err
	}
	c.mu.Lock()
	now := c.Now()
	to := now.Add(most)
	for _, a := range c.alarms {
		if a.at.Before(to) {
			to = a.at
		}
	}
	if to.Before(now) {
		to = now
	}
	c.offset.Store(int64(to.Sub(c.start)))
	var due []*alarm
	c.alarms = slices.DeleteFunc(c.alarms, func(a *alarm) bool {
		if a.at.After(to) {
			return false
		}
		due = append(due, a)
		a.at = a.at.Add(a.period)
		return a.period == 0
	})
	c.mu.Unlock()
	for _, a := range due {
		a.ring()
	}
	return c.Settle()
}

// Advance steps through everything due in the next d.
func (c *Clock) Advance(d time.Duration) error {
	for to := c.Now().Add(d); c.Now().Before(to); {
		if err := c.Step(to.Sub(c.Now())); err != nil {
			return err
		}
	}
	return nil
}

// Jump moves the clock on without waiting for anybody, for a test in which a
// goroutine blocks on purpose. What came due is rung at the next Step.
func (c *Clock) Jump(d time.Duration) { c.offset.Add(int64(d)) }

// Handled is how many ticks of tickers with this period have been received
// and acted on.
func (c *Clock) Handled(period time.Duration) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.handled[period]
}

// Ticking reports whether a ticker with this period runs.
func (c *Clock) Ticking(period time.Duration) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.ContainsFunc(c.alarms, func(a *alarm) bool { return a.period == period })
}
