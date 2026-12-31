package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// Closing a client. Whatever a client runs in the background is counted by
// name in its clientWork from before its goroutine starts until that has
// returned. Close cancels all of it, waits for the count to reach zero, closes
// the SQLite database that New opened, and only then gives up the controller
// lock: another controller can start only once nothing of this one is left.
//
// Work that has begun may finish. A reaction that has called an outside system
// must still be able to dispatch what came of it, so enter refuses new callers
// from the moment Close is called, but not the client's own work (ownWorkKey)
// until all of that has ended.
//
// Every exported call that writes begins with enter, before it looks at
// anything else, and does the rest with the context that enter answers. Only
// BackfillSnapshots enters for each of its steps instead.
// TestCloseRefusesNewWork has all of them, and docs/notes/shutdown.md lists them.
//
// A goroutine that outlives its caller belongs here: start it with goWork, or
// with goClocked if its time is on the client's clock.

// ErrClosed means Close was called on this client. Every call that writes and
// that begins after it returns this, and has written nothing. So does a Start
// that was under way, a BackfillSnapshots between two streams, which keeps what
// it had saved, and whatever needs the SQLite database once that is closed. Open
// a new client to go on.
var ErrClosed = errors.New("loom: client is closed")

// CloseError is Close's answer when its context ended first. Nothing was given
// up: the store is open and the controller lock held. Call Close again to go on
// waiting.
type CloseError struct {
	// Running names what has not ended, sorted: "timers", "loops",
	// "projection:<name>", "process:<name>", "dispatch", "redrive" and so on.
	Running []string
	Err     error // why the wait ended: the context's error
}

func (e *CloseError) Error() string {
	return "loom: client not closed, still running: " + strings.Join(e.Running, ", ") + ": " + e.Err.Error()
}

func (e *CloseError) Unwrap() error { return e.Err }

// closeReleaseTimeout bounds the hand-back of claims, which the end of Close's
// own context does not interrupt.
const closeReleaseTimeout = 10 * time.Second

// clientWork is what a client runs, and how far its Close has come. Its zero
// value is that of an open client with nothing running.
type clientWork struct {
	mu      sync.Mutex
	running map[string]int
	idle    chan struct{} // closed once nothing runs; nil while no Close waits
	closing bool          // Close was called: nothing new begins
	drained bool          // all work has ended since, so not even its own may begin
	stopped context.Context
	stop    context.CancelFunc // ends stopped, and with it the contexts of until
	lock    *resourceLock      // Start's, until it is given up

	finish sync.Mutex // one Close at a time closes the store
	closed bool
	err    error // what closing the store and the lock answered
}

// ownWorkKey marks a context as that of one client's own work. Its value is
// the *Client.
type ownWorkKey struct{}

func (c *Client) ownWork(ctx context.Context) context.Context {
	if owner, _ := ctx.Value(ownWorkKey{}).(*Client); owner == c {
		return ctx
	}
	return context.WithValue(ctx, ownWorkKey{}, c)
}

// enter counts work that a caller asks for, unless the client is closed. Call
// leave when it is over. The context answered is the one to do it with.
func (c *Client) enter(ctx context.Context, name string) (own context.Context, leave func(), err error) {
	w := &c.work
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.refuses(ctx, c) {
		return ctx, nil, ErrClosed
	}
	return c.ownWork(ctx), w.count(name), nil
}

// refused is ErrClosed if enter would refuse work now.
func (c *Client) refused(ctx context.Context) error {
	c.work.mu.Lock()
	defer c.work.mu.Unlock()
	if c.work.refuses(ctx, c) {
		return ErrClosed
	}
	return nil
}

// refuses needs the mutex.
func (w *clientWork) refuses(ctx context.Context, c *Client) bool {
	owner, _ := ctx.Value(ownWorkKey{}).(*Client)
	return w.drained || w.closing && owner != c
}

// join counts work that belongs to work already counted, so it is not refused.
func (w *clientWork) join(name string) (leave func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.count(name)
}

// count needs the mutex.
func (w *clientWork) count(name string) (leave func()) {
	if w.running == nil {
		w.running = map[string]int{}
	}
	w.running[name]++
	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.uncount(name)
	}
}

// busy is how much work is counted now: goroutines, calls and Starts.
func (w *clientWork) busy() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, each := range w.running {
		n += each
	}
	return n
}

// uncount needs the mutex.
func (w *clientWork) uncount(name string) {
	if w.running[name]--; w.running[name] == 0 {
		delete(w.running, name)
	}
	if len(w.running) == 0 && w.idle != nil {
		close(w.idle)
		w.idle = nil
	}
}

// leaveStart is leave for Start, and answers what Start does. Close cancels a
// Start under way from another goroutine, so Start can get to its end without
// notice of it. It therefore looks once more in the same step in which it stops
// being counted: a Close finds it either under way, and it says so, or over.
func (w *clientWork) leaveStart(err error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.uncount("start")
	switch {
	case !w.closing || errors.Is(err, ErrClosed):
		return err
	case err == nil:
		return ErrClosed
	}
	return fmt.Errorf("%w: %w", ErrClosed, err)
}

// goWork is the go statement for the client's background work.
func (c *Client) goWork(ctx context.Context, name string, f func(context.Context)) {
	leave := c.work.join(name)
	go func() {
		defer leave()
		f(ctx)
	}()
}

// goClocked is goWork for work whose time is on the client's clock.
func (c *Client) goClocked(ctx context.Context, name string, f func(context.Context)) {
	leave := c.work.join(name)
	c.clock.Go(ctx, func(ctx context.Context) {
		defer leave()
		f(ctx)
	})
}

// untilClose is ctx for work of this client that also ends when it is closed.
func (c *Client) untilClose(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(c.ownWork(ctx))
	ctx = c.withRun(ctx, ctx)
	w := &c.work
	w.mu.Lock()
	defer w.mu.Unlock()
	w.prepare()
	forget := context.AfterFunc(w.stopped, cancel)
	return ctx, func() { forget(); cancel() }
}

// clientRun is what a context says of the run of a client that it belongs to. The run ends with ctx: when the
// client is closed, or the context of its Start ends.
type clientRun struct {
	c   *Client
	ctx context.Context
}

type clientRunKey struct{}

// withRun is ctx for work that the client does by itself as part of run.
func (c *Client) withRun(ctx, run context.Context) context.Context {
	return context.WithValue(ctx, clientRunKey{}, clientRun{c, run})
}

// committing is ctx for the commit of a command. One that the end of the client's run cuts off may have
// taken effect. Its runner would not know, and do all of it again, so it goes on for a while
// (pastStop). Whoever else ends ctx, such as the caller of Dispatch, ends the commit.
func (c *Client) committing(ctx context.Context) (context.Context, context.CancelFunc) {
	run, _ := ctx.Value(clientRunKey{}).(clientRun)
	if run.c != c || ctx.Err() != nil && run.ctx.Err() == nil {
		return ctx, func() {}
	}
	past, cancel := pastStopOf(ctx, run.ctx, c.stopGrace)
	end := context.AfterFunc(ctx, func() {
		if run.ctx.Err() == nil {
			cancel()
		}
	})
	return past, func() { end(); cancel() }
}

// prepare needs the mutex.
func (w *clientWork) prepare() {
	if w.stopped == nil {
		w.stopped, w.stop = context.WithCancel(context.Background())
	}
}

// begin refuses new work and cancels what runs.
func (w *clientWork) begin() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closing = true
	w.prepare()
	w.stop()
}

// drain waits until nothing runs. It looks before it heeds ctx.
func (w *clientWork) drain(ctx context.Context) error {
	for {
		w.mu.Lock()
		if len(w.running) == 0 {
			w.drained = true
			w.mu.Unlock()
			return nil
		}
		if err := ctx.Err(); err != nil {
			defer w.mu.Unlock()
			names := make([]string, 0, len(w.running))
			for name := range w.running {
				names = append(names, name)
			}
			slices.Sort(names)
			return &CloseError{Running: names, Err: err}
		}
		if w.idle == nil {
			w.idle = make(chan struct{})
		}
		idle := w.idle
		w.mu.Unlock()
		select {
		case <-idle:
		case <-ctx.Done():
		}
	}
}

// keepLock has the client hold Start's controller lock. A client whose context
// is only canceled gives it up once released says that no loop and no driver
// call is left. Close does so later, after it has closed the store.
func (w *clientWork) keepLock(ctx context.Context, lock *resourceLock, released ...<-chan struct{}) {
	w.mu.Lock()
	w.lock = lock
	w.mu.Unlock()
	go func() { // it does nothing of its own, so Close need not wait for it
		<-ctx.Done()
		for _, done := range released {
			if done != nil {
				<-done
			}
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		if !w.closing {
			_ = w.dropLock()
		}
	}()
}

// dropLock needs the mutex.
func (w *clientWork) dropLock() error {
	lock := w.lock
	w.lock = nil
	if lock == nil {
		return nil
	}
	return lock.Close()
}

// Close ends the client and waits for its work. It refuses new work, cancels
// what Start and StartRelay run, and returns once all of it has ended,
// together with every bus delivery and every call that writes, such as Dispatch
// and RedriveDeadLetter, that is under way. Those are not canceled: end the
// context they were called with to have them stop sooner. Then it closes the
// SQLite database that New opened, which folds the write-ahead log into the
// main file if no other connection has it open, and last gives up the
// controller lock of a local resource driver. A pool passed as Config.DB stays
// open: close it after Close has returned.
//
// If ctx ends first, Close returns a *CloseError that names what still runs.
// The store stays open and the lock held, and a later Close goes on from there.
// Even with a ctx that has ended, Close finishes if nothing is left to wait
// for. It may be called at any time, more than once and from several goroutines,
// before Start and after a failed one. But never call it from the client's own
// work, such as a reaction or a hook: it would wait for itself.
//
// Call it before, or instead of, canceling Start's context. A canceled client
// that nobody closes gives the controller lock up as soon as its loops and
// driver calls have ended, while its other work may go on.
func (c *Client) Close(ctx context.Context) error {
	w := &c.work
	w.begin()
	if err := w.drain(ctx); err != nil {
		return err
	}
	for !w.finish.TryLock() {
		if err := pollClose(ctx, "another call of Close"); err != nil {
			return err
		}
	}
	defer w.finish.Unlock()
	if w.closed {
		return w.err
	}
	for _, r := range c.gauges {
		_ = r.Unregister()
	}
	c.gauges = nil
	// What this client's work still had claimed is handed back, so that another
	// instance need not wait for a lease to run out (claims.go).
	if c.mayClaim.Load() {
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeReleaseTimeout)
		err := c.releaseClaims(release)
		cancel()
		if err != nil {
			err = fmt.Errorf("loom: release claims: %w", err)
			if c.sqlite == nil {
				return err // on PostgreSQL another Close tries again
			}
			w.err = errors.Join(w.err, err)
		}
	}
	if c.sqlite != nil {
		// Reads by callers are not counted. A connection in use would outlive
		// its pool, and keep the log from being folded.
		const queries = "store queries"
		for c.sqlite.Stats().InUse > 0 {
			if err := pollClose(ctx, queries); err != nil {
				return err
			}
		}
		w.err = errors.Join(w.err, c.sqlite.Close()) // nil if it was closed before
		for c.sqlite.Stats().OpenConnections > 0 {   // one that began just now
			if err := pollClose(ctx, queries); err != nil {
				return err
			}
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.err = errors.Join(w.err, w.dropLock())
	w.closed = true
	return w.err
}

// pollClose waits a moment, for something that has no signal to wait on.
func pollClose(ctx context.Context, what string) error {
	if err := ctx.Err(); err != nil {
		return &CloseError{Running: []string{what}, Err: err}
	}
	t := time.NewTimer(2 * time.Millisecond)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
	return nil
}
