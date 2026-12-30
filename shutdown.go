package loom

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrClosed means Close was called on this client: it starts no more work.
var ErrClosed = errors.New("loom: client is closed")

// closeReleaseTimeout bounds the hand-back of claims, which the end of Close's
// own context does not interrupt.
const closeReleaseTimeout = 10 * time.Second

// workers counts the goroutines that do a client's background work, and the
// bus deliveries it is handling, so that Close can wait for them. Its zero
// value is ready to use.
type workers struct {
	mu      sync.Mutex
	n       int
	closing bool
	idle    chan struct{}   // closes when n is next 0; nil while nobody waits
	life    context.Context // ends when Close is called; nil until asked for
	end     context.CancelFunc
}

// add counts a worker that a counted one starts. It cannot be refused: Close
// waits for the one that starts it.
func (w *workers) add() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.n++
}

// enter counts a worker that comes from outside, unless the client is closing.
func (w *workers) enter() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closing {
		return false
	}
	w.n++
	return true
}

// join is enter for work that a counted worker or a caller may start: it is
// refused only once Close may have found nobody left to wait for.
func (w *workers) join() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closing && w.n == 0 {
		return false
	}
	w.n++
	return true
}

func (w *workers) leave() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.n--
	if w.n == 0 && w.idle != nil {
		close(w.idle)
		w.idle = nil
	}
}

func (w *workers) running() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.n
}

// bind answers a context that ends with ctx, and when the client closes.
func (w *workers) bind(ctx context.Context) (context.Context, context.CancelFunc) {
	w.mu.Lock()
	life := w.lifetime()
	w.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	unhook := context.AfterFunc(life, cancel)
	context.AfterFunc(ctx, func() { unhook() })
	return ctx, cancel
}

// lifetime is called with mu held.
func (w *workers) lifetime() context.Context {
	if w.life == nil {
		w.life, w.end = context.WithCancel(context.Background())
	}
	return w.life
}

// close refuses new work and ends the contexts of the work there is.
func (w *workers) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closing = true
	w.lifetime()
	w.end()
}

// wait answers once no worker is left, or with ctx's error.
func (w *workers) wait(ctx context.Context) error {
	w.mu.Lock()
	if w.n == 0 {
		w.mu.Unlock()
		return nil
	}
	if w.idle == nil {
		w.idle = make(chan struct{})
	}
	idle := w.idle
	w.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// goWorker is the go statement for work that Close waits for. The caller is
// itself such work.
func (c *Client) goWorker(f func()) {
	c.work.add()
	go func() {
		defer c.work.leave()
		f()
	}()
}

// goClockWorker is goWorker for work that is on the client's clock.
func (c *Client) goClockWorker(ctx context.Context, f func(context.Context)) {
	c.work.add()
	c.clock.Go(ctx, func(ctx context.Context) {
		defer c.work.leave()
		f(ctx)
	})
}

// Close stops this client's background work, as cancelling Start's context
// does, and waits until none of it is running. A tick, reaction, look or driver
// call under way ends in its own time: its context is cancelled, and Close
// waits for it. Then Close hands back what this client had still claimed, so
// that another instance need not wait for a lease to run out, and closes the
// SQLite database that New opened. Config.DB stays open: it is the caller's.
//
// If ctx ends while work is still running, Close returns ctx's error and leaves
// the claims and the database alone. Call it again to go on waiting. An
// error from the hand-back means that those claims run out by themselves. On
// PostgreSQL another Close tries again.
//
// A closed client cannot be started again. Close may be called more than once,
// and on a client that was never started. Do not call it from the client's
// own background work, which it would wait for. Requests that the application
// serves with this client are not background work: end those first.
func (c *Client) Close(ctx context.Context) error {
	c.work.close()
	if err := c.work.wait(ctx); err != nil {
		return fmt.Errorf("loom: background work is still running: %w", err)
	}
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	if c.closed {
		return nil
	}
	for _, r := range c.gauges {
		_ = r.Unregister()
	}
	c.gauges = nil
	var err error
	if c.mayClaim.Load() {
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeReleaseTimeout)
		defer cancel()
		if err = c.releaseClaims(release); err != nil {
			err = fmt.Errorf("loom: release claims: %w", err)
		}
	}
	if c.closeStore != nil {
		c.closed = true
		if e := c.closeStore(); e != nil {
			err = errors.Join(err, fmt.Errorf("loom: close sqlite: %w", e))
		}
		return err
	}
	c.closed = err == nil
	return err
}
