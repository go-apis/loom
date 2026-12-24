package loomtest

import (
	"context"
	"sync"

	"github.com/go-apis/loom"
)

// FakeStartBarrier pauses a Start at a deterministic point. Wait on Reached
// before advancing the clock, cancelling the call or inspecting the backend.
type FakeStartBarrier struct {
	Reached <-chan struct{}
	reached chan struct{}
	resume  chan struct{}
	once    sync.Once
	late    bool
}

// Release lets the call proceed. It is safe to call more than once.
func (b *FakeStartBarrier) Release() { b.once.Do(func() { close(b.resume) }) }

func (b *FakeStartBarrier) wait(ctx context.Context) error {
	if b == nil {
		return ctx.Err()
	}
	close(b.reached)
	if b.late {
		<-b.resume
		return nil
	}
	select {
	case <-b.resume:
	case <-ctx.Done():
	}
	return ctx.Err()
}

type fakeStartBarriers struct {
	before, after *FakeStartBarrier
}

// BeforeCreate pauses the next Start for key before it can create an instance.
// With late set, the backend can still create it after the context is cancelled.
func (d *FakeDriver) BeforeCreate(key loom.ResourceKey, late bool) *FakeStartBarrier {
	return d.setBarrier(key, true, late)
}

// AfterCreate arms a barrier on the next Start for key. The call pauses if it
// creates or adopts an instance. With late set, Release delivers a result
// even after cancellation.
func (d *FakeDriver) AfterCreate(key loom.ResourceKey, late bool) *FakeStartBarrier {
	return d.setBarrier(key, false, late)
}

func (d *FakeDriver) setBarrier(key loom.ResourceKey, before, late bool) *FakeStartBarrier {
	d.mu.Lock()
	defer d.mu.Unlock()
	reached := make(chan struct{})
	b := &FakeStartBarrier{Reached: reached, reached: reached, resume: make(chan struct{}), late: late}
	barriers := d.barriers[key]
	if before {
		barriers.before = b
	} else {
		barriers.after = b
	}
	d.barriers[key] = barriers
	return b
}

type FakeWatchFault int

const (
	FakeWatchDropNext FakeWatchFault = iota + 1
	FakeWatchDuplicateNext
	FakeWatchReorderNextPair
)

type fakeResourceWatch struct {
	scope loom.ResourceScope
	ch    chan loom.ResourceHandle
	stop  func() bool
}

func (d *FakeDriver) Watch(ctx context.Context, scope loom.ResourceScope) (<-chan loom.ResourceHandle, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w := &fakeResourceWatch{scope: scope, ch: make(chan loom.ResourceHandle, 64)}
	d.watchers[w] = struct{}{}
	w.stop = context.AfterFunc(ctx, func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.disconnect(w)
	})
	return w.ch, nil
}

// FaultWatch schedules a fault for upcoming hints. Reordering holds one hint
// until the next hint in its scope, then delivers the newer hint first.
func (d *FakeDriver) FaultWatch(fault FakeWatchFault) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.watchFault = fault
	d.heldHint = nil
}

// DisconnectWatchers closes all current subscriptions. A later Watch can
// subscribe again.
func (d *FakeDriver) DisconnectWatchers() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for w := range d.watchers {
		d.disconnect(w)
	}
	d.heldHint = nil
	d.watchFault = 0
}

func (d *FakeDriver) disconnect(w *fakeResourceWatch) {
	if _, ok := d.watchers[w]; ok {
		delete(d.watchers, w)
		w.stop()
		close(w.ch)
	}
}

func (d *FakeDriver) hint(handle loom.ResourceHandle) {
	switch d.watchFault {
	case FakeWatchDropNext:
		d.watchFault = 0
		return
	case FakeWatchDuplicateNext:
		d.watchFault = 0
		d.sendHint(handle)
	case FakeWatchReorderNextPair:
		if d.heldHint == nil {
			d.heldHint = &handle
			return
		}
		if d.heldHint.Key.Scope == handle.Key.Scope {
			d.sendHint(handle)
			handle = *d.heldHint
			d.heldHint = nil
			d.watchFault = 0
		}
	}
	d.sendHint(handle)
}

func (d *FakeDriver) sendHint(handle loom.ResourceHandle) {
	for w := range d.watchers {
		if w.scope == handle.Key.Scope {
			select {
			case w.ch <- cloneResourceHandle(handle):
			default: // a stalled subscriber never blocks backend work
			}
		}
	}
}
