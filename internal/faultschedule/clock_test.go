package faultschedule

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestClockWaitsForWhatATickStarted(t *testing.T) {
	c := NewClock(time.Unix(1000, 0))
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	var ticks, done atomic.Int64
	c.Go(ctx, func(ctx context.Context) {
		tick := c.NewTicker(ctx, time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C():
				ticks.Add(1)
				c.Go(ctx, func(context.Context) {
					time.Sleep(5 * time.Millisecond) // slow work, which the clock must not outrun
					done.Add(1)
				})
			}
		}
	})
	for want := int64(1); want <= 5; want++ {
		if err := c.Advance(time.Second); err != nil {
			t.Fatal(err)
		}
		if ticks.Load() != want || done.Load() != want || c.Handled(time.Second) != int(want) {
			t.Fatalf("after %ds: %d ticks, %d done, %d handled", want, ticks.Load(), done.Load(), c.Handled(time.Second))
		}
	}
	if !c.Ticking(time.Second) {
		t.Fatal("the ticker is not seen")
	}
	stop()
	if err := c.Advance(time.Hour); err != nil { // the stopped goroutine holds nothing up
		t.Fatal(err)
	}
	if ticks.Load() != 5 || c.Ticking(time.Second) {
		t.Fatalf("%d ticks after the stop", ticks.Load())
	}
}

func TestClockDeadlines(t *testing.T) {
	c := NewClock(time.Unix(1000, 0))
	outer, cancel := c.WithDeadline(t.Context(), c.Now().Add(2*time.Second))
	defer cancel()
	inner, cancelInner := context.WithCancel(outer)
	defer cancelInner()
	if err := c.Advance(2*time.Second - 1); err != nil || outer.Err() != nil {
		t.Fatalf("early: %v, %v", outer.Err(), err)
	}
	// A parked goroutine that heeds its deadline is waited for once that
	// passes, and one that does not is not.
	var woke atomic.Bool
	entered := make(chan struct{})
	never := make(chan struct{})
	defer close(never)
	c.Go(outer, func(ctx context.Context) {
		call, cancel := c.WithDeadline(ctx, c.Now().Add(1))
		defer cancel()
		defer c.Park(call, true)()
		close(entered)
		<-call.Done()
		time.Sleep(5 * time.Millisecond)
		woke.Store(errors.Is(call.Err(), context.DeadlineExceeded))
	})
	c.Go(outer, func(ctx context.Context) {
		defer c.Park(ctx, false)()
		<-never
	})
	<-entered
	if err := c.Advance(1); err != nil {
		t.Fatal(err)
	}
	if !woke.Load() {
		t.Fatal("the clock did not wait for the call its deadline ended")
	}
	<-inner.Done()
	if !errors.Is(outer.Err(), context.DeadlineExceeded) || !errors.Is(inner.Err(), context.DeadlineExceeded) {
		t.Fatalf("ended with %v and %v", outer.Err(), inner.Err())
	}
	parent, cancelParent := context.WithCancel(t.Context())
	child, cancelChild := c.WithDeadline(parent, c.Now().Add(time.Second))
	defer cancelChild()
	cancelParent()
	<-child.Done()
	if !errors.Is(child.Err(), context.Canceled) {
		t.Fatalf("canceled with %v", child.Err())
	}
}
