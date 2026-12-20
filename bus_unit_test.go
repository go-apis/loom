package loom

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func TestMemoryBusSubscriptionLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bus := NewMemoryBus()
		ctx, cancel := context.WithCancel(context.Background())
		var calls atomic.Int64
		if err := bus.Subscribe(ctx, "old", func(context.Context, *Envelope) error { calls.Add(1); return errors.New("old instance") }); err != nil {
			t.Fatal(err)
		}
		cancel()
		if err := bus.Subscribe(context.Background(), "live", func(context.Context, *Envelope) error { calls.Add(10); return nil }); err != nil {
			t.Fatal(err)
		}
		if err := bus.Publish(context.Background(), &Envelope{}); err != nil {
			t.Fatalf("stopped subscriber blocked live delivery: %v", err)
		}
		if calls.Load() != 10 {
			t.Fatalf("calls=%d", calls.Load())
		}
		synctest.Wait()
		bus.mu.RLock()
		defer bus.mu.RUnlock()
		if len(bus.subs) != 1 {
			t.Fatal("cancelled subscriber retained")
		}
	})
}

func TestMemoryBusRejectsCancelledSubscribeAndPublish(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	bus := NewMemoryBus()
	if err := bus.Subscribe(ctx, "cancelled", nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("subscribe=%v", err)
	}
	called := false
	_ = bus.Subscribe(context.Background(), "live", func(context.Context, *Envelope) error { called = true; return nil })
	if err := bus.Publish(ctx, &Envelope{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("publish=%v", err)
	}
	if called {
		t.Fatal("called on cancelled publish")
	}
}

func TestMemoryBusHandlerErrorIsReturned(t *testing.T) {
	bus := NewMemoryBus()
	broken := errors.New("redeliver")
	_ = bus.Subscribe(context.Background(), "first", func(context.Context, *Envelope) error { return broken })
	_ = bus.Subscribe(context.Background(), "second", func(context.Context, *Envelope) error { t.Error("delivered past failure"); return nil })
	if err := bus.Publish(context.Background(), &Envelope{}); !errors.Is(err, broken) {
		t.Fatal(err)
	}
}

func TestMemoryBusConcurrentCancellationAndPublish(t *testing.T) {
	bus := NewMemoryBus()
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for range 100 {
				ctx, cancel := context.WithCancel(context.Background())
				_ = bus.Subscribe(ctx, "consumer", func(context.Context, *Envelope) error { return nil })
				_ = bus.Publish(context.Background(), &Envelope{})
				cancel()
			}
		})
	}
	wg.Wait()
}

func TestMemoryBusWithoutActiveSubscribersIsNonDurable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewMemoryBus()
		if err := b.Publish(context.Background(), &Envelope{Type: "before registration"}); err != nil {
			t.Fatal(err)
		}
		life, cancel := context.WithCancel(context.Background())
		_ = b.Subscribe(life, "old", func(context.Context, *Envelope) error { t.Error("cancelled subscriber called"); return nil })
		cancel()
		synctest.Wait()
		if err := b.Publish(context.Background(), &Envelope{Type: "after cancellation"}); err != nil {
			t.Fatal(err)
		}
		seen := 0
		_ = b.Subscribe(context.Background(), "new", func(context.Context, *Envelope) error { seen++; return nil })
		if seen != 0 {
			t.Fatal("MemoryBus unexpectedly replayed prior messages")
		}
		if err := b.Publish(context.Background(), &Envelope{Type: "new delivery"}); err != nil {
			t.Fatal(err)
		}
		if seen != 1 {
			t.Fatalf("live deliveries=%d", seen)
		}
	})
}

func TestMemoryBusPublishHoldsSnapshotDuringRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bus := &MemoryBus{subs: make([]*memorySubscription, 0, 4)}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var calls []string
		subscribe := func(ctx context.Context, name string, handler func()) {
			t.Helper()
			if err := bus.Subscribe(ctx, name, func(context.Context, *Envelope) error {
				calls = append(calls, name)
				if handler != nil {
					handler()
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		subscribe(ctx, "first", func() {
			// Append into the spare capacity of the original backing array.
			subscribe(t.Context(), "appended", nil)
			cancel()
			synctest.Wait() // remove first while Publish still traverses its snapshot
			subscribe(t.Context(), "late", nil)
		})
		subscribe(t.Context(), "second", nil)
		if err := bus.Publish(t.Context(), &Envelope{}); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(calls, []string{"first", "second"}) {
			t.Fatalf("snapshot deliveries: %v", calls)
		}
	})
}
