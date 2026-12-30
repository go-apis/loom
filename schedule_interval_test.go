package loom

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

// A schedule keeps the fraction of a second in its interval, and none is so
// short that the timer runner does nothing but fire it.
func TestProductGapG12(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, every := range []time.Duration{
			time.Nanosecond, time.Microsecond, 250 * time.Millisecond, 999_999 * time.Microsecond, time.Second,
			1100 * time.Millisecond, 1500 * time.Millisecond, 25*time.Hour + 1234567*time.Microsecond,
		} {
			t.Run("advances by "+every.String(), func(t *testing.T) {
				// Whole microseconds are what a store holds.
				step := max(every, time.Microsecond)
				at := time.Date(2026, 1, 2, 3, 4, 5, 678_901_000, time.UTC)
				clock := faultschedule.New(1, at).Clock()
				c, _, closeStore, err := newWorkflowTestClient(Config{
					DB: store.DB, SQLitePath: store.SQLitePath, Registry: snapshotDispatchRegistry(0), Generation: -1,
				}, clock)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = closeStore() })
				if err := c.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				calls := 0
				if err := c.Every("fraction "+every.String(), every, func(context.Context) error { calls++; return nil }); err != nil {
					t.Fatal(err)
				}
				if err := c.ensureSchedules(t.Context()); err != nil {
					t.Fatal(err)
				}
				fire := func(want int) {
					t.Helper()
					if n, err := c.fireDueTimers(t.Context(), 50); n != want || err != nil {
						t.Fatalf("fired %d at %s (%v), want %d", n, clock.Now(), err, want)
					}
				}
				for tick := 1; tick <= 5; tick++ {
					fire(1)
					fire(0) // not due again before its interval
					status, err := c.schedules(t.Context())
					if err != nil || len(status) != 1 || status[0].NextAt == nil {
						t.Fatalf("schedules = %+v, %v", status, err)
					}
					if got := status[0].NextAt.Sub(at); got != step {
						t.Fatalf("deadline %d advanced by %s, want %s", tick, got, step)
					}
					if calls != tick {
						t.Fatalf("called %d times after %d ticks", calls, tick)
					}
					if step > time.Microsecond {
						if err := clock.Advance(step - time.Microsecond); err != nil {
							t.Fatal(err)
						}
						fire(0) // nor a microsecond early
					}
					if err := clock.Advance(time.Microsecond); err != nil {
						t.Fatal(err)
					}
					at = at.Add(step)
				}
			})
		}

		for _, every := range []time.Duration{time.Nanosecond, time.Microsecond, 250 * time.Millisecond} {
			t.Run("no busy loop at "+every.String(), func(t *testing.T) {
				c := openResourceTest(t, Config{
					DB: store.DB, SQLitePath: store.SQLitePath, Registry: snapshotDispatchRegistry(0), Generation: -1,
				})
				if err := c.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				var calls atomic.Int64
				if err := c.Every("busy "+every.String(), every, func(context.Context) error { calls.Add(1); return nil }); err != nil {
					t.Fatal(err)
				}
				ctx, stop := context.WithCancel(t.Context())
				defer stop()
				const poll = 200 * time.Millisecond
				began := time.Now()
				if err := c.Start(ctx, poll); err != nil {
					t.Fatal(err)
				}
				time.Sleep(5 * poll)
				got := calls.Load()
				// A poll fires it when it is due, and once more at most.
				if limit := 2 * (int64(time.Since(began)/poll) + 2); got < 2 || got > limit {
					t.Fatalf("called %d times in %s, want 2 to %d", got, time.Since(began), limit)
				}
			})
		}
	})
}
