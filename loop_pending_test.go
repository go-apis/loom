package loom

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
)

// LoopDue reports an event as pending from its append until a look consumes
// it, as that look is told, on a clock that stands still between them.
func TestProductGapG23(t *testing.T) {
	for _, store := range w04bStores {
		t.Run(store, func(t *testing.T) {
			ctx := t.Context()
			c := workflowClient(t, store)
			clock := faultschedule.NewClock(time.Now().UTC().Truncate(time.Microsecond))
			c.db = &workflowTestStorage{workflowTestSQL{c.db, clock, c.pool == nil}, c.db}
			c.clock = runnerClock{clock}

			ref := ChildRef{"Item", "ns", uuid.New()}
			pending := func(step string, want bool) LoopDue {
				t.Helper()
				d, ok := w04Due(t, c, ref)
				if !ok || d.EventPending != want {
					t.Fatalf("%s: found=%t pending=%t, want %t: %+v", step, ok, d.EventPending, want, d)
				}
				return d
			}
			// look makes the one look that is due after d. LoopDue must say before
			// it, and while it runs, what the look is told.
			look := func(step string, d time.Duration, during func() error) {
				t.Helper()
				if err := clock.Advance(d); err != nil {
					t.Fatal(err)
				}
				before, _ := w04Due(t, c, ref)
				looks := 0
				c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
					looks++
					if told := LookingAt(ctx); told.Event != before.EventPending {
						t.Errorf("%s: the look was told Event=%t, LoopDue said %t", step, told.Event, before.EventPending)
					}
					pending(step+", during the look", before.EventPending)
					if during != nil {
						return nil, during()
					}
					return nil, nil
				}
				if n, err := c.lookDue(ctx, 1); err != nil || n != 1 || looks != 1 {
					t.Fatalf("%s: claimed %d, made %d looks, err=%v", step, n, looks, err)
				}
			}
			tied := func(step string) {
				t.Helper()
				if d := pending(step, true); !d.Event.Equal(d.Looked) {
					t.Fatalf("%s: event at %s and look at %s do not tie", step, d.Event, d.Looked)
				}
			}

			w04bAppend(t, c, ref.ID, 1)
			pending("first event", true)
			look("first look", 0, nil)
			pending("first event consumed", false)

			w04bAppend(t, c, ref.ID, 2)
			w04bAppend(t, c, ref.ID, 3)
			tied("events after the look, same time")

			look("failed look", LoopSoon, func() error { return errors.New("kiln is cold") })
			if d := pending("after a failed look", true); d.Failures != 1 {
				t.Fatalf("the look did not fail: %+v", d)
			}
			look("look at both events", LoopEvery, nil)
			pending("both events consumed", false)

			// An event that lands while a look runs is not that look's.
			look("look with an arrival", LoopEvery, func() error { w04bAppend(t, c, ref.ID, 4); return nil })
			tied("event during the look, same time")
			look("look at the arrival", LoopSoon, nil)
			pending("arrival consumed", false)

			// A wake is no event.
			if err := c.WakeLoop(ctx, ref.Aggregate, ref.Namespace, ref.ID); err != nil {
				t.Fatal(err)
			}
			pending("wake alone", false)
			look("woken look", 0, nil)
			pending("wake consumed", false)
		})
	}
}
