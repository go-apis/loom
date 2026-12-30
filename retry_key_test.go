package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// holdsRetryKey arms an ordinary timer, due in an hour, under the key that the durable retry of an event would have.
func (r *deliveryRig) holdsRetryKey(service string, seq int64) (key string) {
	r.t.Helper()
	key = retryKey("notify", &Event{Service: service, GlobalSeq: seq})
	timerSchedule(r.t, r.Client, &recordClose{CommandBase{Namespace: "orders", AggregateID: uuid.New()}}, r.clock.Now().Add(time.Hour), key)
	return key
}

// plainTimerFires checks that the ordinary timer is there still, and fires.
func (r *deliveryRig) plainTimerFires() {
	r.t.Helper()
	if n := r.count(`loom_timers`, `AND command_type='RecordClose'`); n != 1 {
		r.t.Fatalf("%d ordinary timers, want 1", n)
	}
	r.fires(2 * time.Hour)
	if n := r.count(`loom_events`, `AND type='Closed'`); n != 1 || r.count(`loom_timers`) != 0 {
		r.t.Fatalf("the command of the timer ran %d times, and %d timers are left", n, r.count(`loom_timers`))
	}
}

// An ordinary timer whose key is that of a durable retry is no retry: the process reacts to the event, keeps no row for the
// timer's sake, and the timer fires.
func TestAPlainTimerSettlesNoDelivery(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		retry := &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
		for _, is := range []struct {
			name    string
			version int
			effects bool
			retry   *RetryPolicy
			events  []string
		}{
			// Paid is in the log before this instance leads, and "Paid later" comes after that. Each has a look at the store of its own, and
			// Billed has one for each kind of process.
			{"arms no retry", 0, false, nil, []string{"Paid", "Billed"}},
			{"has effects", 0, true, nil, []string{"Paid later", "Billed"}},
			{"has @retry", 0, false, retry, []string{"Paid", "Paid later", "Billed"}},
			{"declares version 1", 1, true, nil, []string{"Paid", "Billed"}},
			{"declares version 2", 2, true, nil, []string{"Billed"}},
		} {
			for _, event := range is.events {
				t.Run(fmt.Sprintf("a process that %s, %s", is.name, event), func(t *testing.T) {
					t.Parallel()
					event, led := strings.CutSuffix(event, " later")
					r := newDeliveryRig(t, store)
					r.retry = is.retry
					p := r.process(r.reaction(is.version, event))
					if !is.effects {
						p.Effects = nil
					}
					r.deploy(p)
					ran := fmt.Sprintf("%s@%d", event, is.version)
					if event == "Billed" {
						r.holdsRetryKey("billing", 8)
						r.ok(r.deliver(8, event))
						r.ran(ran)
						r.ok(r.deliver(8, event)) // handled by now
						r.ran()
					} else {
						if led {
							r.pay()
							r.step(ran)
						}
						seq := r.pay()
						r.holdsRetryKey("shop", seq)
						r.step(ran)
						r.passed(seq)
					}
					r.kept(0)
					r.letters(0)
					r.counts() // no delivery is unfinished
					r.plainTimerFires()
				})
			}
		}
		t.Run("a delivery that a build before began", func(t *testing.T) {
			t.Parallel()
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(1, "Paid")))
			r.say = killed
			seq := r.pay()
			r.stepDies("Paid@1")
			r.holdsRetryKey("shop", seq)
			r.say = nil
			// The current version does not react to it, so only the row says that it is under way.
			r.deploy(r.process(r.reaction(2, "Closed"), r.reaction(1, "Paid")))
			r.step("Paid@1")
			r.kept(0)
			r.plainTimerFires()
		})
		t.Run("the row of a delivery", func(t *testing.T) {
			t.Parallel()
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(0, "Billed")))
			open := `INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at) VALUES ($1, 'notify', 'billing:8', 1, now())`
			r.exec(open)
			key := r.holdsRetryKey("billing", 8)
			// Nobody owns the row: the timer has nothing to do with it.
			r.ok(r.sweepDeliveriesNow(t.Context()))
			r.kept(0)
			// Nor has it with one that is settled, once the checkpoint has passed the event.
			r.exec(`INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at) VALUES ($1, 'notify', 'shop:3', -1, now())`)
			r.holdsRetryKey("shop", 3)
			r.ok(r.dropPassed(t.Context(), r.db, "notify", 3))
			r.kept(0)
			// And who cancels the timer has not canceled the retry of a delivery under way.
			r.exec(open)
			r.ok(r.Dispatch(t.Context(), WithKey(CancelTimer(&recordClose{CommandBase{Namespace: "orders", AggregateID: uuid.New()}}), key)))
			r.kept(1)
			if n := r.count(`loom_timers`); n != 1 {
				t.Fatalf("%d timers are left, want the one of the other event", n)
			}
		})
	})
}

// A retry cannot be armed under a key that an ordinary timer has. The timer stays, and the event becomes a dead letter that
// says why, and that a redrive runs.
func TestARetryWhoseKeyATimerHasIsADeadLetter(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, version := range []int{0, 1} {
			for _, event := range []string{"Paid", "Billed"} {
				for _, lease := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s@%d, waits for a lease %t", event, version, lease), func(t *testing.T) {
						t.Parallel()
						r := newDeliveryRig(t, store)
						if !lease {
							r.retry = &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
						}
						r.deploy(r.process(r.reaction(version, event)))
						cause := NotYet("the gateway is away")
						if lease {
							cause = &effectSubmissionPending{doubt: &EffectInDoubtError{Scope: "charge", Key: "invoice"}, until: r.clock.Now().Add(time.Minute)}
						}
						r.say = func(context.Context, int, *Event) error { return cause }
						ran := fmt.Sprintf("%s@%d", event, version)
						var key string
						if event == "Billed" {
							key = r.holdsRetryKey("billing", 8)
							r.ok(r.deliver(8, event))
							r.ran(ran)
						} else {
							seq := r.pay()
							key = r.holdsRetryKey("shop", seq)
							r.step(ran)
							r.passed(seq)
						}
						l := r.letters(1)[0]
						if l.Runner != "process:notify" || !strings.Contains(l.Error, key) || !strings.Contains(l.Error, cause.Error()) {
							t.Fatalf("the letter is of %s and says %q, want %q and %q", l.Runner, l.Error, key, cause)
						}
						r.plainTimerFires()
						r.say = nil
						r.waits()
						r.ok(r.RedriveDeadLetter(operator(t.Context(), "ada"), l.ID))
						r.ran(ran)
						r.letters(0)
						r.kept(0)
					})
				}
			}
		}
	})
}

// goneTimer deletes the timers just before the store is asked what has the key of a retry.
type goneTimer struct {
	Storage
	times int
}

type goneTimerTx struct {
	Tx
	s *goneTimer
}

func (s *goneTimer) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return goneTimerTx{tx, s}, err
}

func (tx goneTimerTx) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if tx.s.times > 0 && strings.HasPrefix(sql, `SELECT command_type, command FROM loom_timers`) {
		tx.s.times--
		if _, err := tx.Tx.Exec(ctx, `DELETE FROM loom_timers`); err != nil {
			panic(err)
		}
	}
	return tx.Tx.QueryRow(ctx, sql, args...)
}

// If the ordinary timer fires or is cancelled just as the retry finds its key taken, the retry is armed.
func TestARetryIsArmedOnceItsKeyIsFree(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		r := newDeliveryRig(t, store)
		r.retry = &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
		r.deploy(r.process(r.reaction(0, "Billed")))
		r.say = func(context.Context, int, *Event) error { return NotYet("later") }
		r.holdsRetryKey("billing", 8)
		gone := &goneTimer{Storage: r.db, times: 1}
		r.through(gone)
		r.ok(r.deliver(8, "Billed"))
		r.ran("Billed@0")
		r.letters(0)
		if n := r.count(`loom_timers`, `AND command_type='`+retryTimerType+`'`); n != 1 || gone.times != 0 {
			t.Fatalf("%d retries are armed, want 1", n)
		}
		r.say = nil
		r.fires(2*time.Minute, "Billed@0")
	})
}

// A process waits for the lease of an effect. Once its retry goes on it has the usual attempts on the spot, and one of them
// panics: the dead letter counts that one and those before it.
func TestAPanicCountsTheAttemptsBeforeIt(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for panics := 1; panics <= processRetries; panics++ {
			t.Run(fmt.Sprintf("in attempt %d", panics), func(t *testing.T) {
				t.Parallel()
				r := newDeliveryRig(t, store)
				r.deploy(r.process(r.reaction(0, "Paid")))
				r.say = func(context.Context, int, *Event) error {
					return &effectSubmissionPending{doubt: &EffectInDoubtError{Scope: "charge", Key: "invoice"}, until: r.clock.Now().Add(time.Minute)}
				}
				r.pay()
				r.step("Paid@0") // a wait for a lease is no attempt
				calls := 0
				r.say = func(context.Context, int, *Event) error {
					if calls++; calls == panics {
						panic("this one fails otherwise")
					}
					return errors.New("the gateway is away")
				}
				var ran []string
				for range panics {
					ran = append(ran, "Paid@0")
				}
				r.fires(2*time.Minute, ran...)
				l := r.letters(1)[0]
				if l.Attempts != panics || !strings.Contains(l.Error, "this one fails otherwise") {
					t.Fatalf("the letter counts %d attempts and says %q, want %d", l.Attempts, l.Error, panics)
				}
			})
		}
	})
}
