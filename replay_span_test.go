package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/internal/replay"
)

// opens captures the order as r's store has it, and opens a replay of it with these processes on a
// store of its own. What r is set to applies to the replay too: say, ladder and reconcile.
func (r *deliveryRig) opens(id uuid.UUID, processes ...*ReactorDef) (*Client, *replay.Driver) {
	r.t.Helper()
	return r.opensWith(func(*Config) {}, id, processes...)
}

// opensWith is opens with what set changes of the replay's configuration.
func (r *deliveryRig) opensWith(set func(*Config), id uuid.UUID, processes ...*ReactorDef) (*Client, *replay.Driver) {
	r.t.Helper()
	ctx := r.t.Context()
	f, err := r.CaptureFixture(ctx, CaptureOptions{Aggregate: "Order", Namespace: "ns", ID: id, At: r.clock.Now()})
	if err != nil {
		r.t.Fatal(err)
	}
	cfg, own := r.config(processes...), r.store.Another(r.t)
	cfg.DB, cfg.SQLitePath = own.DB, own.SQLitePath
	set(&cfg)
	c, d, err := newReplayClient(ctx, cfg, f)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() {
		if err := c.Close(context.Background()); err != nil {
			r.t.Errorf("closing a replay: %v", err)
		}
	})
	return c, d
}

// replays runs a replay for span, which takes it no longer than ten real seconds.
func (r *deliveryRig) replays(d *replay.Driver, span time.Duration) {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(r.t.Context(), 10*time.Second)
	defer cancel()
	if err := d.Run(ctx, span); err != nil {
		r.t.Fatalf("running for %s: %v", span, err)
	}
}

// interposed calls before ahead of every statement that is not in a transaction, and fails the
// statement with the error that it answers. A simulated client has it below its clock.
type interposed struct {
	dbConn
	before func(sql string, args []any) error
}

func interpose(c *Client, before func(sql string, args []any) error) {
	s := c.db.(*workflowTestStorage)
	s.db = interposed{s.db, before}
}

func (q interposed) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if err := q.before(sql, args); err != nil {
		return nil, err
	}
	return q.dbConn.Exec(ctx, sql, args...)
}

func (q interposed) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	if err := q.before(sql, args); err != nil {
		return nil, err
	}
	return q.dbConn.Query(ctx, sql, args...)
}

func (q interposed) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if err := q.before(sql, args); err != nil {
		return workflowTestErrRow{err}
	}
	return q.dbConn.QueryRow(ctx, sql, args...)
}

// replayedOrder is the order that the tests below capture.
var replayedOrder = CommandBase{Namespace: "ns", AggregateID: uuid.MustParse("6f0c2d3e-7a51-4c0b-9b57-0d6a5c1e2f38")}

// paidOrder is a rig whose order was paid for. Its process has not come to that yet. What that fails at is
// redriven by the ladder, or tried again by a timer if there is none.
func paidOrder(t *testing.T, store e2e.ResourceStore, ladder ...time.Duration) *deliveryRig {
	t.Helper()
	r := newDeliveryRig(t, store)
	if r.ladder = ladder; ladder == nil {
		r.retry = &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
	}
	r.deploy(r.process(r.reaction(1, "Paid", "Closed")))
	if err := r.Dispatch(t.Context(), &recordPaid{replayedOrder}); err != nil {
		t.Fatal(err)
	}
	return r
}

// closing answers Paid with a command, and tells when in the replay it had which event.
func (r *deliveryRig) closing(d **replay.Driver) (p *ReactorDef, reacted func(want ...string)) {
	p = r.process(r.reaction(1, "Paid", "Closed"))
	var got []string
	start := r.clock.Now().Truncate(time.Microsecond)
	p.React = func(_ context.Context, evt *Event) ([]Command, error) {
		got = append(got, fmt.Sprintf("%s after %s", evt.Type, (*d).Now().Sub(start)))
		if evt.Type == "Paid" {
			return []Command{&recordClose{replayedOrder}}, nil
		}
		return nil, nil
	}
	return p, func(want ...string) {
		r.t.Helper()
		if !slices.Equal(got, want) {
			r.t.Errorf("reactions %q, want %q", got, want)
		}
	}
}

// dueLetters parks so many commands that close the order. Their turn on the ladder is now.
func dueLetters(r *deliveryRig, letters int) {
	r.t.Helper()
	for i := range letters {
		execResource(r.t, r.Client, `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, redrive_at)
			VALUES ('shop', 'timer', $1, 'x', 1, now())`,
			fmt.Appendf(nil, `{"timer_key":"t%d","command_type":"RecordClose","command_version":1,"command":{"namespace":"ns","aggregate_id":"%s"}}`, i, replayedOrder.AggregateID))
	}
}

// TestReplayEndsAtItsSpan: Run ends at the time it was asked for, whatever the span, and nothing
// that was due by then is left, nor what that led to.
func TestReplayEndsAtItsSpan(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("any span", func(t *testing.T) {
			r := paidOrder(t, store)
			r.clock.Jump(300 * time.Nanosecond) // the time of a capture need not be a whole microsecond
			_, d := r.opens(replayedOrder.AggregateID)
			start := d.Now()
			var past time.Duration
			for _, span := range []time.Duration{0, 1, 999, time.Microsecond, time.Second + 1, time.Second + 999, 36*time.Hour + 1500} {
				r.replays(d, span)
				past += span - span%time.Microsecond
				if got := d.Now().Sub(start); got != past {
					t.Errorf("after a run for %d ns the replay is at %s, want %s", span, got, past)
				}
			}
			// The clock goes 292 years, and no further.
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if err := d.Run(ctx, math.MaxInt64); err == nil || d.Now().Sub(start) != past {
				t.Errorf("a run past the end of the clock: %v, at %s", err, d.Now())
			}
			r.replays(d, math.MaxInt64-past-time.Microsecond)
			if left := math.MaxInt64 - d.Now().Sub(start); left < 0 || left > 2*time.Microsecond {
				t.Errorf("the longest run ended %s before the end of the clock", left)
			}
			if err := d.Run(t.Context(), -1); err == nil {
				t.Error("it ran backwards")
			}
		})

		t.Run("what a redrive at the end led to", func(t *testing.T) {
			r := paidOrder(t, store, time.Minute)
			r.say = closedBank
			r.step("Paid@1", "Paid@1", "Paid@1")
			r.letters(1)
			var d *replay.Driver
			p, reacted := r.closing(&d)
			_, d = r.opens(replayedOrder.AggregateID, p)
			r.replays(d, time.Minute)
			reacted("Paid after 1m0s", "Closed after 1m0s")
		})

		// The runner of batches fails after it has run a command, and before it could note that.
		t.Run("what a step led to that failed", func(t *testing.T) {
			r := paidOrder(t, store)
			r.step("Paid@1")
			if _, err := r.EnqueueBatch(t.Context(), "ns", []Command{&recordClose{replayedOrder}}); err != nil {
				t.Fatal(err)
			}
			c, d := r.opens(replayedOrder.AggregateID, r.process(r.reaction(1, "Paid", "Closed")))
			s := c.db.(*workflowTestStorage)
			s.store = &failsToMark{Storage: s.store, times: 1}
			r.replays(d, 0)
			r.ran("Closed@1")
			rec, err := d.Record(t.Context())
			if err != nil || len(rec.Failures) != 1 || rec.Failures[0].Runner != "batches" {
				t.Errorf("failures %+v, %v", rec.Failures, err)
			}
		})

		// One timer whose row cannot be removed does not keep the others from firing.
		t.Run("timers beside one that fails", func(t *testing.T) {
			r := paidOrder(t, store)
			r.step("Paid@1")
			c, d := r.opens(replayedOrder.AggregateID, r.process(r.reaction(1, "Paid", "Closed")))
			for i := range 3 { // each to an order of its own, as those to one instance wait for each other
				cmd := &recordClose{CommandBase{Namespace: "ns", AggregateID: uuid.New()}}
				if err := c.Schedule(t.Context(), WithKey(At(cmd, d.Now().Add(time.Second)), fmt.Sprint("timer", i))); err != nil {
					t.Fatal(err)
				}
			}
			interpose(c, func(sql string, args []any) error {
				if strings.Contains(sql, "loom_timers") && strings.Contains(sql, "UPDATE") && slices.Contains(args, any("timer0")) {
					return errors.New("the row of timer0 is out of reach")
				}
				return nil
			})
			r.replays(d, time.Second)
			if n := countResource(t, c, `SELECT count(*) FROM loom_timers`); n != 1 {
				t.Errorf("%d timers are left, want the one that fails", n)
			}
			r.ran("Closed@1", "Closed@1")
		})
	})
}

// TestReplaySweepsAllThatIsDue: a sweep of the watchdog takes a page. A run ends once nothing is left for another, also of
// what is behind letters that somebody else has.
func TestReplaySweepsAllThatIsDue(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// One sweep takes 50.
		t.Run("more letters than a sweep takes", func(t *testing.T) {
			r := paidOrder(t, store, time.Minute)
			r.step("Paid@1")
			const letters = 51
			dueLetters(r, letters)
			c, d := r.opens(replayedOrder.AggregateID, r.process(r.reaction(1, "Paid", "Closed")))
			r.replays(d, 0)
			if left, err := c.DeadLetters(t.Context(), 0); err != nil || len(left) != 0 {
				t.Errorf("%d letters that were due are left, %v", len(left), err)
			}
			r.ran(slices.Repeat([]string{"Closed@1"}, letters)...)
		})

		// The live store redrives the first 50 of them when they are captured.
		t.Run("a letter behind 50 that are claimed", func(t *testing.T) {
			r := paidOrder(t, store, time.Minute)
			r.step("Paid@1")
			dueLetters(r, 51)
			execResource(t, r.Client, `UPDATE loom_dead_letters SET redrive_claim='live', redriving_until=now() + make_interval(secs => 120)
				WHERE id < (SELECT max(id) FROM loom_dead_letters)`)
			c, d := r.opens(replayedOrder.AggregateID, r.process(r.reaction(1, "Paid", "Closed")))
			r.replays(d, 0)
			r.ran("Closed@1")
			r.replays(d, 2*time.Minute)
			if n := countResource(t, c, `SELECT count(*) FROM loom_dead_letters`); n != 0 {
				t.Errorf("%d letters are left after their claims lapsed", n)
			}
			r.ran(slices.Repeat([]string{"Closed@1"}, 50)...)
		})

		// Each redrive of the first 50 finds that others were faster. The clock of a replay stands still between the sweeps.
		t.Run("a letter behind 50 that lose their delivery", func(t *testing.T) {
			r := paidOrder(t, store, time.Minute)
			r.say = closedBank
			r.step("Paid@1", "Paid@1", "Paid@1")
			for range 49 {
				r.exec(`INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts)
					SELECT service, runner, envelope, error, attempts FROM loom_dead_letters WHERE service=$1 ORDER BY id LIMIT 1`)
			}
			dueLetters(r, 1)
			r.exec(`UPDATE loom_dead_letters SET redrive_at=now() WHERE service=$1`)
			_, d := r.opens(replayedOrder.AggregateID, r.process(r.reaction(1, "Paid", "Closed")))
			lost, closed := 0, 0
			r.say = func(_ context.Context, _ int, evt *Event) error {
				if evt.Type == "Closed" {
					closed++
					return nil
				}
				lost++
				return fmt.Errorf("moved: %w", ErrDeliveryLost)
			}
			r.replays(d, 0)
			if lost != 50 || closed != 1 {
				t.Errorf("%d redrives were lost, and the letter behind them ran %d times", lost, closed)
			}
			r.replays(d, 3*time.Second) // and they have another turn each second
			if lost != 200 || closed != 1 {
				t.Errorf("%d redrives were lost after 3 s, and the letter behind them ran %d times", lost, closed)
			}
		})

		// One sweep tells a hook of 100. Nothing else is due that would bring another sweep, and
		// the ladder, which comes first, fails each time.
		const due = 201
		for hook, row := range map[string]func(r *deliveryRig, i int){
			"OnDeadLetter": func(r *deliveryRig, _ int) {
				execResource(t, r.Client, `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('shop', 'process:notify', $1, 'x', 1)`,
					fmt.Appendf(nil, `{"service":"shop","namespace":"ns","aggregate_type":"Order","aggregate_id":"%s"}`, replayedOrder.AggregateID))
			},
			"OnEffectInDoubt": func(r *deliveryRig, i int) {
				execResource(t, r.Client, `INSERT INTO loom_effects (service, scope, key, status, in_doubt_at) VALUES ('shop', 'process:notify/shop:1', $1, 'running', now())`,
					fmt.Sprint("charge/", i))
			},
		} {
			t.Run("more for "+hook+" than a sweep takes", func(t *testing.T) {
				r := paidOrder(t, store, time.Minute)
				r.step("Paid@1")
				for i := range due {
					row(r, i)
				}
				c, d := r.opensWith(func(cfg *Config) {
					cfg.OnDeadLetter = func(context.Context, DeadLetter) { t.Error("OnDeadLetter was called") }
					cfg.OnEffectInDoubt = func(context.Context, EffectRecord) { t.Error("OnEffectInDoubt was called") }
				}, replayedOrder.AggregateID, r.process(r.reaction(1, "Paid", "Closed")))
				var failed atomic.Int64
				interpose(c, func(sql string, _ []any) error {
					if strings.Contains(sql, "redrives, redrive_at FROM loom_dead_letters") {
						failed.Add(1)
						return errors.New("the ladder is out of reach")
					}
					return nil
				})
				r.replays(d, 0)
				rec, err := d.Record(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				refused := 0
				for _, call := range rec.Refused {
					if call.Kind == "hook."+hook {
						refused += call.Count
					}
				}
				if refused != due {
					t.Errorf("%d calls refused, want %d", refused, due)
				}
				if failed.Load() == 0 {
					t.Error("the ladder never failed, so this shows nothing of a sweep whose ladder does")
				}
			})
		}
	})
}

// TestReplayWaitsForClaims: what a process of the live store had claimed when an instance was captured
// goes on in the replay once the claim lapses, and not at the next time that something else is due.
// TestReplayRunsBatchesAsLive has the batches.
func TestReplayWaitsForClaims(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// A letter is redriven in the live store when it is captured. Its claim lapses.
		t.Run("a letter that was being redriven", func(t *testing.T) {
			r := paidOrder(t, store, time.Minute)
			r.say = closedBank
			r.step("Paid@1", "Paid@1", "Paid@1")
			r.clock.Jump(time.Minute)
			execResource(t, r.Client, `UPDATE loom_dead_letters SET redrive_claim='gone', redriving_until=now() + make_interval(secs => 120)`)
			var d *replay.Driver
			p, reacted := r.closing(&d)
			_, d = r.opens(replayedOrder.AggregateID, p)
			r.replays(d, 10*time.Minute)
			reacted("Paid after 2m0s", "Closed after 2m0s")
		})

		// A timer fires in the live store when the order is captured. The replay has it when its claim lapses.
		t.Run("a timer that was firing", func(t *testing.T) {
			r := paidOrder(t, store)
			r.say = closedBank
			r.step("Paid@1", "Paid@1", "Paid@1")
			var d *replay.Driver
			p := r.process(r.reaction(1, "Paid"))
			r.say = func(context.Context, int, *Event) error { _, d = r.opens(replayedOrder.AggregateID, p); return nil }
			r.fires(time.Minute, "Paid@1")
			start, at := d.Now(), []time.Duration(nil)
			r.say = func(context.Context, int, *Event) error { at = append(at, d.Now().Sub(start)); return nil }
			r.replays(d, 10*time.Minute)
			if !slices.Equal(at, []time.Duration{timerLease}) {
				t.Errorf("it fired after %v, want %s", at, timerLease)
			}
		})
	})
}

// failsToMark fails the first transactions that would note how an item of a batch ended, as if
// the process had died there.
type failsToMark struct {
	Storage
	times int
}

type failsToMarkTx struct {
	Tx
	s *failsToMark
}

func (s *failsToMark) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return failsToMarkTx{tx, s}, err
}

func (tx failsToMarkTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if tx.s.times > 0 && strings.Contains(sql, "UPDATE loom_batch_items SET status=$4") {
		tx.s.times--
		return nil, errors.New("the store went away")
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

// TestReplayRunsBatchesAsLive: batches that were interrupted go on in a replay as they do in the
// store they were captured from, at the same times but for the poll of the live runner.
func TestReplayRunsBatchesAsLive(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx, r := t.Context(), newDeliveryRig(t, store)
		id := uuid.New()
		var now func() time.Time
		start := r.clock.Now()
		reacts := func() (*ReactorDef, *[]time.Duration) {
			p, times := r.process(r.reaction(1, "Closed")), &[]time.Duration{}
			p.React = func(context.Context, *Event) ([]Command, error) {
				*times = append(*times, now().Sub(start))
				return nil, nil
			}
			return p, times
		}
		p, live := reacts()
		now = r.clock.Now
		r.deploy(p)
		enqueue := func(items int) uuid.UUID {
			cmds := make([]Command, items)
			for i := range cmds {
				cmds[i] = &recordClose{CommandBase{Namespace: "ns", AggregateID: id}}
			}
			b, err := r.EnqueueBatch(ctx, "ns", cmds)
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
		if err := r.Dispatch(ctx, &recordPaid{CommandBase{Namespace: "ns", AggregateID: id}}); err != nil {
			t.Fatal(err)
		}
		if _, err := r.take(ctx); err != nil {
			t.Fatal(err)
		}
		// v0.223.0 stopped after the last item of one and before it completed the batch. Another
		// process has just died at the second item of two, and one 30 seconds ago. One waits.
		settled, half, claimed, waiting := enqueue(1), enqueue(2), enqueue(1), enqueue(1)
		execResource(t, r.Client, `UPDATE loom_batch_items SET status='done' WHERE batch_id=$1 OR batch_id=$2 AND seq=0`, settled, half)
		execResource(t, r.Client, `UPDATE loom_batches SET done=1 WHERE id=$1 OR id=$2`, settled, half)
		execResource(t, r.Client, `UPDATE loom_batch_items SET status='working', claimed_at=now() WHERE batch_id=$1 AND seq=1`, half)
		execResource(t, r.Client, `UPDATE loom_batch_items SET status='working', claimed_at=now() - make_interval(secs => 30) WHERE batch_id=$1`, claimed)

		q, replayed := reacts()
		c, d := r.opens(id, q)
		// Each of the two is interrupted once more: at the item that waits, once its command has run.
		for _, s := range []*workflowTestStorage{r.db.(*workflowTestStorage), c.db.(*workflowTestStorage)} {
			s.store = &failsToMark{Storage: s.store, times: 1}
		}

		const poll = time.Second
		failed := 0
		for range 5 * time.Minute / poll {
			for {
				n, err := r.batchTurn(ctx)
				if err != nil {
					failed++
				}
				if n == 0 {
					break
				}
			}
			if _, err := r.take(ctx); err != nil {
				t.Fatal(err)
			}
			r.clock.Jump(poll)
		}
		now = d.Now
		r.replays(d, 0)
		if b, err := c.GetBatch(ctx, settled); err != nil || b.Status != "completed" {
			t.Errorf("the batch with every item settled: %+v, %v", b, err)
		}
		r.replays(d, 5*time.Minute)

		if failed != 1 || len(*live) != 4 {
			t.Fatalf("live: %d failures, commands at %v", failed, *live)
		}
		if len(*replayed) != len(*live) {
			t.Fatalf("the replay ran the commands at %v, live they ran at %v", *replayed, *live)
		}
		for i, at := range *live {
			if early := at - (*replayed)[i]; early < 0 || early > poll {
				t.Errorf("command %d ran at %s in the replay, live at %s", i, (*replayed)[i], at)
			}
		}
		for name, b := range map[string]uuid.UUID{"settled": settled, "half": half, "claimed": claimed, "waiting": waiting} {
			was, err := r.GetBatch(ctx, b)
			if err != nil {
				t.Fatal(err)
			}
			is, err := c.GetBatch(ctx, b)
			if err != nil {
				t.Fatal(err)
			}
			if was.Status != "completed" || is.Status != was.Status || is.Done != was.Done || is.Failed != was.Failed {
				t.Errorf("batch %s: %+v in the replay, %+v live", name, is, was)
			}
		}
	})
}

// TestReplayRunsCommandsThatNameTheirTarget: only CommandTarget says where some commands go. A replay
// has those of a batch and those that a timer parked too, each at its time, and none of another instance.
func TestReplayRunsCommandsThatNameTheirTarget(t *testing.T) {
	configs := map[string]struct {
		config  func(e2e.ResourceStore) Config
		command func(ns string, id uuid.UUID) Command
	}{
		"by hand": {bareConfig, func(ns string, id uuid.UUID) Command { return &bareNote{ns, id, "note"} }},
		"override": {overriddenConfig, func(ns string, id uuid.UUID) Command {
			return overridden(timerNote{CommandBase: CommandBase{id, ns}, Name: "note"}, uuid.New())
		}},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, kind := range configs {
			t.Run(name, func(t *testing.T) {
				ctx, clock, id := t.Context(), faultschedule.NewClock(deliveryNow()), uuid.New()
				config := func() Config {
					own := store.Another(t)
					cfg := kind.config(own)
					cfg.RedriveLadder = []time.Duration{time.Minute}
					return cfg
				}
				live := openTimerTest(t, config(), clock)
				t.Cleanup(func() { _ = live.Close(context.Background()) })
				ours, others := kind.command("ns", id), kind.command("ns", uuid.New())
				for _, cmd := range []Command{ours, others, kind.command("another", id)} {
					if err := live.Dispatch(ctx, cmd); err != nil {
						t.Fatal(err)
					}
				}
				batch, err := live.EnqueueBatch(ctx, "ns", []Command{ours, ours})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := live.EnqueueBatch(ctx, "ns", []Command{others, kind.command("another", id)}); err != nil {
					t.Fatal(err)
				}
				// The process has just died at the first of the two.
				execResource(t, live, `UPDATE loom_batch_items SET status='working', claimed_at=now() WHERE batch_id=$1 AND seq=0`, batch)
				for i, cmd := range []Command{ours, others} {
					raw, err := json.Marshal(cmd)
					if err != nil {
						t.Fatal(err)
					}
					if err := live.parkTimer(ctx, live.db, fmt.Sprint("timer", i), cmd.LoomCommand(), 1, raw, live.workflowNow(), errors.New("x"), nil); err != nil {
						t.Fatal(err)
					}
				}

				f, err := live.CaptureFixture(ctx, CaptureOptions{Aggregate: "Lease", Namespace: "ns", ID: id, At: clock.Now()})
				if err != nil {
					t.Fatal(err)
				}
				for table, want := range map[string]int{"loom_batches": 1, "loom_batch_items": 2, "loom_dead_letters": 1} {
					if n := len(f.Tables[table]); n != want {
						t.Errorf("%d rows of %s are captured, want %d", n, table, want)
					}
				}
				c, d, err := newReplayClient(ctx, config(), f)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = c.Close(context.Background()) })
				// The one that waits runs now, that of the letter after a minute, and the claimed one once its claim lapses.
				events := 1
				for _, span := range []time.Duration{0, time.Minute, time.Minute + time.Microsecond} {
					if err := d.Run(ctx, span); err != nil {
						t.Fatal(err)
					}
					events++
					if n := countResource(t, c, `SELECT count(*) FROM loom_events`); n != events {
						t.Errorf("%d events after another %s, want %d", n, span, events)
					}
				}
				if b, err := c.GetBatch(ctx, batch); err != nil || b == nil || b.Status != "completed" || b.Done != 2 {
					t.Errorf("the batch: %+v, %v", b, err)
				}
			})
		}
	})
}
