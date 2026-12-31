package loom

import (
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/google/uuid"
)

// heldLedgers are two instances of the service of the timer tests, with two ledgers. A command with a gate waits there when
// a timer fires it, before it is dispatched: so nothing of it is in the store, and it holds no writer.
func heldLedgers(t *testing.T, store e2e.ResourceStore, timeout time.Duration, held string) (c, second *Client, clock *faultschedule.Clock, gate *closeGate) {
	cfg, books := timerConfig(store), lawRegistry("", &ledgerlaws.Rules{})
	cfg.Registry.Ledgers, cfg.Registry.Events = books.Ledgers, append(cfg.Registry.Events, books.Events...)
	cash := cfg.Registry.Ledgers[0]
	for i := range cash.Transfers {
		cash.Transfers[i].Timeout = timeout
	}
	var open atomic.Bool // a client that opens asks each command for its fields
	def, clock := heldCommand(cash, held), faultschedule.NewClock(timerTestStart)
	empty := *def
	*def = func() Command {
		if open.Load() {
			gate.wait()
		}
		return empty()
	}
	c, second, gate = openTimerTest(t, cfg, clock), openTimerTest(t, cfg, clock), newCloseGate(t)
	open.Store(true)
	return c, second, clock, gate
}

// heldTimers are two instances' timer runners by hand. A test that has failed opens the gates before it waits for what
// they fire: cleanups run last first, and that of a gate comes before the runners.
func heldTimers(t *testing.T, limit int, gate *closeGate, one, two *Client) (r, r2 timersByHand) {
	r, r2 = timersOf(t, one, limit), timersOf(t, two, limit)
	t.Cleanup(gate.release)
	return r, r2
}

func heldCommand(l *LedgerDef, name string) *func() Command {
	for i := range l.Transfers {
		if l.Transfers[i].Command == name {
			return &l.Transfers[i].New
		}
	}
	return map[string]*func() Command{l.Settle.Command: &l.Settle.New, l.Fail.Command: &l.Fail.New, l.Return.Command: &l.Return.New}[name]
}

// stepsNow is every step of a transfer in the order of the log.
func stepsNow(t *testing.T, c *Client, ledger string, id uuid.UUID) (steps []string) {
	t.Helper()
	rows, err := c.db.Query(t.Context(), `SELECT type FROM loom_events WHERE aggregate_type = $1 AND aggregate_id = $2 ORDER BY global_seq`, ledger, id)
	if err != nil {
		t.Fatal(err)
	}
	steps, err = collectRows(rows, func(row ScanRow) (name string, err error) { return name, row.Scan(&name) })
	if err != nil {
		t.Fatal(err)
	}
	return steps
}

// TestLedgerCommandsOfNoInstance: what waits for a transfer is not open work of the aggregate instance that happens to have its ID, and
// a fixture of that has none of it.
func TestLedgerCommandsOfNoInstance(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c, _, _, gate := heldLedgers(t, store.Own(t), time.Hour, "SettleCash")
		gate.release() // nothing waits here
		id, due := uuid.New(), timerTestStart.Add(time.Hour)
		note := func(name string) Command {
			return &timerNote{CommandBase: CommandBase{Namespace: "ns", AggregateID: id}, Name: name}
		}
		if err := errors.Join(
			c.Dispatch(t.Context(), note("an event")),
			c.Dispatch(t.Context(), &lawGive[lawCash]{Namespace: "ns", TransferID: id, Maker: uuid.New(), Hand: uuid.New(), Amount: 5, Unit: "EUR", Note: "x"}), // with a timeout
		); err != nil {
			t.Fatal(err)
		}
		settle := &lawSettle[lawCash]{Namespace: "ns", TransferID: id}
		timerSchedule(t, c, settle, due, "settle")
		timerSchedule(t, c, note("its own"), due, "note")
		if _, err := c.Plan(t.Context(), settle, time.Hour); err != nil {
			t.Fatal(err)
		}
		if _, err := c.EnqueueBatch(t.Context(), "ns", []Command{settle}); err != nil {
			t.Fatal(err)
		}
		execResource(t, c, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look) VALUES ($1,'Lease','ns',$2,$3) ON CONFLICT DO NOTHING`, c.reg.Service, id, due)
		s, ok, err := c.readWorkflow(t.Context(), c.db, loopInstance{"Lease", "ns", id})
		if err != nil || !ok || len(s.Open.Commands) != 1 || s.Open.Commands[0].Name != "NoteTimer" {
			t.Errorf("open: %+v, %t, %v, want its own command alone", s.Open.Commands, ok, err)
		}
		f, err := c.CaptureFixture(t.Context(), CaptureOptions{Aggregate: "Lease", Namespace: "ns", ID: id, At: due})
		if err != nil {
			t.Fatal(err)
		}
		if timers, plans, items := len(f.Tables["loom_timers"]), len(f.Tables["loom_plans"]), len(f.Tables["loom_batch_items"]); timers != 1 || plans != 0 || items != 0 {
			t.Errorf("the fixture has %d timers, %d plans and %d batch items, want its own timer alone", timers, plans, items)
		}
	})
}

// TestLedgerTimersKeepTheOrder: the commands of one transfer that timers hold fire in the order in which they are due, its timeout
// among them, and those of another transfer do not wait for them.
func TestLedgerTimersKeepTheOrder(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		at := func(n int) time.Time { return timerTestStart.Add(time.Duration(n-100) * time.Second) }
		wantSteps := func(t *testing.T, c *Client, ledger string, id uuid.UUID, want ...string) {
			t.Helper()
			if got := stepsNow(t, c, ledger, id); !slices.Equal(got, want) {
				t.Fatalf("the steps in %s are %q, want %q", ledger, got, want)
			}
		}
		wantLetters := func(t *testing.T, c *Client, want int) {
			t.Helper()
			if n := countResource(t, c, `SELECT count(*) FROM loom_dead_letters`); n != want {
				t.Fatalf("%d dead letters, want %d", n, want)
			}
		}
		// until has r fire until no more than so many run.
		until := func(r timersByHand, running int) {
			for len(r.firing) > running {
				r.ends()
			}
		}
		for _, limit := range []int{1, 4} {
			t.Run(fmt.Sprintf("post, settle and return, %d at a time", limit), func(t *testing.T) {
				t.Parallel()
				c, second, _, gate := heldLedgers(t, store.Own(t), 0, "PostLendCash")
				id, other := uuid.New(), uuid.New()
				from, to := uuid.New(), uuid.New()
				// Written out of order, and by keys that sort otherwise.
				timerSchedule(t, c, &lawReturn[lawCash]{Namespace: "ns", TransferID: id, ReturnID: uuid.New(), Amount: 2, Reason: "x"}, at(3), "a")
				timerSchedule(t, c, &lawSettle[lawCash]{Namespace: "ns", TransferID: id}, at(2), "b")
				timerSchedule(t, c, &lawLend[lawCash]{Namespace: "ns", TransferID: id, FromHand: from, ToHand: to, Amount: 5, Unit: "EUR", Note: "x"}, at(1), "c")
				// Another transfer, and one with the same ID in another namespace and in another ledger.
				timerSchedule(t, c, &lawGive[lawCash]{Namespace: "ns", TransferID: other, Maker: from, Hand: to, Amount: 5, Unit: "EUR", Note: "x"}, at(4), "d")
				timerSchedule(t, c, &lawSettle[lawCash]{Namespace: "ns", TransferID: other}, at(5), "e")
				timerSchedule(t, c, &lawGive[lawCoins]{Namespace: "ns", TransferID: id, Maker: from, Hand: to, Amount: 5, Note: "x"}, at(6), "f")
				timerSchedule(t, c, &lawFail[lawCoins]{Namespace: "ns", TransferID: id, Reason: "x"}, at(7), "g")

				r, r2 := heldTimers(t, limit, gate, c, second)
				r.step()
				gate.reached(t, "the post")
				for range 3 { // however often either of them polls
					r2.step()
					until(r2, 0)
					r.step()
					until(r, 1)
				}
				r.fires("c")
				wantSteps(t, c, "Cash", other, "CashPending", "CashSettled")
				wantSteps(t, c, "Coins", id, "CoinsPending", "CoinsFailed")
				wantSteps(t, c, "Cash", id)
				gate.release()
				until(r, 0)
				wantSteps(t, c, "Cash", id, "CashPending", "CashSettled", "CashReturned")
				wantLetters(t, c, 0)
				if n := countResource(t, c, `SELECT count(*) FROM loom_timers`); n != 0 {
					t.Fatalf("%d timers are left", n)
				}
			})

			t.Run(fmt.Sprintf("a timeout, %d at a time", limit), func(t *testing.T) {
				t.Parallel()
				c, second, clock, gate := heldLedgers(t, store.Own(t), 10*time.Minute, "SettleCash")
				post := func() uuid.UUID {
					id := uuid.New()
					if err := c.Dispatch(t.Context(), &lawGive[lawCash]{Namespace: "ns", TransferID: id, Maker: uuid.New(), Hand: uuid.New(), Amount: 5, Unit: "EUR", Note: "x"}); err != nil {
						t.Fatal(err)
					}
					return id
				}
				ends := timerTestStart.Add(10 * time.Minute)
				settled, timedOut := post(), post()
				timerSchedule(t, c, &lawSettle[lawCash]{Namespace: "ns", TransferID: settled}, ends.Add(-time.Second), "z")
				timerSchedule(t, c, &lawFail[lawCash]{Namespace: "ns", TransferID: timedOut, Reason: "x"}, ends.Add(time.Second), "a")
				clock.Jump(11 * time.Minute)
				r, r2 := heldTimers(t, limit, gate, c, second)
				r.step()
				gate.reached(t, "the settle")
				for range 3 {
					r2.step()
					until(r2, 0)
					r.step()
					until(r, 1)
				}
				r.fires("z")
				wantSteps(t, c, "Cash", settled, "CashPending")
				wantSteps(t, c, "Cash", timedOut, "CashPending", "CashFailed")
				var reason string
				if err := c.db.QueryRow(t.Context(), `SELECT data->>'reason' FROM loom_events WHERE type = 'CashFailed'`).Scan(&reason); err != nil || reason != ReasonTimedOut {
					t.Fatalf("the transfer failed for %q, %v, want %q, which was due first", reason, err, ReasonTimedOut)
				}
				gate.release()
				until(r, 0)
				wantSteps(t, c, "Cash", settled, "CashPending", "CashSettled")
				if n := countResource(t, c, `SELECT count(*) FROM loom_timers`); n != 0 {
					t.Fatalf("%d timers are left", n)
				}
			})
		}

		t.Run("one that names no transfer holds up no other", func(t *testing.T) {
			t.Parallel()
			c, second, _, gate := heldLedgers(t, store.Own(t), 0, "PostLendCash")
			id := uuid.New()
			timerSchedule(t, c, &lawLend[lawCash]{Amount: 5}, at(1), "no transfer")
			timerSchedule(t, c, &lawGive[lawCash]{Namespace: "ns", TransferID: id, Maker: uuid.New(), Hand: uuid.New(), Amount: 5, Unit: "EUR", Note: "x"}, at(2), "post")
			r, r2 := heldTimers(t, 1, gate, c, second)
			r.step()
			gate.reached(t, "the one without a transfer")
			r2.step()
			until(r2, 0)
			wantSteps(t, c, "Cash", id, "CashPending")
		})
	})
}

// TestLedgerScheduleKeepsTheOrder: what a schedule does to a transfer waits for the command that is due earlier for the same transfer, and
// holds up no other. Were it stored without its transfer, all of the ledger would wait in one lane.
func TestLedgerScheduleKeepsTheOrder(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c, second, clock, gate := heldLedgers(t, store.Own(t), 0, "PostLendCash")
		id := uuid.New()
		for _, one := range []*Client{c, second} {
			one.reg.Schedules = []*ScheduleDef{{Name: "settle", Command: "SettleCash", Every: time.Hour, New: func() Command {
				return &lawSettle[lawCash]{Namespace: "ns", TransferID: id}
			}}}
		}
		timerSchedule(t, c, &lawLend[lawCash]{Namespace: "ns", TransferID: id, FromHand: uuid.New(), ToHand: uuid.New(), Amount: 5, Unit: "EUR", Note: "x"}, timerTestStart.Add(-time.Minute), "z")
		if err := c.ensureSchedules(t.Context()); err != nil {
			t.Fatal(err)
		}
		other := uuid.New()
		timerSchedule(t, c, &lawGive[lawCash]{Namespace: "ns", TransferID: other, Maker: uuid.New(), Hand: uuid.New(), Amount: 5, Unit: "EUR", Note: "x"}, timerTestStart, "other")
		clock.Jump(time.Second)
		r, r2 := heldTimers(t, 4, gate, c, second)
		r.step()
		gate.reached(t, "the post")
		for range 3 {
			r2.step()
			for len(r2.firing) > 0 {
				r2.ends()
			}
			r.step()
			for len(r.firing) > 1 { // all but the post
				r.ends()
			}
		}
		if got := stepsNow(t, c, "Cash", other); !slices.Equal(got, []string{"CashPending"}) {
			t.Errorf("another transfer has the steps %q while the post waits, want its own post", got)
		}
		gate.release()
		for len(r.firing) > 0 {
			r.ends()
		}
		if got := stepsNow(t, c, "Cash", id); !slices.Equal(got, []string{"CashPending", "CashSettled"}) {
			t.Fatalf("the steps are %q, want the post and then the settle", got)
		}
	})
}
