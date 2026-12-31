package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

// deliveryStore lends a few migrated stores to many short cases, one at a time and
// emptied. Migrating a new SQLite file takes two seconds on a disk.
type deliveryStore struct {
	free     chan *lentStore
	postgres bool
}

type lentStore struct {
	e2e.ResourceStore
	release int64    // of the last build
	clear   []string // the tables that were empty after Migrate
}

func newDeliveryStore(t *testing.T, store e2e.ResourceStore) deliveryStore {
	t.Helper()
	const lent = 6
	s := deliveryStore{make(chan *lentStore, lent), store.Postgres()}
	var wg sync.WaitGroup
	for range lent {
		one := store.Another(t)
		wg.Go(func() {
			r := &deliveryRig{t: t, store: one, clock: faultschedule.NewClock(deliveryNow())}
			r.deploy()
			l := &lentStore{ResourceStore: one}
			list := `SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'loom\_%' ESCAPE '\'`
			if one.Postgres() {
				list = `SELECT tablename::text FROM pg_tables WHERE schemaname=current_schema() AND tablename LIKE 'loom\_%'`
			}
			rows, err := r.db.Query(t.Context(), list)
			if err != nil {
				t.Error(err)
				return
			}
			tables, err := collectRows(rows, func(row ScanRow) (name string, err error) { return name, row.Scan(&name) })
			for _, table := range tables {
				var used bool
				if err == nil {
					err = r.db.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM `+table+`)`).Scan(&used)
				}
				if !used {
					l.clear = append(l.clear, table)
				}
			}
			if l.release = r.release; err != nil || len(l.clear) == 0 {
				t.Errorf("tables %v, %v", tables, err)
			}
			s.free <- l
		})
	}
	if wg.Wait(); t.Failed() {
		t.FailNow()
	}
	return s
}

// rig borrows a store until the case ends.
func (s deliveryStore) rig(t *testing.T) *deliveryRig {
	t.Helper()
	l := <-s.free
	// a client is there, so deploy does not migrate
	r := &deliveryRig{t: t, store: l.ResourceStore, clock: faultschedule.NewClock(deliveryNow()), release: l.release, Client: &Client{}}
	t.Cleanup(func() {
		defer func() { s.free <- l }()
		l.release = r.release
		if r.db == nil {
			return
		}
		c, err := newSimulatedClient(r.config(), r.clock)
		if err != nil {
			t.Error(err)
			return
		}
		if s, ok := c.db.(*workflowTestStorage).store.(*sqliteStorage); ok {
			defer s.db.Close()
		}
		for _, table := range l.clear {
			if _, err := c.db.Exec(context.Background(), `DELETE FROM `+table); err != nil {
				t.Error(err)
			}
		}
	})
	return r
}

// kept counts all rows of deliveries: the open ones, and what says that one was
// settled or dismissed.
func (r *deliveryRig) kept(want int) {
	r.t.Helper()
	if n := r.count(`loom_delivery_versions`); n != want {
		r.t.Fatalf("%d rows of deliveries, want %d", n, want)
	}
	if n := r.count(`loom_delivery_attempts`); want == 0 && n != 0 {
		r.t.Fatalf("%d attempts and markers on record", n)
	}
}

// waits lets the time pass for which the marker of a letter from the log refuses a move,
// and with it every lease.
func (r *deliveryRig) waits() { r.clock.Jump(attemptLease + time.Second) }

// lapse lets the time pass after which an attempt that died no longer counts.
func (r *deliveryRig) lapse() {
	r.t.Helper()
	r.exec(`UPDATE loom_effects SET started_at=started_at - 1440 * interval '1 minute' WHERE service=$1`)
	r.exec(`UPDATE loom_delivery_attempts SET alive_until=alive_until - 1440 * interval '1 minute' WHERE service=$1`)
}

// count is of the rows of a table, for the rig's service.
func (r *deliveryRig) count(table string, and ...string) (n int) {
	r.t.Helper()
	r.ok(r.db.QueryRow(r.t.Context(), `SELECT count(*) FROM `+table+` WHERE service=$1 `+strings.Join(and, " "), "shop").Scan(&n))
	return n
}

// exec runs a statement whose $1 is the rig's service.
func (r *deliveryRig) exec(sql string) {
	r.t.Helper()
	_, err := r.db.Exec(r.t.Context(), sql, "shop")
	r.ok(err)
}

func (r *deliveryRig) ok(err error) {
	r.t.Helper()
	if err != nil {
		r.t.Fatal(err)
	}
}

// through puts another store under the client, and answers the one before. It
// waits for the notifier of the last append, which uses the store as well.
func (r *deliveryRig) through(s Storage) (before Storage) {
	r.t.Helper()
	waitUntil(r.t, "the notifier is done", 30*time.Second, func() bool {
		r.notifyMu.Lock()
		defer r.notifyMu.Unlock()
		if r.notifying {
			return false
		}
		before, r.db = r.db, s
		return true
	})
	return before
}

// within waits for what another goroutine of the test does, and fails it if that hangs.
func within[T any](t *testing.T, ch <-chan T) (v T) {
	t.Helper()
	select {
	case v = <-ch:
	case <-time.After(30 * time.Second):
		t.Fatal("it hangs")
	}
	return v
}

// stallsOnce is what only the first reaction does: it says that it is there, and waits.
// Close resume to have it go on. It also ends with the test.
func stallsOnce(t *testing.T) (stall func() (first bool), entered <-chan struct{}, resume func()) {
	in, gate := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	var once sync.Once
	resume = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(resume)
	return func() bool {
		if !first.CompareAndSwap(false, true) {
			return false
		}
		close(in)
		<-gate
		return true
	}, in, resume
}

// takes is one step that must succeed.
func (r *deliveryRig) takes(want ...string) {
	r.t.Helper()
	_, err := r.take(r.t.Context())
	r.ok(err)
	r.ran(want...)
}

// interrupted takes a step whose checkpoint cannot be written.
func (r *deliveryRig) interrupted(want ...string) {
	r.t.Helper()
	whole := r.through(brokenPass{brokenCheckpoint{r.db}})
	if _, err := r.take(r.t.Context()); err == nil {
		r.t.Fatal("the checkpoint was written")
	}
	r.through(whole)
	r.ran(want...)
}

func (r *deliveryRig) one2two() *ReactorDef {
	return r.process(r.reaction(2, "Paid", "Billed"), r.reaction(1, "Paid", "Billed"))
}

func (r *deliveryRig) two2one() *ReactorDef {
	return r.process(r.reaction(1, "Paid", "Billed"), r.reaction(2, "Paid", "Billed"))
}

// deployBoth is deploy for a process that reacts to local and foreign events.
func (r *deliveryRig) deployBoth(p *ReactorDef) {
	r.t.Helper()
	r.deploy(p)
	_, foreign := r.splitSubscriptions(p)
	r.ok(r.subscribeForeign(r.t.Context(), p, foreign))
}

func persistent(context.Context, int, *Event) error { return Persistent(errClosed) }

// notYet arms a retry at once, without the two pauses that closedBank takes.
func notYet(context.Context, int, *Event) error { return NotYet("the bank is closed") }

// TestDeliveryKeepsItsVersionUntilPassed: whoever settles a delivery before the
// checkpoint has passed its event leaves what says so, and no later step, build or
// leader runs it again.
func TestDeliveryKeepsItsVersionUntilPassed(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, plain e2e.ResourceStore) {
		store := newDeliveryStore(t, plain)
		ctx := operator(t.Context(), "ada")
		retry := &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}

		// Each leaves one delivery at version 1 settled, without an effect, and with
		// the checkpoint still before its event.
		settles := map[string]func(r *deliveryRig){
			"redrive": func(r *deliveryRig) {
				r.say = persistent
				r.interrupted("Paid@1")
				r.say = nil
				r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
				r.ran("Paid@1")
			},
			"retry": func(r *deliveryRig) {
				r.say = closedBank
				r.interrupted("Paid@1", "Paid@1", "Paid@1")
				r.say = nil
				r.fires(2*time.Minute, "Paid@1")
			},
			"log runner that dispatched": func(r *deliveryRig) {
				r.reg.Processes[0].React = func(context.Context, *Event) ([]Command, error) {
					return []Command{&recordClose{CommandBase{Namespace: "ns", AggregateID: uuid.New()}}}, nil
				}
				r.interrupted()
			},
		}
		nexts := map[string]func(r *deliveryRig) *ReactorDef{
			"a newer build":            func(r *deliveryRig) *ReactorDef { return r.one2two() },
			"the same build":           func(r *deliveryRig) *ReactorDef { return r.two2one() },
			"only another version":     func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Paid")) },
			"a build without versions": func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(0, "Paid")) },
		}
		for who, settle := range settles {
			for name, next := range nexts {
				t.Run(who+", then "+name, func(t *testing.T) {
					t.Parallel()
					r, bank := store.rig(t), &charges{}
					r.retry = retry
					r.deploy(r.two2one())
					seq := r.pay()
					settle(r)
					r.kept(1)
					if counts, err := r.WorkflowVersions(ctx); err != nil || len(counts) != 0 {
						t.Errorf("counted %+v, %v", counts, err)
					}

					r.deploy(next(r))
					r.say = bank.pay
					r.leads()
					r.kept(1) // no change of leader drops it
					r.step()
					r.passed(seq)
					bank.made(t)
					r.letters(0)
					r.step()
					r.kept(0)
				})
			}
		}

		for _, version := range []int{1, 0} {
			t.Run(fmt.Sprintf("the same leader, version %d", version), func(t *testing.T) {
				t.Parallel()
				r, bank := store.rig(t), &charges{}
				r.deploy(r.process(r.reaction(version, "Paid")))
				seq := r.pay()
				at := fmt.Sprintf("Paid@%d", version)
				r.say = persistent
				r.interrupted(at)
				r.say = nil
				r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
				r.ran(at)
				r.say = bank.pay
				r.step()
				r.passed(seq)
				bank.made(t)
				r.kept(0)
			})
		}

		t.Run("a leader read the store before a retry settled it", func(t *testing.T) {
			t.Parallel()
			r, bank := store.rig(t), &charges{}
			r.retry = retry
			r.deploy(r.two2one())
			r.pay()
			r.say = closedBank
			r.interrupted("Paid@1", "Paid@1", "Paid@1")
			r.deploy(r.one2two())
			r.say = bank.pay
			r.leads()
			r.fires(2*time.Minute, "Paid@1")
			r.step()
			bank.made(t, "charge")
			r.kept(0)
		})

		// A reaction that failed is tried again after a pause. Whoever settles or moves the delivery
		// meanwhile ends that too: the reaction itself does not run again.
		for _, version := range []int{1, 0} {
			for _, who := range []string{"another leader", "another leader that cannot write the checkpoint", "the bus", "a redrive", "a move"} {
				t.Run(fmt.Sprintf("%s comes between two tries of a reaction, version %d", who, version), func(t *testing.T) {
					t.Parallel()
					r := store.rig(t)
					build := func() *ReactorDef { return r.process(r.reaction(version, "Paid", "Billed")) }
					r.deployBoth(build())
					run := func() error { return r.deliver(7, "Billed") }
					want := []string{fmt.Sprintf("Billed@%d", version), fmt.Sprintf("Billed@%d", version)}
					var meanwhile func()
					switch who {
					case "the bus":
						meanwhile = func() { r.ok(run()) }
					case "a redrive", "a move":
						r.say = persistent
						r.ok(run())
						r.runs = nil
						id := r.letters(1)[0].ID
						meanwhile = func() { r.ok(r.RedriveDeadLetter(ctx, id)) }
						if who == "a move" {
							want[1] = "Billed@2"
							mover := r.another(r.two2one())
							meanwhile = func() {
								record, err := mover.RedriveDeadLetterAs(ctx, id, WorkflowRedrive{To: 2, Reason: "1 is broken"})
								if record.Outcome != "done" || !errors.Is(err, errClosed) {
									t.Errorf("moved %+v, %v", record, err)
								}
							}
						}
					default:
						r.pay()
						take := r.take
						run = func() error { _, err := take(ctx); return err }
						want = []string{fmt.Sprintf("Paid@%d", version), fmt.Sprintf("Paid@%d", version)}
						meanwhile = func() {
							r.deploy(build())
							held := who != "another leader"
							r.db = &heldCheckpoint{Storage: r.db, held: held}
							if _, err := r.take(ctx); err != nil && !held {
								t.Error(err)
							}
						}
					}
					tries := 0
					r.say = func(context.Context, int, *Event) error {
						tries++
						if tries == 1 {
							meanwhile()
							return errClosed
						}
						if who == "a move" {
							return errClosed
						}
						return nil
					}
					r.ok(run())
					r.ran(want...)
					if who == "a move" {
						r.letters(1) // at version 2, and none of the attempt that lost
						return
					}
					r.say = nil
					r.deployBoth(build())
					r.step()
					r.letters(0)
					r.kept(0)
				})
			}
		}

		// The new build subscribes to an event before it too, so it comes to the settled one second.
		for _, who := range []string{"a retry", "a redrive"} {
			for _, versions := range [][2]int{{1, 0}, {0, 0}, {1, 1}, {0, 1}} {
				for _, reads := range []string{"before", "after"} {
					t.Run(fmt.Sprintf("%s settles what is not the first event, versions %v, the leader reads the store %s", who, versions, reads), func(t *testing.T) {
						t.Parallel()
						r := store.rig(t)
						r.retry = retry
						r.deploy(r.process(r.reaction(versions[0], "Paid")))
						at, now := fmt.Sprintf("Paid@%d", versions[0]), fmt.Sprintf("Paid@%d", versions[1])
						r.pay()
						r.step(at) // the checkpoint has a row, so what is not subscribed to is passed in memory
						r.closes()
						seq := r.pay()
						if who == "a retry" {
							r.say = closedBank
							r.interrupted(at, at, at)
						} else {
							r.say = persistent
							r.interrupted(at)
						}
						r.say = nil
						if who == "a retry" { // this build does not look for one by itself
							r.retry = nil
						}
						next := r.reaction(versions[1], "Closed", "Paid")
						next.Effects = nil
						r.deploy(r.process(next))
						if reads == "before" {
							r.leads()
						}
						if who == "a retry" {
							r.fires(2*time.Minute, now)
						} else {
							r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
							r.ran(now)
						}
						r.step(fmt.Sprintf("Closed@%d", versions[1])) // and Paid not again
						r.passed(seq)
						r.letters(0)
					})
				}
			}
		}

		t.Run("another letter keeps it after the checkpoint", func(t *testing.T) {
			t.Parallel()
			r, bank := store.rig(t), &charges{}
			r.deploy(r.one2two())
			seq := r.pay()
			r.say = persistent
			r.interrupted("Paid@2")
			r.interrupted("Paid@2")
			ls := r.letters(2)
			r.say = bank.quiet
			r.ok(r.RedriveDeadLetter(ctx, ls[0].ID))
			r.ran("Paid@2")
			r.deploy(r.one2two())
			r.step()
			r.passed(seq)
			r.deploy(r.one2two())
			r.leads()
			r.kept(1)
			if _, err := r.RedriveDeadLetterAs(ctx, ls[1].ID, WorkflowRedrive{To: 1, Reason: "2 is broken"}); !errors.Is(err, ErrWorkflowMigrationRefused) {
				t.Fatalf("a settled delivery was moved: %v", err)
			}
			r.ok(r.RedriveDeadLetter(ctx, ls[1].ID)) // takes the letter away, and runs nothing
			r.ran()
			bank.made(t)
			r.letters(0)
			r.kept(0)
		})

		t.Run("a letter keeps it, without versions", func(t *testing.T) {
			for _, who := range []string{"the same leader", "a leader after v0.223.0"} {
				t.Run(who, func(t *testing.T) {
					t.Parallel()
					r, bank := store.rig(t), &charges{}
					plain := r.process(r.reaction(0, "Paid"))
					r.deploy(plain)
					seq := r.pay()
					r.say = persistent
					r.interrupted("Paid@0")
					if who != "the same leader" {
						r.exec(`DELETE FROM loom_delivery_versions WHERE service=$1`) // it writes none
						r.deploy(plain)
					}
					r.say = nil
					r.step("Paid@0")
					r.passed(seq)
					id := r.letters(1)[0].ID
					r.kept(1) // the letter could run it again
					r.say = bank.pay
					r.ok(r.RedriveDeadLetter(ctx, id))
					r.ran()
					bank.made(t)
					r.letters(0)
					r.kept(0)
				})
			}
		})

		t.Run("a letter names the version if nothing else does", func(t *testing.T) {
			t.Parallel()
			r := store.rig(t)
			r.deploy(r.one2two())
			seq := r.pay()
			r.say = persistent
			r.interrupted("Paid@2")
			r.exec(`DELETE FROM loom_delivery_versions WHERE service=$1`)
			r.deploy(r.one2two())
			r.leads()
			r.open(shopDelivery(seq, 2))
		})

		t.Run("a leader that comes after the checkpoint", func(t *testing.T) {
			t.Parallel()
			r, bank := store.rig(t), &charges{}
			r.deploy(r.two2one())
			seq := r.pay()
			old := r.Client
			p := old.reg.Processes[0]
			d := delivery{process: "notify", service: "shop", seq: seq}
			r.step("Paid@1")
			r.say = bank.pay
			// it had read the event, and stalled
			if _, _, err := old.beginDelivery(ctx, p, d, "Paid", 0, d.notPassed); !errors.Is(err, ErrDeliveryLost) {
				t.Fatalf("it began: %v", err)
			}
			r.kept(0)
		})

		t.Run("a worker whose claim has lapsed", func(t *testing.T) {
			whos := []string{"redrive"}
			if plain.Postgres() {
				whos = append(whos, "retry") // on SQLite nobody takes the timer of one that lives (timer_hold.go)
			}
			for _, who := range whos {
				for _, version := range []int{1, 0} {
					t.Run(fmt.Sprintf("%s, version %d", who, version), func(t *testing.T) {
						t.Parallel()
						r, bank := store.rig(t), &charges{}
						r.retry = retry
						r.deploy(r.process(r.reaction(version, "Paid")))
						seq := r.pay()
						at := fmt.Sprintf("Paid@%d", version)
						r.say = persistent
						r.interrupted(at)
						if who == "retry" {
							r.say = closedBank
							r.interrupted(at, at, at)
						} else {
							r.interrupted(at)
						}
						ls, err := r.DeadLetters(ctx, 0)
						r.ok(err)
						r.say = nil
						stale := r.Client
						r.deploy(r.process(r.reaction(1, "Paid"), r.reaction(2, "Paid")))
						other := r.Client
						r.step()
						r.passed(seq)
						r.kept(1)
						r.waits()

						// The worker has claimed it, and stalls before it looks at the delivery.
						stale.db = &beforeState{Storage: stale.db, run: func() {
							_, err := other.RedriveDeadLetterAs(ctx, ls[0].ID, WorkflowRedrive{To: 2, Reason: "1 is broken"})
							r.ok(err)
							r.ran("Paid@2")
							r.kept(1)
							if who == "retry" {
								r.fires(2 * timerLease)
							} else {
								r.exec(`UPDATE loom_dead_letters SET redrive_claim=NULL, redriving_until=NULL WHERE service=$1`)
								r.ok(other.RedriveDeadLetter(ctx, ls[1].ID))
								r.ran()
							}
							r.letters(0)
							r.kept(0)
							r.say = bank.pay
						}}
						if who == "retry" {
							r.clock.Jump(2 * time.Minute)
							_, err := (&replayRun{c: stale}).fireTimer(ctx)
							r.ok(err)
						} else if err := stale.RedriveDeadLetter(ctx, ls[1].ID); !errors.Is(err, ErrNoDeadLetter) {
							t.Errorf("the redrive answers %v", err)
						}
						r.ran()
						bank.made(t)
						r.letters(0)
						r.kept(0)
						if n := r.count(`loom_timers`); n != 0 {
							t.Errorf("%d timers", n)
						}
					})
				}
			}
		})

		t.Run("a retry that is canceled leaves nothing", func(t *testing.T) {
			for _, on := range []string{"Billed", "Paid"} {
				for _, version := range []int{1, 0} {
					t.Run(fmt.Sprintf("%s, version %d", on, version), func(t *testing.T) {
						t.Parallel()
						r, bank := store.rig(t), &charges{}
						r.retry = retry
						r.deployBoth(r.process(r.reaction(version, "Paid", "Billed")))
						at := fmt.Sprintf("%s@%d", on, version)
						var evt *Event
						fails := func(seq int64) {
							r.say = notYet
							if evt = (&Event{Service: "billing", GlobalSeq: seq}); on == "Paid" {
								evt.Service, evt.GlobalSeq = "shop", r.pay()
								r.step(at)
							} else {
								r.ok(r.deliver(seq, on))
								r.ran(at)
							}
							r.fires(2*time.Minute, at) // so that there is a row without versions too
							r.open(fmt.Sprintf("notify %s@1", r.eventDelivery("notify", evt).key()))
						}
						cancel := func() {
							r.ok(r.Dispatch(ctx, WithKey(CancelTimer(&recordClose{CommandBase{Namespace: "ns", AggregateID: uuid.New()}}), retryKey("notify", evt))))
							if n := r.count(`loom_timers`); n != 0 {
								t.Fatalf("%d timers", n)
							}
						}
						for i := range int64(4) {
							fails(10 + i)
							cancel()
							r.kept(0)
						}
						if on == "Billed" { // only the bus has it
							r.say = bank.pay
							r.ok(r.deliver(13, on))
							r.ran(at)
							bank.made(t, "charge")
							r.kept(0)
						}
					})
				}
			}
			// v0.223.0 beside this build takes only the timer, and leaves no receipt.
			t.Run("also if v0.223.0 cancels it", func(t *testing.T) {
				t.Parallel()
				r := &actsRig{deliveryRig: store.rig(t)}
				r.retry = retry
				r.deploy(r.process(r.reaction(0, "Billed")))
				for seq := range int64(4) {
					r.say = notYet
					r.ok(r.deliver(10+seq, "Billed"))
					r.fires(2*time.Minute, "Billed@0", "Billed@0")
					r.open(fmt.Sprintf("notify billing:%d@1", 10+seq))
					r.exec(`DELETE FROM loom_timers WHERE service=$1`)
					if seq == 0 { // the bus brings it again, and the row goes while that runs
						r.say = func(ctx context.Context, version int, _ *Event) error {
							r.ok(r.sweepDeliveriesNow(ctx))
							r.kept(0)
							r.ok(r.act(ctx, "dispatch", version))
							return r.act(ctx, "once", version)
						}
						r.ok(r.deliver(10, "Billed"))
						r.ran("Billed@0")
						r.ok(r.deliver(10, "Billed"))
						r.ran()
						if got := r.done(); !slices.Equal(got, []string{"dispatch@1", "once@1"}) {
							t.Errorf("done %v", got)
						}
						continue
					}
					r.waits()
					r.ok(r.sweepAttemptsDue(ctx, r.db)) // as the next attempt does
					r.kept(0)
				}
			})
			t.Run("but not while a letter has the delivery", func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.retry = retry
				r.deploy(r.process(r.reaction(1, "Billed")))
				r.say = persistent
				r.ok(r.deliver(7, "Billed"))
				r.say = closedBank
				r.ok(r.deliver(7, "Billed"))
				r.ok(r.Dispatch(ctx, WithKey(CancelTimer(&recordClose{CommandBase{Namespace: "ns", AggregateID: uuid.New()}}), retryKey("notify", &Event{Service: "billing", GlobalSeq: 7}))))
				r.open("notify billing:7@1")
			})
			t.Run("the bus brings an event again that was under way", func(t *testing.T) {
				t.Parallel()
				r := &actsRig{deliveryRig: store.rig(t)}
				r.retry = retry
				r.deploy(r.process(r.reaction(1, "Billed")))
				entered, resume, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
				r.say = func(ctx context.Context, version int, _ *Event) error {
					close(entered)
					<-resume
					return r.act(ctx, "once", version)
				}
				go func() { result <- r.deliver(7, "Billed") }()
				<-entered
				r.mu.Lock()
				r.say = closedBank
				r.mu.Unlock()
				r.ok(r.deliver(7, "Billed"))
				r.ok(r.Dispatch(ctx, WithKey(CancelTimer(&recordClose{CommandBase{Namespace: "ns", AggregateID: uuid.New()}}), retryKey("notify", &Event{Service: "billing", GlobalSeq: 7}))))
				close(resume)
				if err := <-result; !errors.Is(err, ErrDeliveryLost) || !strings.Contains(err.Error(), "canceled") {
					t.Fatalf("the bus was told %v", err)
				}
				r.say = func(ctx context.Context, version int, _ *Event) error { return r.act(ctx, "once", version) }
				r.ok(r.deliver(7, "Billed"))
				if got := r.done(); !slices.Equal(got, []string{"once@1"}) {
					t.Errorf("done %v", got)
				}
				r.kept(0)
			})
		})

		// An upcast can take long, and is not Loom's own code.
		for _, who := range []string{"the bus", "a retry", "a redrive"} {
			for _, version := range []int{1, 0} {
				t.Run(fmt.Sprintf("another attempt settles it while %s decodes the event, version %d", who, version), func(t *testing.T) {
					t.Parallel()
					r := store.rig(t)
					r.retry = retry
					r.deploy(r.process(r.reaction(version, "Billed")))
					at := fmt.Sprintf("Billed@%d", version)
					decoding := func(f func()) {
						def := r.reg.eventDef("Billed")
						whole := def.New
						def.New = func() any {
							def.New = whole
							f()
							return whole()
						}
					}
					if who == "the bus" {
						decoding(func() { r.ok(r.deliver(7, "Billed")) })
						r.ok(r.deliver(7, "Billed"))
						r.ran(at)
					} else {
						r.say = persistent
						r.ok(r.deliver(7, "Billed"))
						r.say = closedBank
						r.ok(r.deliver(7, "Billed")) // and a retry
						r.ran(at, at, at, at)
						r.say = nil
						redrive := func() { r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID)) }
						if who == "a retry" {
							decoding(redrive)
							r.fires(2*time.Minute, at)
						} else {
							decoding(func() { r.fires(2*time.Minute, at) })
							redrive()
							r.ran()
						}
					}
					r.letters(0)
					r.kept(0)
				})
			}
		}

		t.Run("from another service, the receipt says it", func(t *testing.T) {
			t.Parallel()
			for _, version := range []int{1, 0} {
				t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
					r, bank := store.rig(t), &charges{}
					r.retry = retry
					r.deploy(r.process(r.reaction(version, "Billed")))
					at := fmt.Sprintf("Billed@%d", version)
					r.say = persistent
					r.ok(r.deliver(7, "Billed"))
					r.say = closedBank
					r.ok(r.deliver(7, "Billed")) // and a retry
					r.ran(at, at, at, at)
					r.say = nil
					r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
					r.runs = nil
					r.kept(0)
					r.deploy(r.process(r.reaction(2, "Billed"), r.reaction(1, "Billed")))
					r.say = bank.pay
					r.ok(r.deliver(7, "Billed"))
					r.fires(2 * time.Minute)
					r.ran()
					bank.made(t)
					r.kept(0)
					if n := r.count(`loom_timers`); n != 0 {
						t.Errorf("%d timers", n)
					}
				})
			}
		})

		// The commands conflict once, and are rolled back with the settlement. Meanwhile
		// another dispatch under the same key commits, so they do not run a second time.
		for _, version := range []int{1, 0} {
			for _, who := range []string{"the bus", "a redrive"} {
				t.Run(fmt.Sprintf("%s settles it though its commands had run under their key, version %d", who, version), func(t *testing.T) {
					t.Parallel()
					r := store.rig(t)
					cmd := &recordClose{CommandBase{Namespace: "ns", AggregateID: uuid.New()}}
					p := r.process(r.reaction(version, "Billed"))
					react := p.React
					p.React = func(ctx context.Context, evt *Event) ([]Command, error) {
						if _, err := react(ctx, evt); err != nil {
							return nil, err
						}
						return []Command{cmd}, nil
					}
					r.deploy(p)
					if who == "a redrive" {
						r.say = persistent
						r.ok(r.deliver(7, "Billed"))
						r.runs, r.say = nil, nil
					}
					other := r.another(r.process(r.reaction(version, "Billed")))
					closes := r.reg.Aggregates[0].Commands[1]
					handle, tries := closes.Handle, 0
					closes.Handle = func(ctx context.Context, s AggregateState, cmd Command) ([]any, error) {
						if tries++; tries == 1 {
							return nil, &ConflictError{}
						}
						return handle(ctx, s, cmd)
					}
					keyed := func() context.Context { ctx, _ := WithIdempotencyKey(ctx, "k"); return ctx }
					whole := r.through(&beforeSQL{Storage: r.db, run: func() { r.ok(other.Dispatch(keyed(), cmd)) },
						match: func(sql string) bool { return begins(sql) && tries == 1 }})
					if who == "a redrive" {
						r.ok(r.RedriveDeadLetter(keyed(), r.letters(1)[0].ID))
					} else {
						r.ok(r.bus.handler(keyed(), &Envelope{Service: "billing", Namespace: "ns", AggregateType: "Bill", AggregateID: uuid.NewString(),
							Version: 1, GlobalSeq: 7, Type: "Billed", SchemaVersion: 1, At: deliveryNow().Format(time.RFC3339Nano), Data: []byte(`{}`)}))
					}
					r.through(whole)
					at := fmt.Sprintf("Billed@%d", version)
					r.ran(at)
					if n := r.count(`loom_events`); tries != 1 || n != 1 {
						t.Fatalf("handled %d times, %d events: this tests nothing", tries, n)
					}
					r.ok(r.deliver(7, "Billed")) // the receipt says that it is over
					r.ran()
					r.letters(0)
					r.kept(0)
				})
			}
		}

		// Close cancels the runner, here before each statement that follows the write of the
		// checkpoint. Its transaction is rolled back, and the commands of the reaction stand.
		for _, version := range []int{0, 1} {
			for _, how := range []string{"commands", "nothing"} {
				t.Run(fmt.Sprintf("the client is closed as the checkpoint passes it, %s, version %d", how, version), func(t *testing.T) {
					t.Parallel()
					canceled := 0
					for more := true; more; {
						nth := canceled + 1
						if nth > 20 {
							t.Fatal("it writes for ever")
						}
						more = false
						t.Run(fmt.Sprintf("before statement %d", nth), func(t *testing.T) { // which gives its store back
							r := &actsRig{deliveryRig: store.rig(t)}
							p := r.process(r.reaction(version, "Paid"))
							if how == "commands" {
								p = answering(p)
							}
							r.deploy(p)
							seq := r.pay()
							running, stop := context.WithCancel(ctx)
							defer stop()
							wrote := false
							whole := r.through(&beforeSQL{Storage: r.db, nth: nth, match: func(sql string) bool {
								r.mu.Lock()
								defer r.mu.Unlock()
								was := wrote // since the reaction: before it the checkpoint is only marked
								wrote = wrote || len(r.runs) > 0 && strings.Contains(sql, "loom_checkpoints")
								return was
							}, run: func() { more = true; stop() }})
							_, err := r.take(running)
							r.through(whole)
							if !more {
								r.ok(err)
								return
							}
							canceled++
							r.ran(fmt.Sprintf("Paid@%d", version))
							r.deploy(p) // it restarts
							r.step()
							r.passed(seq)
							if got := r.done(); how == "commands" && len(got) != 1 {
								t.Errorf("done %v", got)
							}
							r.kept(0)
						})
					}
					if canceled == 0 {
						t.Fatal("nothing was canceled in time: this tests nothing")
					}
				})
			}
		}

		// Neither leader has versions. The one before succeeds once the next has parked the event and passed
		// it. A redrive or a retry begins just as it says so. SQLite has one writer at a time.
		for _, who := range []string{"a redrive", "a retry"} {
			if !store.postgres {
				continue
			}
			t.Run("a leader without versions settles it as "+who+" begins", func(t *testing.T) {
				t.Parallel()
				r := &actsRig{deliveryRig: store.rig(t)}
				r.retry = retry
				p := r.process(r.reaction(0, "Paid"))
				r.deploy(p)
				before, take := r.Client, r.take
				seq := r.pay()
				stall, entered, resume := stallsOnce(t)
				r.say = func(context.Context, int, *Event) error {
					if stall() {
						return nil
					}
					if who == "a retry" {
						return notYet(nil, 0, nil)
					}
					return persistent(nil, 0, nil)
				}
				led := make(chan error, 1)
				go func() { _, err := take(ctx); led <- err }()
				within(t, entered)
				r.deploy(p)
				if _, err := r.take(ctx); err != nil {
					t.Fatal(err)
				}
				r.passed(seq)

				later, began, goOn := stallsOnce(t)
				r.mu.Lock()
				r.say = func(ctx context.Context, version int, _ *Event) error {
					later()
					return r.act(ctx, "dispatch", version)
				}
				r.mu.Unlock()
				r.clock.Jump(2 * time.Minute)
				ran := make(chan error, 1)
				hooked := &beforeSQL{Storage: before.db, match: func(sql string) bool { return strings.Contains(sql, "INSERT INTO loom_delivery_versions") }, run: func() {
					go func() {
						if who == "a redrive" {
							ran <- r.RedriveDeadLetter(ctx, r.letters(1)[0].ID)
							return
						}
						_, err := (&replayRun{c: r.Client}).fireTimer(ctx)
						ran <- err
					}()
					within(t, began)
				}}
				before.db = hooked
				resume()
				if err := within(t, led); err != nil {
					t.Fatal(err)
				}
				if hooked.run != nil {
					t.Fatal("it did not begin in time: this tests nothing")
				}
				r.open(shopDelivery(seq, -1))
				goOn()
				r.ok(within(t, ran))
				if got := r.done(); len(got) != 0 || len(r.errs) != 1 || !errors.Is(r.errs[0], ErrDeliveryLost) {
					t.Errorf("done %v, errors %v", got, r.errs)
				}
				r.letters(0)
				if n := r.count(`loom_timers`); n != 0 {
					t.Errorf("%d timers", n)
				}
				r.kept(0)
			})
		}

		// The bus takes an envelope that names no source service. Its delivery is one all the same.
		for _, how := range []string{"a redrive", "a retry", "a dismissal"} {
			for _, version := range []int{1, 0} {
				t.Run(fmt.Sprintf("from no named service, after %s, version %d", how, version), func(t *testing.T) {
					t.Parallel()
					r, bank := store.rig(t), &charges{}
					r.retry = retry
					r.deploy(r.process(r.reaction(version, "Billed")))
					at := fmt.Sprintf("Billed@%d", version)
					if r.say = persistent; how == "a retry" {
						r.say = notYet
					}
					r.ok(r.deliverFrom("", 7, "Billed"))
					r.ran(at)
					r.say = nil
					switch how {
					case "a redrive":
						r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
						r.ran(at)
					case "a retry":
						r.fires(2*time.Minute, at)
					case "a dismissal":
						d, err := r.DismissDeadLetter(ctx, r.letters(1)[0].ID, "no longer needed")
						r.ok(err)
						if d.Runner != "process:notify" {
							t.Errorf("dismissed %+v", d)
						}
					}
					r.letters(0)
					r.kept(0)
					r.deploy(r.process(r.reaction(2, "Billed"), r.reaction(1, "Billed")))
					r.say = bank.pay
					r.ok(r.deliverFrom("", 7, "Billed"))
					r.ran()
					bank.made(t)
				})
			}
		}

		t.Run("nothing is left over", func(t *testing.T) {
			t.Parallel()
			// settled and then passed by a build that does not look, as v0.223.0 does
			r := store.rig(t)
			r.deploy(r.two2one())
			for range 4 {
				r.pay()
				r.say = persistent
				r.interrupted("Paid@1")
				r.say = nil
				r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
				r.runs = nil
				r.kept(1) // the one before went with this one
				r.exec(`INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at) VALUES ($1,'process:notify',(SELECT max(global_seq) FROM loom_events WHERE service=$1),now())
					ON CONFLICT (service, runner) DO UPDATE SET global_seq=EXCLUDED.global_seq`)
			}
			r.exec(`INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at) VALUES ($1,'notify','billing:9',1,now())`)
			// and what attempts left that died after a dispatch
			r.exec(`INSERT INTO loom_delivery_attempts (service, process, event_key, attempt, alive_until)
				SELECT $1, 'notify', 'billing:9', 'a', now() UNION ALL SELECT $1, 'notify', 'shop:' || max(global_seq), 'b', now() FROM loom_events`)
			r.ok(r.markProcessed(ctx, "notify", "billing:9"))
			r.deploy(r.two2one())
			r.leads()
			r.kept(0)
		})
	})
}

// flushes has the checkpoint flusher know the runner of the build deployed last, and answers
// one run of it.
func (r *deliveryRig) flushes() func() {
	r.t.Helper()
	pos := newRunnerPos("process:notify", nil)
	c, p := r.Client, r.reg.Processes[0]
	local, _ := c.splitSubscriptions(p)
	step := c.processStep(p, local, c.track(pos))
	r.take = func(ctx context.Context) (int, error) {
		head, err := c.maxLogSeq(ctx)
		if err != nil {
			return 0, err
		}
		c.fan.setHead(head)
		return step(ctx)
	}
	return func() { r.t.Helper(); r.ok(c.flushCheckpoints(r.t.Context())) }
}

// heldCheckpoint is a store whose checkpoints cannot be moved, though a leader can still
// mark that it was there (touchCheckpoint).
type heldCheckpoint struct {
	Storage
	held bool
}

func (s *heldCheckpoint) refuses(sql string) error {
	if s.held && strings.Contains(sql, "loom_checkpoints SET global_seq") {
		return errors.New("the store is gone")
	}
	return nil
}

func (s *heldCheckpoint) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if err := s.refuses(sql); err != nil {
		return nil, err
	}
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *heldCheckpoint) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return heldCheckpointTx{tx, s}, err
}

type heldCheckpointTx struct {
	Tx
	s *heldCheckpoint
}

func (tx heldCheckpointTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if err := tx.s.refuses(sql); err != nil {
		return nil, err
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

// brokenPass is a store on which no checkpoint can be written, in a transaction
// or without one.
type brokenPass struct{ brokenCheckpoint }

type brokenPassTx struct{ Tx }

func (s brokenPass) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return brokenPassTx{tx}, err
}

func (tx brokenPassTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if strings.Contains(sql, "UPDATE loom_checkpoints") || strings.Contains(sql, "INSERT INTO loom_checkpoints") {
		return nil, errors.New("the store is gone")
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

// actsRig notes what reactions do to the outside: "once@1", in order, and the
// errors of what was refused.
type actsRig struct {
	*deliveryRig
	acts []string
	errs []error
}

func (a *actsRig) act(ctx context.Context, how string, version int) error {
	name := []string{"charge", "charge", "capture"}[version]
	did := func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.acts = append(a.acts, fmt.Sprintf("%s@%d", how, max(version, 1)))
	}
	var err error
	switch how {
	case "once":
		err = Do(ctx, name, func(context.Context) error { did(); return nil })
	case "reconciled":
		_, err = OnceReconciled(ctx, name, []byte(`{}`), func(context.Context, EffectIntent) (string, error) { did(); return "r", nil },
			func(context.Context, EffectIntent) (string, EffectAcceptance, error) { return "", EffectAbsent, nil })
	case "dispatch":
		if err = a.Dispatch(ctx, &recordClose{CommandBase{Namespace: "acts", AggregateID: uuid.New()}}); err == nil {
			did()
		}
	}
	if err != nil {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.errs = append(a.errs, err)
	}
	return err
}

// answering has the reactions of p answer a command, each in a namespace of its version.
func answering(p *ReactorDef) *ReactorDef {
	wrap := func(version int, react func(context.Context, *Event) ([]Command, error)) func(context.Context, *Event) ([]Command, error) {
		return func(ctx context.Context, evt *Event) ([]Command, error) {
			if _, err := react(ctx, evt); err != nil {
				return nil, err
			}
			return []Command{&recordClose{CommandBase{Namespace: fmt.Sprintf("commands@%d", max(version, 1)), AggregateID: uuid.New()}}}, nil
		}
	}
	p.React = wrap(p.Version, p.React)
	for i := range p.Carried {
		p.Carried[i].React = wrap(p.Carried[i].Version, p.Carried[i].React)
	}
	return p
}

// done is what the reactions did, those that only answered commands included.
func (a *actsRig) done() []string {
	a.t.Helper()
	rows, err := a.db.Query(a.t.Context(), `SELECT namespace FROM loom_events WHERE service=$1 AND namespace LIKE 'commands@%' ORDER BY global_seq`, "shop")
	a.ok(err)
	answered, err := collectRows(rows, func(row ScanRow) (ns string, err error) { return ns, row.Scan(&ns) })
	a.ok(err)
	a.mu.Lock()
	defer a.mu.Unlock()
	return append(slices.Clone(a.acts), answered...)
}

// TestOnlyOneAttemptOfADeliveryActs: an attempt whose delivery was moved to another
// version, or settled by another attempt, makes no call and no dispatch any more.
func TestOnlyOneAttemptOfADeliveryActs(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, plain e2e.ResourceStore) {
		store := newDeliveryStore(t, plain)
		ctx := operator(t.Context(), "ada")
		retry := &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
		fire := func(r *deliveryRig) error {
			r.clock.Jump(time.Hour)
			_, err := (&replayRun{c: r.Client}).fireTimer(ctx)
			return err
		}

		// Each leaves a dead letter of one delivery, and answers what makes another
		// attempt at it.
		kinds := map[string]func(r *deliveryRig) func() error{
			"bus": func(r *deliveryRig) func() error {
				r.ok(r.deliver(7, "Billed"))
				return func() error { return r.deliver(7, "Billed") }
			},
			"log": func(r *deliveryRig) func() error {
				r.pay()
				whole := r.through(brokenPass{brokenCheckpoint{r.db}})
				if _, err := r.take(ctx); err == nil {
					r.t.Fatal("the checkpoint was written")
				}
				r.through(whole)
				return func() error { _, err := r.take(ctx); return err }
			},
			"redrive": func(r *deliveryRig) func() error {
				r.ok(r.deliver(7, "Billed"))
				r.ok(r.deliver(7, "Billed"))
				id := r.letters(2)[1].ID
				return func() error { return r.RedriveDeadLetter(ctx, id) }
			},
			"retry": func(r *deliveryRig) func() error {
				r.ok(r.deliver(7, "Billed"))
				r.say = closedBank
				r.ok(r.deliver(7, "Billed"))
				return func() error { return fire(r) }
			},
		}
		for kind, begin := range kinds {
			for _, how := range []string{"once", "reconciled", "dispatch", "commands"} {
				for _, declared := range []bool{true, false} {
					for _, settled := range []bool{true, false} {
						if !settled && (how == "reconciled" || how == "dispatch") {
							continue // as for once
						}
						name := kind + ", " + how
						if !declared {
							name += ", without versions"
						}
						if !settled {
							name += ", and the new version fails"
						}
						t.Run(name, func(t *testing.T) {
							t.Parallel()
							r := &actsRig{deliveryRig: store.rig(t)}
							r.retry = retry
							build := func(p *ReactorDef) *ReactorDef {
								if how == "commands" {
									return answering(p)
								}
								return p
							}
							if declared {
								r.deployBoth(build(r.two2one()))
							} else {
								r.deployBoth(build(r.process(r.reaction(0, "Paid", "Billed"))))
							}
							r.say = persistent
							run := begin(r.deliveryRig)
							letters, err := r.DeadLetters(ctx, 0)
							r.ok(err)

							entered, resume, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
							waited := false
							r.say = func(ctx context.Context, version int, _ *Event) error {
								if version == 2 && !settled {
									return errClosed
								}
								if version < 2 && !waited {
									waited = true
									close(entered)
									<-resume
								}
								return r.act(ctx, how, version)
							}
							go func() { result <- run() }()
							select {
							case <-entered:
							case err := <-result:
								t.Fatalf("no attempt began: %v", err)
							}
							mover := r.Client
							if !declared { // the operator has a build with both
								mover, err = newSimulatedClient(r.config(build(r.two2one())), r.clock)
								r.ok(err)
								if s, ok := mover.db.(*workflowTestStorage).store.(*sqliteStorage); ok {
									t.Cleanup(func() { _ = s.db.Close() })
								}
							}
							if kind == "log" {
								r.waits()
							}
							record, err := mover.RedriveDeadLetterAs(ctx, letters[0].ID, WorkflowRedrive{To: 2, Reason: "1 is broken"})
							if record.Outcome != "done" || record.From != 1 || settled != (err == nil) {
								t.Fatalf("moved %+v, %v", record, err)
							}
							close(resume)
							err = <-result

							var want []string
							why := "it was moved to version 2"
							if settled {
								want, why = []string{how + "@2"}, "another attempt has settled it"
							}
							if got := r.done(); !slices.Equal(got, want) {
								t.Fatalf("done %v, want %v", got, want)
							}
							if how != "commands" && (len(r.errs) != 1 || !errors.Is(r.errs[0], ErrDeliveryLost) || !strings.Contains(r.errs[0].Error(), why)) {
								t.Errorf("it was told %v, want %q", r.errs, why)
							}
							if settled || kind != "redrive" {
								r.ok(err)
							} else if !errors.Is(err, ErrDeliveryLost) || !strings.Contains(err.Error(), why) {
								t.Errorf("the redrive answers %v", err)
							}
							if settled {
								r.letters(0)
								r.kept(0)
								return
							}
							// Nothing undid the move, and nothing is lost: all that is left runs
							// at 2, once.
							if n := r.count(`loom_delivery_versions`, `AND version=2`); n != 1 {
								t.Fatalf("%d deliveries at version 2", n)
							}
							r.deployBoth(build(r.two2one()))
							r.runs = nil
							r.say = func(ctx context.Context, version int, _ *Event) error { return r.act(ctx, how, version) }
							r.step()
							if kind == "retry" {
								r.ok(fire(r.deliveryRig))
							}
							letters, err = r.DeadLetters(ctx, 0)
							r.ok(err)
							for _, l := range letters {
								r.ok(r.RedriveDeadLetter(ctx, l.ID))
							}
							if got, want := r.done(), []string{how + "@2"}; !slices.Equal(got, want) {
								t.Fatalf("done %v, want %v", got, want)
							}
							r.letters(0)
							r.kept(0)
						})
					}
				}
			}
		}

		// The other order: the attempt acts, and somebody moves the delivery before it ends.
		for kind, begin := range kinds {
			for _, how := range []string{"once", "reconciled", "dispatch"} {
				for _, declared := range []bool{true, false} {
					t.Run(fmt.Sprintf("no move after %s, %s, versions %v", kind, how, declared), func(t *testing.T) {
						t.Parallel()
						r := &actsRig{deliveryRig: store.rig(t)}
						r.retry = retry
						if declared {
							r.deployBoth(r.two2one())
						} else {
							r.deployBoth(r.process(r.reaction(0, "Paid", "Billed")))
						}
						r.say = persistent
						run := begin(r.deliveryRig)
						letters, err := r.DeadLetters(ctx, 0)
						r.ok(err)
						acted, resume, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
						waited := false
						r.say = func(ctx context.Context, version int, _ *Event) error {
							err := r.act(ctx, how, version)
							if version == 2 || err != nil {
								return err
							}
							if !waited {
								waited = true
								close(acted)
								<-resume
							}
							return Persistent(errClosed)
						}
						go func() { result <- run() }()
						<-acted
						mover := r.Client
						if !declared { // the operator has a build with both
							mover, err = newSimulatedClient(r.config(r.two2one()), r.clock)
							r.ok(err)
							if s, ok := mover.db.(*workflowTestStorage).store.(*sqliteStorage); ok {
								t.Cleanup(func() { _ = s.db.Close() })
							}
						}

						_, err = mover.RedriveDeadLetterAs(ctx, letters[0].ID, WorkflowRedrive{To: 2, Reason: "1 is broken"})
						if !errors.Is(err, ErrWorkflowMigrationRefused) || !strings.Contains(err.Error(), "has made a call or a dispatch, and has not ended") {
							t.Errorf("moved: %v", err)
						}
						if n := r.count(`loom_delivery_versions`, `AND version=1`); n != 1 {
							t.Errorf("%d deliveries at version 1", n)
						}
						close(resume)
						if err := <-result; kind != "redrive" {
							r.ok(err)
						}
						if got, want := r.done(), []string{how + "@1"}; !slices.Equal(got, want) {
							t.Fatalf("done %v, want %v", got, want)
						}
						// It has failed. What it did is in the record of a move from now on.
						if kind == "log" {
							r.waits()
						}
						record, err := mover.RedriveDeadLetterAs(ctx, letters[0].ID, WorkflowRedrive{To: 2, Reason: "1 is broken"})
						if err != nil || record.Outcome != "done" || how != "dispatch" && len(record.Before.Effects) != 1 {
							t.Fatalf("moved %+v, %v", record, err)
						}
					})
				}
			}
		}

		// Three attempts: one has acted and goes on, another one fails meanwhile.
		for _, how := range []string{"once", "dispatch"} {
			for _, version := range []int{1, 0} {
				for _, dies := range []bool{false, true} {
					t.Run(fmt.Sprintf("another failure hides nothing, %s, version %d, dies %v", how, version, dies), func(t *testing.T) {
						t.Parallel()
						r := &actsRig{deliveryRig: store.rig(t)}
						r.deploy(r.process(r.reaction(version, "Billed")))
						r.say = persistent
						r.ok(r.deliver(7, "Billed"))
						id := r.letters(1)[0].ID
						acted, resume, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
						var first sync.Once
						r.say = func(ctx context.Context, version int, _ *Event) error {
							if version == 2 {
								return r.act(ctx, how, version)
							}
							under := false
							first.Do(func() { under = true })
							if !under {
								return Persistent(errClosed)
							}
							err := r.act(ctx, how, version)
							close(acted)
							if <-resume; dies {
								panic("killed")
							}
							return err
						}
						go func() {
							defer func() {
								if recover() != nil {
									result <- nil
								}
							}()
							result <- r.deliver(7, "Billed")
						}()
						<-acted
						bus := r.bus
						r.ok(r.deliver(7, "Billed")) // fails, and parks another letter
						last := r.letters(2)[1].ID
						r.deploy(r.two2one())
						r.reg.Processes[0].Events, r.reg.Processes[0].Carried[0].Events = []string{"Billed"}, []string{"Billed"}
						r.bus = bus
						move := func(id int64) error {
							_, err := r.RedriveDeadLetterAs(ctx, id, WorkflowRedrive{To: 2, Reason: "1 is broken"})
							return err
						}
						if err := r.RedriveDeadLetter(ctx, last); err == nil { // an operator's says nothing of the first
							t.Fatal("it did not fail")
						}
						for _, id := range []int64{id, last} {
							if err := move(id); !errors.Is(err, ErrWorkflowMigrationRefused) || !strings.Contains(err.Error(), "has made a call or a dispatch, and has not ended") {
								t.Fatalf("moved: %v", err)
							}
						}
						close(resume)
						r.ok(<-result)
						if got, want := r.done(), []string{how + "@1"}; !slices.Equal(got, want) {
							t.Fatalf("done %v, want %v", got, want)
						}
						if !dies { // it has settled the delivery
							if err := move(id); err == nil || !strings.Contains(err.Error(), "settled") {
								t.Fatalf("moved: %v", err)
							}
							return
						}
						// Nobody knows that it died, until it has been silent for long enough.
						if err := move(id); err == nil {
							t.Fatal("moved")
						}
						r.lapse()
						r.ok(move(id))
					})
				}
			}
		}

		t.Run("a call in doubt can be resolved, and then the delivery is moved", func(t *testing.T) {
			for _, version := range []int{1, 0} {
				t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
					t.Parallel()
					r := &actsRig{deliveryRig: store.rig(t)}
					r.deploy(r.process(r.reaction(version, "Billed")))
					r.say = func(ctx context.Context, _ int, _ *Event) error {
						return Persistent(Do(ctx, "charge", func(context.Context) error { panic("killed") }))
					}
					r.dies(func() { _ = r.deliver(7, "Billed") })
					r.ok(r.deliver(7, "Billed")) // it finds the call in doubt
					id := r.letters(1)[0].ID
					r.deploy(r.process(r.reaction(1, "Billed"), r.reaction(2, "Billed")))
					r.say = func(ctx context.Context, version int, _ *Event) error { return r.act(ctx, "once", version) }
					move := func() error {
						_, err := r.RedriveDeadLetterAs(ctx, id, WorkflowRedrive{To: 2, Reason: "1 is broken"})
						return err
					}
					if err := move(); !errors.Is(err, ErrWorkflowMigrationRefused) || !strings.Contains(err.Error(), "in doubt") {
						t.Fatalf("moved: %v", err)
					}
					r.ok(r.ResolveEffect(ctx, "process:notify/billing:7", "charge", nil))
					if err := move(); err == nil || !strings.Contains(err.Error(), "has not ended") {
						t.Fatalf("moved, though the caller may only have stalled: %v", err)
					}
					r.lapse()
					r.ok(move())
					if got := r.done(); !slices.Equal(got, []string{"once@2"}) {
						t.Errorf("done %v", got)
					}
					r.kept(0)
				})
			}
		})

		// The operator answers for one call. That says nothing of another attempt.
		t.Run("a call that is resolved with its result has ended, and no other one", func(t *testing.T) {
			charge := func(ctx context.Context, call func() error) error {
				return Do(ctx, "charge", func(context.Context) error { return call() })
			}
			dead := func() error { panic("killed") }
			for _, version := range []int{1, 0} {
				start := func(t *testing.T) (r *actsRig, move func() error) {
					t.Parallel()
					r = &actsRig{deliveryRig: store.rig(t)}
					r.deploy(r.process(r.reaction(version, "Billed")))
					bus := r.bus
					return r, func() error {
						r.deploy(r.process(r.reaction(1, "Billed"), r.reaction(2, "Billed")))
						r.bus = bus
						r.say = func(ctx context.Context, version int, _ *Event) error { return r.act(ctx, "once", version) }
						letters, err := r.DeadLetters(ctx, 0)
						r.ok(err)
						_, err = r.RedriveDeadLetterAs(ctx, letters[0].ID, WorkflowRedrive{To: 2, Reason: "1 is broken"})
						return err
					}
				}
				resolve := func(r *actsRig) error {
					return r.ResolveEffect(ctx, "process:notify/billing:7", "charge", []byte(`"receipt"`))
				}
				// under starts an attempt that pauses after its call has answered, and before
				// that in the call if inside. Each next lets it go on to where it pauses or ends.
				under := func(r *actsRig, inside bool, answer error) (next func()) {
					paused, resume, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
					pause := func() { paused <- struct{}{}; <-resume }
					r.say = func(ctx context.Context, _ int, _ *Event) error {
						err := charge(ctx, func() error {
							if inside {
								pause()
							}
							return answer
						})
						pause()
						return Persistent(errors.Join(errClosed, err))
					}
					go func() { result <- r.deliver(7, "Billed") }()
					<-paused
					return func() {
						t.Helper()
						resume <- struct{}{}
						select {
						case <-paused:
						case err := <-result:
							r.ok(err)
						}
					}
				}
				refused := func(t *testing.T, err error) {
					t.Helper()
					if !errors.Is(err, ErrWorkflowMigrationRefused) || !strings.Contains(err.Error(), "has not ended") {
						t.Fatalf("moved: %v", err)
					}
				}

				t.Run(fmt.Sprintf("the only one, version %d", version), func(t *testing.T) {
					r, move := start(t)
					r.say = func(ctx context.Context, _ int, _ *Event) error { return Persistent(charge(ctx, dead)) }
					r.dies(func() { _ = r.deliver(7, "Billed") })
					r.ok(r.deliver(7, "Billed"))
					r.ok(resolve(r))
					r.ok(move())
					if got := r.done(); !slices.Equal(got, []string{"once@2"}) {
						t.Errorf("done %v", got)
					}
				})
				t.Run(fmt.Sprintf("another one goes on, version %d", version), func(t *testing.T) {
					r, move := start(t)
					stop := under(r, false, errClosed) // its call failed, and it goes on
					r.say = func(ctx context.Context, _ int, _ *Event) error { return Persistent(charge(ctx, dead)) }
					r.dies(func() { _ = r.deliver(7, "Billed") }) // the second call
					r.ok(r.deliver(7, "Billed"))
					r.ok(resolve(r))
					refused(t, move())
					stop()
					r.lapse()
					r.ok(move())
				})
				t.Run(fmt.Sprintf("its caller comes back and says it failed, version %d", version), func(t *testing.T) {
					r, move := start(t)
					next := under(r, true, errClosed)
					r.say = func(ctx context.Context, _ int, _ *Event) error { return Persistent(charge(ctx, dead)) }
					r.ok(r.deliver(7, "Billed")) // finds the call in doubt
					r.ok(resolve(r))
					next() // now the call has failed after all, and can be made again
					again := under(r, false, nil)
					next() // that is the end of the first attempt, and not of the second
					refused(t, move())
					again()
					r.ok(move())
				})
			}
		})

		t.Run("one that dispatched its commands is settled", func(t *testing.T) {
			t.Parallel()
			// between the commit of the commands and the receipt
			r := &actsRig{deliveryRig: store.rig(t)}
			r.deployBoth(answering(r.two2one()))
			r.say = persistent
			r.ok(r.deliver(7, "Billed"))
			r.say = nil
			parked := r.letters(1)[0]
			d, err := r.openLetterDelivery(ctx, r.db, parked.Runner, "", parked.Envelope)
			r.ok(err)
			a := &attempt{delivery: *d, c: r.Client, version: 1}
			evt := bareEvent(&Envelope{Service: "billing", Type: "Billed", GlobalSeq: 7})
			r.ok(r.react(withAttempt(ctx, a), r.reg.Processes[0].reactionAt(1), evt))
			_, err = r.RedriveDeadLetterAs(ctx, r.letters(1)[0].ID, WorkflowRedrive{To: 2, Reason: "1 is broken"})
			if !errors.Is(err, ErrWorkflowMigrationRefused) || !strings.Contains(err.Error(), "settled") {
				t.Fatalf("moved: %v", err)
			}
			r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
			r.letters(0)
			if got := r.done(); !slices.Equal(got, []string{"commands@1"}) {
				t.Fatalf("done %v", got)
			}
		})

		// It finds the row, and waits for it while the settlement deletes it. SQLite has one writer at a time.
		for _, how := range []string{"a dispatch", "a dispatch without events", "a further try"} {
			if !store.postgres {
				continue
			}
			t.Run("one without versions waits for a settlement, "+how, func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.deploy(r.process(r.reaction(0, "Billed")))
				var lost error
				r.say = func(ctx context.Context, _ int, evt *Event) error {
					other := r.another(r.process(r.reaction(1, "Billed")))
					_, a, err := other.beginDelivery(ctx, other.reg.Processes[0], other.eventDelivery("process:notify", evt), "Billed", 1, nil)
					r.ok(err)
					tx, err := other.db.Begin(ctx)
					r.ok(err)
					defer tx.Rollback(context.WithoutCancel(ctx))
					var pid int
					r.ok(tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid))
					r.ok(a.settle(ctx, tx))
					asked := make(chan error, 1)
					go func() {
						cmd := &recordClose{CommandBase{Namespace: "acts", AggregateID: uuid.New()}}
						switch how {
						case "a dispatch":
							asked <- r.Dispatch(ctx, cmd)
						case "a dispatch without events":
							asked <- r.Dispatch(ctx, WithKey(CancelTimer(cmd), "none"))
						default:
							asked <- attemptOf(ctx).stands(ctx, r.db)
						}
					}()
					waitUntil(t, "it waits for the settlement", 10*time.Second, func() (waits bool) {
						r.ok(other.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND $1::int = ANY(pg_blocking_pids(pid)))`, pid).Scan(&waits))
						return waits
					})
					r.ok(tx.Commit(ctx))
					lost = within(t, asked)
					return lost
				}
				r.ok(r.deliver(7, "Billed"))
				if !errors.Is(lost, ErrDeliveryLost) || !strings.Contains(lost.Error(), "another attempt has settled it") {
					t.Errorf("it was told %v", lost)
				}
				if n := r.count(`loom_events`); n != 0 {
					t.Errorf("%d events", n)
				}
				r.ran("Billed@0")
				r.letters(0)
				r.kept(0)
			})
		}

		t.Run("a leader without versions that stalled until another passed the event", func(t *testing.T) {
			t.Parallel()
			for _, how := range []string{"once", "reconciled", "dispatch", "commands"} {
				t.Run(how, func(t *testing.T) {
					r := &actsRig{deliveryRig: store.rig(t)}
					build := func(p *ReactorDef) *ReactorDef {
						if how == "commands" {
							return answering(p)
						}
						return p
					}
					r.deployBoth(build(r.process(r.reaction(0, "Paid", "Billed"))))
					stalled := r.take
					r.pay()
					entered, resume, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
					r.say = func(ctx context.Context, version int, _ *Event) error {
						if version == 0 {
							close(entered)
							<-resume
						}
						return r.act(ctx, how, version)
					}
					go func() { _, err := stalled(ctx); result <- err }()
					<-entered
					r.deployBoth(build(r.one2two()))
					r.takes("Paid@0", "Paid@2")
					close(resume)
					r.ok(<-result)
					if got, want := r.done(), []string{how + "@2"}; !slices.Equal(got, want) {
						t.Errorf("done %v, want %v", got, want)
					}
					r.letters(0)
					r.kept(0)
				})
			}
		})

		// The delivery is still open at version 1, or has no row: nobody moved it, and it is not settled.
		for _, has := range []string{"a letter", "a redrive", "a retry"} {
			for _, how := range []string{"once", "reconciled", "dispatch"} {
				t.Run(fmt.Sprintf("a leader without versions learns that another passed the event and %s has it, %s", has, how), func(t *testing.T) {
					t.Parallel()
					r := &actsRig{deliveryRig: store.rig(t)}
					r.retry = retry
					p := r.process(r.reaction(0, "Paid"))
					r.deploy(p)
					stalled := r.take
					seq := r.pay()
					stall, entered, resume := stallsOnce(t)
					r.say = func(ctx context.Context, version int, _ *Event) error {
						if stall() {
							return r.act(ctx, how, version)
						}
						if has == "a retry" {
							return NotYet("the bank is closed")
						}
						return Persistent(errClosed)
					}
					result := make(chan error, 1)
					go func() { _, err := stalled(ctx); result <- err }()
					within(t, entered)
					r.deploy(p)
					_, err := r.take(ctx)
					r.ok(err)
					r.passed(seq)
					switch has { // both fail, and leave a row
					case "a redrive":
						if err := r.RedriveDeadLetter(ctx, r.letters(1)[0].ID); err == nil {
							t.Fatal("redriven")
						}
						r.open(shopDelivery(seq, 1))
					case "a retry":
						r.clock.Jump(2 * time.Minute)
						_, err := (&replayRun{c: r.Client}).fireTimer(ctx)
						r.ok(err)
						r.open(shopDelivery(seq, 1))
					}
					resume()
					r.ok(within(t, result))
					if len(r.acts) != 0 || len(r.errs) != 1 || !errors.Is(r.errs[0], ErrDeliveryLost) || !strings.Contains(r.errs[0].Error(), "another leader has passed its event") {
						t.Errorf("did %v, errors %v", r.acts, r.errs)
					}
				})
			}
		}

		t.Run("a leader without versions that failed after another passed the event", func(t *testing.T) {
			for _, how := range []string{"letter", "retry"} {
				t.Run(how, func(t *testing.T) {
					t.Parallel()
					r := store.rig(t)
					r.retry = retry
					r.deploy(r.process(r.reaction(0, "Paid")))
					stalled := r.take
					r.pay()
					entered, resume, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
					var once sync.Once
					r.say = func(_ context.Context, version int, _ *Event) error {
						if version > 0 {
							return nil
						}
						once.Do(func() { close(entered); <-resume })
						if how == "letter" {
							return Persistent(errClosed)
						}
						return errClosed
					}
					go func() { _, err := stalled(ctx); result <- err }()
					<-entered
					r.deploy(r.process(r.reaction(1, "Paid")))
					if _, err := r.take(ctx); err != nil {
						t.Fatal(err)
					}
					close(resume)
					r.ok(<-result)
					r.letters(0)
					if n := r.count(`loom_timers`); n != 0 {
						t.Errorf("%d retries", n)
					}
					r.kept(0)
				})
			}
		})

		t.Run("a redrive that read its letter before a move", func(t *testing.T) {
			t.Parallel()
			for _, typ := range []string{"Billed", "Paid"} {
				t.Run(typ, func(t *testing.T) {
					r, bank := store.rig(t), &charges{}
					r.deployBoth(r.one2two())
					r.say = persistent
					if typ == "Billed" {
						r.ok(r.deliver(7, typ))
						r.ok(r.deliver(7, typ))
					} else {
						r.pay()
						r.interrupted("Paid@2")
						r.interrupted("Paid@2")
						r.waits()
					}
					ls := r.letters(2)
					r.say = func(ctx context.Context, version int, evt *Event) error {
						if version == 1 {
							return nil // it leaves no effect that says so
						}
						return bank.pay(ctx, version, evt)
					}
					r.through(&beforeState{Storage: r.db, run: func() {
						_, err := r.RedriveDeadLetterAs(ctx, ls[1].ID, WorkflowRedrive{To: 1, Reason: "2 is broken"})
						r.ok(err)
					}})
					r.ok(r.RedriveDeadLetter(ctx, ls[0].ID))
					r.letters(0)
					bank.made(t)
				})
			}
		})

		t.Run("an older letter does not undo a move", func(t *testing.T) {
			t.Parallel()
			r, bank := store.rig(t), &charges{}
			r.deployBoth(r.one2two())
			r.say = persistent
			r.ok(r.deliver(7, "Billed"))
			r.ok(r.deliver(7, "Billed"))
			ls := r.letters(2)
			if _, err := r.RedriveDeadLetterAs(ctx, ls[0].ID, WorkflowRedrive{To: 1, Reason: "2 is broken"}); err == nil {
				t.Fatal("redriven")
			}
			r.say, r.runs = bank.pay, nil
			r.ok(r.RedriveDeadLetter(ctx, ls[1].ID))
			r.ran("Billed@1")
			r.ok(r.RedriveDeadLetter(ctx, ls[0].ID))
			r.ran()
			bank.made(t, "charge")
		})

		t.Run("a build without versions does not undo a move", func(t *testing.T) {
			t.Parallel()
			for _, how := range []string{"retry", "redrive", "bus"} {
				t.Run(how, func(t *testing.T) {
					r, bank := store.rig(t), &charges{}
					r.retry = retry
					r.deployBoth(r.process(r.reaction(0, "Billed")))
					r.say = persistent
					r.ok(r.deliver(7, "Billed"))
					r.say = closedBank
					r.ok(r.deliver(7, "Billed")) // its retry names no version
					r.deployBoth(r.two2one())
					if _, err := r.RedriveDeadLetterAs(ctx, r.letters(1)[0].ID, WorkflowRedrive{To: 2, Reason: "1 is broken"}); err == nil {
						t.Fatal("redriven")
					}
					r.deployBoth(r.process(r.reaction(0, "Billed")))
					r.say, r.runs = bank.pay, nil
					switch how {
					case "retry":
						r.ok(fire(r))
					case "redrive":
						if err := r.RedriveDeadLetter(ctx, r.letters(1)[0].ID); err == nil {
							t.Error("redriven")
						}
					case "bus":
						r.ok(r.deliver(7, "Billed"))
					}
					r.ran()
					bank.made(t)
					r.open("notify billing:7@2")
					r.letters(1)
				})
			}
		})

		for _, how := range []string{"once", "reconciled", "dispatch", "commands"} {
			for _, declared := range []bool{true, false} {
				t.Run(fmt.Sprintf("at the same time, %s, versions %v", how, declared), func(t *testing.T) {
					t.Parallel()
					r := &actsRig{deliveryRig: store.rig(t)}
					build := func(p *ReactorDef) *ReactorDef {
						if how == "commands" {
							return answering(p)
						}
						return p
					}
					r.deployBoth(build(r.two2one()))
					mover := r.Client
					if !declared {
						r.deployBoth(build(r.process(r.reaction(0, "Paid", "Billed"))))
					}
					moved, first := 0, 0
					for i := range 24 {
						r.say = persistent
						seq := int64(1000 + i)
						r.ok(r.deliver(seq, "Billed"))
						letters, err := r.DeadLetters(ctx, 0)
						r.ok(err)
						before := len(r.done())
						lag := time.Duration(i%8-4) * 400 * time.Microsecond
						began := make(chan struct{})
						r.say = func(ctx context.Context, version int, _ *Event) error {
							if version < 2 {
								close(began)
								time.Sleep(lag) // real time: either of the two is to come first at times
							}
							return r.act(ctx, how, version)
						}
						result := make(chan error, 1)
						go func() { result <- r.deliver(seq, "Billed") }()
						<-began
						time.Sleep(-lag) // real time: as above
						record, err := mover.RedriveDeadLetterAs(ctx, letters[0].ID, WorkflowRedrive{To: 2, Reason: "1 is broken"})
						r.ok(<-result)
						did := r.done()[before:]
						switch {
						case err != nil && !errors.Is(err, ErrWorkflowMigrationRefused) && !errors.Is(err, ErrDeliveryLost):
							t.Fatal(err)
						case err != nil && slices.Equal(did, []string{how + "@1"}):
							first++
						case err == nil && slices.Equal(did, []string{how + "@2"}):
							moved++
						default:
							t.Fatalf("%s: did %v, moved %+v, %v", how, did, record, err)
						}
						r.exec(`DELETE FROM loom_dead_letters WHERE service=$1`)
					}
					t.Logf("moved before it acted %d, refused after it %d", moved, first)
				})
			}
		}
	})
}

// beforeState runs something once, before a delivery's state is next read.
type beforeState struct {
	Storage
	run func()
}

func (s *beforeState) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if f := s.run; f != nil && strings.Contains(sql, "loom_delivery_versions") {
		s.run = nil
		f()
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

// beforeSQL runs something once, before the nth statement that match says, or before a
// transaction begins ("BEGIN"). On SQLite nothing else can write once one has begun.
type beforeSQL struct {
	Storage
	match func(sql string) bool
	mu    sync.Mutex // an attempt is renewed from a goroutine of its own
	nth   int
	run   func()
}

func (s *beforeSQL) at(sql string) {
	if f := s.due(sql); f != nil {
		f()
	}
}

func (s *beforeSQL) due(sql string) (run func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.run == nil || !s.match(sql) {
		return nil
	}
	if s.nth--; s.nth <= 0 {
		run, s.run = s.run, nil
	}
	return run
}

func (s *beforeSQL) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.at(sql)
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *beforeSQL) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.at(sql)
	return s.Storage.Query(ctx, sql, args...)
}

func (s *beforeSQL) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.at(sql)
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *beforeSQL) Begin(ctx context.Context) (Tx, error) {
	s.at("BEGIN")
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return beforeSQLTx{tx, s}, nil
}

type beforeSQLTx struct {
	Tx
	s *beforeSQL
}

func (tx beforeSQLTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	tx.s.at(sql)
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx beforeSQLTx) Commit(ctx context.Context) error {
	tx.s.at("COMMIT")
	return tx.Tx.Commit(ctx)
}

func begins(sql string) bool { return sql == "BEGIN" }

// another is a second client of the rig's store, which has the process p.
func (r *deliveryRig) another(p *ReactorDef) *Client {
	bus := r.bus
	c, err := newSimulatedClient(r.config(p), r.clock)
	r.bus = bus // config makes another
	r.ok(err)
	if s, ok := c.db.(*workflowTestStorage).store.(*sqliteStorage); ok {
		r.t.Cleanup(func() { _ = s.db.Close() })
	}
	return c
}

// sweepDeliveriesNow is one page of the sweep.
func (r *deliveryRig) sweepDeliveriesNow(ctx context.Context) error {
	_, err := r.sweepDeliveries(ctx, r.db, sweepPage)
	return err
}

// step2 takes the log to its end, whatever ran before.
func (r *deliveryRig) step2(t *testing.T) {
	t.Helper()
	r.runs = nil
	r.step()
}

// cancels is an operator who cancels the retry of an event.
func (r *deliveryRig) cancels(evt *Event) {
	r.t.Helper()
	r.ok(r.Dispatch(r.t.Context(), WithKey(CancelTimer(&recordClose{CommandBase{Namespace: "ns", AggregateID: uuid.New()}}), retryKey("notify", evt))))
}

// TestDeliveryRowsHaveOneOwner: whatever deletes or changes what the store has of a
// delivery finds what another leader, attempt, redrive or operator committed just before.
func TestDeliveryRowsHaveOneOwner(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, plain e2e.ResourceStore) { rowsHaveOneOwner(t, newDeliveryStore(t, plain)) })
}

func rowsHaveOneOwner(t *testing.T, store deliveryStore) {
	ctx := operator(t.Context(), "ada")
	retry := &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
	another, cancel := (*deliveryRig).another, (*deliveryRig).cancels

	// The log runner succeeds, and another leader fails at the event meanwhile.
	for _, left := range []string{"letter", "retry", "held letter"} {
		for _, version := range []int{1, 0} {
			for _, first := range []bool{true, false} { // the first event of the process, whose checkpoint has no row
				if left == "held letter" && version == 0 {
					continue
				}
				t.Run(fmt.Sprintf("another leader leaves a %s, version %d, first %v", left, version, first), func(t *testing.T) {
					t.Parallel()
					r, bank := store.rig(t), &charges{}
					r.retry = retry
					r.deploy(r.process(r.reaction(version, "Paid")))
					at := fmt.Sprintf("Paid@%d", version)
					if !first {
						r.pay()
						r.step(at)
					}
					seq := r.pay()
					stalled := r.take
					entered, resume, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
					var once sync.Once
					r.say = func(context.Context, int, *Event) error {
						stalls := false
						once.Do(func() { stalls = true })
						if stalls {
							close(entered)
							<-resume
							return nil
						}
						if left == "retry" {
							return closedBank(ctx, 0, nil)
						}
						return Persistent(errClosed)
					}
					go func() { _, err := stalled(ctx); result <- err }()
					<-entered
					if left == "held letter" {
						r.deploy(r.process(r.reaction(2, "Paid")))
					} else {
						r.deploy(r.process(r.reaction(version, "Paid")))
					}
					// It has left that, and not written the checkpoint yet.
					whole := r.through(brokenPass{brokenCheckpoint{r.db}})
					_, _ = r.take(ctx)
					r.through(whole)
					close(resume)
					r.ok(<-result)
					r.kept(1)
					r.runs, r.say = nil, bank.pay
					r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
					r.step()
					r.passed(seq)
					if left == "retry" {
						r.fires(2 * time.Minute)
					} else {
						r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
					}
					r.ran()
					bank.made(t)
					r.letters(0)
					r.kept(0)
					if n := r.count(`loom_timers`); n != 0 {
						t.Errorf("%d timers", n)
					}
				})
			}
		}
	}

	// The same, but the other one has not failed yet, or has also passed the event.
	for _, version := range []int{1, 0} {
		t.Run(fmt.Sprintf("another leader is at the event, version %d", version), func(t *testing.T) {
			t.Parallel()
			r := &actsRig{deliveryRig: store.rig(t)}
			r.deploy(r.process(r.reaction(version, "Paid")))
			seq := r.pay()
			var gates [2]chan struct{}
			entered, results := make(chan struct{}), make(chan error, 2)
			var n atomic.Int32
			r.say = func(ctx context.Context, version int, _ *Event) error {
				i := n.Add(1) - 1
				entered <- struct{}{}
				<-gates[i]
				if i == 0 {
					return nil
				}
				return Persistent(r.act(ctx, "dispatch", version)) // loses, or fails after all
			}
			for i := range gates {
				gates[i] = make(chan struct{})
				if i > 0 {
					r.deploy(r.process(r.reaction(version, "Paid")))
				}
				take := r.take
				go func() { _, err := take(ctx); results <- err }()
				<-entered
			}
			for _, gate := range gates {
				close(gate)
				r.ok(<-results)
			}
			r.passed(seq)
			r.letters(0)
			if got := r.done(); len(got) > 0 {
				t.Errorf("done %v after the delivery was settled", got)
			}
			r.kept(0)
		})
		t.Run(fmt.Sprintf("another leader has left a letter and passed the event, version %d", version), func(t *testing.T) {
			t.Parallel()
			r, bank := store.rig(t), &charges{}
			r.deploy(r.process(r.reaction(version, "Paid")))
			r.pay()
			stalled := r.take
			entered, resume, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			r.say = func(context.Context, int, *Event) error { close(entered); <-resume; return nil }
			go func() { _, err := stalled(ctx); result <- err }()
			<-entered
			r.deploy(r.process(r.reaction(version, "Paid")))
			r.say = persistent
			_, err := r.take(ctx)
			r.ok(err)
			id := r.letters(1)[0].ID
			close(resume)
			r.ok(<-result)
			r.say = bank.pay
			r.ok(r.RedriveDeadLetter(ctx, id))
			bank.made(t)
			r.letters(0)
			r.kept(0)
		})
		// The store takes everything but the checkpoint.
		t.Run(fmt.Sprintf("a success whose checkpoint cannot be written, version %d", version), func(t *testing.T) {
			t.Parallel()
			r, bank := store.rig(t), &charges{}
			at := fmt.Sprintf("Paid@%d", version)
			for _, first := range []bool{true, false} {
				r.deploy(r.process(r.reaction(version, "Paid")))
				if !first {
					r.pay()
					r.say = nil
					r.step(at)
				}
				seq := r.pay()
				r.say = nil
				r.interrupted(at)
				r.say = bank.pay
				r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
				r.step()
				r.passed(seq)
				bank.made(t)
				r.kept(0)
			}
		})
	}

	// A leader that was only thought dead comes to an event that was logged after the takeover, and
	// the delivery is settled before the new leader is there. That one learns of it as it asks for a
	// retry. If it has no effect and no retry policy it does not ask: then the flusher tells it, within
	// Config.CheckpointEvery. Until that a second reaction can start, and makes no call and no dispatch.
	for _, how := range []string{"passes it", "cannot write the checkpoint", "leaves a letter", "leaves a letter at version 1", "leaves a retry"} {
		for _, next := range []string{"has versions", "has effects", "reads its checkpoint", "asks for nothing"} {
			t.Run(fmt.Sprintf("the leader before settles what was logged since, it %s, the next one %s", how, next), func(t *testing.T) {
				t.Parallel()
				r := &actsRig{deliveryRig: store.rig(t)}
				if how == "leaves a retry" {
					r.retry = retry
				}
				versions := 0
				if how == "leaves a letter at version 1" {
					versions = 1
				}
				r.deploy(r.process(r.reaction(versions, "Paid")))
				r.pay()
				r.step(fmt.Sprintf("Paid@%d", versions))
				before, take := r.Client, r.take
				p, at := r.reaction(0, "Paid"), "Paid@0"
				if next == "has versions" {
					p, at = r.reaction(1, "Paid"), "Paid@1"
				}
				if next != "has effects" {
					p.Effects = nil
				}
				r.retry = nil
				r.deploy(answering(r.process(p)))
				declared := r.reg.Processes[0]
				flusher := r.flushes()
				r.pay()
				r.step(at) // it has taken over, and no event is its first any more
				r.exec(`DELETE FROM loom_events WHERE service=$1 AND namespace LIKE 'commands@%'`)
				seq := r.pay()
				before.db = &heldCheckpoint{Storage: before.db, held: how != "passes it"}
				switch how {
				case "leaves a letter", "leaves a letter at version 1":
					r.say = persistent
				case "leaves a retry":
					r.say = closedBank
				}
				for range 2 { // it finds that its place was taken, and then comes to the event
					if _, err := take(ctx); err != nil && how == "passes it" {
						t.Fatal(err)
					}
				}
				r.runs, r.say = nil, nil
				switch how {
				case "leaves a letter", "leaves a letter at version 1":
					r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
				case "leaves a retry":
					r.fires(2*time.Minute, at)
				}
				want := r.done() // of that, and nothing more
				r.runs = nil
				var second []string
				if next == "asks for nothing" {
					second = []string{at}
					defer func() { declared.Effects = nil }()
					r.say = func(ctx context.Context, version int, _ *Event) error {
						declared.Effects = []string{"charge"} // or it is refused for that
						for _, how := range []string{"once", "reconciled", "dispatch"} {
							if err := r.act(ctx, how, version); !errors.Is(err, ErrDeliveryLost) {
								t.Errorf("%s: %v", how, err)
							}
						}
						return nil // and answers a command
					}
				}
				if next == "reads its checkpoint" {
					flusher()
				}
				for range 3 {
					_, err := r.take(ctx)
					r.ok(err)
				}
				r.ran(second...)
				if got := r.done(); !slices.Equal(got, want) {
					t.Errorf("done %v, want %v", got, want)
				}
				r.passed(seq)
				r.letters(0)
				r.kept(0)
			})
		}
	}

	// The one before subscribes to less, so it has not learned that it lost its place, and nothing
	// but its mark on the checkpoint says that it was there.
	for _, version := range []int{0, 1} {
		for _, how := range []string{"succeeds", "leaves a letter"} {
			t.Run(fmt.Sprintf("the leader before, at version %d, marks that it %s", version, how), func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.deploy(r.process(r.reaction(version, "Paid")))
				r.pay()
				r.step(fmt.Sprintf("Paid@%d", version))
				take := r.take
				next := r.reaction(0, "Closed", "Paid")
				next.Effects = nil
				r.deploy(r.process(next))
				flusher := r.flushes()
				r.closes()
				r.step("Closed@0")
				seq := r.pay()
				if how == "leaves a letter" {
					r.say = persistent
				}
				_, err := take(ctx)
				r.ok(err)
				r.runs, r.say = nil, nil
				if how == "leaves a letter" {
					r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
					r.runs = nil
				}
				flusher()
				r.step()
				r.passed(seq)
				r.letters(0)
				r.kept(0)
			})
		}
	}

	// The same, but the letter is still there, and the new leader passes another event first.
	for _, passes := range []string{"with a reaction", "in memory"} {
		for _, version := range []int{0, 1} {
			t.Run(fmt.Sprintf("the leader before leaves a letter further on, the next one passes what is before it %s, version %d", passes, version), func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.deploy(r.process(r.reaction(0, "Paid")))
				r.pay()
				r.step("Paid@0")
				before, take := r.Client, r.take
				next, want := r.reaction(version, "Paid"), []string{fmt.Sprintf("Paid@%d", version)}
				if passes == "with a reaction" {
					next, want = r.reaction(version, "Closed", "Paid"), append([]string{fmt.Sprintf("Closed@%d", version)}, want...)
				}
				next.Effects = nil
				r.deploy(r.process(next))
				flusher := r.flushes()
				r.pay()
				r.step(fmt.Sprintf("Paid@%d", version))
				r.closes()
				if passes == "in memory" {
					r.step()
				}
				paid := r.pay()
				before.db = &heldCheckpoint{Storage: before.db, held: true}
				r.say = persistent
				_, _ = take(ctx) // it finds that its place was taken
				_, _ = take(ctx)
				r.runs, r.say = nil, nil
				id := r.letters(1)[0].ID
				if passes == "in memory" {
					flusher()
				}
				r.step(want...)
				r.passed(paid)
				r.ok(r.RedriveDeadLetter(ctx, id))
				r.ran()
				r.letters(0)
				r.kept(0)
			})
		}
	}

	// It was armed, and the process died before the checkpoint had passed the event.
	for _, next := range []string{"without a retry policy and effects", "with versions, without a retry policy and effects"} {
		t.Run("a build "+next+" finds a retry", func(t *testing.T) {
			t.Parallel()
			r := store.rig(t)
			r.retry = retry
			r.deploy(r.process(r.reaction(0, "Paid")))
			seq := r.pay()
			r.say = closedBank
			r.interrupted("Paid@0", "Paid@0", "Paid@0")
			r.say, r.retry = nil, nil
			bare := r.reaction(0, "Paid")
			if strings.HasPrefix(next, "with versions") {
				bare = r.reaction(1, "Paid")
			}
			bare.Effects = nil
			r.deploy(r.process(bare))
			r.step() // the retry has the event
			r.passed(seq)
			r.fires(2*time.Minute, fmt.Sprintf("Paid@%d", bare.Version))
			r.step()
			if n := r.count(`loom_timers`); n != 0 {
				t.Errorf("%d timers", n)
			}
			r.kept(0)
		})
	}

	t.Run("a move after a retry was canceled that still runs", func(t *testing.T) {
		for _, version := range []int{1, 0} {
			t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.retry = retry
				r.deployBoth(r.process(r.reaction(version, "Billed")))
				evt := &Event{Service: "billing", GlobalSeq: 7}
				r.say = closedBank
				r.ok(r.deliver(7, "Billed"))
				entered, resume := make(chan struct{}), make(chan struct{})
				r.say = func(context.Context, int, *Event) error { close(entered); <-resume; return nil }
				worker := another(r, r.process(r.reaction(version, "Billed")))
				// It learns that it has lost in its first transaction, and closes in the second.
				worker.db = &beforeSQL{Storage: worker.db, match: begins, nth: 2, run: func() {
					r.say = persistent
					r.ok(r.deliver(7, "Billed"))
					id := r.letters(1)[0].ID
					mover := another(r, r.two2one())
					if _, err := mover.RedriveDeadLetterAs(ctx, id, WorkflowRedrive{To: 2, Reason: "1 is broken"}); err == nil {
						t.Error("redriven")
					}
					r.open("notify billing:7@2")
				}}
				result := make(chan error, 1)
				r.clock.Jump(2 * time.Minute)
				go func() { _, err := (&replayRun{c: worker}).fireTimer(ctx); result <- err }()
				<-entered
				cancel(r, evt)
				r.kept(0)
				close(resume)
				r.ok(<-result)
				r.open("notify billing:7@2")
				r.letters(1)
			})
		}
	})

	t.Run("a letter comes as the retry is canceled", func(t *testing.T) {
		t.Parallel()
		r := store.rig(t)
		r.retry = retry
		r.deployBoth(r.process(r.reaction(1, "Billed")))
		r.say = closedBank
		r.ok(r.deliver(7, "Billed"))
		other := another(r, r.process(r.reaction(1, "Billed")))
		whole := r.through(&beforeSQL{Storage: r.db, match: begins, run: func() {
			r.ok(other.parkNow(ctx, "process:notify", &Event{Service: "billing", GlobalSeq: 7, Type: "Billed"}, errClosed, 1, 1))
		}})
		cancel(r, &Event{Service: "billing", GlobalSeq: 7})
		r.through(whole)
		r.open("notify billing:7@1")
		r.letters(1)
	})

	// What was written for a letter and not yet committed is in no snapshot. Only the
	// lock says so. SQLite has one writer at a time.
	for _, what := range []string{"the log runner passes the event", "the retry is canceled", "a new leader takes rows away"} {
		for _, version := range []int{1, 0} {
			if !store.postgres || version == 0 && what != "the log runner passes the event" {
				continue
			}
			t.Run(fmt.Sprintf("a letter is not committed yet as %s, version %d", what, version), func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.retry = retry
				p := func() *ReactorDef { return r.process(r.reaction(version, "Paid", "Billed")) }
				r.deployBoth(p())
				r.pay()
				r.step(fmt.Sprintf("Paid@%d", version))
				evt := &Event{Service: "shop", GlobalSeq: r.pay(), Type: "Paid"}
				var ends func()
				entered, resume := make(chan struct{}), make(chan struct{})
				switch what {
				case "the log runner passes the event":
					r.say = func(context.Context, int, *Event) error { close(entered); <-resume; return nil }
					ends = func() { _, err := r.take(ctx); r.ok(err) }
				case "the retry is canceled":
					evt = &Event{Service: "billing", GlobalSeq: 7, Type: "Billed"}
					r.say = closedBank
					r.ok(r.deliver(7, "Billed"))
					close(entered)
					ends = func() { <-resume; cancel(r, evt) }
				default:
					r.exec(fmt.Sprintf(`INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at) VALUES ($1,'notify','shop:%d',1,now())`, evt.GlobalSeq))
					r.exec(fmt.Sprintf(`UPDATE loom_checkpoints SET global_seq=%d WHERE service=$1`, evt.GlobalSeq))
					r.deployBoth(p())
					close(entered)
					ends = func() { <-resume; r.leads() }
				}
				other := another(r, p())
				ended := make(chan struct{})
				go func() { defer close(ended); ends() }()
				<-entered
				other.db = &beforeSQL{Storage: other.db, match: func(sql string) bool { return sql == "COMMIT" }, run: func() {
					if what == "the log runner passes the event" {
						r.leader.term.Add(1)
					}
					close(resume)
					select {
					case <-ended:
						t.Error("it did not wait")
					case <-time.After(300 * time.Millisecond):
					}
				}}
				parking := withAttempt(ctx, &attempt{delivery: other.eventDelivery("process:notify", evt), c: other, version: version})
				r.ok(other.parkNow(parking, "process:notify", evt, errClosed, 1, version))
				<-ended
				r.letters(1)
				r.kept(1)
			})
		}
	}

	t.Run("a letter comes as a new leader takes rows away", func(t *testing.T) {
		t.Parallel()
		r := store.rig(t)
		r.deploy(r.process(r.reaction(1, "Paid")))
		seq := r.pay()
		// an older Loom passed the event, and left the row
		r.exec(fmt.Sprintf(`INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at) VALUES ($1,'notify','shop:%d',1,now())`, seq))
		r.exec(fmt.Sprintf(`INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at) VALUES ($1,'process:notify',%d,now())
				ON CONFLICT (service, runner) DO UPDATE SET global_seq=EXCLUDED.global_seq`, seq))
		other := another(r, r.process(r.reaction(1, "Paid")))
		whole := r.through(&beforeSQL{Storage: r.db, match: begins, run: func() {
			r.ok(other.parkNow(ctx, "process:notify", &Event{Service: "shop", GlobalSeq: seq, Type: "Paid"}, errClosed, 1, 1))
		}})
		r.leads()
		r.through(whole)
		r.open(shopDelivery(seq, 1))
		r.leads()
		r.open(shopDelivery(seq, 1))
	})

	t.Run("the checkpoint passes as a new leader records what is under way", func(t *testing.T) {
		t.Parallel()
		r := store.rig(t)
		r.deploy(r.process(r.reaction(0, "Paid")))
		seq := r.pay()
		r.say = persistent
		r.interrupted("Paid@0")
		r.deploy(r.process(r.reaction(1, "Paid")))
		whole := r.through(&beforeSQL{Storage: r.db, match: func(sql string) bool { return strings.Contains(sql, "INSERT INTO loom_delivery_versions") }, run: func() {
			r.exec(fmt.Sprintf(`INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at) VALUES ($1,'process:notify',%d,now())
				ON CONFLICT (service, runner) DO UPDATE SET global_seq=EXCLUDED.global_seq`, seq))
		}})
		_, err := r.adoptDeliveries(ctx)
		r.ok(err)
		r.through(whole)
		r.open() // the letter is there still, and its marker
	})

	t.Run("a letter is dismissed as an attempt settles the delivery", func(t *testing.T) {
		t.Parallel()
		r := store.rig(t)
		r.deploy(r.process(r.reaction(1, "Paid")))
		seq := r.pay()
		r.say = persistent
		r.interrupted("Paid@1")
		r.interrupted("Paid@1")
		ls := r.letters(2)
		r.say = nil
		other := another(r, r.process(r.reaction(1, "Paid")))
		whole := r.through(&beforeSQL{Storage: r.db, match: begins, run: func() { r.ok(other.RedriveDeadLetter(ctx, ls[0].ID)) }})
		_, err := r.DismissDeadLetter(ctx, ls[1].ID, "done")
		r.ok(err)
		r.through(whole)
		r.open(fmt.Sprintf("notify shop:%d@-1", seq)) // and not 0
		r.ran("Paid@1")
		r.step()
		r.kept(0)
	})

	// What a restarted process, or the bus, reads before a reaction has no gap: whichever of its
	// statements another attempt settles the delivery before, the reaction does not start.
	for _, from := range []string{"Paid", "Billed"} {
		for _, who := range []string{"a redrive", "a retry"} {
			for _, build := range []string{"without versions", "with nothing that Loom could ask for", "at version 1"} {
				t.Run(fmt.Sprintf("%s settles %s before each statement that asks for it, %s", who, from, build), func(t *testing.T) {
					t.Parallel()
					r := store.rig(t)
					version := 0
					if build == "at version 1" {
						version = 1
					}
					at := fmt.Sprintf("%s@%d", from, version)
					settled := 0
					for nth := 1; ; nth++ {
						if nth > 20 {
							t.Fatal("it asks for ever")
						}
						r.retry = retry
						r.deploy(r.process(r.reaction(version, from)))
						seq := int64(nth)
						if r.say = notYet; who == "a redrive" {
							r.say = persistent
						}
						if from == "Paid" {
							seq = r.pay()
							whole := r.through(brokenPass{brokenCheckpoint{r.db}})
							_, _ = r.take(ctx)
							r.through(whole)
						} else {
							r.ok(r.deliver(seq, from))
						}
						other := r.another(r.process(r.reaction(version, from)))
						next := r.reaction(version, from)
						if build == "with nothing that Loom could ask for" {
							next.Effects, r.retry = nil, nil
						}
						r.deploy(r.process(next)) // it restarts
						r.clock.Jump(2 * time.Minute)
						r.runs, r.say = nil, nil
						fired := false
						whole := r.through(&beforeSQL{Storage: r.db, nth: nth, match: func(string) bool {
							r.mu.Lock()
							defer r.mu.Unlock()
							return len(r.runs) == 0
						}, run: func() {
							fired = true
							if who == "a redrive" {
								r.ok(other.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
								return
							}
							_, err := (&replayRun{c: other}).fireTimer(ctx)
							r.ok(err)
						}})
						if from == "Paid" {
							_, err := r.take(ctx)
							r.ok(err)
						} else {
							r.ok(r.deliver(seq, from))
						}
						r.through(whole)
						if !fired { // the reaction came first, or its retry has the event
							break
						}
						settled++
						if r.mu.Lock(); !slices.Equal(r.runs, []string{at}) {
							t.Errorf("settled before statement %d: reactions %v, want the one that settled it", nth, r.runs)
						}
						r.mu.Unlock()
						if from == "Paid" {
							r.step2(t)
							r.passed(seq)
						}
						r.letters(0)
						if n := r.count(`loom_timers`); n != 0 {
							t.Errorf("%d timers", n)
						}
						r.waits()
						r.ok(r.sweepAttemptsDue(ctx, r.db))
						r.kept(0)
					}
					if settled == 0 {
						t.Fatal("nothing was settled in time: this tests nothing")
					}
				})
			}
		}
	}

	// The process looks, and leaves the event to its retry. That is canceled just then, and
	// keeps the row, since the checkpoint has yet to pass the event.
	for _, version := range []int{1, 0} {
		t.Run(fmt.Sprintf("a retry is canceled as the log runner leaves the event to it, version %d", version), func(t *testing.T) {
			t.Parallel()
			r := store.rig(t)
			r.retry = retry
			r.deploy(r.process(r.reaction(version, "Paid")))
			at := fmt.Sprintf("Paid@%d", version)
			for i := range 5 {
				evt := &Event{Service: "shop", GlobalSeq: r.pay()}
				r.say = notYet
				r.interrupted(at)
				r.fires(2*time.Minute, at) // so that there is a row without versions too
				canceled := false
				whole := r.through(&beforeSQL{Storage: r.db, match: func(sql string) bool { return strings.Contains(sql, "attempts = 0, last_error") }, run: func() {
					canceled = true
					r.cancels(evt)
				}})
				r.step()
				r.through(whole)
				if r.passed(evt.GlobalSeq); !canceled || r.count(`loom_timers`) != 0 {
					t.Fatal("no retry was canceled in time: this tests nothing")
				}
				if n := r.count(`loom_delivery_versions`); n > 2 {
					t.Fatalf("%d rows after %d events", n, i+1)
				}
			}
			r.waits()
			r.say = nil
			r.pay()
			r.step(at)
			r.kept(0)
		})
	}

	t.Run("the sweep takes only what has no owner", func(t *testing.T) {
		row := func(r *deliveryRig, key string, version int) {
			r.exec(fmt.Sprintf(`INSERT INTO loom_delivery_versions (service, process, event_key, version, began_at) VALUES ($1,'notify','%s',%d,now())`, key, version))
		}
		passes := func(r *deliveryRig, seq int64) {
			r.exec(fmt.Sprintf(`INSERT INTO loom_checkpoints (service, runner, global_seq, updated_at) VALUES ($1,'process:notify',%d,now())
				ON CONFLICT (service, runner) DO UPDATE SET global_seq=EXCLUDED.global_seq`, seq))
		}
		t.Run("of all", func(t *testing.T) {
			t.Parallel()
			r := store.rig(t)
			r.deploy(r.process(r.reaction(1, "Paid")))
			var seqs [6]int64
			for i := range seqs {
				seqs[i] = r.pay()
				row(r, fmt.Sprintf("shop:%d", seqs[i]), 1)
			}
			passes(r, seqs[4]) // and not the last
			r.ok(r.parkNow(ctx, "process:notify", &Event{Service: "shop", GlobalSeq: seqs[0], Type: "Paid"}, errClosed, 1, 1))
			r.exec(fmt.Sprintf(`INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at) VALUES ($1,'ns','loom:retry:process:notify/shop:%d','loom:retry','{}','{}',now())`, seqs[1]))
			r.exec(fmt.Sprintf(`INSERT INTO loom_delivery_attempts (service, process, event_key, attempt, alive_until) VALUES ($1,'notify','shop:%d','a',now() + interval '1 minute')`, seqs[2]))
			r.exec(fmt.Sprintf(`INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, retry_key) VALUES ($1,'retry','{}','x',0,'loom:retry:process:notify/shop:%d')`, seqs[3]))
			row(r, "billing:1", 1) // the bus has it yet
			row(r, "billing:2", 1)
			r.ok(r.markProcessed(ctx, "notify", "billing:2"))
			r.ok(r.sweepDeliveriesNow(ctx))
			r.open("notify billing:1@1", shopDelivery(seqs[0], 1), shopDelivery(seqs[1], 1), shopDelivery(seqs[2], 1), shopDelivery(seqs[3], 1), shopDelivery(seqs[5], 1))
			r.waits() // the attempt has died
			r.ok(r.sweepDeliveriesNow(ctx))
			r.open("notify billing:1@1", shopDelivery(seqs[0], 1), shopDelivery(seqs[1], 1), shopDelivery(seqs[3], 1), shopDelivery(seqs[5], 1))
		})
		t.Run("also if its receipt was compacted", func(t *testing.T) {
			t.Parallel()
			r := store.rig(t)
			r.deploy(r.process(r.reaction(1, "Billed")))           // without versions a row goes without a receipt too
			for _, seq := range []int64{1, 62, 63, 64, 127, 130} { // around the ends of a block
				row(r, fmt.Sprintf("billing:%d", seq), 1)
				if seq != 127 {
					r.ok(r.markProcessed(ctx, "notify", fmt.Sprintf("billing:%d", seq)))
				}
			}
			row(r, "billing:0", 1) // no receipt of it is compacted
			if n, err := r.CompactDedup(ctx, "notify", "billing", 129); err != nil || n != 4 {
				t.Fatalf("compacted %d, %v", n, err)
			}
			r.ok(r.sweepAttemptsDue(ctx, r.db))
			r.open("notify billing:0@1", "notify billing:127@1")
		})
		// Each attempt leaves one at most. So if each takes a page away while there is more, they
		// go faster than they come, and not a page a minute.
		t.Run("and goes on while there is more", func(t *testing.T) {
			t.Parallel()
			r := store.rig(t)
			r.deploy(r.process(r.reaction(1, "Paid")))
			const rows = 2*sweepPage + 10
			for i := range rows {
				row(r, fmt.Sprintf("shop:%d", i+1), 1)
				r.exec(fmt.Sprintf(`INSERT INTO loom_delivery_attempts (service, process, event_key, attempt, alive_until) VALUES ($1,'notify','shop:%d','a',now() - interval '1 minute')`, i+1))
			}
			passes(r, rows)
			for _, want := range []int{sweepPage + 10, 10, 0} {
				r.ok(r.sweepAttemptsDue(ctx, r.db))
				if n, m := r.count(`loom_delivery_versions`), r.count(`loom_delivery_attempts`); n != want || m != want {
					t.Fatalf("%d rows and %d attempts, want %d", n, m, want)
				}
			}
			row(r, "shop:1", 1)
			r.ok(r.sweepAttemptsDue(ctx, r.db)) // and now not for a minute
			r.open(shopDelivery(1, 1))
		})
		t.Run("and an attempt dispatches as it does", func(t *testing.T) {
			t.Parallel()
			r := &actsRig{deliveryRig: store.rig(t)}
			r.deploy(r.process(r.reaction(1, "Billed")))
			r.say = func(ctx context.Context, version int, _ *Event) error {
				sweeper := r.another(r.process(r.reaction(0, "Billed")))
				dispatched := false
				_, err := sweeper.sweepDeliveries(ctx, &beforeSQL{Storage: sweeper.db, match: begins, run: func() {
					dispatched = true
					r.ok(r.act(ctx, "dispatch", version))
				}}, sweepPage)
				r.ok(err)
				if !dispatched {
					t.Error("the sweep did not find it: this tests nothing")
				}
				r.open("notify billing:7@1")
				return nil
			}
			r.ok(r.deliver(7, "Billed"))
			r.ran("Billed@1")
			r.letters(0)
			r.kept(0)
		})
		for _, when := range []string{"has come", "is not committed yet"} {
			if when != "has come" && !store.postgres {
				continue // it has one writer at a time
			}
			t.Run("and a letter "+when+" as it does", func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.deploy(r.process(r.reaction(1, "Paid")))
				seq := r.pay()
				row(r, fmt.Sprintf("shop:%d", seq), 1)
				passes(r, seq)
				other := r.another(r.process(r.reaction(1, "Paid")))
				parks := func() {
					r.ok(other.parkNow(ctx, "process:notify", &Event{Service: "shop", GlobalSeq: seq, Type: "Paid"}, errClosed, 1, 1))
				}
				if when == "has come" {
					whole := r.through(&beforeSQL{Storage: r.db, match: begins, run: parks})
					r.ok(r.sweepDeliveriesNow(ctx))
					r.through(whole)
				} else {
					other.db = &beforeSQL{Storage: other.db, match: func(sql string) bool { return sql == "COMMIT" }, run: func() {
						ctx, stop := context.WithTimeout(ctx, 10*time.Second) // it waits for nobody
						defer stop()
						r.ok(r.sweepDeliveriesNow(ctx))
					}}
					parks()
				}
				r.letters(1)
				r.open(shopDelivery(seq, 1))
			})
		}
	})

	// It comes after the bus has looked for one. v0.223.0 does not look again: one that does not say of which event it is ends nothing.
	for _, names := range []bool{true, false} {
		t.Run(fmt.Sprintf("a receipt comes as the bus begins, and names the event %v", names), func(t *testing.T) {
			t.Parallel()
			r := store.rig(t)
			r.deploy(r.process(r.reaction(1, "Billed")))
			own := delivery{process: "notify", service: "billing", seq: 7}
			if names {
				r.say = persistent
				r.ok(r.deliver(7, "Billed"))
				r.runs, r.say = nil, nil
				d, err := r.openLetterDelivery(ctx, r.db, "process:notify", "", r.letters(1)[0].Envelope)
				r.ok(err)
				own = *d
				r.exec(`DELETE FROM loom_dead_letters WHERE service=$1`)
				r.exec(`DELETE FROM loom_delivery_versions WHERE service=$1`)
			}
			whole := r.through(&beforeSQL{Storage: r.db, match: func(sql string) bool { return strings.Contains(sql, "INSERT INTO loom_delivery_versions") }, run: func() {
				_, err := writeReceipt(ctx, r.db, own, "true", "shop", "notify", "billing:7")
				r.ok(err)
			}})
			r.ok(r.deliver(7, "Billed"))
			r.through(whole)
			if names {
				r.ran()
			} else {
				r.ran("Billed@1")
				r.ok(r.deliver(7, "Billed"))
				r.ran()
			}
			r.kept(0)
		})
	}
}

// TestDeliveryAttemptsHaveOneOwner is the same for the records of
// attempts that are under way, and for the move that asks for them.
func TestDeliveryAttemptsHaveOneOwner(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, plain e2e.ResourceStore) { attemptsHaveOneOwner(t, newDeliveryStore(t, plain)) })
}

func attemptsHaveOneOwner(t *testing.T, store deliveryStore) {
	ctx := operator(t.Context(), "ada")
	move := func(r *deliveryRig, c *Client, id int64) error {
		_, err := c.RedriveDeadLetterAs(ctx, id, WorkflowRedrive{To: 2, Reason: "1 is broken"})
		return err
	}
	// stalled is a bus attempt that has acted, and goes on once resumed.
	stalled := func(r *actsRig, how string) (resume func(), result chan error) {
		acted, gate := make(chan struct{}), make(chan struct{})
		result = make(chan error, 1)
		var first sync.Once
		r.say = func(ctx context.Context, version int, _ *Event) error {
			stalls := false
			first.Do(func() { stalls = true })
			if !stalls {
				return nil
			}
			if err := r.act(ctx, how, version); err != nil {
				return err
			}
			close(acted)
			<-gate
			return Persistent(errClosed)
		}
		go func() { result <- r.deliver(7, "Billed") }()
		<-acted
		return func() { close(gate) }, result
	}

	for _, version := range []int{1, 0} {
		t.Run(fmt.Sprintf("another attempt settles what one dispatched for, version %d", version), func(t *testing.T) {
			t.Parallel()
			r := &actsRig{deliveryRig: store.rig(t)}
			r.deploy(r.process(r.reaction(version, "Billed")))
			resume, result := stalled(r, "dispatch")
			r.ok(r.deliver(7, "Billed")) // without a dispatch
			resume()
			r.ok(<-result)
			r.letters(0)
			r.kept(0)
		})
	}

	for _, how := range []string{"once", "dispatch"} {
		t.Run("one that goes on for long is renewed, "+how, func(t *testing.T) {
			t.Parallel()
			r := &actsRig{deliveryRig: store.rig(t)}
			r.deploy(r.two2one())
			r.reg.Processes[0].Events, r.reg.Processes[0].Carried[0].Events = []string{"Billed"}, []string{"Billed"}
			r.ok(r.subscribeForeign(ctx, r.reg.Processes[0], []string{"Billed"}))
			r.say = persistent
			r.ok(r.deliver(7, "Billed"))
			id := r.letters(1)[0].ID
			r.attemptLease = 400 * time.Millisecond
			resume, result := stalled(r, how)
			for range 4 { // its call lapsed long ago
				time.Sleep(r.attemptLease / 2) // real time: the renewal has a timer of its own, and is to outlast the lease
				if err := move(r.deliveryRig, r.Client, id); err == nil || !strings.Contains(err.Error(), "has not ended") {
					t.Fatalf("moved: %v", err)
				}
			}
			resume()
			r.ok(<-result)
			if n := r.count(`loom_delivery_attempts`); n != 0 {
				t.Errorf("%d attempts on record", n)
			}
			r.say = nil
			r.ok(move(r.deliveryRig, r.Client, id))
		})
	}

	t.Run("one that lapsed ends only what is its own", func(t *testing.T) {
		t.Parallel()
		r := &actsRig{deliveryRig: store.rig(t)}
		r.deployBoth(r.two2one())
		r.say = persistent
		r.ok(r.deliver(7, "Billed"))
		id := r.letters(1)[0].ID
		resume, result := stalled(r, "dispatch")
		r.lapse()
		acted, gate, moved := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		r.say = func(ctx context.Context, version int, _ *Event) error {
			defer func() { close(acted); <-gate }()
			return r.act(ctx, "dispatch", version)
		}
		go func() { moved <- move(r.deliveryRig, r.Client, id) }()
		<-acted
		resume()
		r.ok(<-result)
		if n := r.count(`loom_delivery_attempts`, `AND alive_until > now()`); n != 1 {
			t.Errorf("%d attempts under way, want that at version 2", n)
		}
		close(gate)
		r.ok(<-moved)
		r.letters(0)
		r.kept(0)
	})

	// Only the bus calls this service, so nobody leads. Its process dies each time after a dispatch.
	for _, version := range []int{1, 0} {
		for _, then := range []string{"dispatches", "does nothing", "dies again"} {
			t.Run(fmt.Sprintf("a crash leaves nothing for long, version %d, and the next %s", version, then), func(t *testing.T) {
				t.Parallel()
				r := &actsRig{deliveryRig: store.rig(t)}
				p := r.process(r.reaction(version, "Billed"))
				r.deploy(p)
				for seq := range int64(6) {
					r.say = func(ctx context.Context, version int, _ *Event) error {
						r.ok(r.act(ctx, "dispatch", version))
						panic("killed")
					}
					r.dies(func() { _ = r.deliver(seq+1, "Billed") })
					if seq%2 == 0 {
						r.deploy(p) // another process, that knows of no sweep
					}
					r.waits()
					if then == "dies again" {
						if n := r.count(`loom_delivery_attempts`); n > 1 {
							t.Fatalf("%d attempts on record after %d crashes", n, seq+1)
						}
						continue
					}
					r.say = nil
					if then == "dispatches" {
						r.say = func(ctx context.Context, version int, _ *Event) error { return r.act(ctx, "dispatch", version) }
					}
					r.ok(r.deliver(seq+1, "Billed"))
					r.kept(0)
				}
			})
		}
	}

	// Nobody leads, and the bus is quiet: only redrives run, and each dies after a dispatch.
	for _, version := range []int{1, 0} {
		t.Run(fmt.Sprintf("redrives that die leave nothing for long, version %d", version), func(t *testing.T) {
			t.Parallel()
			r := &actsRig{deliveryRig: store.rig(t)}
			p := r.process(r.reaction(version, "Billed"))
			r.deploy(p)
			r.say = persistent
			r.ok(r.deliver(7, "Billed"))
			id := r.letters(1)[0].ID
			r.say = func(ctx context.Context, version int, _ *Event) error {
				r.ok(r.act(ctx, "dispatch", version))
				panic("killed")
			}
			for i := range 5 {
				r.deploy(p)
				r.clock.Jump(redriveLease + attemptLease)
				r.dies(func() { r.ok(r.RedriveDeadLetter(ctx, id)) })
				if n := r.count(`loom_delivery_attempts`); n != 1 {
					t.Fatalf("%d attempts on record after %d crashes", n, i+1)
				}
			}
		})
	}

	// The transaction of a dispatch takes longer than an attempt counts as under way.
	for _, version := range []int{1, 0} {
		for _, slow := range []string{"in a handler", "in the commit"} {
			t.Run(fmt.Sprintf("a dispatch that takes long, %s, version %d", slow, version), func(t *testing.T) {
				t.Parallel()
				if slow == "in the commit" && !store.postgres {
					return // nothing else can write until SQLite has committed
				}
				r := &actsRig{deliveryRig: store.rig(t)}
				r.deploy(r.process(r.reaction(version, "Billed")))
				r.say = persistent
				r.ok(r.deliver(7, "Billed"))
				id := r.letters(1)[0].ID
				old, bus := r.Client, r.bus
				r.deploy(r.two2one())
				mover := r.Client
				r.bus = bus

				handles := 0
				close := old.reg.Aggregates[0].Commands[1]
				handle := close.Handle
				close.Handle = func(ctx context.Context, s AggregateState, cmd Command) ([]any, error) {
					if handles++; handles == 2 && slow == "in a handler" { // the first has the log lock
						r.clock.Jump(attemptLease + time.Second)
					}
					return handle(ctx, s, cmd)
				}
				if slow == "in the commit" {
					old.attemptLease = 400 * time.Millisecond
					old.db = &beforeSQL{Storage: old.db, match: func(sql string) bool { return sql == "COMMIT" }, run: func() {
						r.clock.Jump(attemptLease + time.Second)
						waitUntil(t, "the attempt is renewed while the commit takes its time", 10*time.Second, func() bool {
							return r.count(`loom_delivery_attempts`, `AND alive_until > now()`) > 0
						})
					}}
				}
				stall, acted, resume := stallsOnce(t)
				result := make(chan error, 1)
				r.say = func(ctx context.Context, version int, _ *Event) error {
					if version == 2 {
						return nil // it was moved
					}
					cmd := func() Command { return &recordClose{CommandBase{Namespace: "acts", AggregateID: uuid.New()}} }
					if err := old.Dispatch(ctx, cmd(), cmd()); err != nil {
						t.Error(err)
					}
					stall()
					return Persistent(errClosed)
				}
				go func() { result <- r.deliver(7, "Billed") }()
				within(t, acted)
				if err := move(r.deliveryRig, mover, id); err == nil || !strings.Contains(err.Error(), "has not ended") {
					t.Errorf("moved: %v", err)
				}
				resume()
				r.ok(within(t, result))
				if n := r.count(`loom_delivery_attempts`); n != 0 {
					t.Errorf("%d attempts on record", n)
				}
				r.say = nil
				r.ok(move(r.deliveryRig, mover, id))
			})
		}
	}

	// The bus attempt has no row, so its receipt is all that says that the delivery is settled.
	for _, who := range []string{"a redrive", "a retry"} {
		for _, how := range []string{"once", "reconciled", "dispatch", "commands"} {
			t.Run(fmt.Sprintf("the bus settles without versions what %s is at, %s", who, how), func(t *testing.T) {
				t.Parallel()
				r := &actsRig{deliveryRig: store.rig(t)}
				if who == "a retry" {
					r.retry = &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
				}
				p := r.process(r.reaction(0, "Billed"))
				if how == "commands" {
					p = answering(p)
				}
				r.deploy(p)
				// the bus attempt is there first, or it would leave the event to the retry
				busy, there, goOn := stallsOnce(t)
				bus := make(chan error, 1)
				r.say = func(context.Context, int, *Event) error { busy(); return nil }
				go func() { bus <- r.deliver(7, "Billed") }()
				within(t, there)
				r.say = closedBank
				r.ok(r.deliver(7, "Billed"))
				stall, entered, resume := stallsOnce(t)
				result := make(chan error, 1)
				r.say = func(ctx context.Context, version int, _ *Event) error {
					if !stall() || how == "commands" {
						return nil
					}
					return r.act(ctx, how, version)
				}
				if who == "a retry" {
					r.clock.Jump(2 * time.Minute)
				}
				var id int64
				if who == "a redrive" {
					id = r.letters(1)[0].ID
				}
				go func() {
					if id > 0 {
						result <- r.RedriveDeadLetter(ctx, id)
						return
					}
					_, err := (&replayRun{c: r.Client}).fireTimer(ctx)
					result <- err
				}()
				within(t, entered)
				goOn()
				r.ok(within(t, bus))
				resume()
				r.ok(within(t, result))
				var want []string
				if how == "commands" {
					want = []string{"commands@1"} // of the bus attempt
				} else if len(r.errs) != 1 || !errors.Is(r.errs[0], ErrDeliveryLost) || !strings.Contains(r.errs[0].Error(), "settled") {
					t.Errorf("errors %v", r.errs)
				}
				if got := r.done(); !slices.Equal(got, want) {
					t.Errorf("done %v, want %v", got, want)
				}
				r.letters(0)
				r.kept(0)
				if n := r.count(`loom_timers`); n != 0 {
					t.Errorf("%d timers", n)
				}
			})
		}
	}

	// A build without versions writes the receipt alone. That of v0.223.0 does not say of which event it is, and ends
	// nothing (TestAReceiptThatNamesNoEventEndsNoAttempt). Nobody leads this service.
	for _, how := range []string{"once", "commands", "nothing", "a crash"} {
		t.Run("a receipt comes while the bus is at a version, "+how, func(t *testing.T) {
			t.Parallel()
			r := &actsRig{deliveryRig: store.rig(t)}
			p := r.process(r.reaction(1, "Billed"))
			if how == "commands" {
				p = answering(p)
			}
			r.deploy(p)
			r.say = func(ctx context.Context, version int, evt *Event) error {
				if _, err := writeReceipt(ctx, r.db, r.eventDelivery("process:notify", evt), "true", "shop", "notify", "billing:7"); err != nil {
					return err
				}
				switch how {
				case "once":
					return r.act(ctx, how, version)
				case "a crash":
					panic("killed")
				}
				return nil
			}
			if how == "a crash" {
				r.dies(func() { _ = r.deliver(7, "Billed") })
			}
			r.ok(r.deliver(7, "Billed"))
			if got := r.done(); len(got) > 0 {
				t.Errorf("done %v", got)
			}
			r.letters(0)
			r.kept(0)
		})
	}

	// The bus attempt asked while the delivery had no row, and its transaction is open still. A
	// redrive that fails has left a row since, so nothing that the move could read says that there
	// is such a transaction. SQLite has one writer at a time.
	for _, how := range []string{"commands", "dispatch"} {
		for _, fails := range []bool{true, false} {
			if !store.postgres {
				continue
			}
			t.Run(fmt.Sprintf("a move while the bus has yet to commit without versions, %s, and version 2 fails %v", how, fails), func(t *testing.T) {
				t.Parallel()
				r := &actsRig{deliveryRig: store.rig(t)}
				build := func() *ReactorDef {
					p := r.process(r.reaction(0, "Billed"))
					if how == "commands" {
						p = answering(p)
					}
					return p
				}
				says := func(say func(context.Context, int, *Event) error) {
					r.mu.Lock()
					defer r.mu.Unlock()
					r.say = say
				}
				r.deploy(build())
				says(persistent)
				r.ok(r.deliver(7, "Billed"))
				id := r.letters(1)[0].ID
				redriver, mover := r.another(build()), r.another(r.two2one())

				says(func(ctx context.Context, version int, _ *Event) error {
					if how == "commands" {
						return nil
					}
					return r.act(ctx, how, version)
				})
				open, commit := make(chan struct{}), make(chan struct{})
				goOn := sync.OnceFunc(func() { close(commit) })
				t.Cleanup(goOn)
				whole := r.through(&beforeSQL{Storage: r.db, match: func(sql string) bool { return sql == "COMMIT" }, run: func() { close(open); <-commit }})
				bus := make(chan error, 1)
				go func() { bus <- r.deliver(7, "Billed") }()
				within(t, open)

				says(persistent)
				if err := redriver.RedriveDeadLetter(ctx, id); err == nil {
					t.Fatal("redriven")
				}
				r.open("notify billing:7@1")

				says(func(ctx context.Context, version int, _ *Event) error {
					if err := r.act(ctx, "once", version); err != nil || fails {
						return errors.Join(err, errClosed)
					}
					return nil
				})
				moved := make(chan error, 1)
				go func() { moved <- move(r.deliveryRig, mover, id) }()
				select {
				case err := <-moved:
					t.Errorf("the move did not wait: %v", err)
					moved <- err
				case <-time.After(300 * time.Millisecond):
				}
				goOn()
				r.ok(within(t, bus))
				why := "another attempt has settled the delivery"
				if how == "dispatch" {
					why = "has not ended" // its receipt comes after the move has looked
				}
				if err := within(t, moved); !errors.Is(err, ErrWorkflowMigrationRefused) || !strings.Contains(err.Error(), why) {
					t.Errorf("moved: %v", err)
				}
				r.through(whole)
				if got, want := r.done(), []string{how + "@1"}; !slices.Equal(got, want) {
					t.Errorf("done %v, want %v", got, want)
				}
				if n := r.count(`loom_delivery_versions`, `AND version=2`); n != 0 {
					t.Error("it is at version 2, and settled at 1")
				}
				r.ok(mover.RedriveDeadLetter(ctx, id)) // the letter just goes
				if got, want := r.done(), []string{how + "@1"}; !slices.Equal(got, want) {
					t.Errorf("done %v, want %v", got, want)
				}
				r.letters(0)
				r.kept(0)
			})
		}
	}

	// The bus takes an envelope that names no source service, and its delivery has a version all the same.
	for _, how := range []string{"once", "reconciled", "dispatch"} {
		t.Run("a letter from no named service keeps its version, "+how, func(t *testing.T) {
			t.Parallel()
			r := &actsRig{deliveryRig: store.rig(t)}
			r.deploy(r.process(r.reaction(1, "Billed")))
			r.say = persistent
			r.ok(r.deliverFrom("", 7, "Billed"))
			r.deployBoth(r.one2two())
			r.runs = nil
			if counts, err := r.WorkflowVersions(ctx); err != nil || len(counts) != 1 || counts[0].Version != 1 {
				t.Errorf("counted %+v, %v", counts, err)
			}
			stall, acted, resume := stallsOnce(t)
			r.say = func(ctx context.Context, version int, _ *Event) error {
				stall()
				return r.act(ctx, how, version)
			}
			result := make(chan error, 1)
			go func() { result <- r.deliverFrom("", 7, "Billed") }()
			within(t, acted)
			id := r.letters(1)[0].ID
			r.ok(r.RedriveDeadLetter(ctx, id)) // at version 1 too, and settles it
			resume()
			r.ok(within(t, result))
			r.ran("Billed@1", "Billed@1")
			if got := r.done(); !slices.Equal(got, []string{how + "@1"}) {
				t.Errorf("done %v", got)
			}
			if len(r.errs) != 1 || !errors.Is(r.errs[0], ErrDeliveryLost) || !strings.Contains(r.errs[0].Error(), "settled") {
				t.Errorf("refused with %v", r.errs)
			}
			r.kept(0)

			r.say = persistent
			r.ok(r.deliverFrom("", 8, "Billed"))
			r.say = nil
			r.ran("Billed@2")
			_, err := r.RedriveDeadLetterAs(ctx, r.letters(1)[0].ID, WorkflowRedrive{To: 1, Reason: "2 is broken"})
			r.ok(err)
			r.ran("Billed@1")
			r.kept(0)
		})
	}

	t.Run("a move whose claim has lapsed", func(t *testing.T) {
		t.Parallel()
		r := &actsRig{deliveryRig: store.rig(t)}
		r.deployBoth(r.two2one())
		r.say = persistent
		r.ok(r.deliver(7, "Billed"))
		r.ok(r.deliver(7, "Billed"))
		ls := r.letters(2)
		// It stalls, and another redrive takes the letter and runs.
		r.through(&beforeSQL{Storage: r.db, match: begins, run: func() {
			r.exec(fmt.Sprintf(`UPDATE loom_dead_letters SET redrive_claim='another' WHERE service=$1 AND id=%d`, ls[0].ID))
		}})
		if err := move(r.deliveryRig, r.Client, ls[0].ID); err == nil {
			t.Error("moved")
		}
		r.open("notify billing:7@1")
	})

	// The same, and the leader that parks the event declares versions. It cannot know who ran
	// before it, so for a minute it leaves the marker too.
	t.Run("a dispatch without a record, and the next leader has versions", func(t *testing.T) {
		t.Parallel()
		r := &actsRig{deliveryRig: store.rig(t)}
		r.deploy(r.process(r.reaction(0, "Paid")))
		r.pay()
		old := r.take
		paused, resume, result := make(chan *attempt), make(chan struct{}), make(chan error, 1)
		r.say = func(ctx context.Context, version int, _ *Event) error {
			if version > 0 {
				return Persistent(errClosed)
			}
			r.ok(r.act(ctx, "dispatch", version))
			paused <- attemptOf(ctx)
			<-resume
			return nil
		}
		go func() { _, err := old(ctx); result <- err }()
		a := <-paused
		if r.count(`loom_delivery_attempts`) != 0 {
			t.Fatal("the dispatch is on record: this tests nothing")
		}
		r.deploy(r.two2one())
		_, err := r.take(ctx)
		r.ok(err)
		until := r.clock.Now().Add(attemptLease)
		id := r.letters(1)[0].ID
		if err := move(r.deliveryRig, r.Client, id); !errors.Is(err, ErrWorkflowMigrationRefused) || !strings.Contains(err.Error(), "try again after "+until.UTC().Format(time.RFC3339)) {
			t.Fatalf("moved: %v", err)
		}
		r.clock.Jump(attemptLease / 4)
		a.renew()
		r.clock.Jump(attemptLease - time.Second)
		a.renew()
		r.clock.Jump(attemptLease / 4)
		if err := move(r.deliveryRig, r.Client, id); !errors.Is(err, ErrWorkflowMigrationRefused) || !strings.Contains(err.Error(), "has not ended") {
			t.Fatalf("moved: %v", err)
		}
		close(resume)
		r.ok(<-result)
		if err := move(r.deliveryRig, r.Client, id); err == nil || !strings.Contains(err.Error(), "settled") {
			t.Fatalf("moved: %v", err)
		}
		if got := r.done(); !slices.Equal(got, []string{"dispatch@1"}) {
			t.Errorf("done %v", got)
		}

		// It has led for longer than a minute now, and leaves none.
		r.say = persistent
		r.pay()
		_, err = r.take(ctx)
		r.ok(err)
		r.say = nil
		r.ok(move(r.deliveryRig, r.Client, r.letters(2)[1].ID))
	})

	// This build has no version 1, and holds what one without versions was at.
	t.Run("a held letter of what ran without versions has the marker", func(t *testing.T) {
		t.Parallel()
		r := &actsRig{deliveryRig: store.rig(t)}
		r.deploy(r.process(r.reaction(0, "Paid")))
		r.pay()
		r.say = func(ctx context.Context, version int, _ *Event) error {
			r.ok(r.act(ctx, "once", version))
			r.ok(r.act(ctx, "dispatch", version))
			panic("killed")
		}
		r.stepDies("Paid@0")
		r.deploy(r.process(r.reaction(2, "Paid")))
		_, err := r.take(ctx)
		r.ok(err)
		id := r.held(1, "at [2]").ID
		if n := r.count(`loom_delivery_attempts`, `AND attempt='unlisted'`); n != 1 {
			t.Fatalf("%d markers", n)
		}
		r.say = nil
		if err := move(r.deliveryRig, r.Client, id); !errors.Is(err, ErrWorkflowMigrationRefused) {
			t.Fatalf("moved: %v", err)
		}
		r.waits()
		r.ok(move(r.deliveryRig, r.Client, id))
	})

	// One leader goes on, and parks more events than its sweep of once a minute takes away.
	t.Run("markers go faster than they come", func(t *testing.T) {
		t.Parallel()
		r := store.rig(t)
		r.deploy(r.process(r.reaction(0, "Paid")))
		r.say = persistent
		parks := func(n int) {
			for range n {
				r.pay()
			}
			_, err := r.take(ctx)
			r.ok(err)
		}
		parks(1) // sweeps, and does not for a minute from here on
		const expired, more = 40, 20
		for i := range expired {
			r.exec(fmt.Sprintf(`INSERT INTO loom_delivery_attempts (service, process, event_key, attempt, alive_until)
				VALUES ($1, 'notify', 'shop:%d', 'unlisted', now() - interval '1 second')`, 1000000+i))
		}
		parks(more)
		if n := r.count(`loom_delivery_attempts`, `AND alive_until <= now()`); n != 0 {
			t.Errorf("%d expired markers are left of %d, after %d more events were parked", n, expired, more)
		}
		if n := r.count(`loom_delivery_attempts`); n != 1+more {
			t.Errorf("%d markers, want those of the last minute: %d", n, 1+more)
		}
	})

	// A leader without versions dispatches, is taken for dead, and another one parks the
	// event. Nothing speaks for the dispatch while the attempt is young.
	for _, when := range []string{"goes on", "died", "failed", "has succeeded", "dispatches late"} {
		for _, left := range []string{"letter", "retry"} {
			t.Run(fmt.Sprintf("a dispatch without a record, whose leader %s, and a %s", when, left), func(t *testing.T) {
				t.Parallel()
				r := &actsRig{deliveryRig: store.rig(t)}
				r.retry = &RetryPolicy{Max: 1, Min: time.Second, MaxBackoff: time.Second}
				r.deploy(r.process(r.reaction(0, "Paid")))
				r.pay()
				stalled := r.take
				paused, resume, result := make(chan *attempt), make(chan struct{}), make(chan error, 1)
				var once sync.Once
				r.say = func(ctx context.Context, version int, _ *Event) (err error) {
					first := false
					once.Do(func() { first = true })
					if !first {
						if left == "retry" {
							return errClosed
						}
						return Persistent(errClosed)
					}
					pause := func() { paused <- attemptOf(ctx); <-resume }
					if when == "dispatches late" {
						pause()
					}
					r.ok(r.act(ctx, "dispatch", version))
					pause()
					switch when {
					case "died":
						panic("killed")
					case "failed":
						return Persistent(errClosed)
					}
					return nil
				}
				go func() {
					defer func() {
						if recover() != nil {
							result <- nil
						}
					}()
					_, err := stalled(ctx)
					result <- err
				}()
				a := <-paused
				if when != "dispatches late" && r.count(`loom_delivery_attempts`) != 0 {
					t.Fatal("the dispatch is on record: this tests nothing")
				}

				r.deploy(r.process(r.reaction(0, "Paid")))
				if when == "dispatches late" { // this leader dies too, before the checkpoint
					whole := r.through(brokenPass{brokenCheckpoint{r.db}})
					_, _ = r.take(ctx)
					r.through(whole)
				} else {
					_, err := r.take(ctx)
					r.ok(err)
				}
				r.runs = nil
				until := r.clock.Now().Add(attemptLease)
				if left == "retry" { // its last one, which parks the event at version 1
					r.fires(time.Minute/4, "Paid@0") // the reaction says 0, the delivery is at 1
				}
				id := r.letters(1)[0].ID
				r.deploy(r.two2one())
				r.say = func(ctx context.Context, version int, _ *Event) error { return r.act(ctx, "dispatch", version) }
				refused := func(why string) {
					t.Helper()
					if err := move(r.deliveryRig, r.Client, id); !errors.Is(err, ErrWorkflowMigrationRefused) || !strings.Contains(err.Error(), why) {
						t.Fatalf("moved: %v, want %q", err, why)
					}
				}
				if when != "dispatches late" || left != "letter" { // a move leaves a row, which puts it on record
					refused("try again after " + until.UTC().Format(time.RFC3339))
				}

				switch when {
				case "goes on": // it is on record before that time has passed, and stays there
					r.clock.Jump(attemptLease / 4)
					a.renew()
					refused("has not ended")
					r.clock.Jump(attemptLease - time.Second)
					a.renew()
					r.clock.Jump(attemptLease / 4)
					refused("has not ended")
				case "dispatches late": // long after the other leader has left the letter
					r.waits()
					resume <- struct{}{}
					<-paused
					refused("has not ended")
				}
				close(resume)
				r.ok(<-result)
				switch when {
				case "goes on", "has succeeded", "dispatches late":
					refused("settled")
					if got := r.done(); !slices.Equal(got, []string{"dispatch@1"}) {
						t.Errorf("done %v", got)
					}
				default:
					r.waits()
					r.ok(move(r.deliveryRig, r.Client, id))
				}
			})
		}
	}
}
