package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

type (
	paidEvent   struct{}
	closedEvent struct{}
	recordPaid  struct{ CommandBase }
	recordClose struct{ CommandBase }
)

func (*paidEvent) LoomEvent() string     { return "Paid" }
func (*closedEvent) LoomEvent() string   { return "Closed" }
func (*recordPaid) LoomCommand() string  { return "RecordPaid" }
func (*recordClose) LoomCommand() string { return "RecordClose" }
func deliveryNow() (now time.Time)       { return time.Now().UTC().Truncate(time.Microsecond) }

// deliveryRig is one store on which builds with different versions of the
// process notify work, one after another. Nothing runs by itself.
type deliveryRig struct {
	*Client // the build deployed last
	t       *testing.T
	store   e2e.ResourceStore
	clock   *faultschedule.Clock
	release int64
	bus     *startupBus
	take    func(context.Context) (int, error)

	mu   sync.Mutex
	runs []string // "Paid@1" for each reaction, in order
	// say is what a reaction does, besides being noted
	say func(ctx context.Context, version int, evt *Event) error
	// ladder and reconcile are for the next build
	ladder    []time.Duration
	reconcile map[string]ReconcileFunc
	retry     *RetryPolicy
	ours      bool // the next build declares Billed as an event of its own
}

func newDeliveryRig(t *testing.T, store e2e.ResourceStore) *deliveryRig {
	t.Helper()
	return &deliveryRig{t: t, store: store.Another(t), clock: faultschedule.NewClock(deliveryNow())}
}

// reaction is notify at one version: version 1 charges, 2 captures.
func (r *deliveryRig) reaction(version int, events ...string) ReactionDef {
	return ReactionDef{Version: version, Events: events, Effects: []string{[]string{"charge", "charge", "capture"}[version]},
		React: func(ctx context.Context, evt *Event) ([]Command, error) {
			r.mu.Lock()
			r.runs = append(r.runs, fmt.Sprintf("%s@%d", evt.Type, version))
			say := r.say
			r.mu.Unlock()
			if say == nil {
				return nil, nil
			}
			return nil, say(ctx, version, evt)
		}}
}

// process is notify with a current version, 0 for one that declares none.
func (r *deliveryRig) process(current ReactionDef, carried ...ReactionDef) *ReactorDef {
	return &ReactorDef{Name: "notify", From: FromOrigin, Version: current.Version, Events: current.Events, Effects: current.Effects,
		React: current.React, Retry: r.retry, Carried: carried}
}

func (r *deliveryRig) config(processes ...*ReactorDef) Config {
	record := func(name string, evt any, cmd func() Command) *CommandDef {
		return &CommandDef{Name: name, New: cmd, Emits: []string{strings.Replace(name, "Record", "", 1)},
			Handle: func(context.Context, AggregateState, Command) ([]any, error) { return []any{evt}, nil }}
	}
	reg := &Registry{Service: "shop", Processes: processes, Events: []*EventDef{
		{Name: "Paid", SchemaVersion: 1, New: func() any { return &paidEvent{} }},
		{Name: "Closed", SchemaVersion: 1, New: func() any { return &closedEvent{} }},
		{Name: "Billed", Service: "billing", SchemaVersion: 1, New: func() any { return &struct{}{} }},
		{Name: "Voided", Service: "billing", SchemaVersion: 1, New: func() any { return &struct{}{} }},
	}, Aggregates: []*AggregateDef{{Name: "Order", NewState: func() AggregateState { return &handoffState{} }, Commands: []*CommandDef{
		record("RecordPaid", &paidEvent{}, func() Command { return &recordPaid{} }),
		record("RecordClose", &closedEvent{}, func() Command { return &recordClose{} }),
	}}}}
	reg.Aggregates[0].Commands[1].Emits = []string{"Closed"}
	if r.ours {
		reg.Events[2].Service = ""
	}
	r.release++
	generation := r.release
	if !r.store.Postgres() {
		generation = -1
	}
	r.bus = &startupBus{}
	return Config{DB: r.store.DB, SQLitePath: r.store.SQLitePath, Registry: reg, Generation: generation, Release: r.release, Bus: r.bus,
		RedriveLadder: r.ladder, Reconcile: r.reconcile, Logger: slog.New(slog.DiscardHandler)}
}

// deploy replaces the build, whose process takes the lease.
func (r *deliveryRig) deploy(processes ...*ReactorDef) {
	r.t.Helper()
	c, err := newSimulatedClient(r.config(processes...), r.clock)
	if err != nil {
		r.t.Fatal(err)
	}
	if s, ok := c.db.(*workflowTestStorage).store.(*sqliteStorage); ok {
		r.t.Cleanup(func() { _ = s.db.Close() })
	}
	if r.Client == nil {
		if err := c.Migrate(r.t.Context()); err != nil {
			r.t.Fatal(err)
		}
	}
	r.Client = c
	r.take = nil
	for _, p := range processes {
		if local, foreign := c.splitSubscriptions(p); len(local) > 0 {
			step := c.processStep(p, local, newRunnerPos("process:"+p.Name, nil))
			c.leader.Store(true)
			r.take = func(ctx context.Context) (int, error) {
				head, err := c.maxLogSeq(ctx)
				if err != nil {
					return 0, err
				}
				c.fan.setHead(head)
				return step(ctx)
			}
		} else if len(foreign) > 0 {
			if err := c.subscribeForeign(r.t.Context(), p, foreign); err != nil {
				r.t.Fatal(err)
			}
		}
	}
}

func (r *deliveryRig) pay() int64    { return r.record(&recordPaid{}) }
func (r *deliveryRig) closes() int64 { return r.record(&recordClose{}) }

func (r *deliveryRig) record(cmd Command) int64 {
	r.t.Helper()
	base := CommandBase{Namespace: "ns", AggregateID: uuid.New()}
	switch cmd := cmd.(type) {
	case *recordPaid:
		cmd.CommandBase = base
	case *recordClose:
		cmd.CommandBase = base
	}
	if err := r.Dispatch(r.t.Context(), cmd); err != nil {
		r.t.Fatal(err)
	}
	seq, err := r.maxLogSeq(r.t.Context())
	if err != nil {
		r.t.Fatal(err)
	}
	return seq
}

// ran takes the reactions since the last call.
func (r *deliveryRig) ran(want ...string) {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Equal(r.runs, want) {
		r.t.Fatalf("reactions %v, want %v", r.runs, want)
	}
	r.runs = nil
}

// step takes the log to its end.
func (r *deliveryRig) step(want ...string) {
	r.t.Helper()
	for range 3 {
		if _, err := r.take(r.t.Context()); err != nil {
			r.t.Fatal(err)
		}
	}
	r.ran(want...)
}

// dies runs what ends with the death of the process that does it.
func (r *deliveryRig) dies(run func()) {
	r.t.Helper()
	defer func() {
		if got := recover(); got != "killed" {
			r.t.Fatalf("it ended with %v", got)
		}
	}()
	run()
}

func (r *deliveryRig) stepDies(want ...string) {
	r.t.Helper()
	r.dies(func() { _, _ = r.take(r.t.Context()) })
	r.ran(want...)
}

func killed(context.Context, int, *Event) error { panic("killed") }

// fires fires the retry that is due after wait.
func (r *deliveryRig) fires(wait time.Duration, want ...string) {
	r.t.Helper()
	r.clock.Jump(wait)
	if n, err := (&replayRun{c: r.Client}).fireTimer(r.t.Context()); err != nil || n != 1 {
		r.t.Fatalf("fired %d, %v", n, err)
	}
	r.ran(want...)
}

func (r *deliveryRig) deliver(seq int64, typ string) error {
	return r.deliverFrom("billing", seq, typ)
}

// deliverFrom is deliver from a service, or from a publisher that names none. The same event comes with the same
// envelope each time, as a bus brings it again.
func (r *deliveryRig) deliverFrom(service string, seq int64, typ string) error {
	id := uuid.NewSHA1(uuid.NameSpaceOID, fmt.Appendf(nil, "%s:%d %s", service, seq, typ))
	return r.bus.handler(r.t.Context(), &Envelope{Service: service, Namespace: "ns", AggregateType: "Bill", AggregateID: id.String(),
		Version: 1, GlobalSeq: seq, Type: typ, SchemaVersion: 1, At: "2026-12-01T10:00:00.123456789Z", Data: json.RawMessage(`{"n":7}`)})
}

// open checks which deliveries the store has a version of.
func (r *deliveryRig) open(want ...string) {
	r.t.Helper()
	rows, err := r.db.Query(r.t.Context(), `SELECT process, event_key, version FROM loom_delivery_versions ORDER BY event_key`)
	if err != nil {
		r.t.Fatal(err)
	}
	got, err := collectRows(rows, func(row ScanRow) (string, error) {
		var process, key string
		var version int
		err := row.Scan(&process, &key, &version)
		return fmt.Sprintf("%s %s@%d", process, key, version), err
	})
	if err != nil || !slices.Equal(got, want) {
		r.t.Fatalf("open deliveries %v, want %v (%v)", got, want, err)
	}
}

func shopDelivery(seq int64, version int) string {
	return fmt.Sprintf("notify shop:%d@%d", seq, version)
}

func (r *deliveryRig) letters(n int) []DeadLetter {
	r.t.Helper()
	all, err := r.DeadLetters(r.t.Context(), 0)
	if err != nil || len(all) != n {
		r.t.Fatalf("%d dead letters, want %d: %+v, %v", len(all), n, all, err)
	}
	return all
}

// held checks that one delivery is a dead letter that no handler fits.
func (r *deliveryRig) held(version int, carries string) DeadLetter {
	r.t.Helper()
	l := r.letters(1)[0]
	if l.Runner != "process:notify" || l.Failure == nil || l.Failure.Class != FailureDependency || l.Failure.Code != "no_workflow_handler" ||
		l.Failure.Owner != "operators" || !l.Failure.RetryAt.IsZero() {
		r.t.Fatalf("letter %+v failure %+v", l, l.Failure)
	}
	for _, want := range []string{fmt.Sprintf("deploy a build that carries version %d", version), carries} {
		if !strings.Contains(l.Failure.Remedy, want) || !strings.Contains(l.Error, want) {
			r.t.Fatalf("remedy %q, error %q, want %q", l.Failure.Remedy, l.Error, want)
		}
	}
	return l
}

func (r *deliveryRig) passed(seq int64) {
	r.t.Helper()
	if at, err := r.readCheckpoint(r.t.Context(), "process:notify"); err != nil || at < seq {
		r.t.Fatalf("checkpoint %d, want %d or later (%v)", at, seq, err)
	}
}

// brokenDelete is a store on which no delivery's version can be removed.
type brokenDelete struct {
	Storage
	settles bool // the row can still be written
}

type brokenDeleteTx struct {
	Tx
	settles bool
}

func (s brokenDelete) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return brokenDeleteTx{tx, s.settles}, err
}

func (tx brokenDeleteTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if strings.Contains(sql, "DELETE FROM loom_delivery_versions") || !tx.settles && strings.Contains(sql, "UPDATE loom_delivery_versions") {
		return nil, errors.New("the store is gone")
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

func TestWorkflowVersionDeliveryKeepsItsVersion(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		broken := func(context.Context, int, *Event) error { return errors.New("the bank is closed") }

		t.Run("a crash", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(1, "Paid"), r.reaction(2, "Paid")))
			first := r.pay()
			r.say = func(context.Context, int, *Event) error {
				r.open(shopDelivery(first, 1)) // recorded before the reaction
				panic("killed")
			}
			r.stepDies("Paid@1")
			r.open(shopDelivery(first, 1))
			if counts, err := r.WorkflowVersions(ctx); err != nil || !reflect.DeepEqual(counts, []WorkflowVersion{{"delivery", "notify", 1, 1, 0}}) {
				t.Errorf("counted %+v, %v", counts, err)
			}

			second := r.pay()
			r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
			r.say = nil
			r.step("Paid@1", "Paid@2")
			r.open()
			r.passed(second)
			r.letters(0)
		})

		t.Run("a build that only carries", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(1, "Paid")))
			first := r.pay()
			r.say = killed
			r.stepDies("Paid@1")

			// version 2 reacts to nothing, and version 1 only finishes
			second := r.pay()
			r.deploy(r.process(r.reaction(2), r.reaction(1, "Paid")))
			r.say = func(context.Context, int, *Event) error {
				r.open(shopDelivery(first, 1))
				return nil
			}
			r.step("Paid@1")
			r.open()
			r.passed(second)
			r.letters(0)
		})

		for _, settles := range []bool{false, true} {
			t.Run(fmt.Sprintf("its row goes with the checkpoint, or can be settled %v", settles), func(t *testing.T) {
				r := newDeliveryRig(t, store)
				p := r.process(r.reaction(1, "Paid"))
				r.deploy(p)
				seq := r.pay()
				whole := r.db
				g02SetStorage(t, r.Client, brokenDelete{whole, settles})
				if _, err := r.take(ctx); err == nil {
					t.Fatal("the step went on")
				}
				r.ran("Paid@1")
				g02SetStorage(t, r.Client, whole)
				if at, err := r.readCheckpoint(ctx, "process:notify"); err != nil || at >= seq {
					t.Fatalf("the checkpoint moved alone, to %d (%v)", at, err)
				}
				if settles { // by itself, so the reaction does not run again
					r.open(shopDelivery(seq, -1))
					r.step()
				} else { // the store has no record of the success
					r.open(shopDelivery(seq, 1))
					r.step("Paid@1")
				}
				r.open()
				r.passed(seq)
			})
		}

		t.Run("a retry, a dead letter and a redrive", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
			old, young := r.process(r.reaction(1, "Paid")), r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid"))
			r.deploy(old)
			seq := r.pay()
			r.say = broken
			r.step("Paid@1", "Paid@1", "Paid@1")
			r.passed(seq)
			r.open(shopDelivery(seq, 1))

			r.deploy(young)
			r.step()
			r.fires(2*time.Minute, "Paid@1")
			r.open(shopDelivery(seq, 1))
			r.fires(2*time.Minute, "Paid@1")
			letter := r.letters(1)[0]
			r.open(shopDelivery(seq, 1))
			if err := r.RedriveDeadLetter(ctx, letter.ID); err == nil {
				t.Fatal("redriven")
			}
			r.ran("Paid@1")
			r.letters(1)
			r.open(shopDelivery(seq, 1))
			r.deploy(young) // and through another start, which reads the open rows
			r.step()
			r.say = nil
			if err := r.RedriveDeadLetter(ctx, letter.ID); err != nil {
				t.Fatal(err)
			}
			r.ran("Paid@1")
			r.letters(0)
			r.open()
		})

		t.Run("a retry that succeeds", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
			r.deploy(r.process(r.reaction(1, "Paid")))
			r.pay()
			r.say = broken
			r.step("Paid@1", "Paid@1", "Paid@1")
			r.say = nil
			r.deploy(r.process(r.reaction(2), r.reaction(1, "Paid")))
			r.fires(2*time.Minute, "Paid@1")
			r.open()
		})

		t.Run("a dismissal", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(1, "Paid")))
			seq := r.pay()
			r.say = broken
			r.step("Paid@1", "Paid@1", "Paid@1")
			r.open(shopDelivery(seq, 1))
			if _, err := r.DismissDeadLetter(operator(ctx, "ada"), r.letters(1)[0].ID, "refunded"); err != nil {
				t.Fatal(err)
			}
			r.open()
		})

		t.Run("an event that only the old version reacts to", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(1, "Paid", "Closed")))
			seq := r.pay()
			r.say = killed
			r.stepDies("Paid@1")
			later := r.pay()
			r.closes()
			r.say = nil
			r.deploy(r.process(r.reaction(2, "Closed"), r.reaction(1, "Paid", "Closed")))
			r.open(shopDelivery(seq, 1))
			r.step("Paid@1", "Closed@2") // the later payment begins at 2, which has no reaction to it
			r.passed(later)
			r.open()
		})

		t.Run("from another service", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			old := func() *ReactorDef { return r.process(r.reaction(1, "Billed", "Voided")) }
			r.deploy(old())
			r.say = killed
			r.dies(func() { _ = r.deliver(7, "Billed") })
			r.ran("Billed@1")
			r.open("notify billing:7@1")

			r.say = nil
			r.deploy(r.process(r.reaction(2, "Voided"), r.reaction(1, "Billed", "Voided")))
			for _, d := range []struct {
				seq int64
				typ string
			}{{7, "Billed"}, {7, "Billed"}, {8, "Billed"}, {9, "Voided"}} {
				if err := r.deliver(d.seq, d.typ); err != nil {
					t.Fatal(err)
				}
			}
			r.ran("Billed@1", "Voided@2")
			r.open()
			if done, err := r.alreadyProcessed(ctx, "notify", "billing:7"); err != nil || !done {
				t.Errorf("no receipt: %v", err)
			}

			// one that is parked keeps it too, and takes it off with its receipt
			r.say = broken
			if err := r.deliver(10, "Voided"); err != nil {
				t.Fatal(err)
			}
			r.ran("Voided@2", "Voided@2", "Voided@2")
			r.open("notify billing:10@2")
			r.say = nil
			if err := r.RedriveDeadLetter(ctx, r.letters(1)[0].ID); err != nil {
				t.Fatal(err)
			}
			r.ran("Voided@2")
			r.open()

			// no handler, and no subscription to it either
			r.deploy(old())
			r.say = killed
			r.dies(func() { _ = r.deliver(11, "Billed") })
			r.ran("Billed@1")
			r.say = nil
			r.deploy(r.process(r.reaction(2, "Voided")))
			for range 2 {
				if err := r.deliver(11, "Billed"); err != nil {
					t.Fatal(err)
				}
			}
			r.ran()
			if l := r.held(1, "at [2]"); !strings.Contains(string(l.Envelope), "7") {
				t.Errorf("the envelope lost the event: %s", l.Envelope)
			}
			r.deploy(old())
			if err := r.RedriveDeadLetter(ctx, r.letters(1)[0].ID); err != nil {
				t.Fatal(err)
			}
			r.ran("Billed@1")
			r.open()
			if done, err := r.alreadyProcessed(ctx, "notify", "billing:11"); err != nil || !done {
				t.Errorf("no receipt: %v", err)
			}
		})

		for name, next := range map[string]func(r *deliveryRig) *ReactorDef{
			"no handler":                      func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Paid", "Closed")) },
			"no handler and no subscription":  func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Closed")) },
			"no handler, it has only a later": func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Paid"), ReactionDef{Version: 3}) },
		} {
			t.Run(name, func(t *testing.T) {
				r := newDeliveryRig(t, store)
				r.ladder = []time.Duration{time.Minute, time.Minute}
				old := func() *ReactorDef { return r.process(r.reaction(1, "Paid")) }
				r.deploy(old())
				seq := r.pay()
				r.say = killed
				r.stepDies("Paid@1")
				r.say = nil

				r.deploy(next(r))
				r.step()
				letter := r.held(1, "carries notify at [2")
				r.passed(seq)
				r.open(shopDelivery(seq, 1))
				if n := countResource(t, r.Client, `SELECT count(*) FROM loom_workflow_audit WHERE action='hold' AND outcome='done' AND process='notify'
					AND event_key=$1 AND from_version=1 AND aggregate_type='Order'`, fmt.Sprintf("shop:%d", seq)); n != 1 {
					t.Errorf("%d records of the hold", n)
				}

				// nothing but a build that has the version gets it going
				r.clock.Jump(time.Hour)
				if err := r.redriveDue(ctx); err != nil {
					t.Fatal(err)
				}
				err := r.RedriveDeadLetter(ctx, letter.ID)
				if f := classifiedWorkflowFailure(err); f == nil || f.Code != "no_workflow_handler" {
					t.Fatalf("redriven: %v", err)
				}
				r.deploy(next(r))
				r.step()
				r.held(1, "carries notify at [2")
				r.open(shopDelivery(seq, 1))

				r.deploy(old())
				r.step()
				if err := r.RedriveDeadLetter(ctx, letter.ID); err != nil {
					t.Fatal(err)
				}
				r.ran("Paid@1")
				r.letters(0)
				r.open()
			})
		}

		t.Run("no handler for a retry, or for a letter of another failure", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.retry = &RetryPolicy{Max: 1, Min: time.Minute, MaxBackoff: time.Minute}
			r.deploy(r.process(r.reaction(1, "Paid")))
			seq := r.pay()
			r.say = broken
			r.step("Paid@1", "Paid@1", "Paid@1")
			r.deploy(r.process(r.reaction(2, "Closed")))
			r.step()
			r.letters(0) // until its time comes
			r.fires(2 * time.Minute)
			letter := r.held(1, "at [2]")
			if letter.Attempts != 3 {
				t.Errorf("%d attempts", letter.Attempts)
			}
			r.open(shopDelivery(seq, 1))
			if n := countResource(t, r.Client, `SELECT count(*) FROM loom_timers`); n != 0 {
				t.Errorf("%d timers", n)
			}

			r.deploy(r.process(r.reaction(1, "Paid")))
			if err := r.RedriveDeadLetter(ctx, letter.ID); err == nil {
				t.Fatal("redriven")
			}
			r.ran("Paid@1")
			w05Exec(t, r.Client, `UPDATE loom_dead_letters SET error='the bank is closed', workflow_failure=NULL`)
			r.deploy(r.process(r.reaction(2, "Paid")))
			if err := r.RedriveDeadLetter(ctx, letter.ID); err == nil {
				t.Fatal("redriven")
			}
			r.ran()
			r.held(1, "at [2]")
		})

		t.Run("a rollback to a build without versions", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			plain := func() *ReactorDef { return r.process(r.reaction(0, "Paid")) }
			both := func() *ReactorDef { return r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")) }
			r.deploy(r.process(r.reaction(1, "Paid")))
			r.pay()
			r.say = killed
			r.stepDies("Paid@1")
			r.say = nil
			r.deploy(plain()) // which is version 1
			r.step("Paid@0")
			r.open()

			r.deploy(both())
			seq := r.pay()
			r.say = killed
			r.stepDies("Paid@2")
			r.say = nil
			later := r.pay()
			r.deploy(plain())
			r.step("Paid@0") // the later one
			r.held(2, "at [1]")
			r.passed(later)
			r.open(shopDelivery(seq, 2))
			r.deploy(both())
			r.step()
			if err := r.RedriveDeadLetter(ctx, r.letters(1)[0].ID); err != nil {
				t.Fatal(err)
			}
			r.ran("Paid@2")
			r.open()
		})

		t.Run("a row that another leader finished is dropped", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
			seq := r.pay()
			r.step("Paid@2")
			w05Exec(t, r.Client, `INSERT INTO loom_delivery_versions VALUES ('shop', 'notify', $1, 1, now())`, fmt.Sprintf("shop:%d", seq))
			r.deploy(r.process(r.reaction(2, "Paid")))
			r.step()
			r.open()
			r.letters(0)
		})

		t.Run("a build that starts", func(t *testing.T) {
			for name, next := range map[string]func(r *deliveryRig) []*ReactorDef{
				"without the event":   func(r *deliveryRig) []*ReactorDef { return []*ReactorDef{r.process(r.reaction(2, "Voided"))} },
				"without the process": func(*deliveryRig) []*ReactorDef { return nil },
			} {
				t.Run(name, func(t *testing.T) {
					r := newDeliveryRig(t, store)
					r.deploy(r.process(r.reaction(1, "Paid", "Billed")))
					seq := r.pay()
					r.say = killed
					r.stepDies("Paid@1")
					local, foreign := r.splitSubscriptions(r.reg.Processes[0])
					if len(local) != 1 {
						t.Fatal(local)
					}
					if err := r.subscribeForeign(ctx, r.reg.Processes[0], foreign); err != nil {
						t.Fatal(err)
					}
					r.dies(func() { _ = r.deliver(7, "Billed") })
					r.ran("Billed@1")
					r.say = nil

					c := openResourceTest(t, r.config(next(r)...))
					if err := c.Start(ctx, 20*time.Millisecond); err != nil {
						t.Fatal(err)
					}
					defer c.Close(context.Background())
					r.Client = c
					eventually(t, "the delivery to be held", func() bool {
						return countResource(t, c, `SELECT count(*) FROM loom_dead_letters`) == 1
					})
					r.held(1, "this build ")
					// the bus gives the other one back, to a subscription that the build has only for it
					if err := r.deliver(7, "Billed"); err != nil {
						t.Fatal(err)
					}
					for _, l := range r.letters(2) {
						if l.Failure == nil || l.Failure.Code != "no_workflow_handler" {
							t.Errorf("%+v", l)
						}
					}
					r.open("notify billing:7@1", shopDelivery(seq, 1))
					r.ran()
				})
			}
		})
	})
}

// provider is the other side of an effect: it takes a payment once for a key.
type provider struct {
	paid   map[string]int
	asked  []string // the keys of each submission and lookup
	broken bool     // the answer to a submission is lost
}

func (p *provider) pay(ctx context.Context, key string) error {
	_, err := OnceReconciled(ctx, key, json.RawMessage(`{"amount":5}`), func(_ context.Context, in EffectIntent) (string, error) {
		p.asked = append(p.asked, "submit "+in.ProviderKey)
		p.paid[in.ProviderKey]++
		if p.broken {
			return "", errors.New("the connection was lost")
		}
		return "receipt", nil
	}, func(_ context.Context, in EffectIntent) (string, EffectAcceptance, error) {
		p.asked = append(p.asked, "look up "+in.ProviderKey)
		if p.paid[in.ProviderKey] == 0 {
			return "", EffectAbsent, nil
		}
		return "receipt", EffectAccepted, nil
	})
	return err
}

func TestWorkflowVersionEffectInDoubtIsNotRepeated(t *testing.T) {
	names := []string{"charge", "charge", "capture"}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()

		t.Run("looked up", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.retry = &RetryPolicy{Max: 5, Min: time.Minute, MaxBackoff: time.Minute}
			bank := &provider{paid: map[string]int{}, broken: true}
			r.say = func(ctx context.Context, version int, _ *Event) error {
				err := bank.pay(ctx, names[version])
				if bank.broken {
					panic("killed") // in doubt, and nothing else is recorded
				}
				return err
			}
			r.deploy(r.process(r.reaction(1, "Paid")))
			r.pay()
			r.stepDies("Paid@1")
			bank.broken = false
			r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
			r.step("Paid@1")
			r.open()
			if len(bank.paid) != 1 || len(bank.asked) != 2 || strings.TrimPrefix(bank.asked[0], "submit ") != strings.TrimPrefix(bank.asked[1], "look up ") {
				t.Fatalf("the bank was asked %v", bank.asked)
			}
			effects, err := r.Effects(ctx, "", 0)
			if err != nil || len(effects) != 1 || effects[0].Key != "charge" || effects[0].Status != "done" || bank.paid[effects[0].ProviderKey] != 1 {
				t.Fatalf("effects %+v, %v", effects, err)
			}
			r.pay()
			r.step("Paid@2")
			if len(bank.paid) != 2 {
				t.Errorf("a new delivery did not pay by itself: %v", bank.asked)
			}
		})

		// Once has nobody to ask but a hook or an operator
		calls := 0
		once := func(die bool) func(context.Context, int, *Event) error {
			return func(ctx context.Context, version int, _ *Event) error {
				_, err := Once(ctx, names[version], func(context.Context) (string, error) {
					calls++
					if die {
						panic("killed")
					}
					return "receipt", nil
				})
				return err
			}
		}

		t.Run("a hook for an effect of the old version", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			calls = 0
			r.say = once(true)
			r.deploy(r.process(r.reaction(1, "Paid")))
			r.pay()
			r.stepDies("Paid@1")
			r.say = once(false)
			r.reconcile = map[string]ReconcileFunc{"charge": func(context.Context, string, string) (json.RawMessage, bool, error) {
				return json.RawMessage(`"receipt"`), true, nil
			}}
			r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
			r.step("Paid@1")
			if r.open(); calls != 1 {
				t.Errorf("%d calls", calls)
			}
		})

		t.Run("resolved by an operator", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			calls = 0
			r.say = once(true)
			r.deploy(r.process(r.reaction(1, "Paid")))
			seq := r.pay()
			r.stepDies("Paid@1")
			r.say = once(false)

			// a build without the handler neither settles nor repeats it
			r.deploy(r.process(r.reaction(2, "Paid")))
			r.step()
			letter := r.held(1, "at [2]")
			scope := fmt.Sprintf("process:notify/shop:%d", seq)
			if got, err := r.effectsInDoubt(ctx, r.db, &delivery{process: "notify", service: "shop", seq: seq}); err != nil || len(got) != 1 || got[0].Key != "charge" {
				t.Fatalf("in doubt: %+v, %v", got, err)
			}

			r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
			r.step()
			if err := r.RedriveDeadLetter(ctx, letter.ID); err == nil {
				t.Fatal("redriven while in doubt")
			}
			r.ran("Paid@1")
			if id, err := r.ResolveEffectRedrive(ctx, scope, "charge", json.RawMessage(`"receipt"`)); err != nil || id != letter.ID {
				t.Fatalf("resolved letter %d, %v", id, err)
			}
			r.ran("Paid@1")
			r.letters(0)
			if r.open(); calls != 1 {
				t.Errorf("%d calls", calls)
			}
		})
	})
}

// TestWorkflowVersionLegacyDelivery: a delivery from before versioning that left
// a trace is version 1, and one that left none begins at the current version.
func TestWorkflowVersionLegacyDelivery(t *testing.T) {
	broken := func(context.Context, int, *Event) error { return errors.New("the bank is closed") }
	paying := func(ctx context.Context, _ int, _ *Event) error {
		_, err := Once(ctx, "charge", func(context.Context) (string, error) { panic("killed") })
		return err
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		for _, build := range []struct {
			name string
			next func(r *deliveryRig) *ReactorDef
			fits bool
		}{
			{"carried", func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")) }, true},
			{"carried alone", func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Closed"), r.reaction(1, "Paid")) }, true},
			{"dropped", func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Paid")) }, false},
			{"dropped with the event", func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Closed")) }, false},
		} {
			fitting := func(want string) []string {
				if build.fits {
					return []string{want}
				}
				return nil
			}
			t.Run(build.name, func(t *testing.T) {
				legacy := func(t *testing.T) *deliveryRig {
					r := newDeliveryRig(t, store)
					r.deploy(r.process(r.reaction(0, "Paid")))
					return r
				}
				done := func(r *deliveryRig, seq int64) {
					r.t.Helper()
					if build.fits {
						r.letters(0)
						r.open()
						return
					}
					r.held(1, "at [2]")
					r.open(shopDelivery(seq, 1))
				}

				t.Run("an effect", func(t *testing.T) {
					r := legacy(t)
					seq := r.pay()
					r.say = paying
					r.stepDies("Paid@0")
					r.open() // nothing was recorded
					r.say = nil
					r.deploy(build.next(r))
					r.step(fitting("Paid@1")...)
					done(r, seq)
				})

				t.Run("a retry", func(t *testing.T) {
					r := newDeliveryRig(t, store)
					r.retry = &RetryPolicy{Max: 5, Min: time.Minute, MaxBackoff: time.Minute}
					r.deploy(r.process(r.reaction(0, "Paid")))
					seq := r.pay()
					r.say = broken
					r.step("Paid@0", "Paid@0", "Paid@0")
					r.deploy(build.next(r))
					if build.fits { // it is recorded before the reaction, and kept
						r.fires(2*time.Minute, "Paid@1")
						r.open(shopDelivery(seq, 1))
					}
					r.say = nil
					r.fires(2*time.Minute, fitting("Paid@1")...)
					done(r, seq)
				})

				t.Run("a dead letter", func(t *testing.T) {
					r := legacy(t)
					seq := r.pay()
					r.say = broken
					r.step("Paid@0", "Paid@0", "Paid@0")
					r.say = nil
					r.deploy(build.next(r))
					r.step()
					if err := r.RedriveDeadLetter(ctx, r.letters(1)[0].ID); (err == nil) != build.fits {
						t.Fatalf("redriven: %v", err)
					}
					r.ran(fitting("Paid@1")...)
					done(r, seq)
				})
			})
		}

		t.Run("no trace", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(0, "Paid")))
			seq := r.pay()
			r.say = killed
			r.stepDies("Paid@0")
			r.say = nil
			r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
			r.step("Paid@2")
			r.passed(seq)
			r.open()
		})

		t.Run("from another service", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(0, "Billed")))
			r.say = paying
			r.dies(func() { _ = r.deliver(7, "Billed") })
			r.say = broken
			if err := r.deliver(8, "Billed"); err != nil {
				t.Fatal(err)
			}
			r.say = killed
			r.dies(func() { _ = r.deliver(9, "Billed") })
			r.ran("Billed@0", "Billed@0", "Billed@0", "Billed@0", "Billed@0")
			r.say = nil
			r.deploy(r.process(r.reaction(2, "Billed"), r.reaction(1, "Billed")))
			for seq := range int64(3) {
				if err := r.deliver(7+seq, "Billed"); err != nil {
					t.Fatal(err)
				}
			}
			r.ran("Billed@1", "Billed@1", "Billed@2") // an effect, a dead letter, nothing
			r.open()
		})

		// This test once said that the copy is no trace, since a fork runs on
		// today's code, and wanted Paid@2. But version 2 has another name for the
		// call: it does not find the charge that was copied for it, and makes the
		// call again. A fork must not repeat what its source has done.
		t.Run("a fork's copy of an effect is a trace", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(0, "Paid")))
			seq := r.pay()
			w05Exec(t, r.Client, `UPDATE loom_events SET causation_id='fork:ns/x:1' WHERE global_seq=$1`, seq)
			w05Exec(t, r.Client, `INSERT INTO loom_effects (service, scope, key, status, result) VALUES ('shop', $1, 'charge', 'done', '1')`, fmt.Sprintf("process:notify/shop:%d", seq))
			r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
			r.step("Paid@1")
			r.open()
		})

		t.Run("one deploy at 1 leaves nothing unrecorded", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(1, "Paid")))
			r.pay()
			r.say = killed // without a trace but the row
			r.stepDies("Paid@1")
			r.say = nil
			r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
			r.step("Paid@1")
			r.open()
		})
	})
}
