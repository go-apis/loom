package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// charges is a reaction that makes one outside call, under the name that its
// version has for it.
type charges struct {
	calls []string
	die   bool // once the call is settled
}

func (o *charges) pay(ctx context.Context, version int, _ *Event) error {
	name := []string{"charge", "charge", "capture"}[version]
	_, err := Once(ctx, name, func(context.Context) (string, error) {
		o.calls = append(o.calls, name)
		return "receipt", nil
	})
	if o.die {
		panic("killed")
	}
	return err
}

func (o *charges) made(t *testing.T, want ...string) {
	t.Helper()
	if strings.Join(o.calls, " ") != strings.Join(want, " ") {
		t.Fatalf("outside calls %v, want %v", o.calls, want)
	}
}

// marks counts the dismissals that the store keeps for a checkpoint to pass.
func (r *deliveryRig) marks(want int) {
	r.t.Helper()
	if n := countResource(r.t, r.Client, `SELECT count(*) FROM loom_delivery_versions WHERE version=0`); n != want {
		r.t.Fatalf("%d marks of a dismissal, want %d", n, want)
	}
}

// leads has a build without a process do what a new leader does.
func (r *deliveryRig) leads() {
	r.t.Helper()
	if err := r.resumeDeliveries(r.t.Context()); err != nil {
		r.t.Fatal(err)
	}
}

// brokenLetters is a store on which no dead letter can be removed.
type brokenLetters struct{ Storage }

type brokenLettersTx struct{ Tx }

func (s brokenLetters) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return brokenLettersTx{tx}, err
}

func (tx brokenLettersTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if strings.Contains(sql, "DELETE FROM loom_dead_letters") {
		return nil, errors.New("the store is gone")
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

// brokenCheckpoint is a store on which no checkpoint can be written.
type brokenCheckpoint struct{ Storage }

func (s brokenCheckpoint) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if strings.Contains(sql, "loom_checkpoints") {
		return nil, errors.New("the store is gone")
	}
	return s.Storage.Exec(ctx, sql, args...)
}

// TestADismissedDeliveryStaysFinished: a delivery that was held since its
// process is gone, and then dismissed, does not run on a later build that has
// the process again, whose checkpoint is still before the event.
func TestADismissedDeliveryStaysFinished(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := operator(t.Context(), "ada")

		// gone leaves a delivery of version 1 that made its call, was cut off, and
		// is held by a build without the process.
		gone := func(t *testing.T) (r *deliveryRig, bank *charges, seq int64, letter DeadLetter) {
			r, bank = newDeliveryRig(t, store), &charges{die: true}
			r.say = bank.pay
			r.deploy(r.process(r.reaction(1, "Paid")))
			seq = r.pay()
			r.stepDies("Paid@1")
			bank.die = false
			r.deploy()
			r.leads()
			return r, bank, seq, r.held(1, "this build has no process notify")
		}
		dismiss := func(r *deliveryRig, id int64) {
			r.t.Helper()
			if _, err := r.DismissDeadLetter(ctx, id, "refunded"); err != nil {
				r.t.Fatal(err)
			}
			r.letters(0)
		}

		for name, next := range map[string]func(r *deliveryRig) *ReactorDef{
			"the same version again": func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(1, "Paid")) },
			"another version":        func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")) },
			"only another version":   func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Paid")) },
		} {
			t.Run(name, func(t *testing.T) {
				r, bank, seq, letter := gone(t)
				dismiss(r, letter.ID)
				r.marks(1)
				if counts, err := r.WorkflowVersions(ctx); err != nil || len(counts) != 0 {
					t.Errorf("a dismissed delivery counts as open: %+v, %v", counts, err)
				}
				if local, _, err := r.findOpenDeliveries(ctx); err != nil || local {
					t.Errorf("a dismissed delivery needs a leader: %v, %v", local, err)
				}

				// for as long as the checkpoint is before the event
				r.deploy()
				r.leads()
				r.marks(1)

				r.deploy(next(r))
				r.step()
				r.passed(seq)
				r.marks(0)
				r.open()
				r.letters(0)
				bank.made(t, "charge")

				r.pay() // and nothing else is passed
				r.step(fmt.Sprintf("Paid@%d", r.reg.Processes[0].Version))
			})
		}

		t.Run("a build that does not subscribe to the event", func(t *testing.T) {
			r, _, seq, letter := gone(t)
			dismiss(r, letter.ID)
			r.deploy(r.process(r.reaction(2, "Closed")))
			later := r.closes()
			r.step("Closed@2")
			r.passed(later)
			if later <= seq {
				t.Fatal("the events are not in order")
			}
			r.marks(0)
			r.letters(0)
		})

		t.Run("while the leader is about to pass it", func(t *testing.T) {
			r, bank, seq, letter := gone(t)
			r.deploy(r.process(r.reaction(2, "Paid")))
			r.leads() // it knows the letter, and has not stepped
			dismiss(r, letter.ID)
			r.marks(1)
			r.step()
			r.passed(seq)
			r.marks(0)
			bank.made(t, "charge")
		})

		t.Run("with the dismissal or not at all", func(t *testing.T) {
			r, _, seq, letter := gone(t)
			whole := r.db
			g02SetStorage(t, r.Client, brokenLetters{whole})
			if _, err := r.DismissDeadLetter(ctx, letter.ID, "refunded"); err == nil {
				t.Fatal("dismissed")
			}
			g02SetStorage(t, r.Client, whole)
			r.letters(1)
			r.open(shopDelivery(seq, 1))
		})

		t.Run("no mark once the checkpoint has passed", func(t *testing.T) {
			r, _, seq, letter := gone(t)
			r.deploy(r.process(r.reaction(2, "Paid")))
			r.step()
			r.passed(seq)
			dismiss(r, letter.ID)
			r.open()
		})

		t.Run("a letter whose checkpoint could not be written", func(t *testing.T) {
			// the leader parked it, and learns of the dismissal from the store alone
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(1, "Paid")))
			seq := r.pay()
			r.say = func(context.Context, int, *Event) error { return errors.New("the bank is closed") }
			whole := r.db
			g02SetStorage(t, r.Client, brokenCheckpoint{whole})
			if _, err := r.take(ctx); err == nil {
				t.Fatal("the step went on")
			}
			g02SetStorage(t, r.Client, whole)
			r.ran("Paid@1", "Paid@1", "Paid@1")
			dismiss(r, r.letters(1)[0].ID)
			r.step()
			r.passed(seq)
			r.letters(0)
		})
	})
}

// fork copies the stream of an event into another namespace, and answers the
// copy's sequence.
func (r *deliveryRig) fork(seq int64, from, to string) int64 {
	r.t.Helper()
	var id uuid.UUID
	if err := r.db.QueryRow(r.t.Context(), `SELECT aggregate_id FROM loom_events WHERE global_seq=$1`, seq).Scan(&id); err != nil {
		r.t.Fatal(err)
	}
	res, err := r.ForkStream(r.t.Context(), ForkOptions{Aggregate: "Order", Namespace: from, ID: id, ToNamespace: to})
	if err != nil || res.Effects != 1 || res.Seqs[seq] == 0 {
		r.t.Fatalf("forked %+v, %v", res, err)
	}
	return res.Seqs[seq]
}

// TestAForkKeepsTheVersionOfItsEffects: the reaction to a fork's copy of an
// event runs at the version whose effects it has, so that it finds them.
func TestAForkKeepsTheVersionOfItsEffects(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		only := func(version int) func(r *deliveryRig) *ReactorDef {
			return func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(version, "Paid")) }
		}
		both := func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")) }
		// paid is an instance whose payment ran to its end on a build.
		paid := func(t *testing.T, build func(r *deliveryRig) *ReactorDef) (*deliveryRig, *charges, int64) {
			r, bank := newDeliveryRig(t, store), &charges{}
			r.say = bank.pay
			r.deploy(build(r))
			seq := r.pay()
			r.step(fmt.Sprintf("Paid@%d", r.reg.Processes[0].Version))
			r.open()
			return r, bank, seq
		}

		t.Run("forked on the newer build", func(t *testing.T) {
			r, bank, seq := paid(t, only(1))
			r.deploy(both(r))
			r.step() // it leads already, and has read what is open
			first := r.fork(seq, "ns", "copy")
			r.open(shopDelivery(first, 1))
			r.step("Paid@1")
			r.passed(first)
			r.open()
			second := r.fork(first, "copy", "copy of the copy")
			r.step("Paid@1")
			r.passed(second)
			bank.made(t, "charge")

			r.pay()
			r.step("Paid@2")
			bank.made(t, "charge", "capture")
		})

		t.Run("forked before the newer build", func(t *testing.T) {
			r, bank, seq := paid(t, only(1))
			r.fork(seq, "ns", "copy")
			r.deploy(both(r))
			r.step("Paid@1")
			bank.made(t, "charge")
			r.open()
		})

		t.Run("an event that only the old version reacts to", func(t *testing.T) {
			r, bank, seq := paid(t, only(1))
			r.deploy(r.process(r.reaction(2, "Closed"), r.reaction(1, "Paid")))
			r.step()
			r.fork(seq, "ns", "copy")
			r.step("Paid@1")
			bank.made(t, "charge")
			r.open()
		})

		for name, c := range map[string]struct {
			ran, version int
			next         func(r *deliveryRig) *ReactorDef
		}{
			"no handler":                     {1, 1, only(2)},
			"no handler and no subscription": {1, 1, func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Closed")) }},
			"after a rollback":               {2, 2, only(1)},
			"after a rollback to no version": {2, 2, only(0)},
		} {
			t.Run(name, func(t *testing.T) {
				r, bank, seq := paid(t, only(c.ran))
				made := bank.calls
				r.deploy(c.next(r))
				r.step()
				copied := r.fork(seq, "ns", "copy")
				r.step()
				letter := r.held(c.version, "this build carries notify at")
				if !strings.Contains(string(letter.Envelope), `"copy"`) {
					t.Errorf("the letter is not the copy's: %s", letter.Envelope)
				}
				if name != "no handler and no subscription" { // else it is passed in memory at first
					r.passed(copied)
				}
				r.open(shopDelivery(copied, c.version))
				bank.made(t, made...)

				r.deploy(only(c.ran)(r))
				r.step()
				if err := r.RedriveDeadLetter(ctx, letter.ID); err != nil {
					t.Fatal(err)
				}
				r.ran(fmt.Sprintf("Paid@%d", c.ran))
				bank.made(t, made...)
				r.open()
			})
		}

		t.Run("from before versions", func(t *testing.T) {
			for _, when := range []string{"before the deploy", "after it"} {
				t.Run("forked "+when, func(t *testing.T) {
					r, bank, seq := paid(t, only(0))
					if n := countResource(t, r.Client, `SELECT count(*) FROM loom_effects WHERE definition_version IS NOT NULL`); n != 0 {
						t.Errorf("%d effects have a version", n)
					}
					if when == "before the deploy" {
						r.fork(seq, "ns", "copy")
						r.open()
					}
					r.deploy(both(r))
					if when != "before the deploy" {
						r.step()
						r.fork(seq, "ns", "copy")
					}
					r.step("Paid@1")
					bank.made(t, "charge")
					r.open()
				})
			}
		})

		t.Run("a source that was redriven as another version", func(t *testing.T) {
			r, bank := newDeliveryRig(t, store), &charges{}
			r.deploy(both(r))
			seq := r.pay()
			r.say = func(ctx context.Context, version int, evt *Event) error {
				return errors.Join(bank.pay(ctx, version, evt), errors.New("the bank is slow"))
			}
			r.step("Paid@2", "Paid@2", "Paid@2")
			r.say = bank.pay
			r.waits() // the leader had just taken over: until then the letter is not moved
			if _, err := r.RedriveDeadLetterAs(operator(ctx, "ada"), r.letters(1)[0].ID, WorkflowRedrive{To: 1, Reason: "2 is broken"}); err != nil {
				t.Fatal(err)
			}
			r.ran("Paid@1")
			bank.made(t, "capture", "charge")
			var id uuid.UUID
			if err := r.db.QueryRow(ctx, `SELECT aggregate_id FROM loom_events WHERE global_seq=$1`, seq).Scan(&id); err != nil {
				t.Fatal(err)
			}
			if _, err := r.ForkStream(ctx, ForkOptions{Aggregate: "Order", Namespace: "ns", ID: id, ToNamespace: "copy"}); err != nil {
				t.Fatal(err)
			}
			r.step("Paid@1") // as the source ended
			bank.made(t, "capture", "charge")
		})

		t.Run("an effect with a provider key", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			bank := &provider{paid: map[string]int{}}
			r.say = func(ctx context.Context, version int, _ *Event) error {
				return bank.pay(ctx, []string{"charge", "charge", "capture"}[version])
			}
			r.deploy(only(1)(r))
			seq := r.pay()
			r.step("Paid@1")
			r.deploy(both(r))
			r.fork(seq, "ns", "copy")
			r.step("Paid@1")
			if len(bank.asked) != 1 {
				t.Errorf("the bank was asked %v", bank.asked)
			}
		})

		t.Run("a run of other events ends before a copy", func(t *testing.T) {
			r, _, seq := paid(t, only(1))
			before := r.closes()
			copied := r.fork(seq, "ns", "copy")
			if to, err := r.ignoredBeforeFork(ctx, r.db, seq, []string{"Billed"}); err != nil || to != before {
				t.Errorf("passed to %d, want %d: the copy is %d (%v)", to, before, copied, err)
			}
		})

		t.Run("a running build without the process", func(t *testing.T) {
			r, bank, seq := paid(t, only(1))
			c := openResourceTest(t, r.config())
			if err := c.Start(ctx, 20*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			defer c.Close(context.Background())
			r.Client = c
			eventually(t, "the first beat", c.newest)
			copied := r.fork(seq, "ns", "copy")
			r.held(1, "this build has no process notify")
			r.open(shopDelivery(copied, 1))
			bank.made(t, "charge")
		})
	})
}
