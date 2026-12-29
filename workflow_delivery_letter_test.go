package loom

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// quiet is a version 2 that makes no journaled call for this event, and a version 1 that charges.
func (o *charges) quiet(ctx context.Context, version int, evt *Event) error {
	if version == 2 {
		return nil
	}
	return o.pay(ctx, version, evt)
}

var errClosed = errors.New("the bank is closed")

func closedBank(context.Context, int, *Event) error { return errClosed }

// A delivery can have more than one dead letter, or finish while it has one: the bus
// delivers it again. A redrive goes on at the version of the delivery all the same,
// or it makes the outside call again under the name that another version has for it.
// Of a delivery that has finished, it only removes the letter.
func TestALetterKeepsTheVersionOfItsDelivery(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := operator(t.Context(), "ada")
		both := func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, "Billed"), r.reaction(1, "Billed")) }
		must := func(t *testing.T, err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		// stale is a letter of a version 2 delivery that then finished.
		stale := func(t *testing.T, then func(*charges) func(context.Context, int, *Event) error) (*deliveryRig, *charges, int64) {
			r, bank := newDeliveryRig(t, store), &charges{}
			r.deploy(both(r))
			r.say = closedBank
			must(t, r.deliver(7, "Billed"))
			r.say = then(bank)
			must(t, r.deliver(7, "Billed"))
			r.open()
			r.ran("Billed@2", "Billed@2", "Billed@2", "Billed@2")
			return r, bank, r.letters(1)[0].ID
		}
		quiet := func(b *charges) func(context.Context, int, *Event) error { return b.quiet }
		pays := func(b *charges) func(context.Context, int, *Event) error { return b.pay }

		t.Run("finished without an effect", func(t *testing.T) {
			r, bank, id := stale(t, quiet)
			r.counts(WorkflowVersion{Kind: "delivery", Name: "notify", Version: 2, Open: 1})
			must(t, r.RedriveDeadLetter(ctx, id))
			r.ran()
			r.letters(0)
			bank.made(t)
			r.counts()
		})
		t.Run("finished, and its effects deleted", func(t *testing.T) {
			r, bank, id := stale(t, pays)
			if _, err := r.db.Exec(ctx, `DELETE FROM loom_effects`); err != nil {
				t.Fatal(err)
			}
			must(t, r.RedriveDeadLetter(ctx, id))
			r.ran()
			bank.made(t, "capture")
		})
		t.Run("finished with an effect, letter without a version", func(t *testing.T) {
			r, bank, id := stale(t, pays)
			strip := `UPDATE loom_dead_letters SET envelope = envelope - 'delivery_version'`
			if !store.Postgres() {
				strip = `UPDATE loom_dead_letters SET envelope = json_remove(envelope, '$.delivery_version')`
			}
			if _, err := r.db.Exec(ctx, strip); err != nil {
				t.Fatal(err)
			}
			r.counts(WorkflowVersion{Kind: "delivery", Name: "notify", Version: 2, Open: 1})
			must(t, r.RedriveDeadLetter(ctx, id))
			r.ran()
			bank.made(t, "capture")
		})
		t.Run("on a build that lacks the version", func(t *testing.T) {
			r, bank, id := stale(t, quiet)
			r.deploy(r.process(r.reaction(1, "Billed")))
			must(t, r.RedriveDeadLetter(ctx, id))
			r.ran()
			r.letters(0)
			bank.made(t)
		})
		t.Run("on a build without @v", func(t *testing.T) {
			r, bank, id := stale(t, quiet)
			r.deploy(r.process(r.reaction(0, "Billed")))
			must(t, r.RedriveDeadLetter(ctx, id))
			r.ran()
			r.letters(0)
			bank.made(t)
		})
		t.Run("on a build without the process", func(t *testing.T) {
			r, bank, id := stale(t, quiet)
			r.deploy()
			must(t, r.RedriveDeadLetter(ctx, id))
			r.ran()
			r.letters(0)
			bank.made(t)
		})
		t.Run("not finished, on a build that cannot run it", func(t *testing.T) {
			for _, how := range []string{"lacks the version", "without the process"} {
				r, bank := newDeliveryRig(t, store), &charges{}
				r.deploy(both(r))
				r.say = closedBank
				must(t, r.deliver(7, "Billed"))
				id := r.letters(1)[0].ID
				why := "at [1]"
				if how == "lacks the version" {
					r.deploy(r.process(r.reaction(1, "Billed")))
				} else {
					r.deploy()
					why = "no process notify"
				}
				r.say, r.runs = bank.pay, nil
				if err := r.RedriveDeadLetter(ctx, id); err == nil {
					t.Error("it ran")
				}
				r.ran()
				r.held(2, why)
				r.deploy(both(r))
				must(t, r.RedriveDeadLetter(ctx, id))
				r.ran("Billed@2")
				bank.made(t, "capture")
			}
		})
		t.Run("before versions, no trace of one", func(t *testing.T) {
			r, bank := newDeliveryRig(t, store), &charges{}
			r.deploy(r.process(r.reaction(0, "Billed")))
			r.say = closedBank
			must(t, r.deliver(7, "Billed"))
			r.deploy(both(r))
			r.say, r.runs = bank.pay, nil
			r.counts(WorkflowVersion{Kind: "delivery", Name: "notify", Version: 1, Open: 1})
			must(t, r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
			r.ran("Billed@1")
		})

		// two letters of one delivery at 2; one is moved to 1 and finishes there
		for _, c := range []struct {
			name string
			say  func(*charges) func(context.Context, int, *Event) error
			made []string
		}{
			{"moved to 1, which charges", pays, []string{"charge"}},
			{"moved to 1, which makes no call", func(b *charges) func(context.Context, int, *Event) error {
				return func(ctx context.Context, v int, e *Event) error {
					if v == 1 {
						return nil
					}
					return b.pay(ctx, v, e)
				}
			}, nil}, // the other letter still says 2, but the delivery is over
		} {
			t.Run(c.name, func(t *testing.T) {
				r, bank := newDeliveryRig(t, store), &charges{}
				r.deploy(both(r))
				r.say = closedBank
				must(t, r.deliver(7, "Billed"))
				must(t, r.deliver(7, "Billed"))
				ls := r.letters(2)
				r.say, r.runs = c.say(bank), nil
				_, err := r.RedriveDeadLetterAs(ctx, ls[0].ID, WorkflowRedrive{To: 1, Reason: "2 is broken"})
				must(t, err)
				must(t, r.RedriveDeadLetter(ctx, ls[1].ID))
				r.ran("Billed@1")
				r.letters(0)
				bank.made(t, c.made...)
			})
		}

		t.Run("a retry beside a letter that was moved to 1", func(t *testing.T) {
			r, bank := newDeliveryRig(t, store), &charges{}
			r.retry = &RetryPolicy{Max: 5, Min: time.Minute, MaxBackoff: time.Minute}
			r.deploy(both(r))
			r.say = func(context.Context, int, *Event) error { return Persistent(errClosed) }
			must(t, r.deliver(7, "Billed"))
			r.say = closedBank
			must(t, r.deliver(7, "Billed")) // arms a retry
			r.say, r.runs = bank.pay, nil
			_, err := r.RedriveDeadLetterAs(ctx, r.letters(1)[0].ID, WorkflowRedrive{To: 1, Reason: "2 is broken"})
			must(t, err)
			r.ran("Billed@1")
			r.fires(time.Hour)
			bank.made(t, "charge")
		})
		t.Run("a retry that ends as a letter keeps the version", func(t *testing.T) {
			r, bank := newDeliveryRig(t, store), &charges{}
			r.retry = &RetryPolicy{Max: 1, Min: time.Minute, MaxBackoff: time.Minute}
			r.deploy(both(r))
			r.say = closedBank
			must(t, r.deliver(7, "Billed"))
			r.runs = nil
			r.fires(time.Hour, "Billed@2")
			r.say = bank.quiet
			must(t, r.deliver(7, "Billed"))
			r.open()
			r.runs = nil
			must(t, r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
			r.ran()
			bank.made(t)
		})
		t.Run("a held letter keeps the version", func(t *testing.T) {
			r, bank := newDeliveryRig(t, store), &charges{}
			r.deploy(both(r))
			r.say = killed
			r.dies(func() { _ = r.deliver(7, "Billed") })
			r.deploy(r.process(r.reaction(1, "Billed")))
			must(t, r.deliver(7, "Billed"))
			id := r.held(2, "at [1]").ID
			r.deploy(both(r))
			r.say, r.runs = bank.quiet, nil
			must(t, r.deliver(7, "Billed")) // the bus again: it finishes at 2
			r.open()
			must(t, r.RedriveDeadLetter(ctx, id))
			r.ran("Billed@2")
			bank.made(t)
		})
		t.Run("a letter without @v has no version in it", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(0, "Billed")))
			r.say = closedBank
			must(t, r.deliver(7, "Billed"))
			if raw := string(r.letters(1)[0].Envelope); strings.Contains(raw, "delivery_version") {
				t.Errorf("the letter is %s", raw)
			}
		})
	})
}

// A delivery parks, comes again and succeeds, and then its dead letter is redriven.
func TestAStaleLetterMakesNoSecondCall(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		for _, how := range []string{"redrive", "ladder", "without @v"} {
			t.Run("foreign duplicate, "+how, func(t *testing.T) {
				r, bank := newDeliveryRig(t, store), &charges{}
				if how == "ladder" {
					r.ladder = []time.Duration{time.Minute}
				}
				if how == "without @v" {
					r.deploy(r.process(r.reaction(0, "Billed")))
				} else {
					r.deploy(r.process(r.reaction(2, "Billed"), r.reaction(1, "Billed")))
				}
				r.say = func(context.Context, int, *Event) error { return errClosed }
				if err := r.deliver(7, "Billed"); err != nil {
					t.Fatal(err)
				}
				id := r.letters(1)[0].ID
				r.say = bank.pay
				if err := r.deliver(7, "Billed"); err != nil { // the bus delivers it again
					t.Fatal(err)
				}
				if how == "ladder" {
					r.clock.Jump(time.Hour)
					if _, err := r.db.Exec(ctx, `UPDATE loom_dead_letters SET redrive_at=$1`, time.Now().UTC().Add(-time.Hour)); err != nil {
						t.Fatal(err)
					}
					if err := r.redriveDue(ctx); err != nil {
						t.Fatal(err)
					}
				} else if err := r.RedriveDeadLetter(ctx, id); err != nil {
					t.Fatal(err)
				}
				if len(bank.calls) != 1 {
					t.Errorf("outside calls %v", bank.calls)
				}
			})
		}
		t.Run("local, checkpoint write failed once", func(t *testing.T) {
			r, bank := newDeliveryRig(t, store), &charges{}
			r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
			r.pay()
			r.say = func(context.Context, int, *Event) error { return errClosed }
			whole := r.db
			g02SetStorage(t, r.Client, brokenCheckpoint{whole})
			if _, err := r.take(ctx); err == nil {
				t.Fatal("went on")
			}
			g02SetStorage(t, r.Client, whole)
			r.say = bank.pay
			for range 3 {
				if _, err := r.take(ctx); err != nil {
					t.Fatal(err)
				}
			}
			for _, l := range r.letters(1) {
				if err := r.RedriveDeadLetter(ctx, l.ID); err != nil {
					t.Fatal(err)
				}
			}
			if len(bank.calls) != 1 {
				t.Errorf("outside calls %v", bank.calls)
			}
		})
	})
}

// beforeBegin runs something once, before the next transaction begins.
type beforeBegin struct {
	Storage
	run func()
}

func (s *beforeBegin) Begin(ctx context.Context) (Tx, error) {
	if f := s.run; f != nil {
		s.run = nil
		f()
	}
	return s.Storage.Begin(ctx)
}

// The bus delivers an event twice, and each delivery parks after the call was made.
func TestTwoLettersOfADeliveryMakeOneCall(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := operator(t.Context(), "ada")
		for _, first := range []string{"dismissed", "redriven"} {
			for _, v := range []int{2, 0} {
				name := "with @v, "
				if v == 0 {
					name = "without @v, "
				}
				t.Run(name+"one "+first+", the other redriven", func(t *testing.T) {
					r, bank := newDeliveryRig(t, store), &charges{}
					if v == 0 {
						r.deploy(r.process(r.reaction(0, "Billed")))
					} else {
						r.deploy(r.process(r.reaction(2, "Billed"), r.reaction(1, "Billed")))
					}
					// the call is made, and what follows it fails
					r.say = func(ctx context.Context, version int, evt *Event) error {
						return errors.Join(bank.pay(ctx, version, evt), errors.New("the ledger is closed"))
					}
					for range 2 { // the bus delivers it twice
						if err := r.deliver(7, "Billed"); err != nil {
							t.Fatal(err)
						}
					}
					ls := r.letters(2)
					r.say = bank.pay
					if first == "dismissed" {
						if _, err := r.DismissDeadLetter(ctx, ls[1].ID, "a duplicate of the other"); err != nil {
							t.Fatal(err)
						}
					} else if err := r.RedriveDeadLetter(ctx, ls[1].ID); err != nil {
						t.Fatal(err)
					}
					// It may be refused: the delivery was dismissed. It makes no call either way.
					if err := r.RedriveDeadLetter(ctx, ls[0].ID); err != nil && first != "dismissed" {
						t.Fatal(err)
					}
					if len(bank.calls) != 1 {
						t.Errorf("outside calls %v", bank.calls)
					}
				})
			}
		}
		t.Run("a stalled leader leaves a finished delivery alone", func(t *testing.T) {
			r, bank := newDeliveryRig(t, store), &charges{}
			r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
			r.pay()
			r.say = killed
			r.stepDies("Paid@2")
			r.say = bank.pay
			good, goodTake := r.Client, r.take
			r.deploy(r.process(r.reaction(1, "Paid"))) // lacks 2
			old := r.db
			r.db = &beforeBegin{Storage: old, run: func() {
				if _, err := goodTake(ctx); err != nil {
					t.Error(err)
				}
			}}
			if _, err := r.take(ctx); err != nil {
				t.Fatal(err)
			}
			r.Client = good
			r.open()
			r.letters(0) // it finished
			bank.made(t, "capture")
		})
	})
}
