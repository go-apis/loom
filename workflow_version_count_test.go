package loom

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// counts checks what WorkflowVersions answers.
func (r *deliveryRig) counts(want ...WorkflowVersion) {
	r.t.Helper()
	if got, err := r.WorkflowVersions(r.t.Context()); err != nil || !slices.Equal(got, want) {
		r.t.Fatalf("counted %+v, want %+v (%v)", got, want, err)
	}
}

// again has whoever may have the delivery run it: the log, the bus, a retry, and
// an operator who redrives the letters. It answers the reactions.
func (r *deliveryRig) again(foreign bool) (ran []string) {
	r.t.Helper()
	ctx := r.t.Context()
	for range 3 {
		if foreign {
			if err := r.deliver(7, "Billed"); err != nil {
				r.t.Fatal(err)
			}
		} else if _, err := r.take(ctx); err != nil {
			r.t.Fatal(err)
		}
	}
	r.clock.Jump(time.Hour)
	if _, err := (&replayRun{c: r.Client}).fireTimer(ctx); err != nil {
		r.t.Fatal(err)
	}
	letters, err := r.DeadLetters(ctx, 0)
	if err != nil {
		r.t.Fatal(err)
	}
	for _, l := range letters {
		if err := r.RedriveDeadLetter(ctx, l.ID); err != nil {
			if f := classifiedWorkflowFailure(err); f == nil || f.Code != NoWorkflowHandler {
				r.t.Fatal(err)
			}
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	ran, r.runs = r.runs, nil
	return ran
}

// TestWorkflowVersionsCountsOldLetters: work from before versions counts at
// version 1 for as long as something may still run it. So once nothing is counted
// at a version, a build without it finds nothing that needs it.
func TestWorkflowVersionsCountsOldLetters(t *testing.T) {
	broken := func(context.Context, int, *Event) error { return errors.New("the bank is closed") }
	cutOff := func(ctx context.Context, _ int, _ *Event) error { // once the call is settled
		_, _ = Once(ctx, "charge", func(context.Context) (string, error) { return "receipt", nil })
		panic("killed")
	}
	one := WorkflowVersion{Kind: "delivery", Name: "notify", Version: 1, Open: 1}

	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := operator(t.Context(), "ada")
		for _, from := range []struct {
			name    string
			foreign bool
		}{{"its own log", false}, {"another service", true}} {
			event := "Paid"
			if from.foreign {
				event = "Billed"
			}
			// comes hands the event to the process of a build without versions.
			comes := func(r *deliveryRig) {
				if from.foreign {
					_ = r.deliver(7, event)
					return
				}
				r.pay()
				_, _ = r.take(ctx)
			}
			for _, left := range []struct {
				name  string
				retry *RetryPolicy
				leave func(r *deliveryRig)
			}{
				{"a dead letter", nil, func(r *deliveryRig) { r.say = broken; comes(r); r.letters(1) }},
				{"a retry", &RetryPolicy{Max: 5, Min: time.Minute, MaxBackoff: time.Minute}, func(r *deliveryRig) {
					r.say = broken
					comes(r)
					if n := countResource(r.t, r.Client, `SELECT count(*) FROM loom_timers`); n != 1 {
						r.t.Fatalf("%d retries", n)
					}
				}},
				{"an effect, cut off", nil, func(r *deliveryRig) { r.say = cutOff; r.dies(func() { comes(r) }) }},
			} {
				t.Run(left.name+" of "+from.name, func(t *testing.T) {
					begun := func(t *testing.T) *deliveryRig {
						r := newDeliveryRig(t, store)
						r.retry = left.retry
						r.deploy(r.process(r.reaction(0, event)))
						r.counts()
						left.leave(r)
						r.say, r.runs = nil, nil
						r.open() // it has no version
						r.counts(one)
						return r
					}
					both := func(r *deliveryRig) *ReactorDef { return r.process(r.reaction(2, event), r.reaction(1, event)) }
					// dropped is the build without version 1, which nothing may need.
					dropped := func(r *deliveryRig) {
						r.t.Helper()
						r.counts()
						r.deploy(r.process(r.reaction(2, event)))
						if ran := r.again(from.foreign); len(ran) != 0 {
							r.t.Errorf("version 2 ran it again: %v", ran)
						}
						r.letters(0)
						r.open()
						r.counts()
					}

					t.Run("dropped while it is counted", func(t *testing.T) {
						r := begun(t)
						r.deploy(r.process(r.reaction(2, event)))
						if ran := r.again(from.foreign); len(ran) != 0 {
							t.Errorf("version 2 ran it: %v", ran)
						}
						r.held(1, "at [2]")
						r.counts(one)
					})

					t.Run("dropped once it has run", func(t *testing.T) {
						r := begun(t)
						r.deploy(both(r))
						r.counts(one)
						// A letter does not keep the bus from delivering its event again,
						// so there can be two.
						if ran := slices.Compact(r.again(from.foreign)); !slices.Equal(ran, []string{event + "@1"}) {
							t.Fatalf("reactions %v", ran)
						}
						dropped(r)
					})

					if left.name == "a dead letter" {
						t.Run("dropped once it is dismissed", func(t *testing.T) {
							r := begun(t)
							if _, err := r.DismissDeadLetter(ctx, r.letters(1)[0].ID, "refunded"); err != nil {
								t.Fatal(err)
							}
							dropped(r)
						})
					}
				})
			}
		}

		t.Run("a fork from before versions", func(t *testing.T) {
			r, bank := newDeliveryRig(t, store), &charges{}
			r.say = bank.pay
			r.deploy(r.process(r.reaction(0, "Paid")))
			seq := r.pay()
			r.step("Paid@0")
			r.counts()
			r.fork(seq, "ns", "copy") // its charge is made, and version 2 would not find it
			r.counts(one)
			r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Paid")))
			r.step("Paid@1")
			r.counts()
			r.deploy(r.process(r.reaction(2, "Paid")))
			r.step()
			r.letters(0)
			bank.made(t, "charge")
		})

		t.Run("what is there is counted once, and nothing else is", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(0, "Paid")))
			letter := func(service, runner, envelope string, retryKey any) {
				w05Exec(t, r.Client, `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts, retry_key) VALUES ($1,$2,$3,'',3,$4)`,
					service, runner, []byte(envelope), retryKey)
			}
			effect := func(scope, status string) {
				w05Exec(t, r.Client, `INSERT INTO loom_effects (service, scope, key, status) VALUES ('shop',$1,'charge',$2)`, scope, status)
			}
			// not deliveries of this service that anybody could run at a version
			letter("shop", "timer", `{"timer_key":"k"}`, nil)
			letter("shop", "projection:orders", `{"service":"shop","global_seq":4}`, nil)
			letter("shop", "process:notify (replay)", `{"service":"shop","global_seq":4}`, nil)
			letter("shop", "process:notify", `{"type":"Paid"}`, nil) // it does not say which delivery
			letter("shop", "retry", `{"service":"shop","global_seq":4}`, nil)
			letter("other", "process:notify", `{"service":"shop","global_seq":4}`, nil)
			w05Exec(t, r.Client, `INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at) VALUES ('shop','ns','remind','Remind','{}','{}',now())`)
			effect("replay:1/process:notify/shop:4", "done")
			effect("process:notify/shop:4", "running") // of an event that is gone
			for seq, packed := range map[int64]bool{63: true, 64: true, 65: false} {
				effect(fmt.Sprintf("process:notify/billing:%d", seq), "done")
				if err := r.markProcessed(ctx, "notify", fmt.Sprintf("billing:%d", seq)); err != nil {
					t.Fatal(err)
				}
				if packed {
					if _, err := r.CompactDedup(ctx, "notify", "billing", seq); err != nil {
						t.Fatal(err)
					}
				}
			}
			w05Exec(t, r.Client, `INSERT INTO loom_delivery_versions VALUES ('shop','notify','billing:80',0,now())`) // dismissed
			letter("shop", "process:notify", `{"service":"billing","global_seq":80}`, nil)
			r.counts()

			for range 2 {
				letter("shop", "process:notify", `{"service":"billing","global_seq":81}`, nil)
			}
			effect("process:notify/billing:81", "running")
			effect("process:notify/billing:66", "running") // the one after those with a receipt
			letter("shop", "retry", `{}`, "loom:retry:process:audit/billing:82")
			retry := func(seq int, record string) {
				w05Exec(t, r.Client, `INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at) VALUES ('shop','ns',$1,'loom:retry',$2,'{}',now())`,
					fmt.Sprintf("loom:retry:process:audit/billing:%d", seq), []byte(record))
			}
			retry(83, `{"process":"audit"}`)
			retry(84, `{"process":"audit","version":2}`)
			retry(85, `{"process":"audit"}`)
			w05Exec(t, r.Client, `INSERT INTO loom_delivery_versions VALUES ('shop','audit','billing:85',3,now())`) // what the row says is so
			r.counts(WorkflowVersion{"delivery", "audit", 1, 2, 0}, WorkflowVersion{"delivery", "audit", 2, 1, 0}, WorkflowVersion{"delivery", "audit", 3, 1, 0},
				WorkflowVersion{"delivery", "notify", 1, 2, 0})
		})

		t.Run("a loop and its operation", func(t *testing.T) {
			start := time.Now().UTC().Truncate(time.Microsecond)
			begun := func(t *testing.T) *operationRig {
				r := newOperationRig(t, store, start, opPlan(t, start.Add(24*time.Hour), "first dns"), policyDispatch)
				r.deploy(policyBuildA)
				r.ref = r.begin("Item")
				r.lookNow()
				r.works()
				counts, err := r.WorkflowVersions(ctx)
				if want := []WorkflowVersion{{"loop", "Item", 1, 1, 0}, {"operation", "Item", 1, 1, 0}}; err != nil || !reflect.DeepEqual(counts, want) {
					t.Fatalf("counted %+v, %v", counts, err)
				}
				return r
			}
			later := policyBuildA
			later.loop = loopAt{name: "Item", version: 2}

			r := begun(t)
			r.deploy(later)
			r.later()
			r.pollsTo(1)
			r.held(r.ref, 1, 2)

			r = begun(t)
			r.finish("first", g02Result)
			r.lookNow()
			r.lookNow()
			r.say = func(ctx context.Context, _ int) ([]Command, error) { LookDone(ctx); return nil, nil }
			r.later()
			r.pollsTo(1, "Item@1")
			if counts, err := r.WorkflowVersions(ctx); err != nil || len(counts) != 0 {
				t.Fatalf("counted %+v, %v", counts, err)
			}
			r.deploy(later)
			r.later()
			r.pollsTo(0)
		})
	})
}
