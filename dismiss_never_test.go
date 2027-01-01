package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// dismisses dismisses a letter as an operator does.
func (r *deliveryRig) dismisses(c *Client, id int64) *Dismissal {
	r.t.Helper()
	out, err := c.DismissDeadLetter(operator(r.t.Context(), "ada"), id, "settled by hand")
	r.ok(err)
	if out.AlreadyDismissed {
		r.t.Fatal("it was dismissed before")
	}
	return out
}

// parks leaves a letter of a new event, whose sequence it answers. For one of the service's
// own the checkpoint is still before it.
func (r *deliveryRig) parks(event string, version int) (seq int64) {
	r.t.Helper()
	say := r.say
	r.say = persistent
	if event == "Paid" {
		seq = r.pay()
		r.interrupted(fmt.Sprintf("Paid@%d", version))
	} else {
		seq = 7
		r.ok(r.comes(event, seq))
		r.ran(reacts(event, version))
	}
	r.say = say
	return seq
}

// brokenRelease is a store on which a redrive cannot give its claim back.
type brokenRelease struct{ Storage }

func (s brokenRelease) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if strings.Contains(sql, "SET redrive_claim=NULL") {
		return nil, errors.New("the store is gone")
	}
	return s.Storage.Exec(ctx, sql, args...)
}

// parksTimer leaves the letter of a timer whose command is for an instance in namespace.
func (r *deliveryRig) parksTimer(namespace string) {
	r.t.Helper()
	cmd, err := json.Marshal(&recordClose{CommandBase{Namespace: namespace, AggregateID: uuid.New()}})
	r.ok(err)
	r.ok(r.parkTimer(r.t.Context(), r.db, "k", "RecordClose", 1, cmd, r.clock.Now(), errClosed, nil))
}

// comes has the event come once more, from the log or the bus.
func (r *deliveryRig) comes(event string, seq int64) error {
	if event == "Paid" {
		_, err := r.take(r.t.Context())
		return err
	}
	if typ, ok := strings.CutSuffix(event, fromItself); ok {
		return r.deliverFrom("shop", seq, typ)
	}
	return r.deliver(seq, event)
}

// fromItself is for an event of another service whose publisher says that it is from the
// service that receives it.
const fromItself = ", from itself"

// reacts is what the rig notes of a reaction to an event.
func reacts(event string, version int) string {
	return fmt.Sprintf("%s@%d", strings.TrimSuffix(event, fromItself), version)
}

// TestADismissedDeliveryNeverRuns: once DismissDeadLetter has answered, nothing starts a
// reaction to the delivery, whoever has it, and one that was running settles nothing.
func TestADismissedDeliveryNeverRuns(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, plain e2e.ResourceStore) {
		store := newDeliveryStore(t, plain)
		ctx := operator(t.Context(), "ada")
		retry := &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}

		for _, event := range []string{"Paid", "Billed", "Billed" + fromItself} {
			for _, version := range []int{0, 1} {
				at := reacts(event, version)
				// each gets a letter of a delivery, and dismisses it at some time
				for name, run := range map[string]func(r *deliveryRig, build func() *ReactorDef){
					"the same leader or consumer": func(r *deliveryRig, _ func() *ReactorDef) {
						seq := r.parks(event, version)
						r.dismisses(r.Client, r.letters(1)[0].ID)
						r.ok(r.comes(event, seq))
					},
					"the next one": func(r *deliveryRig, build func() *ReactorDef) {
						seq := r.parks(event, version)
						r.dismisses(r.Client, r.letters(1)[0].ID)
						r.deployBoth(build())
						r.ok(r.comes(event, seq))
					},
					"the next one, which read the store before": func(r *deliveryRig, build func() *ReactorDef) {
						seq := r.parks(event, version)
						r.deployBoth(build())
						r.leads()
						r.dismisses(r.Client, r.letters(1)[0].ID)
						r.ok(r.comes(event, seq))
					},
					"a retry that waits": func(r *deliveryRig, _ func() *ReactorDef) {
						seq := r.parks(event, version)
						r.say = notYet
						if event == "Paid" {
							r.interrupted(at)
						} else {
							r.ok(r.comes(event, seq))
							r.ran(at)
						}
						r.dismisses(r.Client, r.letters(1)[0].ID)
						r.say = nil
						r.fires(time.Hour)
						r.ok(r.comes(event, seq))
						if n := r.count(`loom_timers`); n != 0 {
							t.Errorf("%d retries are left", n)
						}
					},
					"another letter": func(r *deliveryRig, _ func() *ReactorDef) {
						seq := r.parks(event, version)
						r.say = persistent
						r.ok(r.comes(event, seq)) // and the checkpoint passes it
						r.ran(at)
						r.say = nil
						ls := r.letters(2)
						r.dismisses(r.Client, ls[0].ID)
						err := r.RedriveDeadLetter(ctx, ls[1].ID)
						if event == "Paid" {
							if !errors.Is(err, ErrDeadLetterDismissed) {
								t.Errorf("the other letter was redriven: %v", err)
							}
							r.dismisses(r.Client, ls[1].ID)
						} else {
							r.ok(err) // the receipt says that nothing is left to run
						}
						r.ok(r.comes(event, seq))
					},
				} {
					t.Run(fmt.Sprintf("%s@%d, %s", event, version, name), func(t *testing.T) {
						t.Parallel()
						r := store.rig(t)
						r.retry = retry
						build := func() *ReactorDef { return r.process(r.reaction(version, "Paid", "Billed")) }
						r.deployBoth(build())
						run(r, build)
						r.ran()
						r.deployBoth(build())
						r.step()
						r.letters(0)
						r.open()
					})
				}

				// Whichever statement of theirs it comes before, the reaction does not start.
				for _, who := range []string{"the log or the bus", "a retry", "a redrive"} {
					t.Run(fmt.Sprintf("%s@%d, before each statement of %s", event, version, who), func(t *testing.T) {
						t.Parallel()
						r := store.rig(t)
						r.retry = retry
						build := func() *ReactorDef { return r.process(r.reaction(version, "Paid", "Billed")) }
						dismissed := 0
						for nth := 1; ; nth++ {
							if nth > 20 {
								t.Fatal("it asks for ever")
							}
							r.deployBoth(build())
							var seq int64
							again := func(want ...string) {
								if event == "Paid" {
									r.interrupted(want...)
								} else {
									r.ok(r.comes(event, seq))
									r.ran(want...)
								}
							}
							if seq = int64(nth); event == "Paid" {
								seq = r.pay()
							}
							r.say = persistent
							again(at)
							id := r.letters(1)[0].ID
							run := func() error { return r.comes(event, seq) }
							switch who {
							case "a retry":
								r.say = notYet
								again(at)
								run = func() error { _, err := (&replayRun{c: r.Client}).fireTimer(ctx); return err }
							case "a redrive":
								again(at)
								other := r.letters(2)[1].ID
								run = func() error {
									if err := r.RedriveDeadLetter(ctx, other); !errors.Is(err, ErrDeadLetterDismissed) {
										return err
									}
									return nil
								}
							}
							operates := r.another(build())
							r.deployBoth(build())
							r.clock.Jump(2 * time.Minute)
							r.say = nil
							fired, inside := false, false
							whole := r.through(&beforeSQL{Storage: r.db, nth: nth, match: func(sql string) bool {
								if inside && !store.postgres { // nobody else can write until it ends
									inside = sql != "COMMIT"
									return false
								}
								inside = begins(sql)
								r.mu.Lock()
								defer r.mu.Unlock()
								return len(r.runs) == 0
							}, run: func() { fired = true; r.dismisses(operates, id) }})
							r.ok(run())
							r.through(whole)
							if !fired {
								break // the reaction came first
							}
							dismissed++
							r.ran()
							r.step()
							for _, l := range r.letters2() {
								r.dismisses(r.Client, l.ID)
							}
							r.exec(`DELETE FROM loom_timers WHERE service=$1`)
						}
						if dismissed == 0 {
							t.Error("no statement came before the reaction")
						}
					})
				}

				// It was running as the letter was dismissed: it makes nothing more, and settles nothing.
				for _, how := range []string{"nothing", "once", "reconciled", "dispatch", "commands"} {
					t.Run(fmt.Sprintf("%s@%d was running, and then does %s", event, version, how), func(t *testing.T) {
						t.Parallel()
						a := &actsRig{deliveryRig: store.rig(t)}
						r := a.deliveryRig
						p := r.process(r.reaction(version, "Paid", "Billed"))
						if how == "commands" {
							p = answering(p)
						}
						r.deployBoth(p)
						seq := r.parks(event, version)
						id := r.letters(1)[0].ID
						other := r.another(p)
						r.say = func(ctx context.Context, version int, _ *Event) error {
							out := r.dismisses(other, id)
							if len(out.EffectsInDoubt) != 0 {
								t.Errorf("in doubt: %+v", out.EffectsInDoubt)
							}
							return a.act(ctx, how, version)
						}
						r.ok(r.comes(event, seq))
						r.ran(at)
						if did := a.done(); len(did) != 0 {
							t.Errorf("it did %v", did)
						}
						for _, err := range a.errs {
							if !errors.Is(err, ErrDeliveryLost) || !strings.Contains(err.Error(), "dismissed") && event == "Paid" {
								t.Errorf("it was refused with %v", err)
							}
						}
						r.say = nil
						r.deployBoth(p)
						r.ok(r.comes(event, seq))
						r.step()
						r.letters(0)
						r.open()
					})
				}

				t.Run(fmt.Sprintf("%s@%d was making a call", event, version), func(t *testing.T) {
					t.Parallel()
					a := &actsRig{deliveryRig: store.rig(t)}
					r := a.deliveryRig
					p := answering(r.process(r.reaction(version, "Paid", "Billed")))
					r.deployBoth(p)
					seq := r.parks(event, version)
					id := r.letters(1)[0].ID
					other := r.another(p)
					var out *Dismissal
					r.say = func(ctx context.Context, _ int, _ *Event) error {
						return Do(ctx, "charge", func(context.Context) error { out = r.dismisses(other, id); return nil })
					}
					r.ok(r.comes(event, seq))
					r.ran(at)
					if len(out.EffectsInDoubt) != 1 || out.EffectsInDoubt[0].Key != "charge" || out.Note == "" {
						t.Errorf("the operator is not told of the call: %+v", out)
					}
					if n := r.count(`loom_effects`, `AND status='done'`); n != 1 {
						t.Errorf("the outcome of the call is not on record")
					}
					if did := a.done(); len(did) != 0 {
						t.Errorf("its commands ran: %v", did)
					}
					r.say = nil
					r.deployBoth(p)
					r.ok(r.comes(event, seq))
					r.ran()
				})
			}
		}

		// The bus takes a time that Go reads and cannot write as JSON. The letter names the
		// delivery all the same, so that the dismissal ends it.
		for _, version := range []int{0, 1} {
			t.Run(fmt.Sprintf("a letter whose event cannot be written, version %d", version), func(t *testing.T) {
				t.Parallel()
				a := &actsRig{deliveryRig: store.rig(t)}
				r := a.deliveryRig
				p := answering(r.process(r.reaction(version, "Billed")))
				r.deployBoth(p)
				bill := uuid.NewString()
				comes := func() { // the same event each time
					t.Helper()
					r.ok(r.bus.handler(ctx, &Envelope{Service: "billing", Namespace: "ns", AggregateType: "Bill", AggregateID: bill,
						Version: 1, GlobalSeq: 7, Type: "Billed", SchemaVersion: 1, At: "2026-12-29T10:00:00+24:00", Data: json.RawMessage(`{}`)}))
				}
				run := fmt.Sprintf("Billed@%d", version)
				r.say = persistent
				comes()
				r.ran(run)
				id := r.letters(1)[0].ID
				if err := r.RedriveDeadLetter(ctx, id); err == nil {
					t.Error("it was redriven without its data")
				}
				r.ran()
				other := r.another(p)
				var out *Dismissal
				r.say = func(ctx context.Context, _ int, _ *Event) error {
					return Do(ctx, "charge", func(context.Context) error { out = r.dismisses(other, id); return nil })
				}
				comes() // a second time, and it runs as the letter is dismissed
				r.ran(run)
				if !out.Handled || len(out.EffectsInDoubt) != 1 {
					t.Errorf("dismissed %+v", out)
				}
				if did := a.done(); len(did) != 0 {
					t.Errorf("its commands ran: %v", did)
				}
				r.say = nil
				comes()
				r.ran()
				r.letters(0)
				r.open()
			})
		}

		// The build that dismisses the letter does not declare the type of its event any more, or
		// declares it as its own. If the log does not have the event, the bus brought it, whatever
		// service it names.
		for _, version := range []int{0, 1} {
			const event = "Billed" + fromItself
			at, logged := reacts(event, version), fmt.Sprintf("Paid@%d", version)

			for _, build := range otherBilled {
				t.Run(fmt.Sprintf("a build %s dismisses it, version %d", build, version), func(t *testing.T) {
					t.Parallel()
					r := store.rig(t)
					r.retry = retry
					p := r.process(r.reaction(version, "Paid", "Billed"))
					r.deployBoth(p)
					seq := r.pay() // the log's event of the same number
					r.say = persistent
					r.ok(r.comes(event, seq))
					r.ran(at)
					r.say = nil
					if out := r.dismisses(r.billed(build, p), r.letters(1)[0].ID); !out.Handled {
						t.Errorf("handled %v", out.Handled)
					}
					r.ok(r.comes(event, seq))
					r.ran()
					r.step(logged)
					r.deployBoth(p)
					r.ok(r.comes(event, seq))
					r.step()
					r.letters(0)
					r.open()
				})

				for _, how := range []string{"nothing", "once", "reconciled", "dispatch", "commands"} {
					t.Run(fmt.Sprintf("a build %s dismisses it while it runs and then does %s, version %d", build, how, version), func(t *testing.T) {
						t.Parallel()
						a := &actsRig{deliveryRig: store.rig(t)}
						r := a.deliveryRig
						p := r.process(r.reaction(version, "Paid", "Billed"))
						if how == "commands" {
							p = answering(p)
						}
						r.deployBoth(p)
						seq := r.parks(event, version) // and the log has no event of that number
						id := r.letters(1)[0].ID
						other := r.billed(build, p)
						r.say = func(ctx context.Context, version int, _ *Event) error {
							r.dismisses(other, id)
							return a.act(ctx, how, version)
						}
						r.ok(r.comes(event, seq))
						r.ran(at)
						if did := a.done(); len(did) != 0 {
							t.Errorf("it did %v", did)
						}
						for _, err := range a.errs {
							if !errors.Is(err, ErrDeliveryLost) {
								t.Errorf("it was refused with %v", err)
							}
						}
						r.say = nil
						r.ok(r.comes(event, seq))
						r.ran()
						r.letters(0)
						r.open()
					})
				}
			}

			t.Run(fmt.Sprintf("the log's event has the same number and type, version %d", version), func(t *testing.T) {
				t.Parallel()
				for _, first := range []string{"the bus's", "the log's"} {
					r := store.rig(t)
					p := r.process(r.reaction(version, "Paid", "Billed"))
					r.deployBoth(p)
					seq := r.pay()
					r.exec(`UPDATE loom_events SET type='Billed' WHERE service=$1`) // from when the type was the service's own
					r.say = persistent
					if first == "the bus's" {
						r.ok(r.comes(event, seq))
						r.ran(at)
						r.say = nil
						r.dismisses(r.Client, r.letters(1)[0].ID)
						r.ok(r.comes(event, seq))
						r.ran()
						r.ours = true
						r.deploy(p)
						r.step(at) // the other event
					} else {
						r.ours = true
						r.deploy(p)
						r.interrupted(at)
						r.ours = false
						r.deployBoth(p)
						r.dismisses(r.Client, r.letters(1)[0].ID)
						r.say = nil
						r.ok(r.comes(event, seq))
						r.ran(at) // the other event
						r.ours = true
						r.deploy(p)
						r.step()
					}
					r.letters(0)
					r.open()
				}
			})

			for _, letter := range []string{"names it", "cannot be read"} {
				t.Run(fmt.Sprintf("a build without the type dismisses the log's event, whose letter %s, version %d", letter, version), func(t *testing.T) {
					t.Parallel()
					r := store.rig(t)
					p := r.process(r.reaction(version, "Paid", "Billed"))
					r.deployBoth(p)
					seq := r.parks("Paid", version)
					if letter == "cannot be read" { // as of a retry whose record is broken
						_, err := r.db.Exec(ctx, `UPDATE loom_dead_letters SET runner='retry', envelope=$2, retry_key=$3 WHERE service=$1`,
							"shop", []byte(`{}`), fmt.Sprintf("%s:process:notify/shop:%d", retryTimerType, seq))
						r.ok(err)
					}
					if out := r.dismisses(r.without("Paid", p), r.letters(1)[0].ID); out.Handled {
						t.Errorf("dismissed %+v", out)
					}
					r.deployBoth(p)
					r.step()
					r.ok(r.comes("Billed"+fromItself, seq)) // and the bus's event of that number is another one
					r.ran(at)
					r.letters(0)
					r.open()
				})
			}
		}

		t.Run("a dismissal and the consumer that settles the delivery take their locks in one order", func(t *testing.T) {
			t.Parallel()
			r := store.rig(t)
			p := r.process(r.reaction(1, "Billed"))
			r.deployBoth(p)
			r.parks("Billed", 1)
			id := r.letters(1)[0].ID
			other := r.another(p)
			dismissed := make(chan error, 1)
			r.say = nil
			// The consumer has the row of the delivery by then, and has yet to write the receipt.
			receipt := func(sql string) bool { return strings.Contains(sql, "INSERT INTO loom_dedup ") }
			whole := r.through(&beforeSQL{Storage: r.db, match: receipt, run: func() {
				go func() { _, err := other.DismissDeadLetter(ctx, id, "settled by hand"); dismissed <- err }()
				select {
				case err := <-dismissed:
					t.Errorf("it did not wait: %v", err)
				case <-time.After(300 * time.Millisecond):
				}
			}})
			r.ok(r.deliver(7, "Billed"))
			r.ok(within(t, dismissed))
			r.through(whole)
			r.ran("Billed@1")
			r.letters(0)
			r.open()
		})
	})
}

// without is another client on the store, whose build does not declare typ.
func (r *deliveryRig) without(typ string, p *ReactorDef) *Client {
	r.t.Helper()
	c := r.another(p)
	undeclare(c, typ)
	return c
}

// otherBilled are builds that do not know Billed as an event of another service: see billed.
var otherBilled = []string{"without the type", "that has the type as its own"}

// billed is another client on the store, with one of otherBilled.
func (r *deliveryRig) billed(build string, p *ReactorDef) *Client {
	r.t.Helper()
	if build == otherBilled[0] {
		return r.without("Billed", p)
	}
	r.ours = true
	defer func() { r.ours = false }()
	return r.another(p)
}

// undeclare makes the build of c one that does not declare typ.
func undeclare(c *Client, typ string) {
	c.reg.Events = slices.DeleteFunc(c.reg.Events, func(e *EventDef) bool { return e.Name == typ })
}

// letters2 are the letters that are left, however many.
func (r *deliveryRig) letters2() []DeadLetter {
	r.t.Helper()
	all, err := r.DeadLetters(r.t.Context(), 0)
	r.ok(err)
	return all
}

// contents is what the store has of all deliveries, letters, events and calls, but for
// what an attempt notes of itself (loom_delivery_attempts).
func (r *deliveryRig) contents() (all []string) {
	r.t.Helper()
	for _, sql := range []string{
		`SELECT 'delivery ' || process || ' ' || event_key || '@' || version || ' ' || CAST(began_at AS text) FROM loom_delivery_versions WHERE service=$1`,
		`SELECT 'receipt ' || process || ' ' || event_key FROM loom_dedup WHERE service=$1`,
		`SELECT 'letter ' || id || ' ' || runner || ' ' || error || ' ' || redrives || ' ' || coalesce(redrive_claim, '') || ' ' || coalesce(workflow_failure->>'code', '')
			|| ' ' || coalesce(CAST(redrive_at AS text), '') FROM loom_dead_letters WHERE service=$1`,
		`SELECT 'dismissed ' || id || ' ' || reason FROM loom_dismissed_letters WHERE service=$1`,
		`SELECT 'event ' || global_seq || ' ' || type FROM loom_events WHERE service=$1`,
		`SELECT 'effect ' || scope || ' ' || key || ' ' || status || ' ' || attempts || ' ' || coalesce(ended, -1) FROM loom_effects WHERE service=$1`,
		`SELECT 'timer ' || key FROM loom_timers WHERE service=$1`,
		`SELECT 'checkpoint ' || runner || ' ' || global_seq || ' ' || coalesce(failing_seq, 0) FROM loom_checkpoints WHERE service=$1`,
		`SELECT 'record ' || id FROM loom_workflow_audit WHERE service=$1`,
	} {
		rows, err := r.db.Query(r.t.Context(), sql, "shop")
		r.ok(err)
		got, err := collectRows(rows, func(row ScanRow) (s string, err error) { return s, row.Scan(&s) })
		r.ok(err)
		all = append(all, got...)
	}
	slices.Sort(all)
	return all
}

// TestALostRedriveLeavesTheDismissal: a redrive whose claim has lapsed changes nothing in the
// store once somebody else has dismissed or claimed its letter.
func TestALostRedriveLeavesTheDismissal(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, plain e2e.ResourceStore) {
		store := newDeliveryStore(t, plain)
		ctx := operator(t.Context(), "ada")
		const lapsed = `UPDATE loom_dead_letters SET redriving_until=now() - make_interval(secs => 1) WHERE service=$1`
		// what happens to the letter once the claim has lapsed
		loses := map[string]func(r *deliveryRig, other *Client, id int64){
			"dismissed": func(r *deliveryRig, other *Client, id int64) { r.exec(lapsed); r.dismisses(other, id) },
			"claimed by another": func(r *deliveryRig, _ *Client, _ int64) {
				r.exec(`UPDATE loom_dead_letters SET redrive_claim='another', redriving_until=now() + make_interval(secs => 60) WHERE service=$1`)
			},
		}
		lost := func(t *testing.T, r *deliveryRig, err error, before []string) {
			t.Helper()
			if !errors.Is(err, errRedriveLost) {
				t.Errorf("the redrive answered %v", err)
			}
			if after := r.contents(); !slices.Equal(before, after) {
				t.Errorf("the redrive that lost its claim changed the store:\n%s\nwas\n%s", strings.Join(after, "\n"), strings.Join(before, "\n"))
			}
		}

		for how, lose := range loses {
			for _, version := range []int{0, 1} {
				for _, event := range []string{"Paid", "Paid, passed", "Billed", "Billed" + fromItself} {
					for _, does := range []string{"nothing", "fails", "once", "reconciled", "dispatch", "commands"} {
						t.Run(fmt.Sprintf("%s@%d is %s, and the reaction then does %s", event, version, how, does), func(t *testing.T) {
							t.Parallel()
							event, passed := strings.CutSuffix(event, ", passed")
							a := &actsRig{deliveryRig: store.rig(t)}
							r := a.deliveryRig
							p := r.process(r.reaction(version, "Paid", "Billed"))
							if does == "commands" {
								p = answering(p)
							}
							r.deployBoth(p)
							seq := r.parks(event, version)
							id := r.letters(1)[0].ID
							if passed {
								r.say = persistent
								r.ok(r.comes(event, seq))
								r.runs = nil
								r.exec(`DELETE FROM loom_dead_letters WHERE service=$1 AND id > ` + fmt.Sprint(id))
							}
							other := r.another(p)
							var before []string
							r.say = func(ctx context.Context, version int, _ *Event) error {
								lose(r, other, id)
								before = r.contents()
								if does == "fails" {
									return errClosed
								}
								return a.act(ctx, does, version)
							}
							err := r.RedriveDeadLetter(ctx, id)
							r.ran(reacts(event, version))
							lost(t, r, err, before)
							if did := a.done(); len(did) != 0 {
								t.Errorf("it did %v", did)
							}
							for _, err := range a.errs {
								if how == "claimed by another" && !strings.Contains(err.Error(), "lost its claim on the dead letter") {
									t.Errorf("it was refused with %v", err)
								}
							}
							if how != "dismissed" {
								return
							}
							r.say = nil
							r.deployBoth(p)
							r.ok(r.comes(event, seq))
							r.step()
							r.letters(0)
							r.open()
						})
					}
				}
			}

			t.Run("a timer's command, "+how, func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.deploy()
				r.parksTimer("ns")
				id := r.letters(1)[0].ID
				other := r.another(r.process(r.reaction(1, "Closed")))
				var before []string
				whole := r.through(&beforeSQL{Storage: r.db, match: begins, run: func() { lose(r, other, id); before = r.contents() }})
				err := r.RedriveDeadLetter(ctx, id)
				r.through(whole)
				lost(t, r, err, before)
			})

			t.Run("a version that the build does not carry, "+how, func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.deploy(r.process(r.reaction(1, "Paid")))
				r.parks("Paid", 1)
				id := r.letters(1)[0].ID
				next := r.process(r.reaction(2, "Paid"))
				r.deploy(next)
				other := r.another(next)
				var before []string
				whole := r.through(&beforeSQL{Storage: r.db, match: begins, run: func() { lose(r, other, id); before = r.contents() }})
				err := r.RedriveDeadLetter(ctx, id)
				r.through(whole)
				r.ran()
				lost(t, r, err, before)
			})
		}

		for _, how := range []string{"it fails", "its renewal finds that", "it cannot give the claim back"} {
			t.Run("the ladder takes no step of a letter that another has, "+how, func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.ladder = []time.Duration{time.Minute, time.Minute}
				r.deploy(r.process(r.reaction(0, "Billed")))
				r.parks("Billed", 0)
				r.exec(`UPDATE loom_dead_letters SET redrive_at=now() - make_interval(secs => 1) WHERE service=$1`)
				renews := how == "its renewal finds that"
				if how == "it cannot give the claim back" {
					whole := r.through(brokenRelease{r.db})
					defer func() { r.through(whole) }()
				}
				if renews {
					r.redriveLease = 200 * time.Millisecond
				}
				var before []string
				r.say = func(ctx context.Context, _ int, _ *Event) error {
					loses["claimed by another"](r, nil, 0)
					before = r.contents()
					if renews {
						<-ctx.Done()
						return ctx.Err()
					}
					return errClosed
				}
				r.ok(r.redriveDue(ctx))
				r.ran("Billed@0")
				lost(t, r, errRedriveLost, before)
			})
		}

		t.Run("the ladder takes no step of a letter that another claims after the redrive", func(t *testing.T) {
			t.Parallel()
			r := store.rig(t)
			r.ladder = []time.Duration{time.Minute, time.Minute}
			r.deploy(r.process(r.reaction(0, "Billed")))
			r.parks("Billed", 0)
			r.exec(`UPDATE loom_dead_letters SET redrive_at=now() - make_interval(secs => 1) WHERE service=$1`)
			r.say = persistent
			var before []string
			whole := r.through(&beforeSQL{Storage: r.db, match: func(sql string) bool { return strings.Contains(sql, "SET redrives=") }, run: func() {
				loses["claimed by another"](r, nil, 0)
				before = r.contents()
			}})
			r.ok(r.redriveDue(ctx))
			r.through(whole)
			r.ran("Billed@0")
			lost(t, r, errRedriveLost, before)
		})

		// A dispatch that found the letter to be its own keeps a dismissal waiting until it has
		// committed, and neither its own renewal nor the refusal of a claim that has not lapsed.
		// SQLite has one writer, and nothing to wait for but that.
		if !store.postgres {
			return
		}
		for _, runner := range []string{"process", "timer"} {
			t.Run("a dismissal waits for a dispatch under way of a "+runner, func(t *testing.T) {
				t.Parallel()
				a := &actsRig{deliveryRig: store.rig(t)}
				r := a.deliveryRig
				p := answering(r.process(r.reaction(1, "Billed")))
				r.deployBoth(p)
				if runner == "timer" {
					r.parksTimer("commands@1")
				} else {
					r.parks("Billed", 1)
				}
				id := r.letters(1)[0].ID
				other := r.another(p)
				dismissed := make(chan error, 1)
				whole := r.through(&beforeSQL{Storage: r.db, match: func(sql string) bool { return sql == "COMMIT" }, run: func() {
					bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
					defer cancel()
					if _, err := other.DismissDeadLetter(bounded, id, "x"); !errors.Is(err, ErrDeadLetterRedriving) {
						t.Errorf("a redrive that runs: %v", err)
					}
					_, err := other.db.Exec(bounded, lapsed, "shop") // writes the row as a renewal does
					r.ok(err)
					go func() { _, err := other.DismissDeadLetter(ctx, id, "x"); dismissed <- err }()
					select {
					case err := <-dismissed:
						t.Errorf("it did not wait: %v", err)
					case <-time.After(300 * time.Millisecond):
					}
				}})
				_ = r.RedriveDeadLetter(ctx, id) // the letter goes to whoever is first now
				if err := within(t, dismissed); err != nil && !errors.Is(err, ErrNoDeadLetter) {
					t.Error(err)
				}
				r.through(whole)
				if did := a.done(); !slices.Equal(did, []string{"commands@1"}) {
					t.Errorf("it did %v", did)
				}
				if runner == "process" {
					r.ran("Billed@1")
					r.ok(r.deliver(7, "Billed"))
				}
				r.ran()
				r.letters(0)
				r.open()
			})
		}
	})
}

// TestAnEventFromTheBusThatNamesItsReceiver: the bus takes an event of another service whose
// publisher says that it is from the service that receives it. It is handled once, as any other
// from the bus, and has nothing to do with the event of the log that has the same number.
func TestAnEventFromTheBusThatNamesItsReceiver(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, plain e2e.ResourceStore) {
		store := newDeliveryStore(t, plain)
		ctx := operator(t.Context(), "ada")
		const event = "Billed" + fromItself

		// Each handles the event, which then is over.
		ways := map[string]func(r *deliveryRig, seq int64, say func(context.Context, int, *Event) error, at string){
			"at once": func(r *deliveryRig, seq int64, say func(context.Context, int, *Event) error, at string) {
				r.say = say
				r.ok(r.comes(event, seq))
				r.ran(at)
			},
			"by a retry": func(r *deliveryRig, seq int64, say func(context.Context, int, *Event) error, at string) {
				r.say = notYet
				r.ok(r.comes(event, seq))
				r.ran(at)
				r.ok(r.comes(event, seq)) // the retry has it
				r.say = say
				r.fires(time.Hour, at)
			},
			"by a redrive": func(r *deliveryRig, seq int64, say func(context.Context, int, *Event) error, at string) {
				r.say = persistent
				r.ok(r.comes(event, seq))
				r.ran(at)
				r.say = say
				r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID))
				r.ran(at)
			},
			"by a dismissal": func(r *deliveryRig, seq int64, say func(context.Context, int, *Event) error, at string) {
				r.say = persistent
				r.ok(r.comes(event, seq))
				r.ran(at)
				r.say = say
				if out := r.dismisses(r.Client, r.letters(1)[0].ID); !out.Handled {
					r.t.Errorf("dismissed %+v", out)
				}
			},
		}
		for _, version := range []int{0, 1} {
			at, logged := reacts(event, version), fmt.Sprintf("Paid@%d", version)
			build := func(r *deliveryRig) *ReactorDef {
				r.retry = &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
				return r.process(r.reaction(version, "Paid", "Billed"))
			}
			for way, handles := range ways {
				for _, passed := range []bool{false, true} {
					for _, does := range []string{"nothing", "once", "reconciled", "dispatch", "commands"} {
						t.Run(fmt.Sprintf("handled %s, version %d, does %s, checkpoint passed %v", way, version, does, passed), func(t *testing.T) {
							t.Parallel()
							a := &actsRig{deliveryRig: store.rig(t)}
							r := a.deliveryRig
							p := build(r)
							if does == "commands" {
								p = answering(p)
							}
							r.deployBoth(p)
							if passed {
								r.exec(`INSERT INTO loom_checkpoints (service, runner, global_seq) VALUES ($1, 'process:notify', 50)`)
							}
							act := func(ctx context.Context, version int, _ *Event) error { return a.act(ctx, does, version) }
							handles(r, 7, act, at)
							want := 1
							if does == "nothing" || way == "by a dismissal" {
								want = 0
							}
							for range 2 { // the bus brings it again, also to the next build
								if did := a.done(); len(did) != want || len(a.errs) != 0 {
									t.Errorf("it did %v, %v", did, a.errs)
								}
								r.ok(r.comes(event, 7))
								r.ran()
								r.deployBoth(p)
							}
							r.letters(0)
							r.open()
						})
					}
				}

				t.Run(fmt.Sprintf("handled %s, version %d, before the log's event of that number", way, version), func(t *testing.T) {
					t.Parallel()
					r := store.rig(t)
					r.deployBoth(build(r))
					handles(r, r.pay(), nil, at)
					r.step(logged)
					r.step()
					r.open()
				})

				for _, first := range []string{"handled", "redriven", "dismissed"} {
					t.Run(fmt.Sprintf("handled %s, version %d, after the log's event of that number was %s", way, version, first), func(t *testing.T) {
						t.Parallel()
						r := store.rig(t)
						r.deployBoth(build(r))
						seq := r.pay()
						if first == "handled" {
							r.step(logged)
						} else {
							r.say = persistent
							r.interrupted(logged)
							r.say = nil
							if id := r.letters(1)[0].ID; first == "dismissed" {
								r.dismisses(r.Client, id)
							} else {
								r.ok(r.RedriveDeadLetter(ctx, id))
								r.ran(logged)
							}
						}
						handles(r, seq, nil, at)
						r.ok(r.comes(event, seq))
						r.step()
						r.letters(0)
						r.open()
					})
				}

				t.Run(fmt.Sprintf("handled %s, version %d, while a letter has the log's event of that number", way, version), func(t *testing.T) {
					t.Parallel()
					r := store.rig(t)
					r.deployBoth(build(r))
					seq := r.pay()
					r.say = persistent
					r.interrupted(logged)
					id := r.letters(1)[0].ID
					// the other letter is the only one that the ways look for
					r.exec(`UPDATE loom_dead_letters SET service='aside' WHERE service=$1`)
					handles(r, seq, nil, at)
					r.exec(`UPDATE loom_dead_letters SET service=$1 WHERE service='aside'`)
					r.say = nil
					r.ok(r.RedriveDeadLetter(ctx, id))
					r.ran(logged)
				})
			}

			t.Run(fmt.Sprintf("its letter does not stand for the log's event of that number, version %d", version), func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.deployBoth(build(r))
				seq := r.pay()
				r.say = persistent
				r.ok(r.comes(event, seq))
				r.ran(at)
				id := r.letters(1)[0].ID
				r.deployBoth(build(r))
				r.say = killed
				r.stepDies(logged)
				r.say = nil
				r.deployBoth(build(r))
				r.step(logged)
				r.ok(r.RedriveDeadLetter(ctx, id))
				r.ran(at)
				r.letters(0)
			})

			t.Run(fmt.Sprintf("a build without its type redrives it, version %d", version), func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.deployBoth(build(r))
				seq := r.pay()
				r.say = persistent
				r.interrupted(logged)
				r.say = nil
				r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID)) // the log's event is settled, and not passed
				r.ran(logged)
				later := r.pay()
				r.say = persistent
				for _, seq := range []int64{seq, later} {
					r.ok(r.comes(event, seq))
					r.ran(at)
				}
				r.say = nil
				before := r.contents()
				for _, l := range r.letters(2) {
					var unknown *UnknownEventError
					if err := r.without("Billed", build(r)).RedriveDeadLetter(ctx, l.ID); !errors.As(err, &unknown) {
						t.Errorf("the redrive was answered %v", err)
					}
				}
				if after := r.contents(); !slices.Equal(before, after) {
					t.Errorf("it changed the store:\n%s\nwas\n%s", strings.Join(after, "\n"), strings.Join(before, "\n"))
				}
				for _, l := range r.letters(2) {
					r.ok(r.RedriveDeadLetter(ctx, l.ID))
					r.ran(at)
				}
				r.letters(0)
				r.step(logged)
				r.open()
			})

			for _, first := range []string{"settled", "dismissed"} {
				t.Run(fmt.Sprintf("a build without its type has its retry, and the log's event was %s, version %d", first, version), func(t *testing.T) {
					t.Parallel()
					r := store.rig(t)
					r.deployBoth(build(r))
					seq := r.pay()
					r.say = persistent
					r.interrupted(logged)
					r.say = nil
					if id := r.letters(1)[0].ID; first == "dismissed" {
						r.dismisses(r.Client, id)
					} else {
						r.ok(r.RedriveDeadLetter(ctx, id))
						r.ran(logged)
					}
					r.say = notYet
					r.ok(r.comes(event, seq))
					r.ran(at)
					r.say = nil
					r.clock.Jump(time.Hour)
					n, err := (&replayRun{c: r.without("Billed", build(r))}).fireTimer(ctx)
					r.ok(err)
					if left := r.count(`loom_timers`); n != 1 || left != 0 {
						t.Errorf("fired %d, %d left", n, left)
					}
					if l := r.letters(1)[0]; !strings.Contains(l.Error, `unknown event type "Billed"`) {
						t.Errorf("parked for %q", l.Error)
					}
					r.step()
				})
			}

			t.Run(fmt.Sprintf("a build without its type takes over, and the last leader died at the log's event, version %d", version), func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.deployBoth(build(r))
				seq := r.pay()
				r.say = persistent
				r.ok(r.comes(event, seq))
				r.ran(at)
				r.say = killed
				r.stepDies(logged)
				r.say = nil
				r.deploy(build(r))
				undeclare(r.Client, "Billed")
				r.step(logged)
				r.letters(1) // the other event's
			})

			t.Run(fmt.Sprintf("a build that has its type as its own takes over all of it, version %d", version), func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				r.deployBoth(build(r))
				settled := r.pay()
				r.say = persistent
				r.interrupted(logged)
				r.say = nil
				r.ok(r.RedriveDeadLetter(ctx, r.letters(1)[0].ID)) // settled, and not passed
				r.ran(logged)
				r.say = persistent
				r.ok(r.comes(event, settled))
				r.ran(at)
				id := r.letters(1)[0].ID
				r.say = nil
				r.ok(r.billed(otherBilled[1], build(r)).RedriveDeadLetter(ctx, id))
				r.ran(at)
				r.ok(r.comes(event, settled))
				r.ran()

				r.deployBoth(build(r))
				r.step()
				died := r.pay()
				r.say = notYet
				r.ok(r.comes(event, died))
				r.ran(at)
				r.say = nil
				r.clock.Jump(time.Hour)
				n, err := (&replayRun{c: r.billed(otherBilled[1], build(r))}).fireTimer(ctx)
				if r.ok(err); n != 1 {
					t.Errorf("fired %d", n)
				}
				r.ran(at)
				r.step(logged)

				died = r.pay()
				r.say = persistent
				r.ok(r.comes(event, died))
				r.ran(at)
				r.say = killed
				r.stepDies(logged)
				r.say = nil
				r.ours = true
				r.deploy(build(r))
				r.step(logged)
				r.letters(1) // the other event's
			})

			t.Run(fmt.Sprintf("it is not moved, version %d", version), func(t *testing.T) {
				t.Parallel()
				r := store.rig(t)
				p := r.process(r.reaction(max(version, 1), "Billed"), r.reaction(2, "Billed"))
				p.Version = version
				r.deployBoth(p)
				r.say = persistent
				r.ok(r.comes(event, 7))
				id := r.letters(1)[0].ID
				if _, err := r.RedriveDeadLetterAs(ctx, id, WorkflowRedrive{To: 2, Reason: "a newer one"}); !errors.Is(err, ErrWorkflowMigrationRefused) {
					t.Errorf("the move was answered %v", err)
				}
				r.letters(1)
			})
		}

		t.Run("it does not run at the version of the log's event of that number", func(t *testing.T) {
			t.Parallel()
			r := store.rig(t)
			r.deployBoth(r.one2two())
			seq := r.pay()
			r.say = killed
			r.stepDies("Paid@2")
			r.say = nil
			r.deployBoth(r.two2one())
			r.ok(r.comes(event, seq))
			r.ran("Billed@1")
			r.open(shopDelivery(seq, 2))
			r.step("Paid@2")
			r.open()
		})

		t.Run("a build that does not carry its version keeps it as a letter", func(t *testing.T) {
			t.Parallel()
			r := store.rig(t)
			r.retry = &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
			r.deployBoth(r.process(r.reaction(1, "Billed")))
			r.say = notYet
			r.ok(r.comes(event, 7))
			r.ran("Billed@1")
			r.say = nil
			r.deployBoth(r.process(r.reaction(2, "Billed")))
			r.fires(time.Hour)
			l := r.held(1, "carries notify at [2]")
			if err := r.RedriveDeadLetter(ctx, l.ID); err == nil {
				t.Error("it was redriven without a reaction")
			}
			r.ran()
			r.held(1, "carries notify at [2]")
			r.deployBoth(r.process(r.reaction(2, "Billed"), r.reaction(1, "Billed")))
			r.ok(r.RedriveDeadLetter(ctx, l.ID))
			r.ran("Billed@1")
			r.ok(r.comes(event, 7))
			r.ran()
			r.letters(0)
			r.open()
		})
	})
}
