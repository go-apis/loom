package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// unheard checks that the one letter says that version of notify does not react to the event.
func (r *deliveryRig) unheard(version int, event string) DeadLetter {
	r.t.Helper()
	l := r.letters(1)[0]
	if l.Failure == nil || l.Failure.Code != NoWorkflowHandler || l.Failure.Owner != LoopParkedOwner {
		r.t.Fatalf("letter %+v failure %+v", l, l.Failure)
	}
	for _, want := range []string{fmt.Sprintf("version %d of notify in this build does not react to %s", version, event), "redrive the dead letter", "dismiss it"} {
		if !strings.Contains(l.Failure.Remedy, want) || !strings.Contains(l.Error, want) {
			r.t.Fatalf("remedy %q, error %q, want %q", l.Failure.Remedy, l.Error, want)
		}
	}
	return l
}

// A build can carry the version of a delivery and no longer subscribe that version to
// the event. Its reaction would answer nothing, which is no success of the delivery.
func TestADroppedSubscriptionHoldsTheDelivery(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// comesBack redrives the letter on a build that reacts to the event again.
		comesBack := func(t *testing.T, r *deliveryRig, id int64, version int, event string) {
			t.Helper()
			r.say = nil
			r.deploy(r.process(r.reaction(version, event)))
			if err := r.RedriveDeadLetter(t.Context(), id); err != nil {
				t.Fatal(err)
			}
			r.ran(fmt.Sprintf("%s@%d", event, max(version, 0)))
			r.letters(0)
		}

		t.Run("a new leader", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(1, "Paid", "Closed")))
			seq := r.pay()
			r.say = killed
			r.stepDies("Paid@1")
			r.open(shopDelivery(seq, 1))
			r.say = nil
			r.deploy(r.process(r.reaction(1, "Closed")))
			r.closes()
			r.step("Closed@1")
			r.passed(seq)
			letter := r.unheard(1, "Paid")
			r.open(shopDelivery(seq, 1))
			comesBack(t, r, letter.ID, 1, "Paid")
			r.open()
		})

		t.Run("another version reacts to it", func(t *testing.T) {
			r, bank := newDeliveryRig(t, store), &charges{die: true}
			r.deploy(r.process(r.reaction(1, "Paid")))
			seq := r.pay()
			r.say = bank.pay
			r.stepDies("Paid@1")
			bank.die = false
			r.deploy(r.process(r.reaction(2, "Paid"), r.reaction(1, "Closed")))
			r.step()
			r.passed(seq)
			letter := r.unheard(1, "Paid")
			bank.made(t, "charge")
			comesBack(t, r, letter.ID, 1, "Paid")
		})

		t.Run("a fork's copy", func(t *testing.T) {
			r, bank := newDeliveryRig(t, store), &charges{}
			r.deploy(r.process(r.reaction(1, "Paid")))
			seq := r.pay()
			r.say = bank.pay
			r.step("Paid@1")
			r.deploy(r.process(r.reaction(1, "Closed")))
			r.step()
			copied := r.fork(seq, "ns", "copy")
			r.step()
			r.unheard(1, "Paid")
			r.open(shopDelivery(copied, 1))
			bank.made(t, "charge")
		})

		// elsewhere deploys a build that has Billed as another service's event, so that no
		// walk over the log brings it, though the process reacts to it.
		elsewhere := func(r *deliveryRig) {
			r.t.Helper()
			r.say, r.ours = nil, false
			r.deploy(r.process(r.reaction(1, "Paid", "Billed")))
		}
		// redriven has the operator do what the letter says, on the same build.
		redriven := func(t *testing.T, r *deliveryRig) {
			t.Helper()
			l := r.letters(1)[0]
			if l.Failure == nil || l.Failure.Code != NoWorkflowHandler || !strings.Contains(l.Failure.Remedy, "has Billed as an event of billing") {
				t.Fatalf("letter %+v failure %+v", l, l.Failure)
			}
			if err := r.RedriveDeadLetter(t.Context(), l.ID); err != nil {
				t.Fatal(err)
			}
			r.ran("Billed@1")
			r.letters(0)
			r.open()
		}

		t.Run("the event is another service's now", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.ours = true
			r.deploy(r.process(r.reaction(1, "Paid", "Billed")))
			seq := r.pay()
			r.exec(`UPDATE loom_events SET type='Billed' WHERE service=$1`)
			r.say = killed
			r.stepDies("Billed@1")
			elsewhere(r)
			r.pay()
			r.step("Paid@1")
			r.passed(seq + 1)
			r.open(shopDelivery(seq, 1))
			redriven(t, r)
		})

		t.Run("a fork's copy of an event that is another service's now", func(t *testing.T) {
			r, bank := newDeliveryRig(t, store), &charges{}
			r.ours = true
			r.deploy(r.process(r.reaction(1, "Paid", "Billed")))
			seq := r.pay()
			r.exec(`UPDATE loom_events SET type='Billed' WHERE service=$1`)
			r.say = bank.pay
			r.step("Billed@1")
			elsewhere(r)
			r.step()
			beat := make(chan struct{})
			close(beat)
			r.setBeatReady(beat)
			r.started.Store(true)
			copied := r.fork(seq, "ns", "copy")
			r.letters(1) // before any leader comes to it
			elsewhere(r)
			r.pay()
			r.step("Paid@1")
			r.passed(copied + 1)
			r.open(shopDelivery(copied, 1))
			redriven(t, r)
		})

		t.Run("a letter that names no type", func(t *testing.T) {
			r := newDeliveryRig(t, store)
			r.deploy(r.process(r.reaction(1, "Paid")))
			r.pay()
			r.say = func(context.Context, int, *Event) error { return Persistent(errClosed) }
			r.step("Paid@1")
			strip := `UPDATE loom_dead_letters SET envelope = envelope - 'type'`
			if !store.Postgres() {
				strip = `UPDATE loom_dead_letters SET envelope = CAST(json_remove(envelope, '$.type') AS blob)`
			}
			if _, err := r.db.Exec(t.Context(), strip); err != nil {
				t.Fatal(err)
			}
			if err := r.RedriveDeadLetter(t.Context(), r.letters(1)[0].ID); err == nil || !strings.Contains(err.Error(), "its event cannot be read") {
				t.Fatalf("the redrive answered %v", err)
			}
			r.ran()
			r.letters(1)
		})

		for _, version := range []int{0, 1} {
			t.Run(fmt.Sprintf("a durable retry at version %d", version), func(t *testing.T) {
				r := newDeliveryRig(t, store)
				r.retry = &RetryPolicy{Max: 2, Min: time.Minute, MaxBackoff: time.Minute}
				r.deploy(r.process(r.reaction(version, "Paid")))
				seq := r.pay()
				r.say = closedBank
				ran := fmt.Sprintf("Paid@%d", version)
				r.step(ran, ran, ran)
				r.deploy(r.process(r.reaction(version, "Closed")))
				r.step()
				r.fires(time.Hour)
				r.passed(seq)
				comesBack(t, r, r.unheard(1, "Paid").ID, version, "Paid")
			})

			t.Run(fmt.Sprintf("a redrive at version %d", version), func(t *testing.T) {
				r := newDeliveryRig(t, store)
				r.deploy(r.process(r.reaction(version, "Paid")))
				r.pay()
				r.say = func(context.Context, int, *Event) error { return Persistent(errClosed) }
				r.step(fmt.Sprintf("Paid@%d", version))
				r.say = nil
				r.deploy(r.process(r.reaction(version, "Closed")))
				var held *WorkflowFailure
				if err := r.RedriveDeadLetter(t.Context(), r.letters(1)[0].ID); !errors.As(err, &held) || held.Code != NoWorkflowHandler {
					t.Fatalf("the redrive answered %v", err)
				}
				r.ran()
				comesBack(t, r, r.unheard(1, "Paid").ID, version, "Paid")
			})

			t.Run(fmt.Sprintf("the bus at version %d", version), func(t *testing.T) {
				r := newDeliveryRig(t, store)
				r.deploy(r.process(r.reaction(version, "Billed")))
				if version == 0 {
					// Without versions only a redrive or a retry leaves a row.
					r.say = func(context.Context, int, *Event) error { return Persistent(errClosed) }
					if err := r.deliver(7, "Billed"); err != nil {
						t.Fatal(err)
					}
					if err := r.RedriveDeadLetter(t.Context(), r.letters(1)[0].ID); err == nil {
						t.Fatal("the redrive succeeded")
					}
					r.ran("Billed@0", "Billed@0")
				} else {
					r.say = killed
					r.dies(func() { _ = r.deliver(7, "Billed") })
					r.ran("Billed@1")
				}
				r.open("notify billing:7@1")
				r.say = nil
				r.deploy(r.process(r.reaction(version, "Voided")))
				if _, _, err := r.findOpenDeliveries(t.Context()); err != nil {
					t.Fatal(err)
				}
				for range 2 {
					if err := r.deliver(7, "Billed"); err != nil {
						t.Fatal(err)
					}
				}
				r.ran()
				r.open("notify billing:7@1")
				comesBack(t, r, r.letters(1)[0].ID, version, "Billed")
				r.open()
			})
		}
	})
}

// operationAt answers the version that an instance's only open operation is at.
func (r *operationRig) operationAt() int {
	r.t.Helper()
	open := r.inspected(r.ref).Open.Operations
	if len(open) != 1 || open[0].Name != "A" {
		r.t.Fatalf("open operations %+v", open)
	}
	return open[0].Version
}

// counts are the open operations at each version.
func (r *operationRig) counts(want ...string) {
	r.t.Helper()
	all, err := r.WorkflowVersions(r.t.Context())
	if err != nil {
		r.t.Fatal(err)
	}
	var got []string
	for _, v := range all {
		if v.Kind == "operation" {
			got = append(got, fmt.Sprintf("%d at %d", v.Open, v.Version))
		}
	}
	if !slices.Equal(got, want) {
		r.t.Fatalf("operations %v, want %v", got, want)
	}
}

func TestAFrozenPlanKeepsItsVersion(t *testing.T) {
	first, second, both := loopAt{name: "Item", version: 1}, loopAt{name: "Item", version: 2}, loopAt{name: "Item", version: 2, carries: []int{1}}
	keeps := func(ctx context.Context) ([]Command, error) {
		return nil, KeepOpen(ctx, Keeping{Operations: []string{"A"}})
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// frozen is an instance whose look at version 1 has frozen a plan, and no more.
		frozen := func(t *testing.T, done bool) *operationRig {
			t.Helper()
			start := deliveryNow()
			r := newOperationRig(t, store, start, opPlan(t, start.Add(24*time.Hour), "a zone"), policyDispatch)
			r.deploy(opBuild{loop: first})
			r.ref = r.begin("Item")
			r.say = func(ctx context.Context, _ int) ([]Command, error) {
				if done {
					LookDone(ctx)
				}
				return nil, FreezeOperationPlan(ctx, r.plan)
			}
			r.later()
			r.pollsTo(1, "Item@1")
			r.say = r.look
			r.counts("1 at 1")
			return r
		}

		t.Run("before its first run", func(t *testing.T) {
			r := frozen(t, false)
			if v := r.operationAt(); v != 1 {
				t.Fatalf("the plan is at %d", v)
			}
			r.moves(both, 1, 2, func(context.Context) ([]Command, error) { return nil, nil })
			r.versionRig.refused(r.ref, 2, `operation "A"`)
			r.moves(both, 1, 2, keeps)
			res := r.versionRig.migrated(r.ref, 2)
			for i, open := range []*WorkflowOpen{res.Before, res.After} {
				if len(open.Operations) != 1 || open.Operations[0].Name != "A" || open.Operations[0].Version != i+1 {
					t.Errorf("the record has %+v", open.Operations)
				}
			}
			r.counts("1 at 2")
			r.lookNow()
			if !slices.Equal(r.looks, []string{"Item@2"}) {
				t.Errorf("looks %v", r.looks)
			}
			r.is(OperationRunning, "a")
			if v := r.operationAt(); v != 2 {
				t.Errorf("the run is at %d", v)
			}
			r.counts("1 at 2")
			r.planIsFrozen()
		})

		t.Run("a dry run moves nothing", func(t *testing.T) {
			r := frozen(t, false)
			r.moves(both, 1, 2, keeps)
			if _, err := r.versionRig.migrate(r.ref, WorkflowMigrationRequest{To: 2, Reason: "try", DryRun: true}); err != nil {
				t.Fatal(err)
			}
			r.counts("1 at 1")
		})

		// What gives an instance that has ended its row again.
		for name, again := range map[string]func(r *operationRig) error{
			"an event": func(r *operationRig) error { r.event(r.ref); return nil },
			"a wait": func(r *operationRig) error {
				return r.Wait(r.t.Context(), "Item", "ns", r.ref.ID, Wait{Name: "bill", Owner: "billing", Deadline: r.clock.Now().Add(time.Second)})
			},
			"a child": func(r *operationRig) error {
				tx, err := r.db.Begin(r.t.Context())
				if err != nil {
					return err
				}
				defer tx.Rollback(r.t.Context())
				if err := r.noteParent(r.t.Context(), tx, r.ref, []ChildNote{{ChildRef: ChildRef{"Node", "ns", uuid.New()}, What: ChildDone}}); err != nil {
					return err
				}
				return tx.Commit(r.t.Context())
			},
		} {
			t.Run("after LookDone and "+name, func(t *testing.T) {
				r := frozen(t, true)
				if _, ok := w04Due(t, r.Client, r.ref); ok {
					t.Fatal("it has a loop still")
				}
				r.deploy(opBuild{loop: both})
				if err := again(r); err != nil {
					t.Fatal(err)
				}
				if v := r.due(r.ref).Version; v != 1 {
					t.Fatalf("the instance goes on at %d", v)
				}
				r.lookNow()
				r.is(OperationRunning, "a")
				r.counts("1 at 1")
				if !slices.Equal(r.looks, []string{"Item@1"}) {
					t.Errorf("looks %v", r.looks)
				}
			})
		}

		t.Run("after LookDone on a build without the version", func(t *testing.T) {
			r := frozen(t, true)
			r.moves(second, 1, 2, keeps)
			r.event(r.ref)
			r.later()
			r.pollsTo(1)
			r.held(r.ref, 1, 2)
			r.versionRig.migrated(r.ref, 2)
			r.lookNow()
			r.is(OperationRunning, "a")
			r.counts("1 at 2")
		})

		t.Run("an instance without an open plan begins anew", func(t *testing.T) {
			r := frozen(t, false)
			r.lookNow()
			r.finish("a", OperationFinish{Result: []byte(`1`)})
			r.lookNow() // it joins
			r.say = func(ctx context.Context, _ int) ([]Command, error) { LookDone(ctx); return nil, nil }
			r.lookNowEnds()
			r.counts()
			r.say = nil
			r.deploy(opBuild{loop: both})
			r.event(r.ref)
			if v := r.due(r.ref).Version; v != 2 {
				t.Errorf("the instance goes on at %d", v)
			}
		})

		// Its row can have another version all the same: v0.223.0 made it, or the
		// event came just as the look froze the plan and ended.
		elsewhere := func(t *testing.T) *operationRig {
			t.Helper()
			r := frozen(t, false)
			w05Exec(t, r.Client, `UPDATE loom_loop_due SET definition_version=2`)
			r.moves(loopAt{name: "Item", version: 2, carries: []int{3}}, 2, 3, keeps)
			return r
		}

		t.Run("a look of another version", func(t *testing.T) {
			r := elsewhere(t)
			r.lookNow()
			hold := r.turn.Held
			if hold == nil || hold.Code != NoWorkflowHandler || !strings.Contains(hold.Reason, "version 1") || !strings.Contains(hold.Reason, "version 2") {
				t.Fatalf("held %+v", hold)
			}
			r.is(OperationQueued, "a")
			if actions := r.actions(); len(actions) != 0 {
				t.Fatalf("it began %v", actions)
			}
			r.counts("1 at 1")
			r.versionRig.migrated(r.ref, 3)
			r.lookNow()
			if r.turn.Held != nil {
				t.Fatalf("still held %+v", r.turn.Held)
			}
			r.is(OperationRunning, "a")
			r.counts("1 at 3")
		})

		t.Run("a look of another version that freezes it again", func(t *testing.T) {
			r := elsewhere(t)
			r.say = func(ctx context.Context, _ int) ([]Command, error) {
				if err := FreezeOperationPlan(ctx, r.plan); err != nil {
					return nil, err
				}
				_, err := AdvanceOperation(ctx, "A", r.opts, func(a OperationAction) (Command, error) {
					return &g02WorkCommand{CommandBase: CommandBase{Namespace: "ns", AggregateID: r.ref.ID}, Action: a}, nil
				})
				return nil, err
			}
			r.later()
			pollWorkflow(t, r.Client, 100, 1)
			if d := r.due(r.ref); d.Failures != 1 || !strings.Contains(d.LastError, "frozen at version 1") {
				t.Fatalf("failures %d: %s", d.Failures, d.LastError)
			}
			if actions := r.actions(); len(actions) != 0 {
				t.Fatalf("it began %v", actions)
			}
			r.counts("1 at 1")
		})
	})
}

// lookNowEnds is lookNow for a look after which the instance has no row.
func (r *operationRig) lookNowEnds() {
	r.t.Helper()
	r.clock.Jump(time.Minute)
	pollWorkflow(r.t, r.Client, 100, 1)
	if d, ok := w04Due(r.t, r.Client, r.ref); ok {
		r.t.Fatalf("it has a loop still: %+v", d)
	}
}

// A build without the loop notes no event on the row of an instance.
func TestAMigrationSeesNewEvents(t *testing.T) {
	first, second := loopAt{name: "Item", version: 1}, loopAt{name: "Item", version: 2}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// held is an instance that a build without its loop has held.
		held := func(t *testing.T) (*versionRig, ChildRef) {
			t.Helper()
			r := newVersionRig(t, store.Another(t), first)
			ref := r.begin("Item")
			r.later()
			r.pollsTo(1, "Item@1")
			r.deploy()
			r.later()
			r.pollsTo(1)
			r.held(ref, 1)
			r.later()
			return r, ref
		}
		seen := func(t *testing.T, r *versionRig, want bool) {
			t.Helper()
			r.later()
			r.pollsTo(1, "Item@2")
			if r.told[0].Event != want {
				t.Fatalf("the look was told event=%t, want %t", r.told[0].Event, want)
			}
		}
		none := func(context.Context) ([]Command, error) { return nil, nil }

		t.Run("since the inspection", func(t *testing.T) {
			r, ref := held(t)
			old := r.inspected(ref).Token
			r.event(ref)
			if r.inspected(ref).Token == old {
				t.Error("the token is that from before the event")
			}
			r.moves(second, 1, 2, none)
			if _, err := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: old}); !errors.Is(err, ErrWorkflowChanged) {
				t.Fatalf("the stale token answered %v", err)
			}
			r.held(ref, 1, 2)
			r.migrated(ref, 2)
			seen(t, r, true)
		})

		t.Run("before it", func(t *testing.T) {
			r, ref := held(t)
			r.event(ref)
			token := r.inspected(ref).Token
			r.moves(second, 1, 2, none)
			if _, err := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: token}); err != nil {
				t.Fatal(err)
			}
			if d := r.due(ref); d.Version != 2 {
				t.Fatalf("at version %d", d.Version)
			}
			seen(t, r, true)
		})

		t.Run("none", func(t *testing.T) {
			r, ref := held(t)
			r.moves(second, 1, 2, none)
			r.migrated(ref, 2)
			seen(t, r, false)
		})

		// The older build goes on to take requests until its last instance has gone.
		for name, cmds := range map[string]func(context.Context) []Command{
			"while it runs":                       func(context.Context) []Command { return nil },
			"while it runs, and it has a command": func(ctx context.Context) []Command { return []Command{joins(ctx)} },
		} {
			t.Run(name, func(t *testing.T) {
				r, ref := held(t)
				old, late := r.Client, true
				r.moves(second, 1, 2, func(ctx context.Context) ([]Command, error) {
					if late {
						late = false
						if err := old.Dispatch(t.Context(), &g02JoinedCommand{CommandBase{Namespace: "ns", AggregateID: ref.ID}}); err != nil {
							return nil, err
						}
					}
					return cmds(ctx), nil
				})
				_, err := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: r.inspected(ref).Token})
				if !errors.Is(err, ErrWorkflowChanged) {
					t.Fatalf("answered %v", err)
				}
				r.held(ref, 1, 2)
				r.migrated(ref, 2)
				seen(t, r, true)
			})
		}

		// SQLite has one writer at a time.
		if !store.Postgres() {
			return
		}
		t.Run("in a transaction that is open", func(t *testing.T) {
			r, ref := held(t)
			r.moves(second, 1, 2, none)
			token := r.inspected(ref).Token
			tx, err := r.db.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(context.Background())
			if err := r.lockLog(t.Context(), tx); err != nil {
				t.Fatal(err)
			}
			answered := make(chan error, 1)
			go func() {
				_, err := r.migrate(ref, WorkflowMigrationRequest{To: 2, Reason: "upgrade", Token: token})
				answered <- err
			}()
			waitUntil(t, "the migration to wait for the log", 5*time.Second, func() bool {
				var waits int
				if err := r.db.QueryRow(t.Context(), `SELECT count(*) FROM pg_locks l JOIN pg_database d ON d.oid=l.database
					WHERE d.datname=current_database() AND l.locktype='advisory' AND NOT l.granted`).Scan(&waits); err != nil {
					t.Fatal(err)
				}
				return waits > 0 || len(answered) > 0
			})
			if _, err := tx.Exec(t.Context(), `
				INSERT INTO loom_events (service, namespace, aggregate_type, aggregate_id, version, type, schema_version, at, correlation_id, causation_id, actor, data)
				SELECT service, namespace, aggregate_type, aggregate_id, version+1, type, schema_version, at + interval '1 hour', 'another', causation_id, actor, data
				FROM loom_events WHERE aggregate_id=$1 ORDER BY version DESC LIMIT 1`, ref.ID); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := <-answered; !errors.Is(err, ErrWorkflowChanged) {
				t.Fatalf("answered %v", err)
			}
			r.held(ref, 1, 2)
		})
	})
}

// What gives an instance its row notes what is in the log by then.
func TestAnEventFromBeforeTheRowIsNoNews(t *testing.T) {
	first, second := loopAt{name: "Item", version: 1}, loopAt{name: "Item", version: 2}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// An instance can have ended, and what begins it again need not be an event. What was in the
		// log by then is not news to it, and what comes after is.
		wait := func(t *testing.T, r *versionRig, ref ChildRef) {
			t.Helper()
			if err := r.Wait(t.Context(), "Item", "ns", ref.ID, Wait{Name: "bill", Owner: "billing", Deadline: r.clock.Now().Add(24 * time.Hour)}); err != nil {
				t.Fatal(err)
			}
		}
		looked := func(t *testing.T, r *versionRig) {
			t.Helper()
			r.later()
			r.pollsTo(1, "Item@1")
		}
		for name, begins := range map[string]func(t *testing.T, r *versionRig, ref ChildRef){
			"a wait": wait,
			"a wait, and a look": func(t *testing.T, r *versionRig, ref ChildRef) {
				wait(t, r, ref)
				looked(t, r)
				if r.told[0].Event {
					t.Error("the look was told of an event from before the wait")
				}
			},
			"a wait in v0.223.0": func(t *testing.T, r *versionRig, ref ChildRef) {
				wait(t, r, ref)
				w05Exec(t, r.Client, `UPDATE loom_loop_due SET event_at=NULL, event_version=NULL, event_observed_at=NULL`)
			},
			"a child, and a look": func(t *testing.T, r *versionRig, ref ChildRef) {
				tx, err := r.db.Begin(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(t.Context())
				if err := r.noteParent(t.Context(), tx, ref, []ChildNote{{ChildRef: ChildRef{"Node", "ns", uuid.New()}, What: ChildDone}}); err != nil {
					t.Fatal(err)
				}
				if err := tx.Commit(t.Context()); err != nil {
					t.Fatal(err)
				}
				looked(t, r)
			},
			"an event, and a look": func(t *testing.T, r *versionRig, ref ChildRef) {
				r.event(ref)
				looked(t, r)
			},
		} {
			for _, news := range []bool{false, true} {
				t.Run(fmt.Sprintf("after LookDone and %s, new event %t", name, news), func(t *testing.T) {
					t.Parallel()
					for _, migrates := range []bool{true, false} {
						r := newVersionRig(t, store.Another(t), first)
						ref := r.begin("Item")
						r.say = func(ctx context.Context, _ int) ([]Command, error) { LookDone(ctx); return nil, nil }
						looked(t, r)
						if _, ok := w04Due(t, r.Client, ref); ok {
							t.Fatal("it has a loop still")
						}
						r.say = nil
						r.later()
						begins(t, r, ref)
						r.deploy()
						r.later()
						if news {
							r.event(ref)
						}
						r.pollsTo(1)
						r.held(ref, 1)
						if migrates {
							r.moves(second, 1, 2, func(ctx context.Context) ([]Command, error) {
								var keeping Keeping
								for _, w := range r.due(ref).Waits {
									if w.Name != LoopParkedWait {
										keeping.Waits = append(keeping.Waits, w.Name)
									}
								}
								return nil, KeepOpen(ctx, keeping)
							})
							r.migrated(ref, 2)
							r.later()
							r.pollsTo(1, "Item@2")
						} else {
							r.deploy(first)
							looked(t, r)
						}
						if r.told[0].Event != news {
							t.Errorf("migrated %t: the look was told event=%t, want %t", migrates, r.told[0].Event, news)
						}
					}
				})
			}
		}

		t.Run("the first event of an instance that a wait began", func(t *testing.T) {
			r := newVersionRig(t, store.Another(t), first)
			ref := ChildRef{"Item", "ns", uuid.New()}
			wait(t, r, ref)
			if d := r.due(ref); !d.Event.IsZero() {
				t.Errorf("the row has an event of %v", d.Event)
			}
			looked(t, r)
			if r.told[0].Event {
				t.Error("the look was told of an event")
			}
			r.deploy()
			r.event(ref)
			// as a fork's copies are, older than all that the instance did
			w05Exec(t, r.Client, `UPDATE loom_events SET at=$1`, r.clock.Now().Add(-time.Hour))
			r.later()
			r.pollsTo(1)
			r.held(ref, 1)
			r.deploy(first)
			looked(t, r)
			if !r.told[0].Event {
				t.Error("the look was not told of the event")
			}
		})
	})
}
