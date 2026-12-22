package loom

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

var w04bStores = []string{"postgres", "sqlite"}

func w04bAppend(t testing.TB, c *Client, id uuid.UUID, version int) {
	t.Helper()
	ctx := t.Context()
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := c.appendEvents(ctx, tx, []*Event{{
		Service: c.reg.Service, Namespace: "ns", AggregateType: "Item", AggregateID: id,
		Version: version, Type: "Answered", SchemaVersion: 1, At: nowUTC(), Data: struct{}{},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestWorkflowW04BWaitAnsweredAcrossClockStep(t *testing.T) {
	for _, store := range w04bStores {
		t.Run(store, func(t *testing.T) {
			for _, sameTime := range []bool{false, true} {
				name := "backward step"
				if sameTime {
					name = "same timestamp"
				}
				t.Run(name, func(t *testing.T) {
					c := workflowClient(t, store)
					ctx := t.Context()
					past, future := nowUTC().Add(-time.Hour), nowUTC().Add(time.Hour)
					ref := ChildRef{"Item", "ns", seedWorkflow(t, c, future)}
					w04Exec(t, c, `UPDATE loom_loop_due SET looked_at=$1 WHERE aggregate_id=$2`, future, ref.ID)
					for _, name := range []string{"potter", "glazer", "carter"} {
						if err := c.Wait(ctx, ref.Aggregate, ref.Namespace, ref.ID, Wait{Name: name, Owner: name, Deadline: future}); err != nil {
							t.Fatal(err)
						}
					}
					w04bAppend(t, c, ref.ID, 1)
					if sameTime {
						w04Exec(t, c, `UPDATE loom_loop_due SET looked_at=event_at WHERE aggregate_id=$1`, ref.ID)
					}
					if err := c.EndWait(ctx, ref.Aggregate, ref.Namespace, ref.ID, "glazer"); err != nil {
						t.Fatal(err)
					}
					d, ok := w04Due(t, c, ref)
					if !ok || d.Event.IsZero() || d.Event.After(d.Looked) || d.Event.Equal(d.Looked) != sameTime || d.NextLook.After(d.Event.Add(LoopSoon)) {
						t.Fatalf("clock-step fixture or event due time is wrong: %+v", d)
					}
					var expired []string
					var events []bool
					c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
						told := LookingAt(ctx)
						events = append(events, told.Event)
						for _, w := range told.Expired {
							expired = append(expired, w.Name)
						}
						if told.Event {
							StopWaiting(ctx, "potter")
						}
						return nil, nil
					}
					w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
					pollWorkflow(t, c, 1, 1)
					// Advance both remaining deadlines without waiting on the host clock.
					d, _ = w04Due(t, c, ref)
					for _, w := range d.Waits {
						w.Deadline = past
						if err := c.Wait(ctx, ref.Aggregate, ref.Namespace, ref.ID, w); err != nil {
							t.Fatal(err)
						}
					}
					pollWorkflow(t, c, 1, 1)
					if !slices.Equal(expired, []string{"carter"}) || !slices.Equal(events, []bool{true, false}) {
						t.Fatalf("waits told expired: %v, want carter alone; Event flags: %v, want [true false]", expired, events)
					}
				})
			}
		})
	}
}

type w04bBeforeLookStore struct {
	Storage
	arrive func()
}

func (s *w04bBeforeLookStore) QueryRow(ctx context.Context, q string, args ...any) ScanRow {
	if s.arrive != nil && strings.Contains(q, "SELECT clock_timestamp() FROM loom_loop_due") {
		arrive := s.arrive
		s.arrive = nil
		arrive()
	}
	return s.Storage.QueryRow(ctx, q, args...)
}

func TestWorkflowW04BEventBetweenClaimAndStart(t *testing.T) {
	for _, store := range w04bStores {
		t.Run(store, func(t *testing.T) {
			for _, sameTime := range []bool{false, true} {
				name := "older than start"
				if sameTime {
					name = "same as claimed event"
				}
				t.Run(name, func(t *testing.T) {
					c := workflowClient(t, store)
					ctx := t.Context()
					ref := ChildRef{"Item", "ns", uuid.New()}
					past := nowUTC().Add(-time.Hour)
					w04bAppend(t, c, ref.ID, 1)
					w04Exec(t, c, `UPDATE loom_loop_due SET event_at=$1, next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
					pollWorkflow(t, c, 1, 1)
					var events []bool
					c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
						events = append(events, LookingAt(ctx).Event)
						if len(events) == 1 {
							LookDone(ctx)
						}
						return nil, nil
					}
					if err := c.WakeLoop(ctx, ref.Aggregate, ref.Namespace, ref.ID); err != nil {
						t.Fatal(err)
					}
					// Advance the wake past the poll cutoff. Inject the second committed
					// event after the store returns the claim snapshot, before look entry.
					w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
					injected := &w04bBeforeLookStore{Storage: c.db, arrive: func() {
						w04bAppend(t, c, ref.ID, 2)
						stamp := past.Add(time.Second)
						if sameTime {
							stamp = past
						}
						w04Exec(t, c, `UPDATE loom_loop_due SET event_at=$1 WHERE aggregate_id=$2`, stamp, ref.ID)
					}}
					c.db = injected
					pollWorkflow(t, c, 1, 1)
					c.db = injected.Storage
					if d, ok := w04Due(t, c, ref); injected.arrive != nil || !ok || d.NextLook.After(d.Event.Add(LoopSoon)) {
						t.Fatalf("LookDone dropped or deferred the event committed after claim: %+v, exists=%v", d, ok)
					}
					pollWorkflow(t, c, 1, 1)
					if err := c.WakeLoop(ctx, ref.Aggregate, ref.Namespace, ref.ID); err != nil {
						t.Fatal(err)
					}
					w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
					pollWorkflow(t, c, 1, 1)
					if !slices.Equal(events, []bool{false, true, false}) {
						t.Fatalf("Event flags: %v, want [false true false]", events)
					}
				})
			}
		})
	}
}

// Append an event with the noteLoopEvents upsert from before W04B. Only the
// test clock updates that follow it differ from the old writer's transaction.
func w04bLegacyAppend(t *testing.T, c *Client, ref ChildRef, version int, stamp time.Time) {
	t.Helper()
	ctx := t.Context()
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	events := []*Event{{Service: c.reg.Service, Namespace: ref.Namespace, AggregateType: ref.Aggregate,
		AggregateID: ref.ID, Version: version, Type: "Answered", SchemaVersion: 1, At: stamp}}
	if err := c.lockLog(ctx, tx); err != nil {
		t.Fatal(err)
	}
	if err := c.recordFloors(ctx, tx, events); err != nil {
		t.Fatal(err)
	}
	if err := c.insertEvents(ctx, tx, events, [][]byte{[]byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look, event_at, outside_at)
		VALUES ($1,$2,$3,$4, clock_timestamp(), clock_timestamp(), CASE WHEN $6 THEN clock_timestamp() END)
		ON CONFLICT (service, aggregate_type, namespace, aggregate_id) DO UPDATE
		SET event_at = clock_timestamp(),
		    outside_at = CASE WHEN $6 THEN clock_timestamp() ELSE loom_loop_due.outside_at END,
		    next_look = LEAST(loom_loop_due.next_look, clock_timestamp() + $5 * interval '1 microsecond')`,
		c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, LoopSoon.Microseconds(), true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE loom_loop_due SET event_at=$5, outside_at=$5, next_look=LEAST(next_look,$6)
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
		c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, stamp, stamp.Add(LoopSoon)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestWorkflowW04BLegacyWriterAfterSettlement(t *testing.T) {
	for _, store := range w04bStores {
		t.Run(store, func(t *testing.T) {
			for _, scenario := range []string{"forward", "rollback", "rollback and retry"} {
				t.Run(scenario, func(t *testing.T) {
					c := workflowClient(t, store)
					ref := ChildRef{"Item", "ns", uuid.New()}
					past := nowUTC().Add(-time.Hour)
					var events, wakes []bool
					c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
						told := LookingAt(ctx)
						events, wakes = append(events, told.Event), append(wakes, told.Woken)
						if scenario == "rollback and retry" && len(events) == 2 {
							return nil, errors.New("interrupted legacy event turn")
						}
						return nil, nil
					}
					w04bAppend(t, c, ref.ID, 1)
					w04Exec(t, c, `UPDATE loom_loop_due SET event_at=$1, outside_at=$1, next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
					pollWorkflow(t, c, 1, 1)
					if scenario == "forward" {
						w04Exec(t, c, `UPDATE loom_loop_due SET looked_at=$1 WHERE aggregate_id=$2`, past, ref.ID)
					}
					stamp := past.Add(-time.Second)
					if scenario == "forward" {
						stamp = past.Add(time.Second)
					}
					w04bLegacyAppend(t, c, ref, 2, stamp)
					pollWorkflow(t, c, 1, 1)
					wantEvents, wantWakes := []bool{true, true, false}, []bool{false, false, true}
					if scenario == "rollback and retry" {
						d, ok := w04Due(t, c, ref)
						if !ok || d.Failures != 1 || !d.NextLook.Equal(d.Looked.Add(LoopBackoffFirst)) {
							t.Fatalf("legacy event turn lost retry backoff: %+v", d)
						}
						c = w04Reopen(t, c)
						w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
						pollWorkflow(t, c, 1, 1)
						wantEvents, wantWakes = []bool{true, true, true, false}, []bool{false, false, false, true}
					}
					w04Exec(t, c, `UPDATE loom_loop_due SET looked_at=$1 WHERE aggregate_id=$2`, stamp.Add(-time.Second), ref.ID)
					if err := c.WakeLoop(t.Context(), ref.Aggregate, ref.Namespace, ref.ID); err != nil {
						t.Fatal(err)
					}
					w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
					pollWorkflow(t, c, 1, 1)
					if !slices.Equal(events, wantEvents) || !slices.Equal(wakes, wantWakes) {
						t.Fatalf("Event flags: %v, want %v; Woken flags: %v, want %v", events, wantEvents, wakes, wantWakes)
					}
				})
			}
		})
	}
}

func TestWorkflowW04BLegacyWriterBetweenClaimAndStart(t *testing.T) {
	for _, store := range w04bStores {
		t.Run(store, func(t *testing.T) {
			for _, scenario := range []string{"keep", "done", "pending NULL versions", "same timestamp with versioned writer", "only outside timestamp changes", "wake only"} {
				t.Run(scenario, func(t *testing.T) {
					c := workflowClient(t, store)
					ref := ChildRef{"Item", "ns", uuid.New()}
					past := nowUTC().Truncate(time.Microsecond).Add(-time.Hour)
					w04bLegacyAppend(t, c, ref, 1, past)
					legacy := scenario == "pending NULL versions"
					versioned := scenario == "same timestamp with versioned writer"
					if legacy {
						w04Exec(t, c, `UPDATE loom_loop_due SET looked_at=$1 WHERE aggregate_id=$2`, past.Add(-2*time.Second), ref.ID)
					} else {
						pollWorkflow(t, c, 1, 1)
					}
					stamp := past.Add(-time.Second)
					if versioned {
						w04bLegacyAppend(t, c, ref, 2, stamp)
					}
					w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
					var events, wakes []bool
					c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
						told := LookingAt(ctx)
						events, wakes = append(events, told.Event), append(wakes, told.Woken)
						if len(events) == 1 && scenario != "keep" {
							LookDone(ctx)
						}
						return nil, nil
					}
					injected := &w04bBeforeLookStore{Storage: c.db, arrive: func() {
						switch scenario {
						case "wake only":
							if err := c.WakeLoop(t.Context(), ref.Aggregate, ref.Namespace, ref.ID); err != nil {
								t.Fatal(err)
							}
						case "same timestamp with versioned writer":
							w04bAppend(t, c, ref.ID, 3)
							w04Exec(t, c, `UPDATE loom_loop_due SET event_at=$1, outside_at=$1 WHERE aggregate_id=$2`, stamp, ref.ID)
						default:
							w04bLegacyAppend(t, c, ref, 2, stamp)
							if scenario == "only outside timestamp changes" {
								w04Exec(t, c, `UPDATE loom_loop_due SET event_at=$1 WHERE aggregate_id=$2`, past, ref.ID)
							}
						}
					}}
					c.db = injected
					pollWorkflow(t, c, 1, 1)
					c.db = injected.Storage
					d, ok := w04Due(t, c, ref)
					wantNext := stamp.Add(LoopSoon)
					wantEvents, wantWakes := []bool{legacy || versioned, true, false}, []bool{false, false, false}
					if scenario == "only outside timestamp changes" {
						wantNext = past.Add(LoopSoon)
					}
					if scenario == "wake only" {
						wantNext = d.Looked
						wantEvents[1], wantWakes[1] = false, true
					}
					if injected.arrive != nil || !ok || !d.NextLook.Equal(wantNext) {
						t.Fatalf("input committed after claim: loop exists=%v, next look=%v, want %v", ok, d.NextLook, wantNext)
					}
					if scenario == "wake only" {
						w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
					}
					pollWorkflow(t, c, 1, 1)
					w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
					pollWorkflow(t, c, 1, 1)
					if !slices.Equal(events, wantEvents) || !slices.Equal(wakes, wantWakes) {
						t.Fatalf("Event flags: %v, want %v; Woken flags: %v, want %v", events, wantEvents, wakes, wantWakes)
					}
				})
			}
		})
	}
}

func TestWorkflowW04BLegacySettlementReplaysOnce(t *testing.T) {
	for _, store := range w04bStores {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ctx := t.Context()
			ref := ChildRef{"Item", "ns", uuid.New()}
			now := nowUTC().Truncate(time.Microsecond)
			stamp, leaseTo := now.Add(-time.Hour), now.Add(loopLease)
			w04bAppend(t, c, ref.ID, 1)
			// Put the upgraded write and the legacy look on a fixed timeline.
			w04Exec(t, c, `UPDATE loom_loop_due SET event_at=$1, outside_at=$1, next_look=$1, leased_until=$2 WHERE aggregate_id=$3`,
				stamp, leaseTo, ref.ID)
			due, ok := w04Due(t, c, ref)
			if !ok {
				t.Fatal("upgraded writer did not create the loop")
			}
			legacy := StartLook(due.LoopState, nil, nil, nil, stamp.Add(time.Second))
			if !legacy.Told.Event {
				t.Fatal("legacy callback would not have seen the event")
			}
			state, next := legacy.End(due.LoopState, c.loopFails, nil)
			// The pre-W04B successful settlement of an idle callback updates
			// looked_at and the schedule but leaves both version columns intact.
			tag, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET looked_at=$5, next_look=$6, leased_until=NULL
				WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
				AND leased_until=$7 AND leased_until >= clock_timestamp()`,
				c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, state.Looked, next, leaseTo)
			if err != nil || tag.RowsAffected() != 1 {
				t.Fatalf("legacy settlement failed: %v", err)
			}

			var events, wakes []bool
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				told := LookingAt(ctx)
				events, wakes = append(events, told.Event), append(wakes, told.Woken)
				return nil, nil
			}
			pollWorkflow(t, c, 1, 1)
			c = w04Reopen(t, c)
			if err := c.WakeLoop(ctx, ref.Aggregate, ref.Namespace, ref.ID); err != nil {
				t.Fatal(err)
			}
			w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, stamp, ref.ID)
			pollWorkflow(t, c, 1, 1)
			if !slices.Equal(events, []bool{true, false}) || !slices.Equal(wakes, []bool{false, true}) {
				t.Fatalf("upgraded Event flags: %v, want [true false]; Woken flags: %v, want [false true]", events, wakes)
			}
		})
	}
}

func TestWorkflowW04BEventRecovery(t *testing.T) {
	for _, store := range w04bStores {
		t.Run(store, func(t *testing.T) {
			for _, rollback := range []bool{false, true} {
				name := "callback failure"
				if rollback {
					name = "settlement rollback"
				}
				t.Run(name, func(t *testing.T) {
					c := workflowClient(t, store)
					ctx := t.Context()
					ref := ChildRef{"Item", "ns", uuid.New()}
					past := nowUTC().Add(-time.Hour)
					w04bAppend(t, c, ref.ID, 1)
					w04Exec(t, c, `UPDATE loom_loop_due SET event_at=$1, next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
					var events, wakes []bool
					c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
						told := LookingAt(ctx)
						events, wakes = append(events, told.Event), append(wakes, told.Woken)
						if len(events) == 1 && !rollback {
							return nil, errors.New("interrupted callback")
						}
						return nil, nil
					}
					fault := &w04FaultStore{Storage: c.db, match: func(q string, _ []any) bool {
						return strings.Contains(q, "UPDATE loom_loop_due SET looked_at=")
					}}
					if rollback {
						c.db = fault
					}
					pollWorkflow(t, c, 1, 1)
					c.db = fault.Storage
					if rollback && !fault.injected {
						t.Fatal("settlement fault was not injected")
					}
					d, ok := w04Due(t, c, ref)
					if !ok || d.Failures != 1 || !d.NextLook.Equal(d.Looked.Add(LoopBackoffFirst)) {
						t.Fatalf("failed turn lost its retry backoff: %+v", d)
					}
					c = w04Reopen(t, c)
					w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
					pollWorkflow(t, c, 1, 1)
					// Step the clock behind the consumed event. A wake alone must not
					// turn that old event into new input again.
					w04Exec(t, c, `UPDATE loom_loop_due SET looked_at=$1 WHERE aggregate_id=$2`, past.Add(-time.Second), ref.ID)
					if err := c.WakeLoop(ctx, ref.Aggregate, ref.Namespace, ref.ID); err != nil {
						t.Fatal(err)
					}
					w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
					pollWorkflow(t, c, 1, 1)
					if !slices.Equal(events, []bool{true, true, false}) || !slices.Equal(wakes, []bool{false, false, true}) {
						t.Fatalf("Event flags: %v, want [true true false]; Woken flags: %v, want [false false true]", events, wakes)
					}
				})
			}
		})
	}
}

func TestWorkflowW04BEventMigration(t *testing.T) {
	for _, store := range w04bStores {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			past := nowUTC().Add(-time.Hour)
			seen := seedWorkflow(t, c, past)
			pending := seedWorkflow(t, c, past.Add(time.Second))
			columns := []string{"event_version", "outside_version", "event_observed_at", "outside_observed_at"}
			for _, col := range columns {
				w04Exec(t, c, `ALTER TABLE loom_loop_due DROP COLUMN `+col)
			}
			w04Exec(t, c, `UPDATE loom_loop_due SET looked_at=$1, event_at=next_look, outside_at=next_look`, past)
			plan, err := c.MigrationPlan(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			for _, col := range columns {
				if !slices.ContainsFunc(plan.Changes, func(change MigrationChange) bool {
					return change.Object == "loom_loop_due."+col && change.Action == "add_column"
				}) {
					t.Fatalf("migration plan did not add %s: %+v", col, plan)
				}
			}
			for range 2 {
				if err := c.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if plan, err := c.MigrationPlan(t.Context()); err != nil || plan.Status != "current" {
				t.Fatalf("after event migration: %+v, err=%v", plan, err)
			}
			got := map[uuid.UUID][]bool{}
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				told := LookingAt(ctx)
				got[told.ID] = append(got[told.ID], told.Event)
				return nil, nil
			}
			pollWorkflow(t, c, 2, 2)
			w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1, looked_at=$1`, past.Add(-time.Second))
			pollWorkflow(t, c, 2, 2)
			if !slices.Equal(got[seen], []bool{false, false}) || !slices.Equal(got[pending], []bool{true, false}) {
				t.Fatalf("legacy Event flags: seen=%v, pending=%v", got[seen], got[pending])
			}
		})
	}
}

type w04bPolled struct{}

func (*w04bPolled) LoomEvent() string { return "Polled" }

func TestWorkflowW04BActingBackoff(t *testing.T) {
	for _, store := range w04bStores {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			c.reg.Events = []*EventDef{{Name: "Polled", New: func() any { return &w04bPolled{} }}}
			item := c.reg.Aggregates[0]
			item.NewState = func() AggregateState { return &retentionAggState{} }
			item.Commands = []*CommandDef{{
				Name: "Poll", New: func() Command { return &testPoll{} }, Emits: []string{"Polled"},
				Handle: func(context.Context, AggregateState, Command) ([]any, error) {
					return []any{&w04bPolled{}}, nil
				},
			}}
			ref := ChildRef{"Item", "ns", uuid.New()}
			cmd := &testPoll{CommandBase: CommandBase{AggregateID: ref.ID, Namespace: ref.Namespace}}
			var events []bool
			item.Look = func(ctx context.Context) ([]Command, error) {
				events = append(events, LookingAt(ctx).Event)
				return []Command{cmd}, nil
			}
			if err := c.Dispatch(t.Context(), cmd); err != nil {
				t.Fatal(err)
			}
			past, future := nowUTC().Add(-time.Hour), nowUTC().Add(time.Hour)
			for _, want := range []int{1, 2, 3, 1} {
				w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, ref.ID)
				pollWorkflow(t, c, 1, 1)
				d, ok := w04Due(t, c, ref)
				if !ok || d.Acting != want {
					t.Fatalf("acting=%d, want %d: %+v", d.Acting, want, d)
				}
				if want >= LoopActingFrom && !d.NextLook.Equal(d.Looked.Add(LoopActingBackoff(want))) {
					t.Fatalf("acting=%d, wrong backoff: %+v", want, d)
				}
				if want == 3 {
					// Outside input resets acting even when the last look's wall
					// time is ahead of the new event.
					w04Exec(t, c, `UPDATE loom_loop_due SET looked_at=$1 WHERE aggregate_id=$2`, future, ref.ID)
					if err := c.Dispatch(t.Context(), cmd); err != nil {
						t.Fatal(err)
					}
				}
			}
			if !slices.Equal(events, []bool{true, true, true, true}) {
				t.Fatalf("event input on acting turns: %v", events)
			}
		})
	}
}

func BenchmarkWorkflowW04BEventTurn(b *testing.B) {
	for _, store := range w04bStores {
		b.Run(store, func(b *testing.B) {
			c := workflowClient(b, store)
			id := uuid.New()
			past := nowUTC().Add(-time.Hour)
			calls := 0
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				if !LookingAt(ctx).Event {
					b.Fatal("committed event missing from turn")
				}
				calls++
				return nil, nil
			}
			b.ReportAllocs()
			for version := 1; b.Loop(); version++ {
				w04bAppend(b, c, id, version)
				w04Exec(b, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, id)
				pollWorkflow(b, c, 1, 1)
			}
			if calls != b.N {
				b.Fatalf("completed %d of %d turns", calls, b.N)
			}
			b.ReportMetric(float64(calls)/b.Elapsed().Seconds(), "turns/s")
		})
	}
}
