package loom

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

type handoffState struct{}

func (*handoffState) Fold(string, any) error { return nil }

// Interrupt the real note write, whether standalone or in a transaction.
// Alternatively commit it but lose the acknowledgement to the runner.
type handoffStore struct {
	Storage
	loseAck, injected bool
	expireAfterWrite  uuid.UUID
	failLoad          bool
}

type handoffTx struct {
	Tx
	store     *handoffStore
	wroteNote bool
}

func (s *handoffStore) Query(ctx context.Context, q string, args ...any) (Rows, error) {
	if s.failLoad && strings.Contains(q, "FROM loom_events") {
		s.injected = true
		return nil, errors.New("child load failed")
	}
	return s.Storage.Query(ctx, q, args...)
}

func (s *handoffStore) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &handoffTx{Tx: tx, store: s}, nil
}

func isParentNote(q string) bool {
	return strings.Contains(q, "INSERT INTO loom_loop_due") && strings.Contains(q, "child_notes")
}

func (s *handoffStore) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	if isParentNote(q) && !s.loseAck {
		s.injected = true
		return nil, errors.New("parent write interrupted")
	}
	return s.Storage.Exec(ctx, q, args...)
}

func (tx *handoffTx) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	if isParentNote(q) {
		if id := tx.store.expireAfterWrite; id != uuid.Nil {
			tag, err := tx.Tx.Exec(ctx, q, args...)
			if err != nil {
				return nil, err
			}
			tx.store.injected = true
			_, err = tx.Tx.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, time.Now().Add(-time.Hour), id)
			return tag, err
		}
		if !tx.store.loseAck && !tx.store.failLoad {
			tx.store.injected = true
			return nil, errors.New("parent write interrupted")
		}
		tx.wroteNote = true
	}
	return tx.Tx.Exec(ctx, q, args...)
}

func (tx *handoffTx) Commit(ctx context.Context) error {
	if err := tx.Tx.Commit(ctx); err != nil {
		return err
	}
	if tx.wroteNote && tx.store.loseAck {
		tx.store.injected = true
		return errors.New("commit acknowledgement lost")
	}
	return nil
}

func TestWorkflowParentHandoff(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			ctx := t.Context()
			past := time.Now().UTC().Add(-time.Minute)
			pid := uuid.New()
			item := c.reg.Aggregates[0]
			item.NewState = func() AggregateState { return &handoffState{} }
			item.Parent = &ParentDef{Aggregate: "Group", ID: func(AggregateState) any { return pid }}
			item.Look = func(ctx context.Context) ([]Command, error) { LookDone(ctx); return nil, nil }
			var notes []ChildNote
			group := &AggregateDef{Name: "Group", Look: func(ctx context.Context) ([]Command, error) {
				notes = append(notes, LookingAt(ctx).ChildNotes...)
				LookDone(ctx)
				return nil, nil
			}}
			c.reg.Aggregates = append(c.reg.Aggregates, group)
			reset := func(t *testing.T) {
				t.Helper()
				notes = nil
				if _, err := c.db.Exec(ctx, `DELETE FROM loom_loop_due`); err != nil {
					t.Fatal(err)
				}
			}
			for _, mode := range []string{"rollback", "lost commit reply"} {
				t.Run(mode, func(t *testing.T) {
					reset(t)
					id := seedWorkflow(t, c, past)
					fault := &handoffStore{Storage: c.db, loseAck: mode == "lost commit reply"}
					c.db = fault
					pollWorkflow(t, c, 1, 1)
					c.db = fault.Storage
					if !fault.injected {
						t.Fatal("did not exercise the handoff fault")
					}
					_, child, err := c.LoopDue(ctx, "Item", "ns", id)
					if err != nil {
						t.Fatal(err)
					}
					_, parent, err := c.LoopDue(ctx, "Group", "ns", pid)
					if err != nil {
						t.Fatal(err)
					}
					if child == fault.loseAck || parent != fault.loseAck {
						t.Errorf("after interruption child=%t parent=%t", child, parent)
					}
					if child {
						// Advance past the retry or lease without waiting in real time.
						if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET next_look=$1,leased_until=$1 WHERE aggregate_id=$2`, past, id); err != nil {
							t.Fatal(err)
						}
						pollWorkflow(t, c, 1, 1)
					}
					for range 3 {
						if _, err := c.lookDue(ctx, 10); err != nil {
							t.Fatal(err)
						}
					}
					if len(notes) != 1 || notes[0].ID != id || notes[0].What != ChildDone {
						t.Fatalf("want one completion after recovery; got %v", notes)
					}
					t.Logf("after interruption child=%t parent=%t; delivered %d completion", child, parent, len(notes))
				})
			}
			t.Run("load failure while supervised", func(t *testing.T) {
				reset(t)
				id := seedWorkflow(t, c, past)
				if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET parent_type='Group', parent_id=$1,failures=1 WHERE aggregate_id=$2`, pid, id); err != nil {
					t.Fatal(err)
				}
				fault := &handoffStore{Storage: c.db, failLoad: true}
				c.db = fault
				pollWorkflow(t, c, 1, 1)
				c.db = fault.Storage
				if !fault.injected {
					t.Fatal("load did not fail")
				}
				pollWorkflow(t, c, 1, 1)
				if len(notes) != 1 || notes[0].ID != id || notes[0].What != ChildParked || !strings.Contains(notes[0].LastError, "child load failed") {
					t.Fatalf("parking: %v", notes)
				}
			})
			for _, outcome := range []string{ChildParked, ChildDone} {
				t.Run("lease expires during notification/"+outcome, func(t *testing.T) {
					reset(t)
					id := seedWorkflow(t, c, past)
					if outcome == ChildParked {
						original := item.Look
						defer func() { item.Look = original }()
						item.Look = func(context.Context) ([]Command, error) { return nil, errors.New("broken") }
						if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET failures=1 WHERE aggregate_id=$1`, id); err != nil {
							t.Fatal(err)
						}
					}
					fault := &handoffStore{Storage: c.db, expireAfterWrite: id}
					c.db = fault
					pollWorkflow(t, c, 1, 1)
					c.db = fault.Storage
					if !fault.injected {
						t.Fatal("did not expire after writing the note")
					}
					if _, ok, err := c.LoopDue(ctx, "Group", "ns", pid); ok || err != nil {
						t.Fatalf("expired look notified parent: %v, %v", ok, err)
					}
					if d, ok, err := c.LoopDue(ctx, "Item", "ns", id); !ok || err != nil || d.Parked {
						t.Fatalf("expired look settled child: %v %v", d, err)
					}
				})
			}
			t.Run("supervision removed", func(t *testing.T) {
				reset(t)
				id := seedWorkflow(t, c, past)
				pollWorkflow(t, c, 1, 1)
				saved := item.Parent
				item.Parent = nil
				defer func() { item.Parent = saved }()
				pollWorkflow(t, c, 1, 1)
				if len(notes) != 1 || notes[0].ID != id {
					t.Fatalf("queued note lost after schema change: %v", notes)
				}
				if _, ok, err := c.LoopDue(ctx, "Group", "ns", pid); ok || err != nil {
					t.Fatalf("cannot finish: %v %v", ok, err)
				}
			})
			if store == "sqlite" {
				for _, appendNew := range []bool{false, true} {
					name := "read"
					if appendNew {
						name = "append"
					}
					t.Run("old SQLite arrays/"+name, func(t *testing.T) {
						reset(t)
						prior := ChildNote{ChildRef: ChildRef{Aggregate: "Item", Namespace: "ns", ID: uuid.New()}, What: ChildParked, LastError: "literal ]["}
						raw, err := json.Marshal([]ChildNote{prior})
						if err != nil {
							t.Fatal(err)
						}
						if _, err := c.db.Exec(ctx, `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look,child_notes) VALUES ($1,'Group','ns',$2,$3,$4)`, c.reg.Service, pid, past, "[]"+string(raw)); err != nil {
							t.Fatal(err)
						}
						var id uuid.UUID
						if appendNew {
							id = seedWorkflow(t, c, past.Add(-time.Hour))
							pollWorkflow(t, c, 1, 1)
						}
						pollWorkflow(t, c, 1, 1)
						if len(notes) == 0 || notes[0] != prior || (appendNew && (len(notes) != 2 || notes[1].ID != id)) {
							t.Fatalf("legacy notes lost: %v", notes)
						}
					})
				}
			} else {
				t.Run("busy parent", func(t *testing.T) {
					reset(t)
					id := seedWorkflow(t, c, past)
					if _, err := c.db.Exec(ctx, `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look) VALUES ($1,'Group','ns',$2,$3)`, c.reg.Service, pid, time.Now().Add(time.Hour)); err != nil {
						t.Fatal(err)
					}
					tx, err := c.db.Begin(ctx)
					if err != nil {
						t.Fatal(err)
					}
					defer tx.Rollback(ctx)
					if _, err := tx.Exec(ctx, `SELECT 1 FROM loom_loop_due WHERE aggregate_id=$1 FOR UPDATE`, pid); err != nil {
						t.Fatal(err)
					}
					// A concurrent dispatch owns the parent before touching the child.
					bounded, cancel := context.WithTimeout(ctx, 2*time.Second)
					defer cancel()
					if n, err := c.lookDue(bounded, 1); err != nil || n != 1 {
						t.Fatalf("waiting on parent: %d %v", n, err)
					}
					if _, err := tx.Exec(ctx, `SELECT 1 FROM loom_loop_due WHERE aggregate_id=$1 FOR UPDATE NOWAIT`, id); err != nil {
						t.Fatal(err)
					}
					if err := tx.Commit(ctx); err != nil {
						t.Fatal(err)
					}
					if d, ok, err := c.LoopDue(ctx, "Item", "ns", id); !ok || err != nil || d.Failures != 0 {
						t.Fatalf("lock contention counted as failure: %v %v", d, err)
					}
					// Contention must not re-run commands every poll. Simulate the
					// retry delay passing without waiting for the wall clock.
					pollWorkflow(t, c, 1, 0)
					if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, past, id); err != nil {
						t.Fatal(err)
					}
					pollWorkflow(t, c, 1, 1)
					if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, pid); err != nil {
						t.Fatal(err)
					}
					pollWorkflow(t, c, 1, 1)
					if len(notes) != 1 || notes[0].ID != id {
						t.Fatalf("missing note after lock released: %v", notes)
					}
				})
			}
			t.Run("stale completion", func(t *testing.T) {
				reset(t)
				id := seedWorkflow(t, c, past)
				original := item.Look
				defer func() { item.Look = original }()
				item.Look = func(ctx context.Context) ([]Command, error) {
					if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, past, id); err != nil {
						t.Fatal(err)
					}
					LookDone(ctx)
					return nil, nil
				}
				pollWorkflow(t, c, 1, 1)
				if _, ok, err := c.LoopDue(ctx, "Group", "ns", pid); ok || err != nil {
					t.Fatalf("stale completion woke parent: %t, err=%v", ok, err)
				}
			})
			t.Run("parking", func(t *testing.T) {
				reset(t)
				id := seedWorkflow(t, c, past)
				original := item.Look
				defer func() { item.Look = original }()
				item.Look = func(context.Context) ([]Command, error) { return nil, errors.New("build unavailable") }
				if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET failures=1 WHERE aggregate_id=$1`, id); err != nil {
					t.Fatal(err)
				}
				fault := &handoffStore{Storage: c.db}
				c.db = fault
				pollWorkflow(t, c, 1, 1)
				c.db = fault.Storage
				d, ok, err := c.LoopDue(ctx, "Item", "ns", id)
				if !fault.injected || !ok || err != nil || d.Parked {
					t.Fatalf("parked without a notification: %v, err=%v", d, err)
				}
				if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET next_look=$1, leased_until=$1 WHERE aggregate_id=$2`, past, id); err != nil {
					t.Fatal(err)
				}
				pollWorkflow(t, c, 1, 1)
				pollWorkflow(t, c, 1, 1)
				if len(notes) != 1 || notes[0].ID != id || notes[0].What != ChildParked || notes[0].LastError != "build unavailable" {
					t.Fatalf("missing parked notification: %v", notes)
				}
			})
			for _, failParent := range []bool{false, true} {
				name := "child finishes during parent look"
				if failParent {
					name = "failed parent retries unread notes"
				}
				t.Run(name, func(t *testing.T) {
					reset(t)
					first := seedWorkflow(t, c, past)
					pollWorkflow(t, c, 1, 1)
					original := group.Look
					defer func() { group.Look = original }()
					var second uuid.UUID
					group.Look = func(ctx context.Context) ([]Command, error) {
						seen := LookingAt(ctx).ChildNotes
						if len(seen) != 1 || seen[0].ID != first || seen[0].What != ChildDone {
							t.Fatalf("first look got %v", seen)
						}
						// Finish another child after the parent's claim snapshot.
						second = seedWorkflow(t, c, past)
						pollWorkflow(t, c, 1, 1)
						LookDone(ctx)
						if failParent {
							return nil, errors.New("retry parent")
						}
						return nil, nil
					}
					pollWorkflow(t, c, 1, 1)
					group.Look = original
					if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, pid); err != nil {
						t.Fatal(err)
					}
					pollWorkflow(t, c, 1, 1)
					pollWorkflow(t, c, 1, 0)
					if failParent {
						if len(notes) != 2 || notes[0].ID != first || notes[1].ID != second {
							t.Fatalf("retry lost notes: %v", notes)
						}
					} else if len(notes) != 1 || notes[0].ID != second {
						t.Fatalf("want only the new note: %v", notes)
					}
				})
			}
			t.Run("siblings and expiry", func(t *testing.T) {
				reset(t)
				first := seedWorkflow(t, c, past.Add(-time.Hour))
				second := seedWorkflow(t, c, past)
				if err := c.Wait(ctx, "Item", "ns", first, Wait{Name: "build", Owner: "worker", Deadline: past}); err != nil {
					t.Fatal(err)
				}
				pollWorkflow(t, c, 2, 2)
				pollWorkflow(t, c, 1, 1)
				pollWorkflow(t, c, 1, 0)
				// PostgreSQL does not guarantee RETURNING order across siblings.
				if len(notes) == 3 && notes[0].ID == second {
					notes = []ChildNote{notes[1], notes[2], notes[0]}
				}
				if len(notes) != 3 || notes[0].ID != first || notes[0].What != ChildWaitExpired || notes[0].Wait != "build" || notes[1].ID != first || notes[1].What != ChildDone || notes[2].ID != second || notes[2].What != ChildDone {
					t.Fatalf("expected expiry and both completions, got %v", notes)
				}
			})
		})
	}
}
