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

type w04FaultStore struct {
	Storage
	match    func(string, []any) bool
	after    func(context.Context, Tx) error
	loseAck  bool
	injected bool
}

func (s *w04FaultStore) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &w04FaultTx{Tx: tx, store: s}, nil
}

type w04FaultTx struct {
	Tx
	store *w04FaultStore
	wrote bool
}

func (tx *w04FaultTx) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	tag, err := tx.Tx.Exec(ctx, q, args...)
	if err == nil && !tx.store.injected && tx.store.match(q, args) {
		tx.wrote = true
		if tx.store.after != nil {
			tx.store.injected = true
			return tag, tx.store.after(ctx, tx.Tx)
		}
		if !tx.store.loseAck {
			tx.store.injected = true
			return nil, errors.New("interrupted after write")
		}
	}
	return tag, err
}

func (tx *w04FaultTx) Commit(ctx context.Context) error {
	if err := tx.Tx.Commit(ctx); err != nil {
		return err
	}
	if tx.wrote && tx.store.loseAck {
		tx.store.injected = true
		return errors.New("lost commit acknowledgement")
	}
	return nil
}

func w04Exec(t testing.TB, c *Client, q string, args ...any) {
	t.Helper()
	if _, err := c.db.Exec(t.Context(), q, args...); err != nil {
		t.Fatal(err)
	}
}

func w04Due(t testing.TB, c *Client, ref ChildRef) (LoopDue, bool) {
	t.Helper()
	d, ok, err := c.LoopDue(t.Context(), ref.Aggregate, ref.Namespace, ref.ID)
	if err != nil {
		t.Fatal(err)
	}
	return d, ok
}

func w04Reopen(t *testing.T, c *Client) *Client {
	t.Helper()
	if s, ok := c.db.(*sqliteStorage); ok {
		if err := s.db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	again, err := New(Config{DB: c.pool, SQLitePath: c.sqlitePath, Registry: c.reg, Generation: -1, LoopFailureLimit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := again.db.(*sqliteStorage); ok {
		t.Cleanup(func() { s.db.Close() })
	}
	return again
}

func TestWorkflowW04RestartChildHandoff(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			modes := []string{"rollback", "lost ack", "normal", "keep parent", "expired", "failed callback"}
			// Only PostgreSQL permits holding a child row lock independently
			// of the parent's writer. SQLite serializes writer transactions.
			if store == "postgres" {
				modes = append(modes, "busy child")
			}
			for _, mode := range modes {
				t.Run(mode, func(t *testing.T) {
					c := workflowClient(t, store)
					past := time.Now().UTC().Add(-time.Hour)
					future := past.Add(2 * time.Hour)
					parent := ChildRef{"Group", "ns", uuid.New()}
					child := ChildRef{"Item", "ns", seedWorkflow(t, c, future)}
					foreign := ChildRef{"Item", "other", seedWorkflow(t, c, future)}
					keep := Wait{Name: "build", Owner: "worker", Deadline: future}
					raw, err := json.Marshal([]Wait{{Name: LoopParkedWait, Deadline: future}})
					if err != nil {
						t.Fatal(err)
					}
					w04Exec(t, c, `UPDATE loom_loop_due SET parked=true, failures=2,last_error='broken',waits=$1,parent_type='Group',parent_id=$2
						WHERE aggregate_id=$3 OR aggregate_id=$4`, raw, parent.ID, child.ID, foreign.ID)
					w04Exec(t, c, `UPDATE loom_loop_due SET namespace=$1 WHERE aggregate_id=$2`, foreign.Namespace, foreign.ID)
					notes, err := json.Marshal([]ChildNote{{ChildRef: child, What: ChildParked}})
					if err != nil {
						t.Fatal(err)
					}
					w04Exec(t, c, `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look,child_notes)
						VALUES ($1,$2,$3,$4,$5,$6)`, c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, past, notes)
					looks := 0
					var lock Tx
					if mode == "busy child" {
						var err error
						lock, err = c.db.Begin(t.Context())
						if err != nil {
							t.Fatal(err)
						}
						defer lock.Rollback(t.Context())
						if _, err := lock.Exec(t.Context(), `SELECT 1 FROM loom_loop_due WHERE aggregate_id=$1 FOR UPDATE`, child.ID); err != nil {
							t.Fatal(err)
						}
					}
					busy := lock != nil
					group := &AggregateDef{Name: "Group", Look: func(ctx context.Context) ([]Command, error) {
						looks++
						if got := LookingAt(ctx).ChildNotes; len(got) != 1 || got[0].ChildRef != child {
							t.Fatalf("lost restart intent in parent notes: %v", got)
						}
						// Update the child's waits after the parent has read them.
						if !busy {
							if err := c.Wait(ctx, child.Aggregate, child.Namespace, child.ID, keep); err != nil {
								return nil, err
							}
						}
						RestartChild(ctx, child)
						RestartChild(ctx, foreign)
						if mode != "keep parent" {
							LookDone(ctx)
						}
						if mode == "failed callback" && looks == 1 {
							return nil, errors.New("interrupted callback")
						}
						return nil, nil
					}}
					c.reg.Aggregates = []*AggregateDef{c.reg.Aggregates[0], group}
					fault := &w04FaultStore{Storage: c.db, loseAck: mode == "lost ack", match: func(q string, args []any) bool {
						if mode == "rollback" || mode == "expired" {
							return strings.Contains(q, "restarted_by =")
						}
						return strings.Contains(q, "DELETE FROM loom_loop_due") && len(args) > 3 && args[3] == parent.ID
					}}
					if mode == "expired" {
						fault.after = func(ctx context.Context, tx Tx) error {
							_, err := tx.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, past, parent.ID)
							return err
						}
					}
					if mode == "rollback" || mode == "lost ack" || mode == "expired" {
						c.db = fault
					}
					pollWorkflow(t, c, 1, 1)
					c.db = fault.Storage
					if busy {
						if err := lock.Commit(t.Context()); err != nil {
							t.Fatal(err)
						}
						busy = false
						if d, ok := w04Due(t, c, parent); !ok || d.Failures != 0 {
							t.Fatalf("busy child charged a parent failure: %+v", d)
						}
					}
					retry := mode == "rollback" || mode == "expired" || mode == "failed callback" || mode == "busy child"
					if retry {
						d, _ := w04Due(t, c, child)
						_, parentExists := w04Due(t, c, parent)
						if ((mode == "rollback" || mode == "expired") && !fault.injected) || !parentExists || !d.Parked || d.RestartedAt != nil {
							t.Fatalf("interrupted restart: injected=%v parent=%v child=%+v", fault.injected, parentExists, d)
						}
						c = w04Reopen(t, c)
						if mode == "busy child" {
							// The parent's short lease prevents immediate replay even
							// after a restart. Simulate passage of the retry interval.
							pollWorkflow(t, c, 1, 0)
							w04Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, past, parent.ID)
						} else {
							w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1, leased_until=NULL WHERE aggregate_id=$2`, past, parent.ID)
						}
						pollWorkflow(t, c, 1, 1)
					}
					if mode == "lost ack" && !fault.injected {
						t.Fatal("did not lose the parent commit acknowledgement")
					}
					if d, ok := w04Due(t, c, child); !ok || d.Parked || d.Failures != 0 || d.LastError != "" ||
						d.RestartedAt == nil || d.RestartedBy != "Group/"+parent.ID.String() || !sameWaits(d.Waits, []Wait{keep}) || d.NextLook.After(time.Now()) {
						t.Errorf("child restart did not commit with the parent: %+v", d)
					}
					if _, exists := w04Due(t, c, parent); exists != (mode == "keep parent") {
						t.Errorf("parent existence after settlement = %v", exists)
					}
					if d, _ := w04Due(t, c, foreign); !d.Parked || d.RestartedAt != nil {
						t.Errorf("cross-namespace restart: %+v", d)
					}
					wantLooks := 1
					if retry {
						wantLooks++
					}
					if looks != wantLooks {
						t.Errorf("parent looked %d times, want %d", looks, wantLooks)
					}
				})
			}
		})
	}
}

func TestWorkflowW04RestartFencesChild(t *testing.T) {
	for _, store := range []string{"postgres", "sqlite"} {
		t.Run(store, func(t *testing.T) {
			c := workflowClient(t, store)
			child := ChildRef{"Item", "ns", seedWorkflow(t, c, time.Now().Add(-time.Hour))}
			parent := ChildRef{"Group", "ns", uuid.New()}
			w04Exec(t, c, `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look)
				VALUES ($1,$2,$3,$4,$5)`, c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, time.Now().Add(time.Hour))
			w04Exec(t, c, `UPDATE loom_loop_due SET parent_type='Group',parent_id=$1 WHERE aggregate_id=$2`, parent.ID, child.ID)
			c.reg.Aggregates = append(c.reg.Aggregates, &AggregateDef{Name: "Group", Look: func(ctx context.Context) ([]Command, error) {
				RestartChild(ctx, child)
				LookDone(ctx)
				return nil, nil
			}})
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				if err := c.WakeLoop(ctx, parent.Aggregate, parent.Namespace, parent.ID); err != nil {
					return nil, err
				}
				pollWorkflow(t, c, 1, 1)
				LookDone(ctx)
				return nil, nil
			}
			pollWorkflow(t, c, 1, 1)
			if d, ok := w04Due(t, c, child); !ok || d.RestartedAt == nil {
				t.Fatalf("stale child turn overwrote parent restart: %+v", d)
			}
			c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { LookDone(ctx); return nil, nil }
			pollWorkflow(t, c, 1, 1)
			if d, ok := w04Due(t, c, child); ok {
				t.Fatalf("restarted child could not settle: %+v", d)
			}
		})
	}
}
