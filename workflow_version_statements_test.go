package loom

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// countedStorage records every statement sent through it, on the store and on
// its transactions, except the wake-up of other instances: PostgreSQL's
// notifier merges those in the background, so how many it sends is chance.
type countedStorage struct {
	Storage
	mu   sync.Mutex
	sqls []string
}

func (s *countedStorage) sent(sql string) {
	if strings.Contains(sql, "pg_notify") {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sqls = append(s.sqls, strings.Join(strings.Fields(sql), " "))
}

func (s *countedStorage) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.sqls
	s.sqls = nil
	return out
}

func (s *countedStorage) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.sent(sql)
	return s.Storage.Query(ctx, sql, args...)
}

func (s *countedStorage) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.sent(sql)
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *countedStorage) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	s.sent(sql)
	return s.Storage.Exec(ctx, sql, args...)
}

func (s *countedStorage) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &countedTx{Tx: tx, s: s}, nil
}

type countedTx struct {
	Tx
	s *countedStorage
}

func (tx *countedTx) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	tx.s.sent(sql)
	return tx.Tx.Query(ctx, sql, args...)
}

func (tx *countedTx) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	tx.s.sent(sql)
	return tx.Tx.QueryRow(ctx, sql, args...)
}

func (tx *countedTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	tx.s.sent(sql)
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx *countedTx) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, rows pgx.CopyFromSource) (int64, error) {
	tx.s.sent("COPY " + table.Sanitize())
	return tx.Tx.CopyFrom(ctx, table, columns, rows)
}

func (tx *countedTx) Begin(ctx context.Context) (Tx, error) {
	inner, err := tx.Tx.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &countedTx{Tx: inner, s: tx.s}, nil
}

// undeclaredStatements is what each step sent at commit 0d8e2d4, the last one
// before the store recorded versions: this same test, run there, gave these
// numbers. A step may send fewer, and never more because of versions.
var undeclaredStatements = map[string]map[string]int{
	"sqlite": {
		"first dispatch": 5, "dispatch": 4, "dispatch to a new instance": 4,
		"look": 7, "look with a command and a wait": 11,
		"operation turn that freezes the plan": 20, "operation finish": 7, "operation turn": 21, "operation turn that joins": 20,
		"reaction with an effect": 6, "reaction": 3,
	},
	"postgres": {
		"first dispatch": 5, "dispatch": 4, "dispatch to a new instance": 4,
		"look": 5, "look with a command and a wait": 9,
		"operation turn that freezes the plan": 18, "operation finish": 7, "operation turn": 19, "operation turn that joins": 18,
		"reaction with an effect": 6, "reaction": 3,
	},
}

// TestWorkflowVersionUndeclaredAddsNoStatements: a service that declares no
// version pays no statement for them (ADR 0022).
func TestWorkflowVersionUndeclaredAddsNoStatements(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ctx := t.Context()
		counted := &countedStorage{Storage: c.db}
		g02SetStorage(t, c, counted)
		step := func(name string, run func()) {
			t.Helper()
			counted.take()
			run()
			sent := counted.take()
			if want, ok := undeclaredStatements[store][name]; !ok || len(sent) > want {
				t.Errorf("%s sent %d statements, and %d before versions were recorded:\n  %s", name, len(sent), want, strings.Join(sent, "\n  "))
			}
			for _, sql := range sent {
				for _, table := range []string{"loom_delivery_versions", "loom_operation_migrations", "loom_workflow_audit"} {
					if strings.Contains(sql, table) {
						t.Errorf("%s used %s: %s", name, table, sql)
					}
				}
			}
		}
		join := func(id uuid.UUID) {
			t.Helper()
			if err := c.Dispatch(ctx, &g02JoinedCommand{CommandBase{Namespace: "ns", AggregateID: id}}); err != nil {
				t.Fatal(err)
			}
		}
		item := c.reg.Aggregates[0]
		id := uuid.New()
		ref := ChildRef{Aggregate: "Item", Namespace: "ns", ID: id}
		due := func() {
			t.Helper()
			w04Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, nowUTC().Add(-time.Minute), id)
		}

		step("first dispatch", func() { join(id) })
		join(id) // the floor of the event type is known from here on
		step("dispatch", func() { join(id) })
		step("dispatch to a new instance", func() { join(uuid.New()) })
		w04Exec(t, c, `DELETE FROM loom_loop_due WHERE aggregate_id<>$1`, id)

		due()
		step("look", func() { pollWorkflow(t, c, 1, 1) })
		item.Look = func(ctx context.Context) ([]Command, error) {
			if err := WaitFor(ctx, Wait{Name: "answer", Owner: "operators", Deadline: nowUTC().Add(time.Hour)}); err != nil {
				return nil, err
			}
			return []Command{&g02JoinedCommand{CommandBase{Namespace: "ns", AggregateID: id}}}, nil
		}
		due()
		step("look with a command and a wait", func() { pollWorkflow(t, c, 1, 1) })

		plan := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
		opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 1, MaxAttempts: 2, Owner: "operations"}}
		item.Look = func(ctx context.Context) ([]Command, error) { return g02Look(ctx, plan, opts, nil) }
		due()
		step("operation turn that freezes the plan", func() { pollWorkflow(t, c, 1, 1) })
		step("operation finish", func() { g02Report(t, c, ref, "check-000", 1, g02Result, true, nil) })
		due()
		step("operation turn", func() { pollWorkflow(t, c, 1, 1) })
		g02Report(t, c, ref, "check-001", 1, g02Result, true, nil)
		due()
		step("operation turn that joins", func() { pollWorkflow(t, c, 1, 1) })
		if run := g02Read(t, c, ref); !run.Joined {
			t.Fatalf("the operation did not join: %+v", run)
		}

		reactions := 0
		p := w05Reaction(c, func(ctx context.Context, _ *Event) ([]Command, error) {
			reactions++
			_, err := Once(ctx, "submit", func(context.Context) (string, error) { return "done", nil })
			return nil, err
		})
		p.Events = []string{"OperationJoined"}
		react := w05Step(c, p)
		for { // all but the last, which is counted
			before := reactions
			if _, err := react(ctx); err != nil {
				t.Fatal(err)
			}
			if reactions == before {
				break
			}
		}
		join(id)
		before := reactions
		step("reaction with an effect", func() {
			if _, err := react(ctx); err != nil {
				t.Fatal(err)
			}
		})
		if reactions != before+1 {
			t.Fatalf("%d reactions, want 1", reactions-before)
		}
		p.Effects = slices.DeleteFunc(p.Effects, func(string) bool { return true })
		p.React = func(context.Context, *Event) ([]Command, error) { reactions++; return nil, nil }
		join(id)
		step("reaction", func() {
			if _, err := react(ctx); err != nil {
				t.Fatal(err)
			}
		})
		if reactions != before+2 {
			t.Fatal("the plain reaction did not run")
		}
	})
}
