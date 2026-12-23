package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestWorkflowG04RepairMigration(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		w05Exec(t, c, `DROP TABLE IF EXISTS loom_operation_repairs`)
		plan, err := c.MigrationPlan(t.Context())
		if err != nil || !slices.ContainsFunc(plan.Changes, func(change MigrationChange) bool {
			return change.Object == "loom_operation_repairs" && change.Action == "create_table"
		}) {
			t.Fatalf("legacy store lacks a repair-journal migration: status=%s err=%v", plan.Status, err)
		}
		if !slices.ContainsFunc(plan.Changes, func(change MigrationChange) bool {
			return change.Object == "loom_operation_repairs_replacement" && change.Action == "create_index"
		}) {
			t.Fatalf("legacy store lacks replacement uniqueness: changes=%v", plan.Changes)
		}
		for range 2 {
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if plan, err := c.MigrationPlan(t.Context()); err != nil || plan.Status != "current" {
			t.Fatalf("repair-journal migration did not converge: %+v err=%v", plan, err)
		}
	})
}

func TestWorkflowG04FencedRepairAndReplacement(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		deadline := w08StoreTime(t, c).Add(time.Hour)
		a := g02Plan(2, deadline)
		alias := a
		alias.ID = "same-input"
		b := a
		b.ID, b.InputDigest = "B", "synthetic:changed"
		f1 := OperationFinding{"F1", "synthetic:one"}
		f2 := OperationFinding{"F2", "synthetic:two"}
		def := c.reg.Aggregates[0]
		settle := func(look func(context.Context) ([]Command, error)) {
			t.Helper()
			def.Look = look
			g01Due(t, c, ref)
			pollWorkflow(t, c, 1, 1)
		}
		for _, plan := range []OperationPlan{a, alias} {
			settle(func(ctx context.Context) ([]Command, error) { return nil, FreezeOperationPlan(ctx, plan) })
			g01Read(t, c, ref, plan.ID, true)
		}
		command := &g02JoinedCommand{CommandBase: CommandBase{Namespace: ref.Namespace, AggregateID: ref.ID}}
		wait := Wait{Name: "repair", Owner: "fixture", Deadline: deadline}
		record := func(ctx context.Context) ([]Command, error) {
			_, opening, err := RecordOperationRepair(ctx, a.ID, []OperationFinding{f1})
			if err != nil || !opening {
				return nil, err
			}
			return []Command{command}, WaitFor(ctx, wait)
		}
		faultTurn := func(look func(context.Context) ([]Command, error), loseReply bool) {
			t.Helper()
			fault := &w04FaultStore{Storage: c.db, loseAck: loseReply, match: func(q string, _ []any) bool {
				return strings.Contains(q, "INSERT INTO loom_operation_repairs")
			}}
			g02SetStorage(t, c, fault)
			settle(look)
			g02SetStorage(t, c, fault.Storage)
			if !fault.injected {
				t.Fatal("repair settlement fault was never reached")
			}
			c = g03Restart(t, c)
		}
		read := func(digest string, found bool, want ...OperationFinding) OperationRepair {
			t.Helper()
			got, ok, err := c.OperationRepair(t.Context(), ref, digest)
			if ok != found || err != nil || !slices.Equal(got.Findings, want) {
				t.Fatalf("repair=%+v found=%t err=%v, want findings=%v found=%t", got, ok, err, want, found)
			}
			return got
		}
		assertCommandsAndWait := func(n int, waiting bool) {
			t.Helper()
			_, commands := g02Actions(t, c, ref)
			due, _ := w04Due(t, c, ref)
			holding := slices.ContainsFunc(due.Waits, func(w Wait) bool {
				return w.Name == wait.Name && w.Owner == wait.Owner && w.Deadline.Equal(wait.Deadline)
			})
			if commands != n || holding != waiting {
				t.Fatalf("commands=%d waits=%+v, want %d and repair wait=%t", commands, due.Waits, n, waiting)
			}
		}
		settle(func(ctx context.Context) ([]Command, error) {
			cmds, err := record(ctx)
			if err == nil {
				// Expire the claim after it proposed the repair and the command.
				_, err = c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`,
					nowUTC().Add(-time.Minute), ref.ID)
			}
			return cmds, err
		})
		read(a.InputDigest, false)
		assertCommandsAndWait(0, false)

		faultTurn(record, false)
		read(a.InputDigest, false)
		assertCommandsAndWait(0, false)
		faultTurn(record, true)
		read(a.InputDigest, true, f1)
		settle(record)
		assertCommandsAndWait(1, true)
		other := ref
		other.Namespace = "elsewhere"
		if _, found, err := c.OperationRepair(t.Context(), other, a.InputDigest); found || err != nil {
			t.Fatalf("cross-namespace repair: found=%t err=%v", found, err)
		}

		var aliasErr, unchangedErr, conflictErr error
		settle(func(ctx context.Context) ([]Command, error) {
			_, _, aliasErr = RecordOperationRepair(ctx, alias.ID, []OperationFinding{f2})
			_, unchangedErr = StageOperationReplacement(ctx, a.ID, alias)
			_, _, conflictErr = RecordOperationRepair(ctx, a.ID, []OperationFinding{{f1.ID, f2.EvidenceRef}})
			return nil, nil
		})
		if !errors.Is(aliasErr, ErrOperationRepairConflict) || !errors.Is(unchangedErr, ErrUnchangedOperationInput) ||
			!errors.Is(conflictErr, ErrOperationRepairConflict) {
			t.Fatalf("alias=%v unchanged=%v conflict=%v", aliasErr, unchangedErr, conflictErr)
		}
		read(a.InputDigest, true, f1)
		replace := func(ctx context.Context) ([]Command, error) {
			changing, err := StageOperationReplacement(ctx, a.ID, b)
			if err != nil || !changing {
				return nil, err
			}
			StopWaiting(ctx, wait.Name)
			return []Command{command}, nil
		}
		faultTurn(replace, false)
		g01Read(t, c, ref, b.ID, false)
		if got := read(a.InputDigest, true, f1); got.ReplacementID != "" {
			t.Fatalf("rolled-back replacement leaked: %+v", got)
		}
		assertCommandsAndWait(1, true)
		faultTurn(replace, true)
		g01Read(t, c, ref, b.ID, true)
		settle(replace)
		assertCommandsAndWait(2, false)
		settle(func(ctx context.Context) ([]Command, error) {
			_, _, err := RecordOperationRepair(ctx, a.ID, []OperationFinding{f2, f1, f2})
			return nil, err
		})
		got := read(a.InputDigest, true, f1, f2)
		if got.ReplacementID != b.ID || got.ReplacementDigest != b.InputDigest {
			t.Fatalf("late append lost the replacement: %+v", got)
		}
		assertCommandsAndWait(2, false)
	})
}

func TestWorkflowG04ReplacementAndLateFindingInOneTurn(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		a := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
		b := a
		b.ID, b.InputDigest = "B", "synthetic:replacement"
		g04RepairInput(t, c, ref, a)

		late := OperationFinding{"late", "synthetic:late"}
		var stageErr, appendErr error
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			if _, stageErr = StageOperationReplacement(ctx, a.ID, b); stageErr != nil {
				return nil, stageErr
			}
			_, _, appendErr = RecordOperationRepair(ctx, a.ID, []OperationFinding{late})
			return nil, appendErr
		}
		g01Due(t, c, ref)
		pollWorkflow(t, c, 1, 1)
		if stageErr != nil || appendErr != nil {
			t.Fatalf("one turn could not record replacement and late finding: replace=%v finding=%v", stageErr, appendErr)
		}
		c = g03Restart(t, c)
		got, found, err := c.OperationRepair(t.Context(), ref, a.InputDigest)
		if err != nil || !found || got.ReplacementID != b.ID || !slices.Contains(got.Findings, late) {
			t.Fatalf("inbox acknowledgments lost progress: repair=%+v found=%t err=%v", got, found, err)
		}
		g01Read(t, c, ref, b.ID, true)
	})
}

func TestWorkflowG04ReplacementInputReserved(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := g02Client(t, store)
		ref := g02Seed(t, c)
		a := g02Plan(2, w08StoreTime(t, c).Add(time.Hour))
		b, prior := a, a
		b.ID, b.InputDigest = "B", "synthetic:replacement"
		prior.ID, prior.InputDigest = "prior", "synthetic:prior"
		g04RepairInput(t, c, ref, a)
		g04RepairInput(t, c, ref, prior)
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			_, err := StageOperationReplacement(ctx, a.ID, b)
			return nil, err
		}
		g01Due(t, c, ref)
		pollWorkflow(t, c, 1, 1)
		g01Read(t, c, ref, b.ID, true)
		c = g03Restart(t, c)

		alias := b
		alias.ID = "alias-of-B"
		var replaced bool
		var stageErr error
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			replaced, stageErr = StageOperationReplacement(ctx, prior.ID, alias)
			return nil, nil
		}
		g01Due(t, c, ref)
		pollWorkflow(t, c, 1, 1)
		if replaced || !errors.Is(stageErr, ErrOperationRepairConflict) {
			t.Fatalf("same replacement input reserved twice: replaced=%t err=%v", replaced, stageErr)
		}
		g01Read(t, c, ref, alias.ID, false)
	})
}

func g04RepairInput(t *testing.T, c *Client, ref ChildRef, plan OperationPlan) {
	t.Helper()
	c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) { return nil, FreezeOperationPlan(ctx, plan) }
	g01Due(t, c, ref)
	pollWorkflow(t, c, 1, 1)
	c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
		_, _, err := RecordOperationRepair(ctx, plan.ID, []OperationFinding{{"initial", "synthetic:initial"}})
		return nil, err
	}
	g01Due(t, c, ref)
	pollWorkflow(t, c, 1, 1)
	if _, found, err := c.OperationRepair(t.Context(), ref, plan.InputDigest); err != nil || !found {
		t.Fatalf("initial repair found=%t err=%v", found, err)
	}
}

func BenchmarkWorkflowG04RecordRepair(b *testing.B) {
	const findingsPerRepair = 8
	c := g02Client(b, "sqlite")
	plan := g02Plan(2, time.Now().Add(time.Hour))
	findings := make([]OperationFinding, findingsPerRepair)
	for i := range findings {
		findings[i] = OperationFinding{fmt.Sprintf("finding-%d", i), "synthetic:evidence"}
	}
	c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
		repair, opening, err := RecordOperationRepair(ctx, plan.ID, findings)
		if err == nil && (!opening || len(repair.Findings) != findingsPerRepair) {
			return nil, fmt.Errorf("unexpected repair: %+v opening=%t", repair, opening)
		}
		LookDone(ctx)
		return nil, err
	}
	raw, err := encodeOperationPlan(plan)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		ref := g02Seed(b, c)
		w05Exec(b, c, `INSERT INTO loom_operation_plans (service, aggregate_type, namespace, aggregate_id, operation_id, plan)
			VALUES ($1,$2,$3,$4,$5,$6)`, c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, plan.ID, raw)
		b.StartTimer()
		pollWorkflow(b, c, 1, 1)
		b.StopTimer()
		got, found, err := c.OperationRepair(b.Context(), ref, plan.InputDigest)
		if err != nil || !found || !slices.Equal(got.Findings, findings) {
			b.Fatalf("repair=%+v found=%t err=%v", got, found, err)
		}
		b.StartTimer()
	}
	b.ReportMetric(float64(b.N*findingsPerRepair)/b.Elapsed().Seconds(), "findings/s")
}
