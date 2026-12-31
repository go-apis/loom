package workflow_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/cli/workflow"
	"github.com/go-apis/loom/internal/e2e"
)

type (
	item     struct{}
	noteItem struct{ loom.CommandBase }
	noted    struct{}
)

func (*item) Fold(string, any) error  { return nil }
func (*noteItem) LoomCommand() string { return "NoteItem" }
func (*noted) LoomEvent() string      { return "ItemNoted" }

// build is one release of a service whose loop Item and process notify are at
// version.
func build(t *testing.T, store e2e.ResourceStore, version int) *loom.Client {
	t.Helper()
	look := func(context.Context) ([]loom.Command, error) { return nil, nil }
	react := func(context.Context, *loom.Event) ([]loom.Command, error) { return nil, nil }
	def := &loom.AggregateDef{Name: "Item", NewState: func() loom.AggregateState { return &item{} }, Version: version,
		Look: look, Looks: map[int]loom.LookFunc{version: look},
		Commands: []*loom.CommandDef{{Name: "NoteItem", New: func() loom.Command { return &noteItem{} }, Emits: []string{"ItemNoted"},
			Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) { return []any{&noted{}}, nil }}}}
	if version == 2 {
		def.Migrations = []loom.LoopMigrationDef{{From: 1, To: 2, Migrate: look}}
	}
	c, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1, Registry: &loom.Registry{Service: "workflow",
		Events:     []*loom.EventDef{{Name: "ItemNoted", SchemaVersion: 1, New: func() any { return &noted{} }}},
		Aggregates: []*loom.AggregateDef{def},
		Processes:  []*loom.ReactorDef{{Name: "notify", From: loom.FromOrigin, Version: version, Events: []string{"ItemNoted"}, React: react}}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestWorkflowCommands(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		id := uuid.New()
		ref := loom.ChildRef{Aggregate: "Item", Namespace: "ns", ID: id}
		if err := build(t, store, 1).Dispatch(ctx, &noteItem{loom.CommandBase{Namespace: "ns", AggregateID: id}}); err != nil {
			t.Fatal(err)
		}
		c := build(t, store, 2)
		run := func(args ...string) (r loom.WorkflowMigrationResult, err error) {
			t.Helper()
			var out bytes.Buffer
			err = workflow.Run(ctx, c, args, &out)
			if out.Len() > 0 {
				if bad := json.Unmarshal(out.Bytes(), &r); bad != nil || strings.Count(out.String(), "\n") != 1 {
					t.Fatalf("printed %q: %v", &out, bad)
				}
			}
			return r, err
		}
		version := func() int {
			due, ok, err := c.LoopDue(ctx, "Item", "ns", id)
			if err != nil || !ok {
				t.Fatalf("ok=%t %v", ok, err)
			}
			return due.Version
		}
		migrate := []string{"migrate", "--namespace", "ns", "--aggregate", "Item", "--id", id.String(), "--to", "2", "--actor", "ada", "--reason", "upgrade"}

		dry, err := run(append(migrate, "-dry-run")...)
		if err != nil || !dry.DryRun || dry.Token == "" || dry.From != 1 || dry.To != 2 || dry.Before == nil || dry.After == nil || version() != 1 {
			t.Fatalf("dry run %+v, %v; at version %d", dry, err, version())
		}
		refused, err := run(append(migrate, "--token", "another")...)
		if !errors.Is(err, loom.ErrWorkflowChanged) || refused.Outcome != "refused" || refused.Error == "" || version() != 1 {
			t.Fatalf("another token: %+v, %v", refused, err)
		}
		done, err := run(append(migrate, "--token", dry.Token)...)
		if err != nil || done.Outcome != "done" || done.Actor != "ada" || done.Instance != ref || version() != 2 {
			t.Fatalf("migrated %+v, %v", done, err)
		}
		if all, err := c.WorkflowRecords(ctx, ref, 0, 10); err != nil || len(all) != 2 || all[0].Outcome != "refused" || all[1].Outcome != "done" {
			t.Errorf("records %+v, %v", all, err)
		}

		var db *sql.DB
		if store.Postgres() {
			db = stdlib.OpenDBFromPool(store.DB)
		} else if db, err = sql.Open("sqlite", "file:"+store.SQLitePath+"?_pragma=busy_timeout(5000)"); err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		logged, err := c.QueryLog(ctx, loom.LogQuery{Type: "ItemNoted", Ascending: true, Limit: 1})
		if err != nil || len(logged) != 1 {
			t.Fatalf("the log has %+v, %v", logged, err)
		}
		event, err := json.Marshal(loom.Envelope{Service: "workflow", Namespace: "ns", AggregateType: "Item", AggregateID: id.String(), Version: 1,
			GlobalSeq: logged[0].GlobalSeq, Type: "ItemNoted", SchemaVersion: 1, At: logged[0].At.Format(time.RFC3339Nano), Data: json.RawMessage(`{}`)})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('workflow','process:notify',$1,'broken',3)`, string(event)); err != nil {
			t.Fatal(err)
		}
		redrive := []string{"redrive", "--letter", "1", "--actor", "ada", "--reason", "upgrade", "--to"}
		if refused, err := run(append(redrive, "3")...); !errors.Is(err, loom.ErrWorkflowMigrationRefused) || refused.Outcome != "refused" {
			t.Fatalf("no such version: %+v, %v", refused, err)
		}
		if done, err := run(append(redrive, "2")...); err != nil || done.Outcome != "done" || done.Process != "notify" || done.From != 1 || done.To != 2 {
			t.Fatalf("redriven %+v, %v", done, err)
		}
		if left, err := c.DeadLetters(ctx, 0); err != nil || len(left) != 0 {
			t.Errorf("letters %+v, %v", left, err)
		}

		for _, bad := range [][]string{nil, {"inspect"}, {"migrate"}, migrate, {"redrive", "--to", "2", "--actor", "a", "--reason", "b"},
			append(migrate, "--dry-run", "positional"), {"migrate", "--no-such-flag"}} {
			if _, err := run(bad...); err == nil {
				t.Errorf("took %q", bad)
			}
		}
	})
}

func TestWorkflowNeedsTheApplication(t *testing.T) {
	var out bytes.Buffer
	if err := workflow.Run(t.Context(), nil, []string{"migrate", "--to", "2"}, &out); !errors.Is(err, workflow.ErrUnbound) {
		t.Errorf("answered %v", err)
	}
	if err := workflow.Run(t.Context(), nil, []string{"redrive", "--help"}, &out); err != nil || !strings.HasPrefix(out.String(), "usage: workflow migrate") {
		t.Errorf("usage %q, %v", &out, err)
	}
}
