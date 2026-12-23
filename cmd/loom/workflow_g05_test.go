package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
)

type g05CLICommand struct{ loom.CommandBase }

func (*g05CLICommand) LoomCommand() string { return "RecordAction" }

type g05CLIState struct{}

func (*g05CLIState) Fold(string, any) error { return nil }

// Exercise the CLI opening a file-backed SQLite store read-only while the
// embedded runtime owns the writer. Backend-neutral replay uses both stores
// in the root package.
func TestWorkflowG05SQLiteReadOnlyCLIViews(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	path := loomtest.SQLitePath(t)
	id := uuid.New()
	item := &loom.AggregateDef{
		Name:     "Item",
		NewState: func() loom.AggregateState { return &g05CLIState{} },
		Commands: []*loom.CommandDef{{
			Name: "RecordAction",
			Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) {
				return nil, nil
			},
		}},
	}
	plan := loom.OperationPlan{
		ID: "candidate-a", Version: loom.OperationPlanVersion, InputDigest: "fixture-digest",
		PolicyRevision: "p17", Policy: json.RawMessage(`{"internal":"private-policy"}`), Deadline: time.Now().UTC().Add(time.Hour),
		Groups: []loom.OperationGroup{{
			ID: "build", Heading: "Build",
			Children: []loom.OperationChild{
				{ID: "compile", Heading: "Compile", Requirement: loom.OperationRequired},
				{ID: "compat", Heading: "Compatibility", Requirement: loom.OperationRequired},
			},
		}},
	}
	item.Look = func(ctx context.Context) ([]loom.Command, error) {
		if err := loom.FreezeOperationPlan(ctx, plan); err != nil {
			return nil, err
		}
		turn, err := loom.AdvanceOperation(ctx, plan.ID, loom.OperationAdvance{
			Dispatch: loom.OperationDispatch{MaxConcurrent: 2, MaxAttempts: 1, Owner: "build-ops"},
		}, func(loom.OperationAction) (loom.Command, error) {
			return &g05CLICommand{loom.CommandBase{Namespace: "north", AggregateID: id}}, nil
		})
		if err == nil && turn.Run.Joined {
			loom.LookDone(ctx)
		}
		return nil, err
	}
	c, err := loom.New(loom.Config{
		Registry:   &loom.Registry{Service: "workflow", Aggregates: []*loom.AggregateDef{item}},
		Generation: -1, SQLitePath: path, Logger: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look)
		VALUES ('workflow','Item','north',$1,$2)`, id, time.Now().Add(-time.Minute).UnixMicro()); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(ctx, time.Second); err != nil {
		t.Fatal(err)
	}
	ref := loom.ChildRef{Aggregate: "Item", Namespace: "north", ID: id}
	g05AwaitView(t, ctx, c, ref, plan.ID, false)

	run := func(ns string, flags ...string) (string, error) {
		var out bytes.Buffer
		args := []string{"inspect", "--service", "workflow", "--namespace", ns, "--aggregate", "Item", "--id", id.String(), "--sqlite", path}
		err := runWorkflow(ctx, append(args, flags...), &out)
		return out.String(), err
	}
	before, err := run("north", "--operation", plan.ID)
	if err != nil || !strings.Contains(before, "verdict=pending joined=false") || strings.Count(before, "required status=running") != 2 {
		t.Fatalf("before finishes: %s err=%v", before, err)
	}
	ok, err := c.FinishOperationChildWithEvidence(ctx, ref, plan.ID, "compile", 1,
		loom.OperationFinish{Result: json.RawMessage(`{"private":"private-result"}`)}, []string{"artifact:compile-report"})
	if err != nil || !ok {
		t.Fatalf("compile finish: accepted=%t err=%v", ok, err)
	}
	ok, err = c.FinishOperationChildWithEvidence(ctx, ref, plan.ID, "compat", 1,
		loom.OperationFinish{SkipReason: "missing fixture"}, []string{"artifact:fixture-report"})
	if err != nil || !ok {
		t.Fatalf("compatibility finish: accepted=%t err=%v", ok, err)
	}
	g05AwaitView(t, ctx, c, ref, plan.ID, true)
	after, err := run("north", "--operation", plan.ID, "--format", "summary")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := run("north", "--operation", plan.ID, "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var nested struct {
		loom.OperationView
		ObservedAt time.Time `json:"observed_at"`
	}
	if err := json.Unmarshal([]byte(raw), &nested); err != nil {
		t.Fatal(err)
	}
	if nested.ID != plan.ID || len(nested.Groups) != 1 || len(nested.Groups[0].Children) != 2 ||
		nested.Verdict != loom.OperationBlocked || !nested.Joined || nested.ObservedAt.IsZero() {
		t.Fatalf("nested view: %+v", nested)
	}
	var rendered strings.Builder
	// A joined summary is identical when rendered from the CLI's nested data.
	writeWorkflowOperation(&rendered, nested.OperationView, nested.ObservedAt)
	if !strings.HasSuffix(after, rendered.String()) || !strings.Contains(after, `"Build" ("build") verdict=blocked settled=true`) ||
		!strings.Contains(after, `- [x] "Compile"`) || !strings.Contains(after, `- [ ] "Compatibility"`) ||
		!strings.Contains(after, `blocking reason="missing fixture"`) ||
		!strings.Contains(after, `evidence=["artifact:compile-report"]`) ||
		!nested.Groups[0].Children[1].Blocking || nested.Groups[0].Children[1].Reason != "missing fixture" ||
		strings.Contains(raw+before+after, "private-") {
		t.Fatalf("CLI views differ or expose raw payloads:\nsummary:\n%s\njson:\n%s", after, raw)
	}
	if out, err := run("south", "--operation", plan.ID); out != "" || !errors.Is(err, loom.ErrWorkflowInactive) {
		t.Fatalf("cross-namespace read: stdout=%q err=%v", out, err)
	}
	for _, flags := range [][]string{
		{"--operation", plan.ID, "--agent", "build"},
		{"--operation", plan.ID, "--format", "yaml"},
		{"--format", "json"},
	} {
		if out, err := run("north", flags...); out != "" || err == nil {
			t.Fatalf("invalid flags %q: stdout=%q err=%v", flags, out, err)
		}
	}
	t.Logf("before:\n%safter:\n%s", before, after)
}

func g05AwaitView(t *testing.T, ctx context.Context, c *loom.Client, ref loom.ChildRef, id string, joined bool) {
	t.Helper()
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	for {
		view, found, err := c.OperationView(ctx, ref, id)
		if err != nil {
			t.Fatal(err)
		}
		if found && view.Joined == joined {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for operation view joined=%t: %v", joined, ctx.Err())
		case <-poll.C:
		}
	}
}
