package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strconv"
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

func TestWorkflowG05ReadOnlyCLIViews(t *testing.T) {
	stores := []string{"sqlite", "postgres"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = []string{"sqlite"}
	}
	for _, store := range stores {
		t.Run(store, func(t *testing.T) { g05CLIViews(t, store) })
	}
}

func g05CLIViews(t *testing.T, store string) {
	ctx := t.Context()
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
	cfg := loom.Config{
		Registry:   &loom.Registry{Service: "workflow", Aggregates: []*loom.AggregateDef{item}},
		Generation: -1, Logger: slog.New(slog.DiscardHandler),
	}
	var connArgs []string
	var exec func(string, ...any) error
	dueAt := time.Now().Add(-time.Minute)
	var due any = dueAt
	if store == "postgres" {
		cfg.DB = loomtest.Postgres(t)
		conn := cfg.DB.Config().ConnConfig
		t.Setenv("PGDATABASE", conn.Database)
		t.Setenv("PGUSER", conn.User)
		t.Setenv("PGHOST", conn.Host)
		t.Setenv("PGPORT", strconv.Itoa(int(conn.Port)))
		t.Setenv("PGPASSWORD", conn.Password)
		connArgs = []string{"--postgres"}
		exec = func(q string, args ...any) error { _, err := cfg.DB.Exec(ctx, q, args...); return err }
	} else {
		cfg.SQLitePath = loomtest.SQLitePath(t)
		connArgs = []string{"--sqlite", cfg.SQLitePath}
		db, err := sql.Open("sqlite", cfg.SQLitePath)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		due = dueAt.UnixMicro()
		exec = func(q string, args ...any) error { _, err := db.ExecContext(ctx, q, args...); return err }
	}
	c, err := loom.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := exec(`INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look)
		VALUES ('workflow','Item','north',$1,$2)`, id, due); err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := c.Start(runCtx, time.Second); err != nil {
		t.Fatal(err)
	}
	ref := loom.ChildRef{Aggregate: "Item", Namespace: "north", ID: id}
	g05AwaitView(t, runCtx, c, ref, plan.ID, false)

	run := func(ns string, flags ...string) (string, error) {
		var out bytes.Buffer
		args := []string{"inspect", "--service", "workflow", "--namespace", ns, "--aggregate", "Item", "--id", id.String()}
		args = append(args, connArgs...)
		err := runWorkflow(runCtx, append(args, flags...), &out)
		return out.String(), err
	}
	before, err := run("north", "--operation", plan.ID)
	if err != nil || !strings.Contains(before, "verdict=pending joined=false") || strings.Count(before, "required status=running") != 2 {
		t.Fatalf("before finishes: %s err=%v", before, err)
	}
	paused, err := c.InterveneOperationChild(runCtx, ref, plan.ID, "compile", loom.OperationIntervention{
		Action: loom.OperationPauseChild, Actor: "synthetic-operator", Reason: "synthetic-review", ExpectedVersion: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	pausedSummary, err := run("north", "--operation", plan.ID)
	if err != nil || !strings.Contains(pausedSummary, "control=paused") || strings.Contains(pausedSummary, paused.Actor) {
		t.Fatalf("paused summary: %s err=%v", pausedSummary, err)
	}
	pausedJSON, err := run("north", "--operation", plan.ID, "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var pausedView loom.OperationView
	if err := json.Unmarshal([]byte(pausedJSON), &pausedView); err != nil || pausedView.Revision != paused.Version ||
		len(pausedView.Groups) != 1 || len(pausedView.Groups[0].Children) != 2 ||
		pausedView.Groups[0].Children[0].Control != loom.OperationChildPaused || strings.Contains(pausedJSON, paused.Actor) {
		t.Fatalf("paused JSON: %s err=%v", pausedJSON, err)
	}
	ok, err := c.FinishOperationChildWithEvidence(runCtx, ref, plan.ID, "compile", 1,
		loom.OperationFinish{Result: json.RawMessage(`{"private":"private-result"}`)}, []string{"artifact:compile-report"})
	if err != nil || !ok {
		t.Fatalf("compile finish: accepted=%t err=%v", ok, err)
	}
	ok, err = c.FinishOperationChildWithEvidence(runCtx, ref, plan.ID, "compat", 1,
		loom.OperationFinish{SkipReason: "missing fixture"}, []string{"artifact:fixture-report"})
	if err != nil || !ok {
		t.Fatalf("compatibility finish: accepted=%t err=%v", ok, err)
	}
	g05AwaitView(t, runCtx, c, ref, plan.ID, true)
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
		nested.Groups[0].Children[0].Control != "" ||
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
	t.Logf("before:\n%spaused:\n%safter:\n%s", before, pausedSummary, after)

	// Leave the committed outcome intact while making the snapshot newer
	// than its recorded history, as after an older writer takes over.
	if err := exec(`UPDATE loom_operation_runs SET revision=revision+2 WHERE aggregate_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if out, err := run("north", "--operation", plan.ID); out != "" || err == nil ||
		!strings.Contains(err.Error(), "operation history has a revision gap") ||
		!strings.Contains(err.Error(), "Client.Migrate") {
		t.Fatalf("rollback mismatch should give specific recovery guidance: stdout=%q err=%v", out, err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	recovered, err := run("north", "--operation", plan.ID)
	if err != nil || !strings.Contains(recovered, "verdict=blocked joined=true") ||
		!strings.Contains(recovered, "elapsed=unavailable history_complete=false") ||
		!strings.Contains(recovered, `blocking reason="missing fixture"`) {
		t.Fatalf("summary after re-upgrade: %s err=%v", recovered, err)
	}
	t.Logf("after migration following a writer rollback:\n%s", recovered)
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
