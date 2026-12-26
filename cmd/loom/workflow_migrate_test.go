package main

import (
	"bytes"
	"context"
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/cli/workflow"
	"github.com/go-apis/loom/loomtest"
)

type (
	openState   struct{}
	openCommand struct{ loom.CommandBase }
	openEvent   struct{}
)

func (*openState) Fold(string, any) error { return nil }
func (*openCommand) LoomCommand() string  { return "NoteItem" }
func (*openEvent) LoomEvent() string      { return "ItemNoted" }

func TestWorkflowMigrateNeedsTheApplication(t *testing.T) {
	for _, action := range []string{"migrate", "redrive"} {
		if err := runWorkflow(t.Context(), []string{action, "--to", "2"}, new(bytes.Buffer)); !errors.Is(err, workflow.ErrUnbound) {
			t.Errorf("%s answered %v", action, err)
		}
		var out bytes.Buffer
		if err := runWorkflow(t.Context(), []string{action, "--help"}, &out); err != nil || !strings.Contains(out.String(), "operator binary") {
			t.Errorf("%s --help: %q, %v", action, &out, err)
		}
	}
}

// inspect --open prints the token that a migration takes, without the
// application's code.
func TestWorkflowInspectShowsWhatIsOpen(t *testing.T) {
	ctx, path := t.Context(), loomtest.SQLitePath(t)
	c, err := loom.New(loom.Config{SQLitePath: path, Generation: -1, Registry: &loom.Registry{Service: "workflow",
		Events: []*loom.EventDef{{Name: "ItemNoted", SchemaVersion: 1, New: func() any { return &openEvent{} }}},
		Aggregates: []*loom.AggregateDef{{Name: "Item", NewState: func() loom.AggregateState { return &openState{} },
			Look: func(context.Context) ([]loom.Command, error) { return nil, nil },
			Commands: []*loom.CommandDef{{Name: "NoteItem", New: func() loom.Command { return &openCommand{} }, Emits: []string{"ItemNoted"},
				Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) {
					return []any{&openEvent{}}, nil
				}}}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	if err := c.Dispatch(ctx, &openCommand{loom.CommandBase{Namespace: "ns", AggregateID: id}}); err != nil {
		t.Fatal(err)
	}
	args := []string{"inspect", "--service", "workflow", "--namespace", "ns", "--aggregate", "Item", "--id", id.String(), "--sqlite", path}
	var plain, out bytes.Buffer
	if err := runWorkflow(ctx, args, &plain); err != nil || strings.Contains(plain.String(), "token=") {
		t.Fatalf("without --open %q, %v", &plain, err)
	}
	if err := runWorkflow(ctx, append(args, "--open"), &out); err != nil {
		t.Fatal(err)
	}
	in, _, err := c.InspectWorkflow(ctx, loom.ChildRef{Aggregate: "Item", Namespace: "ns", ID: id})
	if err != nil || !regexp.MustCompile(`(?m)^version=1 token=`+in.Token+`$`).MatchString(out.String()) {
		t.Errorf("printed %q, want token %s (%v)", &out, in.Token, err)
	}
	if err := runWorkflow(ctx, append(args, "--open", "--agent", "a"), &out); err == nil {
		t.Error("took --open with --agent")
	}
}
