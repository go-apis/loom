// Package workflow implements the operator's workflow commands that need the
// application's code: they move one workflow instance, or the delivery of one
// dead letter, to another version. Mount Run in the application's operator
// binary. It authorizes nobody: ship it only to trusted operators.
package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
)

const usage = `usage: workflow migrate --namespace NS --aggregate NAME --id UUID --to N --actor WHO --reason WHY (--dry-run [--token T] | --token T)
       workflow redrive --letter ID --to N --actor WHO --reason WHY

migrate moves one instance of a @loop to version N, with the migration that the build registers. Begin with
-dry-run: it runs the migration, prints the record with what is open before and after, and rolls all of it back.
Review that, and pass its "token" as --token. If the instance has changed since, it is refused.
"loom workflow inspect --open" prints the token too.
redrive runs a dead letter's delivery as version N of its process. It is refused while an effect is in doubt.

Each prints its record as one JSON line, also when it is refused, and then fails.
Both need the application's client, so they belong in its operator binary.
`

// ErrUnbound is the answer of a binary that is not the application's.
var ErrUnbound = errors.New("workflow: migrate and redrive need the application's code: mount cli/workflow in its operator binary")

// Run handles the arguments that follow "workflow". The client need not be
// started. A nil client only prints the usage.
func Run(ctx context.Context, client *loom.Client, args []string, out io.Writer) error {
	if len(args) == 0 || args[0] != "migrate" && args[0] != "redrive" {
		if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
			_, err := io.WriteString(out, usage)
			return err
		}
		return errors.New("workflow requires migrate or redrive. See workflow --help")
	}
	action := args[0]
	fs := flag.NewFlagSet("workflow "+action, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	to := fs.Int("to", 0, "target version")
	actor := fs.String("actor", "", "who asks for it")
	reason := fs.String("reason", "", "why")
	var ref loom.ChildRef
	var letter int64
	var token string
	var dry bool
	if action == "migrate" {
		fs.StringVar(&ref.Namespace, "namespace", "", "exact namespace")
		fs.StringVar(&ref.Aggregate, "aggregate", "", "exact aggregate")
		fs.TextVar(&ref.ID, "id", uuid.Nil, "aggregate ID")
		fs.StringVar(&token, "token", "", "token of the reviewed inspection")
		fs.BoolVar(&dry, "dry-run", false, "print the record and roll back")
	} else {
		fs.Int64Var(&letter, "letter", 0, "dead letter ID")
	}
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, err := io.WriteString(out, usage)
			return err
		}
		return fmt.Errorf("workflow %s: %w", action, err)
	}
	if client == nil {
		return ErrUnbound
	}
	if fs.NArg() != 0 || *to < 1 || *actor == "" || *reason == "" {
		return fmt.Errorf("workflow %s requires --to, --actor and --reason, and only named flags", action)
	}
	ctx = loom.WithMeta(ctx, loom.Metadata{Actor: *actor})
	var record any
	var err error
	if action == "migrate" {
		if ref.Namespace == "" || ref.Aggregate == "" || ref.ID == uuid.Nil || token == "" && !dry {
			return errors.New("workflow migrate requires --namespace, --aggregate and --id, and --token or --dry-run")
		}
		result, refused := client.MigrateWorkflow(ctx, ref, loom.WorkflowMigrationRequest{To: *to, Reason: *reason, Token: token, DryRun: dry})
		if result.Action != "" {
			record = result
		}
		err = refused
	} else {
		if letter < 1 {
			return errors.New("workflow redrive requires --letter ID")
		}
		result, refused := client.RedriveDeadLetterAs(ctx, letter, loom.WorkflowRedrive{To: *to, Reason: *reason})
		if result.Action != "" {
			record = result
		}
		err = refused
	}
	if record != nil {
		err = errors.Join(err, json.NewEncoder(out).Encode(record))
	}
	return err
}
