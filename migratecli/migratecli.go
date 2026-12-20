// Package migratecli runs deployment migration commands against a service's
// explicitly configured client or inspects a project or registry manifest.
package migratecli

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/migrationmode"
)

// Run handles the arguments following "migrate" in an application-bound
// deployment command. A nil client selects standalone read-only inspection.
// A bound client supplies both the registry and its database settings.
// Apply requires --confirm, refuses review findings, calls Migrate once,
// and verifies a fresh catalog snapshot.
func Run(ctx context.Context, client *loom.Client, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("migrate: choose status, plan, verify or apply")
	}
	action := args[0]
	if len(args) == 1 && (action == "-h" || action == "--help") {
		_, err := io.WriteString(out, "usage: migrate <status|plan|verify> (--dir PROJECT | --registry FILE) [--sqlite FILE [--sqlite-list-indexes]]\n       migrate <status|plan|verify> (bound client)\n       migrate apply --confirm (bound client)\n")
		return err
	}
	switch action {
	case "status", "plan", "verify":
		if client == nil {
			return inspect(ctx, args, out)
		}
		if len(args) != 1 {
			return errors.New("migrate: bound inspection takes no flags")
		}
	case "apply":
		if len(args) != 2 || args[1] != "--confirm" {
			return errors.New("migrate: apply requires --confirm")
		}
		if client == nil {
			return errors.New("migrate: apply requires a deployment command linked to the application's client (migratecli.Run)")
		}
	default:
		return errors.New("migrate: unknown command")
	}

	plan, err := client.MigrationPlan(ctx)
	if err != nil {
		return errors.New("migrate: catalog inspection failed")
	}
	if action != "apply" {
		return writeReport(out, action, plan)
	}
	if !canApply(plan) {
		return writeReport(out, "verify", plan)
	}
	if err := client.Migrate(migrationmode.PreserveExisting(ctx)); err != nil {
		if errors.Is(err, migrationmode.ErrRollupReplacement) {
			return migrationmode.ErrRollupReplacement
		}
		return errors.New("migrate: application migration failed; inspect again before retrying")
	}
	plan, err = client.MigrationPlan(ctx)
	if err != nil {
		return errors.New("migrate: post-apply catalog inspection failed")
	}
	return writeReport(out, "verify", plan)
}

// Only known additive findings authorize Migrate. A new planner action
// needs an explicit decision here before it can authorize a write.
func canApply(p loom.MigrationPlan) bool {
	if p.Service == "" || (p.Engine != "postgres" && p.Engine != "sqlite") || p.Changes == nil {
		return false
	}
	if len(p.Changes) == 0 {
		return p.Status == "current"
	}
	if p.Status != "pending" {
		return false
	}
	for _, c := range p.Changes {
		if c.Object == "" {
			return false
		}
		switch c.Action {
		case "create_table", "create_index", "add_column":
		default:
			return false
		}
	}
	return true
}

// writeReport writes the JSON for status, plan or verify after a successful
// inspection. Verify returns an error after writing a non-current report.
func writeReport(out io.Writer, action string, plan loom.MigrationPlan) error {
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	switch action {
	case "status":
		return enc.Encode(struct {
			Service     string   `json:"service"`
			Engine      string   `json:"engine"`
			Status      string   `json:"status"`
			Changes     int      `json:"changes"`
			Limitations []string `json:"limitations"`
		}{plan.Service, plan.Engine, plan.Status, len(plan.Changes), plan.Limitations})
	case "plan", "verify":
		if err := enc.Encode(plan); err != nil {
			return err
		}
		if action == "verify" && !(plan.Status == "current" && canApply(plan)) {
			return errors.New("migrate: catalog verification did not pass")
		}
		return nil
	default:
		return errors.New("migrate: unknown report")
	}
}
