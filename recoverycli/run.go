// Package recoverycli implements the application-bound check-recovery command.
package recoverycli

import (
	"context"
	"encoding/json"
	"flag"
	"io"

	"github.com/go-apis/loom"
)

// Run reads one private manifest from in and emits one redacted JSON report.
// Return its result from the operator binary as the process exit status.
func Run(ctx context.Context, cfg loom.Config, args []string, in io.Reader, out io.Writer) int {
	fs := flag.NewFlagSet("check-recovery", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	target := fs.String("isolated-restore", "", "absolute SQLite path or PostgreSQL database name")
	report := loom.RecoveryReport{Status: "invalid_request"}
	code := 2
	if err := fs.Parse(args); err == nil && fs.NArg() == 0 && *target != "" {
		dec := json.NewDecoder(in)
		dec.DisallowUnknownFields()
		var manifest loom.RecoveryManifest
		var trailing json.RawMessage
		if dec.Decode(&manifest) == nil && dec.Decode(&trailing) == io.EOF {
			report, err = loom.CheckRecovery(ctx, cfg, *target, manifest)
			switch {
			case err == nil:
				code = 0
			case report.Status != "invalid_request":
				code = 1
			}
		}
	}
	if json.NewEncoder(out).Encode(report) != nil {
		return 1
	}
	return code
}
