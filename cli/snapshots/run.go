// Package snapshots provides the application-bound backfill-snapshots command.
package snapshots

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/go-apis/loom"
)

// Run prints the plan of a snapshot backfill, or with -apply saves the
// snapshots. It emits one JSON line for each batch and one for the whole run,
// also when ctx ends first: its "next" is then what -after takes. Streams that
// got no snapshot are an error once the run is done.
func Run(ctx context.Context, client *loom.Client, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("backfill-snapshots", flag.ContinueOnError)
	fs.SetOutput(out)
	var o loom.SnapshotBackfillOptions
	fs.StringVar(&o.Namespace, "namespace", "", "exact namespace (default all)")
	fs.StringVar(&o.Aggregate, "aggregate", "", "aggregate with @snapshot (default all)")
	fs.BoolVar(&o.Apply, "apply", false, "save the snapshots (without it, only print the plan)")
	fs.BoolVar(&o.Rebuild, "rebuild", false, "take in current snapshots too, after a fold changed")
	fs.IntVar(&o.Batch, "batch", 100, "streams per batch (1-1000)")
	fs.TextVar(&o.After, "after", loom.SnapshotCursor{}, "go on behind `aggregate/id/namespace`, the \"next\" of an earlier run")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if client == nil || fs.NArg() != 0 || o.Batch <= 0 {
		return errors.New("backfill-snapshots requires an application client and valid named flags")
	}
	enc := json.NewEncoder(out)
	var written error
	o.Progress = func(batch loom.SnapshotBackfill) error {
		written = enc.Encode(batch)
		return written
	}
	report, err := client.BackfillSnapshots(ctx, o)
	if written != nil {
		return written
	}
	if err != nil && len(report.Aggregates) == 0 {
		return err // refused before it began
	}
	if err := errors.Join(err, enc.Encode(report)); err != nil {
		return err
	}
	failed := 0
	for _, a := range report.Aggregates {
		failed += a.Failed
	}
	if failed > 0 {
		return fmt.Errorf("backfill-snapshots: %d streams got no snapshot, see their reason", failed)
	}
	return nil
}
