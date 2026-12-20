// Package replayverifycli provides the application-bound verify-replay command.
package replayverifycli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"

	"github.com/go-apis/loom"
)

// Run emits a single JSON sample page, or successive pages with -interval.
func Run(ctx context.Context, client *loom.Client, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("verify-replay", flag.ContinueOnError)
	fs.SetOutput(out)
	var o loom.ReplaySampleOptions
	fs.StringVar(&o.Namespace, "namespace", "", "exact namespace (required)")
	fs.StringVar(&o.Aggregate, "aggregate", "", "opted-in aggregate (required)")
	fs.IntVar(&o.Limit, "limit", 8, "streams per page (1-128)")
	fs.IntVar(&o.MaxEvents, "max-events", 10000, "events per replay")
	fs.Int64Var(&o.Cursor.After, "after", 0, "resume after this first sequence")
	fs.Int64Var(&o.Cursor.Through, "through", 0, "sampling round high-water mark")
	interval := fs.Duration("interval", 0, "delay between pages (zero for one page)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if client == nil || fs.NArg() != 0 || *interval < 0 || o.Limit <= 0 || o.MaxEvents <= 0 {
		return errors.New("verify-replay requires an application client and valid named flags")
	}
	enc := json.NewEncoder(out)
	if *interval > 0 {
		return client.WatchReplay(ctx, o, *interval, func(p loom.ReplaySample) error { return enc.Encode(p) })
	}
	page, err := client.VerifyReplaySample(ctx, o)
	if err != nil {
		return err
	}
	return enc.Encode(page)
}
