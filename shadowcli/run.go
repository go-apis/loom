// Package shadowcli provides the application-bound shadow-projection command.
package shadowcli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"

	"github.com/go-apis/loom"
)

// Run evaluates one snapshot and writes its JSON report to out.
func Run(ctx context.Context, client *loom.Client, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("shadow-projection", flag.ContinueOnError)
	fs.SetOutput(out)
	var o loom.ShadowOptions
	fs.StringVar(&o.Namespace, "namespace", "", "exact namespace (required)")
	fs.StringVar(&o.Projection, "projection", "", "opted-in projection (required)")
	fs.IntVar(&o.SampleLimit, "sample-limit", 8, "maximum sample rows (1-128)")
	fs.IntVar(&o.MaxEvents, "max-events", 10000, "maximum subscribed events to replay")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if client == nil || fs.NArg() != 0 || o.SampleLimit <= 0 || o.MaxEvents <= 0 {
		return errors.New("shadow-projection requires an application client and valid named flags")
	}
	report, err := client.EvaluateShadow(ctx, o)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(report)
}
