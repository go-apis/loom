// Package timetravelcli provides the time-travel command for applications
// linked with their generated registry.
package timetravelcli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"time"

	"github.com/go-apis/loom"
	"github.com/google/uuid"
)

// Run parses arguments following "time-travel" and prints one JSON result.
// client is an application-bound client for the service being inspected.
func Run(ctx context.Context, client *loom.Client, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("time-travel", flag.ContinueOnError)
	fs.SetOutput(out)
	var req loom.HistoryRequest
	fs.StringVar(&req.Namespace, "namespace", "", "exact namespace (required)")
	fs.StringVar(&req.Aggregate, "aggregate", "", "aggregate name")
	fs.StringVar(&req.Projection, "projection", "", "projection name")
	id := fs.String("id", "", "aggregate or entity UUID (required)")
	fs.Int64Var(&req.Sequence, "seq", -1, "inclusive global sequence or tie breaker (required)")
	fs.Func("at", "optional RFC3339 timestamp", func(s string) error {
		at, err := time.Parse(time.RFC3339Nano, s)
		if err == nil && at.IsZero() {
			return errors.New("zero timestamp is reserved")
		}
		req.At = at
		return err
	})
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 || client == nil {
		return errors.New("time-travel requires an application-bound client and named flags")
	}
	var err error
	req.ID, err = uuid.Parse(*id)
	if err != nil {
		return err
	}
	result, err := client.InspectHistory(ctx, req)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}
