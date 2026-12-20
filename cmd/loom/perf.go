package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/go-apis/loom"
)

// Read from the running instance, which owns the in-memory history.
func runPerf(ctx context.Context, args []string, out io.Writer, client *http.Client) error {
	fs := flag.NewFlagSet("perf", flag.ContinueOnError)
	endpoint := fs.String("url", "", "full URL of the running instance's Performance endpoint")
	window := fs.String("window", "15m", "5m, 15m or 1h")
	asJSON := fs.Bool("json", false, "print the Performance document including history")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || (*window != "5m" && *window != "15m" && *window != "1h") {
		return errors.New("usage: loom perf --url URL [--window 5m|15m|1h] [--json]")
	}
	u, err := url.Parse(*endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("--url requires an HTTP(S) Performance endpoint")
	}
	q := u.Query()
	q.Set("window", *window)
	u.RawQuery = q.Encode()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("Performance endpoint returned HTTP %d", resp.StatusCode)
	}
	var d loom.PerfDoc
	if err := json.NewDecoder(resp.Body).Decode(&d); err != nil {
		return err
	}
	if d.Aggregates == nil {
		return errors.New("endpoint did not return workload advice")
	}
	if *asJSON {
		return json.NewEncoder(out).Encode(d)
	}
	var buf strings.Builder
	fmt.Fprintf(&buf, "Window %ds · %s\n", d.Window, d.Now.Format(time.RFC3339))
	if !d.Sampled {
		fmt.Fprintln(&buf, "Store sample unavailable")
	}
	if len(d.Aggregates) == 0 {
		fmt.Fprintln(&buf, "No registered aggregates")
	}
	for _, a := range d.Aggregates {
		fmt.Fprintf(&buf, "%s: %d loads (%s mean), %d replays (%s mean), %d events folded; %s",
			a.Name, a.Loads, meanMS(a.LoadMS, a.Loads), a.Replays, meanMS(a.ReplayMS, a.Replays), a.Events, a.Reason)
		if a.SnapshotEvery != nil {
			fmt.Fprintf(&buf, " (@snapshot(%d))", *a.SnapshotEvery)
		}
		fmt.Fprintln(&buf)
	}
	for _, r := range d.Runners {
		eta := "unknown"
		if r.Catchup.Seconds != nil {
			eta = fmt.Sprintf("%.1fs", *r.Catchup.Seconds)
		}
		fmt.Fprintf(&buf, "%s: catch-up %s (%s, %d samples)\n", r.Runner, eta, r.Catchup.Confidence, r.Catchup.Samples)
	}
	for _, c := range []struct {
		name  string
		stats loom.ArchiveCacheStats
	}{{"aggregates", d.Caches.Aggregates}, {"entities", d.Caches.Entities}, {"archives", d.Caches.Archives}, {"disk", d.Caches.Disk}} {
		fmt.Fprintf(&buf, "%s cache: %d hits, %d misses, %d evictions\n", c.name, c.stats.Hits, c.stats.Misses, c.stats.Evictions)
	}
	_, err = io.WriteString(out, buf.String())
	return err
}

func meanMS(total float64, samples int64) string {
	if samples == 0 {
		return "no data"
	}
	return fmt.Sprintf("%.3fms", total/float64(samples))
}
