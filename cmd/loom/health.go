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
	"time"

	"github.com/go-apis/loom"
)

func runHealth(ctx context.Context, args []string, out io.Writer, client *http.Client) error {
	fs := flag.NewFlagSet("health", flag.ContinueOnError)
	endpoint := fs.String("url", "", "full URL of the running instance's health endpoint")
	asJSON := fs.Bool("json", false, "include storage history and runner checkpoints")
	if err := fs.Parse(args); err != nil {
		return err
	}
	u, err := url.Parse(*endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || fs.NArg() != 0 {
		return errors.New("usage: loom health --url HTTP(S)-URL [--json]")
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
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
		return fmt.Errorf("health endpoint returned HTTP %d", resp.StatusCode)
	}
	var d loom.HealthReport
	if err := json.NewDecoder(resp.Body).Decode(&d); err != nil {
		return err
	}
	if d.State != "ready" && d.State != "warning" && d.State != "unknown" {
		return errors.New("endpoint did not return a health report")
	}
	if *asJSON {
		return json.NewEncoder(out).Encode(d)
	}
	if _, err := fmt.Fprintf(out, "%s: %s\n", d.Service, d.State); err != nil {
		return err
	}
	for _, k := range d.Checks {
		if k.State != "failed" {
			continue
		}
		verdict := "still ready"
		if k.Required {
			verdict = "not ready"
		}
		if _, err := fmt.Fprintf(out, "%s check failed (%s): %s\n", k.Name, verdict, k.Error); err != nil {
			return err
		}
	}
	for _, e := range d.Estimates {
		name := e.Aggregate
		if name == "" {
			name = "service total"
		}
		current := "unknown"
		if e.Current != nil {
			current = fmt.Sprint(e.Current.LogicalBytes)
		}
		number := func(v *float64) string {
			if v == nil {
				return "unknown"
			}
			return fmt.Sprintf("%.2f", *v)
		}
		if _, err := fmt.Fprintf(out, "%s: %s estimated logical bytes, %s bytes/day, %s days to warning\n", name, current, number(e.BytesPerDay), number(e.DaysToWarning)); err != nil {
			return err
		}
	}
	for _, a := range d.Actions {
		if _, err := fmt.Fprintln(out, a); err != nil {
			return err
		}
	}
	return nil
}
