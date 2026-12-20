package main

import (
	"bytes"
	"encoding/json"
	"github.com/go-apis/loom"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRoadmapHealthCLI(t *testing.T) {
	c, err := loom.New(loom.Config{Registry: &loom.Registry{Service: "cli"}, SQLitePath: filepath.Join(t.TempDir(), "health.db"), Generation: -1, StorageHealth: loom.StorageHealthConfig{Interval: time.Minute}})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: perfTransport{c.HTTPHandler()}}
	args := []string{"--url", "http://instance.test/health"}
	var b bytes.Buffer
	if err := runHealth(t.Context(), args, &b, client); err != nil || !strings.Contains(b.String(), "cli: ready") || !strings.Contains(b.String(), "0 estimated logical bytes, unknown bytes/day") {
		t.Fatal(err, b.String())
	}
	b.Reset()
	if err := runHealth(t.Context(), append(args, "--json"), &b, client); err != nil {
		t.Fatal(err)
	}
	var d loom.HealthReport
	if err := json.Unmarshal(b.Bytes(), &d); err != nil || len(d.History) != 1 || d.Estimates[0].Current.LogicalBytes != 0 {
		t.Fatal(err, b.String())
	}
	for _, bad := range [][]string{nil, {"--url", "file:///not-http"}, {"--url", "http://instance.test/missing"}, {"--url", "http://instance.test/stats"}, append(args, "extra")} {
		if runHealth(t.Context(), bad, &b, client) == nil {
			t.Fatal("accepted", bad)
		}
	}
}
