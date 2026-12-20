package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-apis/loom"
)

type perfTransport struct{ handler http.Handler }

func (p perfTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	p.handler.ServeHTTP(w, r)
	return w.Result(), nil
}

func TestRoadmapAdviceCLI(t *testing.T) {
	c, err := loom.New(loom.Config{Registry: &loom.Registry{Service: "advice"}, SQLitePath: filepath.Join(t.TempDir(), "cli.db"), Generation: -1})
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: perfTransport{c.HTTPHandler()}}
	args := []string{"--url", "http://instance.test/perf", "--window", "5m"}
	var buf bytes.Buffer
	if err = runPerf(t.Context(), args, &buf, client); err != nil || !strings.Contains(buf.String(), "Window 300s") || !strings.Contains(buf.String(), "No registered aggregates") {
		t.Fatal(err, buf.String())
	}
	buf.Reset()
	if err = runPerf(t.Context(), append(args, "--json"), &buf, client); err != nil {
		t.Fatal(err)
	}
	var d loom.PerfDoc
	if err = json.Unmarshal(buf.Bytes(), &d); err != nil || d.Step != 10 || len(d.Buckets) != 30 || !d.Sampled {
		t.Fatal(err, d.Step)
	}
	for _, bad := range [][]string{nil, {"--url", "file:///tmp/db"}, {"--url", "http://instance.test/missing"}, append(args, "--window", "2h")} {
		if runPerf(t.Context(), bad, &buf, client) == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
}
