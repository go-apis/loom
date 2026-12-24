package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-apis/loom/cli/resources"
)

// The standalone command has no application client: it lists what a running
// service answers, and leaves everything else to the service's own binary.
func TestResourceCLI(t *testing.T) {
	const page = `{"service":"lease","total":1,"items":[{"name":"pod","attempt":3,"outside":"loom-pod-x","status":"unknown","error":"start_unresolved",
		"opened_at":"2026-01-02T03:04:05Z","scope":{"driver":"fake"},"aggregate":"Lease","namespace":"ns\nforged","claim_epoch":7,
		"next_action":"resolve","notes":[{"what":"unknown","at":"2026-01-02T03:04:05Z"}],"spec":"SENTINEL","handle":"SENTINEL"}]}`
	status, body, query := http.StatusOK, page, ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query = r.URL.RawQuery
		if r.Method != http.MethodGet {
			t.Errorf("a list sent %s", r.Method)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()
	run := func(args ...string) (string, error) {
		var out bytes.Buffer
		err := resources.Run(t.Context(), nil, args, &out)
		return out.String(), err
	}
	out, err := run("list", "--url", srv.URL, "--driver", "fake", "--status", "unknown", "--namespace", "ns", "--limit", "5")
	if err != nil || query != "driver=fake&limit=5&namespace=ns&status=unknown" {
		t.Fatalf("query %q, %v", query, err)
	}
	if !strings.Contains(out, `"pod" attempt=3 status="unknown" next="resolve" driver="fake" error="start_unresolved"`) || !strings.Contains(out, `namespace="ns\nforged"`) {
		t.Fatalf("listed\n%s", out)
	}
	for _, args := range [][]string{{"list", "--url", srv.URL}, {"list", "--json", "--url", srv.URL}} {
		if out, err := run(args...); err != nil || strings.Contains(out, "SENTINEL") {
			t.Errorf("%v\n%s", err, out)
		}
	}

	status, body = http.StatusInternalServerError, "SENTINEL"
	if _, err := run("list", "--url", srv.URL); err == nil || strings.Contains(err.Error(), "SENTINEL") || !strings.Contains(err.Error(), "HTTP 500") {
		t.Errorf("a failed endpoint: %v", err)
	}
	status = http.StatusOK
	for _, body = range []string{"SENTINEL", `{}`} {
		if _, err := run("list", "--url", srv.URL); err == nil || strings.Contains(err.Error(), "SENTINEL") {
			t.Errorf("answer %q: %v", body, err)
		}
	}
	srv.Close()
	for _, args := range [][]string{
		{"list", "--url", strings.Replace(srv.URL, "http://", "http://user:SENTINEL@", 1)},
		{"list", "--url", "SENTINEL"}, {"list", "--SENTINEL"}, {"list", "SENTINEL"}, {"SENTINEL"}, {}, {"list"},
		{"reconcile"}, {"release"}, {"resolve"}, {"reauthorize"},
	} {
		if out, err := run(args...); err == nil || out != "" || strings.Contains(err.Error(), "SENTINEL") {
			t.Errorf("%q: %v\n%s", args, err, out)
		}
	}
	if out, err := run("--help"); err != nil || !strings.Contains(out, "resources resolve TARGET") {
		t.Errorf("help: %v\n%s", err, out)
	}
	if out, err := run("release", "--help"); err != nil || !strings.Contains(out, "resources resolve TARGET") {
		t.Errorf("help: %v\n%s", err, out)
	}
	var usage strings.Builder
	writeUsage(&usage)
	if !strings.Contains(usage.String(), "loom resources list --url URL") {
		t.Error("loom's usage does not name the command")
	}
}
