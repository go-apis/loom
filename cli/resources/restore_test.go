package resources_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/loomtest"
)

// The installation is what an operator confirms from a separate record, so
// nothing that anybody can list may give it away.
func TestTheEndpointOmitsTheInstallation(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := newService(t, store)
		ctx := t.Context()
		loomtest.TrustFreshResourceStore(t, s.client, s.installation, "host-1")
		if err := s.client.Start(ctx, 200*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if err := s.client.Dispatch(ctx, &take{s.lease}); err != nil {
			t.Fatal(err)
		}
		s.until("the pod to run", func() bool { r, _ := s.attempt(1); return r.Status == loom.ResourceRunning })

		srv := httptest.NewServer(s.client.HTTPHandler())
		defer srv.Close()
		resp, err := http.Get(srv.URL + "/resources")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		held, err := s.client.HeldResources(ctx, "")
		if err != nil || len(held) != 1 {
			t.Fatalf("held %+v, %v", held, err)
		}
		if held[0].Scope != (loom.ResourceScope{InstallationID: s.installation.String(), Service: "lease", Driver: "fake"}) {
			t.Fatalf("the Go field has %+v", held[0].Scope)
		}
		for name, out := range map[string]string{
			"GET /resources":   string(body),
			"list --json":      s.must(nil, "list", "--json"),
			"list one --json":  s.must(nil, "list", "--aggregate", "Lease", "--namespace", "ns", "--id", s.lease.AggregateID.String(), "--resource", "pod", "--json"),
			"list":             s.must(nil, "list"),
			"reconcile report": s.must(nil, "reconcile"),
		} {
			if strings.Contains(out, s.installation.String()) || strings.Contains(out, "installation") {
				t.Errorf("%s shows the installation:\n%s", name, out)
			}
			if !strings.HasPrefix(name, "GET") && !strings.HasSuffix(name, "--json") {
				continue
			}
			// What the guide's restore takes from it: all of the ownership
			// evidence but the spec, and what confirms a release.
			var list struct {
				Items []struct {
					Scope                                                    map[string]string
					Name, Aggregate, Namespace, Incarnation, Outside, Status string
					InstanceID                                               string `json:"instance_id"`
					OpenedAt                                                 string `json:"opened_at"`
					Attempt                                                  int
				}
			}
			if err := json.Unmarshal([]byte(out), &list); err != nil || len(list.Items) != 1 {
				t.Fatalf("%s: %v\n%s", name, err, out)
			}
			r, want := list.Items[0], held[0]
			if len(r.Scope) != 2 || r.Scope["driver"] != "fake" || r.Scope["service"] != "lease" || r.Name != "pod" || r.Aggregate != "Lease" ||
				r.Namespace != "ns" || r.InstanceID != want.InstanceID || r.Attempt != 1 || r.Incarnation != want.Incarnation ||
				r.Outside != want.Outside || r.Status != loom.ResourceRunning || r.OpenedAt == "" {
				t.Errorf("%s lacks something of %+v:\n%s", name, want, out)
			}
		}
	})
}

// The command does the step that a restore needs before --trust, on both
// stores, for a resource the store has never heard of.
func TestResourceCLIAfterARestore(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := newService(t, store)
		b := loomtest.TrustFreshResourceStore(t, s.client, s.installation, "host-1")
		id := uuid.NewString()
		owner := []string{"--aggregate", "Lease", "--namespace", "ns", "--id", id, "--resource", "pod"}
		because := []string{"--actor", "operator", "--reason", "test"}
		authority := slices.Concat([]string{"--installation", s.installation.String(), "--host", "host-1", "--evidence", "grant-1",
			"--binding-incarnation", b.Incarnation.String()}, because)
		release := slices.Concat([]string{"release"}, owner, []string{"--incarnation", b.Incarnation.String(), "--attempt", "3", "--confirm", id + "/pod"}, because)
		settle := slices.Concat([]string{"settle-grant"}, owner, []string{"--confirm", id + "/pod"}, authority)

		s.refused("refused_stale_target", release...) // a trusted store has every attempt
		s.refused("--reset-trust", slices.Concat([]string{"reconcile", "--trust"}, authority)...)
		var reset struct{ Incarnation, Next string }
		s.must(&reset, slices.Concat([]string{"reconcile", "--reset-trust"}, authority)...)
		for _, text := range []string{"before --trust", "release", "settle-grant", "audit"} {
			if !strings.Contains(reset.Next, text) {
				t.Errorf("the reset does not name %q: %q", text, reset.Next)
			}
		}
		authority = replace(authority, "--binding-incarnation", reset.Incarnation)
		settle = replace(settle, "--binding-incarnation", reset.Incarnation)

		before := s.audited()
		s.refused("Nothing was changed", replace(release, "--confirm", "loom-pod-x")...)
		s.refused("nothing was changed", replace(settle, "--confirm", id+"/egress")...)
		s.refused("requires --evidence", without(settle, "--evidence", 1)...)
		if got := s.audited(); !slices.Equal(got, before) {
			t.Fatalf("unconfirmed commands were decided: %q", got[len(before):])
		}
		s.must(nil, release...)
		s.must(nil, settle...)
		if out := s.must(nil, slices.Concat([]string{"list"}, owner)...); !strings.Contains(out, "barrier barred=true generation=1 last_attempt=0") {
			t.Fatalf("listed\n%s", out)
		}
		s.must(nil, slices.Concat([]string{"reconcile", "--trust"}, authority)...)
		reauthorize := slices.Concat([]string{"reauthorize"}, owner, []string{"--generation", "1", "--confirm", id + "/pod"}, authority)
		s.refused("refused_grant", reauthorize...)
		s.must(nil, replace(reauthorize, "--evidence", "grant-2")...)
	})
}
