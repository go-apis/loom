package resources_test

import (
	"context"
	"database/sql"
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

// A driver that refuses its inventory must not hide what --reset-trust and
// reauthorize need from the only command that shows it.
func TestReconcileShowsTheBindingWithoutAnInventory(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := newService(t, store)
		type shown struct {
			Outcome, Incarnation string
			Bound, Trusted       *bool
		}
		// reconcile answers what is printed beside the refusal.
		reconcile := func(bound, trusted bool) string {
			t.Helper()
			out, err := s.run("reconcile")
			if err == nil || !strings.Contains(err.Error(), "refused_inventory") || !strings.Contains(err.Error(), `driver "fake"`) {
				t.Fatalf("not refused: %v\n%s", err, out)
			}
			var got shown
			if err := json.Unmarshal([]byte(out), &got); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			if got.Outcome != "refused_inventory" || got.Bound == nil || *got.Bound != bound || got.Trusted == nil || *got.Trusted != trusted {
				t.Fatalf("shows\n%s", out)
			}
			// Nothing was compared, and nothing may look as if it was.
			for _, field := range []string{"listed", "matched", "missing", "orphaned", "conflicting", s.installation.String()} {
				if strings.Contains(out, field) {
					t.Errorf("shows %q:\n%s", field, out)
				}
			}
			return got.Incarnation
		}
		s.driver.PartialInventory(true)
		if incarnation := reconcile(false, false); incarnation != "" {
			t.Fatalf("an unbound store has the incarnation %s", incarnation)
		}
		s.driver.PartialInventory(false)
		b := loomtest.TrustFreshResourceStore(t, s.client, s.installation, "host-1")
		s.driver.PartialInventory(true)
		before := s.audited()
		incarnation := reconcile(true, true)
		if incarnation != b.Incarnation.String() {
			t.Fatalf("shows the incarnation %q, want %s", incarnation, b.Incarnation)
		}
		if got := s.audited(); !slices.Equal(got, before) {
			t.Fatalf("a report decided %q", got[len(before):])
		}

		// Both commands work with what it printed, while the driver refuses.
		if err := s.client.Dispatch(t.Context(), &take{s.lease}); err != nil {
			t.Fatal(err)
		}
		if err := s.client.Start(t.Context(), 200*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		s.until("the pod to run", func() bool { r, _ := s.attempt(1); return r.Status == loom.ResourceRunning })
		pod, _ := s.attempt(1)
		owner := []string{"--aggregate", "Lease", "--namespace", "ns", "--id", pod.InstanceID, "--resource", "pod"}
		because := []string{"--actor", "operator", "--reason", "test"}
		s.must(nil, slices.Concat([]string{"release"}, owner, []string{"--incarnation", pod.Incarnation, "--attempt", "1", "--confirm", pod.Outside}, because)...)
		s.until("the release", func() bool { r, _ := s.attempt(1); return r.Status == loom.ResourceReleased })
		authority := slices.Concat([]string{"--installation", s.installation.String(), "--host", "host-1", "--evidence", "grant-1", "--binding-incarnation", incarnation}, because)
		s.must(nil, slices.Concat([]string{"reauthorize"}, owner, []string{"--generation", "1", "--confirm", pod.InstanceID + "/pod"}, authority)...)
		s.must(nil, slices.Concat([]string{"reconcile", "--reset-trust"}, authority)...)
		if again := reconcile(true, false); again == incarnation || again == "" {
			t.Fatalf("after the reset it shows %q", again)
		}
	})
}

// One driver's refusal hides neither what the others have nor that they were
// trusted.
func TestReconcileGoesByDriver(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		var other *loomtest.FakeDriver
		s := newService(t, store, func(cfg *loom.Config) {
			other = loomtest.NewFakeDriver(loomtest.FakeDriverConfig{
				Scope: loom.ResourceScope{InstallationID: cfg.ResourceInstallationID.String(), Service: "lease", Driver: "other"},
			})
			cfg.ResourceDrivers["other"] = other
		})
		b, err := s.client.BindResources(t.Context(), loom.ResourceAuthority{
			InstallationID: s.installation, HostID: "host-1", Actor: "operator", Reason: "test", Evidence: "record-1",
		})
		if err != nil {
			t.Fatal(err)
		}
		other.PartialInventory(true)
		refused := func(into any, args ...string) {
			t.Helper()
			out, err := s.run(args...)
			if err == nil || !strings.Contains(err.Error(), "refused_inventory") || !strings.Contains(err.Error(), `driver "other"`) {
				t.Fatalf("not refused: %v\n%s", err, out)
			}
			if err := json.Unmarshal([]byte(out), into); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
		}
		var trust struct {
			Outcome string
			Trusted bool
			Drivers []string `json:"trusted_drivers"`
		}
		refused(&trust, "reconcile", "--trust", "--installation", s.installation.String(), "--host", "host-1",
			"--binding-incarnation", b.Incarnation.String(), "--actor", "operator", "--reason", "test", "--evidence", "record-1")
		if trust.Outcome != "refused_inventory" || trust.Trusted || !slices.Equal(trust.Drivers, []string{"fake"}) {
			t.Fatalf("%+v", trust)
		}
		orphan, err := s.driver.PlantOrphan("pod")
		if err != nil {
			t.Fatal(err)
		}
		var shown struct {
			Outcome                        string
			Trusted                        bool
			Quarantined, Refused, Compared []string
			Orphaned                       []struct{ Outside string }
		}
		refused(&shown, "reconcile")
		if shown.Outcome != "refused_inventory" || shown.Trusted || !slices.Equal(shown.Quarantined, []string{"other"}) ||
			!slices.Equal(shown.Refused, []string{"other"}) || !slices.Equal(shown.Compared, []string{"fake"}) ||
			len(shown.Orphaned) != 1 || shown.Orphaned[0].Outside != orphan.Key.Name {
			t.Fatalf("%+v", shown)
		}
	})
}

// A backup from before the first binding, or none at all, is bound and not
// reset, and has forgotten just as much.
func TestBindNamesWhatTheStoreMayHaveForgotten(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := newService(t, store)
		id := uuid.NewString()
		owner := []string{"--aggregate", "Lease", "--namespace", "ns", "--id", id, "--resource", "pod", "--confirm", id + "/pod"}
		because := []string{"--actor", "operator", "--reason", "test"}
		authority := slices.Concat([]string{"--installation", s.installation.String(), "--host", "host-1", "--evidence", "grant-1"}, because)
		bind := slices.Concat([]string{"reconcile", "--bind"}, authority)
		var bound, reset struct{ Incarnation, Next string }
		s.must(&bound, bind...)
		for _, text := range []string{"before --trust", "before its first binding", "without any backup", "release", "settle-grant", "audit"} {
			if !strings.Contains(bound.Next, text) {
				t.Errorf("the binding does not name %q: %q", text, bound.Next)
			}
		}
		authority = append(authority, "--binding-incarnation", bound.Incarnation)
		s.must(nil, slices.Concat([]string{"release", "--incarnation", uuid.NewString(), "--attempt", "1"}, owner, because)...)
		s.must(nil, slices.Concat([]string{"settle-grant"}, owner, authority)...)
		s.must(nil, slices.Concat([]string{"reconcile", "--trust"}, authority)...)
		reauthorize := slices.Concat([]string{"reauthorize", "--generation", "1"}, owner, authority)
		s.refused("refused_grant", reauthorize...)

		// Bound and trusted already, there is nothing to do next.
		var again struct{ Next string }
		if s.must(&again, bind...); again.Next != "" {
			t.Errorf("binding again names %q", again.Next)
		}
		if s.must(&reset, slices.Concat([]string{"reconcile", "--reset-trust"}, authority)...); reset.Next != bound.Next {
			t.Errorf("the words differ:\n%s\n%s", reset.Next, bound.Next)
		}
	})
}

// --trust names the attempts that an adopted later one supersedes.
func TestTrustNamesWhatWasSuperseded(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := newService(t, store)
		b := loomtest.TrustFreshResourceStore(t, s.client, s.installation, "host-1")
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		if err := s.client.Start(ctx, 200*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if err := s.client.Dispatch(ctx, &take{s.lease}); err != nil {
			t.Fatal(err)
		}
		s.until("the pod to run", func() bool { r, _ := s.attempt(1); return r.Status == loom.ResourceRunning })
		first, _ := s.attempt(1)
		owner := []string{"--aggregate", "Lease", "--namespace", "ns", "--id", first.InstanceID, "--resource", "pod"}
		because := []string{"--actor", "operator", "--reason", "test"}
		authority := slices.Concat([]string{"--installation", s.installation.String(), "--host", "host-1", "--evidence", "grant-1", "--binding-incarnation", b.Incarnation.String()}, because)
		s.must(nil, slices.Concat([]string{"release"}, owner, []string{"--incarnation", first.Incarnation, "--attempt", "1", "--confirm", first.Outside}, because)...)
		s.until("the release", func() bool { r, _ := s.attempt(1); return r.Status == loom.ResourceReleased })
		s.must(nil, slices.Concat([]string{"reauthorize"}, owner, []string{"--generation", "1", "--confirm", first.InstanceID + "/pod"}, authority)...)
		s.until("the next pod to run", func() bool { r, _ := s.attempt(2); return r.Status == loom.ResourceRunning })
		second, _ := s.attempt(2)
		stop()
		time.Sleep(300 * time.Millisecond) // what is under way records its answer

		// As a backup from before the release of the first shows it.
		const back = `UPDATE loom_resources SET desired='hold', status='running' WHERE attempt=1`
		var err error
		if store.DB != nil {
			_, err = store.DB.Exec(t.Context(), back)
		} else {
			var db *sql.DB
			if db, err = sql.Open("sqlite", "file:"+store.SQLitePath+"?_pragma=busy_timeout(5000)"); err == nil {
				defer db.Close()
				_, err = db.ExecContext(t.Context(), back)
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		var reset struct{ Incarnation string }
		s.must(&reset, slices.Concat([]string{"reconcile", "--reset-trust"}, authority)...)
		var trusted struct{ Adopted, Missing, Superseded []string }
		s.must(&trusted, slices.Concat([]string{"reconcile", "--trust"}, replace(authority, "--binding-incarnation", reset.Incarnation))...)
		if !slices.Equal(trusted.Superseded, []string{first.Outside}) || !slices.Equal(trusted.Adopted, []string{second.Outside}) || len(trusted.Missing) != 0 {
			t.Fatalf("trusted %+v", trusted)
		}
	})
}
