package loom

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// resourceStoreSnapshot stands for a backup: restore puts every resource
// table back to what it held, including its counters. The audit loses what was
// written since, as every other table does.
func resourceStoreSnapshot(t *testing.T, c *Client) (restore func()) {
	t.Helper()
	for _, table := range resourceTables {
		execResource(t, c, "DROP TABLE IF EXISTS backup_"+table)
		execResource(t, c, "CREATE TABLE backup_"+table+" AS SELECT * FROM "+table)
	}
	return func() {
		t.Helper()
		for _, table := range resourceTables {
			if table == "loom_resource_audit" {
				// Its identity column takes no explicit value, and it only grows.
				execResource(t, c, "DELETE FROM "+table+" WHERE id NOT IN (SELECT id FROM backup_"+table+")")
				continue
			}
			execResource(t, c, "DELETE FROM "+table)
			execResource(t, c, "INSERT INTO "+table+" SELECT * FROM backup_"+table)
		}
	}
}

func TestResourceBinding(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		driver := &inventoryTestDriver{}
		cfg := resourceTestConfig(store, driver)
		cfg.ResourceHostID = "host-1"
		c := openResourceTest(t, cfg)
		if err := c.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		outcomes := func() (all []string) {
			t.Helper()
			rows, err := c.db.Query(ctx, `SELECT action, outcome FROM loom_resource_audit ORDER BY id`)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			for rows.Next() {
				var action, outcome string
				if err := rows.Scan(&action, &outcome); err != nil {
					t.Fatal(err)
				}
				all = append(all, action+" "+outcome)
			}
			return all
		}
		lastOutcome := func(want string) {
			t.Helper()
			if all := outcomes(); len(all) == 0 || all[len(all)-1] != want {
				t.Fatalf("audit %v, want last %q", all, want)
			}
		}
		binding := func() ResourceBinding {
			t.Helper()
			b, ok, err := c.ResourceBinding(ctx)
			if err != nil || !ok {
				t.Fatalf("binding ok=%v err=%v", ok, err)
			}
			return b
		}
		// refuses checks every gate before a launch or a deletion.
		held := resourceAttempt{instance: newResourceTestInstance(), name: "pod", attempt: 1, incarnation: uuid.New(), status: "requested", desired: "hold"}
		refuses := func(t *testing.T, c *Client, want error) {
			t.Helper()
			if _, err := tryOpenResource(t, c, newResourceTestInstance(), "pod", 0); !errors.Is(err, want) {
				t.Errorf("open: %v, want %v", err, want)
			}
			if _, ok, err := c.claimResourceAttempt(ctx, held, "worker", time.Minute); ok || !errors.Is(err, want) {
				t.Errorf("claim: ok=%v err=%v, want %v", ok, err, want)
			}
			orphan := ResourceHandle{Key: ResourceKey{Scope: c.resourceScope("fake"), Name: "loom-orphan"}, Ref: json.RawMessage(`1`)}
			if _, ok, err := c.claimResourceCleanup(ctx, orphan, "worker", time.Minute); ok || !errors.Is(err, want) {
				t.Errorf("cleanup: ok=%v err=%v, want %v", ok, err, want)
			}
		}
		start := func(c *Client) error {
			ctx, stop := context.WithCancel(ctx)
			defer stop()
			return startResourceTest(t, ctx, c, time.Hour)
		}

		t.Run("unprovisioned", func(t *testing.T) {
			refuses(t, c, errResourceUnbound)
			if err := start(openResourceTest(t, cfg)); !errors.Is(err, errResourceUnbound) {
				t.Fatalf("start: %v", err)
			}
			if _, err := c.TrustResources(ctx, resourceTestAuthority(c, uuid.New())); !errors.Is(err, errResourceUnbound) {
				t.Fatalf("trust: %v", err)
			}
			lastOutcome("trust refused_unbound")
			if _, err := c.ResetResourceTrust(ctx, resourceTestAuthority(c, uuid.New())); !errors.Is(err, errResourceUnbound) {
				t.Fatalf("reset: %v", err)
			}
			if _, ok, err := c.ResourceBinding(ctx); ok || err != nil {
				t.Fatalf("a refusal bound the store: ok=%v err=%v", ok, err)
			}
		})

		t.Run("explicit binding", func(t *testing.T) {
			for name, change := range map[string]func(*ResourceAuthority){
				"installation":    func(a *ResourceAuthority) { a.InstallationID = uuid.New() },
				"no installation": func(a *ResourceAuthority) { a.InstallationID = uuid.Nil },
				"host":            func(a *ResourceAuthority) { a.HostID = "host-2" },
			} {
				auth := resourceTestAuthority(c, uuid.Nil)
				change(&auth)
				if _, err := c.BindResources(ctx, auth); !errors.Is(err, errResourceConfirmation) {
					t.Errorf("%s: %v", name, err)
				}
				lastOutcome("bind refused_confirmation")
			}
			for name, change := range map[string]func(*ResourceAuthority){
				"actor":    func(a *ResourceAuthority) { a.Actor = " " },
				"reason":   func(a *ResourceAuthority) { a.Reason = "" },
				"evidence": func(a *ResourceAuthority) { a.Evidence = "" },
				"length":   func(a *ResourceAuthority) { a.Reason = strings.Repeat("x", 1025) },
				"marker":   func(a *ResourceAuthority) { a.Reason = "secret:sha256:00" },
			} {
				auth := resourceTestAuthority(c, uuid.Nil)
				change(&auth)
				if _, err := c.BindResources(ctx, auth); err == nil {
					t.Errorf("bound with bad %s", name)
				}
			}
			b, err := c.BindResources(ctx, resourceTestAuthority(c, uuid.Nil))
			if err != nil || b.Trusted || b.Incarnation == uuid.Nil || b.InstallationID != c.resourceInstallationID || b.HostID != "host-1" || b.BoundAt.IsZero() {
				t.Fatalf("bound %+v err=%v", b, err)
			}
			lastOutcome("bind applied")
			refuses(t, c, errResourceQuarantined)
			if err := start(openResourceTest(t, cfg)); err != nil {
				t.Fatalf("a quarantined store starts, holding nothing: %v", err)
			}
			if _, err := c.TrustResources(ctx, resourceTestAuthority(c, uuid.New())); !errors.Is(err, errResourceStale) {
				t.Fatalf("trust of another incarnation: %v", err)
			}
			if driver.lists != 0 {
				t.Fatalf("a refused operation contacted the driver %d times", driver.lists)
			}
			if _, err := c.TrustResources(ctx, resourceTestAuthority(c, b.Incarnation)); err != nil {
				t.Fatal(err)
			}
			if got := binding(); !got.Trusted || got.TrustedAt == nil || got.Incarnation != b.Incarnation {
				t.Fatalf("trusted %+v", got)
			}
			if again, err := c.BindResources(ctx, resourceTestAuthority(c, uuid.Nil)); err != nil || !again.Trusted || again.Incarnation != b.Incarnation {
				t.Fatalf("binding again changed it: %+v err=%v", again, err)
			}
			openResource(t, c, newResourceTestInstance(), "egress")
			execResource(t, c, `UPDATE loom_resources SET status='released'`)
		})

		t.Run("mismatched", func(t *testing.T) {
			for name, tc := range map[string]struct {
				change func(*Config)
				want   error
			}{
				"installation": {func(cfg *Config) { cfg.ResourceInstallationID = uuid.New() }, errResourceInstallationMismatch},
				"host":         {func(cfg *Config) { cfg.ResourceHostID = "host-2" }, errResourceHostMismatch},
				"no host":      {func(cfg *Config) { cfg.ResourceHostID = "" }, errResourceHostMismatch},
			} {
				t.Run(name, func(t *testing.T) {
					other := cfg
					tc.change(&other)
					o := openResourceTest(t, other)
					refuses(t, o, tc.want)
					if err := start(openResourceTest(t, other)); !errors.Is(err, tc.want) {
						t.Errorf("start: %v", err)
					}
					auth := resourceTestAuthority(o, binding().Incarnation)
					_, bind := o.BindResources(ctx, auth)
					_, reset := o.ResetResourceTrust(ctx, auth)
					_, trust := o.TrustResources(ctx, auth)
					if !errors.Is(bind, tc.want) || !errors.Is(reset, tc.want) || !errors.Is(trust, tc.want) {
						t.Errorf("bind %v, reset %v, trust %v", bind, reset, trust)
					}
				})
			}
			if !binding().Trusted {
				t.Fatal("a mismatched client changed the binding")
			}
		})

		t.Run("restore", func(t *testing.T) {
			running, lost, moved := newResourceTestInstance(), newResourceTestInstance(), newResourceTestInstance()
			old := openResource(t, c, running, "pod")
			pending := openResource(t, c, running, "egress")
			gone := openResource(t, c, lost, "pod")
			claimed, ok, err := c.claimResourceAttempt(ctx, old, "worker", time.Hour)
			if err != nil || !ok {
				t.Fatal(ok, err)
			}
			execResource(t, c, `UPDATE loom_resources SET status='running', handle='{"id":"lost"}' WHERE outside=$1`, gone.outside)
			first := openResource(t, c, moved, "pod")
			execResource(t, c, `UPDATE loom_resources SET desired='release', status='released' WHERE outside=$1`, first.outside)
			before := binding()
			restore := resourceStoreSnapshot(t, c)

			// After the backup: old started, and a second attempt followed a released one.
			newer := openResource(t, c, moved, "pod")
			if newer.attempt != 2 {
				t.Fatalf("newer %+v", newer)
			}
			restore()
			if all, err := c.resourceAttempts(ctx, c.db, running); err != nil || len(all) != 2 {
				t.Fatalf("restored %+v err=%v", all, err)
			}
			driver.handles = []ResourceHandle{resourceTestHandle(old, `{"id":"vm-1"}`), resourceTestHandle(newer, `{"id":"vm-2"}`)}

			reset, err := c.ResetResourceTrust(ctx, resourceTestAuthority(c, before.Incarnation))
			if err != nil || reset.Trusted || reset.TrustedAt != nil || reset.Incarnation == before.Incarnation || reset.InstallationID != before.InstallationID {
				t.Fatalf("reset %+v err=%v", reset, err)
			}
			lastOutcome("reset_trust applied")
			held = reloadResource(t, c, pending)
			refuses(t, c, errResourceQuarantined)
			if !held.uncertainStart {
				t.Error("a restored request may have been launched since; it is not marked uncertain")
			}
			if err := inResourceTx(t, c, func(tx Tx) error {
				if ok, err := c.saveResourceAttempt(ctx, tx, claimed, true); err != nil || ok {
					t.Errorf("a claim from before the reset wrote: ok=%v err=%v", ok, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := c.ResetResourceTrust(ctx, resourceTestAuthority(c, before.Incarnation)); !errors.Is(err, errResourceStale) {
				t.Fatalf("repeated reset: %v", err)
			}

			// The second attempt has no row. Without evidence nothing is adopted.
			auth := resourceTestAuthority(c, reset.Incarnation)
			report, err := c.TrustResources(ctx, auth)
			if !errors.Is(err, errResourceUnaccounted) || !slices.Equal(report.Unaccounted, []string{newer.outside}) || len(report.Adopted) != 0 {
				t.Fatalf("report %+v err=%v", report, err)
			}
			lastOutcome("trust refused_unaccounted")
			if got := reloadResource(t, c, old); got.ref != nil {
				t.Fatalf("a refused trust adopted %+v", got)
			}
			refuses(t, c, errResourceQuarantined)

			proof := ResourceOwnership{
				Driver: "fake", Aggregate: "Lease", Namespace: "ns", InstanceID: moved.id,
				Resource: "pod", Attempt: 2, Incarnation: before.Incarnation, Spec: newer.spec,
			}
			for name, change := range map[string]func(*ResourceOwnership){
				"attempt":     func(p *ResourceOwnership) { p.Attempt = 3 },
				"incarnation": func(p *ResourceOwnership) { p.Incarnation = reset.Incarnation },
				"namespace":   func(p *ResourceOwnership) { p.Namespace = "NS" },
				"spec":        func(p *ResourceOwnership) { p.Spec = json.RawMessage(`{"template":"other"}`) },
			} {
				wrong := proof
				change(&wrong)
				if _, err := c.TrustResources(ctx, auth, wrong); !errors.Is(err, errResourceUnaccounted) {
					t.Errorf("wrong %s: %v", name, err)
				}
			}
			report, err = c.TrustResources(ctx, auth, proof)
			if err != nil || !slices.Equal(report.Adopted, []string{old.outside, newer.outside}) {
				t.Fatalf("report %+v err=%v", report, err)
			}
			slices.Sort(report.Missing)
			missing := []string{pending.outside, gone.outside}
			slices.Sort(missing)
			if !slices.Equal(report.Missing, missing) {
				t.Fatalf("missing %v, want %v", report.Missing, missing)
			}

			// Adopted under the original keys, nothing re-keyed.
			for _, want := range []struct {
				a   resourceAttempt
				ref string
			}{{old, `{"id":"vm-1"}`}, {newer, `{"id":"vm-2"}`}} {
				got := reloadResource(t, c, want.a)
				if got.key("Lease") != want.a.key("Lease") || got.incarnation != before.Incarnation || got.status != "unknown" || got.uncertainStart ||
					verifyResourceInstance(resourceTestHandle(want.a, want.ref), ResourceHandle{Key: got.key("Lease"), Ref: got.ref}) != nil {
					t.Errorf("adopted %+v", got)
				}
			}
			// What the inventory lacks is neither dead nor free to start again.
			if got := reloadResource(t, c, gone); got.status != "running" || got.ref == nil {
				t.Errorf("missing instance %+v", got)
			}
			if got := reloadResource(t, c, pending); got.status != "requested" || !got.uncertainStart {
				t.Errorf("missing request %+v", got)
			}
			next := openResource(t, c, moved, "pod")
			if next.attempt != 3 || next.incarnation != reset.Incarnation || next.outside == newer.outside || next.seq != 3 {
				t.Fatalf("next attempt %+v", next)
			}
			// A counter restored to the same number still gives another identity.
			if again := openResource(t, c, lost, "pod"); again.attempt != 2 || again.outside == gone.outside {
				t.Fatalf("next attempt %+v", again)
			}
			execResource(t, c, `UPDATE loom_resources SET status='released'`)
			driver.handles = nil
		})

		t.Run("ambiguous work stays quarantined", func(t *testing.T) {
			in := newResourceTestInstance()
			a := openResource(t, c, in, "pod")
			execResource(t, c, `UPDATE loom_resources SET status='running', handle='{"id":"vm-3"}' WHERE outside=$1`, a.outside)
			reset, err := c.ResetResourceTrust(ctx, resourceTestAuthority(c, binding().Incarnation))
			if err != nil {
				t.Fatal(err)
			}
			auth := resourceTestAuthority(c, reset.Incarnation)
			mine := resourceTestHandle(a, `{"id":"vm-3"}`)
			respec := mine
			respec.Key.SpecDigest = "other"
			foreign := mine
			foreign.Key.Scope.InstallationID = uuid.NewString()
			for _, tc := range []struct {
				name     string
				handles  []ResourceHandle
				err      error
				evidence []ResourceOwnership
				want     error
			}{
				{name: "name reused by another instance", handles: []ResourceHandle{resourceTestHandle(a, `{"id":"vm-4"}`)}, want: errResourceUnaccounted},
				{name: "two instances of one name", handles: []ResourceHandle{mine, resourceTestHandle(a, `{"id":"vm-4"}`)}, want: errResourceUnaccounted},
				{name: "changed spec", handles: []ResourceHandle{respec}, want: errResourceUnaccounted},
				{name: "no immutable identity", handles: []ResourceHandle{resourceTestHandle(a, `null`)}, want: errResourceUnaccounted},
				{name: "foreign scope", handles: []ResourceHandle{foreign}, want: errResourceInventory},
				{name: "partial inventory", handles: []ResourceHandle{mine}, err: errors.New("backend secret text"), want: errResourceInventory},
				{name: "evidence of nothing listed", handles: []ResourceHandle{mine}, evidence: []ResourceOwnership{{
					Driver: "fake", Aggregate: "Lease", Namespace: "ns", InstanceID: in.id, Resource: "pod", Attempt: 9, Incarnation: uuid.New(), Spec: a.spec,
				}}, want: errResourceEvidence},
			} {
				driver.handles, driver.err = tc.handles, tc.err
				_, err := c.TrustResources(ctx, auth, tc.evidence...)
				if !errors.Is(err, tc.want) || strings.Contains(err.Error(), "secret text") {
					t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
				}
				lastOutcome("trust " + resourceRefusal(tc.want))
				refuses(t, c, errResourceQuarantined)
			}
			driver.handles, driver.err = []ResourceHandle{mine}, nil

			// Work confirmed released, yet listed.
			execResource(t, c, `UPDATE loom_resources SET status='released' WHERE outside=$1`, a.outside)
			if _, err := c.TrustResources(ctx, auth); !errors.Is(err, errResourceUnaccounted) {
				t.Errorf("released and live: %v", err)
			}
			// Evidence for an owner whose authority was revoked.
			execResource(t, c, `DELETE FROM loom_resources WHERE outside=$1`, a.outside)
			if err := inResourceTx(t, c, func(tx Tx) error { _, err := c.barResource(ctx, tx, in, "pod"); return err }); err != nil {
				t.Fatal(err)
			}
			proof := ResourceOwnership{
				Driver: "fake", Aggregate: "Lease", Namespace: "ns", InstanceID: in.id,
				Resource: "pod", Attempt: a.attempt, Incarnation: a.incarnation, Spec: a.spec,
			}
			if _, err := c.TrustResources(ctx, auth, proof); !errors.Is(err, errResourceUnaccounted) {
				t.Errorf("revoked owner: %v", err)
			}
			if n := countResource(t, c, `SELECT count(*) FROM loom_resources WHERE outside=$1`, a.outside); n != 0 {
				t.Error("revoked work was recorded as held")
			}

			// Drivers are read outside any transaction: this writer would
			// wait for one. The reset it makes then refuses the stale trust.
			driver.handles = nil
			driver.onList = func() {
				driver.onList = nil
				ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				if _, err := c.ResetResourceTrust(ctx, auth); err != nil {
					t.Errorf("driver called inside a transaction: %v", err)
				}
			}
			if _, err := c.TrustResources(ctx, auth); !errors.Is(err, errResourceStale) {
				t.Errorf("trust across a reset: %v", err)
			}
			refuses(t, c, errResourceQuarantined)
			if _, err := c.TrustResources(ctx, resourceTestAuthority(c, binding().Incarnation)); err != nil {
				t.Fatal(err)
			}
			openResource(t, c, newResourceTestInstance(), "pod")
		})
	})
}
