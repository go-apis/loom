package e2e_test

import (
	"database/sql"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
)

// resourceTables are all that Migrate adds for held resources.
var resourceTables = []string{
	"loom_resource_bindings", "loom_resources", "loom_resource_instances", "loom_resource_owners",
	"loom_resource_endings", "loom_resource_cleanups", "loom_resource_audit", "loom_resource_archive",
}

// dropTables takes tables away beside the client.
func dropTables(t *testing.T, store e2e.ResourceStore, tables ...string) {
	t.Helper()
	exec := func(statement string) error { _, err := store.DB.Exec(t.Context(), statement); return err }
	if store.DB == nil {
		db, err := sql.Open("sqlite", "file:"+store.SQLitePath+"?_pragma=busy_timeout(5000)")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		exec = func(statement string) error { _, err := db.ExecContext(t.Context(), statement); return err }
	}
	for _, table := range tables {
		if err := exec("DROP TABLE " + table); err != nil {
			t.Fatal(err)
		}
	}
}

// undeclared makes the lease one of a service that declares no resources. Its
// configuration may still name the installation.
func (h *heldLease) undeclared() {
	h.extend = func(r *loom.Registry) { r.Aggregates[0].Resources = nil }
	h.config = func(cfg *loom.Config) { cfg.ResourceDrivers = nil }
}

func (h *heldLease) version(t *testing.T, c *loom.Client) uint64 {
	t.Helper()
	_, version, err := c.Load(t.Context(), "Lease", h.base.Namespace, h.base.AggregateID)
	if err != nil {
		t.Fatal(err)
	}
	return uint64(version)
}

// A build may serve before Migrate has run on its store. A deletion then
// works as it did, whether or not the service declares resources. Once there
// are tables they decide, and not what the registry declares.
func TestDeleteStreamBeforeTheResourceMigration(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// taken is a store without some tables, and with a lease in it.
		taken := func(t *testing.T, h *heldLease, missing ...string) *loom.Client {
			t.Helper()
			c := h.client(t, false)
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			dropTables(t, h.store, missing...)
			if err := c.Dispatch(t.Context(), &takeLease{h.base}); err != nil {
				t.Fatal(err)
			}
			return c
		}
		deletes := func(t *testing.T, h *heldLease, c *loom.Client) {
			t.Helper()
			preview, err := c.PreviewDeleteStream(t.Context(), h.base.Namespace, h.base.AggregateID)
			if err != nil || preview.Events != 1 {
				t.Fatalf("PreviewDeleteStream = %+v, %v", preview, err)
			}
			if v := h.version(t, c); v != 1 {
				t.Fatalf("version %d after the preview", v)
			}
			deleted, err := c.DeleteStream(t.Context(), h.base.Namespace, h.base.AggregateID)
			if err != nil || deleted.Events != 1 {
				t.Fatalf("DeleteStream = %+v, %v", deleted, err)
			}
			if v := h.version(t, c); v != 0 {
				t.Fatalf("version %d after the deletion", v)
			}
		}
		refuses := func(t *testing.T, h *heldLease, c *loom.Client, why string) {
			t.Helper()
			for what, remove := range map[string]func() (*loom.StreamDeletion, error){
				"PreviewDeleteStream": func() (*loom.StreamDeletion, error) {
					return c.PreviewDeleteStream(t.Context(), h.base.Namespace, h.base.AggregateID)
				},
				"DeleteStream": func() (*loom.StreamDeletion, error) {
					return c.DeleteStream(t.Context(), h.base.Namespace, h.base.AggregateID)
				},
			} {
				if _, err := remove(); err == nil || !strings.Contains(err.Error(), why) {
					t.Errorf("%s: %v, want %q", what, err, why)
				}
			}
			if v := h.version(t, c); v != 1 {
				t.Errorf("version %d after the refusals", v)
			}
		}

		t.Run("no resources declared", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			h.undeclared()
			deletes(t, h, taken(t, h, resourceTables...))
		})
		t.Run("resources declared", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			deletes(t, h, taken(t, h, resourceTables...))
		})
		t.Run("what else such a service can call", func(t *testing.T) {
			ctx := t.Context()
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			h.undeclared()
			h.retain = time.Hour
			c := taken(t, h, resourceTables...)
			if _, err := c.ArchiveEvents(ctx, "Lease"); err != nil {
				t.Errorf("ArchiveEvents: %v", err)
			}
			auth := loom.ResourceAuthority{InstallationID: heldInstallation, Actor: "operator", Reason: "test", Evidence: "record-1"}
			target := loom.ResourceTarget{ResourceOwner: h.owner("pod"), Incarnation: uuid.New(), Attempt: 1}
			// A read finds nothing. An operation is refused for the reason that
			// it always has, before it gets to the store.
			none := func(t *testing.T, empty bool, err error) {
				t.Helper()
				if err != nil || !empty {
					t.Errorf("empty=%v, %v", empty, err)
				}
			}
			refused := func(t *testing.T, err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), "declares no resources") {
					t.Errorf("%v, want a refusal", err)
				}
			}
			calls := map[string]func(t *testing.T){
				"Resources": func(t *testing.T) {
					all, err := c.Resources(ctx, "Lease", h.base.Namespace, h.base.AggregateID)
					none(t, len(all) == 0, err)
				},
				"HeldResources": func(t *testing.T) { held, err := c.HeldResources(ctx, ""); none(t, len(held) == 0, err) },
				"ListResources": func(t *testing.T) {
					list, err := c.ListResources(ctx, loom.ResourceFilter{})
					none(t, list.Total == 0, err)
				},
				"ResourceBinding": func(t *testing.T) { _, bound, err := c.ResourceBinding(ctx); none(t, !bound, err) },
				"ResourceBarrier": func(t *testing.T) {
					barrier, err := c.ResourceBarrier(ctx, h.owner("pod"))
					none(t, barrier == loom.ResourceBarrier{}, err)
				},
				"ResourceControllerElsewhere": func(t *testing.T) { elsewhere, err := c.ResourceControllerElsewhere(); none(t, !elsewhere, err) },
				"InspectResourceInventory":    func(t *testing.T) { _, err := c.InspectResourceInventory(ctx); refused(t, err) },
				"BindResources":               func(t *testing.T) { _, err := c.BindResources(ctx, auth); refused(t, err) },
				"TrustResources":              func(t *testing.T) { _, err := c.TrustResources(ctx, auth); refused(t, err) },
				"ResetResourceTrust":          func(t *testing.T) { _, err := c.ResetResourceTrust(ctx, auth); refused(t, err) },
				"ReleaseResource":             func(t *testing.T) { _, err := c.ReleaseResource(ctx, target, "operator", "test"); refused(t, err) },
				"ReauthorizeResource":         func(t *testing.T) { _, err := c.ReauthorizeResource(ctx, h.owner("pod"), 1, auth); refused(t, err) },
				"SettleResourceGrant":         func(t *testing.T) { refused(t, c.SettleResourceGrant(ctx, h.owner("pod"), auth)) },
				"ResolveResource": func(t *testing.T) {
					refused(t, c.ResolveResource(ctx, loom.ResourceResolution{ResourceTarget: target}, auth))
				},
			}
			client := reflect.TypeFor[*loom.Client]()
			for i := range client.NumMethod() {
				if name := client.Method(i).Name; strings.Contains(name, "Resource") && calls[name] == nil {
					t.Errorf("Client.%s is not tried here", name)
				}
			}
			for name, call := range calls {
				t.Run(name, call)
			}
			h.start(t, c)
			if err := c.Dispatch(ctx, &takeLease{loom.CommandBase{Namespace: "ns", AggregateID: uuid.New()}}); err != nil {
				t.Errorf("Dispatch: %v", err)
			}
			if _, err := c.Reset(ctx); err != nil {
				t.Errorf("Reset: %v", err)
			}
		})
		t.Run("any other missing table is an error", func(t *testing.T) {
			for _, table := range []string{"loom_resource_instances", "loom_resource_endings", "loom_resource_archive"} {
				t.Run(table, func(t *testing.T) {
					h := newHeldLease(t, apart(t, store), time.Minute, false)
					h.undeclared()
					refuses(t, h, taken(t, h, table), table)
				})
			}
		})
		t.Run("a held attempt that the aggregate no longer declares", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			c, stop := h.open(t, true)
			h.until(t, "the pod to run", func() bool { return h.status(t, c, "pod", 1) == loom.ResourceRunning })
			stop()
			h.undeclared()
			later := h.client(t, false)
			refuses(t, h, later, "not released")
			if pod := h.pod(t, later); pod.Status != loom.ResourceRunning {
				t.Errorf("left %+v", pod)
			}
		})
	})
}
