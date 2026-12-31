package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/internal/postgres"
	sqlitedialect "github.com/go-apis/loom/internal/sqlite"
	"github.com/google/uuid"
)

// inventoryTestDriver lists what a test puts in it. A call to any method
// that acts on a resource panics: storage never contacts a backend.
type inventoryTestDriver struct {
	ResourceDriver
	local bool

	handles []ResourceHandle
	err     error
	mu      sync.Mutex // of lists: one under two keys is asked for both at once
	lists   int
	onList  func()
}

func (d *inventoryTestDriver) Local() bool                        { return d.local }
func (d *inventoryTestDriver) ValidateSpec(json.RawMessage) error { return nil }

func (d *inventoryTestDriver) List(context.Context, ResourceScope) ([]ResourceHandle, error) {
	d.mu.Lock()
	d.lists++
	d.mu.Unlock()
	if d.onList != nil {
		d.onList()
	}
	return d.handles, d.err
}

func resourceTestConfig(store e2e.ResourceStore, driver ResourceDriver) Config {
	return Config{
		Registry: &Registry{Service: "Lease", Aggregates: []*AggregateDef{{
			Name: "Lease", Resources: []ResourceDef{{Name: "pod", Driver: "fake"}, {Name: "egress", Driver: "fake"}},
		}}},
		DB: store.DB, SQLitePath: store.SQLitePath, Generation: -1,
		ResourceInstallationID: uuid.MustParse("6f0f3f0e-6f0a-4b57-9d5e-0a4f9c2f5b11"),
		ResourceDrivers:        map[string]ResourceDriver{"fake": driver},
	}
}

func openResourceTest(t testing.TB, cfg Config) *Client {
	t.Helper()
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := c.db.(*sqliteStorage); ok {
		t.Cleanup(func() { _ = s.db.Close() }) // a test may wrap c.db
	}
	return c
}

func resourceTestAuthority(c *Client, incarnation uuid.UUID) ResourceAuthority {
	return ResourceAuthority{
		InstallationID: c.resourceInstallationID, HostID: c.resourceHostID, Incarnation: incarnation,
		Actor: "operator", Reason: "test", Evidence: "record-1",
	}
}

// provisionResources migrates, binds and trusts a client's store.
func provisionResources(t testing.TB, c *Client) ResourceBinding {
	t.Helper()
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	b, err := c.BindResources(t.Context(), resourceTestAuthority(c, uuid.Nil))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.TrustResources(t.Context(), resourceTestAuthority(c, b.Incarnation)); err != nil {
		t.Fatal(err)
	}
	return b
}

func inResourceTx(t testing.TB, c *Client, f func(Tx) error) error {
	t.Helper()
	tx, err := c.db.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(t.Context()))
	if err := f(tx); err != nil {
		return err
	}
	return tx.Commit(t.Context())
}

func newResourceTestInstance() loopInstance { return loopInstance{"Lease", "ns", uuid.New()} }

// openResourceTestOn is openResourceTest with the controller's time, and its
// store's, on a simulated clock. The store is migrated.
func openResourceTestOn(clock *faultschedule.Clock) func(testing.TB, Config) *Client {
	return func(t testing.TB, cfg Config) *Client {
		t.Helper()
		c, err := newSimulatedClient(cfg, clock)
		if err != nil {
			t.Fatal(err)
		}
		if s, ok := c.db.(*workflowTestStorage).store.(*sqliteStorage); ok {
			t.Cleanup(func() { _ = s.db.Close() })
		}
		if err := c.Migrate(context.WithValue(t.Context(), workflowMigrationKey{}, true)); err != nil {
			t.Fatal(err)
		}
		return c
	}
}

func tryOpenResource(t testing.TB, c *Client, in loopInstance, name string, barrier int64) (a resourceAttempt, err error) {
	t.Helper()
	err = inResourceTx(t, c, func(tx Tx) (err error) {
		a, err = c.openResourceAttempt(t.Context(), tx, in, name, "fake", json.RawMessage(`{"template":"job"}`), barrier)
		return err
	})
	return a, err
}

func openResource(t testing.TB, c *Client, in loopInstance, name string) resourceAttempt {
	t.Helper()
	a, err := tryOpenResource(t, c, in, name, 0)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// vouchForResources has the store trust the drivers and no other, as
// TrustResources does, without asking any for its inventory.
func vouchForResources(t testing.TB, c *Client, drivers ...string) {
	t.Helper()
	b, ok, err := c.ResourceBinding(t.Context())
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	trust, err := json.Marshal(resourceTrust{Incarnation: b.Incarnation, Drivers: drivers})
	if err != nil {
		t.Fatal(err)
	}
	execResource(t, c, `UPDATE loom_resource_bindings SET trusted=$2, trusted_drivers=$3, revision=revision+1 WHERE service=$1`, c.reg.Service, true, string(trust))
}

// rebindResources is a trust reset, and trust of every driver of c after it,
// with no regard to what they have.
func rebindResources(t testing.TB, c *Client) {
	t.Helper()
	execResource(t, c, `UPDATE loom_resource_bindings SET incarnation=$2, revision=revision+1 WHERE service=$1`, c.reg.Service, uuid.New())
	vouchForResources(t, c, c.driverNames()...)
}

func execResource(t testing.TB, c *Client, sql string, args ...any) {
	t.Helper()
	if _, err := c.db.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func countResource(t testing.TB, c *Client, sql string, args ...any) (n int) {
	t.Helper()
	if err := c.db.QueryRow(t.Context(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func reloadResource(t testing.TB, c *Client, a resourceAttempt) resourceAttempt {
	t.Helper()
	got, err := c.resourceAttempt(t.Context(), c.db, a)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func resourceTestHandle(a resourceAttempt, ref string) ResourceHandle {
	return ResourceHandle{Key: a.key("Lease"), Ref: json.RawMessage(ref)}
}

var resourceTables = []string{
	"loom_resource_bindings", "loom_resources", "loom_resource_instances", "loom_resource_owners",
	"loom_resource_endings", "loom_resource_cleanups", "loom_resource_audit", "loom_resource_archive",
}

func TestResourceStore(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		c := openResourceTest(t, resourceTestConfig(store, &inventoryTestDriver{}))
		provisionResources(t, c)

		t.Run("round trip and migrate again", func(t *testing.T) {
			in := newResourceTestInstance()
			opened := openResource(t, c, in, "pod")
			if opened.attempt != 1 || opened.seq != 1 || opened.status != "requested" || opened.desired != "hold" ||
				opened.claimEpoch != 0 || opened.observationRev != 0 || opened.openedAt.IsZero() {
				t.Fatalf("opened %+v", opened)
			}
			a, ok, err := c.claimResourceAttempt(ctx, opened, "worker-1", time.Minute)
			if err != nil || !ok || a.claimEpoch != 1 || a.claimID == nil || a.claimedBy == nil || *a.claimedBy != "worker-1" || a.leaseUntil == nil {
				t.Fatalf("claimed %+v ok=%v err=%v", a, ok, err)
			}
			at := time.Date(2026, 12, 24, 1, 2, 3, 456789000, time.UTC)
			when := func(n int) *time.Time { v := at.Add(time.Duration(n) * time.Second); return &v }
			code := 137
			a.status, a.ref, a.last = ResourceExited, json.RawMessage(`{"id":"vm-1"}`), &ResourceStatus{State: ResourceExited, ExitCode: &code, Reason: ResourceReasonKilled}
			a.err, a.startTries, a.stopTries, a.uncertainStart = ResourceDriverError, 3, 2, true
			a.retryAt, a.firstStartAt, a.firstStopAt, a.observedAt, a.startedAt, a.endedAt = when(1), when(2), when(3), when(4), when(5), when(6)
			var note ResourceNote
			if err := inResourceTx(t, c, func(tx Tx) error {
				if ok, err := c.saveResourceAttempt(ctx, tx, a, false); err != nil || !ok {
					return fmt.Errorf("save: ok=%v err=%v", ok, err)
				}
				note, err = c.addResourceNote(ctx, tx, a, ResourceNote{What: ResourceExited, ExitCode: &code})
				return err
			}); err != nil {
				t.Fatal(err)
			}
			a.observationRev++
			a.notes = []ResourceNote{note}
			check := func(c *Client) {
				t.Helper()
				all, err := c.resourceAttempts(ctx, c.db, in)
				if err != nil || len(all) != 1 {
					t.Fatalf("attempts=%v err=%v", all, err)
				}
				got := all[0]
				if want, got := resourceTestJSON(t, a), resourceTestJSON(t, got); want != got {
					t.Fatalf("round trip changed the attempt\nwant %s\ngot  %s", want, got)
				}
				key, err := newResourceKey(c.resourceScope("fake"), got.incarnation, in.aggregate, in.namespace, in.id, "pod", 1, got.spec)
				if err != nil || key != got.key("Lease") {
					t.Fatalf("stored spec no longer derives the key: %v", err)
				}
			}
			check(c)
			for range 2 {
				if err := c.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if plan, err := c.MigrationPlan(ctx); err != nil || plan.Status != "current" {
				t.Fatalf("plan %+v err=%v", plan, err)
			}
			check(c)
			check(openResourceTest(t, resourceTestConfig(store, &inventoryTestDriver{})))
		})

		t.Run("contention", func(t *testing.T) {
			in := newResourceTestInstance()
			const each = 12
			var wg sync.WaitGroup
			var mu sync.Mutex
			var opened []resourceAttempt
			for i := range 2 * each {
				wg.Go(func() {
					a, err := tryOpenResource(t, c, in, []string{"pod", "egress"}[i%2], 0)
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					defer mu.Unlock()
					opened = append(opened, a)
				})
			}
			wg.Wait()
			stored, err := c.resourceAttempts(ctx, c.db, in)
			if err != nil || len(stored) != 2*each || len(opened) != 2*each {
				t.Fatalf("%d opened, %d stored, err=%v", len(opened), len(stored), err)
			}
			last := map[string]int{}
			outside := map[string]bool{}
			for i, a := range stored {
				// Sequence order is opening order, without gaps, and each
				// name's attempts rise along it.
				if a.seq != int64(i+1) || a.attempt != last[a.name]+1 {
					t.Fatalf("row %d: seq %d, %s attempt %d after %d", i, a.seq, a.name, a.attempt, last[a.name])
				}
				last[a.name], outside[a.outside] = a.attempt, true
			}
			if len(outside) != 2*each {
				t.Fatalf("%d distinct identities", len(outside))
			}
		})

		t.Run("rollback", func(t *testing.T) {
			in := newResourceTestInstance()
			first := openResource(t, c, in, "pod")
			failed := errors.New("command refused")
			if err := inResourceTx(t, c, func(tx Tx) error {
				if _, err := c.openResourceAttempt(ctx, tx, in, "pod", "fake", first.spec, 0); err != nil {
					return err
				}
				if _, err := c.addResourceNote(ctx, tx, first, ResourceNote{What: "released"}); err != nil {
					return err
				}
				if _, err := c.barResource(ctx, tx, in, "pod"); err != nil {
					return err
				}
				if _, err := c.beginResourceEnding(ctx, tx, in, time.Minute); err != nil {
					return err
				}
				return failed
			}); !errors.Is(err, failed) {
				t.Fatal(err)
			}
			all, err := c.resourceAttempts(ctx, c.db, in)
			if err != nil || len(all) != 1 || len(all[0].notes) != 0 {
				t.Fatalf("after rollback: %+v err=%v", all, err)
			}
			if second := openResource(t, c, in, "pod"); second.attempt != 2 || second.seq != 2 {
				t.Fatalf("rollback consumed a number: %+v", second)
			}
		})

		t.Run("no identity reuse", func(t *testing.T) {
			in := newResourceTestInstance()
			seen := map[string]bool{}
			for i := 1; i <= 3; i++ {
				a := openResource(t, c, in, "pod")
				if a.attempt != i || a.seq != int64(i) || seen[a.outside] {
					t.Fatalf("attempt %d after deletion: %+v", i, a)
				}
				seen[a.outside] = true
				// Retention or deletion of the row leaves the high-water mark.
				execResource(t, c, `DELETE FROM loom_resources WHERE outside=$1`, a.outside)
			}
			err := inResourceTx(t, c, func(tx Tx) error { return c.raiseResourceAttempt(ctx, tx, in, "pod", 1) })
			if a := openResource(t, c, in, "pod"); err != nil || a.attempt != 4 {
				t.Fatalf("mark moved down: %+v err=%v", a, err)
			}
		})

		t.Run("claims and observations", func(t *testing.T) {
			opened := openResource(t, c, newResourceTestInstance(), "pod")
			first, ok, err := c.claimResourceAttempt(ctx, opened, "worker-1", time.Minute)
			if err != nil || !ok {
				t.Fatal(ok, err)
			}
			if _, ok, err := c.claimResourceAttempt(ctx, first, "worker-2", time.Minute); err != nil || ok {
				t.Fatalf("claimed over a live lease: ok=%v err=%v", ok, err)
			}
			save := func(a resourceAttempt, settle bool) (ok bool) {
				t.Helper()
				if err := inResourceTx(t, c, func(tx Tx) (err error) {
					ok, err = c.saveResourceAttempt(ctx, tx, a, settle)
					return err
				}); err != nil {
					t.Fatal(err)
				}
				return ok
			}
			execResource(t, c, `UPDATE loom_resources SET lease_until=clock_timestamp() - 1 * interval '1 second' WHERE outside=$1`, first.outside)
			if save(first, true) {
				t.Fatal("an expired lease wrote its result")
			}
			if _, ok, err := c.claimResourceAttempt(ctx, opened, "worker-2", time.Minute); err != nil || ok {
				t.Fatalf("claimed from a stale read: ok=%v err=%v", ok, err)
			}
			second, ok, err := c.claimResourceAttempt(ctx, reloadResource(t, c, first), "worker-2", time.Minute)
			if err != nil || !ok || second.claimEpoch != 2 || *second.claimID == *first.claimID {
				t.Fatalf("takeover %+v ok=%v err=%v", second, ok, err)
			}
			if save(first, true) {
				t.Fatal("a superseded claim wrote its result")
			}
			execResource(t, c, `UPDATE loom_resources SET desired='release' WHERE outside=$1`, first.outside)
			if save(second, true) {
				t.Fatal("a result for a withdrawn hold was written")
			}
			second.desired = resourceRelease
			if !save(second, false) || save(second, true) {
				t.Fatal("the observation revision does not fence a repeated save")
			}
			second.observationRev++
			second.status = ResourceRunning
			if !save(second, true) {
				t.Fatal("current claim refused")
			}
			got := reloadResource(t, c, second)
			if got.claimID != nil || got.leaseUntil != nil || got.claimedBy != nil || got.claimEpoch != 2 || got.observationRev != 2 || got.desired != "release" || got.status != "running" {
				t.Fatalf("settled %+v", got)
			}
		})

		t.Run("note IDs", func(t *testing.T) {
			a := openResource(t, c, newResourceTestInstance(), "pod")
			var ids []string
			add := func() {
				t.Helper()
				if err := inResourceTx(t, c, func(tx Tx) error {
					n, err := c.addResourceNote(ctx, tx, a, ResourceNote{What: "unknown", Error: "secret backend text"})
					ids = append(ids, n.ID)
					return err
				}); err != nil {
					t.Fatal(err)
				}
			}
			add()
			add()
			told := slices.Clone(ids)
			add() // arrived while the look ran
			if err := inResourceTx(t, c, func(tx Tx) error { return c.ackResourceNotes(ctx, tx, a, told) }); err != nil {
				t.Fatal(err)
			}
			left := reloadResource(t, c, a).notes
			if len(left) != 1 || left[0].ID != ids[2] || slices.Contains(told, ids[2]) || left[0].Name != "pod" || left[0].Attempt != 1 || left[0].Error != ResourceDriverError || left[0].At.IsZero() {
				t.Fatalf("left %+v of %v", left, ids)
			}
		})

		t.Run("barrier generations", func(t *testing.T) {
			in := newResourceTestInstance()
			change := func(f func(Tx) (int64, error)) (generation int64, err error) {
				err = inResourceTx(t, c, func(tx Tx) (err error) { generation, err = f(tx); return err })
				return generation, err
			}
			set := func(tx Tx) (int64, error) { return c.barResource(ctx, tx, in, "pod") }
			clear := func(g int64) func(Tx) (int64, error) {
				return func(tx Tx) (int64, error) { return c.clearResourceBarrier(ctx, tx, in, "pod", g) }
			}
			if g, err := change(set); err != nil || g != 1 {
				t.Fatal(g, err)
			}
			if _, err := tryOpenResource(t, c, in, "pod", 1); !errors.Is(err, errResourceBarred) {
				t.Fatalf("barred hold: %v", err)
			}
			if g, err := change(set); err != nil || g != 2 {
				t.Fatal(g, err)
			}
			if _, err := change(clear(1)); !errors.Is(err, errResourceBarred) {
				t.Fatalf("stale reauthorization: %v", err)
			}
			if g, err := change(clear(2)); err != nil || g != 3 {
				t.Fatal(g, err)
			}
			if _, err := change(clear(3)); !errors.Is(err, errResourceBarred) {
				t.Fatalf("cleared twice: %v", err)
			}
			for _, stale := range []int64{0, 1, 2} {
				if _, err := tryOpenResource(t, c, in, "pod", stale); !errors.Is(err, errResourceBarred) {
					t.Fatalf("hold from generation %d: %v", stale, err)
				}
			}
			// The mark is durable: another client reads the same one.
			mark, err := openResourceTest(t, resourceTestConfig(store, &inventoryTestDriver{})).readResourceMark(ctx, c.db, in, "pod")
			if err != nil || mark != (resourceMark{generation: 3}) {
				t.Fatalf("mark %+v err=%v", mark, err)
			}
			if a, err := tryOpenResource(t, c, in, "pod", 3); err != nil || a.attempt != 1 {
				t.Fatalf("after reauthorization: %+v %v", a, err)
			}
			openResource(t, c, in, "egress") // its own barrier was never set
		})

		t.Run("ending windows", func(t *testing.T) {
			in := newResourceTestInstance()
			a := openResource(t, c, in, "pod")
			begin := func(window time.Duration) (e resourceEnding) {
				t.Helper()
				if err := inResourceTx(t, c, func(tx Tx) (err error) { e, err = c.beginResourceEnding(ctx, tx, in, window); return err }); err != nil {
					t.Fatal(err)
				}
				return e
			}
			step := func(f func(Tx) (bool, error)) (ok bool) {
				t.Helper()
				if err := inResourceTx(t, c, func(tx Tx) (err error) { ok, err = f(tx); return err }); err != nil {
					t.Fatal(err)
				}
				return ok
			}
			escalate := func(g int64, failed bool) bool {
				return step(func(tx Tx) (bool, error) { return c.escalateResourceEnding(ctx, tx, in, g, failed) })
			}
			complete := func(g int64) bool {
				return step(func(tx Tx) (bool, error) { return c.completeResourceEnding(ctx, tx, in, g) })
			}
			first := begin(time.Hour)
			if first.generation != 1 || first.deadline.Sub(first.startedAt) != time.Hour {
				t.Fatalf("first %+v", first)
			}
			if again := begin(2 * time.Hour); again.generation != 1 || !again.deadline.Equal(first.deadline) {
				t.Fatalf("an ending under way moved: %+v", again)
			}
			if _, err := tryOpenResource(t, c, in, "egress", 0); !errors.Is(err, errResourceEnding) {
				t.Fatalf("hold while ending: %v", err)
			}
			if complete(1) {
				t.Fatal("completed with an unreleased attempt")
			}
			if escalate(1, false) {
				t.Fatal("escalated before the deadline")
			}
			if !escalate(1, true) || escalate(1, true) {
				t.Fatal("a generation escalates exactly once")
			}
			second := begin(0)
			if second.generation != 2 || second.startedAt.Before(first.startedAt) || second.escalatedAt != nil {
				t.Fatalf("second %+v", second)
			}
			if !escalate(2, false) || escalate(1, true) {
				t.Fatal("a passed deadline escalates its own generation only")
			}
			third := begin(time.Hour)
			execResource(t, c, `UPDATE loom_resources SET status='released' WHERE outside=$1`, a.outside)
			if complete(2) || !complete(third.generation) || complete(third.generation) || escalate(third.generation, true) {
				t.Fatal("an open ending completes exactly once")
			}
			if n := countResource(t, c, `SELECT count(*) FROM loom_resource_endings WHERE aggregate_id=$1`, in.id); n != 3 {
				t.Fatalf("%d windows kept", n)
			}
			if a := openResource(t, c, in, "pod"); a.attempt != 2 {
				t.Fatalf("after the ending: %+v", a)
			}
		})

		t.Run("cleanup claims", func(t *testing.T) {
			orphan := ResourceHandle{Key: ResourceKey{Scope: c.resourceScope("fake"), Name: "loom-pod-orphan", OwnerDigest: "o", SpecDigest: "s"}, Ref: json.RawMessage(`{"id": 7}`)}
			claim, ok, err := c.claimResourceCleanup(ctx, orphan, "worker-1", time.Minute)
			if err != nil || !ok || claim.epoch != 1 {
				t.Fatalf("no-row orphan: %+v ok=%v err=%v", claim, ok, err)
			}
			same := orphan
			same.Ref = json.RawMessage(`{"id":7.0}`) // the same identity respelled
			if _, ok, err := c.claimResourceCleanup(ctx, same, "worker-2", time.Minute); err != nil || ok {
				t.Fatalf("claimed twice: ok=%v err=%v", ok, err)
			}
			// Adoption takes the same key.
			if err := inResourceTx(t, c, func(tx Tx) error {
				if _, ok, err := c.takeResourceInstance(ctx, tx, orphan, resourceAdopt, "worker-2", time.Minute); err != nil || ok {
					return fmt.Errorf("adopted under cleanup: ok=%v err=%v", ok, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			reused := orphan
			reused.Ref = json.RawMessage(`{"id":8}`) // the name reused by another instance
			if _, ok, err := c.claimResourceCleanup(ctx, reused, "worker-2", time.Minute); err != nil || !ok {
				t.Fatalf("another instance: ok=%v err=%v", ok, err)
			}
			execResource(t, c, `UPDATE loom_resource_cleanups SET lease_until=clock_timestamp() - 1 * interval '1 second' WHERE backend_id=$1`, claim.backend)
			next, ok, err := c.claimResourceCleanup(ctx, orphan, "worker-2", time.Minute)
			if err != nil || !ok || next.epoch != 2 {
				t.Fatalf("takeover %+v ok=%v err=%v", next, ok, err)
			}
			settle := func(claim resourceInstanceClaim) (ok bool) {
				t.Helper()
				if err := inResourceTx(t, c, func(tx Tx) (err error) {
					ok, err = c.settleResourceInstance(ctx, tx, claim, "removed")
					return err
				}); err != nil {
					t.Fatal(err)
				}
				return ok
			}
			if settle(claim) || !settle(next) || settle(next) {
				t.Fatal("only the current claim settles, once")
			}

			// An attempt in any unreleased state is not an orphan.
			a := openResource(t, c, newResourceTestInstance(), "pod")
			for _, status := range []string{"requested", "starting", "running", "unknown", "exited", "gone", "start_failed", "stopping"} {
				execResource(t, c, `UPDATE loom_resources SET status=$2 WHERE outside=$1`, a.outside, status)
				if _, ok, err := c.claimResourceCleanup(ctx, resourceTestHandle(a, `9`), "worker-1", time.Minute); err != nil || ok {
					t.Fatalf("cleanup of a %s attempt: ok=%v err=%v", status, ok, err)
				}
			}
			execResource(t, c, `UPDATE loom_resources SET status='released' WHERE outside=$1`, a.outside)
			if _, ok, err := c.claimResourceCleanup(ctx, resourceTestHandle(a, `9`), "worker-1", time.Minute); err != nil || !ok {
				t.Fatalf("cleanup after release: ok=%v err=%v", ok, err)
			}
			foreign := orphan
			foreign.Key.Scope.InstallationID = uuid.NewString()
			if _, _, err := c.claimResourceCleanup(ctx, foreign, "worker-1", time.Minute); !errors.Is(err, errResourceIdentity) {
				t.Fatalf("foreign scope: %v", err)
			}
		})

		t.Run("operator audit", func(t *testing.T) {
			in := newResourceTestInstance()
			want := resourceAudit{
				incarnation: uuid.New(), action: "resolve", outcome: "refused_stale", actor: "alice", reason: "host retired", evidence: "INC-7",
				target: in, name: "pod", attempt: 3, claimEpoch: 5, barrierGeneration: 2,
			}
			for range 2 {
				if err := inResourceTx(t, c, func(tx Tx) error { return c.auditResource(ctx, tx, want) }); err != nil {
					t.Fatal(err)
				}
			}
			got := resourceAudit{target: loopInstance{}}
			var at time.Time
			if err := c.db.QueryRow(ctx, `SELECT incarnation, action, outcome, actor, reason, evidence, aggregate_type, namespace, aggregate_id,
				name, attempt, claim_epoch, barrier_generation, at FROM loom_resource_audit WHERE aggregate_id=$1 ORDER BY id LIMIT 1`, in.id).
				Scan(&got.incarnation, &got.action, &got.outcome, &got.actor, &got.reason, &got.evidence, &got.target.aggregate, &got.target.namespace, &got.target.id,
					&got.name, &got.attempt, &got.claimEpoch, &got.barrierGeneration, &at); err != nil {
				t.Fatal(err)
			}
			if got != want || at.IsZero() {
				t.Fatalf("audit %+v at %v", got, at)
			}
			if n := countResource(t, c, `SELECT count(*) FROM loom_resource_audit WHERE aggregate_id=$1`, in.id); n != 2 {
				t.Fatalf("%d records", n)
			}
		})

		t.Run("services without resources", func(t *testing.T) {
			// The store of an older build has none of the tables.
			for _, table := range resourceTables {
				execResource(t, c, "DROP TABLE "+table)
			}
			plain := resourceTestConfig(store, nil)
			plain.Registry = &Registry{Service: "legacy"}
			plain.ResourceDrivers, plain.ResourceInstallationID = nil, uuid.Nil
			start := func() {
				t.Helper()
				ctx, stop := context.WithCancel(ctx)
				defer stop()
				if err := startResourceTest(t, ctx, openResourceTest(t, plain), time.Hour); err != nil {
					t.Fatal(err)
				}
			}
			start()
			if err := openResourceTest(t, plain).Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			for _, table := range resourceTables {
				if n := countResource(t, c, "SELECT count(*) FROM "+table); n != 0 {
					t.Fatalf("%s: %d rows after upgrade", table, n)
				}
			}
			start()
		})
	})
}

func resourceTestJSON(t *testing.T, a resourceAttempt) string {
	t.Helper()
	canonical := func(raw json.RawMessage) string {
		out, err := canonicalResourceJSON(raw)
		if err != nil {
			t.Fatal(err)
		}
		return string(out)
	}
	at := func(v *time.Time) int64 { return v.UnixMicro() }
	last, _ := json.Marshal(a.last)
	notes := slices.Clone(a.notes)
	for i := range notes {
		notes[i].At = notes[i].At.UTC().Truncate(time.Microsecond)
	}
	rawNotes, _ := json.Marshal(notes)
	return fmt.Sprint(a.installation, a.incarnation, a.instance, a.name, a.attempt, a.seq, a.driver, a.outside, a.ownerDigest, a.specDigest,
		canonical(a.spec), a.desired, a.status, canonical(a.ref), string(last), a.err, a.startTries, a.stopTries,
		at(a.retryAt), at(a.firstStartAt), at(a.firstStopAt), at(a.observedAt), a.observationRev, a.uncertainStart,
		a.claimID, a.claimEpoch, *a.claimedBy, at(a.leaseUntil), a.openedAt.UnixMicro(), at(a.startedAt), at(a.endedAt), string(rawNotes))
}

// The two dialects declare the same columns, keys and indexes.
func TestResourceSchemasMatch(t *testing.T) {
	pg, lite := newMigrationModel(), newMigrationModel()
	if err := errors.Join(pg.readDDL(postgres.DDL), lite.readDDL(sqlitedialect.DDL+
		sqlitedialect.ResourceErrorDetailColumnDDL+sqlitedialect.ResourceArchiveErrorDetailColumnDDL)); err != nil {
		t.Fatal(err)
	}
	types := strings.NewReplacer("uuid", "text", "jsonb", "text", "timestamptz", "timestamp")
	for _, name := range resourceTables {
		p, l := pg.tables[name], lite.tables[name]
		if p == nil || l == nil {
			t.Fatalf("%s: postgres=%v sqlite=%v", name, p != nil, l != nil)
		}
		if p.primary != l.primary {
			t.Errorf("%s: primary keys %q and %q", name, p.primary, l.primary)
		}
		if !slices.Equal(slices.Sorted(maps.Keys(p.cols)), slices.Sorted(maps.Keys(l.cols))) {
			t.Errorf("%s: different columns", name)
		}
		for col, want := range p.cols {
			got := l.cols[col]
			if !want.identity && (types.Replace(want.typ) != got.typ || want.required != got.required) {
				t.Errorf("%s.%s: postgres %+v, sqlite %+v", name, col, want, got)
			}
		}
	}
	for name, want := range pg.indexes {
		if got := lite.indexes[name]; strings.HasPrefix(name, "loom_resource") && !reflect.DeepEqual(got, want) {
			t.Errorf("%s: postgres %+v, sqlite %+v", name, want, got)
		}
	}
}
