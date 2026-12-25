package loom

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// restored puts the store back and does the guide's restore up to --trust,
// with again standing for what the operator takes from the exported audit.
func (h *releases) restored(restore func(), again func()) {
	h.t.Helper()
	restore()
	if _, err := h.ResetResourceTrust(h.t.Context(), h.authority("restore")); err != nil {
		h.t.Fatal(err)
	}
	again()
	h.backend.handles = nil
	for _, live := range h.backend.live {
		h.backend.handles = append(h.backend.handles, live)
	}
	if _, err := h.TrustResources(h.t.Context(), h.authority("inventory")); err != nil {
		h.t.Fatal(err)
	}
}

func (h *releases) barrier(name string) ResourceBarrier {
	h.t.Helper()
	b, err := h.ResourceBarrier(h.t.Context(), h.owner(name))
	if err != nil {
		h.t.Fatal(err)
	}
	return b
}

func (h *releases) wantBarred() {
	h.t.Helper()
	h.fails(errResourceBarred, holdPodOnly)
	h.fails(errResourceBarred, func(ctx context.Context) error { return Restart(ctx, "pod", intentSpec("job")) })
	h.work()
}

func TestRestoreReappliesRevocations(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		again := func(h *releases, target ResourceTarget) func() {
			return func() {
				h.t.Helper()
				if h.barrier("pod").Barred {
					h.t.Fatal("the backup has the barrier, so this proves nothing")
				}
				if _, err := h.ReleaseResource(h.t.Context(), target, "operator", "revoked since the backup"); err != nil {
					h.t.Fatal(err)
				}
			}
		}
		t.Run("the backup shows it running", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			restore, target := resourceStoreSnapshot(t, h.Client), h.target("pod", 1)
			h.revoke("pod", 1)
			h.work()
			h.want("egress/1 hold running, pod/1 release released", "stop pod/1")
			h.restored(restore, again(h, target))
			h.work()
			h.wantBarred()
			if got := h.state(); got != "egress/1 hold running, pod/1 release released" || h.backend.created["pod/1"] != 1 {
				t.Fatalf("%s, created %v", got, h.backend.created)
			}
			// What was not revoked goes on.
			if b := h.barrier("egress"); b.Barred {
				t.Fatalf("egress %+v", b)
			}
		})
		t.Run("the backup has no attempt of it", func(t *testing.T) {
			h := newReleases(t, store)
			restore := resourceStoreSnapshot(t, h.Client)
			h.says(holdPodOnly)
			h.work()
			target := h.target("pod", 1)
			h.revoke("pod", 1)
			h.work()
			h.restored(restore, again(h, target))
			h.wantBarred()
			if got := h.state(); got != "" || !h.barrier("pod").Barred {
				t.Fatalf("%q, barrier %+v", got, h.barrier("pod"))
			}
		})
		t.Run("the backup has an earlier attempt", func(t *testing.T) {
			h := newReleases(t, store)
			h.says(holdPodOnly)
			h.work()
			restore := resourceStoreSnapshot(t, h.Client)
			h.says(restartPod("next"))
			h.work()
			target := h.target("pod", 2)
			h.revoke("pod", 2)
			h.work()
			h.restored(restore, again(h, target))
			h.work()
			h.wantBarred()
			if got := h.state(); got != "pod/1 release released" {
				t.Fatal(got)
			}
		})
		t.Run("a grant used since the backup stays used", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			h.running()
			h.revoke("pod", 1)
			h.work()
			restore, used := resourceStoreSnapshot(t, h.Client), "grant-"+uuid.NewString()
			if _, err := h.ReauthorizeResource(ctx, h.owner("pod"), 1, h.authority(used)); err != nil {
				t.Fatal(err)
			}
			h.restored(restore, func() {
				stale := h.authority(used)
				stale.Incarnation = uuid.New()
				wantRefusal(t, h.SettleResourceGrant(ctx, h.owner("pod"), stale), errResourceStale)
				if err := h.SettleResourceGrant(ctx, h.owner("pod"), h.authority("")); ResourceRefusal(err) != "refused_request" {
					t.Fatalf("settled no grant: %v", err)
				}
				// Repeating the step does no harm.
				for range 2 {
					if err := h.SettleResourceGrant(ctx, h.owner("pod"), h.authority(" "+used)); err != nil {
						t.Fatal(err)
					}
				}
			})
			if b := h.barrier("pod"); b != (ResourceBarrier{true, 1, 1}) {
				t.Fatalf("settling a grant moved the barrier: %+v", b)
			}
			_, err := h.ReauthorizeResource(ctx, h.owner("pod"), 1, h.authority(used))
			wantRefusal(t, err, errResourceGrant)
			h.wantBarred()
			if _, err := h.ReauthorizeResource(ctx, h.owner("pod"), 1, h.authority("grant-"+uuid.NewString())); err != nil {
				t.Fatal(err)
			}
		})
		t.Run("a quarantined store still refuses what cannot be meant", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			h.says(holdPodOnly)
			h.work()
			h.says(restartPod("next"))
			h.work()
			good := h.target("pod", 2)
			refuses := func(change func(*ResourceTarget)) {
				t.Helper()
				bad := good
				change(&bad)
				_, err := h.ReleaseResource(ctx, bad, "operator", "revoked")
				wantRefusal(t, err, errResourceTarget)
				if b, err := h.ResourceBarrier(ctx, bad.ResourceOwner); err != nil || b.Barred {
					t.Fatalf("%+v: barrier %+v, %v", bad, b, err)
				}
			}
			unknown := func(r *ResourceTarget) { r.InstanceID = uuid.New() }
			refuses(unknown) // a trusted store has every attempt there is
			if _, err := h.ResetResourceTrust(ctx, h.authority("restore")); err != nil {
				t.Fatal(err)
			}
			for _, change := range []func(*ResourceTarget){
				func(r *ResourceTarget) { r.Attempt = 1 },              // a later one is on record
				func(r *ResourceTarget) { r.Incarnation = uuid.New() }, // so is this one, as another
				func(r *ResourceTarget) { r.Resource = "disk" },        // the schema has none of these
				func(r *ResourceTarget) { r.Aggregate = "Node" },
				func(r *ResourceTarget) { unknown(r); r.Attempt = 0 },
			} {
				refuses(change)
			}
			missing := good
			unknown(&missing)
			if generation, err := h.ReleaseResource(ctx, missing, "operator", "revoked"); err != nil || generation != 1 {
				t.Fatalf("generation %d, %v", generation, err)
			}
			h.restored(func() {}, func() {})
		})
	})
}

func TestTrustOfATrustedStoreIsRefused(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		h := newReleases(t, store)
		h.running()
		outcomes := func() (all []string) {
			t.Helper()
			rows, err := h.db.Query(ctx, `SELECT action, outcome, evidence FROM loom_resource_audit ORDER BY id`)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			for rows.Next() {
				var action, outcome, evidence string
				if err := rows.Scan(&action, &outcome, &evidence); err != nil {
					t.Fatal(err)
				}
				all = append(all, strings.Join([]string{action, outcome, evidence}, " "))
			}
			return all
		}
		// An instance nobody accounts for, and evidence that is false.
		pod := h.attempt("pod", 1)
		stranger := ResourceHandle{Key: pod.key("Lease"), Ref: json.RawMessage(`"stranger"`)}
		stranger.Key.Name = "loom-pod-" + strings.Repeat("ab", 32)
		h.backend.handles = []ResourceHandle{stranger}
		lie := ResourceOwnership{Driver: "fake", Aggregate: "Lease", Namespace: "ns", InstanceID: uuid.New(), Resource: "pod", Attempt: 7,
			Incarnation: uuid.New(), Spec: json.RawMessage(`{"template":"job"}`)}

		before, _, err := h.ResourceBinding(ctx)
		if err != nil {
			t.Fatal(err)
		}
		audit, state, lists := outcomes(), h.state(), h.backend.lists
		for _, evidence := range [][]ResourceOwnership{nil, {lie}} {
			report, err := h.TrustResources(ctx, h.authority("record-9"), evidence...)
			if err == nil || ResourceRefusal(err) != "refused_trusted" || !strings.Contains(err.Error(), "--reset-trust") {
				t.Fatalf("trusted again: %+v, %v", report, err)
			}
			if len(report.Adopted)+len(report.Missing)+len(report.Unaccounted) != 0 {
				t.Fatalf("reported %+v", report)
			}
			audit = append(audit, "trust refused_trusted record-9")
		}
		if got := outcomes(); !slices.Equal(got, audit) {
			t.Fatalf("audit\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(audit, "\n"))
		}
		after, _, err := h.ResourceBinding(ctx)
		if err != nil || after.revision != before.revision || after.Incarnation != before.Incarnation || !after.Trusted || !after.TrustedAt.Equal(*before.TrustedAt) {
			t.Fatalf("binding %+v, was %+v, %v", after, before, err)
		}
		if h.state() != state || h.backend.lists != lists {
			t.Fatalf("state %q, %d lists", h.state(), h.backend.lists-lists)
		}

		// What the error points to does look at the inventory.
		if _, err := h.ResetResourceTrust(ctx, h.authority("restore")); err != nil {
			t.Fatal(err)
		}
		_, err = h.TrustResources(ctx, h.authority("record-10"), lie)
		wantRefusal(t, err, errResourceUnaccounted)
	})
}

func TestAGrantIsUsedOnce(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		h := newReleases(t, store)
		h.running()
		h.revoke("pod", 1)
		h.work()
		clear := func(grant string) error {
			_, err := h.ReauthorizeResource(ctx, h.owner("pod"), h.barrier("pod").Generation, h.authority(grant))
			return err
		}
		if err := clear("\tgrant 1 "); err != nil {
			t.Fatal(err)
		}
		h.revoke("pod", 1)
		// As a version that did not trim wrote it.
		old := h.owner("pod").audit("reauthorize", ResourceAuthority{Actor: "operator", Reason: "test", Evidence: " \u00a0old grant\n"})
		old.outcome = "applied"
		if err := inResourceTx(t, h.Client, func(tx Tx) error { return h.auditResource(ctx, tx, old) }); err != nil {
			t.Fatal(err)
		}
		for _, grant := range []string{"grant 1", " grant 1", "grant 1 ", "\n\tgrant 1\r\n", "\u00a0grant 1\u2003", "old grant", "old grant ", " \u00a0old grant\n"} {
			if err := clear(grant); ResourceRefusal(err) != "refused_grant" {
				t.Errorf("%q cleared the barrier again: %v", grant, err)
			}
		}
		if err := clear(" \n"); ResourceRefusal(err) != "refused_grant" {
			t.Errorf("no grant: %v", err)
		}
		// Another grant is not one of them because it contains, or is part of, one.
		for _, grant := range []string{"grant 11", "old", "Grant 1"} {
			if err := clear(grant); err != nil {
				t.Fatalf("%q: %v", grant, err)
			}
			h.revoke("pod", 1)
		}

		// Every operator call keeps the trimmed text.
		last := countResource(t, h.Client, `SELECT max(id) FROM loom_resource_audit`)
		auth := func() ResourceAuthority {
			a := h.authority(" record 7\t")
			a.Actor, a.Reason = "\noperator ", " a good reason "
			return a
		}
		// Whether each is applied or refused does not matter here.
		_, _ = h.ReleaseResource(ctx, h.target("pod", 1), auth().Actor, auth().Reason)
		_, _ = h.ReauthorizeResource(ctx, h.owner("pod"), h.barrier("pod").Generation, auth())
		_ = h.SettleResourceGrant(ctx, h.owner("pod"), auth())
		_ = h.ResolveResource(ctx, h.resolution(), auth())
		_, _ = h.BindResources(ctx, auth())
		_, _ = h.TrustResources(ctx, auth())
		_, _ = h.ResetResourceTrust(ctx, auth())
		rows, err := h.db.Query(ctx, `SELECT action, actor, reason, evidence FROM loom_resource_audit WHERE id>$1 ORDER BY id`, last)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var got []string
		for rows.Next() {
			var action, actor, reason, evidence string
			if err := rows.Scan(&action, &actor, &reason, &evidence); err != nil {
				t.Fatal(err)
			}
			got = append(got, fmt.Sprintf("%s %q %q %q", action, actor, reason, evidence))
		}
		want := []string{`release "operator" "a good reason" ""`}
		for _, action := range []string{"reauthorize", "settle_grant", "resolve", "bind", "trust", "reset_trust"} {
			want = append(want, action+` "operator" "a good reason" "record 7"`)
		}
		if err := rows.Err(); err != nil || !slices.Equal(got, want) {
			t.Fatalf("audit\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	})
}
