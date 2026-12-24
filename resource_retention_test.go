package loom

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

const resourceRetention = 24 * time.Hour

// archive applies a day's policy as of the given time from now.
func (h *releases) archive(in time.Duration) {
	h.t.Helper()
	if err := h.archiveResources(h.t.Context(), "Lease", time.Now().Add(in-resourceRetention)); err != nil {
		h.t.Fatal(err)
	}
}

func (h *releases) archived() int {
	h.t.Helper()
	return countResource(h.t, h.Client, `SELECT count(*) FROM loom_resource_archive WHERE aggregate_id=$1`, h.in.id)
}

func (h *releases) outside(name string, n int) string {
	h.t.Helper()
	return h.attempt(name, n).outside
}

func TestResourceRetention(t *testing.T) {
	const late = 2 * resourceRetention // every attempt here is older than the window by then
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("a live loop keeps what it holds, its last attempts and its notes", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			for range 2 {
				h.says(restartPod("next"))
				h.work()
			}
			h.parks()
			h.work()
			all := "egress/1 hold running, pod/1 release released, pod/2 release released, pod/3 hold running"
			h.want(all, "stop pod/1, start pod/2, stop pod/2, start pod/3")
			// pod/1's end was told to the look that restarted pod/2, pod/2's
			// to nobody yet.
			if a, b := h.inspect("pod", 1), h.inspect("pod", 2); len(a.Notes) != 0 || len(b.Notes) == 0 {
				t.Fatalf("notes %+v and %+v", a.Notes, b.Notes)
			}
			h.archive(0) // all within the window
			h.want(all, "")
			h.archive(late)
			kept := "egress/1 hold running, pod/2 release released, pod/3 hold running"
			h.want(kept, "")
			if n := h.archived(); n != 1 {
				t.Fatalf("%d archived", n)
			}

			h.Client = h.client()
			h.archive(late)
			h.want(kept, "")
			h.restarted()
			h.heard = nil
			h.says(nothing)
			h.notes("pod/2 released", "pod/3 started")
			h.archive(late)
			h.want("egress/1 hold running, pod/3 hold running", "")
			// The last attempt stays for looks, although it is released.
			h.says(func(ctx context.Context) error { return Release(ctx, "pod") })
			h.work()
			h.says(nothing)
			h.archive(late)
			h.want("egress/1 hold running, pod/3 release released", "stop pod/3")
		})
		t.Run("unresolved work is neither archived nor deleted", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			h.event()
			h.uncertain()
			h.says(ended) // an ending that cannot finish
			h.advance(LoopSoon)
			h.work()
			refused := func(state string) {
				t.Helper()
				h.archive(late)
				for name, remove := range map[string]func() error{
					"preview": func() error { _, err := h.PreviewDeleteStream(ctx, h.in.namespace, h.in.id); return err },
					"delete":  func() error { _, err := h.DeleteStream(ctx, h.in.namespace, h.in.id); return err },
					"reset":   func() error { _, err := h.Reset(ctx); return err },
				} {
					if err := remove(); !errors.Is(err, errResourceDeletion) {
						t.Fatalf("%s: %v", name, err)
					}
				}
				if got := h.state(); got != state || !h.live() || h.archived() != 0 {
					t.Fatalf("left %s, live=%v, %d archived", got, h.live(), h.archived())
				}
				if _, version, err := h.Load(ctx, "Lease", h.in.namespace, h.in.id); err != nil || version == 0 {
					t.Fatalf("the stream is at version %d, %v", version, err)
				}
			}
			refused("pod/1 release unknown")
			h.Client = h.client()
			refused("pod/1 release unknown")
			if a := h.attempt("pod", 1); !a.uncertainStart {
				t.Fatalf("kept %+v", a)
			}
			// Losing the loop's row does not make it finished either.
			execResource(t, h.Client, `DELETE FROM loom_loop_due WHERE aggregate_id=$1`, h.in.id)
			h.archive(late)
			if got := h.state(); got != "pod/1 release unknown" {
				t.Fatal(got)
			}
		})
		t.Run("a finished loop is archived, without its spec and handles", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			h.running()
			first := h.outside("pod", 1)
			h.says(ended)
			h.work()
			if h.live() {
				t.Fatal("still live")
			}
			h.revoke("pod", 1)
			h.archive(0)
			if h.archived() != 0 {
				t.Fatal("archived within the window")
			}
			h.archive(late)
			h.want("", "stop pod/1, stop egress/1")
			if h.archived() != 2 {
				t.Fatalf("%d archived", h.archived())
			}
			var outside, status, notes string
			if err := h.db.QueryRow(ctx, `SELECT outside, status, notes FROM loom_resource_archive WHERE aggregate_id=$1 AND name='pod'`, h.in.id).Scan(&outside, &status, &notes); err != nil {
				t.Fatal(err)
			}
			if outside != first || status != resourceReleased || !strings.Contains(notes, resourceReleased) {
				t.Fatalf("archived %s %s %s", outside, status, notes)
			}
			// The barrier and the numbers outlive the attempts.
			pod := h.owner("pod")
			if b, err := h.ResourceBarrier(ctx, pod); err != nil || b != (ResourceBarrier{true, 1, 1}) {
				t.Fatalf("barrier %+v, %v", b, err)
			}
			h.event() // the instance is used again
			h.advance(LoopSoon)
			h.fails(errResourceBarred, holdPodOnly)
			if _, err := h.ReauthorizeResource(ctx, pod, 1, h.authority("grant-r-"+h.in.id.String())); err != nil {
				t.Fatal(err)
			}
			h.advance(LoopEvery)
			h.says(holdPodOnly)
			h.work()
			h.want("pod/2 hold running", "start pod/2")
			if h.outside("pod", 2) == first {
				t.Fatal("the name was used again")
			}
		})
		t.Run("a deleted stream does not free its names", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			h.event()
			h.running()
			first := h.outside("pod", 1)
			h.revoke("pod", 1)
			h.revoke("egress", 1)
			if _, err := h.DeleteStream(ctx, h.in.namespace, h.in.id); !errors.Is(err, errResourceDeletion) {
				t.Fatalf("deleted during the release: %v", err)
			}
			h.work()
			h.backend.took()
			if _, err := h.PreviewDeleteStream(ctx, h.in.namespace, h.in.id); err != nil {
				t.Fatal(err)
			}
			if h.archived() != 0 || !h.live() {
				t.Fatal("the preview removed something")
			}
			if _, err := h.DeleteStream(ctx, h.in.namespace, h.in.id); err != nil {
				t.Fatal(err)
			}
			if h.live() || h.archived() != 2 || h.state() != "" {
				t.Fatalf("left live=%v %q, %d archived", h.live(), h.state(), h.archived())
			}
			h.event() // recreated under the same id
			h.advance(LoopSoon)
			h.fails(errResourceBarred, holdPodOnly)
			if _, err := h.ReauthorizeResource(ctx, h.owner("pod"), 1, h.authority("grant-d-"+h.in.id.String())); err != nil {
				t.Fatal(err)
			}
			h.advance(LoopEvery)
			h.says(holdPodOnly)
			h.work()
			h.want("pod/2 hold running", "start pod/2")
			if h.outside("pod", 2) == first {
				t.Fatal("the name was used again")
			}
		})
		t.Run("a look under way cannot hold for a deleted stream", func(t *testing.T) {
			h := newReleases(t, store)
			h.event()
			h.advance(LoopSoon)
			h.say = func(ctx context.Context) error {
				if err := holdPodOnly(ctx); err != nil {
					return err
				}
				_, err := h.DeleteStream(t.Context(), h.in.namespace, h.in.id)
				return err
			}
			h.look()
			if h.live() || h.state() != "" || h.looks != 1 {
				t.Fatalf("live=%v %q after %d looks", h.live(), h.state(), h.looks)
			}
		})
		t.Run("an archived attempt is not adopted again, and a quarantined store archives nothing", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			h.running()
			a := h.attempt("pod", 1)
			h.says(ended)
			h.work()
			if _, err := h.ResetResourceTrust(ctx, h.authority("restore-1")); err != nil {
				t.Fatal(err)
			}
			h.archive(late)
			if h.archived() != 0 {
				t.Fatal("archived from a quarantined store")
			}
			if _, err := h.TrustResources(ctx, h.authority("record-1")); err != nil {
				t.Fatal(err)
			}
			h.archive(late)
			if h.archived() != 2 {
				t.Fatalf("%d archived", h.archived())
			}
			if _, err := h.ResetResourceTrust(ctx, h.authority("restore-2")); err != nil {
				t.Fatal(err)
			}
			h.backend.handles = []ResourceHandle{{Key: a.key("Lease"), Ref: a.ref}}
			report, err := h.TrustResources(ctx, h.authority("record-2"), ResourceOwnership{
				Driver: "fake", Aggregate: "Lease", Namespace: h.in.namespace, InstanceID: h.in.id, Resource: "pod", Attempt: 1, Incarnation: a.incarnation, Spec: a.spec,
			})
			if !errors.Is(err, errResourceUnaccounted) || len(report.Unaccounted) != 1 {
				t.Fatalf("report %+v, %v", report, err)
			}
			h.backend.handles = nil
			if _, err := h.TrustResources(ctx, h.authority("record-3")); err != nil {
				t.Fatal(err)
			}
		})
		// Last: it empties the store.
		t.Run("a reset keeps identities and the audit", func(t *testing.T) {
			ctx := t.Context()
			h := newReleases(t, store)
			execResource(t, h.Client, `UPDATE loom_resources SET uncertain_start=false`) // left by the cases before
			h.running()
			first := h.attempt("pod", 1)
			h.revoke("pod", 1)
			h.revoke("egress", 1)
			h.work()
			// Nor may another service's resources be running.
			execResource(t, h.Client, `UPDATE loom_resources SET service='Other', status='running' WHERE aggregate_id=$1 AND name='egress'`, h.in.id)
			if _, err := h.Reset(ctx); !errors.Is(err, errResourceDeletion) {
				t.Fatalf("reset: %v", err)
			}
			execResource(t, h.Client, `UPDATE loom_resources SET service='Lease', status='released' WHERE aggregate_id=$1 AND name='egress'`, h.in.id)
			audits := countResource(t, h.Client, `SELECT count(*) FROM loom_resource_audit`)
			if _, err := h.Reset(ctx); err != nil {
				t.Fatal(err)
			}
			if n := countResource(t, h.Client, `SELECT count(*) FROM loom_resource_audit`); n != audits || h.state() != "" || h.live() {
				t.Fatalf("%d of %d audit records, %q", n, audits, h.state())
			}
			if b, err := h.ResourceBarrier(ctx, h.owner("pod")); err != nil || b != (ResourceBarrier{true, 1, 1}) {
				t.Fatalf("barrier %+v, %v", b, err)
			}
			if _, err := h.ReauthorizeResource(ctx, h.owner("pod"), 1, h.authority("grant-z-"+uuid.NewString())); err != nil {
				t.Fatal(err)
			}
			next, err := tryOpenResource(t, h.Client, h.in, "pod", 2)
			if err != nil || next.attempt != 2 || next.outside == first.outside {
				t.Fatalf("opened %+v, %v", next, err)
			}
		})
	})
}
