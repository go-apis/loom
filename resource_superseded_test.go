package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// proof is the independent evidence an operator has of an attempt.
func (h *releases) proof(a resourceAttempt) ResourceOwnership {
	return ResourceOwnership{Driver: a.driver, Aggregate: a.instance.aggregate, Namespace: a.instance.namespace, InstanceID: a.instance.id,
		Resource: a.name, Attempt: a.attempt, Incarnation: a.incarnation, Spec: a.spec}
}

// trusts resets the store's trust and trusts what the backend has, by the
// evidence for these attempts.
func (h *releases) trusts(proven ...resourceAttempt) (ResourceReconciliation, error) {
	h.t.Helper()
	if _, err := h.ResetResourceTrust(h.t.Context(), h.authority("restore")); err != nil {
		h.t.Fatal(err)
	}
	h.backend.handles = nil
	for _, live := range h.backend.live {
		h.backend.handles = append(h.backend.handles, live)
	}
	var evidence []ResourceOwnership
	for _, a := range proven {
		evidence = append(evidence, h.proof(a))
	}
	return h.TrustResources(h.t.Context(), h.authority("inventory"), evidence...)
}

func (h *releases) superseded(report ResourceReconciliation, err error, want ...resourceAttempt) {
	h.t.Helper()
	if err != nil {
		h.t.Fatalf("%+v, %v", report, err)
	}
	var names []string
	for _, a := range want {
		names = append(names, a.outside)
	}
	if !slices.Equal(report.Superseded, names) {
		h.t.Errorf("superseded %q, want %q", report.Superseded, names)
	}
	for _, name := range names {
		if slices.Contains(report.Missing, name) {
			h.t.Errorf("%s is reported as missing too", name)
		}
	}
}

// succeeds has the loop restart its pod, and the runner do it.
func (h *releases) succeeds(n int) resourceAttempt {
	h.t.Helper()
	h.says(restartPod(fmt.Sprintf("job-%d", n)))
	h.work()
	h.says(nothing)
	h.heard = nil
	h.backend.took()
	a := h.attempt("pod", n)
	if a.status != ResourceRunning {
		h.t.Fatalf("pod/%d is %s", n, a.status)
	}
	return a
}

// onGone is a loop that decides when its pod is gone, and only then.
func onGone(decide func(context.Context) error) func(context.Context) error {
	return func(ctx context.Context) error {
		if pod, ok := LookingAt(ctx).Resource("pod"); ok && pod.Status == ResourceGone {
			return decide(ctx)
		}
		// A loop may as well decide by its notes.
		for _, n := range LookingAt(ctx).ResourceNotes {
			if n.Name == "pod" && (n.What == ResourceGone || n.What == ResourceExited) {
				return decide(ctx)
			}
		}
		return nil
	}
}

// sees checks which pod a look is told of, before and after the runner works.
func (h *releases) sees(attempt int) {
	h.t.Helper()
	if pod, ok := h.told.Resource("pod"); !ok || pod.Attempt != attempt {
		h.t.Fatalf("the look saw %+v of %+v, want pod/%d", pod, h.told.Resources, attempt)
	}
	for _, r := range h.told.Resources {
		if r.Name == "pod" && r.Attempt != attempt {
			h.t.Fatalf("the look was asked about pod/%d too", r.Attempt)
		}
	}
}

func (h *releases) wantLive(name string, a resourceAttempt) {
	h.t.Helper()
	if _, ok := h.backend.live[a.outside]; !ok {
		h.t.Fatalf("%s was stopped", name)
	}
}

func TestARestoreKeepsAProvenSuccessor(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, decide := range map[string]func(context.Context) error{
			"a look that ends on gone":     ended,
			"a look that restarts on gone": restartPod("again"),
		} {
			t.Run(name, func(t *testing.T) {
				h := newReleases(t, store)
				h.running()
				// The backup has pod/1 running, and a note of it not heard yet.
				first := h.attempt("pod", 1)
				if err := inResourceTx(t, h.Client, func(tx Tx) error {
					_, err := h.addResourceNote(t.Context(), tx, first, ResourceNote{What: ResourceExited})
					return err
				}); err != nil {
					t.Fatal(err)
				}
				restore := resourceStoreSnapshot(t, h.Client)
				second := h.succeeds(2)
				restore()
				h.heard = nil

				report, err := h.trusts(second)
				h.superseded(report, err, first)
				if !slices.Contains(report.Adopted, second.outside) {
					t.Fatalf("report %+v", report)
				}
				h.says(onGone(decide)) // before anything is probed
				h.sees(2)
				h.work()
				if got := h.state(); got != "egress/1 hold running, pod/1 release released, pod/2 hold running" {
					t.Fatal(got)
				}
				// The driver was asked to confirm that pod/1 has ended.
				if calls := h.backend.took(); strings.Count(calls, "stop") != 1 || !strings.Contains(calls, "stop pod/1") || strings.Contains(calls, "start") {
					t.Fatalf("calls %q", calls)
				}
				for range 3 {
					h.says(onGone(decide))
					h.sees(2)
					h.advance(LoopEvery)
					h.work()
				}
				h.wantLive("pod/2", second)
				if !h.live() || h.backend.created["pod/1"] != 1 || h.backend.created["pod/2"] != 1 || h.backend.created["pod/3"] != 0 {
					t.Fatalf("live %t, created %v", h.live(), h.backend.created)
				}
				if slices.ContainsFunc(h.heard, func(n string) bool { return n == "pod/1 exited" || n == "pod/1 gone" }) {
					t.Fatalf("the loop was asked to decide on pod/1: %q", h.heard)
				}

				// This look does decide, once pod/2 itself has ended.
				delete(h.backend.live, second.outside)
				h.advance(LoopEvery)
				h.work()
				h.says(onGone(decide))
				h.work()
				if a := h.attempt("pod", 2); a.status != ResourceReleased {
					t.Fatalf("pod/2 is %s", a.status)
				}
			})
		}

		t.Run("several earlier attempts, released in reverse, and nothing else", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			// A backup that shows two unreleased attempts: pod/1 stops, and
			// pod/2 is queued behind it.
			h.says(restartPod("job-2"))
			first, queued := h.attempt("pod", 1), h.attempt("pod", 2)
			restore := resourceStoreSnapshot(t, h.Client)
			h.work()
			h.says(nothing)
			third := h.succeeds(3)
			restore()

			report, err := h.trusts(third)
			h.superseded(report, err, first, queued)
			if h.state() != "egress/1 hold running, pod/1 release running, pod/2 release requested, pod/3 hold unknown" {
				t.Fatal(h.state())
			}
			h.says(nothing)
			h.sees(3)
			h.backend.took()
			// pod/2 had not started in the backup, so its start is uncertain,
			// and the last opened goes first.
			h.work()
			if got := h.state(); got != "egress/1 hold running, pod/1 release running, pod/2 release unknown, pod/3 hold running" {
				t.Fatal(got)
			}
			if calls := h.backend.took(); strings.Contains(calls, "stop") {
				t.Fatalf("pod/1 was stopped before pod/2 was settled: %s", calls)
			}
			// Only proof settles that, as for any other such start.
			h.advance(2 * LoopEvery)
			h.work()
			h.settles(2)
			h.work()
			if got := h.state(); got != "egress/1 hold running, pod/1 release released, pod/2 release released, pod/3 hold running" {
				t.Fatal(got)
			}
			h.wantLive("pod/3", third)
			h.wantLive("egress/1", h.attempt("egress", 1))
			if h.backend.created["pod/2"] != 1 || h.backend.created["pod/3"] != 1 || h.backend.created["pod/4"] != 0 {
				t.Fatalf("created %v", h.backend.created)
			}
		})

		t.Run("an earlier attempt with an uncertain start", func(t *testing.T) {
			h := newReleases(t, store)
			h.says(holdPodOnly)
			restore := resourceStoreSnapshot(t, h.Client) // pod/1 is only requested
			h.work()
			first := h.attempt("pod", 1)
			second := h.succeeds(2)
			restore()
			report, err := h.trusts(second)
			h.superseded(report, err, first)
			h.work()
			h.advance(2 * LoopEvery)
			h.work()
			if got := h.state(); got != "pod/1 release unknown, pod/2 hold running" {
				t.Fatal(got)
			}
			if calls := h.backend.took(); strings.Contains(calls, "start") || strings.Contains(calls, "stop") || !strings.Contains(calls, "find pod/1") {
				t.Fatalf("calls %q", calls)
			}
			h.says(nothing)
			h.sees(2)
			// Restart waits for it, as for any other unresolved start, and says
			// so to the look.
			h.says(func(ctx context.Context) error {
				if err := Restart(ctx, "pod", intentSpec("again")); !errors.Is(err, errResourceUnresolved) {
					t.Errorf("restart: %v", err)
				}
				return nil
			})
			h.settles(1)
			h.work()
			if got := h.state(); got != "pod/1 release released, pod/2 hold running" {
				t.Fatal(got)
			}
			h.wantLive("pod/2", second)

			// Without the proven successor the look is asked about it.
			h.says(restartPod("again"))
			h.work()
			if got := h.state(); got != "pod/1 release released, pod/2 release released, pod/3 hold running" {
				t.Fatal(got)
			}
		})

		t.Run("an earlier attempt that is still listed", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			first := h.attempt("pod", 1)
			firstLive := h.backend.live[first.outside]
			restore := resourceStoreSnapshot(t, h.Client)
			second := h.succeeds(2)
			restore()
			before := h.state()
			h.backend.live[first.outside] = firstLive
			both := []string{first.outside, second.outside}
			slices.Sort(both)
			report, err := h.trusts(second)
			wantRefusal(t, err, errResourceUnaccounted)
			slices.Sort(report.Unaccounted)
			if !slices.Equal(report.Unaccounted, both) || len(report.Adopted)+len(report.Superseded)+len(report.Missing) != 0 {
				t.Fatalf("report %+v", report)
			}
			if got := h.state(); got != before {
				t.Fatalf("a refusal left %s, was %s", got, before)
			}
			if calls := h.backend.took(); calls != "" {
				t.Fatalf("calls %q", calls)
			}
			// The operator ends the one that should not be there.
			delete(h.backend.live, first.outside)
			report, err = h.trusts(second)
			h.superseded(report, err, first)
			h.work()
			h.wantLive("pod/2", second)
		})

		t.Run("evidence of an attempt with a later one on record", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			second := h.succeeds(2)
			secondLive := h.backend.live[second.outside]
			h.succeeds(3)
			third := h.attempt("pod", 3)
			delete(h.backend.live, third.outside)
			h.backend.live[second.outside] = secondLive
			for _, status := range []string{ResourceRunning, ResourceReleased} {
				// The store has no row of pod/2, but one of pod/3.
				execResource(t, h.Client, `DELETE FROM loom_resources WHERE outside=$1`, second.outside)
				execResource(t, h.Client, `UPDATE loom_resources SET status=$2 WHERE outside=$1`, third.outside, status)
				before := h.state()
				report, err := h.trusts(second)
				wantRefusal(t, err, errResourceUnaccounted)
				if !slices.Equal(report.Unaccounted, []string{second.outside}) || h.state() != before {
					t.Fatalf("report %+v, left %s, was %s", report, h.state(), before)
				}
			}
			if calls := h.backend.took(); calls != "" {
				t.Fatalf("calls %q", calls)
			}
		})

		t.Run("an attempt on record is adopted before its queued successor", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			h.says(restartPod("job-2"))
			report, err := h.trusts() // pod/1 still runs, and pod/2 is queued
			h.superseded(report, err)
			if !slices.Equal(report.Missing, []string{h.attempt("pod", 2).outside}) {
				t.Fatalf("report %+v", report)
			}
			h.says(nothing)
			if pod, _ := h.told.Resource("pod"); pod.Attempt != 1 || pod.Status != ResourceStopping {
				t.Fatalf("saw %+v", pod)
			}
		})

		t.Run("a successor on record proves it too", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			h.says(restartPod("job-2"))
			first := h.attempt("pod", 1)
			restore := resourceStoreSnapshot(t, h.Client)
			h.work()
			second := h.attempt("pod", 2)
			restore()
			report, err := h.trusts()
			h.superseded(report, err, first)
			h.says(nothing)
			h.sees(2)
			h.work()
			if got := h.state(); got != "egress/1 hold running, pod/1 release released, pod/2 hold running" {
				t.Fatal(got)
			}
			h.wantLive("pod/2", second)
		})

		t.Run("no other loop's attempt is touched", func(t *testing.T) {
			h := newReleases(t, store)
			h.running()
			other := openResource(t, h.Client, newResourceTestInstance(), "pod")
			// Nobody is to probe it here.
			execResource(t, h.Client, `UPDATE loom_resources SET status='running', handle='77', retry_at=clock_timestamp() + $2 * interval '1 microsecond' WHERE outside=$1`,
				other.outside, time.Hour.Microseconds())
			first := h.attempt("pod", 1)
			restore := resourceStoreSnapshot(t, h.Client)
			second := h.succeeds(2)
			restore()
			report, err := h.trusts(second)
			h.superseded(report, err, first)
			if !slices.Equal(report.Missing, []string{other.outside}) {
				t.Fatalf("report %+v", report)
			}
			if got := reloadResource(t, h.Client, other); got.desired != resourceHold || got.status != ResourceRunning {
				t.Fatalf("other %+v", got)
			}
		})
	})
}

// settles resolves the start of pod/n, on the evidence of its successor.
func (h *releases) settles(n int) {
	h.t.Helper()
	a := h.attempt("pod", n)
	if err := h.ResolveResource(h.t.Context(), ResourceResolution{ResourceTarget: h.target("pod", n), ClaimEpoch: uint64(a.claimEpoch),
		Terminated: true, NoPendingLaunch: true}, h.authority("its successor runs")); err != nil {
		h.t.Fatal(err)
	}
}
