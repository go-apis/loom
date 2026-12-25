package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// listLive has a releaseBackend list what it has.
func listLive(d *releaseBackend) {
	d.onList = func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.handles = nil
		for _, h := range d.live {
			d.handles = append(d.handles, h)
		}
	}
}

// resolvedGone has an operator resolve pod/1 as gone, and then its instance
// appear after all.
func resolvedGone(t *testing.T, store e2e.ResourceStore, change ...func(*Config)) (h *releases, late ResourceHandle) {
	t.Helper()
	h = newReleases(t, store, change...)
	listLive(h.backend)
	h.uncertain()
	if err := h.ResolveResource(t.Context(), h.resolution(), h.authority("case-1")); err != nil {
		t.Fatal(err)
	}
	h.backend.took()
	a := h.attempt("pod", 1)
	if a.status != ResourceGone || a.uncertainStart || len(a.ref) != 0 {
		t.Fatalf("resolved as %+v", a)
	}
	return h, h.appear(a)
}

func (h *releases) appear(a resourceAttempt) ResourceHandle {
	late := h.backend.create(a.key(h.reg.Service))
	late.Ref = json.RawMessage(`"` + sweepSecret + `-` + string(late.Ref) + `"`)
	h.backend.live[a.outside] = late
	return late
}

func TestAnInstanceAfterResolveIsReported(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("reported and warned of, not stopped", func(t *testing.T) {
			ctx := t.Context()
			logs := &bytes.Buffer{}
			h, late := resolvedGone(t, store, func(cfg *Config) {
				cfg.ResourceSweepCleanup, cfg.Logger = true, slog.New(slog.NewTextHandler(logs, nil))
			})
			report, err := h.InspectResourceInventory(ctx)
			if err != nil {
				t.Fatal(err)
			}
			want := ResourceDifference{Driver: "fake", Outside: late.Key.Name, Aggregate: h.in.aggregate, Namespace: h.in.namespace,
				InstanceID: h.in.id.String(), Resource: "pod", Attempt: 1, Status: ResourceGone}
			if report.Listed != 1 || report.Matched != 0 || len(report.Orphaned) != 0 || len(report.Missing) != 0 || !slices.Equal(report.Conflicting, []ResourceDifference{want}) {
				t.Fatalf("reported %+v", report)
			}

			// It does not keep an orphan from being stopped.
			key, err := newResourceKey(h.resourceScope("fake"), h.attempt("pod", 1).incarnation, "Lease", "ns", newResourceTestInstance().id, "pod", 1, json.RawMessage(`{}`))
			if err != nil {
				t.Fatal(err)
			}
			h.backend.mu.Lock()
			h.backend.names[key.Name] = "orphan"
			h.backend.live[key.Name] = ResourceHandle{Key: key, Ref: json.RawMessage(`"orphan"`)}
			h.backend.mu.Unlock()
			warned := func() (lines []string) {
				for line := range strings.Lines(logs.String()) {
					if strings.Contains(line, "resolved as gone") {
						lines = append(lines, line)
					}
				}
				return lines
			}
			s := h.newResourceSweep()
			for i := range 6 {
				if r := s.sweep(ctx); r.outcome != "" || r.conflicting != 1 || r.removed != 0 != (i == 2) {
					t.Fatalf("sweep %d: %+v", i, r)
				}
				h.advance(LoopEvery)
			}
			h.want("pod/1 hold gone", "find orphan, stop orphan")
			if _, ok := h.backend.live[late.Key.Name]; !ok {
				t.Fatal("it was stopped")
			}
			h.advance(time.Hour) // a grace that starts over is not another finding
			s.sweep(ctx)
			lines := warned()
			if len(lines) != 1 || !strings.Contains(lines[0], "level=WARN") {
				t.Fatalf("warned %q", lines)
			}
			for _, part := range []string{"outside=" + late.Key.Name, "driver=fake", "resource=pod", "attempt=1"} {
				if !strings.Contains(lines[0], part) {
					t.Errorf("the warning lacks %s: %s", part, lines[0])
				}
			}
			if strings.Contains(logs.String(), sweepSecret) || strings.Contains(lines[0], string(late.Ref)) {
				t.Errorf("backend text in the log:\n%s", logs)
			}

			// Another instance is another finding.
			delete(h.backend.live, late.Key.Name)
			s.sweep(ctx)
			h.appear(h.attempt("pod", 1))
			s.sweep(ctx)
			s.sweep(ctx)
			if lines := warned(); len(lines) != 2 {
				t.Fatalf("warned %q", lines)
			}
		})

		t.Run("a confirmed end is none", func(t *testing.T) {
			// The driver said gone of this very instance, so its list is late.
			h := newReleases(t, store)
			listLive(h.backend)
			h.running()
			execResource(t, h.Client, `UPDATE loom_resources SET status='gone' WHERE outside=$1`, h.attempt("pod", 1).outside)
			if report, err := h.InspectResourceInventory(t.Context()); err != nil || report.Matched != 2 || len(report.Conflicting) != 0 {
				t.Fatalf("%+v %v", report, err)
			}
		})

		// releaseBackend fails the test if two attempts are ever live together.
		for name, tc := range map[string]struct {
			act          func(*releases)
			state, calls string
		}{
			"Restart": {func(h *releases) { h.says(restartPod("next")) },
				"pod/1 release released, pod/2 hold running", "find pod/1, stop pod/1, start pod/2"},
			"Release": {func(h *releases) { h.says(releasePod) },
				"pod/1 release released", "find pod/1, stop pod/1"},
			"LookDone": {func(h *releases) { h.says(ended) },
				"pod/1 release released", "find pod/1, stop pod/1"},
			"an operator's release": {func(h *releases) { h.revoke("pod", 1) },
				"pod/1 release released", "find pod/1, stop pod/1"},
		} {
			t.Run(name+" stops it first", func(t *testing.T) {
				h, _ := resolvedGone(t, store)
				tc.act(h)
				h.work()
				h.want(tc.state, tc.calls)
				if name == "LookDone" {
					h.ended()
				}
			})
		}

		t.Run("Restart waits for a stop that fails", func(t *testing.T) {
			h, _ := resolvedGone(t, store)
			h.backend.stop = func(string) error { return errors.New("no") }
			h.says(restartPod("next"))
			h.work()
			h.want("pod/1 release stopping, pod/2 hold requested", "find pod/1, stop pod/1")
			h.backend.stop = nil
			h.advance(LoopEvery)
			h.work()
			h.want("pod/1 release released, pod/2 hold running", "stop pod/1, start pod/2")
		})
		t.Run("Restart waits for a lookup that fails", func(t *testing.T) {
			h, _ := resolvedGone(t, store)
			broken := &brokenFind{ResourceDriver: h.backend, err: errors.New(sweepSecret)}
			h.resourceDrivers["fake"] = broken
			h.says(restartPod("next"))
			for range 3 {
				h.work()
				h.advance(LoopEvery)
			}
			if h.want("pod/1 release gone, pod/2 hold requested", ""); broken.finds < 3 {
				t.Fatalf("%d lookups", broken.finds)
			}
			if r := h.inspect("pod", 1); r.Status != ResourceStopping || r.Error != ResourceDriverError || r.NextAction != ResourceActionRelease {
				t.Fatalf("inspected %+v", r)
			}
			h.resourceDrivers["fake"] = h.backend
			h.work()
			h.want("pod/1 release released, pod/2 hold running", "find pod/1, stop pod/1, start pod/2")
		})
		t.Run("a trust reset adopts it", func(t *testing.T) {
			h, late := resolvedGone(t, store)
			if _, err := h.ResetResourceTrust(t.Context(), h.authority("reset")); err != nil {
				t.Fatal(err)
			}
			if r, err := h.TrustResources(t.Context(), h.authority("record")); err != nil || !slices.Equal(r.Adopted, []string{late.Key.Name}) {
				t.Fatalf("%+v %v", r, err)
			}
			h.work()
			h.want("pod/1 hold running", "alive pod/1")
			if report, err := h.InspectResourceInventory(t.Context()); err != nil || report.Matched != 1 || len(report.Conflicting) != 0 {
				t.Fatalf("%+v %v", report, err)
			}
		})
		t.Run("without an instance nothing is stopped", func(t *testing.T) {
			h, late := resolvedGone(t, store)
			delete(h.backend.live, late.Key.Name)
			h.says(restartPod("next"))
			h.work()
			h.want("pod/1 release released, pod/2 hold running", "find pod/1, start pod/2")
		})
	})
}

type brokenFind struct {
	ResourceDriver
	err   error
	finds int
}

func (d *brokenFind) Find(context.Context, ResourceKey) (ResourceHandle, bool, error) {
	d.finds++
	return ResourceHandle{}, false, d.err
}
