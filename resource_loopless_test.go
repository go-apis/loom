package loom

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
)

// Whole controllers are tested under the same name in internal/e2e. Here are
// the bounds of the report, and what an alert and an operator see.
func TestAHeldResourceWithoutALoopIsReported(t *testing.T) {
	const (
		report = "resources are held and no loop will release them"
		over   = "every held resource has a loop again"
	)
	renamedLoop := func(cfg *Config) { cfg.Registry.Aggregates[0].Name = "Rental" }
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		ctx := t.Context()
		// check makes one turn of the watch and answers what that logged.
		check := func(t *testing.T, h *builds, said *looplessReport) string {
			t.Helper()
			var out bytes.Buffer
			h.log = slog.New(slog.NewTextHandler(&out, nil))
			if err := h.checkLooplessResources(ctx, said); err != nil {
				t.Fatal(err)
			}
			return out.String()
		}
		open := func(t *testing.T, h *builds, n int) (all []resourceAttempt) {
			t.Helper()
			for range n {
				a := openResource(t, h.Client, newResourceTestInstance(), "pod")
				execResource(t, h.Client, `UPDATE loom_resources SET status='running', handle='1' WHERE outside=$1`, a.outside)
				all = append(all, a)
			}
			return all
		}

		t.Run("many are named in part, new ones first, and not every minute", func(t *testing.T) {
			h := newBuilds(t, store.Another(t))
			var said looplessReport
			if text := check(t, h, &said); text != "" {
				t.Fatalf("nothing is held, and it logged %s", text)
			}
			open(t, h, 25)
			text := check(t, h, &said)
			if strings.Count(text, report) != 1 || !strings.Contains(text, "attempts=25 loop_ended=25 loop_not_in_this_build=0") ||
				strings.Count(text, "pod/1 loom-pod-") != looplessNamed || !strings.Contains(text, "and 15 more") {
				t.Fatalf("logged %s", text)
			}
			if text := check(t, h, &said); text != "" {
				t.Fatalf("a minute later it logged %s", text)
			}
			late := open(t, h, 1)[0]
			if text := check(t, h, &said); strings.Count(text, report) != 1 || !strings.Contains(text, late.outside) || !strings.Contains(text, "attempts=26") {
				t.Fatalf("with a new one it logged %s", text)
			}
			said.at = said.at.Add(-resourceReportEvery)
			if text := check(t, h, &said); strings.Count(text, report) != 1 {
				t.Fatalf("ten minutes later it logged %s", text)
			}

			// The loops come back, as when an event arrives for each.
			execResource(t, h.Client, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look)
				SELECT service, aggregate_type, namespace, aggregate_id, clock_timestamp() FROM loom_resources`)
			for turn, want := range []int{1, 0} {
				if text := check(t, h, &said); strings.Count(text, over) != want || strings.Contains(text, report) {
					t.Fatalf("turn %d after the loops are back logged %q", turn, text)
				}
			}
		})

		t.Run("an alert, by driver", func(t *testing.T) {
			m := measure(t)
			h := newBuilds(t, store.Another(t))
			h.running()
			m.want("loopless fake 0", "held fake running 2")
			h.deploy(renamedLoop)
			execResource(t, h.Client, `UPDATE loom_resources SET desired='release', status='stopping' WHERE outside=$1`, h.attempt("egress", 1).outside)
			m = measure(t)
			h.deploy(renamedLoop)
			m.want("loopless fake 1", "held fake running 1", "held fake stopping 1")
		})

		t.Run("its driver is missing too", func(t *testing.T) {
			h := newBuilds(t, store.Another(t))
			h.running()
			h.deploy(withoutAnything)
			execResource(t, h.Client, `DELETE FROM loom_loop_due`)
			if text := check(t, h, &looplessReport{}); !strings.Contains(text, "attempts=2") {
				t.Fatalf("logged %s", text)
			}
			// Nobody can stop it before the driver is back.
			next := func(want string) {
				t.Helper()
				list, err := h.ListResources(ctx, ResourceFilter{})
				if err != nil || list.Total != 2 || list.Items[0].NextAction != want || list.Items[1].NextAction != want {
					t.Fatalf("listed %+v, %v; want %s", list, err, want)
				}
			}
			next(ResourceActionDriver)
			h.deploy(current)
			next(ResourceActionOperatorRelease)
		})

		t.Run("one that has ended, or needs a person, comes first as well", func(t *testing.T) {
			h := newBuilds(t, store.Another(t))
			h.running()
			looked := open(t, h, 1)[0]
			execResource(t, h.Client, `UPDATE loom_resources SET status='exited' WHERE outside=$1`, looked.outside)
			list, err := h.ListResources(ctx, ResourceFilter{})
			if err != nil || list.Total != 3 || list.Items[0].Outside != looked.outside || list.Items[0].NextAction != ResourceActionOperatorRelease {
				t.Fatalf("listed %+v, %v", list, err)
			}
			for _, r := range list.Items[1:] {
				if r.NextAction != ResourceActionObserve {
					t.Fatalf("listed %+v", r)
				}
			}
		})

		t.Run("a service that never had any is asked nothing", func(t *testing.T) {
			m := measure(t)
			cfg := resourceTestConfig(store.Another(t), nil)
			withoutAnything(&cfg)
			cfg.Logger = slog.New(slog.DiscardHandler)
			c := openResourceTest(t, cfg)
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			run, stop := context.WithCancel(ctx)
			defer stop()
			if err := c.Start(run, time.Hour); err != nil {
				t.Fatal(err)
			}
			// startResources, whose goroutines ask, is still to be called.
			if c.startResourcesLate.Load() == nil || c.usesResources() {
				t.Fatal("the watch runs")
			}
			if got := m.counts(); len(got) != 0 {
				t.Fatalf("measured %v", got)
			}
		})
	})
}
