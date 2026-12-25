package e2e_test

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/loomtest"
)

// Whole controllers sweep here, on a simulated clock: at startup and a LoopEvery
// later. Everything that needs a hand on the clock is tested under the same
// name beside the runtime.
func TestAnOrphanIsStoppedAndAnOwnedOneKept(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, cleanup := range map[string]bool{"cleanup": true, "report only": false} {
			t.Run(name, func(t *testing.T) {
				h := newHeldLease(t, apart(t, store), time.Minute, false)
				h.cleanup, h.grace, h.patience = cleanup, time.Millisecond, 2*loom.LoopEvery
				h.again = 5 * loom.LoopSoon // hundreds of looks in a LoopEvery show no more
				c, stop := h.open(t, true)
				h.sees(t, loom.ResourceRunning)
				first := h.backend.key(t)
				h.say(func(ctx context.Context) error {
					if pod, _ := loom.LookingAt(ctx).Resource("pod"); pod.Attempt == 1 {
						return loom.Restart(ctx, "pod", loomtest.FakeResourceSpec{Template: "next"})
					}
					return nil
				})
				h.until(t, "the second attempt to run", func() bool {
					all := h.attempts(t, c)
					return len(all) == 2 && all[0].Status == "released" && all[1].Status == loom.ResourceRunning
				})
				stop()

				// One has no row, and one the row of the released attempt.
				unrecorded, err := h.backend.PlantOrphan("pod")
				if err != nil {
					t.Fatal(err)
				}
				released, err := h.backend.PlantKey(first)
				if err != nil {
					t.Fatal(err)
				}
				live := func(key loom.ResourceKey) bool {
					_, found, err := h.backend.FakeDriver.Find(t.Context(), key)
					if err != nil {
						t.Fatal(err)
					}
					return found
				}
				before := h.backend.Counts(first).Stops
				c = h.client(t, true)
				h.start(t, c)
				began := h.now()
				if cleanup {
					h.until(t, "the orphans to be stopped", func() bool { return !live(unrecorded.Key) && !live(released.Key) })
					if took := h.now().Sub(began); took < loom.LoopEvery-loom.LoopSoon {
						t.Fatalf("stopped after %s, on one observation", took)
					}
				} else {
					h.pass(t, loom.LoopEvery+5*loom.LoopSoon)
				}
				stops := 0
				if cleanup {
					stops = 1
				}
				if a, b := h.backend.Counts(unrecorded.Key).Stops, h.backend.Counts(first).Stops-before; a != stops || b != stops {
					t.Fatalf("%d and %d stops, want %d of each", a, b, stops)
				}
				if !cleanup && (!live(unrecorded.Key) || !live(released.Key)) {
					t.Fatal("a report stopped an orphan")
				}
				h.backend.mu.Lock()
				owned := h.backend.keys[len(h.backend.keys)-1]
				h.backend.mu.Unlock()
				if got := h.backend.Counts(owned); !live(owned) || got.Stops != 0 || got.Creations != 1 {
					t.Fatalf("the owned pod: %+v", got)
				}
				if all := h.attempts(t, c); len(all) != 2 || all[1].Status != loom.ResourceRunning {
					t.Fatalf("attempts %+v", all)
				}
			})
		}
	})
}

// One instance that is not what it seems stops the whole sweep, and its
// removal starts every grace over. The runbook's "Refused sweep" says what an
// operator does about it.
func TestAMalformedInstanceStopsTheSweep(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newHeldLease(t, store.Own(t), time.Minute, false)
		const grace = 2 * loom.LoopEvery
		h.cleanup, h.grace, h.patience = true, grace, 2*grace
		h.again = 5 * loom.LoopSoon // hundreds of looks in a LoopEvery show no more
		c, _ := h.open(t, true)
		h.sees(t, loom.ResourceRunning)

		orphan, err := h.backend.PlantOrphan("pod")
		if err != nil {
			t.Fatal(err)
		}
		malformed, err := h.backend.Plant("somebody-elses")
		if err != nil {
			t.Fatal(err)
		}
		live := func(key loom.ResourceKey) bool {
			t.Helper()
			_, found, err := h.backend.FakeDriver.Find(t.Context(), key)
			if err != nil {
				t.Fatal(err)
			}
			return found
		}
		h.pass(t, grace+2*loom.LoopEvery)
		if !live(orphan.Key) || !live(malformed.Key) || strings.Contains(h.backend.log(), "stop") {
			t.Fatalf("a refused sweep stopped something; calls: %s", h.backend.log())
		}
		// Every sweep was refused, and only the first is on record.
		refused := sweepAudit{outcome: "refused_ownership", reason: "cleanup"}
		if got := h.sweepAudits(t); !slices.Equal(got, []sweepAudit{refused}) {
			t.Fatalf("audited %+v", got)
		}

		removed := h.now()
		h.backend.Lose(malformed.Key.Name)
		h.until(t, "the orphan to be stopped", func() bool { return !live(orphan.Key) })
		if took := h.now().Sub(removed); took < grace {
			t.Fatalf("stopped %s after the inventory was whole again, want a new grace of %s", took, grace)
		}
		h.pass(t, loom.LoopEvery) // and nothing more happens
		of := func(outcome string) sweepAudit {
			return sweepAudit{outcome: outcome, reason: "cleanup driver=fake", evidence: orphan.Key.Name}
		}
		if got, want := h.sweepAudits(t), []sweepAudit{refused, of("quarantined"), of("stopping"), of("removed")}; !slices.Equal(got, want) {
			t.Fatalf("audited\ngot  %+v\nwant %+v", got, want)
		}
		if n := h.backend.Counts(orphan.Key).Stops; n != 1 {
			t.Fatalf("%d stops of the orphan", n)
		}
		owned := h.backend.key(t)
		if got := h.backend.Counts(owned); !live(owned) || got.Stops != 0 || got.Creations != 1 {
			t.Fatalf("the owned pod: %+v", got)
		}
		if p := h.pod(t, c); p.Status != loom.ResourceRunning {
			t.Fatalf("the owned pod: %+v", p)
		}
	})
}

type sweepAudit struct{ outcome, reason, evidence string }

// sweepAudits is what the sweeps put on record, in order.
func (h *heldLease) sweepAudits(t *testing.T) (all []sweepAudit) {
	t.Helper()
	query := `SELECT outcome, reason, evidence FROM loom_resource_audit WHERE service='` + h.service + `' AND action='sweep' ORDER BY id`
	var rows interface {
		Next() bool
		Scan(...any) error
		Err() error
	}
	var err error
	if h.store.DB != nil {
		rows, err = h.store.DB.Query(t.Context(), query)
	} else {
		var db *sql.DB
		if db, err = sql.Open("sqlite", "file:"+h.store.SQLitePath+"?mode=ro&_pragma=busy_timeout(5000)"); err == nil {
			defer db.Close()
			rows, err = db.QueryContext(t.Context(), query)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() { // to the end, which closes them
		var a sweepAudit
		if err := rows.Scan(&a.outcome, &a.reason, &a.evidence); err != nil {
			t.Fatal(err)
		}
		all = append(all, a)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return all
}
