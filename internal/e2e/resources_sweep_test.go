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
				logs := &lockedBuffer{}
				h.logs = logs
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
				// The log calls only what is still there a suspect.
				for _, orphan := range []string{unrecorded.Key.Name, first.Name} {
					suspected, removed := 0, 0
					for line := range strings.Lines(logs.String()) {
						if !strings.Contains(line, `msg="resource orphan `) || !strings.Contains(line, "outside="+orphan+" ") {
							continue
						}
						done := strings.Contains(line, `level=WARN msg="resource orphan removed: its driver confirmed that it is gone" `)
						if done {
							removed++
						} else {
							suspected++
						}
						if !done && !strings.Contains(line, `level=WARN msg="resource orphan suspected" `) || done != strings.Contains(line, "decision=removed ") {
							t.Errorf("logged %s", line)
						}
					}
					if removed != stops || !cleanup && suspected == 0 {
						t.Errorf("%s: logged as suspected %d times and as removed %d times, want %d removals\n%s", orphan, suspected, removed, stops, logs)
					}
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
		refused := sweepAudit{outcome: "refused_ownership", reason: "cleanup", evidence: "refused_ownership driver=fake"}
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
		if got, want := h.sweepAudits(t), []sweepAudit{refused, {outcome: "complete", reason: "cleanup"}, of("quarantined"), of("stopping"), of("removed")}; !slices.Equal(got, want) {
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

// The end of a refusal can be told from the log and from the audit alone,
// whether or not the controller that saw it is still there. Where nothing was
// refused, nothing is put on record.
func TestTheFirstCompleteSweepIsReported(t *testing.T) {
	const first, again = `level=INFO msg="resource sweep complete" `, `level=INFO msg="resource sweep complete again" `
	refused := sweepAudit{outcome: "refused_ownership", reason: "report_only", evidence: "refused_ownership driver=fake"}
	complete := sweepAudit{outcome: "complete", reason: "report_only"}
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		h := newHeldLease(t, store.Own(t), time.Minute, false)
		h.again = 5 * loom.LoopSoon // hundreds of looks in a LoopEvery show no more
		h.patience = 2 * loom.LoopEvery
		logs := &lockedBuffer{}
		h.logs = logs
		logged := func(what string, firsts, agains int) {
			t.Helper()
			if f, a := strings.Count(logs.String(), first), strings.Count(logs.String(), again); f != firsts || a != agains {
				t.Fatalf("%s: %d first complete sweeps and %d again, want %d and %d", what, f, a, firsts, agains)
			}
		}
		audited := func(what string, want ...sweepAudit) {
			t.Helper()
			if got := h.sweepAudits(t); !slices.Equal(got, want) {
				t.Fatalf("%s: audited\ngot  %+v\nwant %+v", what, got, want)
			}
		}
		plant := func() string {
			t.Helper()
			foreign, err := h.backend.Plant("somebody-elses")
			if err != nil {
				t.Fatal(err)
			}
			return foreign.Key.Name
		}
		restart := func(stop func()) func() {
			t.Helper()
			stop()
			return h.start(t, h.client(t, true))
		}

		_, stop := h.open(t, true)
		h.sees(t, loom.ResourceRunning)
		h.pass(t, 3*loom.LoopEvery)
		logged("a new store", 1, 0)
		audited("a new store")
		stop = restart(stop)
		h.pass(t, 2*loom.LoopEvery)
		logged("a healthy restart", 2, 0)
		audited("a healthy restart")

		// The controller that saw the refusal also sees its end.
		foreign := plant()
		h.pass(t, 2*loom.LoopEvery)
		audited("a refusal", refused)
		h.backend.Lose(foreign)
		h.pass(t, 3*loom.LoopEvery)
		logged("the same controller", 2, 1)
		audited("the same controller", refused, complete)

		// Here it does not live to see it.
		foreign = plant()
		h.pass(t, 2*loom.LoopEvery)
		stop()
		h.backend.Lose(foreign)
		stop = restart(stop)
		h.pass(t, 3*loom.LoopEvery)
		logged("a new controller", 3, 1)
		audited("a new controller", refused, complete, refused, complete)
		stop = restart(stop)
		h.pass(t, 2*loom.LoopEvery)
		logged("a restart after it", 4, 1)
		audited("a restart after it", refused, complete, refused, complete)

		// What is decided about one orphan does not count as an outcome.
		orphan, err := h.backend.PlantOrphan("pod")
		if err != nil {
			t.Fatal(err)
		}
		h.pass(t, 4*loom.LoopEvery)
		restart(stop)
		h.pass(t, loom.LoopSoon)
		logged("an orphan", 5, 1)
		of := func(outcome string) sweepAudit {
			return sweepAudit{outcome: outcome, reason: "report_only driver=fake", evidence: orphan.Key.Name}
		}
		audited("an orphan", refused, complete, refused, complete, of("quarantined"), of("would_stop"))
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
