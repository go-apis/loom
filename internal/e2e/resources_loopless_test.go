package e2e_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
)

const (
	looplessSaid = `level=ERROR msg="resources are held and no loop will release them`
	looplessOver = `msg="every held resource has a loop again`
)

// exec runs a statement beside the clients. Its only parameter is the service.
func (h *heldLease) exec(t *testing.T, statement string) {
	t.Helper()
	var err error
	if h.store.DB != nil {
		_, err = h.store.DB.Exec(t.Context(), statement, h.service)
	} else {
		var db *sql.DB
		if db, err = sql.Open("sqlite", "file:"+h.store.SQLitePath+"?_pragma=busy_timeout(5000)"); err == nil {
			_, err = db.ExecContext(t.Context(), strings.ReplaceAll(statement, "$1", "?1"), h.service)
			db.Close()
		}
	}
	if err != nil {
		t.Fatal(err)
	}
}

// endedByAnOlderLoom takes the lease's loop away as a Loom without held
// resources does at a LookDone: it deletes the row and asks for nothing else.
func (h *heldLease) endedByAnOlderLoom(t *testing.T) {
	t.Helper()
	h.exec(t, `DELETE FROM loom_loop_due WHERE service=$1 AND aggregate_type='Lease'`)
}

func renamedAggregate(r *loom.Registry) { r.Aggregates[0].Name = "Rental" }

func withoutLoop(r *loom.Registry) {
	r.Aggregates[0].Look, r.Aggregates[0].Resources = nil, nil
}

func TestAHeldResourceWithoutALoopIsReported(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, way := range []struct {
			name  string
			build func(*loom.Registry) // the next build, if it is one that loses the loop
		}{
			{"the aggregate is renamed", renamedAggregate},
			{"the aggregate loses its loop", withoutLoop},
			{"a Loom without held resources ended the loop", nil},
		} {
			t.Run(way.name, func(t *testing.T) {
				h := newHeldLease(t, apart(t, store), time.Minute, false)
				h.patience = 10 * loom.LoopEvery
				logs := &lockedBuffer{}
				h.logs = logs
				c, stop := h.open(t, true)
				pod := h.sees(t, loom.ResourceRunning)
				h.pass(t, 2*loom.LoopEvery)
				if strings.Contains(logs.String(), looplessSaid) {
					t.Fatalf("reported while its loop looks:\n%s", logs)
				}
				if way.build != nil {
					stop()
					logs = h.nextBuild(way.build, sameConfig)
					c = h.client(t, true)
					h.start(t, c)
				} else {
					h.endedByAnOlderLoom(t)
				}

				said := func() int { return strings.Count(logs.String(), looplessSaid) }
				h.until(t, "the report", func() bool { return said() > 0 })
				for line := range strings.Lines(logs.String()) {
					if !strings.Contains(line, looplessSaid) {
						continue
					}
					for _, want := range []string{pod.Outside, "Lease", h.base.AggregateID.String(), "pod/1", "attempts=1 "} {
						if !strings.Contains(line, want) {
							t.Errorf("the report does not name %s: %s", want, line)
						}
					}
					if got := strings.Contains(line, "another build may still have"); got != (way.build != nil) {
						t.Errorf("the report speaks of another build: %v: %s", got, line)
					}
				}
				// About every ten minutes, not every one.
				h.pass(t, 22*loom.LoopEvery)
				if n := said(); n < 2 || n > 4 {
					t.Fatalf("%d reports in more than 22 minutes:\n%s", n, logs)
				}
				list, err := c.ListResources(t.Context(), loom.ResourceFilter{})
				if err != nil || list.Total != 1 || list.Items[0].NextAction != loom.ResourceActionOperatorRelease {
					t.Fatalf("listed %+v, %v", list, err)
				}
				// It is left alone: another build may still have the loop.
				if p := h.pod(t, c); p.Status != loom.ResourceRunning || p.NextAction != loom.ResourceActionOperatorRelease {
					t.Fatalf("inspected %+v", p)
				}
				h.backend.want(t, 1, 1)

				target := loom.ResourceTarget{ResourceOwner: h.owner("pod"), Incarnation: uuid.MustParse(list.Items[0].Incarnation), Attempt: 1}
				if _, err := c.ReleaseResource(t.Context(), target, "operator", "its loop is gone"); err != nil {
					t.Fatal(err)
				}
				h.until(t, "the release", func() bool { return h.pod(t, c).Status == loom.ResourceReleased })
				if got := h.backend.Counts(h.backend.key(t)); got.Stops != 1 {
					t.Fatalf("released with %+v", got)
				}
				before := said()
				h.pass(t, 12*loom.LoopEvery)
				if n := strings.Count(logs.String(), looplessOver); n != 1 || said() != before {
					t.Fatalf("%d more reports, and said %d times that it is over:\n%s", said()-before, n, logs)
				}
			})
		}
	})
}

// The other half of TestAHeldResourceWithoutALoopIsReported, as a test of its
// own so that two shards of this package can share them.
func TestAHeldResourceWithALoopRaisesNoAlarm(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		// quiet wants no report, and no such next action, while time passes. The
		// check runs every LoopEvery.
		quiet := func(t *testing.T, h *heldLease, c *loom.Client, logs *lockedBuffer, d time.Duration) {
			t.Helper()
			for ; d > 0; d -= loom.LoopEvery / 4 {
				held, err := c.HeldResources(t.Context(), "")
				if err != nil || len(held) == 0 {
					t.Fatalf("held %+v, %v", held, err)
				}
				for _, r := range held {
					if r.NextAction == loom.ResourceActionOperatorRelease {
						t.Fatalf("a false alarm: %+v", r)
					}
				}
				h.pass(t, loom.LoopEvery/4)
			}
			if text := logs.String(); strings.Contains(text, looplessSaid) || strings.Contains(text, looplessOver) {
				t.Fatalf("a false alarm:\n%s", text)
			}
		}
		const long = 4 * loom.LoopEvery
		logged := func(h *heldLease) *lockedBuffer {
			logs := &lockedBuffer{}
			h.logs, h.patience = logs, 5*loom.LoopEvery
			return logs
		}

		t.Run("no alarm while it is created", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), 10*time.Minute, false)
			logs := logged(h)
			entered, resume := make(chan struct{}), make(chan struct{})
			h.backend.start = func(ctx context.Context, _ int, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
				resumed := h.backend.blocks(ctx, false)
				close(entered)
				<-resume
				resumed()
				return h.backend.FakeDriver.Start(ctx, key, spec)
			}
			c, _ := h.open(t, true)
			h.until(t, "the first attempt", func() bool {
				held, err := c.HeldResources(t.Context(), "")
				if err != nil {
					t.Fatal(err)
				}
				for _, r := range held {
					if r.NextAction == loom.ResourceActionOperatorRelease {
						t.Fatalf("a false alarm: %+v", r)
					}
				}
				return len(held) == 1
			})
			await(t, h, "the start", entered)
			quiet(t, h, c, logs, long)
			close(resume)
			h.sees(t, loom.ResourceRunning)
		})

		t.Run("no alarm while it was just looked at", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			logs := logged(h)
			c, _ := h.open(t, true)
			h.sees(t, loom.ResourceRunning)
			before := h.looksSoFar()
			quiet(t, h, c, logs, long)
			if n := h.looksSoFar() - before; n < 100 {
				t.Fatalf("only %d looks", n)
			}
		})

		t.Run("no alarm while it ends", func(t *testing.T) {
			h := newSupervised(t, apart(t, store))
			logs := logged(h.heldLease)
			h.heldLease.stop = 5 * time.Minute // so the ending lasts
			c, _ := h.open(t, true)
			pod := h.both(t)
			h.backend.Wedge(pod.Outside)
			h.say(done)
			h.until(t, "the ending", func() bool {
				all := h.attempts(t, c)
				return all[0].EndingDeadline != nil && all[1].EndingDeadline != nil
			})
			quiet(t, h.heldLease, c, logs, long)
			h.backend.Unwedge(pod.Outside)
			h.until(t, "the lease to end", func() bool { return !h.live(t, c) })
			h.pass(t, 2*loom.LoopEvery)
			if strings.Contains(logs.String(), looplessSaid) {
				t.Fatalf("a false alarm:\n%s", logs)
			}
		})

		t.Run("no alarm while it is parked, also until its parent restarts it", func(t *testing.T) {
			h := newSupervised(t, apart(t, store)) // the node restarts nothing
			logs := logged(h.heldLease)
			c, _ := h.open(t, true)
			h.both(t)
			h.say(func(context.Context) error {
				return &loom.WorkflowFailure{Class: loom.FailureDependency, Code: "broken", Remedy: "fix the look"}
			})
			h.until(t, "the lease to park", func() bool {
				due, ok, err := c.LoopDue(t.Context(), "Lease", h.base.Namespace, h.base.AggregateID)
				return err == nil && ok && due.Parked
			})
			quiet(t, h.heldLease, c, logs, long)
			if got := h.childNotes(); !slices.Equal(got, []string{loom.ChildParked}) {
				t.Fatalf("the node was told %v", got)
			}
		})

		// waits is a look that waits for its parent's answer.
		waits := func(d time.Duration) func(context.Context) error {
			return func(ctx context.Context) error {
				told := loom.LookingAt(ctx)
				if len(told.Waiting) == 0 && len(told.Expired) == 0 {
					if err := loom.WaitFor(ctx, loom.Wait{Name: "answer", Owner: "Node", Deadline: told.At.Add(d)}); err != nil {
						return err
					}
				}
				return holdEgressAndPod(ctx)
			}
		}

		t.Run("no alarm while it waits for its parent's answer", func(t *testing.T) {
			h := newSupervised(t, apart(t, store))
			h.again = 0
			logs := logged(h.heldLease)
			c, _ := h.open(t, true)
			h.both(t)
			h.say(waits(time.Hour))
			h.until(t, "the wait", func() bool {
				due, ok, err := c.LoopDue(t.Context(), "Lease", h.base.Namespace, h.base.AggregateID)
				return err == nil && ok && len(due.Waits) == 1
			})
			quiet(t, h.heldLease, c, logs, long)
		})

		if store.Postgres() { // SQLite has one writer, and so no busy row
			t.Run("no alarm while its parent's row is busy", func(t *testing.T) {
				h := newSupervised(t, apart(t, store))
				logs := logged(h.heldLease)
				c, _ := h.open(t, true)
				h.both(t)
				tx, err := h.store.DB.Begin(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback(context.Background())
				if _, err := tx.Exec(t.Context(), `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look)
					VALUES ($1,'Node',$2,$3,now())`, h.service, h.node.Namespace, h.node.AggregateID); err != nil {
					t.Fatal(err)
				}
				h.say(waits(2 * time.Second)) // the parent is told that it expired
				h.until(t, "the handoff to be deferred", func() bool {
					due, ok, err := c.LoopDue(t.Context(), "Lease", h.base.Namespace, h.base.AggregateID)
					return err == nil && ok && due.Contention != nil
				})
				quiet(t, h.heldLease, c, logs, long)
			})
		}

		t.Run("no alarm while an operator releases it", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			logs := logged(h)
			c, _ := h.open(t, true)
			pod := h.sees(t, loom.ResourceRunning)
			h.backend.Wedge(pod.Outside)
			target := loom.ResourceTarget{ResourceOwner: h.owner("pod"), Incarnation: uuid.MustParse(h.pod(t, c).Incarnation), Attempt: 1}
			if _, err := c.ReleaseResource(t.Context(), target, "operator", "test"); err != nil {
				t.Fatal(err)
			}
			h.endedByAnOlderLoom(t) // it has no loop either
			quiet(t, h, c, logs, long)
			if p := h.pod(t, c); p.NextAction != loom.ResourceActionRelease {
				t.Fatalf("inspected %+v", p)
			}
			h.backend.Unwedge(pod.Outside)
			h.until(t, "the release", func() bool { return h.pod(t, c).Status == loom.ResourceReleased })
		})
	})
}

func (h *heldLease) looksSoFar() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.looks
}
