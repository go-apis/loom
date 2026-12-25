package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/loomtest"
)

func (b *resourceBackend) probes() int { return strings.Count(b.log(), "alive") }

func (b *resourceBackend) subscriptions() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.watches
}

// quiet waits until nothing has been probed for two seconds, and answers the
// probes made so far.
func (h *heldLease) quiet(t *testing.T) int {
	t.Helper()
	last, since := h.backend.probes(), h.now()
	h.until(t, "the probes to stop", func() bool {
		if n := h.backend.probes(); n != last {
			last, since = n, h.now()
		}
		return h.now().Sub(since) > 2*loom.LoopSoon
	})
	return last
}

func wantExit(t *testing.T, pod loom.ResourceRecord, code int) {
	t.Helper()
	if pod.Last == nil || pod.Last.State != loom.ResourceExited || pod.Last.ExitCode == nil || *pod.Last.ExitCode != code || pod.EndedAt == nil {
		t.Fatalf("exited %+v, last %+v; want code %d", pod, pod.Last, code)
	}
}

// Without a watcher, a look is told how its resource stands then.
func TestAnExitReachesTheLook(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, c := range []struct {
			status string
			end    func(h *heldLease, outside string)
		}{
			{loom.ResourceExited, func(h *heldLease, outside string) { h.backend.Kill(outside, 7) }},
			{loom.ResourceGone, func(h *heldLease, outside string) { h.backend.Lose(outside) }},
		} {
			t.Run(c.status, func(t *testing.T) {
				store := apart(t, store)
				h := newHeldLease(t, store, time.Minute, false)
				h.fresh = 0 // the default
				h.open(t, true)
				pod := h.sees(t, loom.ResourceRunning)
				h.heard(t, "started")

				c.end(h, pod.Outside)
				ended := h.sees(t, c.status)
				h.more(t, 8) // each still holds it
				h.heard(t, "started", c.status)
				h.backend.want(t, 1, 1)
				if c.status == loom.ResourceExited {
					wantExit(t, ended, 7)
					h.mu.Lock()
					note := h.notes[1]
					h.mu.Unlock()
					if note.ExitCode == nil || *note.ExitCode != 7 {
						t.Fatalf("note %+v", note)
					}
				}
				before := h.quiet(t) // how it ended is settled
				if h.more(t, 8); h.backend.probes() != before {
					t.Fatal("an ended resource is still probed")
				}
			})
		}
	})
}

// The loop asks for no look and no observation goes stale, so only the
// watcher's hint can bring the exit to a look this soon.
//
// It stays on real time because it measures delay: how soon an exit reaches a
// look is a property of the real wake-ups, which a simulated clock would hide.
// Only its two stores run beside each other, so that no other case delays it.
func TestAWatchedExitWakesTheLoop(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Parallel()
		for _, twice := range []bool{false, true} {
			h := newRealTimeLease(t, store, time.Minute, false)
			h.watched, h.again = true, 0
			_, stop := h.open(t, true)
			pod := h.sees(t, loom.ResourceRunning)
			before := h.quiet(t)
			if twice {
				h.backend.FaultWatch(loomtest.FakeWatchDuplicateNext)
			}
			killed := time.Now()
			h.backend.Kill(pod.Outside, 4)
			exited := h.sees(t, loom.ResourceExited)
			if took := time.Since(killed); took > loom.LoopSoon {
				t.Errorf("told %s after the exit, want within %s", took, loom.LoopSoon)
			}
			wantExit(t, exited, 4)
			if after := h.quiet(t); after != before+1 {
				t.Errorf("%d probes for one exit, hinted at twice: %v", after-before, twice)
			}
			h.backend.want(t, 1, 1)
			stop()
		}
	})
}

func TestResourceObservationLoss(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("repeated timeouts", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			h.watched, h.again = true, loom.LoopSoon
			c, _ := h.open(t, true)
			pod := h.sees(t, loom.ResourceRunning)
			h.quiet(t)
			confirmed := h.pod(t, c).LastConfirmedAt

			h.backend.Wedge(pod.Outside)
			before := h.backend.probes()
			h.backend.DisconnectWatchers() // has everything probed
			lost := h.sees(t, "unknown")
			if lost.Last == nil || lost.Last.State != loom.ResourceRunning || lost.Error != loom.ResourceDriverError || lost.EndedAt != nil {
				t.Fatalf("unknown %+v, last %+v", lost, lost.Last)
			}
			h.until(t, "three probes to time out", func() bool { return h.backend.probes() > before+3 })
			h.heard(t, "started", "unknown") // once
			if p := h.pod(t, c); p.Status != "unknown" || !p.LastConfirmedAt.Equal(*confirmed) || p.NextAction != loom.ResourceActionReconcile {
				t.Fatalf("confirmed at %v, now %+v", confirmed, p)
			}

			h.backend.Unwedge(pod.Outside)
			back := h.sees(t, loom.ResourceRunning)
			h.heard(t, "started", "unknown", "recovered")
			if back.Attempt != 1 || back.Error != "" || !back.StartedAt.Equal(*pod.StartedAt) {
				t.Fatalf("recovered %+v, was %+v", back, pod)
			}
			h.backend.want(t, 1, 1)
		})

		t.Run("an exit nobody hinted at", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			h.watched, h.fresh = true, loom.LoopSoon
			h.open(t, true)
			pod := h.sees(t, loom.ResourceRunning)
			h.backend.FaultWatch(loomtest.FakeWatchDropNext)
			h.backend.Kill(pod.Outside, 5)
			wantExit(t, h.sees(t, loom.ResourceExited), 5)
			h.heard(t, "started", "exited")
			h.backend.want(t, 1, 1)
		})

		t.Run("an exit while disconnected", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			h.watched = true
			h.backend.watch = func(ctx context.Context, try int, scope loom.ResourceScope) (<-chan loom.ResourceHandle, error) {
				if try == 2 || try == 3 {
					return nil, errors.New("connection refused by secret-backend.internal")
				}
				return h.backend.FakeDriver.Watch(ctx, scope)
			}
			h.open(t, true)
			pod := h.sees(t, loom.ResourceRunning)
			h.quiet(t)
			lost := h.now()
			h.backend.DisconnectWatchers()
			h.quietAfterLoss(t)
			h.backend.Kill(pod.Outside, 6)
			wantExit(t, h.sees(t, loom.ResourceExited), 6)
			if n := h.backend.subscriptions(); n > 3 {
				t.Fatalf("found only after reconnecting, on try %d", n)
			}
			h.until(t, "another subscription", func() bool { return h.backend.subscriptions() == 4 })
			if took, least := h.now().Sub(lost), loom.LoopBackoff(1)+loom.LoopBackoff(2)+loom.LoopBackoff(3); took < least {
				t.Fatalf("three tries in %s: they did not back off %s", took, least)
			}
			h.heard(t, "started", "exited")
			h.backend.want(t, 1, 1)
			if n := h.backend.subscriptions(); n != 4 {
				t.Fatalf("%d subscriptions for one scope", n)
			}
		})

		t.Run("an exit between controllers", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			_, stop := h.open(t, true)
			pod := h.sees(t, loom.ResourceRunning)
			h.heard(t, "started")
			stop()
			h.backend.Kill(pod.Outside, 8)
			h.start(t, h.client(t, true))
			wantExit(t, h.sees(t, loom.ResourceExited), 8)
			h.heard(t, "started", "exited")
			h.backend.want(t, 1, 1)
		})
	})
}

// The warning of an attempt whose probe failed says whether there is a
// confirmed state to stand on.
func TestUnknownResourceWarning(t *testing.T) {
	const (
		stands = `level=WARN msg="resource is unknown: its last confirmed state stands, and it is probed again" `
		never  = `level=WARN msg="resource is unknown: no state of it was ever confirmed, so it may never have started, and it is probed again until its loop or an operator releases it" `
	)
	// warned wants this one warning of an unknown resource, and answers it.
	warned := func(t *testing.T, logs *lockedBuffer, want string) (warning string) {
		t.Helper()
		for line := range strings.Lines(logs.String()) {
			if strings.Contains(line, "resource is unknown") {
				if warning != "" || !strings.Contains(line, want) || !strings.Contains(line, "error=driver_error") {
					t.Fatalf("warned %swant one %s", line, want)
				}
				warning = line
			}
		}
		if warning == "" {
			t.Fatalf("no warning:\n%s", logs)
		}
		return warning
	}
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("a confirmed state", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), time.Minute, false)
			logs := &lockedBuffer{}
			h.watched, h.logs = true, logs
			c, _ := h.open(t, true)
			pod := h.sees(t, loom.ResourceRunning)
			h.quiet(t)
			h.backend.Wedge(pod.Outside)
			h.backend.DisconnectWatchers() // has everything probed
			h.sees(t, loom.ResourceUnknown)
			if p := h.pod(t, c); p.LastConfirmedAt == nil {
				t.Fatalf("nothing was confirmed: %+v", p)
			}
			if line := warned(t, logs, stands); !strings.Contains(line, " confirmed=2") { // a time
				t.Fatalf("does not say when: %s", line)
			}
		})

		t.Run("none", func(t *testing.T) {
			h := newHeldLease(t, apart(t, store), 2*time.Second, false)
			logs := &lockedBuffer{}
			h.logs = logs
			// The first controller dies once the instance is created, and the
			// next one finds it and cannot learn its state.
			blocked := make(chan *loomtest.FakeStartBarrier, 1)
			h.backend.start = func(ctx context.Context, _ int, key loom.ResourceKey, spec json.RawMessage) (loom.ResourceHandle, error) {
				b := h.backend.AfterCreate(key, true)
				blocked <- b
				defer h.backend.blocks(ctx, false)()
				return h.backend.FakeDriver.Start(ctx, key, spec)
			}
			_, kill := h.open(t, true)
			barrier := await(t, h, "the start", blocked)
			defer barrier.Release()
			<-barrier.Reached
			kill()
			outside := h.backend.key(t).Name
			h.backend.Wedge(outside)
			c := h.client(t, true)
			h.start(t, c)
			h.sees(t, loom.ResourceUnknown)
			if p := h.pod(t, c); p.LastConfirmedAt != nil || p.StartedAt != nil || p.Deadline != nil {
				t.Fatalf("something was confirmed: %+v", p)
			}
			// It is probed again, and warned of once, until its loop releases it.
			before := h.backend.probes()
			h.until(t, "more probes", func() bool { return h.backend.probes() > before+2 })
			if line := warned(t, logs, never); strings.Contains(line, "confirmed=") {
				t.Fatalf("names a confirmation: %s", line)
			}
			h.say(func(ctx context.Context) error { return loom.Release(ctx, "pod") })
			h.until(t, "the release to be tried", func() bool { return strings.Contains(h.backend.log(), "stop") })
			h.backend.Unwedge(outside)
			h.until(t, "the release", func() bool { return h.pod(t, c).Status == loom.ResourceReleased })
			warned(t, logs, never)
		})
	})
}

// quietAfterLoss waits for the first failed try to subscribe again, so that
// the probes made at the disconnection itself are over.
func (h *heldLease) quietAfterLoss(t *testing.T) {
	t.Helper()
	h.until(t, "a failed try", func() bool { return h.backend.subscriptions() == 2 })
	h.pass(t, loom.LoopSoon/2)
}

type nodeState struct{}

func (*nodeState) Fold(string, any) error { return nil }

type openNode struct{ loom.CommandBase }

func (*openNode) LoomCommand() string { return "OpenNode" }

type nodeOpened struct{}

func (*nodeOpened) LoomEvent() string { return "NodeOpened" }

func TestAParkedLoopKeepsItsResources(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, c := range []struct {
			name string
			drop bool
		}{{"a watched exit", false}, {"an exit found by the periodic probe", true}} {
			t.Run(c.name, func(t *testing.T) {
				h := newHeldLease(t, apart(t, store), time.Minute, false)
				h.watched = true
				h.patience = 100 * time.Second // more than a LoopEvery
				node := loom.CommandBase{Namespace: h.base.Namespace, AggregateID: uuid.New()}
				var restart atomic.Bool
				h.extend = func(r *loom.Registry) {
					lease := r.Aggregates[0]
					lease.Resources = append(lease.Resources, loom.ResourceDef{Name: "egress", Driver: "fake", StartTimeout: h.timeout, StopTimeout: time.Second})
					lease.Parent = &loom.ParentDef{Aggregate: "Node", ID: func(loom.AggregateState) any { return node.AggregateID }}
					r.Events = append(r.Events, &loom.EventDef{Name: "NodeOpened", SchemaVersion: 1, New: func() any { return &nodeOpened{} }})
					r.Aggregates = append(r.Aggregates, &loom.AggregateDef{
						Name: "Node", NewState: func() loom.AggregateState { return &nodeState{} },
						Look: func(ctx context.Context) ([]loom.Command, error) {
							for _, child := range loom.LookingAt(ctx).Children {
								if child.Parked && restart.Load() {
									loom.RestartChild(ctx, child.ChildRef)
								}
							}
							loom.LookAgain(ctx, 200*time.Millisecond)
							return nil, nil
						},
						Commands: []*loom.CommandDef{{
							Name: "OpenNode", New: func() loom.Command { return &openNode{} }, Emits: []string{"NodeOpened"},
							Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) {
								return []any{&nodeOpened{}}, nil
							},
						}},
					})
				}
				spec := loomtest.FakeResourceSpec{Template: "job"}
				holdBoth := func(ctx context.Context) error {
					return errors.Join(loom.Hold(ctx, "egress", spec), loom.Hold(ctx, "pod", spec))
				}
				h.say(holdBoth)
				cl, _ := h.open(t, true)
				if err := cl.Dispatch(t.Context(), &openNode{node}); err != nil {
					t.Fatal(err)
				}
				pod := h.sees(t, loom.ResourceRunning)
				h.until(t, "both to run", func() bool {
					h.mu.Lock()
					defer h.mu.Unlock()
					egress, _ := h.told.Resource("egress")
					return egress.Status == loom.ResourceRunning
				})
				h.heard(t, "started", "started")

				h.say(func(context.Context) error {
					return &loom.WorkflowFailure{Class: loom.FailureDependency, Code: "broken", Remedy: "fix the look"}
				})
				h.until(t, "the lease to park", func() bool {
					due, ok, err := cl.LoopDue(t.Context(), "Lease", h.base.Namespace, h.base.AggregateID)
					return err == nil && ok && due.Parked
				})
				h.quiet(t)
				looks := func() int { h.mu.Lock(); defer h.mu.Unlock(); return h.looks }
				parked := looks()
				if c.drop {
					h.backend.FaultWatch(loomtest.FakeWatchDropNext)
				}
				h.backend.Kill(pod.Outside, 9)
				h.until(t, "the exit to be recorded", func() bool {
					for _, a := range h.attempts(t, cl) {
						if a.Name == "pod" && a.Status == loom.ResourceExited {
							return len(a.Notes) == 1 && a.Notes[0].What == loom.ResourceExited
						}
					}
					return false
				})
				h.pass(t, loom.LoopSoon)
				if n := looks(); n != parked {
					t.Fatalf("%d looks at a parked loop", n-parked)
				}

				var mu sync.Mutex
				var after []loom.Looking
				h.say(func(ctx context.Context) error {
					mu.Lock()
					defer mu.Unlock()
					after = append(after, loom.LookingAt(ctx))
					return holdBoth(ctx)
				})
				restart.Store(true)
				h.more(t, 5)
				mu.Lock()
				first := after[0]
				mu.Unlock()
				if len(first.ResourceNotes) != 1 || first.ResourceNotes[0].Name != "pod" || first.ResourceNotes[0].What != loom.ResourceExited ||
					first.ResourceNotes[0].ExitCode == nil || *first.ResourceNotes[0].ExitCode != 9 {
					t.Fatalf("the first look was told %+v", first.ResourceNotes)
				}
				if egress, _ := first.Resource("egress"); egress.Status != loom.ResourceRunning || egress.Attempt != 1 {
					t.Fatalf("the sibling is %+v", egress)
				}
				h.heard(t, "started", "started", "exited")
				h.backend.mu.Lock()
				keys := slices.Clone(h.backend.keys)
				h.backend.mu.Unlock()
				if len(keys) != 2 || keys[0] == keys[1] {
					t.Fatalf("started %+v, want each once", keys)
				}
				for _, key := range keys {
					if got := h.backend.Counts(key); got.Creations != 1 || got.Stops != 0 {
						t.Fatalf("%s: %+v", key.Name, got)
					}
				}
			})
		}
	})
}
