package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/mesh"
)

func TestWorkflowW08SignedTakeReplacesQueueDeadline(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := newItemRig(t, workflowClient(t, store))
		var ask AgentAsk
		// Use the public wire shape so this regression also runs against
		// a runtime that predates timing support.
		if err := json.Unmarshal([]byte(`{"timeouts":{"queue":120000000000,"run":20000000000,"overall":300000000000}}`), &ask); err != nil {
			t.Fatal(err)
		}
		r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return nil, AskAgent(ctx, "build", ask)
		}
		r.poll()
		queued := r.pending("build")
		if err := r.deliver(queued, queued.JobID, mesh.EventJobTaken, nil); err != nil {
			t.Fatal(err)
		}
		r.restart()
		running := r.pending("build")
		if !running.Deadline.Before(queued.Deadline) || running.Deadline.After(queued.AskedAt.Add(30*time.Second)) {
			t.Fatalf("signed take did not replace queue deadline with runtime deadline: queued=%s running=%s",
				queued.Deadline, running.Deadline)
		}
		if running.Timing.Limit != AgentRunLimit || running.Timing.StartedAt == nil ||
			!running.Deadline.Equal(running.Timing.StartedAt.Add(20*time.Second)) ||
			!running.Timing.OverallDeadline.Equal(queued.Timing.OverallDeadline) {
			t.Fatalf("runtime clock: %+v", running.Timing)
		}
	})
}

func TestWorkflowW08SignedTakeAcknowledgesMissingWait(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, state := range []string{"look_done", "active_without_wait"} {
			t.Run(state, func(t *testing.T) {
				ctx := t.Context()
				r := w08Request(t, store, AgentTimeouts{Queue: 2 * time.Minute, Run: 20 * time.Second, Overall: time.Hour})
				r.poll()
				queued := r.pending("build")
				target := ChildRef{queued.Aggregate, queued.Namespace, queued.ID}
				wait := AgentWait(queued.Name)
				// Public wait APIs preserve managed waits. Model a missing wait
				// with the internal removal path, leaving the request open.
				if err := r.c.changeWaits(ctx, target.Aggregate, target.Namespace, target.ID, false, func(s LoopState) (LoopState, bool) {
					return s.WaitEnded(wait)
				}); err != nil {
					t.Fatal(err)
				}
				if state == "look_done" {
					r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
						LookDone(ctx)
						return nil, nil
					}
					r.wake()
				}
				due, active := w04Due(t, r.c, target)
				if active != (state == "active_without_wait") || holdsWait(due.Waits, wait) {
					t.Fatalf("expected %s with no agent wait: active=%t waits=%+v", state, active, due.Waits)
				}
				start := AgentObservation{Kind: AgentStarted, Attempt: queued.Attempt, JobID: queued.JobID}
				if ok, err := r.c.ObserveAgent(ctx, target.Aggregate, target.Namespace, target.ID, queued.Name, start); ok || !errors.Is(err, ErrWorkflowInactive) {
					t.Fatalf("direct start: accepted=%t err=%v, want ErrWorkflowInactive", ok, err)
				}
				offer, ok := r.m.Offer(queued.JobID)
				if !ok {
					t.Fatalf("missing offer for %s", queued.JobID)
				}
				body, err := json.Marshal(mesh.JobChange{Seq: 1, Event: mesh.EventJobTaken, Job: mesh.JobRef{ID: queued.JobID, Refs: offer.Refs}})
				if err != nil {
					t.Fatal(err)
				}
				for delivery := 1; delivery <= 2; delivery++ {
					req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/hooks/mesh", bytes.NewReader(body))
					req.Header.Set(mesh.HeaderSignature, mesh.Sign(r.m.Secret, body))
					req.Header.Set(mesh.HeaderEvent, mesh.EventJobTaken)
					rec := httptest.NewRecorder()
					r.c.MeshHook().ServeHTTP(rec, req)
					if rec.Code != http.StatusOK {
						t.Errorf("signed job.taken delivery %d: HTTP %d, want 200: %s", delivery, rec.Code, rec.Body.String())
					}
					if delivery == 1 {
						r.restart()
					}
					after, exists := w04Due(t, r.c, target)
					if exists != active || !after.NextLook.Equal(due.NextLook) || !reflect.DeepEqual(after.LoopState, due.LoopState) {
						t.Fatalf("delivery %d changed loop state: before=%+v after=%+v", delivery, due, after)
					}
					if after := r.agent("build"); !reflect.DeepEqual(after, queued) || len(r.m.Offers()) != 1 {
						t.Fatalf("delivery %d changed the request or job: before=%+v after=%+v", delivery, queued, after)
					}
				}
				if err := r.deliver(queued, queued.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(`{"ok":true}`)}); err != nil {
					t.Fatal(err)
				}
				if after := r.agent("build"); after.Status != AgentFinished || after.JobID != queued.JobID || len(r.m.Offers()) != 1 {
					t.Fatalf("terminal hook did not settle the original job: %+v", after)
				}
			})
		}
	})
}

func w08Request(t *testing.T, store string, limits AgentTimeouts) *itemRig {
	t.Helper()
	r := newItemRig(t, workflowClient(t, store))
	r.c.log = slog.New(slog.DiscardHandler)
	r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
		return nil, AskAgent(ctx, "build", AgentAsk{Timeouts: &limits})
	}
	return r
}

func w08Observe(t *testing.T, r *itemRig, a *AgentRecord, kind AgentObservationKind, seq int64, want bool) {
	t.Helper()
	ok, err := r.c.ObserveAgent(t.Context(), a.Aggregate, a.Namespace, a.ID, a.Name, AgentObservation{
		Attempt: a.Attempt, JobID: a.JobID, Kind: kind, Sequence: seq,
	})
	if err != nil || ok != want {
		t.Fatalf("%s sequence %d: accepted=%t want %t err=%v", kind, seq, ok, want, err)
	}
}

// Rebase the relevant test clock without waiting on wall time, preserving
// the same durable agent/wait boundary the runner consumes.
func w08Rebase(t *testing.T, r *itemRig, a *AgentRecord) {
	t.Helper()
	a.setAgentDeadline()
	raw, err := json.Marshal(a.Timing)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	tx, err := r.c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `UPDATE loom_agents SET timing=$1, asked_at=$2, deadline=$3 WHERE aggregate_id=$4 AND name=$5`,
		raw, a.AskedAt, a.Deadline, a.ID, a.Name); err != nil {
		t.Fatal(err)
	}
	if err := r.c.changeWaitsTx(ctx, tx, a.Aggregate, a.Namespace, a.ID, false, func(s LoopState) (LoopState, bool) {
		return s.Waited(Wait{Name: AgentWait(a.Name), Owner: AgentOwner, Deadline: a.Deadline}), false
	}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// Run between the persisted claim and turn entry. Keep the real lease
// check and substitute only the turn's time to cross a deadline without sleeps.
type w08TurnClock struct {
	Storage
	at func() time.Time
}

func (s w08TurnClock) QueryRow(ctx context.Context, q string, args ...any) ScanRow {
	if strings.Contains(q, "SELECT clock_timestamp() FROM loom_loop_due") {
		q = strings.Replace(q, "SELECT clock_timestamp() FROM", "SELECT $6::timestamptz FROM", 1)
		args = append(args, s.at())
	}
	return s.Storage.QueryRow(ctx, q, args...)
}

func w08StoreTime(t *testing.T, c *Client) time.Time {
	t.Helper()
	at, err := c.agentClock(t.Context(), c.db)
	if err != nil {
		t.Fatal(err)
	}
	return at
}

func TestWorkflowW08ClaimSnapshotDeadline(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, tc := range []struct {
			name string
			kind AgentObservationKind
			// Whether the old deadline is also due at the turn's clock.
			oldDue bool
		}{
			{"extended_heartbeat", AgentHeartbeat, true},
			{"shortened_both_due", AgentStarted, true},
			{"shortened_only_new_due", AgentStarted, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				const queue, heartbeat, runtime = 2 * time.Minute, time.Minute, 5 * time.Second
				limits := AgentTimeouts{Queue: queue, Run: runtime, Overall: 5 * time.Minute}
				extended := tc.kind == AgentHeartbeat
				if extended {
					limits.Run, limits.Heartbeat = 0, heartbeat
				}
				r := w08Request(t, store, limits)
				r.poll()
				a := r.pending("build")
				nearDeadline := w08StoreTime(t, r.c).Add(20 * time.Second)
				if extended {
					w08Observe(t, r, a, AgentStarted, 0, true)
					a = r.pending("build")
					started := nearDeadline.Add(-heartbeat)
					a.AskedAt, a.Timing.StartedAt = started, &started
					w08Rebase(t, r, a)
				} else if tc.oldDue {
					a.AskedAt = nearDeadline.Add(-queue)
					w08Rebase(t, r, a)
				}
				old := r.pending("build")
				name := AgentWait(old.Name)
				var observed Looking
				r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
					observed = LookingAt(ctx)
					return nil, nil
				}
				var committed *AgentRecord
				db := r.c.db
				r.c.db = w08TurnClock{Storage: db, at: func() time.Time {
					w08Observe(t, r, old, tc.kind, 1, true)
					committed = r.pending("build")
					turnAt := old.Deadline
					if !tc.oldDue {
						turnAt = committed.Deadline
					}
					if extended != committed.Deadline.After(turnAt) || tc.oldDue != !old.Deadline.After(turnAt) ||
						committed.Deadline.Equal(old.Deadline) {
						t.Fatalf("unexpected fixture deadlines: old=%s committed=%s turn=%s", old.Deadline, committed.Deadline, turnAt)
					}
					return turnAt
				}}
				r.wake()
				r.c.db = db
				if committed == nil || observed.At.IsZero() {
					t.Fatal("observation did not commit before the claimed look")
				}
				expired, expiry := observed.ExpiredWait(name)
				if extended {
					if expiry || len(observed.Waiting) != 1 || observed.Waiting[0].Name != name ||
						!observed.Waiting[0].Deadline.Equal(committed.Deadline) {
						t.Fatalf("extended agent wait: waiting=%+v expired=%+v want pending at %s", observed.Waiting, observed.Expired, committed.Deadline)
					}
				} else if !expiry || !expired.Deadline.Equal(committed.Deadline) || holdsWait(observed.Waiting, name) {
					t.Fatalf("shortened agent wait: waiting=%+v expired=%+v want expiry at %s", observed.Waiting, observed.Expired, committed.Deadline)
				}
				r.restart()
				after := r.agent("build")
				reason, cancelled := r.m.Cancelled(old.JobID)
				if after.Attempt != old.Attempt || after.JobID != old.JobID || len(r.m.Offers()) != 1 ||
					!after.Deadline.Equal(committed.Deadline) || !after.Timing.OverallDeadline.Equal(old.Timing.OverallDeadline) {
					t.Fatalf("claimed turn changed the job or its budget: %+v", after)
				}
				if extended {
					r.pending("build")
					if cancelled {
						t.Fatalf("renewed job was cancelled: %s", reason)
					}
					return
				}
				d, exists := w04Due(t, r.c, ChildRef{old.Aggregate, old.Namespace, old.ID})
				if !exists || holdsWait(d.Waits, name) || after.Status != AgentExpired || after.EndedAt == nil ||
					!after.EndedAt.Equal(observed.At) || after.Failure().Code != string(AgentRunLimit) ||
					!cancelled || !strings.Contains(reason, string(AgentRunLimit)) {
					t.Fatalf("shortened wait did not expire: status=%s waits=%+v ended=%v cancel=%q", after.Status, d.Waits, after.EndedAt, reason)
				}
			})
		}
	})
}

func TestWorkflowW08AskUsesOpeningStoreClock(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		const queue, overall = time.Minute, 5 * time.Minute
		r := w08Request(t, store, AgentTimeouts{Queue: queue, Overall: overall})
		open := func() *AgentRecord {
			before := w08StoreTime(t, r.c)
			db := r.c.db
			// Simulate a turn whose initial sample is older than the store
			// time at the ask. The insert and observations use the real store.
			r.c.db = w08TurnClock{Storage: db, at: func() time.Time { return before.Add(-2 * time.Minute) }}
			r.wake()
			r.c.db = db
			after := w08StoreTime(t, r.c)
			a := r.agent("build")
			if a.AskedAt.Before(before) || a.AskedAt.After(after) {
				t.Fatalf("asked_at was outside the opening store-clock window: got %s want [%s, %s]", a.AskedAt, before, after)
			}
			if !a.Deadline.Equal(a.AskedAt.Add(queue)) || !a.Timing.AnswerDeadline.Equal(a.AskedAt.Add(10*time.Minute)) {
				t.Fatalf("queue and SDL deadlines did not start at the ask: %+v", a)
			}
			return r.pending("build")
		}
		first := open()
		if !first.Timing.OverallDeadline.Equal(first.AskedAt.Add(overall)) {
			t.Fatalf("new operation did not get the full overall budget: %+v", first.Timing)
		}
		w08Observe(t, r, first, AgentStarted, 0, true)
		started := r.pending("build")
		if started.ElapsedAt(w08StoreTime(t, r.c)).QueueAge >= queue {
			t.Fatalf("immediate start consumed the queue budget: %+v", started.Timing)
		}
		if err := r.deliver(first, first.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFailed, Cause: "work"}); err != nil {
			t.Fatal(err)
		}
		r.restart()
		retry := open()
		if retry.Attempt != first.Attempt+1 || !retry.Timing.OverallDeadline.Equal(first.Timing.OverallDeadline) || len(r.m.Offers()) != 2 {
			t.Fatalf("retry changed its overall budget after restart: %+v", retry)
		}
	})
}

func TestWorkflowW08QueueTimeoutRequiresProviderEndBeforeRetry(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := w08Request(t, store, AgentTimeouts{Queue: time.Minute, Overall: 5 * time.Minute})
		r.m.cancelErr = errors.New("synthetic cancellation unavailable")
		r.poll()
		queued := r.pending("build")
		overall := queued.Timing.OverallDeadline
		if queued.Timing.Limit != AgentQueueLimit || !queued.Deadline.Equal(queued.AskedAt.Add(time.Minute)) {
			t.Fatalf("queue budget: %+v", queued)
		}
		r.restart()
		r.wake()
		queued = r.pending("build")
		queued.AskedAt = nowUTC().Add(-2 * time.Minute).Truncate(time.Microsecond)
		w08Rebase(t, r, queued)
		r.poll() // no worker, no notification, failed best-effort cancel
		expired := r.agent("build")
		due, _, err := r.c.LoopDue(t.Context(), expired.Aggregate, expired.Namespace, expired.ID)
		if err != nil || !due.Parked || due.Failure == nil || due.Failure.Code != "agent_termination_unconfirmed" ||
			expired.Status != AgentExpired || expired.Timing.RemoteEnded || expired.Failure().Code != string(AgentQueueLimit) ||
			len(r.m.Offers()) != 1 || len(r.m.keys) != 1 {
			t.Fatalf("queue timeout or hold: agent=%+v failure=%v loop=%+v err=%v", expired, expired.Failure(), due, err)
		}
		if got := expired.ElapsedAt(overall).QueueAge; got != time.Minute {
			t.Fatalf("queue age at expiry = %s, want %s", got, time.Minute)
		}
		if err := r.deliver(expired, expired.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndCancelled}); err != nil {
			t.Fatal(err)
		}
		if err := r.deliver(expired, expired.JobID, mesh.EventJobTaken, nil); err != nil {
			t.Fatal(err)
		}
		r.restart()
		pollWorkflow(t, r.c, 1, 0)
		reconciled := r.agent("build")
		if reconciled.Status != AgentExpired || reconciled.Outcome != nil || !reconciled.Timing.RemoteEnded {
			t.Fatalf("late hook rewrote the timeout or lost terminal evidence: %+v", reconciled)
		}
		// The product explicitly resumes and retries, even if it supplies
		// different limits. The remaining operation budget is immutable.
		r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return nil, AskAgent(ctx, "build", AgentAsk{Timeouts: &AgentTimeouts{Queue: time.Hour, Overall: time.Hour}})
		}
		if err := r.c.EndWait(t.Context(), expired.Aggregate, expired.Namespace, expired.ID, LoopParkedWait); err != nil {
			t.Fatal(err)
		}
		r.poll()
		retry := r.pending("build")
		if retry.Attempt != 2 || retry.JobID == expired.JobID || !retry.Timing.OverallDeadline.Equal(overall) ||
			retry.Ask.Timeouts.Queue != time.Minute || len(r.m.Offers()) != 2 {
			t.Fatalf("retry reset the budget or replaced the wrong job: %+v", retry)
		}
		w08Observe(t, r, expired, AgentProgress, 10, false)
	})
}

func TestWorkflowW08NewOperationAfterSuccessfulFinish(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := w08Request(t, store, AgentTimeouts{Queue: time.Minute, Overall: 5 * time.Minute})
		r.poll()
		first := r.pending("build")
		overall := first.Timing.OverallDeadline
		if err := r.deliver(first, first.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFailed, Cause: "work"}); err != nil {
			t.Fatal(err)
		}

		limits := AgentTimeouts{Queue: 2 * time.Minute, Overall: 6 * time.Minute}
		r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return nil, AskAgent(ctx, "build", AgentAsk{Timeouts: &limits})
		}
		r.restart()
		r.poll()
		retry := r.pending("build")
		if retry.Attempt != 2 || !retry.Timing.OverallDeadline.Equal(overall) || *retry.Ask.Timeouts != *first.Ask.Timeouts {
			t.Fatalf("failed attempt did not retain its operation budget: %+v timing=%+v", retry, retry.Timing)
		}
		if err := r.deliver(retry, retry.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFinished}); err != nil {
			t.Fatal(err)
		}
		r.restart()
		r.poll()
		retry = r.pending("build")
		if retry.Attempt != 3 || !retry.Timing.OverallDeadline.Equal(overall) || *retry.Ask.Timeouts != *first.Ask.Timeouts {
			t.Fatalf("missing finalization did not retain its operation budget: %+v timing=%+v", retry, retry.Timing)
		}
		finished := &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(`{"candidate":"a"}`)}
		if err := r.deliver(retry, retry.JobID, mesh.EventJobEnded, finished); err != nil {
			t.Fatal(err)
		}
		// Model time passing between the finish and the next candidate's ask.
		// The recorded finish still precedes the old budget boundary.
		settled := r.agent("build")
		if settled.Status != AgentFinished || settled.Failure() != nil {
			t.Fatalf("provider finish was not recorded: %+v", settled)
		}
		past := nowUTC().Add(-time.Minute).Truncate(time.Microsecond)
		settled.AskedAt = past.Add(-first.Ask.Timeouts.Overall)
		settled.Timing.OverallDeadline = past
		settled.Timing.AnswerDeadline = settled.AskedAt.Add(10 * time.Minute)
		settled.setAgentDeadline()
		raw, err := json.Marshal(settled.Timing)
		if err != nil {
			t.Fatal(err)
		}
		w05Exec(t, r.c, `UPDATE loom_agents SET asked_at=$1, ended_at=$2, deadline=$3, timing=$4 WHERE aggregate_id=$5`,
			settled.AskedAt, settled.AskedAt.Add(10*time.Second), settled.Deadline, raw, settled.ID)
		r.restart()
		r.poll()
		fresh := r.agent("build")
		if fresh.Status != AgentRequested || fresh.Attempt != 4 || fresh.JobID == "" || fresh.JobID == retry.JobID || fresh.Timing == nil ||
			!fresh.Timing.OverallDeadline.Equal(fresh.AskedAt.Add(limits.Overall)) || *fresh.Ask.Timeouts != limits || len(r.m.Offers()) != 4 {
			t.Fatalf("new operation did not receive a fresh budget: status=%s attempt=%d timing=%+v offers=%d", fresh.Status, fresh.Attempt, fresh.Timing, len(r.m.Offers()))
		}
		if err := r.deliver(fresh, fresh.JobID, mesh.EventJobEnded, finished); err != nil {
			t.Fatal(err)
		}
		r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return nil, AskAgent(ctx, "build", AgentAsk{})
		}
		r.restart()
		r.poll()
		untimed := r.pending("build")
		if untimed.Attempt != 5 || untimed.Ask.Timeouts != nil || untimed.Timing != nil || len(r.m.Offers()) != 5 {
			t.Fatalf("timing was inherited by an untimed new operation: %+v", untimed)
		}
	})
}

func TestWorkflowW08ExplicitOperationAfterOverallExpiry(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := w08Request(t, store, AgentTimeouts{Overall: time.Minute})
		setLook := func(ask AgentAsk) {
			r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
				return nil, AskAgent(ctx, "build", ask)
			}
		}
		checkParked := func(code string) {
			t.Helper()
			due, ok := w04Due(t, r.c, ChildRef{"Item", "ns", r.id})
			if !ok || !due.Parked || due.Failure == nil || due.Failure.Code != code || len(r.m.Offers()) != 1 {
				t.Fatalf("expected %s and one offer: failure=%+v parked=%t offers=%d", code, due.Failure, due.Parked, len(r.m.Offers()))
			}
		}
		resume := func() {
			t.Helper()
			if err := r.c.EndWait(t.Context(), "Item", "ns", r.id, LoopParkedWait); err != nil {
				t.Fatal(err)
			}
			r.poll()
		}
		var next AgentAsk
		// Decode the public shape so this regression runs before the field exists.
		if err := json.Unmarshal([]byte(`{"operation":2,"key":"build/path","timeouts":{"overall":300000000000}}`), &next); err != nil {
			t.Fatal(err)
		}
		r.poll()
		first := r.pending("build")
		setLook(next)
		r.wake()
		if active := r.pending("build"); !reflect.DeepEqual(active, first) || len(r.m.Offers()) != 1 {
			t.Fatalf("a new operation replaced active work: %+v", active)
		}
		first.Timing.OverallDeadline = w08StoreTime(t, r.c).Add(-time.Minute)
		w08Rebase(t, r, first)
		setLook(AgentAsk{Timeouts: &AgentTimeouts{Overall: time.Hour}})
		r.poll()
		checkParked(string(AgentOverallLimit))

		setLook(next)
		resume()
		checkParked("agent_termination_unconfirmed")
		ended := &mesh.Outcome{End: mesh.EndCancelled}
		if err := r.deliver(first, first.JobID, mesh.EventJobEnded, ended); err != nil {
			t.Fatal(err)
		}
		r.restart()
		pollWorkflow(t, r.c, 1, 0) // a late hook cannot clear the parking hold
		setLook(AgentAsk{})
		resume()
		checkParked(string(AgentOverallLimit))
		setLook(next)
		db := r.c.db
		r.c.db = w08BeforeOffer{Storage: db}
		resume()
		r.c.db = db
		committed := r.agent("build")
		if committed.Status != AgentRequested || committed.Attempt != first.Attempt+1 || committed.Ask.Operation != 2 || committed.Timing == nil ||
			committed.OfferAttempts != 0 || committed.JobID != "" || len(r.m.Offers()) != 1 {
			t.Fatalf("opening the new operation did not commit before the first offer: %+v", committed)
		}
		r.restart()
		r.wake()
		second := r.pending("build")
		offers := r.m.Offers()
		if second.Attempt != first.Attempt+1 || second.Ask.Operation != 2 || second.JobID == first.JobID || second.Timing == nil || len(offers) != 2 ||
			!second.Timing.OverallDeadline.Equal(second.AskedAt.Add(5*time.Minute)) ||
			!second.Timing.OverallDeadline.Equal(committed.Timing.OverallDeadline) || second.Ask.Key != "build/path" {
			t.Fatalf("new operation did not open a distinct attempt and budget: %+v offers=%d", second, len(offers))
		}
		offer, ok := r.m.Offer(second.JobID)
		ref, hasRef := refOf(offer.Refs)
		var refs map[string]map[string]json.RawMessage
		if err := json.Unmarshal(offer.Refs, &refs); err != nil {
			t.Fatal(err)
		}
		if !ok || offer.Key != next.Key || offer.IdempotencyKey != second.IdempotencyKey(r.c.reg.Service) ||
			offer.IdempotencyKey == first.IdempotencyKey(r.c.reg.Service) || !hasRef || ref.Attempt != second.Attempt || len(refs["loom"]) != 6 {
			t.Fatalf("operation metadata changed the Mesh path, attempt ref or provider key: %+v", offer)
		}
		if err := r.deliver(first, first.JobID, mesh.EventJobEnded, ended); err != nil {
			t.Fatal(err)
		}
		if active := r.pending("build"); !reflect.DeepEqual(active, second) || len(r.m.Offers()) != 2 {
			t.Fatalf("duplicate end changed the newer operation: %+v", active)
		}
		if err := r.deliver(second, second.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFailed, Cause: "work"}); err != nil {
			t.Fatal(err)
		}
		r.restart()
		setLook(AgentAsk{Key: "build/retry", Timeouts: &AgentTimeouts{Overall: time.Hour}})
		r.poll()
		retry := r.pending("build")
		if retry.Attempt != second.Attempt+1 || retry.Ask.Operation != 2 || retry.Ask.Key != "build/retry" ||
			!retry.Timing.OverallDeadline.Equal(second.Timing.OverallDeadline) || *retry.Ask.Timeouts != *second.Ask.Timeouts || len(r.m.Offers()) != 3 {
			t.Fatalf("unnumbered retry changed the numbered operation's budget: %+v", retry)
		}
	})
}

func TestWorkflowW08ExplicitOperationReplayAfterSuccess(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := newItemRig(t, workflowClient(t, store))
		var ask AgentAsk
		if err := json.Unmarshal([]byte(`{"operation":7,"timeouts":{"overall":300000000000}}`), &ask); err != nil {
			t.Fatal(err)
		}
		r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return nil, AskAgent(ctx, "build", ask)
		}
		r.poll()
		first := r.pending("build")
		if err := r.deliver(first, first.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(`{}`)}); err != nil {
			t.Fatal(err)
		}
		r.restart()
		r.poll()
		if settled := r.agent("build"); settled.Status != AgentFinished || settled.Attempt != first.Attempt || len(r.m.Offers()) != 1 {
			t.Fatalf("replayed operation opened another attempt: status=%s attempt=%d offers=%d", settled.Status, settled.Attempt, len(r.m.Offers()))
		}
		for _, operation := range []uint64{0, 6} {
			ask.Operation = operation
			r.wake()
			if settled := r.agent("build"); settled.Status != AgentFinished || settled.Ask.Operation != 7 || len(r.m.Offers()) != 1 {
				t.Fatalf("operation %d reopened finished operation 7: %+v", operation, settled)
			}
		}
		ask = AgentAsk{Operation: 8}
		r.wake()
		fresh := r.pending("build")
		if fresh.Attempt != 2 || fresh.Ask.Operation != 8 || fresh.Timing != nil || len(r.m.Offers()) != 2 {
			t.Fatalf("new untimed operation inherited the closed budget: %+v", fresh)
		}
		if err := r.deliver(fresh, fresh.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFailed, Cause: "work"}); err != nil {
			t.Fatal(err)
		}
		ask = AgentAsk{Operation: 7}
		r.restart()
		r.poll()
		if settled := r.agent("build"); settled.Status != AgentFailed || settled.Attempt != 2 || len(r.m.Offers()) != 2 {
			t.Fatalf("a stale operation replaced failed operation 8: %+v", settled)
		}
		ask = AgentAsk{Operation: 8, Timeouts: &AgentTimeouts{Overall: time.Hour}}
		r.wake()
		retry := r.pending("build")
		if retry.Attempt != 3 || retry.Ask.Operation != 8 || retry.Timing != nil || len(r.m.Offers()) != 3 {
			t.Fatalf("a retry changed the untimed operation's limits: %+v", retry)
		}
	})
}

func TestWorkflowW08ExplicitOperationWaitsForUncertainLegacyOffer(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := newItemRig(t, workflowClient(t, store))
		var ask AgentAsk
		r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return nil, AskAgent(ctx, "build", ask)
		}
		r.m.loseReceipt = true
		r.poll()
		first := r.agent("build")
		if !first.OfferUncertain || first.JobID != "" || first.Timing != nil || len(r.m.Offers()) != 1 {
			t.Fatalf("fixture did not lose the legacy receipt: %+v", first)
		}
		if err := json.Unmarshal([]byte(`{"operation":1}`), &ask); err != nil {
			t.Fatal(err)
		}
		r.overdue(first)
		r.restart()
		r.poll()
		due, active := w04Due(t, r.c, ChildRef{first.Aggregate, first.Namespace, first.ID})
		if !active || !due.Parked || due.Failure == nil || due.Failure.Code != "agent_termination_unconfirmed" || len(r.m.Offers()) != 1 {
			t.Fatalf("uncertain offer failed to hold the new operation: failure=%+v parked=%t offers=%d", due.Failure, due.Parked, len(r.m.Offers()))
		}
		original, err := r.m.Fake.OfferJob(t.Context(), r.m.Offers()[0])
		if err != nil {
			t.Fatal(err)
		}
		first.JobID = original.JobID
		if err := r.deliver(first, first.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndCancelled}); err != nil {
			t.Fatal(err)
		}
		r.restart()
		if expired := r.agent("build"); expired.Status != AgentExpired || expired.Timing != nil || expired.Outcome != nil {
			t.Fatalf("terminal evidence changed the legacy expiry: %+v", expired)
		}
		if err := r.c.EndWait(t.Context(), first.Aggregate, first.Namespace, first.ID, LoopParkedWait); err != nil {
			t.Fatal(err)
		}
		r.m.loseReceipt = false
		r.poll()
		second := r.pending("build")
		if second.Attempt != first.Attempt+1 || second.Ask.Operation != 1 || second.JobID == first.JobID || second.Timing != nil || len(r.m.Offers()) != 2 {
			t.Fatalf("confirmed termination did not permit new untimed work: %+v", second)
		}
	})
}

func TestWorkflowW08ObserveAgentScope(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := w08Request(t, store, AgentTimeouts{Queue: time.Minute, Progress: 30 * time.Second, Overall: 5 * time.Minute})
		r.poll()
		a := r.pending("build")
		w08Observe(t, r, a, AgentStarted, 0, true)
		r.restart()
		running := r.pending("build")
		ref := ChildRef{running.Aggregate, running.Namespace, running.ID}
		due, active := w04Due(t, r.c, ref)
		if !active {
			t.Fatal("fixture has no active loop")
		}
		other, err := New(Config{DB: r.c.pool, SQLitePath: r.c.sqlitePath, Registry: &Registry{Service: "other-workflow"}, Generation: -1})
		if err != nil {
			t.Fatal(err)
		}
		if s, ok := other.db.(*sqliteStorage); ok {
			t.Cleanup(func() { s.db.Close() })
		}
		for _, tc := range []struct {
			name, jobID string
			target      ChildRef
			client      *Client
		}{
			{"namespace", running.JobID, ChildRef{ref.Aggregate, "other-namespace", ref.ID}, r.c},
			{"service", running.JobID, ref, other},
			{"aggregate", running.JobID, ChildRef{"Other", ref.Namespace, ref.ID}, r.c},
			{"id", running.JobID, ChildRef{ref.Aggregate, ref.Namespace, uuid.New()}, r.c},
			{"job", "other-job", ref, r.c},
		} {
			t.Run(tc.name, func(t *testing.T) {
				obs := AgentObservation{Attempt: running.Attempt, JobID: tc.jobID, Kind: AgentProgress, Sequence: 1}
				if accepted, err := tc.client.ObserveAgent(t.Context(), tc.target.Aggregate, tc.target.Namespace, tc.target.ID, running.Name, obs); err != nil || accepted {
					t.Fatalf("out-of-scope observation: accepted=%t err=%v", accepted, err)
				}
				after, exists := w04Due(t, r.c, ref)
				if !exists || !after.NextLook.Equal(due.NextLook) || !reflect.DeepEqual(after.LoopState, due.LoopState) ||
					!reflect.DeepEqual(r.agent("build"), running) {
					t.Fatal("out-of-scope observation changed the request or loop")
				}
			})
		}
		w08Observe(t, r, running, AgentProgress, 1, true)
		if got := r.pending("build").Timing.ProgressSequence; got != 1 {
			t.Fatalf("valid observation did not update its scope: progress sequence %d", got)
		}
	})
}

func TestWorkflowW08UnfamiliarTerminalEnd(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, late := range []bool{false, true} {
			phase := "before_deadline"
			if late {
				phase = "after_expiry"
			}
			t.Run(phase, func(t *testing.T) {
				r := w08Request(t, store, AgentTimeouts{Queue: time.Minute, Overall: 5 * time.Minute})
				r.poll()
				a := r.pending("build")
				if late {
					a.AskedAt = nowUTC().Add(-2 * time.Minute).Truncate(time.Microsecond)
					w08Rebase(t, r, a)
					r.poll()
				}
				end := &mesh.Outcome{End: "future_terminal_value", Result: json.RawMessage(`{"candidate":"a"}`)}
				if err := r.deliver(a, "different-job", mesh.EventJobEnded, end); err != nil {
					t.Fatal(err)
				}
				if err := r.deliver(a, a.JobID, mesh.EventJobEnded, &mesh.Outcome{}); err != nil {
					t.Fatal(err)
				}
				before := r.agent("build")
				if before.Timing.RemoteEnded || before.Outcome != nil || (!late && before.Status != AgentRequested) || (late && before.Status != AgentExpired) {
					t.Fatalf("wrong-job or incomplete hook changed the attempt: %+v", before)
				}
				if err := r.deliver(a, a.JobID, mesh.EventJobEnded, end); err != nil {
					t.Fatal(err)
				}
				r.restart()
				after := r.agent("build")
				if late {
					if after.Status != AgentExpired || !after.Timing.RemoteEnded || after.Outcome != nil || after.Failure().Code != string(AgentQueueLimit) {
						t.Fatalf("unfamiliar late terminal end was lost or admitted its result: status=%s remote_ended=%t outcome=%+v", after.Status, after.Timing.RemoteEnded, after.Outcome)
					}
					if err := r.c.EndWait(t.Context(), a.Aggregate, a.Namespace, a.ID, LoopParkedWait); err != nil {
						t.Fatal(err)
					}
				} else if after.Status != AgentFailed || after.Outcome == nil || after.Outcome.End != end.End || after.Failure().Class != FailureInvalidResult {
					t.Fatalf("unfamiliar terminal end did not settle as invalid: status=%s outcome=%+v", after.Status, after.Outcome)
				}
				r.poll()
				retry := r.pending("build")
				if err := r.deliver(a, a.JobID, mesh.EventJobEnded, end); err != nil {
					t.Fatal(err)
				}
				if current := r.pending("build"); retry.Attempt != 2 || retry.JobID == a.JobID || current.JobID != retry.JobID ||
					!current.Timing.OverallDeadline.Equal(a.Timing.OverallDeadline) || len(r.m.Offers()) != 2 {
					t.Fatalf("replay changed the retry or its budget: %+v", current)
				}
			})
		}
	})
}

func TestWorkflowW08HeartbeatsCannotHideFrozenProgress(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := w08Request(t, store, AgentTimeouts{
			Queue: time.Minute, Run: 4 * time.Minute, Heartbeat: 30 * time.Second, Progress: time.Minute, Overall: 5 * time.Minute,
		})
		r.poll()
		a := r.pending("build")
		w08Observe(t, r, a, AgentProgress, 1, false)
		w08Observe(t, r, a, AgentStarted, 0, true)
		a = r.pending("build")
		if a.Timing.Limit != AgentHeartbeatLimit {
			t.Fatalf("heartbeat must start at take: %+v", a.Timing)
		}
		w08Observe(t, r, a, AgentProgress, 1, true)
		w08Observe(t, r, a, AgentHeartbeat, 1, true)
		a = r.pending("build")
		if a.Timing.LastHeartbeat == nil || a.Timing.LastProgress == nil {
			t.Fatalf("missing clocks: %+v", a.Timing)
		}
		frozen := nowUTC().Add(-45 * time.Second).Truncate(time.Microsecond)
		a.AskedAt, a.Timing.StartedAt, a.Timing.LastProgress = frozen, &frozen, &frozen
		w08Rebase(t, r, a)
		if a.Timing.Limit != AgentProgressLimit {
			t.Fatalf("heartbeat failed to move its own limit: %+v", a.Timing)
		}
		r.restart()
		for seq := int64(2); seq <= 5; seq++ {
			w08Observe(t, r, a, AgentHeartbeat, seq, true)
		}
		w08Observe(t, r, a, AgentProgress, 1, false)
		w08Observe(t, r, a, AgentHeartbeat, 4, false)
		if err := r.deliver(a, a.JobID, mesh.EventJobTaken, nil); err != nil {
			t.Fatal(err)
		}
		live := r.pending("build")
		if !live.Deadline.Equal(a.Deadline) || !live.Timing.StartedAt.Equal(frozen) || !live.Timing.LastProgress.Equal(frozen) ||
			live.Timing.HeartbeatSequence != 5 || live.Timing.ProgressSequence != 1 {
			t.Fatalf("a renewal, duplicate, or retake rewrote the progress clock: %+v", live.Timing)
		}
		w08Observe(t, r, live, AgentProgress, 2, true)
		advanced := r.pending("build")
		if !advanced.Deadline.After(live.Deadline) || advanced.Timing.Limit != AgentHeartbeatLimit ||
			!advanced.Timing.LastHeartbeat.Equal(*live.Timing.LastHeartbeat) {
			t.Fatalf("recording product progress did not move only its clock: %+v", advanced.Timing)
		}
		live = advanced
		past := nowUTC().Add(-61 * time.Second).Truncate(time.Microsecond)
		heartbeat := past.Add(50 * time.Second)
		live.Timing.LastProgress = &past
		live.Timing.StartedAt = &past
		live.Timing.LastHeartbeat = &heartbeat
		live.AskedAt = past
		w08Rebase(t, r, live)
		r.restart()
		w08Observe(t, r, live, AgentProgress, 3, false)
		w08Observe(t, r, live, AgentHeartbeat, 6, false)
		var expiredWait bool
		r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			_, expiredWait = LookingAt(ctx).ExpiredWait(AgentWait("build"))
			LookDone(ctx)
			return nil, nil
		}
		r.poll()
		expired := r.agent("build")
		elapsed := expired.ElapsedAt(nowUTC())
		if !expiredWait || expired.Status != AgentExpired || expired.Failure().Code != string(AgentProgressLimit) ||
			*elapsed.ProgressSilence != time.Minute || *elapsed.HeartbeatSilence != 10*time.Second || len(r.m.Offers()) != 1 ||
			!expired.Timing.OverallDeadline.Equal(a.Timing.OverallDeadline) {
			t.Fatalf("frozen step: agent=%+v timing=%+v elapsed=%+v expiredWait=%t", expired, expired.Timing, elapsed, expiredWait)
		}
		if reason, ok := r.m.Cancelled(expired.JobID); !ok || !strings.Contains(reason, string(AgentProgressLimit)) {
			t.Fatalf("cancellation reason %q exists=%t", reason, ok)
		}
	})
}

type w08BeforeOffer struct{ Storage }

func (s w08BeforeOffer) Exec(ctx context.Context, q string, args ...any) (CommandTag, error) {
	if strings.Contains(q, "SET offer_attempts=offer_attempts+1") {
		return nil, errors.New("interrupted before offer reservation")
	}
	return s.Storage.Exec(ctx, q, args...)
}

func TestWorkflowW08RestartAfterRequestCommitBeforeOffer(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := w08Request(t, store, AgentTimeouts{Queue: 45 * time.Second, Overall: time.Minute})
		db := r.c.db
		r.c.db = w08BeforeOffer{Storage: db}
		r.poll()
		r.c.db = db
		a := r.agent("build")
		due, ok := w04Due(t, r.c, ChildRef{a.Aggregate, a.Namespace, a.ID})
		if !ok || a.OfferAttempts != 0 || a.JobID != "" || len(r.m.keys) != 0 ||
			!due.NextLook.Equal(a.AskedAt.Add(agentOfferDelay(1))) || !due.NextLook.Before(a.Deadline) {
			t.Fatalf("interrupted offer had no durable recovery timer: agent=%+v loop=%+v", a, due)
		}
		r.restart()
		// Move just the persisted schedule past the test clock.
		w05Exec(t, r.c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, nowUTC().Add(-time.Second), a.ID)
		r.poll()
		recovered := r.pending("build")
		if recovered.Attempt != a.Attempt || recovered.OfferAttempts != 1 || !recovered.Deadline.Equal(a.Deadline) ||
			!recovered.Timing.OverallDeadline.Equal(a.Timing.OverallDeadline) || len(r.m.Offers()) != 1 {
			t.Fatalf("restart did not submit the original request: %+v", recovered)
		}
	})
}

func TestWorkflowW08ObservationCommitFailureAndReplay(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := w08Request(t, store, AgentTimeouts{Queue: time.Minute, Heartbeat: 20 * time.Second, Overall: time.Hour})
		r.poll()
		a := r.pending("build")
		db := r.c.db
		fault := &w04FaultStore{Storage: db, match: func(q string, _ []any) bool {
			return strings.Contains(q, "SET waits=$5")
		}}
		r.c.db = fault
		err := r.deliver(a, a.JobID, mesh.EventJobTaken, nil)
		r.c.db = db
		if err == nil || !fault.injected {
			t.Fatalf("injected wait write failed=%t err=%v", fault.injected, err)
		}
		r.restart()
		if queued := r.pending("build"); queued.Timing.StartedAt != nil || !queued.Deadline.Equal(a.Deadline) {
			t.Fatalf("failed observation leaked timing: %+v", queued.Timing)
		}
		if err := r.deliver(a, a.JobID, mesh.EventJobTaken, nil); err != nil {
			t.Fatal(err)
		}
		db = r.c.db
		fault = &w04FaultStore{Storage: db, loseAck: true, match: func(q string, _ []any) bool {
			return strings.Contains(q, "SET timing=$7, deadline=$8")
		}}
		r.c.db = fault
		ok, err := r.c.ObserveAgent(t.Context(), a.Aggregate, a.Namespace, a.ID, a.Name, AgentObservation{
			Attempt: a.Attempt, JobID: a.JobID, Kind: AgentHeartbeat, Sequence: 7,
		})
		r.c.db = db
		if ok || err == nil || !fault.injected {
			t.Fatalf("lost commit reply: accepted=%t injected=%t err=%v", ok, fault.injected, err)
		}
		r.restart()
		committed := r.pending("build")
		w08Observe(t, r, a, AgentHeartbeat, 7, false)
		w08Observe(t, r, a, AgentHeartbeat, 6, false)
		fakeTarget := *a
		fakeTarget.Namespace = "other"
		w08Observe(t, r, &fakeTarget, AgentHeartbeat, 8, false)
		fakeTarget.Namespace, fakeTarget.JobID = a.Namespace, "different-job"
		w08Observe(t, r, &fakeTarget, AgentHeartbeat, 8, false)
		replayed := r.pending("build")
		if replayed.Timing.HeartbeatSequence != 7 || !replayed.Deadline.Equal(committed.Deadline) ||
			!replayed.Timing.LastHeartbeat.Equal(*committed.Timing.LastHeartbeat) {
			t.Fatalf("replay extended heartbeat: committed=%+v replayed=%+v", committed.Timing, replayed.Timing)
		}
	})
}

func TestWorkflowW08SignedStartResolvesLostOfferReceipt(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := w08Request(t, store, AgentTimeouts{Queue: time.Minute, Run: time.Minute, Overall: 5 * time.Minute})
		r.m.loseReceipt = true
		r.poll()
		a := r.agent("build")
		if !a.OfferUncertain || a.JobID != "" || len(r.m.Offers()) != 1 {
			t.Fatalf("fixture did not lose acceptance receipt: %+v", a)
		}
		// The provider took the already submitted job while Loom had no
		// receipt. Deliver the signed hook under the original attempt ref.
		offered, err := r.m.Fake.OfferJob(t.Context(), r.m.Offers()[0])
		if err != nil {
			t.Fatal(err)
		}
		a.JobID = offered.JobID
		if err := r.deliver(a, a.JobID, mesh.EventJobTaken, nil); err != nil {
			t.Fatal(err)
		}
		r.restart()
		r.wake()
		running := r.pending("build")
		if running.Timing.StartedAt == nil || running.JobID != offered.JobID || running.OfferUncertain ||
			running.OfferRetryAt != nil || running.Attempt != a.Attempt || len(r.m.keys) != 1 || len(r.m.Offers()) != 1 {
			t.Fatalf("signed start did not recover original attempt: %+v", running)
		}
	})
}

func TestWorkflowW08UncertainQueueExpiryKeepsOriginalJob(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := w08Request(t, store, AgentTimeouts{Queue: time.Minute, Overall: 5 * time.Minute})
		r.m.loseReceipt = true
		r.poll()
		a := r.agent("build")
		if !a.OfferUncertain || a.JobID != "" || len(r.m.Offers()) != 1 {
			t.Fatalf("lost queue receipt: %+v", a)
		}
		a.AskedAt = nowUTC().Add(-2 * time.Minute)
		w08Rebase(t, r, a)
		r.restart()
		r.poll()
		expired := r.agent("build")
		due, ok := w04Due(t, r.c, ChildRef{a.Aggregate, a.Namespace, a.ID})
		if !ok || !due.Parked || due.Failure == nil || due.Failure.Code != "agent_termination_unconfirmed" ||
			expired.Status != AgentExpired || !expired.OfferUncertain || expired.JobID != "" ||
			expired.Failure().Code != string(AgentQueueLimit) || expired.Failure().Class != FailureDependency || expired.Attempt != a.Attempt ||
			!expired.Timing.OverallDeadline.Equal(a.Timing.OverallDeadline) || len(r.m.keys) != 1 || len(r.m.Offers()) != 1 {
			t.Fatalf("queue expiry resubmitted or hid uncertainty: agent=%+v loop=%+v", expired, due)
		}
	})
}

func TestWorkflowW08AdditiveMigrationKeepsLegacyRequests(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := newItemRig(t, workflowClient(t, store))
		r.poll()
		legacy := r.pending("build")
		w05Exec(t, r.c, `ALTER TABLE loom_agents DROP COLUMN timing`)
		r.restart()
		ctx := t.Context()
		before, err := r.c.MigrationPlan(ctx)
		if err != nil || before.Status != "pending" {
			t.Fatalf("pre-migration plan: %+v err=%v", before, err)
		}
		for range 2 {
			if err := r.c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
		}
		after, err := r.c.MigrationPlan(ctx)
		if err != nil || after.Status != "current" {
			t.Fatalf("post-migration plan: %+v err=%v", after, err)
		}
		if err := r.deliver(legacy, legacy.JobID, mesh.EventJobTaken, nil); err != nil {
			t.Fatal(err)
		}
		unchanged := r.pending("build")
		if unchanged.Timing != nil || unchanged.ElapsedAt(nowUTC()) != nil || unchanged.Attempt != legacy.Attempt ||
			unchanged.JobID != legacy.JobID || !unchanged.Deadline.Equal(legacy.Deadline) {
			t.Fatalf("migration changed legacy timing: %+v", unchanged)
		}
		r.finish("build", validProof)
		r.pending("check")
	})
}

// Model the pre-timing upsert and managed wait in one transaction. The
// older writer replaces the attempt and leaves the timing column alone.
func w08OpenRollbackAttempt(t *testing.T, r *itemRig, prior *AgentRecord) (time.Time, time.Time) {
	t.Helper()
	ctx := t.Context()
	opened := w08StoreTime(t, r.c)
	deadline := opened.Add(r.c.reg.Aggregates[0].Agents[0].Deadline)
	tx, err := r.c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `UPDATE loom_agents
		SET attempt=attempt+1, ask=$1, deadline=$2, asked_at=$3, status='requested', job_id='', ended_at=NULL, outcome=NULL,
		    offer_attempts=0, offer_uncertain=false, offer_failure=NULL, offer_retry_at=NULL
		WHERE service=$4 AND aggregate_type=$5 AND namespace=$6 AND aggregate_id=$7 AND name=$8`,
		`{"tenant":"test"}`, deadline, opened, r.c.reg.Service, prior.Aggregate, prior.Namespace, prior.ID, prior.Name); err != nil {
		t.Fatal(err)
	}
	if err := r.c.changeWaitsTx(ctx, tx, prior.Aggregate, prior.Namespace, prior.ID, false, func(s LoopState) (LoopState, bool) {
		return s.Waited(Wait{Name: AgentWait(prior.Name), Owner: AgentOwner, Deadline: deadline}), false
	}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return opened, deadline
}

func TestWorkflowW08RollbackLeavesStaleTiming(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		ctx := t.Context()
		r := w08Request(t, store, AgentTimeouts{Queue: time.Minute, Overall: 5 * time.Minute})
		r.poll()
		first := r.pending("build")
		outcome := &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(`{"ok":true}`)}
		if err := r.deliver(first, first.JobID, mesh.EventJobEnded, outcome); err != nil {
			t.Fatal(err)
		}
		if finished := r.agent("build"); finished.Status != AgentFinished || finished.Timing == nil {
			t.Fatalf("expected a settled timed attempt before rollback: %+v", finished)
		}

		opened, deadline := w08OpenRollbackAttempt(t, r, first)

		r.restart()
		legacy, err := r.c.Agent(ctx, first.Aggregate, first.Namespace, first.ID, first.Name)
		if err != nil || legacy == nil {
			t.Fatalf("read attempt written during rollback: %+v err=%v", legacy, err)
		}
		if legacy.Attempt != first.Attempt+1 || legacy.Status != AgentRequested || legacy.Ask.Timeouts != nil ||
			legacy.Timing != nil || legacy.ElapsedAt(opened) != nil || !legacy.Deadline.Equal(deadline) {
			t.Fatalf("rollback attempt should be untimed with its stored deadline %s: %+v", deadline, legacy)
		}
		var seen AgentRecord
		r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			seen, _ = LookingAt(ctx).Agent(first.Name)
			return nil, nil
		}
		r.wake()
		pending := r.pending("build")
		if seen.Attempt != legacy.Attempt || seen.Timing != nil || !seen.Deadline.Equal(deadline) ||
			pending.Attempt != legacy.Attempt || pending.JobID == first.JobID || len(r.m.Offers()) != 2 {
			t.Fatalf("resumed look did not continue the rollback attempt: look=%+v pending=%+v", seen, pending)
		}
		if err := r.deliver(pending, pending.JobID, mesh.EventJobTaken, nil); err != nil {
			t.Fatal(err)
		}
		if after := r.pending("build"); after.Timing != nil || !after.Deadline.Equal(deadline) {
			t.Fatalf("take changed the untimed attempt: %+v", after)
		}
		if err := r.deliver(pending, pending.JobID, mesh.EventJobEnded, outcome); err != nil {
			t.Fatal(err)
		}
		r.wake()
		if seen.Status != AgentFinished || seen.Failure() != nil || seen.Timing != nil ||
			seen.Attempt != legacy.Attempt || seen.JobID != pending.JobID || !seen.Deadline.Equal(deadline) || len(r.m.Offers()) != 2 {
			t.Fatalf("rollback attempt did not finish as untimed: %+v", seen)
		}
	})
}

func w08RollbackPending(t *testing.T, store string, remoteEnded bool) (*itemRig, *AgentRecord) {
	t.Helper()
	r := w08Request(t, store, AgentTimeouts{Queue: time.Minute, Overall: 5 * time.Minute})
	r.poll()
	first := r.pending("build")
	r.c.reg.Aggregates[0].Look = func(context.Context) ([]Command, error) { return nil, nil }
	outcome := &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(`{"ok":true}`)}
	if remoteEnded {
		first.AskedAt = w08StoreTime(t, r.c).Add(-2 * time.Minute)
		w08Rebase(t, r, first)
		r.poll()
		outcome = &mesh.Outcome{End: mesh.EndCancelled}
	}
	if err := r.deliver(first, first.JobID, mesh.EventJobEnded, outcome); err != nil {
		t.Fatal(err)
	}
	prior := r.agent("build")
	if !prior.Settled() || prior.Timing == nil || prior.Timing.Limit != AgentQueueLimit || prior.Timing.RemoteEnded != remoteEnded {
		t.Fatalf("expected prior queue timing with remote_ended=%t: %+v", remoteEnded, prior)
	}
	w08OpenRollbackAttempt(t, r, prior)
	r.restart()
	r.wake()
	pending := r.pending("build")
	if pending.Attempt != prior.Attempt+1 || pending.JobID == prior.JobID ||
		pending.Ask.Timeouts != nil || pending.Timing != nil || len(r.m.Offers()) != 2 {
		t.Fatalf("expected a distinct untimed rollback attempt: %+v", pending)
	}
	return r, pending
}

func TestWorkflowW08RollbackExpiryCancelsLegacyJob(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, tc := range []struct {
			name        string
			remoteEnded bool
		}{
			{"stale_remote_end", true},
			{"stale_queue_limit", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r, pending := w08RollbackPending(t, store, tc.remoteEnded)
				r.overdue(pending)
				r.poll()
				expired := r.agent("build")
				if expired.Status != AgentExpired || expired.Timing != nil || expired.Failure().Code != "finalization_timeout" ||
					expired.JobID != pending.JobID || len(r.m.Offers()) != 2 {
					t.Fatalf("expected the same untimed job to expire: %+v", expired)
				}
				want := "loom: the agent's deadline passed"
				if reason, cancelled := r.m.Cancelled(pending.JobID); !cancelled || reason != want {
					t.Fatalf("untimed attempt %d cancellation: cancelled=%t reason=%q, want true and %q", pending.Attempt, cancelled, reason, want)
				}
			})
		}
	})
}

func TestWorkflowW08RollbackLateEndAllowsNumberedAsk(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r, pending := w08RollbackPending(t, store, true)
		ref := ChildRef{pending.Aggregate, pending.Namespace, pending.ID}
		r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			return nil, AskAgent(ctx, "build", AgentAsk{Operation: 7})
		}
		r.overdue(pending)
		r.poll()
		expired := r.agent("build")
		hold, ok := w04Due(t, r.c, ref)
		if !ok || !hold.Parked || hold.Failure == nil || hold.Failure.Code != "agent_termination_unconfirmed" ||
			expired.Status != AgentExpired || expired.lateEndRecorded || len(r.m.Offers()) != 2 {
			t.Fatalf("expected attempt %d to remain blocked until its own termination: agent=%+v loop=%+v", pending.Attempt, expired, hold)
		}

		outcome := &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(`{"candidate":"late"}`)}
		if err := r.deliver(pending, "different-job", mesh.EventJobEnded, outcome); err != nil {
			t.Fatal(err)
		}
		if after := r.agent("build"); after.lateEndRecorded {
			t.Fatal("signed end for a different job recorded termination evidence")
		}
		if err := r.deliver(pending, pending.JobID, mesh.EventJobEnded, outcome); err != nil {
			t.Fatal(err)
		}
		r.restart()
		after := r.agent("build")
		if after.Status != AgentExpired || after.Outcome != nil || after.Timing != nil ||
			!after.Deadline.Equal(expired.Deadline) || !reflect.DeepEqual(after.EndedAt, expired.EndedAt) {
			t.Errorf("late end changed the expired attempt: %+v", after)
		}
		if !after.lateEndRecorded {
			t.Errorf("signed late end for attempt %d did not record legacy termination evidence", pending.Attempt)
		}
		if due, ok := w04Due(t, r.c, ref); !ok || !reflect.DeepEqual(due, hold) {
			t.Errorf("late end changed the parking hold: before=%+v after=%+v", hold, due)
		}

		if err := r.c.EndWait(t.Context(), ref.Aggregate, ref.Namespace, ref.ID, LoopParkedWait); err != nil {
			t.Fatal(err)
		}
		r.poll()
		next := r.agent("build")
		if next.Status != AgentRequested || next.Attempt != expired.Attempt+1 || next.Ask.Operation != 7 || next.Timing != nil ||
			next.JobID == "" || next.JobID == expired.JobID || next.IdempotencyKey(r.c.reg.Service) == expired.IdempotencyKey(r.c.reg.Service) ||
			len(r.m.Offers()) != 3 {
			due, _ := w04Due(t, r.c, ref)
			t.Fatalf("numbered ask did not open after signed termination: attempt=%d status=%s operation=%d offers=%d failure=%v",
				next.Attempt, next.Status, next.Ask.Operation, len(r.m.Offers()), due.Failure)
		}
		if err := r.deliver(pending, pending.JobID, mesh.EventJobEnded, outcome); err != nil {
			t.Fatal(err)
		}
		if active := r.pending("build"); !reflect.DeepEqual(active, next) || len(r.m.Offers()) != 3 {
			t.Fatalf("duplicate late end changed the new operation: %+v", active)
		}
	})
}

func BenchmarkWorkflowW08Heartbeat(b *testing.B) {
	for _, store := range w07Stores(b) {
		b.Run(store, func(b *testing.B) {
			c := workflowClient(b, store)
			c.log = slog.New(slog.DiscardHandler)
			c.mesh, c.meshTenant = &mesh.Fake{}, "synthetic"
			def := c.reg.Aggregates[0]
			def.Agents = []AgentDef{{Name: "build", Kind: "build", Deadline: time.Hour}}
			def.Look = func(ctx context.Context) ([]Command, error) {
				return nil, AskAgent(ctx, "build", AgentAsk{
					Timeouts: &AgentTimeouts{Heartbeat: time.Minute, Overall: time.Hour},
				})
			}
			ctx := b.Context()
			id := seedWorkflow(b, c, nowUTC().Add(-time.Minute))
			pollWorkflow(b, c, 1, 1)
			a, err := c.Agent(ctx, "Item", "ns", id, "build")
			if err != nil || a == nil || a.JobID == "" {
				b.Fatalf("read agent: %+v err=%v", a, err)
			}
			obs := AgentObservation{JobID: a.JobID, Attempt: a.Attempt, Kind: AgentStarted}
			if ok, err := c.ObserveAgent(ctx, "Item", "ns", id, "build", obs); err != nil || !ok {
				b.Fatalf("start: accepted=%t err=%v", ok, err)
			}
			obs.Kind = AgentHeartbeat
			b.ReportAllocs()
			for b.Loop() {
				obs.Sequence++
				if ok, err := c.ObserveAgent(ctx, "Item", "ns", id, "build", obs); err != nil || !ok {
					b.Fatalf("heartbeat: accepted=%t err=%v", ok, err)
				}
			}
			after, err := c.Agent(ctx, "Item", "ns", id, "build")
			if err != nil || after == nil || after.Timing.HeartbeatSequence != int64(b.N) {
				b.Fatalf("heartbeat count after benchmark: %+v err=%v", after, err)
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "heartbeats/s")
		})
	}
}

func TestWorkflowW08AttemptHeartbeatOverallAndDeclaredLimits(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, tc := range []struct {
			limit  AgentLimit
			config AgentTimeouts
		}{
			{AgentRunLimit, AgentTimeouts{Run: time.Minute, Overall: time.Hour}},
			{AgentHeartbeatLimit, AgentTimeouts{Heartbeat: time.Minute, Overall: time.Hour}},
			{AgentOverallLimit, AgentTimeouts{Overall: 30 * time.Minute}},
			{AgentDeclaredLimit, AgentTimeouts{Overall: time.Hour}},
		} {
			t.Run(string(tc.limit), func(t *testing.T) {
				r := w08Request(t, store, tc.config)
				r.poll()
				a := r.pending("build")
				w08Observe(t, r, a, AgentStarted, 0, true)
				a = r.pending("build")
				if tc.limit == AgentOverallLimit {
					// First attempt ends normally. The next attempt inherits
					// the same absolute budget, even with a fresh start.
					overall := a.Timing.OverallDeadline
					if err := r.deliver(a, a.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFailed, Cause: "work"}); err != nil {
						t.Fatal(err)
					}
					r.restart()
					r.poll()
					a = r.pending("build")
					if a.Attempt != 2 || !a.Timing.OverallDeadline.Equal(overall) || a.Timing.StartedAt != nil {
						t.Fatalf("retry clocks: %+v", a)
					}
				}
				past := nowUTC().Add(-2 * time.Minute)
				switch tc.limit {
				case AgentRunLimit, AgentHeartbeatLimit:
					a.AskedAt, a.Timing.StartedAt = past, &past
				case AgentOverallLimit:
					a.Timing.OverallDeadline = past
				case AgentDeclaredLimit:
					a.Timing.AnswerDeadline = past
				}
				w08Rebase(t, r, a)
				r.restart()
				// The hook arrives before the runner records expiry. The
				// durable deadline still fences its result.
				if err := r.deliver(a, a.JobID, mesh.EventJobEnded, &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(`{}`)}); err != nil {
					t.Fatal(err)
				}
				r.c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
					if tc.limit == AgentOverallLimit {
						return nil, AskAgent(ctx, "build", AgentAsk{})
					}
					return nil, nil
				}
				r.poll()
				expired := r.agent("build")
				failure := expired.Failure()
				if expired.Status != AgentExpired || expired.Outcome != nil || !expired.Timing.RemoteEnded ||
					failure == nil || failure.Code != string(tc.limit) || expired.Timing.Limit != tc.limit || expired.Attempt != a.Attempt {
					t.Fatalf("want %s: status=%s limit=%s failure=%v", tc.limit, expired.Status, expired.Timing.Limit, failure)
				}
				if tc.limit == AgentDeclaredLimit && !strings.Contains(failure.Remedy, "declared agent deadline") {
					t.Fatalf("declared deadline remedy = %q", failure.Remedy)
				}
				if tc.limit == AgentOverallLimit && len(r.m.Offers()) != 2 {
					t.Fatal("exhausted budget submitted another job")
				}
			})
		}
	})
}
