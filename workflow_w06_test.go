package loom

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestWorkflowW06NullFinalization(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		r := newItemRig(t, workflowClient(t, store))
		r.poll()
		r.throughReview("B")
		r.finish("nft", "null")
		r.restart()
		var report itemReport
		if err := r.agent("nft").Result(&report); err == nil {
			t.Fatal("null finalization decoded as a successful result")
		}
		r.wake()
		r.wait("resolve:nft", "delivery")
	})
}

type w06HandoffFault struct {
	Storage
	locked bool
}

type w06HandoffTx struct {
	Tx
	fault *w06HandoffFault
}

func (s *w06HandoffFault) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &w06HandoffTx{Tx: tx, fault: s}, nil
}

func (tx *w06HandoffTx) Exec(ctx context.Context, query string, args ...any) (CommandTag, error) {
	if tx.fault.locked && (strings.Contains(query, "SET child_notes =") ||
		strings.Contains(query, "DO UPDATE SET next_look=loom_loop_due.next_look")) {
		return nil, &pgconn.PgError{Code: "55P03", Message: "injected handoff lock timeout"}
	}
	return tx.Tx.Exec(ctx, query, args...)
}

func TestWorkflowW06ContendedHandoffCommands(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		t.Run("interrupted write", func(t *testing.T) {
			w06ContendedHandoff(t, store, false)
		})
		if store == "postgres" {
			// SQLite serializes writers and cannot hold individual row locks.
			t.Run("row lock", func(t *testing.T) {
				w06ContendedHandoff(t, store, true)
			})
			t.Run("locked child restart", w06LockedChildRestart)
		}
	})
}

func w06ContendedHandoff(t *testing.T, store string, realLock bool) {
	t.Helper()
	c := workflowClient(t, store)
	ctx := t.Context()
	var notes []ChildNote
	parent := uuid.New()
	item, group := registerHandoffPair(c, parent, &notes)
	past := nowUTC().Add(-time.Hour)
	id := seedWorkflow(t, c, past)
	audit := uuid.New()
	c.reg.Events = []*EventDef{{Name: "Polled", New: func() any { return &w04bPolled{} }}}
	target := &AggregateDef{Name: "Audit"}
	if realLock {
		// Exercise the same pending handoff when its command emits on the
		// locked target before the settlement appends a child note.
		target, audit = group, parent
	} else {
		c.reg.Aggregates = append(c.reg.Aggregates, target)
	}
	target.NewState = func() AggregateState { return &retentionAggState{} }
	target.Commands = []*CommandDef{{
		Name: "Poll", Emits: []string{"Polled"},
		Handle: func(context.Context, AggregateState, Command) ([]any, error) {
			return []any{&w04bPolled{}}, nil
		},
	}}
	var wakes []bool
	item.Look = func(ctx context.Context) ([]Command, error) {
		wakes = append(wakes, LookingAt(ctx).Woken)
		LookDone(ctx)
		return []Command{&testPoll{CommandBase: CommandBase{AggregateID: audit, Namespace: "ns"}}}, nil
	}
	var unlock func()
	var fault *w06HandoffFault
	if realLock {
		w05Exec(t, c, `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look)
			VALUES ($1,'Group','ns',$2,$3)`, c.reg.Service, parent, nowUTC().Add(time.Hour))
		tx, err := c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, `SELECT 1 FROM loom_loop_due WHERE aggregate_id=$1 FOR UPDATE`, parent); err != nil {
			t.Fatal(err)
		}
		unlock = func() {
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		}
	} else {
		fault = &w06HandoffFault{Storage: c.db, locked: true}
		c.db = fault
		unlock = func() { fault.locked = false }
	}
	countEvents := func() int {
		t.Helper()
		var events int
		if err := c.db.QueryRow(ctx, "SELECT count(*) FROM loom_events WHERE aggregate_id=$1", audit).Scan(&events); err != nil {
			t.Fatal(err)
		}
		return events
	}
	advance := func() {
		t.Helper()
		w05Exec(t, c, "UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2", past, id)
	}
	for attempt := 1; attempt <= HandoffContentionLimit+2; attempt++ {
		advance()
		pollWorkflow(t, c, 1, 1)
		if events := countEvents(); events != 0 {
			t.Fatalf("locked handoff, turn %d: committed %d command events, want 0", attempt, events)
		}
		d, ok, err := c.LoopDue(ctx, "Item", "ns", id)
		if err != nil || !ok || d.Failures != 0 || d.Parked || d.Contention == nil ||
			d.Contention.Attempts != min(attempt, HandoffContentionLimit) ||
			d.Contention.Target.ID != parent || d.Contention.Owner == "" || d.Contention.Reason == "" ||
			!d.Contention.Deadline.After(nowUTC()) {
			t.Fatalf("locked handoff, turn %d: %+v %v", attempt, d, err)
		}
		if attempt == HandoffContentionLimit {
			// Deliberately lose the client between the final full turn and the
			// first probe. The lock can outlive any runner.
			c = w05Open(t, c, false)
			if fault != nil {
				fault.Storage = c.db
				c.db = fault
			}
			if err := c.WakeLoop(ctx, "Item", "ns", id); err != nil {
				t.Fatal(err)
			}
			t.Logf("handoff held after %d full turns, owner=%s recovery deadline=%s", d.Contention.Attempts, d.Contention.Owner, d.Contention.Deadline)
		}
		pollWorkflow(t, c, 1, 0)
	}
	if len(wakes) != HandoffContentionLimit {
		t.Fatalf("contention probes re-ran the look: %v", wakes)
	}
	unlock()
	advance()
	pollWorkflow(t, c, 1, 1)
	if len(wakes) != HandoffContentionLimit+1 || !wakes[len(wakes)-1] || countEvents() != 1 {
		t.Fatalf("recovery lost wake or repeated commands: wakes=%v events=%d", wakes, countEvents())
	}
	w05Exec(t, c, "UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2", past, parent)
	pollWorkflow(t, c, 1, 1)
	pollWorkflow(t, c, 1, 0)
	if len(notes) != 1 || notes[0].ID != id || notes[0].What != ChildDone {
		t.Fatalf("recovery did not deliver exactly one completion: %+v", notes)
	}
	t.Log("lock released → pending wake observed → one audit event → one child completion")
}

func TestWorkflowW06LoopBudgetAcrossRestart(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		ctx := t.Context()
		past := nowUTC().Add(-time.Hour)
		id := seedWorkflow(t, c, past)
		retryAt := nowUTC().Add(time.Hour).Truncate(time.Microsecond)
		calls := 0
		recovered := false
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			calls++
			if recovered {
				told := LookingAt(ctx)
				if !told.Woken || len(told.Inbox) != 1 || string(told.Inbox[0].Payload) != `"fresh evidence"` {
					t.Fatalf("recovery lost input: %+v", told)
				}
				LookDone(ctx)
				return nil, nil
			}
			return nil, &WorkflowFailure{Class: FailureInfrastructure, Code: "worker_timeout",
				RetryAt: retryAt, Owner: "delivery", Remedy: "recover the worker"}
		}
		pollWorkflow(t, c, 1, 1)
		due := func() LoopDue {
			t.Helper()
			d, ok, err := c.LoopDue(ctx, "Item", "ns", id)
			if !ok || err != nil {
				t.Fatalf("read loop: %+v, %v", d, err)
			}
			return d
		}
		if d := due(); d.Failure == nil || d.Failure.Code != "worker_timeout" ||
			d.RetryAt == nil || !d.RetryAt.Equal(retryAt) || d.Parked || d.Failures != 1 {
			t.Fatalf("after first failure: %+v", d)
		}
		c = w05Open(t, c, true)
		c.loopFails = 2
		if _, err := c.DeliverWorkflowMessage(ctx, "Item", "ns", id, WorkflowDelivery{
			Source: "worker", DeliveryID: "evidence", Payload: json.RawMessage(`"fresh evidence"`),
		}); err != nil {
			t.Fatal(err)
		}
		pollWorkflow(t, c, 1, 0)
		w05Exec(t, c, `UPDATE loom_loop_due SET workflow_retry_at=$1, next_look=$1 WHERE aggregate_id=$2`, past, id)
		pollWorkflow(t, c, 1, 1)
		d := due()
		if !d.Parked || d.Failures != 2 || d.RetryAt != nil || d.Failure == nil || d.Failure.Owner != "delivery" ||
			len(d.Waits) != 1 || d.Waits[0].Owner != "delivery" || d.Waits[0].Deadline.IsZero() {
			t.Fatalf("after exhaustion: %+v", d)
		}
		t.Logf("queued retry at %s → parked after %d turns, owner=%s reason=%s recovery deadline=%s",
			retryAt, d.Failures, d.Waits[0].Owner, d.Failure.Code, d.Waits[0].Deadline)
		w05Exec(t, c, `UPDATE loom_loop_due SET next_look=$1 WHERE aggregate_id=$2`, past, id)
		pollWorkflow(t, c, 1, 0)
		if st, err := c.LoopsStatus(ctx); err != nil || st.Ready != 0 || st.Parked != 1 {
			t.Fatalf("held work appears runnable: %+v %v", st, err)
		}
		c = w05Open(t, c, true)
		recovered = true
		if err := c.EndWait(ctx, "Item", "ns", id, LoopParkedWait); err != nil {
			t.Fatal(err)
		}
		pollWorkflow(t, c, 1, 1)
		pollWorkflow(t, c, 1, 0)
		if _, ok, err := c.LoopDue(ctx, "Item", "ns", id); ok || err != nil || calls != 3 {
			t.Fatalf("after resume: active=%t calls=%d err=%v", ok, calls, err)
		}
	})
}

func TestWorkflowW06ReactionBudgetAcrossRestart(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		c.reg = retentionTestRegistry(c.reg.Service)
		ctx := t.Context()
		retryAt := nowUTC().Add(time.Hour).Truncate(time.Microsecond)
		calls := 0
		p := w05Reaction(c, func(context.Context, *Event) ([]Command, error) {
			calls++
			if calls == 4 {
				return nil, nil
			}
			return nil, &WorkflowFailure{Class: FailureCapacity, Code: "pool_full", RetryAt: retryAt,
				Owner: "workers", Remedy: "restore worker capacity"}
		})
		p.Retry = &RetryPolicy{Max: 2, Min: time.Second, MaxBackoff: time.Second}
		_, seq := startWorkflow(t, ctx, c, "tenant-a", nowUTC())
		if _, err := w05Step(c, p)(ctx); err != nil || calls != 1 {
			t.Fatalf("initial reaction ran %d times: %v", calls, err)
		}
		key := retryKey(p.Name, &Event{Service: c.reg.Service, GlobalSeq: seq})
		c = w05Open(t, c, true)
		c.ladder = []time.Duration{time.Second}
		response := httptest.NewRecorder()
		c.apiTimers(response, httptest.NewRequestWithContext(ctx, "GET", "/timers", nil))
		var visible struct {
			Items []struct {
				Failure *WorkflowFailure `json:"failure"`
				FireAt  time.Time        `json:"fire_at"`
			} `json:"items"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &visible); err != nil || response.Code != 200 || len(visible.Items) != 1 ||
			visible.Items[0].Failure == nil || visible.Items[0].Failure.Remedy != "restore worker capacity" ||
			!visible.Items[0].FireAt.Equal(retryAt) {
			t.Fatalf("timer response %d %s: %v", response.Code, response.Body, err)
		}
		for i := 1; i <= 2; i++ {
			var at time.Time
			var raw []byte
			if err := c.db.QueryRow(ctx, `SELECT fire_at, command FROM loom_timers WHERE service=$1 AND key=$2`, c.reg.Service, key).Scan(&at, &raw); err != nil {
				t.Fatal(err)
			}
			var record retryRecord
			if err := json.Unmarshal(raw, &record); err != nil || record.Failure == nil ||
				record.Failure.Code != "pool_full" || !at.Equal(retryAt) || record.Attempts != i-1 {
				t.Fatalf("durable retry %d: %+v at %s err=%v", i, record, at, err)
			}
			if n, err := c.fireDueTimers(ctx, 1); n != 0 || err != nil {
				t.Fatalf("retry ran early: %d %v", n, err)
			}
			w05Exec(t, c, `UPDATE loom_timers SET fire_at=$2 WHERE key=$1`, key, nowUTC().Add(-time.Hour))
			w05FireNextTimer(t, c)
		}
		letters, err := c.DeadLetters(ctx, 10)
		if err != nil || len(letters) != 1 || letters[0].Attempts != 3 || calls != 3 ||
			letters[0].Failure == nil || letters[0].Failure.Class != FailureCapacity {
			t.Fatalf("expected a single exhausted reaction: %+v calls=%d err=%v", letters, calls, err)
		}
		var automatic bool
		if err := c.db.QueryRow(ctx, `SELECT redrive_at IS NOT NULL FROM loom_dead_letters WHERE id=$1`, letters[0].ID).Scan(&automatic); err != nil || automatic {
			t.Fatalf("automatic redrive reset a classified budget: %t %v", automatic, err)
		}
		if err := c.RedriveDeadLetter(ctx, letters[0].ID); err != nil || calls != 4 {
			t.Fatalf("manual recovery failed: calls=%d %v", calls, err)
		}
	})
}

func TestWorkflowW06AmbiguitySurvivesBudget(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		c.reg = retentionTestRegistry(c.reg.Service)
		ctx := t.Context()
		submits, lookups := 0, 0
		recovered := false
		var receipt string
		p := w05Reaction(c, func(ctx context.Context, _ *Event) ([]Command, error) {
			var err error
			receipt, err = OnceReconciled(ctx, "submit/job", json.RawMessage(`{"candidate":"B"}`),
				func(context.Context, EffectIntent) (string, error) {
					submits++
					return "", &WorkflowFailure{Class: FailureCapacity, Code: "response_missing", Remedy: "check pool"}
				},
				func(context.Context, EffectIntent) (string, EffectAcceptance, error) {
					lookups++
					if recovered {
						return "provider-job", EffectAccepted, nil
					}
					return "", EffectUnknown, &WorkflowFailure{Class: FailurePermission, Code: "lookup_denied", Remedy: "restore status access"}
				})
			return nil, err
		})
		p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
		_, seq := startWorkflow(t, ctx, c, "tenant-a", nowUTC())
		if _, err := w05Step(c, p)(ctx); err != nil {
			t.Fatal(err)
		}
		c = w05Open(t, c, true)
		key := retryKey(p.Name, &Event{Service: c.reg.Service, GlobalSeq: seq})
		w05Exec(t, c, `UPDATE loom_timers SET fire_at=$2 WHERE key=$1`, key, nowUTC().Add(-time.Hour))
		w05FireNextTimer(t, c)
		letters, err := c.DeadLetters(ctx, 10)
		if err != nil || len(letters) != 1 || letters[0].Failure == nil ||
			letters[0].Failure.Code != "effect_acceptance_unknown" || submits != 1 || lookups < 1 || receipt != "" {
			t.Fatalf("ambiguity after budget: %+v submit=%d lookup=%d receipt=%q err=%v", letters, submits, lookups, receipt, err)
		}
		record := w05Record(t, c, "submit/job")
		if record.Status != "running" {
			t.Fatalf("budget resolved the effect: %+v", record)
		}
		recovered = true
		if err := c.RedriveDeadLetter(ctx, letters[0].ID); err != nil || submits != 1 || receipt != "provider-job" {
			t.Fatalf("provider lookup recovery: submits=%d receipt=%q err=%v", submits, receipt, err)
		}
	})
}

func TestWorkflowW06HandoffDoesNotOverwriteReplacement(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		ctx := t.Context()
		id := seedWorkflow(t, c, nowUTC().Add(-time.Hour))
		old := nowUTC().Add(time.Minute).Truncate(time.Microsecond)
		replacement := old.Add(time.Minute)
		w05Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1, wake_version=4 WHERE aggregate_id=$2`, replacement, id)
		if err := c.deferHandoff(ctx, dueLook{aggregate: "Item", namespace: "ns", id: id, leaseTo: old},
			&handoffBusy{target: ChildRef{"Group", "ns", uuid.New()}}); err != nil {
			t.Fatal(err)
		}
		var held time.Time
		var wake int64
		var clean bool
		if err := c.db.QueryRow(ctx, `SELECT leased_until, wake_version, handoff_contention IS NULL
			FROM loom_loop_due WHERE aggregate_id=$1`, id).Scan(&held, &wake, &clean); err != nil ||
			!held.Equal(replacement) || wake != 4 || !clean {
			t.Fatalf("stale claim changed replacement: lease=%s wake=%d clean=%t err=%v", held, wake, clean, err)
		}
	})
}

func w06LockedChildRestart(t *testing.T) {
	t.Helper()
	c := workflowClient(t, "postgres")
	ctx := t.Context()
	past := nowUTC().Add(-time.Hour)
	pid := uuid.New()
	var notes []ChildNote
	_, group := registerHandoffPair(c, pid, &notes)
	child := ChildRef{"Item", "ns", seedWorkflow(t, c, nowUTC().Add(time.Hour))}
	w05Exec(t, c, `UPDATE loom_loop_due SET parent_type='Group', parent_id=$1, failures=2, parked=true WHERE aggregate_id=$2`, pid, child.ID)
	w05Exec(t, c, `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look)
		VALUES ($1,'Group','ns',$2,$3)`, c.reg.Service, pid, past)
	fullTurns := 0
	group.Look = func(ctx context.Context) ([]Command, error) {
		fullTurns++
		RestartChild(ctx, child)
		LookDone(ctx)
		return nil, nil
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT 1 FROM loom_loop_due WHERE aggregate_id=$1 FOR UPDATE`, child.ID); err != nil {
		t.Fatal(err)
	}
	for range HandoffContentionLimit + 2 {
		w05Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, past, pid)
		pollWorkflow(t, c, 1, 1)
	}
	due, ok, err := c.LoopDue(ctx, "Group", "ns", pid)
	if err != nil || !ok || due.Failures != 0 || due.Contention == nil ||
		due.Contention.Target != child || due.Contention.Attempts != HandoffContentionLimit || fullTurns != HandoffContentionLimit {
		t.Fatalf("unbounded or misclassified restart: %+v turns=%d err=%v", due, fullTurns, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	w05Exec(t, c, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, past, pid)
	pollWorkflow(t, c, 1, 1)
	due, ok, err = c.LoopDue(ctx, "Item", "ns", child.ID)
	if err != nil || !ok || due.Parked || due.Failures != 0 || due.RestartedAt == nil || fullTurns != HandoffContentionLimit+1 {
		t.Fatalf("child not restarted after release: %+v turns=%d err=%v", due, fullTurns, err)
	}
}

func TestWorkflowW06FailureMigration(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		c := workflowClient(t, store)
		r := newItemRig(t, c)
		r.poll()
		a := r.pending("build")
		for table, columns := range map[string][]string{
			"loom_loop_due":     {"workflow_failure", "workflow_retry_at", "handoff_contention"},
			"loom_dead_letters": {"workflow_failure"},
			"loom_agents":       {"offer_attempts", "offer_uncertain", "offer_failure", "offer_retry_at"},
		} {
			for _, name := range columns {
				w05Exec(t, c, "ALTER TABLE "+table+" DROP COLUMN "+name)
			}
		}
		r.restart()
		for range 2 {
			if err := r.c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if d := r.pending("build"); d.JobID != a.JobID || d.OfferAttempts != 0 || d.OfferUncertain || d.OfferFailure != nil || d.OfferRetryAt != nil {
			t.Fatalf("migration changed legacy job or wait: %+v", d)
		}
		if letters, err := r.c.DeadLetters(t.Context(), 10); err != nil || len(letters) != 0 {
			t.Fatalf("dead letters after migration: %+v %v", letters, err)
		}
	})
}

func BenchmarkWorkflowW06Handoff(b *testing.B) {
	stores := []string{"sqlite", "postgres"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = []string{"sqlite"}
	}
	for _, store := range stores {
		b.Run(store, func(b *testing.B) {
			c := workflowClient(b, store)
			parent := uuid.New()
			var notes []ChildNote
			item, group := registerHandoffPair(c, parent, &notes)
			c.reg.Events = []*EventDef{{Name: "Polled", New: func() any { return &w04bPolled{} }}}
			c.reg.Aggregates = append(c.reg.Aggregates, &AggregateDef{
				Name: "Audit", NewState: func() AggregateState { return &retentionAggState{} },
				Commands: []*CommandDef{{
					Name: "Poll", Emits: []string{"Polled"},
					Handle: func(context.Context, AggregateState, Command) ([]any, error) {
						return []any{&w04bPolled{}}, nil
					},
				}},
			})
			item.Look = func(ctx context.Context) ([]Command, error) {
				LookDone(ctx)
				return []Command{&testPoll{CommandBase: CommandBase{AggregateID: LookingAt(ctx).ID, Namespace: "ns"}}}, nil
			}
			group.Look = func(ctx context.Context) ([]Command, error) {
				if len(LookingAt(ctx).ChildNotes) != 1 {
					b.Fatal("missing child completion")
				}
				LookDone(ctx)
				return nil, nil
			}
			past := nowUTC().Add(-time.Hour)
			b.ReportAllocs()
			for b.Loop() {
				seedWorkflow(b, c, past)
				pollWorkflow(b, c, 1, 1)
				pollWorkflow(b, c, 1, 1)
			}
		})
	}
}
