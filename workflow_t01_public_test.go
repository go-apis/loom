package loom_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/loomtest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestWorkflowT01RecoverySchedule(t *testing.T) {
	stores := []string{"sqlite", "postgres"}
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		stores = []string{"sqlite"}
	}
	for _, store := range stores {
		t.Run(store, func(t *testing.T) {
			const seed = 280
			trace, order, outcome := t01RecoverySchedule(t, store, seed)
			replayedTrace, replayedOrder, replayedOutcome := t01RecoverySchedule(t, store, seed)
			if trace != replayedTrace || order != replayedOrder || outcome != replayedOutcome {
				t.Fatalf("seed %d replay differed: order %s vs %s, outcome %s vs %s\n%s\n%s",
					seed, order, replayedOrder, outcome, replayedOutcome, trace, replayedTrace)
			}
			anotherTrace, anotherOrder, anotherOutcome := t01RecoverySchedule(t, store, 282)
			for _, run := range []string{trace, anotherTrace} {
				if !strings.Contains(run, `result "report-1" cursor=`) || !strings.Contains(run, `result "report-2 replay after closure" cursor=`) {
					t.Fatal("store trace does not record the returned delivery cursor")
				}
			}
			if order == anotherOrder || outcome != anotherOutcome {
				t.Fatalf("expected different acceptance order and the same outcome: %s vs %s, %s vs %s",
					order, anotherOrder, outcome, anotherOutcome)
			}
		})
	}
}

func t01RecoverySchedule(t *testing.T, store string, seed uint64) (string, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const aggregate, namespace = "Item", "ns"
	start := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	s := loomtest.NewFaultSchedule(seed, start)
	item := loom.CommandBase{Namespace: namespace, AggregateID: uuid.New()}
	audit := loom.CommandBase{Namespace: namespace, AggregateID: uuid.New()}
	wait := loom.Wait{Name: "reports", Owner: "review", Deadline: start.Add(time.Hour)}
	entered, release := make(chan time.Time, 1), make(chan struct{})
	cfg := loom.Config{Logger: slog.New(slog.DiscardHandler), Generation: -1}
	if store == "sqlite" {
		cfg.SQLitePath = loomtest.SQLitePath(t)
	} else {
		cfg.DB = loomtest.Postgres(t)
	}
	open := func(look func(context.Context) ([]loom.Command, error)) *loomtest.WorkflowClaimant {
		cfg.Registry = t01Registry(look)
		claimant, err := s.OpenWorkflowClaimant(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := claimant.Close(); err != nil {
				t.Error(err)
			}
		})
		return claimant
	}
	old := open(func(ctx context.Context) ([]loom.Command, error) {
		entered <- loom.LookingAt(ctx).At
		<-release // Simulate a worker paused past its lease.
		return nil, loom.AskApproval(ctx, loom.Approval{Name: "stale", Role: "owner", What: "approve old report",
			Deadline: wait.Deadline, AtDeadline: loom.AtDeadlineExpire})
	})
	if err := old.Client.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := old.Client.Dispatch(ctx, &t01StartItem{CommandBase: item}); err != nil {
		t.Fatal(err)
	}
	if err := old.Client.Wait(ctx, aggregate, namespace, item.AggregateID, wait); err != nil {
		t.Fatal(err)
	}

	var seen []string
	var firstLook time.Time
	var wantRetry time.Time
	var opened, closed atomic.Int32
	if cfg.DB != nil {
		// Track only the peer's connections, including those it opens after
		// restart. The template pool itself is never queried.
		peerConfig := cfg.DB.Config()
		peerConfig.MinConns, peerConfig.MinIdleConns = 0, 0
		peerConfig.AfterConnect = func(context.Context, *pgx.Conn) error {
			opened.Add(1)
			return nil
		}
		peerConfig.BeforeClose = func(*pgx.Conn) { closed.Add(1) }
		pool, err := pgxpool.NewWithConfig(ctx, peerConfig)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		cfg.DB = pool
	}
	peer := open(func(ctx context.Context) ([]loom.Command, error) {
		told := loom.LookingAt(ctx)
		if !told.Woken || len(told.Inbox) != 2 || len(told.Waiting) != 1 ||
			told.Waiting[0].Name != wait.Name || told.Waiting[0].Owner != wait.Owner || !told.Waiting[0].Deadline.Equal(wait.Deadline) {
			return nil, fmt.Errorf("look lost a durable wake, message, or wait: %+v", told)
		}
		if told.Inbox[0].Cursor != 1 || told.Inbox[1].Cursor != 2 {
			return nil, fmt.Errorf("inbox is out of cursor order: %+v", told.Inbox)
		}
		ids := []string{told.Inbox[0].DeliveryID, told.Inbox[1].DeliveryID}
		seen = append(seen, strings.Join(ids, ","))
		if firstLook.IsZero() {
			firstLook = told.At
			return nil, &loom.WorkflowFailure{Class: loom.FailureInfrastructure, Code: "review_unavailable", Owner: "review",
				RetryAt: told.At.Add(time.Microsecond), Remedy: "retry the interrupted review"}
		}
		if !told.At.Equal(wantRetry) {
			return nil, fmt.Errorf("retry looked at %s, want %s", told.At, wantRetry)
		}
		loom.StopWaiting(ctx, wait.Name)
		loom.LookDone(ctx)
		slices.Sort(ids)
		return []loom.Command{&t01RecordDecision{CommandBase: audit, Reports: ids}}, nil
	})
	readDue := func() (loom.LoopDue, bool, error) {
		return peer.Client.LoopDue(ctx, aggregate, namespace, item.AggregateID)
	}
	poll := func(w *loomtest.WorkflowClaimant, want int) error {
		n, err := w.Poll(ctx, 1)
		if err != nil || n != want {
			return fmt.Errorf("poll claimed %d, want %d: %v", n, want, err)
		}
		return nil
	}
	var oldResult chan error
	defer func() {
		if oldResult != nil {
			close(release)
			<-oldResult
		}
	}()
	const lease = 30 * time.Second
	takeover := lease + time.Microsecond
	retry := takeover + loom.LoopBackoff(1)
	s.At(0, "pause original claimant inside look", func(at time.Time) error {
		oldResult = make(chan error, 1)
		go func() { oldResult <- poll(old, 1) }()
		select {
		case actual := <-entered:
			if !actual.Equal(at) {
				return fmt.Errorf("original look at %s, want %s", actual, at)
			}
		case err := <-oldResult:
			oldResult = nil
			return fmt.Errorf("original claimant did not enter look: %v", err)
		case <-ctx.Done():
			return ctx.Err()
		}
		due, ok, err := readDue()
		if err != nil || !ok || !due.Leased || due.Worker == "" || due.LeasedUntil == nil || !due.LeasedUntil.Equal(at.Add(lease)) {
			return fmt.Errorf("expected a live claim through +%s: %+v, err=%v", lease, due, err)
		}
		return nil
	})
	s.At(time.Second, "peer cannot take a live claim", func(time.Time) error { return poll(peer, 0) })
	cursors := map[string]int64{}
	deliver := func(name string) func(time.Time) (string, error) {
		return func(time.Time) (string, error) {
			msg := loom.WorkflowDelivery{Source: "worker", DeliveryID: name, Payload: json.RawMessage(`{"result":"finished"}`)}
			cursor, err := peer.Client.DeliverWorkflowMessage(ctx, aggregate, namespace, item.AggregateID, msg)
			prior, duplicate := cursors[name]
			if err != nil || (duplicate && cursor != prior) || (!duplicate && cursor != int64(len(cursors)+1)) {
				return "", fmt.Errorf("delivery %s returned cursor %d (prior %d): %v", name, cursor, prior, err)
			}
			cursors[name] = cursor
			return fmt.Sprintf("cursor=%d duplicate=%t", cursor, duplicate), nil
		}
	}
	s.MessageResult(time.Second, "report-1", deliver("report-1"), 2*time.Second, 11*time.Second)
	s.MessageResult(2*time.Second, "report-2", deliver("report-2"), time.Second, 2*time.Second)
	s.Message(2*time.Second, "completion notification", func(time.Time) error { return fmt.Errorf("dropped notification was delivered") })
	s.At(lease, "claim still live at the lease boundary", func(time.Time) error { return poll(peer, 0) })
	s.At(takeover, "peer reclaims expired lease and records retry", func(at time.Time) error {
		wantRetry = at.Add(loom.LoopBackoff(1))
		if err := poll(peer, 1); err != nil {
			return err
		}
		if !firstLook.Equal(at) {
			return fmt.Errorf("takeover look at %s, want %s", firstLook, at)
		}
		return nil
	})
	s.At(takeover, "release stale worker and check fencing", func(time.Time) error {
		close(release)
		err := <-oldResult
		oldResult = nil
		if err != nil {
			return err
		}
		a, err := peer.Client.Approval(ctx, aggregate, namespace, item.AggregateID, "stale")
		if err != nil || a != nil {
			return fmt.Errorf("stale claimant opened approval: %v, err=%v", a, err)
		}
		return old.Close()
	})
	s.At(takeover, "restart with retry and inbox on disk", func(time.Time) error {
		before := opened.Load()
		if store == "postgres" && before <= closed.Load() {
			return fmt.Errorf("peer had no open PostgreSQL session before restart")
		}
		next, err := peer.Restart()
		if err != nil {
			return err
		}
		t.Cleanup(func() {
			if err := next.Close(); err != nil {
				t.Error(err)
			}
		})
		if store == "postgres" && closed.Load() != before {
			return fmt.Errorf("restart closed %d of %d PostgreSQL sessions", closed.Load(), before)
		}
		if n, err := peer.Poll(ctx, 1); err == nil {
			return fmt.Errorf("retired claimant still polled (count %d)", n)
		}
		peer = next
		due, ok, err := readDue()
		if err != nil || !ok || due.Failures != 1 || due.Failure == nil || due.Failure.Code != "review_unavailable" ||
			due.RetryAt == nil || !due.RetryAt.Equal(wantRetry) || !due.NextLook.Equal(wantRetry) ||
			len(due.Waits) != 1 || due.Waits[0].Name != wait.Name || !due.Waits[0].Deadline.Equal(wait.Deadline) {
			return fmt.Errorf("restart lost retry at %s or the wait: %+v, err=%v", wantRetry, due, err)
		}
		if store == "postgres" && opened.Load() <= before {
			return fmt.Errorf("restart read durable state without opening a fresh PostgreSQL session")
		}
		return poll(peer, 0)
	})
	s.At(retry-time.Microsecond, "retry backoff still holds", func(time.Time) error { return poll(peer, 0) })
	s.At(retry, "retry review and commit one decision", func(time.Time) error {
		if err := poll(peer, 1); err != nil {
			return err
		}
		return poll(peer, 0)
	})
	s.MessageResult(retry+time.Second, "report-2 replay after closure", deliver("report-2"), 0)
	var trace strings.Builder
	if err := s.Run(func(format string, args ...any) {
		t.Logf(format, args...)
		fmt.Fprintf(&trace, format+"\n", args...)
	}); err != nil {
		t.Fatal(err)
	}
	if err := poll(peer, 0); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := readDue(); ok || err != nil {
		t.Fatalf("completed workflow is still open: %t, err=%v", ok, err)
	}
	accepted, err := peer.Client.WorkflowInbox(ctx, aggregate, namespace, item.AggregateID, 0, 10)
	if err != nil || len(accepted) != 2 {
		t.Fatalf("inbox accepted %v, want exactly two reports: %v", accepted, err)
	}
	order := accepted[0].DeliveryID + "," + accepted[1].DeliveryID
	if !slices.Equal(seen, []string{order, order}) {
		t.Fatalf("failed look and restart saw different inboxes: %v (stored order %s)", seen, order)
	}
	state, version, err := peer.Client.Load(ctx, "Decision", namespace, audit.AggregateID)
	if err != nil || version != 1 {
		t.Fatalf("recorded %d decisions, want one: %v", version, err)
	}
	decision := state.(*t01State).reports
	if !slices.Equal(decision, []string{"report-1", "report-2"}) {
		t.Fatalf("decision included reports %v", decision)
	}
	return trace.String(), order, fmt.Sprintf("reports=%v version=%d", decision, version)
}

type t01StartItem struct{ loom.CommandBase }

func (*t01StartItem) LoomCommand() string { return "StartItem" }

type t01ItemStarted struct{}

func (*t01ItemStarted) LoomEvent() string { return "ItemStarted" }

type t01RecordDecision struct {
	loom.CommandBase
	Reports []string
}

func (*t01RecordDecision) LoomCommand() string { return "RecordDecision" }

type t01DecisionRecorded struct{ Reports []string }

func (*t01DecisionRecorded) LoomEvent() string { return "DecisionRecorded" }

type t01State struct{ reports []string }

func (s *t01State) Fold(event string, data any) error {
	switch event {
	case "ItemStarted":
	case "DecisionRecorded":
		s.reports = data.(*t01DecisionRecorded).Reports
	default:
		return fmt.Errorf("unexpected event %s", event)
	}
	return nil
}

func t01Registry(look func(context.Context) ([]loom.Command, error)) *loom.Registry {
	return &loom.Registry{Service: "workflow_t01", Aggregates: []*loom.AggregateDef{
		{Name: "Item", Look: look, NewState: func() loom.AggregateState { return &t01State{} }, Commands: []*loom.CommandDef{
			{Name: "StartItem", Emits: []string{"ItemStarted"}, Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) {
				return []any{&t01ItemStarted{}}, nil
			}},
		}},
		{Name: "Decision", NewState: func() loom.AggregateState { return &t01State{} }, Commands: []*loom.CommandDef{
			{Name: "RecordDecision", Emits: []string{"DecisionRecorded"}, Handle: func(_ context.Context, _ loom.AggregateState, cmd loom.Command) ([]any, error) {
				return []any{&t01DecisionRecorded{Reports: cmd.(*t01RecordDecision).Reports}}, nil
			}},
		}},
	}, Events: []*loom.EventDef{
		{Name: "ItemStarted", New: func() any { return &t01ItemStarted{} }},
		{Name: "DecisionRecorded", New: func() any { return &t01DecisionRecorded{} }},
	}}
}
