package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	t03ActiveInstances = 10_000
	t03BurstSize       = 1_000
)

var t03Quiet = slog.New(slog.DiscardHandler)

func TestWorkflowT03DueAge(t *testing.T) {
	due := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, offset := range []time.Duration{-time.Microsecond, 0, 16 * time.Millisecond} {
		age, err := t03DueAge(due.Add(offset), due)
		if age != offset || (err != nil) != (offset < 0) {
			t.Errorf("due age at offset %s: got %s, err=%v; want the signed offset and an error only for a negative age", offset, age, err)
		}
	}
}

func t03Delivery(ref ChildRef) WorkflowDelivery {
	// Unique across fixtures, stable within a burst.
	return WorkflowDelivery{Source: "synthetic", DeliveryID: ref.ID.String(), Payload: []byte(`{"result":"original"}`)}
}

func TestWorkflowT03DuplicateBurstRecoversFailedTurn(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		base := workflowClient(t, store)
		schedule := faultschedule.New(3, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		var c *Client
		var closeStore func() error
		open := func() {
			var err error
			c, _, closeStore, err = newWorkflowTestClient(Config{
				DB: base.pool, SQLitePath: base.sqlitePath, Registry: base.reg,
				Generation: -1, LoopFailureLimit: 2, Logger: t03Quiet,
			}, schedule.Clock())
			if err != nil {
				t.Fatal(err)
			}
		}
		open()
		defer func() {
			if err := closeStore(); err != nil {
				t.Error(err)
			}
		}()
		ref := ChildRef{"Item", "ns", seedWorkflow(t, c, schedule.Clock().Now().Add(time.Hour))}
		calls := 0
		c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			calls++
			LookDone(ctx)
			if err := t03OriginalDelivery(LookingAt(ctx), ref); err != nil {
				t.Error(err)
				return nil, err
			}
			if calls == 1 {
				return nil, errors.New("synthetic interruption before settling the report")
			}
			return nil, nil
		}
		t03SendBurst(t, c, ref)
		var wakeVersion int64
		if err := c.db.QueryRow(t.Context(), `SELECT wake_version FROM loom_loop_due
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
			c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID).Scan(&wakeVersion); err != nil || wakeVersion != 1 {
			t.Fatalf("burst left wake version %d, want exactly one wake: %v", wakeVersion, err)
		}
		pollWorkflow(t, c, 1, 1)
		failed, found := w04Due(t, c, ref)
		if !found || failed.Failures != 1 || failed.Parked || failed.Ready || calls != 1 {
			t.Fatalf("after failed turn: due=%+v found=%t calls=%d", failed, found, calls)
		}
		if n := t03Count(t, c, "loom_workflow_inbox",
			"service=$1 AND namespace=$2 AND aggregate_type=$3 AND aggregate_id=$4 AND NOT handled",
			c.reg.Service, ref.Namespace, ref.Aggregate, ref.ID); n != 1 {
			t.Fatalf("failed turn left %d pending inbox rows, want one", n)
		}
		if err := closeStore(); err != nil {
			t.Fatal(err)
		}
		open()
		pollWorkflow(t, c, 1, 0)
		schedule.At(failed.NextLook.Sub(schedule.Clock().Now()), "retry from durable due time", func(time.Time) error {
			pollWorkflow(t, c, 1, 1)
			return nil
		})
		if err := schedule.Run(t.Logf); err != nil {
			t.Fatal(err)
		}
		t03AssertInboxClosed(t, c, ref)
		cursor, err := c.DeliverWorkflowMessage(t.Context(), ref.Aggregate, ref.Namespace, ref.ID, t03Delivery(ref))
		if err != nil || cursor != 1 || calls != 2 {
			t.Fatalf("late duplicate: cursor=%d err=%v total callbacks=%d", cursor, err, calls)
		}
		pollWorkflow(t, c, 1, 0)
	})
}

func TestWorkflowT03GroupedCompletion(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		for _, size := range []int{5, 20, 100} {
			t.Run(fmt.Sprint(size), func(t *testing.T) {
				c, plan, wake := t03GroupFixture(t, store, size)
				ref := g02Seed(t, c)
				pollWorkflow(t, c, 1, 1)
				pending := g05Parity(t, c, ref)
				if pending.Joined || pending.Verdict != OperationPending || pending.Revision != 1 {
					t.Fatalf("after first dispatch: %+v", pending)
				}
				t03FinishGroup(t, c, ref, plan, wake)
				t03AssertJoined(t, c, ref, size)
				t03RetireGroup(t, c, ref)
				view := g05Parity(t, c, ref)
				if !view.Joined || view.Verdict != OperationPassed {
					t.Fatalf("retained operation: %+v", view)
				}
			})
		}
	})
}

func TestWorkflowT03RestartDrainsBacklog(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		t.Run("restart", func(t *testing.T) {
			c := workflowClient(t, store)
			backlog, workers, closeWorkers := t03RestartBacklog(t, c, 2*loopBatch+1, 1)
			defer closeWorkers()
			n, err := t03Drain(t.Context(), workers[0], loopBatch+1)
			if err != nil || n != loopBatch+1 {
				t.Fatalf("restart claims=%d err=%v", n, err)
			}
			backlog.check(t, c)
		})
		if store == "postgres" {
			t.Run("competing_workers", t03TestCompetingWorkers)
		}
	})
}

// Competing processes exercise PostgreSQL's SKIP LOCKED claims.
func t03TestCompetingWorkers(t *testing.T) {
	c := workflowClient(t, "postgres")
	const count = 3*loopBatch + 1
	backlog := t03SeedBacklog(t, c, count)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	claimed := make(chan uuid.UUID, 2)
	release := make(chan struct{})
	var workers []*Client
	for range 2 {
		first := true
		worker, closeWorker := t03Open(t, c, func(ctx context.Context) ([]Command, error) {
			if first {
				first = false
				claimed <- LookingAt(ctx).ID
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return backlog.look(ctx)
		})
		t.Cleanup(closeWorker)
		workers = append(workers, worker)
	}
	results := t03StartDrains(ctx, workers, count)
	defer func() {
		cancel()
		for range results {
		}
	}()
	var heads [2]uuid.UUID
	for i := range heads {
		select {
		case heads[i] = <-claimed:
		case <-ctx.Done():
			t.Fatal("both workers must have separate claimed batches before either settles")
		}
	}
	if heads[0] == heads[1] {
		t.Fatalf("both claimants entered the same instance: %s", heads[0])
	}
	status, err := c.LoopsStatus(ctx)
	if err != nil || status.Instances != count || status.Leased != 2*loopBatch ||
		status.Ready != count-2*loopBatch || status.OldestDue == nil {
		t.Fatalf("while both workers hold claims: status=%+v err=%v", status, err)
	}
	close(release)
	t03CheckClaims(t, results, count)
	backlog.check(t, c)
}

// Running each claimant with a fresh client and pool exercises the native
// PostgreSQL path. SQLite closes and reopens the same file.
func t03Open(t testing.TB, base *Client, look func(context.Context) ([]Command, error)) (*Client, func()) {
	t.Helper()
	reg := *base.reg
	item := *reg.Aggregates[0]
	item.Look = look
	reg.Aggregates = append([]*AggregateDef{&item}, base.reg.Aggregates[1:]...)
	var pool *pgxpool.Pool
	if base.pool != nil {
		var err error
		pool, err = pgxpool.NewWithConfig(t.Context(), base.pool.Config())
		if err != nil {
			t.Fatal(err)
		}
	}
	c, err := New(Config{DB: pool, SQLitePath: base.sqlitePath, Registry: &reg, Generation: -1, Logger: t03Quiet})
	if err != nil {
		if pool != nil {
			pool.Close()
		}
		t.Fatal(err)
	}
	return c, sync.OnceFunc(func() {
		if sqlite, ok := c.db.(*sqliteStorage); ok {
			if err := sqlite.db.Close(); err != nil {
				t.Error(err)
			}
		} else {
			pool.Close()
		}
	})
}

type t03Backlog struct {
	due        time.Time
	mu         sync.Mutex
	visits     map[uuid.UUID]int
	latencies  []time.Duration
	unexpected int
}

func t03SeedBacklog(t testing.TB, c *Client, count int) *t03Backlog {
	t.Helper()
	ctx := t.Context()
	backlog := &t03Backlog{
		due:    t03StoreTime(t, c).Add(-time.Second),
		visits: make(map[uuid.UUID]int, count), latencies: make([]time.Duration, 0, count),
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for range count {
		id := uuid.New()
		if _, err := tx.Exec(ctx, `INSERT INTO loom_loop_due
			(service, aggregate_type, namespace, aggregate_id, next_look)
			VALUES ($1,'Item','ns',$2,$3)`, c.reg.Service, id, backlog.due); err != nil {
			t.Fatal(err)
		}
		backlog.visits[id] = 0
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return backlog
}

func (b *t03Backlog) look(ctx context.Context) ([]Command, error) {
	look := LookingAt(ctx)
	latency, err := t03DueAge(look.At, b.due)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, known := b.visits[look.ID]; !known || look.Namespace != "ns" || look.Aggregate != "Item" {
		b.unexpected++
		return nil, fmt.Errorf("unexpected backlog look: %s/%s/%s", look.Namespace, look.Aggregate, look.ID)
	}
	b.visits[look.ID]++
	b.latencies = append(b.latencies, latency)
	LookDone(ctx)
	return nil, nil
}

func (b *t03Backlog) check(t testing.TB, c *Client) {
	t.Helper()
	for id, visits := range b.visits {
		if visits != 1 {
			t.Fatalf("instance %s got %d callbacks, want one", id, visits)
		}
	}
	if b.unexpected != 0 || len(b.latencies) != len(b.visits) {
		t.Fatalf("backlog callbacks=%d unexpected=%d", len(b.latencies), b.unexpected)
	}
	t03CheckBacklogStatus(t, c, 0, time.Time{})
}

func t03CheckBacklogStatus(t testing.TB, c *Client, want int, due time.Time) {
	t.Helper()
	status, err := c.LoopsStatus(t.Context())
	if err != nil || status.Instances != int64(want) || status.Ready != int64(want) ||
		status.Leased != 0 || status.ExpiredLeases != 0 || status.Parked != 0 || status.Failing != 0 {
		t.Fatalf("want %d ready instances: status=%+v err=%v", want, status, err)
	}
	if want == 0 {
		if status.OldestDue != nil || status.OldestReady != nil {
			t.Fatalf("empty backlog has oldest samples: %+v", status)
		}
	} else if status.OldestDue == nil || status.OldestReady == nil ||
		!status.OldestDue.NextLook.Equal(due) || !status.OldestReady.NextLook.Equal(due) {
		t.Fatalf("backlog oldest samples: due=%+v ready=%+v want=%s", status.OldestDue, status.OldestReady, due)
	}
}

func t03RestartBacklog(t testing.TB, base *Client, count, workers int) (*t03Backlog, []*Client, func()) {
	t.Helper()
	backlog := t03SeedBacklog(t, base, count)
	t03CheckBacklogStatus(t, base, count, backlog.due)
	old, closeOld := t03Open(t, base, backlog.look)
	defer closeOld()
	pollWorkflow(t, old, loopBatch, loopBatch)
	closeOld()
	if n := len(backlog.latencies); n != loopBatch {
		t.Fatalf("old worker ran %d callbacks before reopening, want %d", n, loopBatch)
	}
	t03CheckBacklogStatus(t, base, count-loopBatch, backlog.due)
	var reopened []*Client
	var closers []func()
	for range workers {
		worker, closeWorker := t03Open(t, base, backlog.look)
		t.Cleanup(closeWorker)
		if worker.loopWorker == old.loopWorker {
			t.Fatal("restart reused retired claimant identity")
		}
		reopened = append(reopened, worker)
		closers = append(closers, closeWorker)
	}
	return backlog, reopened, func() {
		for _, closeWorker := range closers {
			closeWorker()
		}
	}
}

func t03Drain(ctx context.Context, worker *Client, maxClaims int) (int, error) {
	claims := 0
	for claims <= maxClaims {
		n, err := worker.lookDue(ctx, loopBatch)
		claims += n
		if err != nil || n == 0 {
			return claims, err
		}
	}
	return claims, fmt.Errorf("claim count exceeded fixture size %d", maxClaims)
}

type t03Claims struct {
	n   int
	err error
}

func t03StartDrains(ctx context.Context, workers []*Client, maxClaims int) <-chan t03Claims {
	results := make(chan t03Claims, len(workers))
	var group sync.WaitGroup
	for _, worker := range workers {
		group.Go(func() {
			n, err := t03Drain(ctx, worker, maxClaims)
			results <- t03Claims{n, err}
		})
	}
	go func() {
		group.Wait()
		close(results)
	}()
	return results
}

func t03CheckClaims(t testing.TB, results <-chan t03Claims, want int) {
	t.Helper()
	var total int
	for result := range results {
		if result.err != nil || result.n == 0 {
			t.Errorf("worker made %d claims: %v", result.n, result.err)
		}
		total += result.n
	}
	if total != want || t.Failed() {
		t.Fatalf("drained %d claims, want %d", total, want)
	}
}

func t03OriginalDelivery(look Looking, ref ChildRef) error {
	if look.ID != ref.ID || !look.Woken {
		return fmt.Errorf("unexpected burst look: id=%s woken=%t", look.ID, look.Woken)
	}
	return t03CheckReceipt(look.Inbox, ref)
}

func t03CheckReceipt(inbox []WorkflowMessage, ref ChildRef) error {
	if len(inbox) != 1 {
		return fmt.Errorf("burst produced %d receipts, want one", len(inbox))
	}
	msg := inbox[0]
	want := t03Delivery(ref)
	if msg.Cursor != 1 || msg.Source != want.Source || msg.DeliveryID != want.DeliveryID ||
		string(msg.Payload) != string(want.Payload) {
		return fmt.Errorf("duplicate changed original receipt: %+v payload=%s", msg, msg.Payload)
	}
	return nil
}

func t03SendBurst(t testing.TB, c *Client, ref ChildRef) {
	t.Helper()
	msg := t03Delivery(ref)
	for i := range t03BurstSize {
		if i == 1 {
			msg.Payload = []byte(`{"result":"duplicate"}`)
		}
		if cursor, err := c.DeliverWorkflowMessage(t.Context(), ref.Aggregate, ref.Namespace, ref.ID, msg); err != nil || cursor != 1 {
			t.Fatalf("delivery %d: cursor=%d err=%v", i, cursor, err)
		}
	}
}

func t03AssertInboxClosed(t testing.TB, c *Client, ref ChildRef) {
	t.Helper()
	t03CheckBacklogStatus(t, c, 0, time.Time{})
	inbox, err := c.WorkflowInbox(t.Context(), ref.Aggregate, ref.Namespace, ref.ID, 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := t03CheckReceipt(inbox, ref); err != nil {
		t.Fatal(err)
	}
	if n := t03Count(t, c, "loom_workflow_inbox",
		"service=$1 AND namespace=$2 AND aggregate_id=$3 AND handled", c.reg.Service, ref.Namespace, ref.ID); n != 1 {
		t.Fatalf("handled inbox rows=%d, want one", n)
	}
}

func t03StoreTime(t testing.TB, c *Client) time.Time {
	t.Helper()
	at, err := c.agentClock(t.Context(), c.db)
	if err != nil {
		t.Fatal(err)
	}
	return at
}

func t03StoreDueAge(t testing.TB, c *Client, due time.Time) time.Duration {
	t.Helper()
	age, err := t03DueAge(t03StoreTime(t, c), due)
	if err != nil {
		t.Fatal(err)
	}
	return age
}

func t03DueAge(at, due time.Time) (time.Duration, error) {
	age := at.Sub(due)
	if age < 0 {
		return age, fmt.Errorf("negative due age %s: due=%s store time=%s", age, due, at)
	}
	return age, nil
}

func t03Count(t testing.TB, c *Client, table, where string, args ...any) int {
	t.Helper()
	var n int
	if err := c.db.QueryRow(t.Context(), "SELECT count(*) FROM "+table+" WHERE "+where, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

const (
	t03RiggerSize  = 300
	t03RiggerFails = 30
	t03RiggerDepth = 10
)

var t03RiggerDispatch = OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: 4, MaxAttempts: 3, Owner: "operations"}}

// t03RiggerPlan has the shape of a plan that onboards a whole tenant: six
// groups of 50 children, each with chains of 10, 10, 10, 8, 7 and 5. Every
// second chain also depends on the group before it, at a level that keeps the
// longest chain at 10. The children in fails do not pass their first attempt.
func t03RiggerPlan(t testing.TB, deadline time.Time) (plan OperationPlan, fails map[string]bool) {
	t.Helper()
	plan = g01Plan("A", deadline)
	plan.Groups = nil
	fails = make(map[string]bool)
	id := func(group, chain, level int) string { return fmt.Sprintf("g%d-c%d-%02d", group, chain, level) }
	for g, heading := range []string{"Accounts", "Domains", "DNS", "Storage", "Services", "Checks"} {
		group := OperationGroup{ID: fmt.Sprintf("g%d", g), Heading: heading}
		for chain, length := range []int{10, 10, 10, 8, 7, 5} {
			for level := range length {
				child := OperationChild{ID: id(g, chain, level), Requirement: OperationRequired}
				if level > 0 {
					child.DependsOn = append(child.DependsOn, id(g, chain, level-1))
					if g > 0 && chain%2 == 0 && level%3 == 2 {
						child.DependsOn = append(child.DependsOn, id(g-1, chain, level-1))
					}
				}
				if len(group.Children)%10 == 3 {
					fails[child.ID] = true
				}
				group.Children = append(group.Children, child)
			}
		}
		plan.Groups = append(plan.Groups, group)
	}

	// Both the test and the benchmark claim this shape, so check it here.
	groupOf, depth := make(map[string]int), make(map[string]int)
	crossing, deepest := 0, 0
	for g, group := range plan.Groups {
		for _, child := range group.Children {
			groupOf[child.ID], depth[child.ID] = g, 1
			for _, dep := range child.DependsOn { // listed before its dependents
				depth[child.ID] = max(depth[child.ID], depth[dep]+1)
				if groupOf[dep] != g {
					crossing++
				}
			}
			deepest = max(deepest, depth[child.ID])
		}
	}
	if len(plan.Groups) != 6 || len(depth) != t03RiggerSize || len(fails) != t03RiggerFails || deepest != t03RiggerDepth || crossing == 0 {
		t.Fatalf("plan has %d groups, %d children, %d failing, depth %d and %d dependencies across groups",
			len(plan.Groups), len(depth), len(fails), deepest, crossing)
	}
	return plan, fails
}

func t03RiggerDeps(plan OperationPlan) map[string][]string {
	deps := make(map[string][]string)
	for _, group := range plan.Groups {
		for _, child := range group.Children {
			deps[child.ID] = child.DependsOn
		}
	}
	return deps
}

// t03RiggerFinish is the report of an attempt: a failure that may be retried
// for the first attempt of a child in fails, and a success for any other.
func t03RiggerFinish(fails map[string]bool, id string, attempt int, retryAt time.Time) OperationFinish {
	if fails[id] && attempt == 1 {
		return OperationFinish{Failure: &WorkflowFailure{
			Class: FailureInfrastructure, Code: "synthetic_failure", Remedy: "retry", RetryAt: retryAt,
		}}
	}
	return g02Result
}

// t03RiggerStart is the first start of a child with dependencies. Passed says
// that a turn after ready gave every free slot to other children.
type t03RiggerStart struct {
	ready, at time.Time
	passed    bool
}

type t03RiggerRecord struct {
	revisions int64
	elapsed   time.Duration
	starts    []t03RiggerStart
}

// t03AssertRigger checks a finished plan against what the store recorded. It
// walks every revision of the run, not samples of it, so a child that started
// too early or a fifth running child shows even if no reader saw it.
func t03AssertRigger(t testing.TB, c *Client, ref ChildRef, plan OperationPlan, fails map[string]bool) t03RiggerRecord {
	t.Helper()
	deps, limit := t03RiggerDeps(plan), t03RiggerDispatch.Dispatch.MaxConcurrent
	rows, err := c.db.Query(t.Context(), `SELECT revision, recorded_at, delta FROM loom_operation_history
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND operation_id=$5 ORDER BY revision`,
		c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, plan.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	var record t03RiggerRecord
	var began, ended time.Time
	children := make(map[string]OperationChildRun)
	succeededAt := make(map[string]time.Time)
	passed := make(map[string]bool)
	running, starts, successes, failures, joins := 0, 0, 0, 0, 0
	ready := func(id string) (at time.Time, ok bool) {
		for _, dep := range deps[id] {
			done, ok := succeededAt[dep]
			if !ok {
				return time.Time{}, false
			}
			if done.After(at) {
				at = done
			}
		}
		return at, true
	}
	for rows.Next() {
		var revision int64
		var at *time.Time
		var raw []byte
		if err := rows.Scan(&revision, &at, &raw); err != nil {
			t.Fatal(err)
		}
		if at == nil || revision != record.revisions+1 || joins != 0 {
			t.Fatalf("revision %d after %d: recorded=%v joins=%d", revision, record.revisions, at, joins)
		}
		record.revisions = revision
		if revision == 1 {
			began = *at
		}
		ended = *at
		var delta operationHistoryDelta
		if err := json.Unmarshal(raw, &delta); err != nil {
			t.Fatal(err)
		}
		if delta.Joined {
			joins++
		}
		dispatched := false
		for _, child := range delta.Children {
			before := children[child.ID]
			children[child.ID] = child
			switch {
			case child.Status == OperationRunning:
				readyAt, ok := ready(child.ID)
				if !ok || child.Attempt != before.Attempt+1 {
					t.Fatalf("revision %d started %s/%d after attempt %d, dependencies finished=%t",
						revision, child.ID, child.Attempt, before.Attempt, ok)
				}
				if child.Attempt > 1 && (before.Status != OperationRetryWait || at.Before(before.Finish.Failure.RetryAt)) {
					t.Fatalf("revision %d started %s/%d too early from %+v", revision, child.ID, child.Attempt, before)
				}
				if child.Attempt == 1 && len(deps[child.ID]) > 0 {
					record.starts = append(record.starts, t03RiggerStart{ready: readyAt, at: *at, passed: passed[child.ID]})
				}
				dispatched = true
				running++
				starts++
			case before.Status == OperationRunning:
				running--
				if fails[child.ID] && child.Attempt == 1 {
					failures++
					if child.Status != OperationRetryWait {
						t.Fatalf("revision %d: failed attempt left %+v", revision, child)
					}
					continue
				}
				if child.Status != OperationSucceeded {
					t.Fatalf("revision %d: accepted finish left %+v", revision, child)
				}
				succeededAt[child.ID] = *at
				successes++
			case child.Status != OperationQueued || revision != 1:
				t.Fatalf("revision %d: unexpected change from %+v to %+v", revision, before, child)
			}
		}
		if running > limit {
			t.Fatalf("revision %d has %d children running, limit %d", revision, running, limit)
		}
		if dispatched {
			for id, child := range children {
				if _, ok := ready(id); ok && child.Status == OperationQueued {
					passed[id] = true
				}
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	record.elapsed = ended.Sub(began)
	if starts != t03RiggerSize+t03RiggerFails || successes != t03RiggerSize || len(succeededAt) != t03RiggerSize ||
		failures != t03RiggerFails || running != 0 || joins != 1 {
		t.Fatalf("history has %d starts, %d successes of %d children, %d failures, %d still running and %d joins",
			starts, successes, len(succeededAt), failures, running, joins)
	}

	// The commands of the turns are events of their own: each attempt was
	// handed out once, and nothing was stopped.
	type attempt struct {
		id     string
		number int
	}
	handedOut := make(map[attempt]int)
	joined := 0
	for after := int64(0); ; {
		events, err := c.readLog(t.Context(), c.db, after, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if len(events) == 0 {
			break
		}
		for _, event := range events {
			after = event.GlobalSeq
			switch event.Type {
			case "OperationJoined":
				joined++
			case "ChildActionRecorded":
				var recorded g02WorkEvent
				if err := json.Unmarshal(event.raw, &recorded); err != nil {
					t.Fatal(err)
				}
				if recorded.Action.Kind != OperationStartAttempt {
					t.Fatalf("unexpected action: %+v", recorded.Action)
				}
				handedOut[attempt{recorded.Action.Child.ID, recorded.Action.Child.Attempt}]++
			}
		}
	}
	for each, times := range handedOut {
		if times != 1 {
			t.Fatalf("attempt %+v was handed out %d times", each, times)
		}
	}
	if len(handedOut) != starts || joined != 1 {
		t.Fatalf("event log has %d attempts and %d joins, want %d and one", len(handedOut), joined, starts)
	}

	view := g05Parity(t, c, ref)
	if !view.Joined || view.Verdict != OperationPassed || view.Revision != record.revisions || len(view.Groups) != len(plan.Groups) {
		t.Fatalf("final view: joined=%t verdict=%s revision=%d groups=%d", view.Joined, view.Verdict, view.Revision, len(view.Groups))
	}
	for i, group := range view.Groups {
		if !group.Settled || group.Verdict != OperationPassed || len(group.Children) != len(plan.Groups[i].Children) {
			t.Fatalf("group %s: settled=%t verdict=%s children=%d", group.ID, group.Settled, group.Verdict, len(group.Children))
		}
		for _, child := range group.Children {
			want := 1
			if fails[child.ID] {
				want = 2
			}
			accepted := 0
			for _, attempt := range child.Attempts {
				if attempt.Status == OperationSucceeded {
					accepted++
				}
			}
			if child.Status != OperationSucceeded || child.Attempt != want || len(child.Attempts) != want || accepted != 1 {
				t.Fatalf("child %s: status=%s attempts=%d accepted successes=%d", child.ID, child.Status, child.Attempt, accepted)
			}
		}
	}
	return record
}

func TestWorkflowT03RiggerPlan(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		base := g02Client(t, store)
		schedule := faultschedule.New(3, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		clock := schedule.Clock()
		plan, fails := t03RiggerPlan(t, clock.Now().Add(7*24*time.Hour))
		deps := t03RiggerDeps(plan)
		limit := t03RiggerDispatch.Dispatch.MaxConcurrent

		var kill func()
		base.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
			cmds, err := g02Look(ctx, plan, t03RiggerDispatch, nil)
			if kill != nil {
				kill()
			}
			return cmds, err
		}
		var c *Client
		var poll func(context.Context, int) (int, error)
		var closeStore func() error
		open := func() {
			t.Helper()
			var err error
			c, poll, closeStore, err = newWorkflowTestClient(Config{
				DB: base.pool, SQLitePath: base.sqlitePath, Registry: base.reg, Generation: -1, Logger: t03Quiet,
			}, clock)
			if err != nil {
				t.Fatal(err)
			}
		}
		open()
		defer func() {
			if err := closeStore(); err != nil {
				t.Error(err)
			}
		}()
		// Never pollWorkflow: it sleeps when the wall clock steps back.
		turn := func(want int) {
			t.Helper()
			if n, err := poll(t.Context(), 1); err != nil || n != want {
				t.Fatalf("poll claimed %d, want %d: %v", n, want, err)
			}
		}

		ref := ChildRef{"Item", "ns", seedWorkflow(t, c, clock.Now())}
		// What the providers saw, kept apart from Loom's own record.
		started, succeeded := make(map[string]int), make(map[string]int)
		accepted := 0
		finish := func(child OperationChildRun) {
			t.Helper()
			report := t03RiggerFinish(fails, child.ID, child.Attempt, clock.Now().Add(20*time.Second))
			g02Report(t, c, ref, child.ID, child.Attempt, report, true, nil)
			g02Report(t, c, ref, child.ID, child.Attempt, g02Result, false, nil) // a repeat is not a second finish
			accepted++
			if report.Failure == nil {
				succeeded[child.ID]++
			}
		}
		read := func() (OperationControlledRun, []OperationChildRun) {
			t.Helper()
			run := g06Read(t, c, ref)
			var running []OperationChildRun
			for _, child := range run.Children {
				if child.Status == OperationRunning {
					running = append(running, child)
				}
			}
			if len(running) > limit {
				t.Fatalf("%d children run at once, limit %d", len(running), limit)
			}
			return run, running
		}

		restarts := 0
		for turns := 0; ; turns++ {
			if turns > 2*(t03RiggerSize+t03RiggerFails) {
				t.Fatalf("no join after %d turns and %d finishes", turns, accepted)
			}
			clock.Jump(time.Second)
			turn(1)
			run, running := read()
			if run.Joined {
				break
			}
			for _, child := range running {
				if started[child.ID] == child.Attempt {
					continue
				}
				started[child.ID] = child.Attempt
				for _, dep := range deps[child.ID] {
					if succeeded[dep] != 1 {
						t.Fatalf("%s started with %d finishes of %s", child.ID, succeeded[dep], dep)
					}
				}
			}
			if len(running) == 0 { // nothing left to run but retries
				due, found := w04Due(t, c, ref)
				if !found || !due.NextLook.After(clock.Now()) {
					t.Fatalf("no child runs and none is waiting for its retry: %+v", due)
				}
				clock.Jump(due.NextLook.Sub(clock.Now()))
				continue
			}

			switch {
			case restarts == 0 && accepted >= 110 && len(running) == limit:
				// A clean reopen between turns, with four children running.
				restarts++
				if err := closeStore(); err != nil {
					t.Fatal(err)
				}
				open()
				turn(0)
				if again, _ := read(); again.Version != run.Version {
					t.Fatalf("reopening moved the run from revision %d to %d", run.Version, again.Version)
				}
			case restarts == 1 && accepted >= 220 && len(running) == limit:
				// A simulated kill. The process loses its store in the middle of
				// a turn, when it has chosen what to start but committed nothing.
				// It gives up neither the turn's lease nor anything else.
				restarts++
				finish(running[0])
				before, _ := read()
				clock.Jump(time.Second)
				died := false
				kill = func() {
					died = true
					if err := closeStore(); err != nil {
						t.Error(err)
					}
				}
				_, _ = poll(t.Context(), 1)
				kill = nil
				if !died {
					t.Fatal("the turn to kill was never made")
				}
				open()
				if due, found := w04Due(t, c, ref); !found || due.LeasedUntil == nil || !due.LeasedUntil.After(clock.Now()) {
					t.Fatalf("the killed process should leave its lease behind: %+v", due)
				}
				turn(0)
				finish(running[1]) // providers report whether or not a process holds the turn
				after, left := read()
				if after.Version != before.Version+1 || len(left) != limit-2 {
					t.Fatalf("the killed turn left revision %d with %d running, want %d and %d",
						after.Version, len(left), before.Version+1, limit-2)
				}
				clock.Jump(loopLease)
				continue
			}
			// Finish one to all of them, the last started first.
			slices.Reverse(running)
			for _, child := range running[:min(len(running), 1+turns%limit)] {
				finish(child)
			}
		}
		if restarts != 2 || accepted != t03RiggerSize+t03RiggerFails || len(succeeded) != t03RiggerSize {
			t.Fatalf("%d restarts, %d accepted finishes, %d children succeeded", restarts, accepted, len(succeeded))
		}
		for id, times := range succeeded {
			if times != 1 {
				t.Fatalf("%s has %d accepted successes", id, times)
			}
		}
		clock.Jump(LoopSoon) // the join's own event brings one last look
		turn(1)
		t03CheckBacklogStatus(t, c, 0, time.Time{})
		t03AssertRigger(t, c, ref, plan, fails)
	})
}
