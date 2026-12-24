package loom

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	reg.Aggregates = []*AggregateDef{&item}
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
