package loom

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// Close waits for the workers that Start left behind, hands back what they had
// claimed and closes the store the client opened, and Status tells about it on
// either store.
func TestProductGapG14(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		open := func(t *testing.T, reg *Registry) *Client {
			t.Helper()
			c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg, Generation: -1})
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			return c
		}
		service := func(name string) *Registry {
			reg := snapshotDispatchRegistry(0)
			reg.Service = name
			return reg
		}
		// closed checks what every completed Close leaves.
		closed := func(t *testing.T, c *Client) {
			t.Helper()
			if n := c.work.running(); n != 0 {
				t.Errorf("%d workers are left", n)
			}
			_, err := c.db.Exec(t.Context(), `SELECT 1`)
			if store.DB == nil && (err == nil || err.Error() != "sql: database is closed") {
				t.Errorf("the client's own SQLite handle answers after Close: %v", err)
			}
			if store.DB != nil && (err != nil || store.DB.Ping(t.Context()) != nil) {
				t.Errorf("the caller's pool does not answer after Close: %v", err)
			}
			if err := c.Close(t.Context()); err != nil {
				t.Errorf("second Close: %v", err)
			}
			if err := c.Start(t.Context(), time.Second); !errors.Is(err, ErrClosed) {
				t.Errorf("Start after Close = %v, want ErrClosed", err)
			}
		}
		unclaimed := func(t *testing.T, c *Client) *Status {
			t.Helper()
			status, err := c.Status(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if status.Claims == nil || len(status.Claims) != 0 {
				t.Fatalf("claims are left: %+v", status.Claims)
			}
			return status
		}

		t.Run("cancel during a tick", func(t *testing.T) {
			reg := service("tick")
			c := open(t, reg)
			ticking, finish := make(chan struct{}), make(chan struct{})
			var once sync.Once
			tick := func(ctx context.Context) error {
				once.Do(func() { close(ticking) })
				<-finish // it does not heed its context
				return ctx.Err()
			}
			if err := c.Every("work", time.Hour, tick); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if err := c.Start(ctx, 10*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			<-ticking
			status, err := c.Status(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if len(status.Claims) != 1 {
				t.Fatalf("claims during the tick = %+v", status.Claims)
			}
			if got := status.Claims[0]; got.Kind != "timer" || got.Key != scheduleKeyPrefix+"work" || got.Owner != c.WorkerID() || !got.Here || !got.Until.After(time.Now()) {
				t.Fatalf("claim during the tick = %+v, owner %s", got, c.WorkerID())
			}

			cancel()
			short, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer stop()
			if err := c.Close(short); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Close during the tick = %v, want its deadline", err)
			}
			if status, err := c.Status(t.Context()); err != nil || len(status.Claims) != 1 {
				t.Fatalf("a Close that gave up took the store or the claim: %+v, %v", status, err)
			}
			answer := make(chan error, 1)
			go func() { answer <- c.Close(t.Context()) }()
			select {
			case err := <-answer:
				t.Fatalf("Close answered during the tick: %v", err)
			case <-time.After(50 * time.Millisecond):
			}
			close(finish)
			if err := <-answer; err != nil {
				t.Fatal(err)
			}
			closed(t, c)

			// Another client finds the tick due, not leased.
			next := open(t, service("tick"))
			if err := next.Every("work", time.Hour, tick); err != nil {
				t.Fatal(err)
			}
			if _, err := next.db.Exec(t.Context(), `INSERT INTO loom_instances (service, instance, generation, revision, seen_at) VALUES ($1,$2,3,'build',now())`, "tick", uuid.New()); err != nil {
				t.Fatal(err)
			}
			if _, err := next.db.Exec(t.Context(), `INSERT INTO loom_outbox (service, ordering_key, envelope) VALUES ($1,'key','{}')`, "tick"); err != nil {
				t.Fatal(err)
			}
			status = unclaimed(t, next)
			if len(status.Schedules) != 1 || status.Schedules[0].NextAt == nil || status.Schedules[0].NextAt.After(time.Now().Add(time.Second)) {
				t.Errorf("schedules = %+v, want work due now", status.Schedules)
			}
			if len(status.Runners) != 1 || status.Runners[0].Runner != "projection:Notes" {
				t.Errorf("runners = %+v", status.Runners)
			}
			if len(status.Instances) != 1 || status.Instances[0].Revision != "build" || time.Since(status.Instances[0].SeenAt).Abs() > time.Minute {
				t.Errorf("instances = %+v", status.Instances)
			}
			if status.Timers.OldestDue == nil || !status.Timers.OldestDue.Equal(*status.Schedules[0].NextAt) || status.Timers.Overdue != 1 {
				t.Errorf("timers = %+v", status.Timers)
			}
			if status.OutboxDepth != 1 || status.OutboxOldest == nil || time.Since(*status.OutboxOldest).Abs() > time.Minute {
				t.Errorf("outbox = %d, %v", status.OutboxDepth, status.OutboxOldest)
			}
			if depth, age, err := next.OutboxDepth(t.Context()); err != nil || depth != 1 || age.Abs() > time.Minute {
				t.Errorf("OutboxDepth = %d, %s, %v", depth, age, err)
			}
			if err := next.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			closed(t, next)
		})

		t.Run("cancel during a batch", func(t *testing.T) {
			reg := service("batch")
			working := make(chan struct{})
			var handled atomic.Int32 // the order of a claimed chunk is not defined
			reg.Aggregates[0].Commands[0].Handle = func(ctx context.Context, _ AggregateState, _ Command) ([]any, error) {
				if handled.Add(1) == 2 {
					close(working)
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return []any{&onlineNote{Email: "1"}}, nil
			}
			c := open(t, reg)
			if err := c.Start(t.Context(), 10*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			var commands []Command
			for range 3 {
				commands = append(commands, &plannedCmd{CommandBase: CommandBase{Namespace: "acme", AggregateID: uuid.New()}, Note: "x"})
			}
			id, err := c.EnqueueBatch(t.Context(), "acme", commands)
			if err != nil {
				t.Fatal(err)
			}
			<-working
			claims, err := c.Claims(t.Context())
			if err != nil || len(claims) != 2 {
				t.Fatalf("claims = %+v, %v", claims, err)
			}
			for _, claim := range claims {
				if claim.Kind != "batch" || claim.Owner != c.WorkerID() || !claim.Here || !claim.Until.After(time.Now()) {
					t.Errorf("claim = %+v", claim)
				}
			}
			// Close cancels what Start's own context has not.
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			closed(t, c)
			next := open(t, service("batch"))
			unclaimed(t, next)
			if pending := countResource(t, next, `SELECT count(*) FROM loom_batch_items WHERE batch_id=$1 AND status='pending'`, id); pending != 2 {
				t.Errorf("%d items are pending, want the interrupted one and the one after it", pending)
			}
			if b, err := next.GetBatch(t.Context(), id); err != nil || b.Done != 1 || b.Failed != 0 {
				t.Errorf("batch = %+v, %v", b, err)
			}
			// An item that another worker has claimed is left to it until the
			// claim is stale.
			execResource(t, next, `UPDATE loom_batch_items SET status='working', claimed_at=now()
				WHERE batch_id=$1 AND seq=(SELECT min(seq) FROM loom_batch_items WHERE batch_id=$1 AND status='pending')`, id)
			if n, err := next.batchStep(t.Context()); err != nil || n != 1 {
				t.Errorf("worked on %d items (%v), want the unclaimed one", n, err)
			}
			execResource(t, next, `UPDATE loom_batch_items SET claimed_at=now() - make_interval(secs => 180) WHERE batch_id=$1 AND status='working'`, id)

			// The next one does what is left, and only that.
			done := handled.Load()
			if err := next.Start(t.Context(), 10*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, "the rest of the batch", 10*time.Second, func() bool {
				b, err := next.GetBatch(t.Context(), id)
				return err == nil && b.Status == "completed" && b.Done == 3 && b.Failed == 0
			})
			if done != 2 {
				t.Errorf("%d commands ran before Close, want 2", done)
			}
			if err := next.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
		})

		// SQLite reads the clock again for each now() in a statement, so a
		// claim that asks twice can disagree with itself about its owner.
		t.Run("every claim has its owner", func(t *testing.T) {
			reg := service("owned")
			var c *Client
			var claims []ClaimStatus
			var claimsErr error
			var once sync.Once
			reg.Aggregates[0].Commands[0].Handle = func(ctx context.Context, _ AggregateState, _ Command) ([]any, error) {
				once.Do(func() { claims, claimsErr = c.Claims(context.WithoutCancel(ctx)) })
				return []any{&onlineNote{Email: "1"}}, nil
			}
			c = open(t, reg)
			owned := func(claims []ClaimStatus, want int) {
				t.Helper()
				n := 0
				for _, claim := range claims {
					if claim.Owner == c.WorkerID() {
						n++
					}
				}
				if len(claims) != want || n != want {
					t.Errorf("%d claims, %d with their owner, want %d", len(claims), n, want)
				}
			}
			var commands []Command
			for range batchChunk {
				commands = append(commands, &plannedCmd{CommandBase: CommandBase{Namespace: "acme", AggregateID: uuid.New()}, Note: "x"})
			}
			if _, err := c.EnqueueBatch(t.Context(), "acme", commands); err != nil {
				t.Fatal(err)
			}
			if n, err := c.batchStep(t.Context()); err != nil || n != batchChunk || claimsErr != nil {
				t.Fatal(n, err, claimsErr)
			}
			owned(claims, batchChunk)

			var submissions []*effectSubmission
			for i := range batchChunk {
				e := &effectSubmission{effectScope: &effectScope{c: c, scope: "process:P"}, key: strconv.Itoa(i)}
				if row, err := e.reserve(t.Context(), json.RawMessage(`{}`)); err != nil || row.status != "new" {
					t.Fatal(row, err)
				}
				submissions = append(submissions, e)
			}
			effects := func() []ClaimStatus {
				t.Helper()
				claims, err := c.Claims(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				return claims
			}
			owned(effects(), batchChunk)
			for _, e := range submissions {
				if err := e.reclaim(t.Context(), "running"); err != nil {
					t.Fatal(err)
				}
			}
			owned(effects(), batchChunk)
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			unclaimed(t, open(t, service("owned")))
		})

		// What a worker could not hand back itself, for one because its
		// connection broke. Only this client's claims are touched.
		t.Run("claims left by workers", func(t *testing.T) {
			config := resourceTestConfig(store, &inventoryTestDriver{})
			c := openResourceTest(t, config)
			provisionResources(t, c)
			other := openResourceTest(t, config)
			if other.WorkerID() == c.WorkerID() || c.WorkerID() == "" {
				t.Fatalf("workers %q and %q", c.WorkerID(), other.WorkerID())
			}
			// Its runners would take the attempts before this test does.
			c.mayClaim.Store(true)
			claim := func(owner *Client, name string) {
				t.Helper()
				until := time.Now().Add(time.Minute).UTC().Truncate(time.Microsecond)
				at := until.Add(-time.Hour)
				execResource(t, c, `INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at, claimed_by, claimed_until, claimed_due)
					VALUES ($1,'ns',$2,'Note','{}','{}',$3,$4,$3,$5)`, "Lease", name, until, owner.WorkerID(), at)
				execResource(t, c, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look, leased_until, lease_worker, lease_worker_until)
					VALUES ($1,'Lease',$2,$3,$4,$5,$6,$5)`, "Lease", name, uuid.New(), at, until, owner.WorkerID())
				execResource(t, c, `INSERT INTO loom_effects (service, scope, key, status, provider_key, intent, submit_until, submit_worker, submit_worker_until)
					VALUES ($1,'process:P',$2,'running','key','{}',$3,$4,$3)`, "Lease", name, until, owner.WorkerID())
				in := newResourceTestInstance()
				held, ok, err := owner.claimResourceAttempt(t.Context(), reloadResource(t, c, openResource(t, c, in, "pod")), owner.WorkerID(), time.Minute)
				if err != nil || !ok {
					t.Fatal(ok, err)
				}
				orphan := resourceTestHandle(held, `{"id":"`+name+`"}`)
				orphan.Key.Name = "orphan-" + name
				if _, ok, err := owner.claimResourceCleanup(t.Context(), orphan, owner.WorkerID(), time.Minute); err != nil || !ok {
					t.Fatal(ok, err)
				}
			}
			claim(c, "mine")
			claim(other, "theirs")
			// "Once" evidence is not a claim, and stays.
			execResource(t, c, `INSERT INTO loom_effects (service, scope, key, status) VALUES ('Lease','process:P','once','running')`)
			owners := func(c *Client) map[string]int {
				t.Helper()
				claims, err := c.Claims(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				n := map[string]int{}
				for _, claim := range claims {
					if claim.Here != (claim.Owner == c.WorkerID()) || claim.Key == "" {
						t.Errorf("claim = %+v", claim)
					}
					n[claim.Owner]++
				}
				return n
			}
			if n := owners(c); len(n) != 2 || n[c.WorkerID()] != 5 || n[other.WorkerID()] != 5 {
				t.Fatalf("claims by owner = %v", n)
			}
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			closed(t, c)
			if n := owners(other); len(n) != 1 || n[other.WorkerID()] != 5 {
				t.Fatalf("claims by owner after Close = %v", n)
			}
			var due time.Time
			if err := other.db.QueryRow(t.Context(), `SELECT fire_at FROM loom_timers WHERE key='mine'`).Scan(&due); err != nil || due.After(time.Now()) {
				t.Errorf("the released timer is due %s (%v)", due, err)
			}
			if n := countResource(t, other, `SELECT count(*) FROM loom_effects WHERE service='Lease' AND status='running'`); n != 3 {
				t.Errorf("%d effects are unsettled, want all 3", n)
			}
			if n := countResource(t, other, `SELECT count(*) FROM loom_effects WHERE key='mine' AND in_doubt_at IS NOT NULL`); n != 1 {
				t.Error("the interrupted submission is not in doubt")
			}
			if err := other.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
		})

		t.Run("never started", func(t *testing.T) {
			// Not even migrated: there is nothing to release.
			c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: service("idle"), Generation: -1})
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			closed(t, c)
		})
	})
}
