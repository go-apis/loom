package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type t03WakeSample struct {
	at      time.Time
	latency time.Duration
	oldest  time.Duration
}

func (s *t03WakeSample) poll(t testing.TB, c *Client, ref ChildRef) {
	t.Helper()
	due, ok := w04Due(t, c, ref)
	if !ok {
		t.Fatal("wake did not leave a due row")
	}
	s.oldest = t03StoreDueAge(t, c, due.NextLook)
	s.at = time.Time{}
	g05PollCompletionWake(t, c, ref)
	if s.at.IsZero() || s.at.Before(due.NextLook) {
		t.Fatalf("wake not observed by due look: due=%s look=%s", due.NextLook, s.at)
	}
	s.latency = s.at.Sub(due.NextLook)
}

func t03GroupFixture(t testing.TB, store string, size int) (*Client, OperationPlan, *t03WakeSample) {
	t.Helper()
	c := g02Client(t, store)
	plan := g02Plan(size, t03StoreTime(t, c).Add(time.Hour))
	opts := OperationAdvance{Dispatch: OperationDispatch{MaxConcurrent: size, MaxAttempts: 1, Owner: "operations"}}
	wake := new(t03WakeSample)
	c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
		if look := LookingAt(ctx); look.Woken {
			wake.at = look.At
		}
		return g02Look(ctx, plan, opts, nil)
	}
	return c, plan, wake
}

func t03FinishGroup(t testing.TB, c *Client, ref ChildRef, plan OperationPlan, wake *t03WakeSample) {
	t.Helper()
	for _, group := range slices.Backward(plan.Groups) {
		for _, child := range slices.Backward(group.Children) {
			ok, err := c.FinishOperationChildWithEvidence(t.Context(), ref, plan.ID, child.ID, 1, g02Result, []string{"synthetic-report"})
			if err != nil || !ok {
				t.Fatalf("finish %s: accepted=%t err=%v", child.ID, ok, err)
			}
		}
	}
	wake.poll(t, c, ref)
}

func t03AssertJoined(t testing.TB, c *Client, ref ChildRef, size int) {
	t.Helper()
	view, ok, err := c.OperationView(t.Context(), ref, "A")
	if err != nil || !ok || !view.Joined || view.Verdict != OperationPassed ||
		view.Revision != int64(size+2) || len(view.Groups) != 2 {
		t.Fatalf("operation size=%d: joined=%t verdict=%s revision=%d groups=%d exists=%t err=%v",
			size, view.Joined, view.Verdict, view.Revision, len(view.Groups), ok, err)
	}
	if view.Groups[0].Heading != "Build" || view.Groups[1].Heading != "Quality" {
		t.Fatalf("group headings: %q, %q", view.Groups[0].Heading, view.Groups[1].Heading)
	}
	children := 0
	for _, group := range view.Groups {
		if !group.Settled || group.Verdict != OperationPassed {
			t.Fatalf("group %s: settled=%t verdict=%s", group.ID, group.Settled, group.Verdict)
		}
		for _, child := range group.Children {
			if child.Status != OperationSucceeded || child.Attempt != 1 || len(child.Attempts) != 1 ||
				!slices.Equal(child.Attempts[0].Evidence, []string{"synthetic-report"}) {
				t.Fatalf("incomplete child %s: %+v", child.ID, child)
			}
			children++
		}
	}
	if children != size {
		t.Fatalf("joined %d children, want %d", children, size)
	}
	for event, want := range map[string]int{"ChildActionRecorded": size, "OperationJoined": 1} {
		if got := t03Count(t, c, "loom_events",
			"service=$1 AND namespace=$2 AND aggregate_id=$3 AND type=$4", c.reg.Service, ref.Namespace, ref.ID, event); got != want {
			t.Fatalf("recorded %d %s events, want %d", got, event, want)
		}
	}
}

func t03RetireGroup(t testing.TB, c *Client, ref ChildRef) {
	t.Helper()
	// The join's own event schedules a final look. Do that fixture cleanup
	// outside the lifecycle sample so it cannot claim the next run's slot.
	g01Due(t, c, ref)
	pollWorkflow(t, c, 1, 1)
	t03CheckBacklogStatus(t, c, 0, time.Time{})
}

func BenchmarkWorkflowT03SingleTurn(b *testing.B) {
	for _, store := range w07Stores(b) {
		b.Run(store, func(b *testing.B) {
			t03BenchmarkWake(b, store, false)
		})
	}
}

func BenchmarkWorkflowT03DuplicateBurst(b *testing.B) {
	for _, store := range w07Stores(b) {
		b.Run(store, func(b *testing.B) {
			t03BenchmarkWake(b, store, true)
		})
	}
}

func t03BenchmarkWake(b *testing.B, store string, burst bool) {
	c := workflowClient(b, store)
	c.log = t03Quiet
	var wake t03WakeSample
	var ref ChildRef
	var calls int
	var callbackErr error
	c.reg.Aggregates[0].Look = func(ctx context.Context) ([]Command, error) {
		look := LookingAt(ctx)
		calls++
		wake.at = look.At
		if burst {
			callbackErr = t03OriginalDelivery(look, ref)
		} else if look.ID != ref.ID || !look.Woken || len(look.Inbox) != 0 {
			callbackErr = fmt.Errorf("unexpected single wake: %+v", look)
		}
		LookDone(ctx)
		return nil, callbackErr
	}
	setup := func() {
		ref = ChildRef{"Item", "ns", seedWorkflow(b, c, t03StoreTime(b, c).Add(time.Hour))}
		calls, callbackErr = 0, nil
	}
	exercise := func() {
		if burst {
			t03SendBurst(b, c, ref)
		} else if err := c.WakeLoop(b.Context(), ref.Aggregate, ref.Namespace, ref.ID); err != nil {
			b.Fatal(err)
		}
		wake.poll(b, c, ref)
	}
	check := func() {
		if calls != 1 || callbackErr != nil {
			b.Fatalf("expected one successful turn: calls=%d err=%v", calls, callbackErr)
		}
		if burst {
			t03AssertInboxClosed(b, c, ref)
		} else {
			t03CheckBacklogStatus(b, c, 0, time.Time{})
		}
	}

	// Warm the same delivery, claim and settlement path before sampling it.
	setup()
	exercise()
	check()

	var samples []time.Duration
	var oldest time.Duration
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		setup()
		b.StartTimer()
		exercise()
		b.StopTimer()
		check()
		samples = append(samples, wake.latency)
		oldest = max(oldest, wake.oldest)
		b.StartTimer()
	}
	setup()
	writes := t03CountWrites(b, c, "loom_loop_due", "loom_workflow_inbox")
	exercise()
	check()
	want := 3 // wake, claim, settle
	if burst {
		want += 2 // accept one delivery and handle it
		b.ReportMetric(float64(t03BurstSize*b.N)/b.Elapsed().Seconds(), "deliveries/s")
	}
	if got := writes(); got < want {
		b.Fatalf("row write probe counted %d writes, want at least %d", got, want)
	} else {
		t03Report(b, b.N, samples, oldest, float64(got))
	}
}

func BenchmarkWorkflowT03Grouped(b *testing.B) {
	for _, store := range w07Stores(b) {
		for _, size := range []int{5, 20, 100} {
			b.Run(fmt.Sprintf("%s/%d", store, size), func(b *testing.B) {
				c, plan, wake := t03GroupFixture(b, store, size)
				// Keep first-use event floor writes out of both the timed
				// samples and the later row-write probe.
				warm := g02Seed(b, c)
				pollWorkflow(b, c, 1, 1)
				t03FinishGroup(b, c, warm, plan, wake)
				t03AssertJoined(b, c, warm, size)
				t03RetireGroup(b, c, warm)

				var samples []time.Duration
				var oldest time.Duration
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					ref := g02Seed(b, c)
					b.StartTimer()
					pollWorkflow(b, c, 1, 1)
					t03FinishGroup(b, c, ref, plan, wake)
					b.StopTimer()
					t03AssertJoined(b, c, ref, size)
					t03RetireGroup(b, c, ref)
					samples = append(samples, wake.latency)
					oldest = max(oldest, wake.oldest)
					b.StartTimer()
				}

				ref := g02Seed(b, c)
				writes := t03CountWrites(b, c, "loom_loop_due", "loom_events", "loom_event_floors",
					"loom_operation_plans", "loom_operation_runs", "loom_operation_history")
				pollWorkflow(b, c, 1, 1)
				t03FinishGroup(b, c, ref, plan, wake)
				transitions := size + 2
				t03AssertJoined(b, c, ref, size)
				rows := writes()
				t03RetireGroup(b, c, ref)
				if rows < 4*size {
					b.Fatalf("grouped row write probe counted only %d writes for %d children", rows, size)
				}
				b.ReportMetric(float64(size*b.N)/b.Elapsed().Seconds(), "children/s")
				t03Report(b, transitions*b.N, samples, oldest, float64(rows)/float64(transitions))
			})
		}
	}
}

// Run with -benchtime=1x for one complete 10,000-row fixture per sample.
func BenchmarkWorkflowT03RestartDrain(b *testing.B) {
	for _, store := range w07Stores(b) {
		workerCounts := []int{1}
		if store == "postgres" {
			workerCounts = append(workerCounts, 2)
		}
		for _, workers := range workerCounts {
			b.Run(fmt.Sprintf("%s/workers=%d", store, workers), func(b *testing.B) {
				c := workflowClient(b, store)
				c.log = t03Quiet
				const remaining = t03ActiveInstances - loopBatch
				var samples []time.Duration
				var oldest time.Duration
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					backlog, claimants, closeWorkers := t03RestartBacklog(b, c, t03ActiveInstances, workers)
					oldest = max(oldest, t03StoreDueAge(b, c, backlog.due))
					b.StartTimer()
					t03CheckClaims(b, t03StartDrains(b.Context(), claimants, remaining), remaining)
					b.StopTimer()
					closeWorkers()
					backlog.check(b, c)
					samples = append(samples, backlog.latencies[loopBatch:]...)
					b.StartTimer()
				}

				backlog, claimants, closeWorkers := t03RestartBacklog(b, c, t03ActiveInstances, workers)
				defer closeWorkers()
				writes := t03CountWrites(b, c, "loom_loop_due")
				t03CheckClaims(b, t03StartDrains(b.Context(), claimants, remaining), remaining)
				backlog.check(b, c)
				rows := writes()
				if rows < 2*remaining {
					b.Fatalf("drain row write probe counted %d writes for %d drained rows", rows, remaining)
				}
				t03Report(b, remaining*b.N, samples, oldest, float64(rows)/remaining)
			})
		}
	}
}

func BenchmarkWorkflowT03Status(b *testing.B) {
	for _, store := range w07Stores(b) {
		b.Run(store+"/active=10000", func(b *testing.B) {
			c := workflowClient(b, store)
			c.log = t03Quiet
			backlog := t03SeedBacklog(b, c, t03ActiveInstances)
			t03CheckBacklogStatus(b, c, t03ActiveInstances, backlog.due)
			b.ReportAllocs()
			for b.Loop() {
				t03CheckBacklogStatus(b, c, t03ActiveInstances, backlog.due)
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "reads/s")
			b.ReportMetric(float64(t03StoreDueAge(b, c, backlog.due))/float64(time.Microsecond), "oldest_due_us")
		})
		for _, size := range []int{5, 20, 100} {
			b.Run(fmt.Sprintf("%s/grouped=%d", store, size), func(b *testing.B) {
				c, plan, wake := t03GroupFixture(b, store, size)
				ref := g02Seed(b, c)
				pollWorkflow(b, c, 1, 1)
				t03FinishGroup(b, c, ref, plan, wake)
				t03AssertJoined(b, c, ref, size)
				t03RetireGroup(b, c, ref)
				b.ReportAllocs()
				for b.Loop() {
					view, ok, err := c.OperationView(b.Context(), ref, plan.ID)
					if err != nil || !ok || !view.Joined || view.Revision != int64(size+2) {
						b.Fatalf("joined status: found=%t joined=%t revision=%d err=%v", ok, view.Joined, view.Revision, err)
					}
				}
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "reads/s")
			})
		}
	}
}

func t03Report(b *testing.B, transitions int, samples []time.Duration, oldest time.Duration, writesPerTransition float64) {
	b.Helper()
	if transitions == 0 || len(samples) == 0 {
		b.Fatal("no completed transitions or wake samples")
	}
	t03ReportPercentiles(b, "wake", samples)
	b.ReportMetric(float64(oldest)/float64(time.Microsecond), "oldest_due_us")
	b.ReportMetric(float64(transitions)/b.Elapsed().Seconds(), "transitions/s")
	b.ReportMetric(writesPerTransition, "row_writes/transition")
}

func t03ReportPercentiles(b *testing.B, name string, samples []time.Duration) {
	b.Helper()
	slices.Sort(samples)
	for _, p := range []int{50, 95, 99} {
		rank := (p*len(samples) + 99) / 100
		b.ReportMetric(float64(samples[rank-1])/float64(time.Microsecond), fmt.Sprintf("%s_p%d_us", name, p))
	}
}

// Row triggers on disposable test stores include native PostgreSQL writes,
// count multi-row claims per row, and roll back with failed transactions.
// Install only after timing, and append observations to avoid a shared counter
// row serializing competing claimants. Probe writes are never counted.
func t03CountWrites(t testing.TB, c *Client, tables ...string) func() int {
	t.Helper()
	w04Exec(t, c, `CREATE TABLE t03_row_writes (table_name text NOT NULL)`)
	if c.pool != nil {
		w04Exec(t, c, `CREATE FUNCTION t03_count_write() RETURNS trigger LANGUAGE plpgsql AS $body$
			BEGIN
				INSERT INTO t03_row_writes (table_name) VALUES (TG_TABLE_NAME);
				RETURN NULL;
			END;
			$body$`)
	}
	for _, table := range tables {
		if c.pool != nil {
			w04Exec(t, c, fmt.Sprintf(`CREATE TRIGGER t03_count_write AFTER INSERT OR UPDATE OR DELETE ON %s
				FOR EACH ROW EXECUTE FUNCTION t03_count_write()`, table))
			continue
		}
		for _, verb := range []string{"INSERT", "UPDATE", "DELETE"} {
			w04Exec(t, c, fmt.Sprintf(`CREATE TRIGGER t03_count_%s_%s AFTER %s ON %s
				BEGIN INSERT INTO t03_row_writes (table_name) VALUES ('%s'); END`, table, verb, verb, table, table))
		}
	}
	return func() int {
		return t03Count(t, c, "t03_row_writes", "true")
	}
}

// BenchmarkWorkflowT03RiggerPlan runs the plan of TestWorkflowT03RiggerPlan
// on a started client, so the times include the wait for the loop runner's next
// poll, which the other T03 benchmarks leave out. A child works for 20 to 400
// ms. A second plan, not timed, counts the rows written and what is left in the
// store. Run with -benchtime=1x: a plan takes about half a minute.
func BenchmarkWorkflowT03RiggerPlan(b *testing.B) {
	for _, store := range w07Stores(b) {
		b.Run(store, func(b *testing.B) {
			var free, slot []time.Duration
			var elapsed time.Duration
			for b.Loop() {
				b.StopTimer()
				c := g02Client(b, store)
				plan, fails := t03RiggerPlan(b, t03StoreTime(b, c).Add(7*24*time.Hour))
				b.StartTimer()
				ref := t03RunRigger(b, c, plan, fails)
				b.StopTimer()
				record := t03AssertRigger(b, c, ref, plan, fails)
				elapsed += record.elapsed
				for _, start := range record.starts {
					if start.passed {
						slot = append(slot, start.at.Sub(start.ready))
					} else {
						free = append(free, start.at.Sub(start.ready))
					}
				}
				b.StartTimer()
			}

			c := g02Client(b, store)
			t03Compact(b, c)
			empty := t03Stored(b, c)
			plan, fails := t03RiggerPlan(b, t03StoreTime(b, c).Add(7*24*time.Hour))
			t03CountWrites(b, c, "loom_loop_due", "loom_events", "loom_event_floors",
				"loom_operation_plans", "loom_operation_runs", "loom_operation_history")
			ref := t03RunRigger(b, c, plan, fails)
			revisions := t03AssertRigger(b, c, ref, plan, fails).revisions
			rowsWritten := t03LogWrites(b, c, revisions)
			left := t03Stored(b, c)
			t03Compact(b, c)
			compact := t03Stored(b, c)

			var total t03Table
			var compacted int64
			for _, name := range t03SortedTables(left) {
				rows, data, disk := left[name].rows-empty[name].rows, compact[name].data-empty[name].data, left[name].disk-empty[name].disk
				small := compact[name].disk - empty[name].disk
				if rows == 0 && disk == 0 {
					continue
				}
				b.Logf("left in %-24s rows=%d row_bytes=%d disk_bytes=%d compacted_disk_bytes=%d", name, rows, data, disk, small)
				total.rows, total.data, total.disk = total.rows+rows, total.data+data, total.disk+disk
				compacted += small
			}
			b.Logf("samples: %d starts with a free slot, %d that waited for a slot; %d revisions", len(free), len(slot), revisions)
			if len(free) == 0 || len(slot) == 0 {
				b.Fatal("the plan must have children of both kinds")
			}
			t03ReportPercentiles(b, "start", free)
			t03ReportPercentiles(b, "slot_wait", slot)
			b.ReportMetric(elapsed.Seconds()/float64(b.N), "plan_s")
			b.ReportMetric(float64(rowsWritten)/float64(revisions), "row_writes/transition")
			b.ReportMetric(float64(total.rows), "rows_left")
			b.ReportMetric(float64(total.data), "row_bytes_left")
			b.ReportMetric(float64(total.disk), "disk_bytes_left")
			b.ReportMetric(float64(compacted), "compacted_bytes_left")
		})
	}
}

// t03RunRigger runs one plan to its end on a started client of its own. Work
// begins once the start is committed, as a provider's would.
func t03RunRigger(b *testing.B, base *Client, plan OperationPlan, fails map[string]bool) ChildRef {
	b.Helper()
	ctx, cancel := context.WithTimeout(b.Context(), 5*time.Minute)
	defer cancel()
	ref := g02Seed(b, base)
	worker, closeWorker := t03Open(b, base, func(ctx context.Context) ([]Command, error) {
		return g02Look(ctx, plan, t03RiggerDispatch, nil)
	})
	defer closeWorker()
	if err := worker.Start(ctx, time.Second); err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := worker.Close(context.Background()); err != nil {
			b.Error(err)
		}
	}()

	ordinal := make(map[string]int)
	for _, group := range plan.Groups {
		for _, child := range group.Children {
			ordinal[child.ID] = len(ordinal)
		}
	}
	var providers sync.WaitGroup
	defer providers.Wait()
	failed := make(chan error, t03RiggerSize+t03RiggerFails)
	work := func(id string, attempt int) {
		time.Sleep(20*time.Millisecond + time.Duration((ordinal[id]*157+attempt*61)%381)*time.Millisecond)
		// The store's clock compares the retry time, and it is this host's.
		report := t03RiggerFinish(fails, id, attempt, nowUTC().Add(time.Second))
		ok, err := base.FinishOperationChildWithEvidence(ctx, ref, plan.ID, id, attempt, report, []string{"synthetic-report"})
		if err != nil || !ok {
			failed <- fmt.Errorf("finish %s/%d: accepted=%t: %w", id, attempt, ok, err)
		}
	}

	seen := make(map[string]int)
	var revision int64
	poll := time.NewTicker(5 * time.Millisecond)
	defer poll.Stop()
	for joined := false; ; {
		select {
		case err := <-failed:
			b.Fatal(err)
		case <-ctx.Done():
			b.Fatal("the plan did not finish in time")
		case <-poll.C:
		}
		if joined {
			// The join's own event brings one last look, which ends the loop.
			if _, active := w04Due(b, base, ref); !active {
				return ref
			}
			continue
		}
		var now int64
		err := base.db.QueryRow(ctx, `SELECT revision FROM loom_operation_runs WHERE service=$1 AND aggregate_id=$2`,
			base.reg.Service, ref.ID).Scan(&now)
		if errors.Is(err, ErrNoRows) || err == nil && now == revision {
			continue
		}
		if err != nil {
			b.Fatal(err)
		}
		run := g06Read(b, base, ref)
		revision, joined = run.Version, run.Joined
		for _, child := range run.Children {
			if child.Status == OperationRunning && child.Attempt > seen[child.ID] {
				seen[child.ID] = child.Attempt
				providers.Go(func() { work(child.ID, child.Attempt) })
			}
		}
	}
}

func t03LogWrites(b *testing.B, c *Client, revisions int64) (total int64) {
	b.Helper()
	rows, err := c.db.Query(b.Context(), `SELECT table_name, count(*) FROM t03_row_writes GROUP BY table_name ORDER BY table_name`)
	if err != nil {
		b.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var table string
		var n int64
		if err := rows.Scan(&table, &n); err != nil {
			b.Fatal(err)
		}
		b.Logf("written to %-22s rows=%d per_transition=%.3f", table, n, float64(n)/float64(revisions))
		total += n
	}
	if err := rows.Err(); err != nil {
		b.Fatal(err)
	}
	return total
}

// t03Table is what one table holds. data counts the stored column values on
// PostgreSQL and the record payloads on SQLite. disk counts the pages of the
// table, of its indexes and, on PostgreSQL, of its TOAST table.
type t03Table struct{ rows, data, disk int64 }

func t03SortedTables(tables map[string]t03Table) []string {
	var names []string
	for name := range tables {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// t03Compact rewrites the store, so that disk no longer counts the space of
// rows that were replaced or deleted.
func t03Compact(b *testing.B, c *Client) {
	b.Helper()
	var err error
	if c.pool != nil {
		_, err = c.pool.Exec(b.Context(), "VACUUM FULL")
	} else {
		_, err = c.sqlite.ExecContext(b.Context(), "VACUUM")
	}
	if err != nil {
		b.Fatal(err)
	}
}

func t03Stored(b *testing.B, c *Client) map[string]t03Table {
	b.Helper()
	ctx := b.Context()
	names := t03Strings(b, c, `SELECT relname FROM pg_class WHERE relkind='r' AND relnamespace=current_schema()::regnamespace`,
		`SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'`)
	tables := make(map[string]t03Table)
	for _, name := range names {
		if !strings.HasPrefix(name, "loom_") {
			continue // the write counter's own table
		}
		var table t03Table
		var err error
		if c.pool != nil {
			var sizes []string
			for _, column := range t03Strings(b, c, `SELECT quote_ident(attname) FROM pg_attribute
				WHERE attrelid='`+name+`'::regclass AND attnum>0 AND NOT attisdropped`, "") {
				sizes = append(sizes, "coalesce(pg_column_size("+column+"),0)")
			}
			err = c.pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*), coalesce(sum(%s),0)::bigint, pg_total_relation_size('%s') FROM %s`,
				strings.Join(sizes, "+"), name, name)).Scan(&table.rows, &table.data, &table.disk)
		} else {
			err = c.sqlite.QueryRowContext(ctx, fmt.Sprintf(`SELECT (SELECT count(*) FROM %s),
				(SELECT coalesce(sum(payload),0) FROM dbstat WHERE name='%s'),
				(SELECT coalesce(sum(pgsize),0) FROM dbstat WHERE name IN (SELECT name FROM sqlite_master WHERE tbl_name='%s'))`,
				name, name, name)).Scan(&table.rows, &table.data, &table.disk)
		}
		if err != nil {
			b.Fatalf("size of %s: %v", name, err)
		}
		tables[name] = table
	}
	return tables
}

func t03Strings(b *testing.B, c *Client, postgres, sqlite string) (all []string) {
	b.Helper()
	add := func(next func() bool, scan func(...any) error, err func() error) {
		for next() {
			var s string
			if err := scan(&s); err != nil {
				b.Fatal(err)
			}
			all = append(all, s)
		}
		if err := err(); err != nil {
			b.Fatal(err)
		}
	}
	if c.pool != nil {
		rows, err := c.pool.Query(b.Context(), postgres)
		if err != nil {
			b.Fatal(err)
		}
		defer rows.Close()
		add(rows.Next, rows.Scan, rows.Err)
		return all
	}
	rows, err := c.sqlite.QueryContext(b.Context(), sqlite)
	if err != nil {
		b.Fatal(err)
	}
	defer rows.Close()
	add(rows.Next, rows.Scan, rows.Err)
	return all
}
