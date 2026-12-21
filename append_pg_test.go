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

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type appendTracer struct {
	statementCounter
	batchMu sync.Mutex
	sizes   []int
}

func (s *appendTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceBatchStartData) context.Context {
	s.batchMu.Lock()
	defer s.batchMu.Unlock()
	s.sizes = append(s.sizes, d.Batch.Len())
	return ctx
}

func (*appendTracer) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (*appendTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func appendClient(t testing.TB, tracer pgx.QueryTracer) *Client {
	t.Helper()
	c, err := New(Config{Registry: spreadRegistry(new(spreadHandled)), DB: checkpointPG(t, tracer)})
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func appendFixture(id uuid.UUID, n int) []*Event {
	rows := make([]*Event, n)
	for i := range rows {
		rows[i] = &Event{
			Service: "spread", Namespace: "alpha", AggregateType: "Spread", AggregateID: id,
			Version: i + 1, Type: spreadTypes[i%len(spreadTypes)], SchemaVersion: 1, At: nowUTC(),
			Data: spreadPayload{N: i}, Meta: Metadata{Actor: fmt.Sprint(i)}, Command: "Run",
		}
	}
	return rows
}

func TestPGAppendPipeline(t *testing.T) {
	ctx := t.Context()
	tr := new(appendTracer)
	c := appendClient(t, tr)
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	tr.take()
	events := appendFixture(uuid.New(), 260)
	if err := c.appendEvents(ctx, tx, events); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var singles int
	for _, s := range tr.take() {
		if strings.HasPrefix(s, "INSERT INTO loom_events ") {
			singles++
		}
	}
	if singles != 0 || !slices.Equal(tr.sizes, []int{128, 128, 4}) {
		t.Fatalf("insert calls: %d single statements, batches %v", singles, tr.sizes)
	}
	rows, err := c.db.Query(ctx, `SELECT global_seq, version, type, actor, command, (data->>'n')::int FROM loom_events ORDER BY global_seq`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var i int
	for rows.Next() {
		var seq int64
		var version, n int
		var typ, actor, command string
		if err := rows.Scan(&seq, &version, &typ, &actor, &command, &n); err != nil {
			t.Fatal(err)
		}
		e := events[i]
		if seq != e.GlobalSeq || version != e.Version || typ != e.Type || actor != e.Meta.Actor || command != e.Command || n != i {
			t.Fatalf("returning or envelope mismatch at %d", i)
		}
		i++
	}
	if rows.Err() != nil || i != len(events) {
		t.Fatalf("read %d: %v", i, rows.Err())
	}
}

func TestPGAppendConflict(t *testing.T) {
	ctx := t.Context()
	c := appendClient(t, nil)
	id := uuid.New()
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	sp, err := tx.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	events := appendFixture(id, 140)
	events[135].Version = 27
	err = c.appendEvents(ctx, sp, events)
	var conflict *ConflictError
	if !errors.As(err, &conflict) || conflict.Version != 27 || conflict.AggregateID != id || conflict.AggregateType != "Spread" {
		t.Fatalf("wrong conflict: %v", err)
	}
	if err := sp.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.appendEvents(ctx, tx, appendFixture(id, 2)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := c.db.QueryRow(ctx, `SELECT count(*) FROM loom_events`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("partial write: %d, %v", count, err)
	}
}

func TestPGAppendLargeEvent(t *testing.T) {
	ctx := t.Context()
	tr := new(appendTracer)
	c := appendClient(t, tr)
	tx, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	events := appendFixture(uuid.New(), 5)
	events[2].Data = strings.Repeat("z", 1<<20)
	if err := c.appendEvents(ctx, tx, events); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(tr.sizes, []int{2, 2}) {
		t.Fatalf("batches %v", tr.sizes)
	}
	var n int
	if err := tx.QueryRow(ctx, `SELECT length(data #>> '{}') FROM loom_events WHERE global_seq=$1`, events[2].GlobalSeq).Scan(&n); err != nil || n != 1<<20 {
		t.Fatalf("oversize event length: %d, %v", n, err)
	}
}

func TestPGAppendConcurrent(t *testing.T) {
	ctx := t.Context()
	c := appendClient(t, nil)
	id := uuid.New()
	// Race two batches for the same stream. The lock orders their commits;
	// the unique constraint rejects exactly one writer at version 1.
	start := make(chan struct{})
	results := make(chan error, 2)
	for range 2 {
		go func() {
			<-start
			tx, err := c.db.Begin(ctx)
			if err == nil {
				err = c.appendEvents(ctx, tx, appendFixture(id, 32))
				if err == nil {
					err = tx.Commit(ctx)
				} else {
					_ = tx.Rollback(ctx)
				}
			}
			results <- err
		}()
	}
	close(start)
	a, b := <-results, <-results
	if b == nil {
		a, b = b, a
	}
	var conflict *ConflictError
	if a != nil || !errors.As(b, &conflict) || conflict.Version != 1 || conflict.AggregateID != id {
		t.Fatalf("writers: %v, %v", a, b)
	}
	var count int
	if err := c.db.QueryRow(ctx, `SELECT count(*) FROM loom_events`).Scan(&count); err != nil || count != 32 {
		t.Fatalf("event count: %d, %v", count, err)
	}
}

// Hide the native pgx adapter to exercise the original portable path with
// identical data, locking, transaction boundaries and durability settings.
type serialAppendTx struct{ Tx }

func BenchmarkPGAppend(b *testing.B) {
	for _, size := range []int{1, 8, 32, 128} {
		for _, native := range []bool{false, true} {
			b.Run(fmt.Sprintf("events=%d/native=%t", size, native), func(b *testing.B) {
				ctx := b.Context()
				c := appendClient(b, nil)
				events := appendFixture(uuid.New(), size)
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					for j, e := range events {
						e.Version = i*size + j + 1
					}
					tx, err := c.db.Begin(ctx)
					if err != nil {
						b.Fatal(err)
					}
					if !native {
						tx = serialAppendTx{tx}
					}
					if err := c.appendEvents(ctx, tx, events); err != nil {
						_ = tx.Rollback(ctx)
						b.Fatal(err)
					}
					if err := tx.Commit(ctx); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(b.N*size)/b.Elapsed().Seconds(), "events/s")
				var count int
				if err := c.db.QueryRow(ctx, `SELECT count(*) FROM loom_events`).Scan(&count); err != nil || count != b.N*size {
					b.Fatalf("event count %d, %v", count, err)
				}
			})
		}
	}
}

func TestPGAppendCommitOrder(t *testing.T) {
	ctx := t.Context()
	c := appendClient(t, nil)
	c.logLockWait = 200 * time.Millisecond
	first, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Rollback(ctx)
	batch := appendFixture(uuid.New(), 32)
	if err := c.appendEvents(ctx, first, batch); err != nil {
		t.Fatal(err)
	}
	// A different stream cannot pass an uncommitted global sequence, even
	// after every pipelined RETURNING result has been drained.
	other := appendFixture(uuid.New(), 2)
	next, err := c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	err = c.appendEvents(ctx, next, other)
	_ = next.Rollback(ctx)
	var blocked *LogLockError
	if !errors.As(err, &blocked) {
		t.Fatalf("expected log lock wait, got %v", err)
	}
	if err := first.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	next, err = c.db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Rollback(ctx)
	if err := c.appendEvents(ctx, next, other); err != nil {
		t.Fatal(err)
	}
	if err := next.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if other[0].GlobalSeq <= batch[len(batch)-1].GlobalSeq {
		t.Fatal("out of order append")
	}
}
