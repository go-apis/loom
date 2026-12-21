package loom

import (
	"context"
	"errors"
	"fmt"
	"reflect"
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

func TestRoadmapAllocAppendBatch(t *testing.T) {
	for _, n := range []int{0, 2, 3, 127, 128} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			events := appendFixture(uuid.New(), n)
			sealed := make([][]byte, n)
			for i, e := range events {
				// Change one stream component at a time, with runs of identical streams.
				if i >= 2 {
					e.Namespace = "beta"
				}
				if i >= 3 {
					e.Service = "other"
				}
				if i >= 4 {
					e.AggregateType = "Other"
				}
				if i >= 5 {
					e.AggregateID = uuid.Nil
				}
				e.Meta.CorrelationID = fmt.Sprintf("corr-%d", i)
				e.Meta.CausationID = fmt.Sprintf("cause-%d", i)
				e.Command = fmt.Sprintf("cmd-%d", i)
				sealed[i] = []byte(fmt.Sprintf(`{"n":%d}`, i))
			}
			batch := buildAppendBatch(events, sealed)
			if batch.Len() != n || cap(batch.QueuedQueries) != n {
				t.Fatalf("queued queries len/cap = %d/%d, want %d/%d", batch.Len(), cap(batch.QueuedQueries), n, n)
			}
			for i, q := range batch.QueuedQueries {
				e := events[i]
				want := []any{e.Service, e.Namespace, e.AggregateType, e.AggregateID, i + 1, e.Type,
					e.SchemaVersion, e.At, e.Meta.CorrelationID, e.Meta.CausationID, fmt.Sprint(i), sealed[i], e.Command}
				if q.SQL != insertEventSQL || q.Fn != nil || !reflect.DeepEqual(q.Arguments, want) {
					t.Fatalf("incorrect insert at row %d: %+v", i, q)
				}
				// Extending one query's arguments must never overwrite the next query.
				_ = append(q.Arguments, "extra")
			}
		})
	}
}

func TestRoadmapAllocAppendBounds(t *testing.T) {
	events := []*Event{{}, {}, {}}
	payload := make([]byte, 1<<20)
	sealed := [][]byte{nil, payload, nil}
	for _, tc := range []struct {
		name  string
		actor string
		want  int
	}{
		{"exact byte limit", "", 3},
		{"one byte over", "a", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			events[1].Meta.Actor = tc.actor
			if got := appendGroupSize(events, sealed); got != tc.want {
				t.Fatalf("group size %d, want %d", got, tc.want)
			}
		})
	}
}

type appendArgsTracer struct {
	appendTracer
	args [][]any
}

func (tr *appendArgsTracer) TraceBatchQuery(_ context.Context, _ *pgx.Conn, d pgx.TraceBatchQueryData) {
	if d.SQL == insertEventSQL {
		tr.args = append(tr.args, d.Args)
	}
}

func TestRoadmapAllocAppendTrace(t *testing.T) {
	ctx := t.Context()
	tr := new(appendArgsTracer)
	c := appendClient(t, tr)
	events := appendFixture(uuid.New(), 132)
	for i, e := range events {
		e.Meta.CorrelationID = fmt.Sprintf("corr-%d", i)
		e.Meta.CausationID = fmt.Sprintf("cause-%d", i)
		e.Command = fmt.Sprintf("cmd-%d", i)
	}
	for _, group := range [][]*Event{events[:130], events[130:]} {
		tx, err := c.db.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if err := c.appendEvents(ctx, tx, group); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(tr.sizes, []int{128, 2, 2}) || len(tr.args) != len(events) {
		t.Fatalf("traced batches %v and %d inserts", tr.sizes, len(tr.args))
	}
	rows, err := c.db.Query(ctx, `SELECT global_seq, version, correlation_id, causation_id, actor, command
		FROM loom_events ORDER BY global_seq`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for i, e := range events {
		payload := []byte(fmt.Sprintf(`{"n":%d}`, i))
		if !reflect.DeepEqual(tr.args[i], insertEventArgs(e, payload)) {
			t.Fatalf("traced arguments changed for version %d: %v", e.Version, tr.args[i])
		}
		var seq int64
		var version int
		var meta Metadata
		var command string
		if !rows.Next() {
			t.Fatalf("missing version %d: %v", e.Version, rows.Err())
		}
		if err := rows.Scan(&seq, &version, &meta.CorrelationID, &meta.CausationID, &meta.Actor, &command); err != nil {
			t.Fatal(err)
		}
		if seq != e.GlobalSeq || version != i+1 || meta != e.Meta || command != e.Command {
			t.Fatalf("unexpected stored envelope for version %d: %d %d %+v %q", e.Version, seq, version, meta, command)
		}
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatalf("unexpected trailing rows or error: %v", rows.Err())
	}
}

func BenchmarkBuildAppendBatch(b *testing.B) {
	for _, size := range []int{2, 8, 32, 128} {
		events := appendFixture(uuid.New(), size)
		sealed := make([][]byte, size)
		for i, e := range events {
			e.Meta.CorrelationID = fmt.Sprintf("corr-%d", i)
			e.Meta.CausationID = fmt.Sprintf("cause-%d", i)
			sealed[i] = []byte(fmt.Sprintf(`{"n":%d}`, i))
		}
		for _, tc := range []struct {
			name  string
			build func([]*Event, [][]byte) *pgx.Batch
		}{
			{"queue", func(events []*Event, sealed [][]byte) *pgx.Batch {
				var batch pgx.Batch
				for i, e := range events {
					batch.Queue(insertEventSQL, insertEventArgs(e, sealed[i])...)
				}
				return &batch
			}},
			{"sized", buildAppendBatch},
		} {
			b.Run(fmt.Sprintf("rows=%d/%s", size, tc.name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					tc.build(events, sealed)
				}
				b.ReportMetric(float64(size), "events/op")
			})
		}
	}
}
