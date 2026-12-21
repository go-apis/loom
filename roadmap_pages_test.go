package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"testing"
	"time"
)

const replayStreamSize = 1001

// The two streams are inserted serially in a new database, so the global
// sequence, version and entire JSON object are known without a reference read.
func replayPageFixture(t testing.TB, pg bool) *Client {
	t.Helper()
	r := newScaleDB(t, pg).open(t, 2)
	ctx := t.Context()
	if err := r.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for worker := range 2 {
		for start := 1; start <= replayStreamSize; start += 100 {
			if err := scaleAppend(ctx, r.Client, worker, start, min(start+99, replayStreamSize)); err != nil {
				t.Fatal(err)
			}
		}
	}
	// scaleAppend backdates version one. Select precisely which rows the
	// real SQL archive worker will move, including one on the smallest page.
	now := nowUTC()
	pagingExec(t, r.db, "UPDATE loom_events SET at=$1", now)
	pagingExec(t, r.db, "UPDATE loom_events SET at=$1 WHERE aggregate_id=$2 AND version % 8=1", now.Add(-48*time.Hour), scaleID(1))
	wantCold := (replayStreamSize + 7) / 8
	if n, err := r.ArchiveEvents(ctx, "Stream"); err != nil || n != wantCold {
		t.Fatalf("archive moved %d rows, want %d: %v", n, wantCold, err)
	}
	var cold int
	if err := r.db.QueryRow(ctx, `SELECT count(*) FROM loom_events e JOIN loom_event_archive a ON e.global_seq=a.seq
		WHERE e.archive_state=1 AND e.data::text='null' AND e.aggregate_id=$1 AND e.version % 8=1`, scaleID(1)).Scan(&cold); err != nil || cold != wantCold {
		t.Fatalf("stored %d expected SQL archive rows, want %d: %v", cold, wantCold, err)
	}
	return r.Client
}

func checkReplayPage(rows []LogEntry, worker, first, step, count int) error {
	if len(rows) != count {
		return fmt.Errorf("got %d rows, want %d", len(rows), count)
	}
	id := scaleID(worker).String()
	for i, row := range rows {
		version := first + i*step
		if row.GlobalSeq != int64(worker*replayStreamSize+version) || row.AggregateID != id || row.Version != version ||
			row.AggregateType != "Stream" || row.Type != "Changed" || row.SchemaVersion != 2 || row.Namespace != "local" {
			return fmt.Errorf("unexpected metadata at page offset %d: %+v", i, row)
		}
		var payload map[string]string
		if err := json.Unmarshal(row.Data, &payload); err != nil {
			return fmt.Errorf("seq %d: %w", row.GlobalSeq, err)
		}
		if len(payload) != 1 || payload["value"] != fmt.Sprintf("%d/%d", worker, version) {
			return fmt.Errorf("unexpected payload at seq %d: %s", row.GlobalSeq, row.Data)
		}
	}
	return nil
}

func TestRoadmapPagesResultBuffer(t *testing.T) {
	for _, store := range []string{"SQLite", "PostgreSQL"} {
		t.Run(store, func(t *testing.T) {
			c := replayPageFixture(t, store == "PostgreSQL")
			ctx := t.Context()
			for _, tc := range []struct{ limit, after, count int }{
				{1001, 0, 1000}, {1000, 0, 1000}, {0, 0, 100}, {-1, 0, 100}, {1, 0, 1}, {1000, 1000, 1}, {1000, 1001, 0},
			} {
				rows, err := c.QueryLog(ctx, LogQuery{AggregateID: scaleID(0).String(), Limit: tc.limit, AfterSeq: int64(tc.after), Ascending: true})
				if err != nil {
					t.Fatal(err)
				}
				if err := checkReplayPage(rows, 0, tc.after+1, 1, tc.count); err != nil {
					t.Fatalf("%+v: %v", tc, err)
				}
				if tc.count == 0 && rows != nil || tc.count > 0 && cap(rows) > tc.count {
					t.Errorf("%+v: result capacity %d", tc, cap(rows))
				}
			}
			// A sparse filter can leave only a handful of matches even when
			// the caller requests the maximum.
			short, err := c.QueryLog(ctx, LogQuery{AggregateID: scaleID(0).String(), Limit: 1000, AfterSeq: replayStreamSize - 9, Ascending: true})
			if err != nil {
				t.Fatal(err)
			}
			if err := checkReplayPage(short, 0, replayStreamSize-8, 1, 9); err != nil {
				t.Fatal(err)
			}
			if cap(short) > 4*len(short) {
				t.Fatalf("9 rows retained capacity %d", cap(short))
			}
			q := LogQuery{AggregateID: scaleID(1).String(), Limit: 16, Namespace: "local", Type: "Changed"}
			rows, err := c.QueryLog(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			if err := checkReplayPage(rows, 1, replayStreamSize, -1, 16); err != nil {
				t.Fatal(err)
			}
			// Changing one returned payload must not alter another or a later read.
			rows[0].Data[0] = '!'
			if err := checkReplayPage(rows[1:], 1, replayStreamSize-1, -1, 15); err != nil {
				t.Fatal(err)
			}
			rows, err = c.QueryLog(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			if err := checkReplayPage(rows, 1, replayStreamSize, -1, 16); err != nil {
				t.Fatal(err)
			}
			// Validate the probe against a real page in the wrong direction,
			// and against a readable but incorrect stored document.
			if err := checkReplayPage(rows, 1, replayStreamSize-15, 1, 16); err == nil {
				t.Fatal("validator accepted reversed page")
			}
			pagingExec(t, c.db, "UPDATE loom_events SET data=$1 WHERE global_seq=1", []byte(`{"value":"0/1","extra":"unexpected"}`))
			altered, err := c.QueryLog(ctx, LogQuery{Ascending: true, Limit: 1})
			if err != nil || len(altered) != 1 {
				t.Fatalf("read altered row: %d rows, err %v", len(altered), err)
			}
			if err := checkReplayPage(altered, 0, 1, 1, 1); err == nil {
				t.Fatal("validator accepted unexpected payload field")
			}
			q.Namespace = "absent"
			if rows, err := c.QueryLog(ctx, q); err != nil || rows != nil {
				t.Fatalf("missing namespace: rows=%v err=%v", rows, err)
			}
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			if rows, err := c.QueryLog(canceled, q); !errors.Is(err, context.Canceled) || rows != nil {
				t.Fatalf("canceled query: rows=%v err=%v", rows, err)
			}
			// The last event on this ascending page has an invalid SQL archive.
			pagingExec(t, c.db, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", []byte{0}, replayStreamSize+9)
			q = LogQuery{Ascending: true, AfterSeq: replayStreamSize + 1, Limit: 8}
			if rows, err := c.QueryLog(ctx, q); err == nil || rows != nil {
				t.Fatalf("corrupt archive: rows=%v err=%v", rows, err)
			}
		})
	}
}

type replayPageCase struct {
	worker        int
	query         LogQuery
	samples       []time.Duration
	elapsed       time.Duration
	allocs, bytes uint64
}

func BenchmarkReplayPage(b *testing.B) {
	for _, store := range []string{"SQLite", "PostgreSQL"} {
		b.Run(store, func(b *testing.B) {
			c := replayPageFixture(b, store == "PostgreSQL")
			for _, presize := range []bool{false, true} {
				b.Run(fmt.Sprintf("presize=%t", presize), func(b *testing.B) {
					benchmarkReplayPages(b, c, presize)
				})
			}
		})
	}
}

func benchmarkReplayPages(b *testing.B, c *Client, presize bool) {
	ctx := b.Context()
	var cases []replayPageCase
	for _, size := range []int{8, 100, 1000} {
		for worker := range 2 {
			cases = append(cases, replayPageCase{
				worker:  worker,
				query:   LogQuery{AggregateID: scaleID(worker).String(), Ascending: true, Limit: size},
				samples: make([]time.Duration, 0, b.N),
			})
		}
	}
	// Exercise every statement and payload path before collecting samples.
	for _, p := range cases {
		rows, err := c.queryLog(ctx, p.query, presize)
		if err != nil {
			b.Fatal(err)
		}
		if err := checkReplayPage(rows, p.worker, 1, 1, p.query.Limit); err != nil {
			b.Fatal(err)
		}
	}
	var before, after runtime.MemStats
	var events int64
	var total time.Duration
	b.ReportAllocs()
	b.ResetTimer()
	b.StopTimer()
	for round := range b.N {
		for j := range cases {
			p := &cases[(round+j)%len(cases)]
			runtime.ReadMemStats(&before)
			b.StartTimer()
			start := time.Now()
			rows, err := c.queryLog(ctx, p.query, presize)
			elapsed := time.Since(start)
			b.StopTimer()
			runtime.ReadMemStats(&after)
			if err != nil {
				b.Fatal(err)
			}
			if err := checkReplayPage(rows, p.worker, 1, 1, p.query.Limit); err != nil {
				b.Fatal(err)
			}
			events += int64(len(rows))
			total += elapsed
			p.elapsed += elapsed
			p.samples = append(p.samples, elapsed)
			p.allocs += after.Mallocs - before.Mallocs
			p.bytes += after.TotalAlloc - before.TotalAlloc
		}
	}
	for _, p := range cases {
		slices.Sort(p.samples)
		percentile := func(percent int) time.Duration {
			return p.samples[(len(p.samples)*percent+99)/100-1]
		}
		mode := []string{"hot", "mixed"}[p.worker]
		b.Logf("%s limit=%d pages=%d p50=%s p95=%s p99=%s %.1f allocs/page %.0f B/page %.0f events/s",
			mode, p.query.Limit, b.N, percentile(50), percentile(95), percentile(99),
			float64(p.allocs)/float64(b.N), float64(p.bytes)/float64(b.N), float64(b.N)*float64(p.query.Limit)/p.elapsed.Seconds())
	}
	b.ReportMetric(float64(len(cases)), "pages/op")
	b.ReportMetric(float64(events)/float64(b.N), "events/op")
	b.ReportMetric(float64(events)/total.Seconds(), "events/s")
}
