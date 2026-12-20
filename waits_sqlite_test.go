package loom

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
)

// newWaitsSQLiteClient is a migrated SQLite client whose registry has a
// projection folding A and a process reacting to B, both local.
func newWaitsSQLiteClient(t *testing.T) *Client {
	t.Helper()
	reg := &Registry{
		Service:     "waits-test",
		Projections: []*ProjectionDef{{Name: "p", Events: []string{"A"}}},
		Processes:   []*ReactorDef{{Name: "proc", Events: []string{"B"}}},
	}
	c, err := New(Config{SQLitePath: filepath.Join(t.TempDir(), "loom.db"), Registry: reg})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := c.Migrate(context.Background()); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return c
}

// seedWaitsLog stores events of the given types, in order, as seqs 1..n
// of one stream, and answers their sequences.
func seedWaitsLog(t *testing.T, c *Client, at time.Time, types ...string) []int64 {
	t.Helper()
	ctx := context.Background()
	id := uuid.New()
	var seqs []int64
	for i, typ := range types {
		var seq int64
		err := c.db.QueryRow(ctx, `
			INSERT INTO loom_events (service, namespace, aggregate_type, aggregate_id, version, type, at, data)
			VALUES ($1, 'default', 'T', $2, $3, $4, $5, '{}') RETURNING global_seq`,
			c.reg.Service, id, i+1, typ, at).Scan(&seq)
		if err != nil {
			t.Fatalf("insert event: %v", err)
		}
		seqs = append(seqs, seq)
	}
	return seqs
}

func setWaitsCheckpoint(t *testing.T, c *Client, runner string, seq int64) {
	t.Helper()
	if _, err := c.db.Exec(context.Background(), `
		INSERT INTO loom_checkpoints (service, runner, global_seq) VALUES ($1, $2, $3)
		ON CONFLICT (service, runner) DO UPDATE SET global_seq = excluded.global_seq`,
		c.reg.Service, runner, seq); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
}

// TestSQLiteProjectionWaitsAndRunnersBehind drives the type-selective
// statements (AwaitProjection's foldedThrough, RunnersBehind, the
// ignored-run scan, replay's read, the lag check and the checkpoint
// probe) against stored SQLite rows: none may lean on Postgres arrays.
func TestSQLiteProjectionWaitsAndRunnersBehind(t *testing.T) {
	ctx := context.Background()
	c := newWaitsSQLiteClient(t)
	// 1:A 2:B 3:C 4:C 5:A 6:C
	seqs := seedWaitsLog(t, c, time.Now().Add(-time.Hour), "A", "B", "C", "C", "A", "C")

	t.Run("foldedThrough", func(t *testing.T) {
		if ok, err := c.foldedThrough(ctx, "projection:p", []string{"A"}, 4); err != nil || ok {
			t.Fatalf("no row: got %v, %v; want false", ok, err)
		}
		setWaitsCheckpoint(t, c, "projection:p", seqs[0])
		for _, tc := range []struct {
			seq  int64
			want bool
		}{{1, true}, {4, true}, {5, false}, {6, false}, {99, false}} {
			ok, err := c.foldedThrough(ctx, "projection:p", []string{"A"}, tc.seq)
			if err != nil {
				t.Fatalf("foldedThrough(%d): %v", tc.seq, err)
			}
			if ok != tc.want {
				t.Errorf("foldedThrough(%d) = %v, want %v", tc.seq, ok, tc.want)
			}
		}
		wctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := c.AwaitProjection(wctx, "p", seqs[3]); err != nil {
			t.Fatalf("AwaitProjection past ignored events: %v", err)
		}
	})

	t.Run("RunnersBehind", func(t *testing.T) {
		setWaitsCheckpoint(t, c, "projection:p", 1)
		setWaitsCheckpoint(t, c, "process:proc", 2)
		setWaitsCheckpoint(t, c, "projection:gone", 5)
		got, err := c.RunnersBehind(ctx, 4)
		if err != nil {
			t.Fatalf("RunnersBehind: %v", err)
		}
		// p short only by B and C, proc short by none of its B, gone past 4
		if len(got) != 0 {
			t.Errorf("RunnersBehind(4) = %v, want none", got)
		}
		got, err = c.RunnersBehind(ctx, 6)
		if err != nil {
			t.Fatalf("RunnersBehind: %v", err)
		}
		if want := []string{"projection:gone", "projection:p"}; !reflect.DeepEqual(got, want) {
			t.Errorf("RunnersBehind(6) = %v, want %v", got, want)
		}
	})

	t.Run("ignoredAhead", func(t *testing.T) {
		for _, tc := range []struct {
			after int64
			subs  []string
			want  int64
		}{{1, []string{"A"}, 4}, {0, []string{"A"}, 0}, {2, []string{"B"}, 6}, {6, []string{"A"}, 6}, {0, nil, 6}} {
			got, err := c.ignoredAhead(ctx, c.db, tc.after, tc.subs)
			if err != nil {
				t.Fatalf("ignoredAhead(%d, %v): %v", tc.after, tc.subs, err)
			}
			if got != tc.want {
				t.Errorf("ignoredAhead(%d, %v) = %d, want %d", tc.after, tc.subs, got, tc.want)
			}
		}
	})

	t.Run("readReplay", func(t *testing.T) {
		events, err := c.readReplay(ctx, []string{"A", "B"}, ReplayOptions{}, 0, 10)
		if err != nil {
			t.Fatalf("readReplay: %v", err)
		}
		var got []int64
		for _, e := range events {
			got = append(got, e.GlobalSeq)
		}
		if want := []int64{1, 2, 5}; !reflect.DeepEqual(got, want) {
			t.Errorf("readReplay = %v, want %v", got, want)
		}
		events, err = c.readReplay(ctx, []string{"A"}, ReplayOptions{LatestPerAggregate: true, Namespace: "default"}, 0, 10)
		if err != nil {
			t.Fatalf("readReplay latest: %v", err)
		}
		if len(events) != 1 || events[0].GlobalSeq != 5 {
			t.Errorf("readReplay latest = %v, want seq 5 only", events)
		}
	})

	t.Run("checkLag", func(t *testing.T) {
		c.lagThreshold = time.Minute
		var lags []RunnerLag
		c.onRunnerLag = func(_ context.Context, lag RunnerLag) { lags = append(lags, lag) }
		defer func() { c.onRunnerLag = nil }()
		if err := c.checkLag(ctx); err != nil {
			t.Fatalf("checkLag: %v", err)
		}
		var notified bool
		if err := c.db.QueryRow(ctx, `SELECT lag_notified_at IS NOT NULL FROM loom_checkpoints
			WHERE service=$1 AND runner='projection:p'`, c.reg.Service).Scan(&notified); err != nil {
			t.Fatal(err)
		}
		if !notified {
			t.Error("projection:p an hour behind on seq 5 was not reported")
		}
		// process:proc at 2 has no B past it: not behind
		if len(lags) != 1 || lags[0].Runner != "projection:p" || lags[0].Seq != 5 {
			t.Errorf("lags = %+v, want projection:p at 5 only", lags)
		}
	})

	t.Run("probeCheckpoint", func(t *testing.T) {
		pos := &runnerPos{runner: "projection:p"}
		locked, seq, exists, more, err := c.probeCheckpoint(ctx, c.db, pos, true)
		if err != nil {
			t.Fatalf("probeCheckpoint: %v", err)
		}
		if !locked || seq != 1 || !exists || !more {
			t.Errorf("probe = %v %d %v %v, want true 1 true true", locked, seq, exists, more)
		}
		pos = &runnerPos{runner: "projection:p", known: true, persisted: 1, seq: 6, exists: true}
		if locked, _, _, more, err = c.probeCheckpoint(ctx, c.db, pos, false); err != nil || !locked || more {
			t.Errorf("caught-up probe = %v %v %v, want true false nil", locked, more, err)
		}
		pos = &runnerPos{runner: "projection:none"}
		if _, seq, exists, more, err = c.probeCheckpoint(ctx, c.db, pos, true); err != nil || seq != 0 || exists || !more {
			t.Errorf("rowless probe = %d %v %v %v, want 0 false true nil", seq, exists, more, err)
		}
	})
}
