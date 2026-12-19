package loom

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestCancelledLoopReleasesClaimsForRestart(t *testing.T) {
	for _, backend := range []string{"sqlite", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			for _, replaceLease := range []bool{false, true} {
				name := "release batch"
				if replaceLease {
					name = "preserve replacement lease"
				}
				t.Run(name, func(t *testing.T) {
					entered := make(chan uuid.UUID, 1)
					reg := &Registry{Service: "cancelled_loop", Aggregates: []*AggregateDef{{Name: "Work", Look: func(ctx context.Context) ([]Command, error) {
						entered <- LookingAt(ctx).ID
						<-ctx.Done()
						return nil, ctx.Err()
					}}}}
					cfg := Config{Registry: reg, Generation: -1}
					if backend == "sqlite" {
						cfg.SQLitePath = filepath.Join(t.TempDir(), "cancel.db")
					} else {
						cfg.DB = checkpointPG(t, nil)
					}
					c, err := New(cfg)
					if err != nil {
						t.Fatal(err)
					}
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					if err := c.Migrate(ctx); err != nil {
						t.Fatal(err)
					}
					count := 2
					if replaceLease {
						count = 1
					}
					for range count {
						if _, err := c.db.Exec(ctx, `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look)VALUES($1,'Work','ns',$2,now())`, reg.Service, uuid.New()); err != nil {
							t.Fatal(err)
						}
					}
					life, stop := context.WithCancel(ctx)
					defer stop()
					result := make(chan error, 1)
					go func() { _, err := c.lookDue(life, 10); result <- err }()
					var id uuid.UUID
					select {
					case id = <-entered:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					if replaceLease {
						if _, err := c.db.Exec(ctx, `UPDATE loom_loop_due SET leased_until=$1 WHERE aggregate_id=$2`, time.Now().Add(time.Hour), id); err != nil {
							t.Fatal(err)
						}
					}
					stop()
					if err := <-result; !errors.Is(err, context.Canceled) {
						t.Fatalf("lookDue=%v", err)
					}
					var leased int
					if err := c.db.QueryRow(ctx, `SELECT count(*) FROM loom_loop_due WHERE leased_until IS NOT NULL`).Scan(&leased); err != nil {
						t.Fatal(err)
					}
					expected := 0
					if replaceLease {
						expected = 1
					}
					if leased != expected {
						t.Fatalf("leased after cancellation=%d, want %d", leased, expected)
					}
					if replaceLease {
						return
					}
					restarted := 0
					reg.Aggregates[0].Look = func(context.Context) ([]Command, error) { restarted++; return nil, nil }
					again, err := New(cfg)
					if err != nil {
						t.Fatal(err)
					}
					if n, err := again.lookDue(ctx, 10); err != nil || n != count || restarted != count {
						t.Fatalf("restart waited on stale claims: n=%d looks=%d err=%v", n, restarted, err)
					}
				})
			}
		})
	}
}

type cancelAfterCommitStorage struct {
	Storage
	cancel context.CancelFunc
}
type cancelAfterCommitTx struct {
	Tx
	cancel context.CancelFunc
}

func (s *cancelAfterCommitStorage) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &cancelAfterCommitTx{Tx: tx, cancel: s.cancel}, nil
}
func (t *cancelAfterCommitTx) Commit(ctx context.Context) error {
	err := t.Tx.Commit(ctx)
	if err == nil {
		t.cancel()
	}
	return err
}

type failedLoopRow struct{ err error }

func (r failedLoopRow) Scan(...any) error { return r.err }

type failLoopReadStorage struct {
	Storage
	err error
}

func (s *failLoopReadStorage) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if strings.Contains(sql, "SELECT looked_at, event_at, waits, deadlines_fired, child_notes FROM loom_loop_due") {
		return failedLoopRow{s.err}
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

func TestSQLiteLoopCleanupBetweenClaimsAndAfterPartialClaim(t *testing.T) {
	for _, partial := range []bool{false, true} {
		name := "cancel between looks"
		if partial {
			name = "claim read-back failure"
		}
		t.Run(name, func(t *testing.T) {
			looked := 0
			reg := &Registry{Service: "partial_claim", Aggregates: []*AggregateDef{{Name: "Work", Look: func(context.Context) ([]Command, error) { looked++; return nil, nil }}}}
			c, err := New(Config{SQLitePath: filepath.Join(t.TempDir(), "partial.db"), Registry: reg, Generation: -1})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := c.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if _, err := c.db.Exec(ctx, `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look)VALUES($1,'Work','ns',$2,now())`, reg.Service, uuid.New()); err != nil {
					t.Fatal(err)
				}
			}
			life, stop := context.WithCancel(ctx)
			defer stop()
			expected := error(context.Canceled)
			if partial {
				expected = errors.New("scripted loop read-back failure")
				c.db = &failLoopReadStorage{Storage: c.db, err: expected}
			} else {
				c.db = &cancelAfterCommitStorage{Storage: c.db, cancel: stop}
			}
			if _, err := c.lookDue(life, 10); !errors.Is(err, expected) {
				t.Fatalf("lookDue=%v, want %v", err, expected)
			}
			var leased int
			if err := c.db.QueryRow(ctx, `SELECT count(*) FROM loom_loop_due WHERE leased_until IS NOT NULL`).Scan(&leased); err != nil {
				t.Fatal(err)
			}
			if leased != 0 {
				t.Fatalf("abandoned claims=%d", leased)
			}
			want := 1
			if partial {
				want = 0
			}
			if looked != want {
				t.Fatalf("looks=%d, want %d", looked, want)
			}
		})
	}
}
