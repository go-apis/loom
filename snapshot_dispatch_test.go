package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func (*onlineNote) LoomEvent() string { return "Noted" }

func snapshotDispatchRegistry(every int) *Registry {
	r := onlineRebuildRegistry(false)
	a := r.Aggregates[0]
	a.SnapshotEvery = every
	a.NewState = func() AggregateState { return new(onlineNoteState) }
	a.Commands = []*CommandDef{{
		Name: "Note", New: func() Command { return new(plannedCmd) }, Emits: []string{"Noted"},
		Handle: func(_ context.Context, state AggregateState, _ Command) ([]any, error) {
			s := state.(*onlineNoteState)
			if s.Count > 0 && s.Email != strconv.Itoa(s.Count) {
				return nil, fmt.Errorf("out of order at %d: %q", s.Count, s.Email)
			}
			return []any{&onlineNote{Email: strconv.Itoa(s.Count + 1)}}, nil
		},
	}}
	return r
}

type portableSnapshotStore struct{ Storage }

func (s portableSnapshotStore) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return serialAppendTx{tx}, nil
}

// Count queries issued with the Dispatch context, excluding the asynchronous
// post-commit notifier and all fixture setup and verification.
type snapshotQueryCounts struct{ total, folds atomic.Int64 }
type snapshotTraceKey struct{}

func (c *snapshotQueryCounts) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if ctx.Value(snapshotTraceKey{}) == true {
		c.total.Add(1)
		if strings.Contains(d.SQL, "FROM loom_snapshots") || strings.Contains(d.SQL, "FROM loom_events") {
			c.folds.Add(1)
		}
	}
	return ctx
}
func (*snapshotQueryCounts) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func snapshotDispatchClient(t testing.TB, cfg Config, every int) *Client {
	t.Helper()
	cfg.Registry = snapshotDispatchRegistry(every)
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := c.db.(*sqliteStorage); ok {
		t.Cleanup(func() { s.db.Close() })
	}
	if err = c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

func snapshotCommand() *plannedCmd {
	return &plannedCmd{CommandBase: CommandBase{Namespace: "default", AggregateID: uuid.New()}}
}

func checkSnapshotDispatchState(t testing.TB, c *Client, cmd *plannedCmd, want int) {
	t.Helper()
	s, v, err := c.loadState(t.Context(), c.db, c.reg.Aggregates[0], cmd.Namespace, cmd.AggregateID)
	if err != nil {
		t.Fatal(err)
	}
	n := s.(*onlineNoteState)
	if v != want || n.Count != want || n.Email != strconv.Itoa(want) {
		t.Fatalf("version %d, state %+v, want %d", v, n, want)
	}
}

func TestRoadmapSingleDispatchQueries(t *testing.T) {
	tr := new(snapshotQueryCounts)
	var portable []int64
	for _, native := range []bool{false, true} {
		client := snapshotDispatchClient(t, Config{DB: checkpointPG(t, tr)}, 3)
		wantReads := int64(1)
		if !native {
			client.db = portableSnapshotStore{client.db}
			wantReads = 2
		}
		cmd := snapshotCommand()
		for i := 0; i < 6; i++ {
			ctx := context.WithValue(t.Context(), snapshotTraceKey{}, true)
			tr.total.Store(0)
			tr.folds.Store(0)
			if err := client.Dispatch(ctx, cmd); err != nil {
				t.Fatal(err)
			}
			if tr.folds.Load() != wantReads {
				t.Fatalf("native=%t version=%d: %d fold queries, want %d", native, i, tr.folds.Load(), wantReads)
			}
			if !native {
				portable = append(portable, tr.total.Load())
			} else if tr.total.Load() != portable[i]-1 {
				t.Fatalf("version=%d: native %d, portable %d queries", i, tr.total.Load(), portable[i])
			}
			checkSnapshotDispatchState(t, client, cmd, i+1)
		}
		ctx := context.WithValue(t.Context(), snapshotTraceKey{}, true)
		tr.folds.Store(0)
		if _, _, err := client.loadState(ctx, client.db, client.reg.Aggregates[0], cmd.Namespace, cmd.AggregateID); err != nil {
			t.Fatal(err)
		}
		if reads := tr.folds.Load(); reads != 2 {
			t.Fatalf("pool load: %d fold queries, want 2", reads)
		}
		client.reg.Aggregates[0].SnapshotEvery = 0
		tr.folds.Store(0)
		if err := client.Dispatch(ctx, cmd); err != nil {
			t.Fatal(err)
		}
		if reads := tr.folds.Load(); reads != 1 {
			t.Fatalf("snapshots disabled: %d fold queries, want 1", reads)
		}
		checkSnapshotDispatchState(t, client, cmd, 7)
	}
}

func TestRoadmapSingleDispatchColdTail(t *testing.T) {
	for _, store := range []string{"sqlite", "postgres"} {
		t.Run(store, func(t *testing.T) {
			ctx := t.Context()
			blocks := new(testBlocks)
			cfg := Config{ArchiveStore: blocks, ArchiveOffload: true, ArchiveCacheBytes: -1}
			if store == "sqlite" {
				cfg.SQLitePath = filepath.Join(t.TempDir(), "loom.db")
			} else {
				cfg.DB = checkpointPG(t, nil)
			}
			c := snapshotDispatchClient(t, cfg, 3)
			cmd := snapshotCommand()
			a := c.reg.Aggregates[0]
			a.ArchiveDays = 1
			dispatch := func() {
				t.Helper()
				if err := c.Dispatch(ctx, cmd); err != nil {
					t.Fatal(err)
				}
			}
			archive := func(want int) {
				t.Helper()
				pagingExec(t, c.db, "UPDATE loom_events SET at=$1", nowUTC().Add(-48*time.Hour))
				if n, err := c.ArchiveEvents(ctx, a.Name); err != nil || n != want {
					t.Fatalf("archive %d: %d, %v", want, n, err)
				}
			}
			dispatch()
			archive(1)
			dispatch() // no snapshot, cold version 1
			dispatch() // writes snapshot 3
			archive(2)
			blocks.corrupt = true
			reads := blocks.reads.Load()
			dispatch() // snapshot only, covered objects are unavailable
			if blocks.reads.Load() != reads {
				t.Fatal("read a covered archive")
			}
			blocks.corrupt = false
			archive(1)
			reads = blocks.reads.Load()
			dispatch() // snapshot and cold version 4
			if blocks.reads.Load() != reads+1 {
				t.Fatalf("read %d objects for one cold tail", blocks.reads.Load()-reads)
			}
			checkSnapshotDispatchState(t, c, cmd, 5)

			// An invalid snapshot must win even over an unreadable cold tail.
			pagingExec(t, c.db, `UPDATE loom_snapshots SET state='{"count":"bad"}'`)
			blocks.corrupt = true
			reads = blocks.reads.Load()
			err := c.Dispatch(ctx, cmd)
			var bad *json.UnmarshalTypeError
			if !errors.As(err, &bad) || !strings.Contains(err.Error(), "snapshot Note/"+cmd.AggregateID.String()) || blocks.reads.Load() != reads {
				t.Fatalf("malformed snapshot: %v, object reads %d", err, blocks.reads.Load()-reads)
			}
			var count int
			if err := c.db.QueryRow(ctx, "SELECT count(*) FROM loom_events").Scan(&count); err != nil || count != 5 {
				t.Fatalf("after failure: %d events, %v", count, err)
			}

			// A snapshot left by an earlier build must be ignored when disabled.
			a.SnapshotEvery = 0
			blocks.corrupt = false
			dispatch()
			checkSnapshotDispatchState(t, c, cmd, 6)
		})
	}
}

func TestRoadmapSingleDispatchEncrypted(t *testing.T) {
	tr := new(statementCounter)
	pool := checkpointPG(t, tr)
	keys, err := LocalKeys(bytes.Repeat([]byte{'k'}, 32))
	if err != nil {
		t.Fatal(err)
	}
	reg := snapshotDispatchRegistry(2)
	reg.Aggregates[0].StatePII = []string{"email"}
	reg.Events[0].PII = []string{"email"}
	cfg := Config{Registry: reg, DB: pool, Keys: keys}
	writer, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	pcfg := pool.Config()
	pcfg.MaxConns = 1
	cfg.DB, err = pgxpool.NewWithConfig(t.Context(), pcfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cfg.DB.Close)
	cmd := snapshotCommand()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for range 2 {
		if err := writer.Dispatch(ctx, cmd); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []int{3, 4} {
		// A fresh client forces key lookup on the occupied transaction.
		reader, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		tr.take()
		if err := reader.Dispatch(ctx, cmd); err != nil {
			t.Fatalf("dispatch %d: %v", want, err)
		}
		if !strings.Contains(strings.Join(tr.take(), "\n"), "FROM loom_keys") {
			t.Fatal("encrypted dispatch did not fetch the stream key")
		}
		checkSnapshotDispatchState(t, reader, cmd, want)
	}
}

func TestRoadmapSingleDispatchZeroSequence(t *testing.T) {
	c := snapshotDispatchClient(t, Config{DB: checkpointPG(t, nil)}, 3)
	cmd := snapshotCommand()
	pagingExec(t, c.db, `INSERT INTO loom_events(global_seq,service,namespace,aggregate_type,aggregate_id,version,type,data)
		OVERRIDING SYSTEM VALUE VALUES(0,$1,'default','Note',$2,1,'Noted','{"email":"1"}')`, c.reg.Service, cmd.AggregateID)
	if err := c.Dispatch(t.Context(), cmd); err != nil {
		t.Fatal(err)
	}
	checkSnapshotDispatchState(t, c, cmd, 2)
}

func BenchmarkSnapshotDispatch(b *testing.B) {
	for _, mode := range []string{"native", "portable"} {
		b.Run(mode, func(b *testing.B) {
			const interval = 8
			tr := new(snapshotQueryCounts)
			c := snapshotDispatchClient(b, Config{DB: checkpointPG(b, tr)}, interval)
			if mode == "portable" {
				c.db = portableSnapshotStore{c.db}
			}
			cmd := snapshotCommand()
			for range interval {
				if err := c.Dispatch(b.Context(), cmd); err != nil {
					b.Fatal(err)
				}
			}
			ctx := context.WithValue(b.Context(), snapshotTraceKey{}, true)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := c.Dispatch(ctx, cmd); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(tr.total.Load())/float64(b.N), "queries/op")
			b.ReportMetric(float64(tr.folds.Load())/float64(b.N), "fold-queries/op")
			checkSnapshotDispatchState(b, c, cmd, interval+b.N)
		})
	}
}

func TestRoadmapSingleDispatchPlan(t *testing.T) {
	for _, store := range []string{"sqlite", "postgres"} {
		t.Run(store, func(t *testing.T) {
			ctx := t.Context()
			cfg := Config{}
			if store == "sqlite" {
				cfg.SQLitePath = filepath.Join(t.TempDir(), "loom.db")
			} else {
				cfg.DB = checkpointPG(t, nil)
			}
			c := snapshotDispatchClient(t, cfg, 2)
			cmd := snapshotCommand()
			for range 3 {
				if err := c.Dispatch(ctx, cmd); err != nil {
					t.Fatal(err)
				}
			}
			plan, err := c.Plan(ctx, cmd, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if plan.Version != 3 || len(plan.Events) != 1 {
				t.Fatalf("planned version %d and %d events", plan.Version, len(plan.Events))
			}
			checkSnapshotDispatchState(t, c, cmd, 3) // simulated append and snapshot rolled back
			if err := c.Dispatch(ctx, cmd); err != nil {
				t.Fatal(err)
			}
			var stale *StalePlanError
			if err := c.RunPlan(ctx, cmd.Namespace, plan.ID); !errors.As(err, &stale) || stale.Planned != 3 || stale.Current != 4 {
				t.Fatalf("stale plan: %v", err)
			}
			checkSnapshotDispatchState(t, c, cmd, 4)
		})
	}
}
