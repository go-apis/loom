package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/mesh"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/puddle/v2"
)

// Observe SQL routing without a database. The live subtest traces the same
// paths through Dispatch and checks that PostgreSQL commits the results.
func TestWorkflowT01PostgresNativePaths(t *testing.T) {
	t.Run("routing", func(t *testing.T) {
		probe := &t01PGRoute{err: errors.New("stop after recording SQL")}
		s := faultschedule.New(280, time.Time{})
		tx, err := (workflowTestSQL{clock: s.Clock()}).wrapTx(&pgTx{tx: probe}, nil)
		if err != nil {
			t.Fatal(err)
		}
		c := &Client{reg: snapshotDispatchRegistry(2)}
		events := appendFixture(uuid.New(), 2)
		if err := c.insertEvents(t.Context(), tx, events, [][]byte{nil, nil}); !errors.Is(err, probe.err) {
			t.Fatalf("append did not reach PostgreSQL adapter: %v", err)
		}
		if probe.batch != 2 || probe.sql != "" {
			t.Errorf("append batch size = %d (single statement = %t), want batch of two", probe.batch, probe.sql != "")
		}
		if _, _, err := c.loadState(t.Context(), tx, c.reg.Aggregates[0], "default", events[0].AggregateID); !errors.Is(err, probe.err) {
			t.Fatalf("fold did not reach PostgreSQL adapter: %v", err)
		}
		if probe.sql != snapshotTailSQL {
			t.Errorf("fold used %q, want the combined snapshot and tail query", strings.TrimSpace(probe.sql))
		}
	})
	if os.Getenv("LOOM_TEST_STORE") == "sqlite" {
		return
	}
	t.Run("postgres", func(t *testing.T) {
		tr := new(appendTracer)
		reg := snapshotDispatchRegistry(2)
		reg.Aggregates[0].Commands[0].Handle = func(_ context.Context, state AggregateState, _ Command) ([]any, error) {
			n := state.(*onlineNoteState).Count
			return []any{&onlineNote{Email: fmt.Sprint(n + 1)}, &onlineNote{Email: fmt.Sprint(n + 2)}}, nil
		}
		s := faultschedule.New(280, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
		c, _, closeStore, err := newWorkflowTestClient(Config{
			DB: checkpointPG(t, tr), Registry: reg, Generation: -1, Logger: slog.New(slog.DiscardHandler),
		}, s.Clock())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = closeStore() })
		ctx := t.Context()
		if err := c.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		cmd := snapshotCommand()
		tr.take()
		for range 2 {
			if err := c.Dispatch(ctx, cmd); err != nil {
				t.Fatal(err)
			}
		}
		var combined, separate, singles int
		combinedSQL := strings.Join(strings.Fields(snapshotTailSQL), " ")
		for _, stmt := range tr.take() {
			switch {
			case stmt == combinedSQL:
				combined++
			case strings.Contains(stmt, "FROM loom_snapshots") || strings.HasPrefix(stmt, "SELECT global_seq, version, type, schema_version"):
				separate++
			case strings.HasPrefix(stmt, "INSERT INTO loom_events "):
				singles++
			}
		}
		if !slices.Equal(tr.sizes, []int{2, 2}) || singles != 0 || combined != 2 || separate != 0 {
			t.Fatalf("dispatch SQL: batches=%v singles=%d combined folds=%d separate reads=%d", tr.sizes, singles, combined, separate)
		}
		checkSnapshotDispatchState(t, c, cmd, 4)
	})
}

type t01PGRoute struct {
	pgx.Tx
	err   error
	sql   string
	batch int
}

func (p *t01PGRoute) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	p.sql = sql
	return nil, p.err
}

func (p *t01PGRoute) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	p.sql = sql
	return workflowTestErrRow{p.err}
}

func (p *t01PGRoute) SendBatch(_ context.Context, batch *pgx.Batch) pgx.BatchResults {
	p.batch = batch.Len()
	return t01PGBatchResult{err: p.err}
}

type t01PGBatchResult struct {
	pgx.BatchResults
	err error
}

func (r t01PGBatchResult) QueryRow() pgx.Row { return workflowTestErrRow{r.err} }
func (r t01PGBatchResult) Close() error      { return nil }

// Check pool ownership in either matrix without dialing a server.
func TestWorkflowT01PostgresPoolOwnership(t *testing.T) {
	ctx := t.Context()
	cfg, err := pgxpool.ParseConfig("host=127.0.0.1 port=1 dbname=workflow_t01 user=fixture sslmode=disable pool_min_conns=0 pool_min_idle_conns=0")
	if err != nil {
		t.Fatal(err)
	}
	beforeConnect := errors.New("test stops before dialing")
	cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error { return beforeConnect }
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := faultschedule.New(280, time.Time{})
	loomCfg := Config{DB: pool, Registry: &Registry{Service: "workflow_t01"}, Generation: -1}
	open := func() (*Client, func() error) {
		t.Helper()
		c, _, closeStore, err := newWorkflowTestClient(loomCfg, s.Clock())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = closeStore() })
		return c, closeStore
	}
	first, closeFirst := open()
	if err := closeFirst(); err != nil {
		t.Fatal(err)
	}
	next, _ := open()
	if first.pool == pool || next.pool == pool || first.pool == next.pool {
		t.Error("claimants reuse the caller's pool or the retired claimant's pool")
	}
	if _, err := first.pool.Acquire(ctx); !errors.Is(err, puddle.ErrClosedPool) {
		t.Errorf("retired pool acquire = %v, want closed pool", err)
	}
	for name, p := range map[string]*pgxpool.Pool{"caller": pool, "fresh claimant": next.pool} {
		if _, err := p.Acquire(ctx); !errors.Is(err, beforeConnect) {
			t.Errorf("%s pool acquire = %v, want configured connection hook", name, err)
		}
	}
}

func TestWorkflowT01UnboundClockSQL(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		base := workflowClient(t, store)
		start := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
		s := faultschedule.New(280, start)
		c, _, closeStore, err := newWorkflowTestClient(Config{DB: base.pool, SQLitePath: base.sqlitePath, Registry: base.reg, Generation: -1}, s.Clock())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := closeStore(); err != nil {
				t.Error(err)
			}
		})
		ctx := t.Context()
		const unsupported = `VALUES (now())`
		check := func(method string, err error) {
			t.Helper()
			if err == nil || !strings.Contains(err.Error(), "cannot bind workflow clock in VALUES statement") {
				t.Errorf("%s let clock SQL through: got %v, want unbound-clock error", method, err)
			}
		}
		_, err = c.db.Exec(ctx, unsupported)
		check("Exec", err)
		rows, err := c.db.Query(ctx, unsupported)
		if rows != nil {
			rows.Close()
		}
		check("Query", err)
		var value any
		check("QueryRow", c.db.QueryRow(ctx, unsupported).Scan(&value))

		var bound bool
		if err := c.db.QueryRow(ctx, `select NOW ( ) = $1 AND clock_timestamp() = $1`, start).Scan(&bound); err != nil || !bound {
			t.Errorf("clock SQL did not match the fixture time: bound=%t, err=%v", bound, err)
		}
		if err := c.Migrate(ctx); err != nil {
			t.Fatalf("fixture migration must preserve schema defaults and functions: %v", err)
		}
	})
}

func TestWorkflowT01RealCallbackStillExpires(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		base := workflowClient(t, store)
		s := faultschedule.New(280, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
		c, _, closeStore, err := newWorkflowTestClient(Config{DB: base.pool, SQLitePath: base.sqlitePath, Registry: base.reg, Generation: -1}, s.Clock())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := closeStore(); err != nil {
				t.Error(err)
			}
		})
		r := newItemRig(t, c)
		r.m.Clock = s.Clock().Now
		if err := c.WakeLoop(t.Context(), "Item", "ns", r.id); err != nil {
			t.Fatal(err)
		}
		r.poll()
		a := r.pending("build")
		if !a.Deadline.Equal(s.Clock().Now().Add(10 * time.Minute)) {
			t.Fatalf("agent deadline %s did not follow the schedule clock", a.Deadline)
		}
		s.At(time.Second, "provider finishes with hook withheld", func(at time.Time) error {
			hook := r.m.Hook
			r.m.Hook = nil
			defer func() { r.m.Hook = hook }()
			if err := r.m.Finish(t.Context(), a.JobID, json.RawMessage(`{"tree":"A"}`)); err != nil {
				return err
			}
			if _, ended, ok := r.m.EndedAt(a.JobID); !ok || !ended.Equal(at) {
				return fmt.Errorf("fake finish at %s, want %s", ended, at)
			}
			return nil
		})
		outcome := &mesh.Outcome{End: mesh.EndFinished, Result: json.RawMessage(`{"tree":"A"}`)}
		s.Message(time.Second, "delayed job.ended callback", func(time.Time) error {
			return r.deliver(a, a.JobID, mesh.EventJobEnded, outcome)
		}, 10*time.Minute)
		s.At(10*time.Minute+time.Second, "observe expiry", func(time.Time) error {
			if got := r.agent("build"); got.Status != AgentRequested || !got.lateEndRecorded || got.Outcome != nil || got.EndedAt != nil {
				return fmt.Errorf("late hook must record only termination before expiry: %+v", got)
			}
			r.poll()
			if got := r.agent("build"); got.Status != AgentExpired || !got.lateEndRecorded || got.Outcome != nil {
				return fmt.Errorf("late hook prevented expiry: %+v", got)
			}
			r.wait("resolve:build", "delivery")
			return nil
		})
		if err := s.Run(t.Logf); err != nil {
			t.Fatal(err)
		}
	})
}
