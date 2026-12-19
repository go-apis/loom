package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
)

type slowBeatTracer struct {
	mu     sync.Mutex
	starts []time.Time
}

func (s *slowBeatTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if strings.Contains(d.SQL, "WITH me AS") {
		s.mu.Lock()
		s.starts = append(s.starts, time.Now())
		s.mu.Unlock()
		time.Sleep(150 * time.Millisecond)
	}
	return ctx
}
func (*slowBeatTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestFastPollToleratesSlowInstanceBeat(t *testing.T) {
	trace := &slowBeatTracer{}
	pool := checkpointPG(t, trace)
	c := backgroundClient(t, pool, &Registry{Service: "slow_beat"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	c.gen = generation{n: 10}
	ready := make(chan struct{})
	c.setBeatReady(ready)
	c.beatNudge = make(chan struct{}, 1)
	done := make(chan struct{})
	go func() { defer close(done); c.runInstances(ctx, 100*time.Millisecond, ready) }()
	defer func() { cancel(); <-done }()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !c.newest() {
		t.Fatal("150ms beat failed merely because the poll is 100ms")
	}
	if c.beatFreshFor < 15*time.Second {
		t.Fatalf("freshness window too short: %s", c.beatFreshFor)
	}
	trace.mu.Lock()
	start := trace.starts[0]
	trace.mu.Unlock()
	if at := c.beatAt.Load(); at == nil || at.After(start) {
		t.Fatalf("old response marked fresh after query completion: %v, query began %v", at, start)
	}
}

func TestStatusExposesStaleGeneration(t *testing.T) {
	pool := checkpointPG(t, nil)
	c := backgroundClient(t, pool, &Registry{Service: "stale_status"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	c.setBeatReady(make(chan struct{}))
	c.beatFreshFor = 30 * time.Second
	old := time.Now().Add(-time.Minute)
	c.beatAt.Store(&old)
	close(c.beatReady())
	st, err := c.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.HereNewest {
		t.Error("Status reports work enabled while the heartbeat is stale")
	}
	raw, _ := json.Marshal(st)
	var doc map[string]any
	_ = json.Unmarshal(raw, &doc)
	if doc["here_generation_stale"] != true {
		t.Errorf("Status does not expose stale generation: %s", raw)
	}
}

func TestStaleGenerationLogsOncePerEpisode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		c := &Client{beatFreshFor: 30 * time.Second, log: slog.New(slog.NewJSONHandler(&logs, nil))}
		c.setBeatReady(make(chan struct{}))
		at := time.Now()
		c.beatAt.Store(&at)
		close(c.beatReady())
		time.Sleep(30 * time.Second)
		for range 10 {
			if c.newest() {
				t.Fatal("stale heartbeat accepted")
			}
		}
		if n := strings.Count(logs.String(), `"level":"ERROR"`); n != 1 {
			t.Fatalf("stale transition logged %d times, want one: %s", n, logs.String())
		}
		fresh := time.Now()
		c.beatAt.Store(&fresh)
		if !c.newest() {
			t.Fatal("refresh failed")
		}
		time.Sleep(30 * time.Second)
		c.newest()
		if n := strings.Count(logs.String(), `"level":"ERROR"`); n != 2 {
			t.Fatalf("second stale episode logged %d total errors", n)
		}
	})
}

func TestProcessStopsBetweenEventsWhenGenerationExpires(t *testing.T) {
	pool := checkpointPG(t, nil)
	reg := spreadRegistry(&spreadHandled{})
	c := backgroundClient(t, pool, reg, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	appendSpread(t, ctx, pool, 10, 12, 0)
	events, err := c.readLog(ctx, c.db, 0, logBatch)
	if err != nil {
		t.Fatal(err)
	}
	c.fan.ingest(events)
	c.setBeatReady(make(chan struct{}))
	c.beatFreshFor = 30 * time.Second
	at := time.Now()
	c.beatAt.Store(&at)
	close(c.beatReady())
	c.leader.Store(true)
	calls := 0
	p := &ReactorDef{Name: "stop_stale", Events: []string{"T10", "T11"}, React: func(context.Context, *Event) ([]Command, error) {
		calls++
		old := time.Now().Add(-time.Minute)
		c.beatAt.Store(&old)
		return nil, nil
	}}
	rw := c.fan.register("process:"+p.Name, p.Events)
	pos := newRunnerPos("process:"+p.Name, rw)
	if _, err := c.processStep(p, p.Events, pos)(ctx); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("processed %d events after heartbeat expired, want one", calls)
	}
}
