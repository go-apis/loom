package loom

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type readPauseKey struct{}
type readPauseTracer struct {
	target        string
	armed         atomic.Bool
	read, release chan struct{}
	once          sync.Once
}

func (s *readPauseTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if s.armed.Load() && strings.Contains(d.SQL, s.target) {
		return context.WithValue(ctx, readPauseKey{}, true)
	}
	return ctx
}
func (s *readPauseTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	if ctx.Value(readPauseKey{}) == true {
		s.once.Do(func() { close(s.read); <-s.release })
	}
}

func TestReaderCannotReinsertBatchReadBeforeFlush(t *testing.T) {
	trace := &readPauseTracer{target: "SELECT global_seq, namespace", read: make(chan struct{}), release: make(chan struct{})}
	pool := checkpointPG(t, trace)
	c := backgroundClient(t, pool, spreadRegistry(&spreadHandled{}), nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	appendSpread(t, ctx, pool, 0, 1, 0)
	var release sync.Once
	defer release.Do(func() { close(trace.release) })
	trace.armed.Store(true)
	done := make(chan struct{})
	go func() { defer close(done); c.runReader(ctx, time.Hour) }()
	defer func() { release.Do(func() { close(trace.release) }); cancel(); <-done }()
	select {
	case <-trace.read:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	c.fan.flush()
	if _, err := pool.Exec(ctx, `UPDATE loom_events SET data='{"n":999}' WHERE service='spread'`); err != nil {
		t.Fatal(err)
	}
	release.Do(func() { close(trace.release) })
	awaitBackground(t, ctx, "reader refetch after flush", func() bool { return c.fan.headSeq() > 0 })
	events, ok := c.fan.tail(0, 1)
	if !ok || len(events) != 1 {
		t.Fatal("missing refetched event")
	}
	var payload spreadPayload
	if err := json.Unmarshal(events[0].raw, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.N != 999 {
		t.Fatalf("in-flight read resurrected pre-flush data: n=%d", payload.N)
	}
}

type pausedUnwrapper struct{ entered, release chan struct{} }

func (k *pausedUnwrapper) Wrap(context.Context, []byte) ([]byte, error) {
	return []byte("wrapped"), nil
}
func (k *pausedUnwrapper) Unwrap(context.Context, []byte) ([]byte, error) {
	close(k.entered)
	<-k.release
	return make([]byte, 32), nil
}
func TestInvalidatedKeyCannotRepopulateCacheFromInflightUnwrap(t *testing.T) {
	pool := checkpointPG(t, nil)
	keys := &pausedUnwrapper{entered: make(chan struct{}), release: make(chan struct{})}
	c := backgroundClient(t, pool, &Registry{Service: "key_epoch"}, nil)
	c.keys = keys
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	cacheKey := "ns/" + id.String()
	c.keyHomes[cacheKey] = "ns"
	if _, err := pool.Exec(ctx, `INSERT INTO loom_keys(service,namespace,stream_id,wrapped_dek) VALUES($1,'ns',$2,$3)`, c.reg.Service, id, []byte("wrapped")); err != nil {
		t.Fatal(err)
	}
	var release sync.Once
	defer release.Do(func() { close(keys.release) })
	done := make(chan error, 1)
	go func() { _, err := c.dek(ctx, c.db, "ns", id, false); done <- err }()
	select {
	case <-keys.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	c.dropDEK("ns", id.String())
	release.Do(func() { close(keys.release) })
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	c.dekMu.Lock()
	defer c.dekMu.Unlock()
	if _, ok := c.deks[cacheKey]; ok {
		t.Fatal("invalidated key was reinserted by in-flight unwrap")
	}
}

func TestInvalidatedAliasCannotRepopulateCacheFromInflightRead(t *testing.T) {
	trace := &readPauseTracer{target: "FROM loom_key_aliases", read: make(chan struct{}), release: make(chan struct{})}
	pool := checkpointPG(t, trace)
	c := backgroundClient(t, pool, &Registry{Service: "alias_epoch"}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	key := "fork/" + id.String()
	if _, err := pool.Exec(ctx, `INSERT INTO loom_key_aliases(service,namespace,stream_id,of_namespace)VALUES($1,'fork',$2,'source')`, c.reg.Service, id); err != nil {
		t.Fatal(err)
	}
	trace.armed.Store(true)
	var release sync.Once
	defer release.Do(func() { close(trace.release) })
	done := make(chan error, 1)
	go func() { _, err := c.keyHome(ctx, c.db, "fork", id); done <- err }()
	select {
	case <-trace.read:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	c.dropDEK("fork", id.String())
	release.Do(func() { close(trace.release) })
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	c.dekMu.Lock()
	defer c.dekMu.Unlock()
	if _, ok := c.keyHomes[key]; ok {
		t.Fatal("invalidated alias reinserted by in-flight query")
	}
}
