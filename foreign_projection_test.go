package loom

import (
	"context"
	"github.com/google/uuid"
	"path/filepath"
	"testing"
	"time"
)

func featureClient(t *testing.T, pg bool, reg *Registry) *Client {
	t.Helper()
	cfg := Config{Generation: -1, Registry: reg, Bus: NewMemoryBus()}
	if pg {
		cfg.DB = checkpointPG(t, nil)
	} else {
		cfg.SQLitePath = filepath.Join(t.TempDir(), "features.db")
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !pg {
		t.Cleanup(func() { _ = c.db.(*sqliteStorage).db.Close() })
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}
func TestForeignProjection(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "Postgres"}[pg], func(t *testing.T) {
			reg := &Registry{Service: "local", Events: []*EventDef{{Name: "Changed", Service: "remote", SchemaVersion: 1, New: func() any { return &batchSummary{} }}}, Projections: []*ProjectionDef{summaryProjection()}}
			c := featureClient(t, pg, reg)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := c.Start(ctx, 20*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			awaitBackground(t, ctx, "initial heartbeat", c.newest)
			id := uuid.New()
			env := &Envelope{Type: "Changed", Namespace: "test", AggregateID: id.String(), AggregateType: "Order", Version: 1, GlobalSeq: 47, Service: "wrong", At: time.Now().Format(time.RFC3339Nano), SchemaVersion: 1, Data: []byte(`{"name":"first"}`)}
			publish := func() {
				t.Helper()
				if err := c.bus.Publish(ctx, env); err != nil {
					t.Fatal(err)
				}
			}
			publish()
			env.Service = "remote"
			publish()
			publish()
			env.Version = 2
			env.GlobalSeq = 49
			env.Data = []byte(`{"name":"last"}`)
			publish()
			log, err := c.readLog(ctx, c.db, 0, 10)
			if err != nil || len(log) != 2 {
				t.Fatalf("expected exactly two durable deliveries; log=%v err=%v", log, err)
			}
			check := func() {
				t.Helper()
				awaitBackground(t, ctx, "foreign read model", func() bool {
					s, err := c.Entity(ctx, "Summary", "test", id)
					return err == nil && s != nil && *s.(*batchSummary) == (batchSummary{"last", 2})
				})
			}
			check()
			if err := c.Rebuild(ctx, "summaries"); err != nil {
				t.Fatal(err)
			}
			check()
		})
	}
}

func TestForeignInboxConcurrentCompaction(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "SQLite", true: "Postgres"}[pg], func(t *testing.T) {
			ctx := t.Context()
			def := &EventDef{Name: "Changed", Service: "remote", SchemaVersion: 1, New: func() any { return &batchSummary{} }}
			c := featureClient(t, pg, &Registry{Service: "local", Events: []*EventDef{def}, Projections: []*ProjectionDef{summaryProjection()}})
			env := &Envelope{Type: def.Name, Namespace: "demo", AggregateID: uuid.NewString(), AggregateType: "Note", Version: 1, GlobalSeq: 42, Service: def.Service, At: time.Now().Format(time.RFC3339Nano), SchemaVersion: 1, Data: []byte(`{"name":"first"}`)}
			// Interleave the winner and compaction after the first delivery checks
			// the receipt but before it tries to claim it, without timing sleeps.
			first := true
			def.New = func() any {
				if first {
					first = false
					if err := c.ingestProjection(ctx, def, env); err != nil {
						t.Fatal(err)
					}
					if n, err := c.CompactDedup(ctx, ProjectionInbox, "remote", 42); err != nil || n != 1 {
						t.Fatalf("moved %d: %v", n, err)
					}
				}
				return &batchSummary{}
			}
			if err := c.ingestProjection(ctx, def, env); err != nil {
				t.Fatal(err)
			}
			stats, err := c.DedupStats(ctx)
			if err != nil || stats.Receipts != 0 || stats.Blocks != 1 {
				t.Fatalf("%+v %v", stats, err)
			}
			events, err := c.readLog(ctx, c.db, 0, 10)
			if err != nil || len(events) != 1 {
				t.Fatalf("events: %d: %v", len(events), err)
			}
		})
	}
}
