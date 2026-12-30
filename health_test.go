package loom

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Count actual archive joins while delegating each read to the real database.
type healthScanCounter struct {
	Storage
	scans atomic.Int64
}

func (db *healthScanCounter) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	if strings.Contains(sql, "loom_event_archive") {
		db.scans.Add(1)
	}
	return db.Storage.Query(ctx, sql, args...)
}

func TestRoadmapHealthDefault(t *testing.T) {
	verifyBackends(t, func(t *testing.T, c *Client, _ *testBlocks) {
		db := &healthScanCounter{Storage: c.db}
		c.db = db
		defer func() { c.db = db.Storage }()
		w := httptest.NewRecorder()
		c.HTTPHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health", nil))
		if db.scans.Load() != 0 {
			t.Fatal("disabled sampler queried archive storage")
		}
		if w.Code != 200 {
			t.Fatalf("GET /health returned %d", w.Code)
		}
		var d struct {
			State   string
			Ready   bool
			History []any
			Actions []string
		}
		if err := json.Unmarshal(w.Body.Bytes(), &d); err != nil || d.State != "ready" || !d.Ready || len(d.History) != 0 || len(d.Actions) != 0 {
			t.Fatal(err, w.Body.String())
		}
	})
}

func TestRoadmapHealthSamples(t *testing.T) {
	verifyBackends(t, func(t *testing.T, c *Client, _ *testBlocks) {
		ctx := t.Context()
		c.storageHealth.config = StorageHealthConfig{Interval: time.Hour, ServiceWarningBytes: 6, AggregateWarningBytes: map[string]int64{"Workflow": 4}}
		at := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
		startWorkflow(t, ctx, c, "north", at)
		_, foreign := startWorkflow(t, ctx, c, "other", at)
		verifyExec(t, c, "UPDATE loom_events SET service=$1 WHERE global_seq=$2", "foreign", foreign)
		d := c.healthAt(ctx, at)
		if len(d.History) != 1 || d.History[0].Service.LogicalBytes != 2 || d.Estimates[0].BytesPerDay != nil || d.Estimates[1].DaysToWarning != nil || len(d.Runners) != 1 || d.Runners[0].Lag == nil || *d.Runners[0].Lag != 1 {
			t.Fatal(d)
		}
		d.History[0].Aggregates["Workflow"] = StorageFootprint{}
		startWorkflow(t, ctx, c, "south", at)
		if d = c.healthAt(ctx, at.Add(time.Hour-time.Nanosecond)); len(d.History) != 1 || d.History[0].Aggregates["Workflow"].LogicalBytes != 2 {
			t.Fatal(d)
		}
		d = c.healthAt(ctx, at.Add(time.Hour))
		svc, agg := d.Estimates[0], d.Estimates[1]
		if len(d.History) != 2 || svc.Current.LogicalBytes != 4 || svc.LimitState != "approaching" || agg.LimitState != "reached" || *svc.BytesPerDay != 48 || *svc.DaysToWarning != 1./24 || *agg.DaysToWarning != 0 || !strings.Contains(strings.Join(d.Actions, " "), "Workflow reached") || !strings.Contains(strings.Join(d.Actions, " "), "projected") {
			t.Fatal(d)
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		d = c.healthAt(canceled, at.Add(2*time.Hour))
		if len(d.History) != 2 || d.State != "unknown" || d.Runners != nil || d.FailedEffects != nil || d.Estimates[0].Current != nil {
			t.Fatal(d)
		}
		for i := 3; i <= 27; i++ {
			d = c.healthAt(ctx, at.Add(time.Duration(i)*time.Hour))
		}
		if len(d.History) != 24 || !d.History[0].At.Equal(at.Add(4*time.Hour)) || *d.Estimates[0].BytesPerDay != 0 || d.Estimates[0].DaysToWarning != nil {
			t.Fatal(d)
		}
	})
}

func TestRoadmapHealthColdAndFailures(t *testing.T) {
	verifyBackends(t, func(t *testing.T, c *Client, store *testBlocks) {
		ctx := t.Context()
		c.storageHealth.config = StorageHealthConfig{Interval: time.Hour}
		at := time.Unix(1000000, 0).UTC()
		_, seq := startWorkflow(t, ctx, c, "ns", at)
		c.archiveOffload = true
		if n, err := c.ArchiveEvents(ctx, "Workflow"); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		reads := store.reads.Load()
		verifyExec(t, c, "INSERT INTO loom_checkpoints(service,runner,global_seq) VALUES($1,$2,$3)", c.reg.Service, "projection:Workflows", seq)
		d := c.healthAt(ctx, at)
		if d.State != "unknown" || d.History[0].Service.RemoteEvents != 1 || d.History[0].Service.LogicalBytes != int64(len(verifyPacked(t, c, seq))) || store.reads.Load() != reads {
			t.Fatal(d)
		}
		c.archiveStore = nil
		d = c.healthAt(ctx, at)
		if d.State != "warning" || !strings.Contains(strings.Join(d.Actions, " "), "Configure ArchiveStore") {
			t.Fatal(d)
		}
		verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", []byte{99}, seq)
		verifyExec(t, c, "INSERT INTO loom_effects(service,scope,key,status) VALUES($1,'health','fixture','failed')", c.reg.Service)
		verifyExec(t, c, "UPDATE loom_checkpoints SET failing_seq=$1, attempts=2 WHERE service=$2", seq, c.reg.Service)
		d = c.healthAt(ctx, at.Add(time.Hour))
		if d.History[1].Service.UnknownArchives != 1 || d.FailedEffects == nil || !*d.FailedEffects || d.State != "warning" || d.Runners[0].Attempts != 2 || *d.Estimates[0].BytesPerDay >= 0 || !strings.Contains(strings.Join(d.Actions, " "), "verify-archives") {
			t.Fatal(d)
		}
	})
}

func TestRoadmapHealthConfig(t *testing.T) {
	reg := retentionTestRegistry("health")
	for _, cfg := range []StorageHealthConfig{{Interval: -1}, {Interval: time.Minute - 1}, {ServiceWarningBytes: 1}, {Interval: time.Hour, ServiceWarningBytes: -1}, {Interval: time.Hour, AggregateWarningBytes: map[string]int64{"Workflow": -1}}, {Interval: time.Hour, AggregateWarningBytes: map[string]int64{"Other": 2}}} {
		if _, err := New(Config{SQLitePath: ":memory:", Registry: reg, StorageHealth: cfg}); err == nil {
			t.Fatal("accepted", cfg)
		}
	}
}

func TestRoadmapHealthConcurrentReads(t *testing.T) {
	verifyBackends(t, func(t *testing.T, c *Client, _ *testBlocks) {
		ctx := t.Context()
		c.storageHealth.config = StorageHealthConfig{Interval: time.Minute}
		at := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
		startWorkflow(t, ctx, c, "ns", at)
		db := &healthScanCounter{Storage: c.db}
		c.db = db
		defer func() { c.db = db.Storage }()
		start := make(chan struct{})
		done := make(chan struct{}, 8)
		for range cap(done) {
			go func() {
				<-start
				d := c.healthAt(ctx, at)
				if len(d.History) > 0 {
					d.History[0].Aggregates["Workflow"] = StorageFootprint{}
				}
				done <- struct{}{}
			}()
		}
		close(start)
		for range cap(done) {
			<-done
		}
		d := c.healthAt(ctx, at)
		if db.scans.Load() != 1 || len(d.History) != 1 || d.Estimates[1].Current == nil || d.Estimates[1].Current.LogicalBytes != 2 || d.Estimates[1].BytesPerDay != nil {
			t.Fatal(d)
		}
	})
}
