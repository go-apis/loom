package loom

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestRoadmapAdviceCountsSlotOnce(t *testing.T) {
	p, clk := newTestPerf(time.Unix(1800000000, 0))
	for range 90 {
		p.appended(1)
		clk.add(perfSlot)
	}
	doc := p.window(15*time.Minute, "", nil)
	var total int64
	for _, b := range doc.Buckets {
		if b.Appended != nil {
			total += *b.Appended
		}
	}
	if total != 89 {
		t.Fatalf("counted %d appends across 15s buckets, want 89 in window", total)
	}
}

func TestRoadmapAdviceSnapshotThresholds(t *testing.T) {
	for _, tc := range []struct {
		name            string
		samples, events int64
		ms              float64
		current         int
		cached          bool
		want            int
		reason          string
	}{
		{"empty", 0, 0, 0, 0, false, 0, "no replay data"},
		{"too few", 4, 250, 50, 0, false, 0, "insufficient replays"},
		{"short streams", 5, 249, 50, 0, false, 0, "below replay threshold"},
		{"cheap folds", 5, 250, 49.99, 0, false, 0, "below replay threshold"},
		{"boundary", 5, 250, 50, 0, false, 25, "estimated interval for 5 ms replay"},
		{"already configured", 5, 250, 50, 25, false, 0, "configured interval already within target"},
		{"shorten", 5, 250, 50, 26, false, 25, "estimated interval for 5 ms replay"},
		{"expensive event", 5, 250, 2500, 0, false, 1, "estimated interval for 5 ms replay"},
		{"cache", 5, 250, 50, 0, true, 0, "aggregate read cache configured"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := snapshotAdvice("Note", PerfWorkload{Replays: tc.samples, Events: tc.events, ReplayMS: tc.ms}, tc.current, tc.cached)
			if a.Reason != tc.reason || (a.SnapshotEvery == nil) != (tc.want == 0) || a.SnapshotEvery != nil && *a.SnapshotEvery != tc.want {
				t.Fatalf("advice %+v", a)
			}
		})
	}
}

func TestRoadmapAdviceCatchup(t *testing.T) {
	for _, tc := range []struct {
		name              string
		n                 int
		advance, arrivals int64
		gap               time.Duration
		stalled           bool
		kind, confidence  string
		eta               float64
	}{
		{"minimum", 3, 20, 10, 10 * time.Second, false, "projection", "limited", 80},
		{"six samples", 6, 20, 10, 10 * time.Second, false, "process", "moderate", 50},
		{"few", 2, 20, 10, 10 * time.Second, false, "projection", "unknown", 0},
		{"flat", 4, 10, 10, 10 * time.Second, false, "projection", "unknown", 0},
		{"growing", 4, 5, 10, 10 * time.Second, false, "projection", "unknown", 0},
		{"regressed checkpoint", 4, -1, 0, 10 * time.Second, false, "projection", "unknown", 0},
		{"regressed head", 4, 5, -1, 10 * time.Second, false, "projection", "unknown", 0},
		{"long gaps", 3, 20, 10, 31 * time.Second, false, "projection", "unknown", 0},
		{"stalled", 3, 20, 10, 10 * time.Second, true, "projection", "unknown", 0},
		{"bus", 3, 20, 10, 10 * time.Second, false, "process(bus)", "unknown", 0},
		{"same slot", 3, 20, 10, time.Second, false, "projection", "unknown", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, clk := newTestPerf(time.Unix(1800000000, 0))
			var st RunnerStatus
			for i := range tc.n {
				if i > 0 {
					clk.add(tc.gap)
				}
				seq, head := 100+int64(i)*tc.advance, 200+int64(i)*tc.arrivals
				st = RunnerStatus{Runner: "test", Kind: tc.kind, Seq: seq, Latest: head, Lag: head - seq, Stalled: tc.stalled}
				p.observe(head, []RunnerStatus{st})
			}
			r := p.window(5*time.Minute, "", []RunnerStatus{st}).Runners[0]
			if r.Catchup.Confidence != tc.confidence || (r.Catchup.Seconds == nil) != (tc.confidence == "unknown") || r.Catchup.Seconds != nil && *r.Catchup.Seconds != tc.eta {
				t.Fatalf("catchup %+v", r.Catchup)
			}
			if r.Catchup.Seconds != nil && (r.Catchup.NetRate == nil || *r.Catchup.NetRate != 1 || r.Catchup.Samples != tc.n) {
				t.Fatalf("sample rate %+v", r.Catchup)
			}
			clk.add(31 * time.Second)
			if p.window(5*time.Minute, "", []RunnerStatus{st}).Runners[0].Catchup.Seconds != nil {
				t.Fatal("stale estimate")
			}
		})
	}
}

func TestRoadmapAdviceEndpoint(t *testing.T) {
	for _, store := range []string{"sqlite", "postgres"} {
		t.Run(store, func(t *testing.T) {
			cfg := plainCacheConfig(t)
			if store == "postgres" {
				if os.Getenv("LOOM_TEST_PG") == "" {
					t.Skip("LOOM_TEST_PG unset")
				}
				cfg.DB = checkpointPG(t, nil)
				cfg.SQLitePath = ""
			}
			c := cacheClient(t, cfg)
			ctx := t.Context()
			id := uuid.New()
			appendNotes(t, c, []uuid.UUID{id}, 3, map[string]any{"email": "payload-private"})
			for _, ns := range []string{"default", "default", "tenant-private"} {
				if _, _, err := c.Load(ctx, "Note", ns, id); err != nil {
					t.Fatal(err)
				}
			}
			if _, _, err := c.Load(ctx, "invalid-private", "default", id); err == nil {
				t.Fatal("unknown aggregate accepted")
			}
			c.ClearAggregateCache()
			appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"bad": true})
			if _, _, err := c.Load(ctx, "Note", "default", id); err == nil {
				t.Fatal("expected failed fold")
			}
			w := httptest.NewRecorder()
			c.HTTPHandler().ServeHTTP(w, httptest.NewRequest("GET", "/perf?window=15m", nil))
			for _, private := range []string{id.String(), "tenant-private", "payload-private", "invalid-private"} {
				if strings.Contains(w.Body.String(), private) {
					t.Fatalf("leaked %s", private)
				}
			}
			var doc PerfDoc
			if err := json.Unmarshal(w.Body.Bytes(), &doc); err != nil || w.Code != 200 || len(doc.Aggregates) != 1 {
				t.Fatalf("response %d: %v", w.Code, err)
			}
			a := doc.Aggregates[0]
			if a.Name != "Note" || a.Loads != 3 || a.Events != 3 || a.Replays != 1 || a.ReplayMS <= 0 || a.LoadMS < a.ReplayMS || a.SnapshotEvery != nil {
				t.Fatalf("workload %+v", a)
			}
			var history PerfWorkload
			for _, b := range doc.Buckets {
				if b.Workload != nil {
					history.add(*b.Workload)
				}
			}
			if history != a.PerfWorkload {
				t.Fatalf("history %+v aggregate %+v", history, a)
			}
			if s := doc.Caches.Aggregates; s.Hits != 1 || s.Misses != 2 || s.Evictions != 1 {
				t.Fatal(s)
			}
		})
	}
}

func BenchmarkAdviceLoad(b *testing.B) {
	for _, enabled := range []bool{false, true} {
		b.Run(fmt.Sprintf("instrumented=%t", enabled), func(b *testing.B) {
			cfg := plainCacheConfig(b)
			cfg.Cache = CacheConfig{}
			c := cacheClient(b, cfg)
			ctx := b.Context()
			id := uuid.New()
			for i := 1; i <= 16; i++ {
				if _, err := c.db.Exec(ctx, `INSERT INTO loom_events(service,namespace,aggregate_type,aggregate_id,version,type,data) VALUES($1,'default','Note',$2,$3,'Noted','{}')`, cfg.Registry.Service, id, i); err != nil {
					b.Fatal(err)
				}
			}
			if !enabled {
				c.tel.perf = nil
			}
			b.ReportAllocs()
			var events int64
			for b.Loop() {
				a, v, err := c.Load(ctx, "Note", "default", id)
				if err != nil || v != 16 {
					b.Fatal(v, err)
				}
				events += int64(a.(*onlineNoteState).Count)
			}
			b.ReportMetric(float64(events)/float64(b.N), "folded-events/op")
		})
	}
}

func TestRoadmapAdviceSnapshotTail(t *testing.T) {
	cfg := plainCacheConfig(t)
	cfg.Cache = CacheConfig{}
	cfg.Registry.Aggregates[0].SnapshotEvery = 2
	c := cacheClient(t, cfg)
	id := uuid.New()
	appendNotes(t, c, []uuid.UUID{id}, 3, map[string]any{})
	if _, err := c.db.Exec(t.Context(), `INSERT INTO loom_snapshots (service,namespace,aggregate_type,aggregate_id,version,state,shape,shape_version)
	VALUES ($1,'default','Note',$2,2,'{"count":2}',$3,2)`, cfg.Registry.Service, id, snapshotShape(cfg.Registry.Aggregates[0], &onlineNoteState{})); err != nil {
		t.Fatal(err)
	}
	state, v, err := c.Load(t.Context(), "Note", "default", id)
	if err != nil || v != 3 || state.(*onlineNoteState).Count != 3 {
		t.Fatal(state, v, err)
	}
	w := httptest.NewRecorder()
	c.HTTPHandler().ServeHTTP(w, httptest.NewRequest("GET", "/perf", nil))
	var d PerfDoc
	if err := json.Unmarshal(w.Body.Bytes(), &d); err != nil {
		t.Fatal(err)
	}
	if len(d.Aggregates) != 1 || d.Aggregates[0].Events != 1 || d.Aggregates[0].Replays != 1 {
		t.Fatal(d.Aggregates)
	}
}

func TestRoadmapAdviceHistoryExpires(t *testing.T) {
	p, clk := newTestPerf(time.Unix(1800000000, 0))
	p.workload("Note", PerfWorkload{Loads: 4, Replays: 2, Events: 8})
	clk.add(time.Hour)
	for range 1000 {
		p.observe(31, nil)
	}
	if len(p.heads) != 1 {
		t.Fatalf("repeated polls retained %d head samples", len(p.heads))
	}
	d := p.window(time.Hour, "", nil)
	for _, b := range d.Buckets {
		if b.Workload == nil || *b.Workload != (PerfWorkload{}) {
			t.Fatalf("workload after expiry %+v", b.Workload)
		}
	}
}
