package loom

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type perfClock struct{ t time.Time }

func (c *perfClock) now() time.Time      { return c.t }
func (c *perfClock) add(d time.Duration) { c.t = c.t.Add(d) }
func newTestPerf(start time.Time) (*perfRecorder, *perfClock) {
	clk := &perfClock{t: start}
	p := newPerfRecorder()
	p.started, p.now = start, clk.now
	return p, clk
}

// A bucket before the instance started has no telemetry (null); one
// after it with nothing recorded is zero activity; unsampled lag is null.
func TestPerfDistinguishesMissingTelemetryFromZero(t *testing.T) {
	start := time.Unix(1_800_000_000, 0) // slot-aligned
	p, clk := newTestPerf(start)
	clk.add(2 * time.Minute)

	doc := p.window(5*time.Minute, "", nil)
	if len(doc.Buckets) != 30 || doc.Step != 10 {
		t.Fatalf("buckets=%d step=%d", len(doc.Buckets), doc.Step)
	}
	first, last := doc.Buckets[0], doc.Buckets[len(doc.Buckets)-1]
	if first.Appended != nil || first.Steps != nil {
		t.Fatalf("pre-start bucket reported counts: %+v", first)
	}
	if last.Appended == nil || *last.Appended != 0 || last.Steps == nil || *last.Steps != 0 {
		t.Fatalf("idle bucket after start should be zero: %+v", last)
	}
	if last.Lag != nil || last.LogRate != nil || last.FoldAvg != nil {
		t.Fatalf("unsampled bucket reported lag/rate/fold: %+v", last)
	}
}

func TestPerfCountsFoldsAndSamplesLag(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	p, clk := newTestPerf(start)
	behind := start.Add(-30 * time.Second)

	p.appended(3)
	p.step("projection:orders", 10, 20*time.Millisecond, false)
	p.step("projection:orders", 5, 40*time.Millisecond, true)
	p.step("process:billing", 2, 5*time.Millisecond, false)
	p.observe(100, []RunnerStatus{
		{Runner: "projection:orders", Kind: "projection", Lag: 7, Latest: 100, BehindSince: &behind},
		{Runner: "process:billing", Kind: "process", Lag: 0, Latest: 100},
		{Runner: "process:mail", Kind: "process(bus)"},
	})
	clk.add(10 * time.Second)
	p.appended(50)
	p.observe(150, []RunnerStatus{{Runner: "projection:orders", Kind: "projection", Lag: 2, Latest: 150}})

	status := []RunnerStatus{
		{Runner: "projection:orders", Kind: "projection", Lag: 2, Latest: 150},
		{Runner: "process:billing", Kind: "process", Latest: 150},
	}
	doc := p.window(5*time.Minute, "projection:orders", status)
	if doc.Head != 150 {
		t.Fatalf("head=%d", doc.Head)
	}
	b0, b1 := doc.Buckets[len(doc.Buckets)-2], doc.Buckets[len(doc.Buckets)-1]
	if *b0.Appended != 3 || *b1.Appended != 50 {
		t.Fatalf("appended %d,%d", *b0.Appended, *b1.Appended)
	}
	if *b0.Steps != 3 || *b0.Events != 17 || *b0.Errors != 1 {
		t.Fatalf("steps=%d events=%d errors=%d", *b0.Steps, *b0.Events, *b0.Errors)
	}
	if got := *b0.FoldMax; got < 39.9 || got > 40.1 {
		t.Fatalf("fold max %v ms", got)
	}
	if *b0.Lag != 7 || *b0.BehindS < 29 {
		t.Fatalf("lag sample %v behind %v", *b0.Lag, *b0.BehindS)
	}
	if b0.LogRate != nil {
		t.Fatalf("first head sample has nothing to diff against: %v", *b0.LogRate)
	}
	if b1.LogRate == nil || *b1.LogRate != 5 {
		t.Fatalf("log rate %v, want 5/s", b1.LogRate)
	}

	if len(doc.Runners) != 2 {
		t.Fatalf("runners %+v", doc.Runners)
	}
	for _, r := range doc.Runners {
		switch r.Runner {
		case "projection:orders":
			if r.Steps != 2 || r.Events != 15 || r.Errors != 1 || r.Lag != 2 || len(r.Buckets) != 30 {
				t.Fatalf("drilled runner %+v", r)
			}
			if avg := *r.FoldAvg; avg < 29.9 || avg > 30.1 {
				t.Fatalf("fold avg %v", avg)
			}
		case "process:billing":
			if r.Buckets != nil || r.Steps != 1 {
				t.Fatalf("undrilled runner %+v", r)
			}
		}
	}

	// a long unobserved stretch is a gap, not a rate
	clk.add(10 * time.Minute)
	p.observe(160, nil)
	doc = p.window(5*time.Minute, "", nil)
	if r := doc.Buckets[len(doc.Buckets)-1].LogRate; r != nil {
		t.Fatalf("rate across a gap: %v", *r)
	}
}

// The ring forgets slots older than an hour rather than mixing them in.
func TestPerfRingExpires(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	p, clk := newTestPerf(start)
	p.appended(9)
	clk.add(perfSlots * perfSlot) // same ring index, next lap
	p.appended(1)
	doc := p.window(time.Hour, "", nil)
	var sum int64
	for _, b := range doc.Buckets {
		if b.Appended != nil {
			sum += *b.Appended
		}
	}
	if sum != 1 {
		t.Fatalf("appended over the hour = %d, want 1", sum)
	}
}

// GET /perf against a real SQLite store: a well-formed window with the
// head read from the log, and a lag sample taken without any writes.
func TestPerfEndpointSQLite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := New(Config{SQLitePath: filepath.Join(t.TempDir(), "perf.db"), Registry: &Registry{Service: "perf_sqlite"}, Generation: -1})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(c.HTTPHandler())
	defer srv.Close()

	for _, tc := range []struct {
		q       string
		buckets int
		step    int64
	}{{"", 60, 15}, {"?window=5m", 30, 10}, {"?window=1h", 60, 60}, {"?window=99h", 60, 15}, {"?window=7200", 60, 60}} {
		resp, err := http.Get(srv.URL + "/perf" + tc.q)
		if err != nil {
			t.Fatal(err)
		}
		var doc PerfDoc
		err = json.NewDecoder(resp.Body).Decode(&doc)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("%s: %d %v", tc.q, resp.StatusCode, err)
		}
		if !doc.Sampled || len(doc.Buckets) != tc.buckets || doc.Step != tc.step || doc.Runners == nil {
			t.Fatalf("%s: sampled=%v buckets=%d step=%d", tc.q, doc.Sampled, len(doc.Buckets), doc.Step)
		}
	}
	if c.perf().sampled.IsZero() {
		t.Fatal("no lag observation recorded")
	}
	// the embedded console carries the tab and reads this endpoint
	page := string(consoleHTML)
	for _, want := range []string{`data-tab="perf"`, `get("perf?window="`, "no telemetry"} {
		if !strings.Contains(page, want) {
			t.Fatalf("console page lacks %q", want)
		}
	}
}
