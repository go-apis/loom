package loom

import (
	"context"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Performance history for the console's Performance tab. It is kept in
// memory, per instance, fed by the same call sites that feed the OTel
// instruments (otel.go): events appended, runner steps and their
// duration. Nothing here writes to the store — a deployment that wants
// durable or fleet-wide history installs an OTel SDK and exports
// loom.runner.step.duration, loom.events.appended and loom.runner.lag.
//
// Three kinds of number, with different coverage:
//
//   - counted: events appended and runner steps (events handled, fold
//     duration, failures) by this instance. Continuous from the moment
//     the Client was built; a bucket after that with nothing in it is
//     zero activity, a bucket before it is "no telemetry" (null).
//   - sampled: the log head and each runner's lag, read from the store
//     whenever runner status is observed — /perf (the open console tab
//     polls it), /runners, and the OTel gauge callback. A bucket with no
//     observation has no lag or log rate (null), not zero. These reads
//     are a handful of indexed queries per observation, never per event,
//     and work alike on PostgreSQL and SQLite.
//
// The ring holds perfSlots slots of perfSlot each (one hour); a window
// is served by merging slots into perfBuckets buckets.

const (
	perfSlot    = 10 * time.Second
	perfSlots   = 360 // one hour
	perfBuckets = 60
	// perfMinSample spaces store reads for lag sampling: an observation
	// within this of the last one reuses it.
	perfMinSample = 5 * time.Second
)

type perfRunnerSlot struct {
	steps, events, errors int64
	durSum, durMax        float64 // seconds
	lag                   int64   // max sampled lag (events) in the slot
	behind                float64 // max sampled age of oldest unhandled event, seconds
	position              positionSample
	sampled               bool
}

type perfSlotData struct {
	workloads map[string]PerfWorkload
	idx       int64 // unix time / perfSlot; 0 = never used
	appended  int64
	runners   map[string]*perfRunnerSlot
}

type perfHeadSample struct {
	at   time.Time
	head int64
}

type perfRecorder struct {
	mu      sync.Mutex
	started time.Time
	now     func() time.Time
	slots   [perfSlots]perfSlotData
	heads   []perfHeadSample // ring-trimmed to the hour
	sampled time.Time        // last lag observation
}

func newPerfRecorder() *perfRecorder {
	return &perfRecorder{started: time.Now(), now: time.Now}
}

// slot returns the live slot for t, clearing it if it last held an
// older period. Callers hold mu.
func (p *perfRecorder) slot(t time.Time) *perfSlotData {
	idx := t.UnixNano() / int64(perfSlot)
	s := &p.slots[idx%perfSlots]
	if s.idx != idx {
		*s = perfSlotData{idx: idx}
	}
	return s
}

func (s *perfSlotData) runner(name string) *perfRunnerSlot {
	if s.runners == nil {
		s.runners = map[string]*perfRunnerSlot{}
	}
	r := s.runners[name]
	if r == nil {
		r = &perfRunnerSlot{}
		s.runners[name] = r
	}
	return r
}

func (p *perfRecorder) appended(n int64) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.slot(p.now()).appended += n
	p.mu.Unlock()
}

// step records one runner step that handled events in dur.
func (p *perfRecorder) step(runner string, events int, dur time.Duration, failed bool) {
	if p == nil {
		return
	}
	p.mu.Lock()
	r := p.slot(p.now()).runner(runner)
	r.steps++
	r.events += int64(events)
	if failed {
		r.errors++
	}
	d := dur.Seconds()
	r.durSum += d
	if d > r.durMax {
		r.durMax = d
	}
	p.mu.Unlock()
}

// observe records a sample of the log head and every runner's lag.
func (p *perfRecorder) observe(head int64, runners []RunnerStatus) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	p.sampled = now
	if len(p.heads) == 0 || now.Sub(p.heads[len(p.heads)-1].at) >= perfMinSample {
		p.heads = append(p.heads, perfHeadSample{at: now, head: head})
	}
	cut := now.Add(-perfSlots * perfSlot)
	i := 0
	for i < len(p.heads) && p.heads[i].at.Before(cut) {
		i++
	}
	p.heads = p.heads[i:]
	s := p.slot(now)
	for _, st := range runners {
		if st.Kind != "projection" && st.Kind != "process" {
			continue // bus consumers have no checkpoint, so no lag
		}
		r := s.runner(st.Runner)
		r.position = positionSample{at: now, seq: st.Seq, head: head}
		r.sampled = true
		if st.Lag > r.lag {
			r.lag = st.Lag
		}
		if st.BehindSince != nil {
			if b := now.Sub(*st.BehindSince).Seconds(); b > r.behind {
				r.behind = b
			}
		}
	}
}

// due reports whether a new lag observation is worth the store reads.
func (p *perfRecorder) due() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.now().Sub(p.sampled) >= perfMinSample
}

// --- the /perf document ---

// PerfBucket is one time bucket of a window. Pointer fields are nil when
// the bucket has no data of that kind: before this instance started
// (counted fields) or with no observation (sampled fields). Zero is zero.
type PerfBucket struct {
	Workload *PerfWorkload `json:"workload,omitempty"`
	At       time.Time     `json:"t"`
	Appended *int64        `json:"appended"` // events this instance appended
	LogRate  *float64      `json:"log_rate"` // events/s across the service, from sampled log heads
	Steps    *int64        `json:"steps"`
	Events   *int64        `json:"events"` // events handled by runner steps
	Errors   *int64        `json:"errors"`
	FoldAvg  *float64      `json:"fold_ms_avg"`
	FoldMax  *float64      `json:"fold_ms_max"`
	Lag      *int64        `json:"lag"`      // max sampled lag, events
	BehindS  *float64      `json:"behind_s"` // max sampled age of the oldest unhandled event
}

// PerfRunner is one runner's window: totals, current lag, and buckets.
type PerfRunner struct {
	Catchup PerfCatchup  `json:"catchup"`
	Runner  string       `json:"runner"`
	Kind    string       `json:"kind"`
	Lag     int64        `json:"lag"`
	BehindS *float64     `json:"behind_s"`
	Stalled bool         `json:"stalled"`
	Steps   int64        `json:"steps"`
	Events  int64        `json:"events"`
	Errors  int64        `json:"errors"`
	FoldAvg *float64     `json:"fold_ms_avg"`
	FoldMax *float64     `json:"fold_ms_max"`
	Buckets []PerfBucket `json:"buckets,omitempty"`
}

// PerfDoc is GET /perf.
type PerfDoc struct {
	Aggregates []PerfAggregate `json:"aggregates"`
	Caches     CacheReport     `json:"caches"`
	Window     int64           `json:"window_s"`
	Step       int64           `json:"step_s"`
	Since      time.Time       `json:"since"` // this instance's telemetry starts here
	Now        time.Time       `json:"now"`
	Head       int64           `json:"head"`
	Sampled    bool            `json:"sampled"` // false: the store read failed, lag is stale
	Buckets    []PerfBucket    `json:"buckets"`
	Runners    []PerfRunner    `json:"runners"`
}

var perfWindows = map[string]time.Duration{
	"5m": 5 * time.Minute, "15m": 15 * time.Minute, "1h": time.Hour,
}

type perfWindow struct {
	PerfDoc
	workloadTotals map[string]PerfWorkload
}

// window renders the last w as perfBuckets buckets; runner, if set,
// limits per-runner buckets to that one runner.
func (p *perfRecorder) window(w time.Duration, drill string, status []RunnerStatus) perfWindow {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	step := w / perfBuckets
	if step < perfSlot {
		step = perfSlot
	}
	n := int(w / step)
	// align to slot boundaries so a slot falls in exactly one bucket
	end := time.Unix(0, (now.UnixNano()/int64(perfSlot)+1)*int64(perfSlot))
	start := end.Add(-time.Duration(n) * step)
	doc := perfWindow{
		PerfDoc:        PerfDoc{Window: int64(w / time.Second), Step: int64(step / time.Second), Since: p.started, Now: now},
		workloadTotals: make(map[string]PerfWorkload),
	}
	startedSlot := p.started.UnixNano() / int64(perfSlot)

	rates := make(map[string]rateHistory)
	type acc struct {
		steps, events, errors int64
		durSum, durMax        float64
		lag                   int64
		behind                float64
		sampled               bool
	}
	merge := func(a *acc, r *perfRunnerSlot) {
		a.steps += r.steps
		a.events += r.events
		a.errors += r.errors
		a.durSum += r.durSum
		if r.durMax > a.durMax {
			a.durMax = r.durMax
		}
		if r.sampled {
			if !a.sampled || r.lag > a.lag {
				a.lag = r.lag
			}
			if r.behind > a.behind {
				a.behind = r.behind
			}
			a.sampled = true
		}
	}
	fill := func(b *PerfBucket, a acc, counted bool) {
		if counted {
			b.Steps, b.Events, b.Errors = ptr(a.steps), ptr(a.events), ptr(a.errors)
			if a.steps > 0 {
				b.FoldAvg, b.FoldMax = ptr(a.durSum/float64(a.steps)*1000), ptr(a.durMax*1000)
			}
		}
		if a.sampled {
			b.Lag, b.BehindS = ptr(a.lag), ptr(a.behind)
		}
	}

	names := map[string]string{}
	for _, st := range status {
		names[st.Runner] = st.Kind
	}
	perRunner := map[string][]acc{}
	totals := map[string]*acc{}
	for i := 0; i < n; i++ {
		bs := start.Add(time.Duration(i) * step)
		be := bs.Add(step)
		var all acc
		var appended int64
		counted := false
		var workload PerfWorkload
		first := bs.Truncate(perfSlot)
		if first.Before(bs) {
			first = first.Add(perfSlot)
		}
		for t := first; t.Before(be); t = t.Add(perfSlot) {
			idx := t.UnixNano() / int64(perfSlot)
			if idx >= startedSlot {
				counted = true
			}
			s := &p.slots[idx%perfSlots]
			if s.idx != idx {
				continue
			}
			for name, w := range s.workloads {
				workload.add(w)
				total := doc.workloadTotals[name]
				total.add(w)
				doc.workloadTotals[name] = total
			}
			appended += s.appended
			for name, r := range s.runners {
				if r.sampled {
					h := rates[name]
					h.add(r.position)
					rates[name] = h
				}
				merge(&all, r)
				if _, ok := names[name]; !ok {
					names[name] = ""
				}
				if perRunner[name] == nil {
					perRunner[name] = make([]acc, n)
					totals[name] = &acc{}
				}
				merge(&perRunner[name][i], r)
				merge(totals[name], r)
			}
		}
		b := PerfBucket{At: bs.UTC()}
		if counted {
			b.Workload = &workload
			b.Appended = ptr(appended)
		}
		fill(&b, all, counted)
		b.LogRate = p.rate(bs, be)
		doc.Buckets = append(doc.Buckets, b)
	}

	for _, st := range status {
		if st.Latest > doc.Head {
			doc.Head = st.Latest
		}
	}
	byName := map[string]RunnerStatus{}
	for _, st := range status {
		byName[st.Runner] = st
	}
	for name, kind := range names {
		pr := PerfRunner{Runner: name, Kind: kind, Catchup: PerfCatchup{Confidence: "unknown"}}
		if st, ok := byName[name]; ok {
			pr.Catchup = rates[name].estimate(st, now)
			pr.Lag, pr.Stalled = st.Lag, st.Stalled
			if st.BehindSince != nil {
				pr.BehindS = ptr(now.Sub(*st.BehindSince).Seconds())
			}
		}
		if t := totals[name]; t != nil {
			pr.Steps, pr.Events, pr.Errors = t.steps, t.events, t.errors
			if t.steps > 0 {
				pr.FoldAvg, pr.FoldMax = ptr(t.durSum/float64(t.steps)*1000), ptr(t.durMax*1000)
			}
		}
		if drill == "" || drill == name {
			pr.Buckets = make([]PerfBucket, n)
			for i := range pr.Buckets {
				bs := start.Add(time.Duration(i) * step)
				pr.Buckets[i].At = bs.UTC()
				var a acc
				if perRunner[name] != nil {
					a = perRunner[name][i]
				}
				fill(&pr.Buckets[i], a, bs.Add(step).UnixNano()/int64(perfSlot) > startedSlot)
			}
		}
		doc.Runners = append(doc.Runners, pr)
	}
	sort.Slice(doc.Runners, func(i, j int) bool { return doc.Runners[i].Runner < doc.Runners[j].Runner })
	return doc
}

// rate is the service-wide append rate over [bs, be) from the head
// samples: the last sample in the bucket against the one before it,
// provided that one is recent enough to describe this bucket. nil when
// the samples cannot say.
func (p *perfRecorder) rate(bs, be time.Time) *float64 {
	last := -1
	for i, h := range p.heads {
		if h.at.Before(be) && !h.at.Before(bs) {
			last = i
		}
	}
	if last < 1 {
		return nil
	}
	prev, cur := p.heads[last-1], p.heads[last]
	dt := cur.at.Sub(prev.at)
	if dt <= 0 || dt > 2*be.Sub(bs)+perfSlot {
		return nil // a gap: the samples straddle unobserved time
	}
	r := float64(cur.head-prev.head) / dt.Seconds()
	return &r
}

func ptr[T any](v T) *T { return &v }

// --- wiring ---

// observePerf reads runner status for a lag sample, unless one was taken
// moments ago; it returns the status it read (nil when skipped).
func (c *Client) observePerf(ctx context.Context, force bool) ([]RunnerStatus, error) {
	p := c.perf()
	if p == nil || (!force && !p.due()) {
		return nil, nil
	}
	head, st, err := c.runners(ctx)
	if err != nil {
		return nil, err
	}
	p.observe(head, st)
	return st, nil
}

func (c *Client) perf() *perfRecorder {
	if c.tel == nil {
		return nil
	}
	return c.tel.perf
}

// apiPerf is GET /perf?window=5m|15m|1h&runner=<name>.
func (c *Client) apiPerf(w http.ResponseWriter, r *http.Request) {
	p := c.perf()
	if p == nil {
		apiError(w, http.StatusNotFound, "performance history is not recorded")
		return
	}
	q := r.URL.Query()
	win, ok := perfWindows[q.Get("window")]
	if !ok {
		if s, err := strconv.Atoi(strings.TrimSuffix(q.Get("window"), "s")); err == nil && s > 0 {
			win = time.Duration(s) * time.Second
		} else {
			win = 15 * time.Minute
		}
	}
	if win > perfSlots*perfSlot {
		win = perfSlots * perfSlot
	}
	if win < perfBuckets*perfSlot/6 {
		win = perfBuckets * perfSlot / 6 // 100s: at least ten slots
	}
	sampled := true
	st, err := c.observePerf(r.Context(), true)
	if err != nil {
		sampled = false
		c.log.WarnContext(r.Context(), "loom perf: runner status read failed", "error", err)
	}
	doc := p.window(win, q.Get("runner"), st)
	doc.Sampled = sampled
	doc.Caches = c.CacheStats()
	doc.Aggregates = make([]PerfAggregate, 0, len(c.reg.Aggregates))
	for _, a := range c.reg.Aggregates {
		doc.Aggregates = append(doc.Aggregates, snapshotAdvice(a.Name, doc.workloadTotals[a.Name], a.SnapshotEvery, c.cacheAggregates[a.Name]))
	}
	sort.Slice(doc.Aggregates, func(i, j int) bool { return doc.Aggregates[i].Name < doc.Aggregates[j].Name })
	if runner := q.Get("runner"); runner != "" {
		kept := doc.Runners[:0]
		for _, pr := range doc.Runners {
			if pr.Runner == runner {
				kept = append(kept, pr)
			}
		}
		doc.Runners = kept
	}
	if doc.Runners == nil {
		doc.Runners = []PerfRunner{}
	}
	writeJSON(w, http.StatusOK, doc.PerfDoc)
}
