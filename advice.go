package loom

import "time"

// PerfWorkload counts successful public reads and nonempty state reconstructions.
// Replay time covers decrypt, decode and Fold after event rows have been read.
type PerfWorkload struct {
	Loads    int64   `json:"loads"`
	LoadMS   float64 `json:"load_ms_total"`
	Replays  int64   `json:"replays"`
	Events   int64   `json:"events_folded"`
	ReplayMS float64 `json:"replay_ms_total"`
}

func (w *PerfWorkload) add(v PerfWorkload) {
	w.Loads += v.Loads
	w.LoadMS += v.LoadMS
	w.Replays += v.Replays
	w.Events += v.Events
	w.ReplayMS += v.ReplayMS
}

// workload is called only with names resolved from this client's registry.
func (p *perfRecorder) workload(name string, v PerfWorkload) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.slot(p.now())
	if s.workloads == nil {
		s.workloads = make(map[string]PerfWorkload)
	}
	w := s.workloads[name]
	w.add(v)
	s.workloads[name] = w
}

// PerfAggregate summarizes the selected window for one registered aggregate type.
type PerfAggregate struct {
	Name string `json:"name"`
	PerfWorkload
	SnapshotEvery *int   `json:"suggested_snapshot_every"`
	Reason        string `json:"reason"`
}

func snapshotAdvice(name string, w PerfWorkload, current int, cached bool) PerfAggregate {
	a := PerfAggregate{Name: name, PerfWorkload: w}
	switch {
	case w.Replays == 0:
		a.Reason = "no replay data"
	case cached:
		a.Reason = "aggregate read cache configured"
	case w.Replays < 5:
		a.Reason = "insufficient replays"
	case w.Events < 50*w.Replays || w.ReplayMS < 10*float64(w.Replays):
		a.Reason = "below replay threshold"
	default:
		// Target a 5 ms full interval at the observed weighted cost per event.
		n := max(1, int(5*float64(w.Events)/w.ReplayMS))
		if current > 0 && current <= n {
			a.Reason = "configured interval already within target"
		} else {
			a.SnapshotEvery, a.Reason = &n, "estimated interval for 5 ms replay"
		}
	}
	return a
}

type positionSample struct {
	at        time.Time
	seq, head int64
}

type rateHistory struct {
	first, last positionSample
	count       int
}

func (h *rateHistory) add(s positionSample) {
	if h.count == 0 || s.at.Sub(h.last.at) > 30*time.Second || !s.at.After(h.last.at) || s.seq < h.last.seq || s.head < h.last.head {
		h.first, h.count = s, 0
	}
	h.last = s
	h.count++
}

// PerfCatchup estimates time to close the sequence gap at the recent net rate.
type PerfCatchup struct {
	Samples    int      `json:"samples"`
	NetRate    *float64 `json:"net_positions_per_s"`
	Seconds    *float64 `json:"seconds"`
	Confidence string   `json:"confidence"`
}

func (h rateHistory) estimate(st RunnerStatus, now time.Time) PerfCatchup {
	e := PerfCatchup{Samples: h.count, Confidence: "unknown"}
	d := h.last.at.Sub(h.first.at)
	if st.Stalled || st.Lag < 0 || (st.Kind != "projection" && st.Kind != "process") {
		return e
	}
	if h.count < 3 || d < 20*time.Second || now.Sub(h.last.at) > 30*time.Second {
		return e
	}
	if h.last.seq != st.Seq || h.last.head != st.Latest {
		return e
	}
	net := float64((h.last.seq-h.first.seq)-(h.last.head-h.first.head)) / d.Seconds()
	e.NetRate = &net
	if net > 0 {
		e.Seconds = ptr(float64(st.Lag) / net)
		e.Confidence = "limited"
		if h.count >= 6 {
			e.Confidence = "moderate"
		}
	}
	return e
}
