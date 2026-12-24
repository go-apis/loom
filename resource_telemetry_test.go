package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/go-apis/loom/internal/e2e"
)

// The measurements that need a hand on the clock are tested here. That no
// output path shows private text is tested with whole controllers, under the
// same name in internal/e2e.

type measured struct {
	t      *testing.T
	reader *sdkmetric.ManualReader
	spans  *tracetest.SpanRecorder
}

// measure has the clients opened after it report to the test.
func measure(t *testing.T) measured {
	t.Helper()
	m := measured{t, sdkmetric.NewManualReader(), tracetest.NewSpanRecorder()}
	tracers, meters := otel.GetTracerProvider(), otel.GetMeterProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(m.spans)))
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(m.reader)))
	t.Cleanup(func() { otel.SetTracerProvider(tracers); otel.SetMeterProvider(meters) })
	return m
}

// counts is every loom.resource series as "name driver operation outcome",
// and fails the test for a label outside the fixed lists.
func (m measured) counts() map[string]int64 {
	m.t.Helper()
	var all metricdata.ResourceMetrics
	if err := m.reader.Collect(m.t.Context(), &all); err != nil {
		m.t.Fatal(err)
	}
	got := map[string]int64{}
	add := func(name string, attrs attribute.Set, n int64) {
		var labels []string
		known := 1 // loom.service
		for _, key := range []string{"driver", "operation", "outcome"} {
			if v := label(attrs, key); v != "" {
				labels = append(labels, v)
				known++
				if !slices.Contains(resourceLabelValues[key], v) {
					m.t.Errorf("%s has the %s %q", name, key, v)
				}
			}
		}
		if attrs.Len() != known {
			m.t.Errorf("%s has %d labels, want %d", name, attrs.Len(), known)
		}
		got[strings.Join(append([]string{strings.TrimPrefix(name, "loom.resource.")}, labels...), " ")] += n
	}
	for _, scope := range all.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if !strings.HasPrefix(metric.Name, "loom.resource.") {
				continue
			}
			switch data := metric.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range data.DataPoints {
					add(metric.Name, p.Attributes, p.Value)
				}
			case metricdata.Gauge[int64]:
				for _, p := range data.DataPoints {
					add(metric.Name, p.Attributes, p.Value)
				}
			case metricdata.Histogram[float64]:
				for _, p := range data.DataPoints {
					add(metric.Name, p.Attributes, int64(p.Count))
				}
			}
		}
	}
	return got
}

func label(attrs attribute.Set, key string) string {
	v, _ := attrs.Value(attribute.Key("loom.resource." + key))
	return v.AsString()
}

// resourceLabelValues is all that the labels can say here.
var resourceLabelValues = map[string][]string{
	"driver":    {"fake", "other"},
	"operation": {"start", "find", "alive", "stop", "list", "watch", "settle"},
	"outcome": append([]string{
		"ok", "not_found", "not_started", "timeout", "canceled", "error", "panic", // calls
		"started", "start_failed", "unknown", "recovered", "exited", "gone", "released", "stop_failed", // transitions
		"complete", "over_limit", "refused_inventory", // sweeps
		"quarantined", "removed", // orphans
	}, resourceStatuses[:]...),
}

func (m measured) want(want ...string) {
	m.t.Helper()
	got := m.counts()
	for _, w := range want {
		var n int64
		i := strings.LastIndexByte(w, ' ')
		if _, err := fmt.Sscan(w[i+1:], &n); err != nil {
			m.t.Fatal(err)
		}
		if got[w[:i]] != n {
			m.t.Errorf("%s is %d, want %d; all %v", w[:i], got[w[:i]], n, got)
		}
	}
}

func TestResourceSurfaceRedaction(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		t.Run("retries and failed stops", func(t *testing.T) {
			m := measure(t)
			h := newReleases(t, store)
			tries := 0
			h.backend.start = func(key ResourceKey) (ResourceHandle, error) {
				if tries++; tries == 1 {
					return ResourceHandle{}, fmt.Errorf("%s: %w", sweepSecret, &ResourceNotStarted{})
				}
				return h.backend.create(key), nil
			}
			h.says(holdPodOnly)
			h.work()
			h.advance(LoopBackoff(1))
			h.work()
			m.want("driver.duration fake start not_started 1", "driver.duration fake start ok 1", "retries fake start 1",
				"transitions fake started 1", "held fake running 1", "held fake unknown 0")

			h.backend.stop = func(string) error { return errors.New(sweepSecret) }
			h.says(releasePod)
			h.work()
			for range 3 * int(stopTimeout/LoopBackoffFirst) {
				h.advance(LoopBackoffFirst)
				h.work()
			}
			got := m.counts()
			if got["transitions fake stop_failed"] != 1 || got["retries fake stop"] < 3 || got["driver.duration fake stop error"] != got["retries fake stop"]+1 || got["held fake stopping"] != 1 {
				t.Errorf("after the stop failed %v", got)
			}
			m.spansAreSafe()
		})
		t.Run("a stale claim", func(t *testing.T) {
			m := measure(t)
			f := newFence(t, store)
			if f.work(t, f.Client, f.now(t), true, func(ctx context.Context, d ResourceDriver, a resourceAttempt) resourceAnswer {
				f.expire(t)
				return fenceStart(ctx, d, a)
			}) {
				t.Fatal("accepted the answer of an expired claim")
			}
			m.want("claims.stale fake start 1", "transitions fake started 0")
		})
		t.Run("a panic", func(t *testing.T) {
			m := measure(t)
			h := newReleases(t, store)
			h.running()
			h.backend.alive = func(string) error { panic(sweepSecret) }
			h.advance(LoopEvery)
			h.work()
			got := m.counts()
			if got["driver.duration fake alive panic"] != 2 || got["transitions fake unknown"] != 2 || got["held fake unknown"] != 2 {
				t.Errorf("after two panics %v", got)
			}
			m.spansAreSafe()
		})
		t.Run("sweeps", func(t *testing.T) {
			m := measure(t)
			h := newSweeps(t, store)
			h.ripe()
			h.other.onStop = func() error { return errors.New(sweepSecret) }
			h.sweep.sweep(t.Context())
			h.fake.onList = func([]ResourceHandle) ([]ResourceHandle, error) { return nil, errors.New(sweepSecret) }
			h.run("refused_inventory", 0)
			h.fake.onList = nil
			h.resourceSweepMax = 0
			h.run(sweepOverLimit, 0)
			m.want("sweeps complete 3", "sweeps refused_inventory 1", "sweeps over_limit 1",
				"orphans fake quarantined 1", "orphans fake removed 1", "orphans other stop_failed 1",
				"driver.duration fake list error 1", "driver.duration other stop error 1")
			m.spansAreSafe()
		})
	})
}

func (m measured) spansAreSafe() {
	m.t.Helper()
	calls := 0
	for _, span := range m.spans.Ended() {
		if strings.HasPrefix(span.Name(), "loom.resource.") {
			calls++
		}
		if text := fmt.Sprintf("%s %v %v %v", span.Name(), span.Attributes(), span.Events(), span.Status()); strings.Contains(text, sweepSecret) || strings.Contains(text, "secret-backend") {
			m.t.Errorf("a span holds backend text: %s", text)
		}
	}
	if calls == 0 {
		m.t.Error("no driver call was traced")
	}
}
