package loom

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// How the driver calls and what follows from them are traced and measured
// (spec §9). Every label has a fixed set of values: a driver's registration
// key, an operation and an outcome of the lists below, and the service as on
// Loom's other metrics. A span also has the attempt's outside name, which is
// public. An error or a panic's value may hold backend text, so neither gets
// a span or a label: only the outcome it amounts to.

// The operations a measurement can name.
const (
	resourceOpStart  = "start"
	resourceOpFind   = "find"
	resourceOpAlive  = "alive"
	resourceOpStop   = "stop"
	resourceOpList   = "list"
	resourceOpWatch  = "watch"
	resourceOpSettle = "settle" // a claim answered without a driver call
)

// The outcomes of a driver call.
const (
	resourceCallOK         = "ok"
	resourceCallNotFound   = "not_found"   // find: authoritative absence
	resourceCallNotStarted = "not_started" // start: proof that nothing runs
	resourceCallTimeoutHit = "timeout"
	resourceCallCanceled   = "canceled"
	resourceCallFailed     = "error"
	resourceCallPanicked   = "panic"
)

const sweepComplete = "complete"

type resourceInstruments struct {
	calls       metric.Float64Histogram // loom.resource.driver.duration
	retries     metric.Int64Counter     // loom.resource.retries
	transitions metric.Int64Counter     // loom.resource.transitions
	stale       metric.Int64Counter     // loom.resource.claims.stale
	sweeps      metric.Int64Counter     // loom.resource.sweeps
	orphans     metric.Int64Counter     // loom.resource.orphans
}

func newResourceInstruments(m metric.Meter) (r resourceInstruments) {
	r.calls, _ = m.Float64Histogram("loom.resource.driver.duration", metric.WithUnit("s"), metric.WithDescription("resource driver call duration, by driver, operation and outcome"))
	r.retries, _ = m.Int64Counter("loom.resource.retries", metric.WithDescription("repeated resource starts and stops"))
	r.transitions, _ = m.Int64Counter("loom.resource.transitions", metric.WithDescription("what became of resource attempts: started, unknown, recovered, exited, gone, start_failed, stop_failed or released"))
	r.stale, _ = m.Int64Counter("loom.resource.claims.stale", metric.WithDescription("answers refused because their claim had expired or was superseded"))
	r.sweeps, _ = m.Int64Counter("loom.resource.sweeps", metric.WithDescription("orphan sweeps; any outcome but complete was suppressed"))
	r.orphans, _ = m.Int64Counter("loom.resource.orphans", metric.WithDescription("decisions about suspected orphans"))
	return r
}

func resourceLabels(driver, operation, outcome string) []attribute.KeyValue {
	var labels []attribute.KeyValue
	for _, label := range [...]struct{ key, value string }{
		{"loom.resource.driver", driver}, {"loom.resource.operation", operation}, {"loom.resource.outcome", outcome},
	} {
		if label.value != "" {
			labels = append(labels, attribute.String(label.key, label.value))
		}
	}
	return labels
}

func (c *Client) countResource(ctx context.Context, counter func(*resourceInstruments) metric.Int64Counter, driver, operation, outcome string) {
	if c.tel != nil {
		c.tel.count(ctx, counter(&c.tel.resources), 1, resourceLabels(driver, operation, outcome)...)
	}
}

func (c *Client) countResourceTransition(ctx context.Context, driver, what string) {
	if what != "" {
		c.countResource(ctx, func(r *resourceInstruments) metric.Int64Counter { return r.transitions }, driver, "", what)
	}
}

// resourceCall is one driver call being traced and timed.
type resourceCall struct {
	c                 *Client
	ctx               context.Context
	span              trace.Span
	driver, operation string
	began             time.Time
	ended             bool
}

// beginResourceCall traces a driver call. Defer end(resourceCallPanicked)
// and call end with the outcome when the driver answers: the first one
// counts. Never defer the span's own End, which would record a panic's value.
func (c *Client) beginResourceCall(ctx context.Context, driver, operation, outside string) (context.Context, *resourceCall) {
	call := &resourceCall{c: c, driver: driver, operation: operation, began: time.Now()}
	if c.tel == nil {
		call.ended = true
		return ctx, call
	}
	attrs := append(resourceLabels(driver, operation, ""), c.tel.service)
	if outside != "" {
		attrs = append(attrs, attribute.String("loom.resource.outside", outside))
	}
	call.ctx, call.span = c.tel.tracer.Start(ctx, "loom.resource."+operation, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
	return call.ctx, call
}

func (r *resourceCall) end(outcome string) {
	if r.ended {
		return
	}
	r.ended = true
	labels := append(resourceLabels(r.driver, r.operation, outcome), r.c.tel.service)
	r.c.tel.resources.calls.Record(r.ctx, time.Since(r.began).Seconds(), metric.WithAttributes(labels...))
	r.span.SetAttributes(attribute.String("loom.resource.outcome", outcome))
	switch outcome {
	case resourceCallOK, resourceCallNotFound, resourceCallCanceled:
	default:
		r.span.SetStatus(codes.Error, outcome)
	}
	r.span.End()
}

func resourceCallOutcome(err error) string {
	switch {
	case err == nil:
		return resourceCallOK
	case resourceErrorCode(err) == ResourceStartRefused:
		return resourceCallNotStarted
	case errors.Is(err, context.DeadlineExceeded):
		return resourceCallTimeoutHit
	case errors.Is(err, context.Canceled):
		return resourceCallCanceled
	}
	return resourceCallFailed
}

// operation is what a worker with this claim does.
func (a resourceAttempt) operation(launch bool) string {
	switch {
	case launch:
		return resourceOpStart
	case len(a.ref) > 0 && a.desired == resourceRelease:
		return resourceOpStop
	case len(a.ref) > 0:
		return resourceOpAlive
	case a.uncertainStart:
		return resourceOpFind
	}
	return resourceOpSettle
}

// resourceStatuses are those an attempt can have before it is released.
var resourceStatuses = [...]string{ResourceRequested, ResourceStarting, ResourceRunning, ResourceUnknown,
	ResourceExited, ResourceGone, ResourceStartFailed, ResourceStopping}

// registerResourceGauge reports the attempts not released, by driver and
// public status, zeros included for the drivers this client has. A driver it
// does not have counts as well: nobody else may be there to count it. A
// service without resources is not asked, though its client may still find
// that the store holds some. Those that no loop will release are counted again,
// apart, so that an alert can be set on them.
func (c *Client) registerResourceGauge() {
	m := otel.Meter(otelScope)
	held, _ := m.Int64ObservableGauge("loom.resource.held", metric.WithDescription("resource attempts not released, by driver and status"))
	loopless, _ := m.Int64ObservableGauge("loom.resource.loopless", metric.WithDescription("held resource attempts that no loop will release, by driver: their loop has ended, or this build has none of that aggregate"))
	_, _ = m.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		if !c.usesResources() {
			return nil
		}
		ctx, leave, err := c.enter(ctx, "metrics")
		if err != nil {
			return nil
		}
		defer leave()
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		counts, err := c.heldResourceCounts(ctx)
		if err != nil {
			return nil // as the other gauges: a partial observation
		}
		for driver := range c.resourceDrivers {
			for _, status := range resourceStatuses {
				o.ObserveInt64(held, counts[[2]string{driver, status}], metric.WithAttributes(append(resourceLabels(driver, "", status), c.tel.service)...))
			}
		}
		for of, n := range counts {
			if c.resourceDrivers[of[0]] == nil {
				o.ObserveInt64(held, n, metric.WithAttributes(append(resourceLabels(of[0], "", of[1]), c.tel.service)...))
			}
		}
		without, err := c.looplessCounts(ctx)
		if err != nil {
			return nil
		}
		for driver := range c.resourceDrivers {
			without[driver] += 0 // zeros included
		}
		for driver, n := range without {
			o.ObserveInt64(loopless, int64(n), metric.WithAttributes(append(resourceLabels(driver, "", ""), c.tel.service)...))
		}
		return nil
	}, held, loopless)
}

func (c *Client) heldResourceCounts(ctx context.Context) (map[[2]string]int64, error) {
	rows, err := c.db.Query(ctx, `SELECT driver, status, desired, count(*) FROM loom_resources
		WHERE installation=$1 AND service=$2 AND status<>'released' GROUP BY driver, status, desired`, c.resourceInstallation(), c.reg.Service)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := map[[2]string]int64{}
	for rows.Next() {
		var a resourceAttempt
		var n int64
		if err := rows.Scan(&a.driver, &a.status, &a.desired, &n); err != nil {
			return nil, err
		}
		counts[[2]string{a.driver, a.record(false, false).Status}] += n
	}
	return counts, rows.Err()
}
