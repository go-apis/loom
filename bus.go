package loom

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
)

// Envelope is the wire form of a published integration event. Ordering key
// = aggregate identity, so per-aggregate order survives the bus.
// Service and GlobalSeq name the event: a consumer handles each name once.
type Envelope struct {
	Service       string   `json:"service"`
	Namespace     string   `json:"namespace"`
	AggregateType string   `json:"aggregate_type"`
	AggregateID   string   `json:"aggregate_id"`
	Version       int      `json:"version"`
	GlobalSeq     int64    `json:"global_seq"`
	Type          string   `json:"type"`
	SchemaVersion int      `json:"schema_version"`
	At            string   `json:"at"`
	Meta          Metadata `json:"meta"`
	// Trace carries W3C trace context (traceparent/tracestate) across the
	// bus, so a consumer's reaction joins the producing dispatch's trace.
	Trace map[string]string `json:"trace,omitempty"`
	Data  json.RawMessage   `json:"data"`
}

func (e *Envelope) OrderingKey() string {
	return e.Service + "/" + e.Namespace + "/" + e.AggregateType + "/" + e.AggregateID
}

// Bus is the integration-event transport. Implementations must deliver
// at-least-once and should respect ordering keys; consumers are dedup'd by
// the process runner, never by the bus.
type Bus interface {
	Publish(ctx context.Context, env *Envelope) error
	// Subscribe registers a durable consumer group for one service. The
	// handler's error triggers redelivery per the implementation's policy.
	// ctx is the subscription lifetime: cancellation stops new deliveries.
	Subscribe(ctx context.Context, group string, handler func(ctx context.Context, env *Envelope) error) error
}

// MemoryBus is the in-process transport for tests and single-binary setups:
// synchronous fan-out, one redelivery attempt burden on the caller (the
// process runner owns retries and parking). It is not a durable queue:
// Publish succeeds when no active subscribers exist, and later subscribers
// do not receive those past messages. Use a durable Bus across deployments.
type MemoryBus struct {
	mu   sync.RWMutex
	subs []*memorySubscription
}

func NewMemoryBus() *MemoryBus {
	return &MemoryBus{}
}

type memorySubscription struct {
	ctx     context.Context
	handler func(context.Context, *Envelope) error
}

func (b *MemoryBus) Publish(ctx context.Context, env *Envelope) error {
	b.mu.RLock()
	// Existing elements never change. Subscribe only appends and removal
	// builds a new slice, so handlers can run unlocked on this snapshot.
	subs := b.subs
	b.mu.RUnlock()
	for _, sub := range subs {
		if sub.ctx.Err() != nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := sub.handler(ctx, env); err != nil {
			return err
		}
	}
	return nil
}

func (b *MemoryBus) Subscribe(ctx context.Context, group string, handler func(ctx context.Context, env *Envelope) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sub := &memorySubscription{ctx: ctx, handler: handler}
	b.mu.Lock()
	b.subs = append(b.subs, sub)
	b.mu.Unlock()
	context.AfterFunc(ctx, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		for i, s := range b.subs {
			if s == sub {
				b.subs = slices.Concat(b.subs[:i], b.subs[i+1:])
				return
			}
		}
	})
	return nil
}
