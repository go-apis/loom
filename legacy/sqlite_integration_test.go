package legacy

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom"
)

// wireBus is a loom.Bus that sends every envelope through a Codec's wire
// form, as pubsub does, and redelivers until the handler acks — so it also
// exercises at-least-once delivery.
type wireBus struct {
	codec *Codec
	mu    sync.Mutex
	subs  []func(context.Context, *loom.Envelope) error
}

func (b *wireBus) Subscribe(_ context.Context, _ string, h func(context.Context, *loom.Envelope) error) error {
	b.mu.Lock()
	b.subs = append(b.subs, h)
	b.mu.Unlock()
	return nil
}

func (b *wireBus) Publish(ctx context.Context, env *loom.Envelope) error {
	data, err := b.codec.Marshal(env)
	if err != nil {
		return err
	}
	return b.deliver(ctx, data)
}

// deliver hands raw wire bytes to every subscriber, as a broker would.
func (b *wireBus) deliver(ctx context.Context, data []byte) error {
	b.mu.Lock()
	subs := append([]func(context.Context, *loom.Envelope) error(nil), b.subs...)
	b.mu.Unlock()
	for _, h := range subs {
		for {
			env, err := b.codec.Unmarshal(data)
			if err != nil {
				return err
			}
			if err := h(ctx, env); err == nil {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Millisecond): // redelivery
			}
		}
	}
	return nil
}

type rawPayload map[string]any

func TestSQLiteForeignConsumerDedupsRepeatedLegacyDelivery(t *testing.T) {
	codec, es := verified(t)
	var mu sync.Mutex
	reacted := map[int64]int{}
	var seen []*loom.Event
	reg := &loom.Registry{Service: "consumer"}
	var names []string
	for _, et := range mapping.Types {
		svc := "orders"
		if et.Name == "InvoiceOpened" || et.Name == "InvoicePaid" {
			svc = "billing"
		}
		names = append(names, et.Name)
		reg.Events = append(reg.Events, &loom.EventDef{Name: et.Name, Service: svc, SchemaVersion: 1, New: func() any { return &rawPayload{} }})
	}
	reg.Processes = []*loom.ReactorDef{{Name: "mirror", Events: names, From: loom.FromOrigin,
		React: func(_ context.Context, evt *loom.Event) ([]loom.Command, error) {
			mu.Lock()
			defer mu.Unlock()
			reacted[evt.GlobalSeq]++
			seen = append(seen, evt)
			return nil, nil
		}}}
	bus := &wireBus{codec: codec}
	cli, err := loom.New(loom.Config{SQLitePath: filepath.Join(t.TempDir(), "legacy.db"), Registry: reg, Bus: bus, Generation: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { // it writes until then, also into the folder that the test removes
		if err := cli.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cli.Start(ctx, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	// Full replay, then a retried replay of the whole manifest, then a
	// broker redelivering one legacy message in its original bytes.
	if err := codec.Publish(ctx, bus, 1); err != nil {
		t.Fatal(err)
	}
	if err := codec.Publish(ctx, bus, 1); err != nil {
		t.Fatal(err)
	}
	if err := bus.deliver(ctx, es[2].Message); err != nil {
		t.Fatal(err)
	}
	// unknown legacy input never reaches the consumer
	unknown := edit(t, es, 5, func(m map[string]any) { m["version"] = 3 })
	if err := bus.deliver(ctx, unknown[5].Message); err == nil {
		t.Fatal("unknown legacy message delivered")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(reacted) != len(es) {
		t.Fatalf("reacted to %d distinct events, want %d: %v", len(reacted), len(es), reacted)
	}
	for seq, n := range reacted {
		if n != 1 {
			t.Fatalf("global_seq %d reacted %d times", seq, n)
		}
	}
	for i, evt := range seen {
		if evt.GlobalSeq != -int64(i+1) {
			t.Fatalf("reaction %d had global_seq %d: order not preserved", i, evt.GlobalSeq)
		}
	}
	p := *(seen[0].Data.(*rawPayload))
	if b, _ := json.Marshal(p); string(b) != `{"customer":"REDACTED","qty":2,"sku":"SKU-1"}` {
		t.Fatalf("payload %s", b)
	}
	if seen[0].Meta.Actor != "user:00000000-0000-4000-8000-0000000000a1" || seen[0].Service != "orders" {
		t.Fatalf("event %+v", seen[0])
	}
}
