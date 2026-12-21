package loom

import (
	"context"
	"fmt"
	"testing"

	sqlitedialect "github.com/go-apis/loom/internal/sqlite"
)

func TestMemoryBusSteadyPublishAllocs(t *testing.T) {
	bus := NewMemoryBus()
	ctx := t.Context()
	env := &Envelope{Type: "InvoicePaid"}
	if err := bus.Subscribe(ctx, "billing", func(context.Context, *Envelope) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if got := testing.AllocsPerRun(100, func() {
		if err := bus.Publish(ctx, env); err != nil {
			t.Fatal(err)
		}
	}); got != 0 {
		t.Errorf("stable subscription: %g allocations per publish, want 0", got)
	}
}

func TestSQLiteRepeatedTranslationAllocs(t *testing.T) {
	const stmt = `SELECT id FROM loom_events WHERE service=$1 FOR UPDATE`
	if got := testing.AllocsPerRun(100, func() {
		if sql := sqlitedialect.Translate(stmt); sql != `SELECT id FROM loom_events WHERE service=?1` {
			t.Fatalf("unexpected translation %q", sql)
		}
	}); got != 0 {
		t.Errorf("repeated SQL: %g allocations per translation, want 0", got)
	}
}

func TestWideDocumentSelectionAllocs(t *testing.T) {
	fields := make([]string, 151)
	for i := range fields {
		fields[i] = fmt.Sprintf("f%03d", i)
	}
	for _, sqlite := range []bool{false, true} {
		q := Query{Namespace: "ns", Fields: fields}
		// Leave room for fmt and driver-independent query assembly, but not
		// one or more temporary strings per selected field.
		if got := testing.AllocsPerRun(50, func() {
			if _, _, err := docsListSQLForStore("loom_entities", "entity_type", "Summary", "bench", q, sqlite); err != nil {
				t.Fatal(err)
			}
		}); got >= 100 {
			t.Errorf("sqlite=%t: %g allocations for wide selection, want < 100", sqlite, got)
		}
	}
}
