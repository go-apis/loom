package loom_test

import (
	"slices"
	"testing"

	"github.com/go-apis/loom"
	billing "github.com/go-apis/loom/internal/e2e/billing/loomgen"
)

// These assignments require aliases, not new named slice types. Existing
// implementations must still satisfy regenerated handler interfaces.
var (
	_ func(...loom.DomainEvent) ([]loom.DomainEvent, error) = loom.Emit
	_ func() ([]loom.DomainEvent, error)                    = loom.NoChange
	_ func(...loom.Command) ([]loom.Command, error)         = loom.Issue
)

func TestHandlerResults(t *testing.T) {
	if events, err := loom.NoChange(); events != nil || err != nil {
		t.Fatalf("NoChange: %v, %v", events, err)
	}
	if events, err := loom.Emit(); events != nil || err != nil {
		t.Fatalf("Emit(): %v, %v", events, err)
	}
	if cmds, err := loom.Issue(); cmds != nil || err != nil {
		t.Fatalf("Issue(): %v, %v", cmds, err)
	}
	raised, paid := &billing.InvoiceRaised{}, &billing.InvoicePaid{}
	events, err := loom.Emit(raised, paid, raised)
	if err != nil || !slices.Equal(events, loom.Events{raised, paid, raised}) {
		t.Fatalf("Emit: %v, %v", events, err)
	}
	raise, pay := &billing.RaiseInvoice{}, &billing.MarkInvoicePaid{}
	cmds, err := loom.Issue(raise, pay, raise)
	if err != nil || !slices.Equal(cmds, loom.Commands{raise, pay, raise}) {
		t.Fatalf("Issue: %v, %v", cmds, err)
	}
}

// Make each slice escape as it would when returned to the runtime. Reuse
// the payloads to measure only the cost of constructing the result.
var (
	resultEvents   loom.Events
	resultCommands loom.Commands
)

func BenchmarkHandlerResults(b *testing.B) {
	raised, paid := &billing.InvoiceRaised{}, &billing.InvoicePaid{}
	raise, pay := &billing.RaiseInvoice{}, &billing.MarkInvoicePaid{}
	b.Run("event/literal", func(b *testing.B) {
		for b.Loop() {
			resultEvents = []loom.DomainEvent{raised}
		}
	})
	b.Run("event/Emit", func(b *testing.B) {
		for b.Loop() {
			resultEvents, _ = loom.Emit(raised)
		}
	})
	b.Run("events/literal", func(b *testing.B) {
		for b.Loop() {
			resultEvents = []loom.DomainEvent{raised, paid}
		}
	})
	b.Run("events/Emit", func(b *testing.B) {
		for b.Loop() {
			resultEvents, _ = loom.Emit(raised, paid)
		}
	})
	b.Run("commands/literal", func(b *testing.B) {
		for b.Loop() {
			resultCommands = []loom.Command{raise, pay}
		}
	})
	b.Run("commands/Issue", func(b *testing.B) {
		for b.Loop() {
			resultCommands, _ = loom.Issue(raise, pay)
		}
	})
	b.Run("NoChange", func(b *testing.B) {
		for b.Loop() {
			resultEvents, _ = loom.NoChange()
		}
	})
}
