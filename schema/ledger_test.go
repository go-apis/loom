package schema

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

// TestLedgerSchema checks ledgers that no parser read: a schema may come from
// JSON, or be built in Go.
func TestLedgerSchema(t *testing.T) {
	build := func() *Schema {
		s := &Schema{Service: "books", Ledgers: []*Ledger{{
			Name:     "Payouts",
			Unit:     &LedgerUnit{Name: CurrencyUnit, Scale: 2},
			Accounts: []*LedgerAccount{{Name: "org", ID: "uuid"}, {Name: "fees"}},
			Transfers: []*LedgerTransfer{
				{Name: "Pay", From: "org", To: "fees", Timeout: "7d", Fields: &Payload{Type: "object", Properties: map[string]*Payload{"ref": {Type: "string"}}, Required: []string{"ref"}}},
				{Name: "Fee", From: "org", To: "fees", Instant: true},
			},
		}}}
		s.Sort()
		return s
	}
	if err := build().Validate(); err != nil {
		t.Fatal(err)
	}

	t.Run("sorting twice", func(t *testing.T) {
		s := build()
		first, _ := json.Marshal(s)
		s.Sort()
		if again, _ := json.Marshal(s); string(again) != string(first) {
			t.Fatalf("sorted again it is\n%s\nand not\n%s", again, first)
		}
	})

	t.Run("a field is null in the events, whatever the command asks", func(t *testing.T) {
		l := build().Ledgers[0]
		for _, e := range l.Events() {
			if f := e.Payload.Properties["ref"]; f == nil || !f.Nullable || slices.Contains(e.Payload.Required, "ref") {
				t.Errorf("%s has ref as %+v", e.Name, f)
			}
			if !slices.Contains(e.Payload.Required, "counts_from") {
				t.Errorf("%s may leave out counts_from", e.Name)
			}
		}
		if f := l.Transfers[1].Fields.Properties["ref"]; f.Nullable {
			t.Error("the declaration itself was changed")
		}
	})

	for name, tc := range map[string]struct {
		change func(*Schema)
		want   string
	}{
		"no unit":            {func(s *Schema) { s.Ledgers[0].Unit = nil }, "declares no unit"},
		"a negative scale":   {func(s *Schema) { s.Ledgers[0].Unit.Scale = -1 }, "scale is 0 to 8 decimals, not -1"},
		"a negative minimum": {func(s *Schema) { n := int64(-1); s.Ledgers[0].Accounts[0].Min = &n }, "min is a whole number, 0 or more"},
		"an unknown account": {func(s *Schema) { s.Ledgers[0].Transfers[0].From = "nobody" }, "takes from nobody"},
		"pii inside a list": {func(s *Schema) {
			s.Ledgers[0].Transfers[1].Fields.Properties["ref"] = &Payload{Type: "array", Items: &Payload{Type: "string", PII: true}}
		}, "is @pii"},
		"a map": {func(s *Schema) {
			s.Ledgers[0].Transfers[1].Fields.Properties["ref"] = &Payload{Type: "object"}
		}, "field ref is map, which does not compare exactly"},
		"a type that is no enum": {func(s *Schema) {
			s.Types = []*NamedType{{Name: "Place", Payload: &Payload{Type: "object"}}}
			s.Ledgers[0].Transfers[1].Fields.Properties["ref"] = &Payload{Ref: "Place"}
		}, "field ref is Place, which is no declared enum"},
		"a schema that was not sorted":  {func(s *Schema) { s.Events = nil }, "call Schema.Sort"},
		"an event that was changed":     {func(s *Schema) { delete(s.Events[0].Payload.Properties, "at") }, "clashes with event"},
		"an event with its own version": {func(s *Schema) { s.Events[0].Version = 2 }, "clashes with event"},
		"an aggregate that lists one": {func(s *Schema) {
			s.Aggregates = []*Aggregate{{Name: "Order", State: &Payload{Type: "object"}, Events: []string{"PayoutsSettled"}}}
		}, "aggregate Order declares PayoutsSettled"},
	} {
		t.Run(name, func(t *testing.T) {
			s := build()
			tc.change(s)
			if err := s.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}
