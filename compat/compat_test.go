package compat_test

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"

	"github.com/go-apis/loom/compat"
	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

func fixture(t *testing.T, path string) *schema.Schema {
	t.Helper()
	s, err := sdl.ParseDir("testdata/" + path)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func parse(t *testing.T, src string) *schema.Schema {
	t.Helper()
	s, err := sdl.Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func compare(t *testing.T, old, next []*schema.Schema) compat.Report {
	t.Helper()
	r, err := compat.Compare(old, next)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRoadmapCompatSnapshots(t *testing.T) {
	old, next, shipping := fixture(t, "before/sales"), fixture(t, "after/sales"), fixture(t, "shipping")
	r := compare(t, []*schema.Schema{old, shipping}, []*schema.Schema{next, shipping})
	type finding struct {
		id, path, rule string
		severity       compat.Severity
		before, after  string
	}
	want := []finding{
		{"command sales.Order.Cancel", "", "declaration_removed", compat.Breaking, "", ""},
		{"command sales.Order.Place", "", "doc_changed", compat.Documentation, "", ""},
		{"command sales.Order.Place", "note", "null_disallowed", compat.Breaking, "", ""},
		{"command sales.Order.Place", "priority", "field_required", compat.Breaking, "", ""},
		{"enum sales.Priority", "", "enum_value_added", compat.Additive, "", "urgent"},
		{"enum sales.Priority", "", "enum_value_removed", compat.Breaking, "rush", ""},
		{"event sales.Cancelled", "", "declaration_removed", compat.Breaking, "", ""},
		{"event sales.Confirmed", "", "declaration_added", compat.Additive, "", ""},
		{"event sales.Placed", "memo", "optional_field_added", compat.Additive, "", "string"},
		{"event sales.Placed", "number", "type_changed", compat.Breaking, "integer", "string"},
		{"type sales.Details", "code", "required_field_added", compat.Breaking, "", "integer"},
		{"type sales.Line", "sku", "type_changed", compat.Breaking, "string", "string(uuid)"},
	}
	if !r.Breaking || len(r.Changes) != len(want) {
		t.Fatalf("unexpected report %+v", r)
	}
	for i, c := range r.Changes {
		got := finding{c.Declaration, c.Path, c.Rule, c.Severity, c.Before, c.After}
		if got != want[i] {
			t.Errorf("change %d = %+v, want %+v", i, got, want[i])
		}
		switch c.Declaration {
		case "event sales.Placed":
			expected := []string{"aggregate sales.Order", "entity shipping.Shipment", "projection shipping.shipments", "service shipping"}
			if !slices.Equal(c.Impact, expected) {
				t.Errorf("impact = %v, want %v", c.Impact, expected)
			}
		case "type sales.Line", "enum sales.Priority":
			for _, id := range []string{"command sales.Order.Place", "entity shipping.Shipment"} {
				if !slices.Contains(c.Impact, id) {
					t.Errorf("%s missing %s in %v", c.Declaration, id, c.Impact)
				}
			}
		case "command sales.Order.Cancel":
			if !slices.Contains(c.Impact, "event sales.Cancelled") {
				t.Errorf("lost baseline impact %v", c.Impact)
			}
		}
	}
	reordered := compare(t, []*schema.Schema{shipping, old}, []*schema.Schema{shipping, next})
	for _, format := range []string{"human", "json"} {
		var a, b bytes.Buffer
		if err := r.Write(&a, format); err != nil {
			t.Fatal(err)
		}
		if err := reordered.Write(&b, format); err != nil {
			t.Fatal(err)
		}
		if a.String() != b.String() {
			t.Errorf("%s output depends on service order", format)
		}
		if format == "json" && !json.Valid(a.Bytes()) {
			t.Fatal("invalid JSON report")
		}
	}
}

func TestRoadmapCompatBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, old, next string
		level           compat.Severity
		path, rule      string
	}{
		{"docs only", "event E {\n/// Name.\nx: string }", "event E {\n/// Full name.\nx: string }", compat.Documentation, "x", "doc_changed"},
		{"empty block", "event E", "event E {}", "", "", ""},
		{"reorder", "enum Mode { a b } event E { x: Mode y: int! }", "enum Mode { b a } event E { y: int! x: Mode }", "", "", ""},
		{"optional object with required member", "type X { name: string! } event E", "type X { name: string! } event E { child: X }", compat.Additive, "child", "optional_field_added"},
		{"relax required", "event E { x: string! }", "event E { x: string }", compat.Additive, "x", "field_optional"},
		{"array nullability", "event E { x: [string]? }", "event E { x: [string?]? }", compat.Additive, "x[]", "nullable_allowed"},
		{"array item type", "event E { x: [int] }", "event E { x: [float] }", compat.Breaking, "x[]", "type_changed"},
		{"remove optional field", "event E { x: bool }", "event E", compat.Breaking, "x", "field_removed"},
		{"enum extension", "enum Mode { a }", "enum Mode { a b }", compat.Additive, "", "enum_value_added"},
		{"unpublish", "event E @publish", "event E", compat.Breaking, "", "event_unpublished"},
		{"retire", "event E", "event E @retired", compat.Breaking, "", "event_retired"},
		{"reactivate", "event E @retired", "event E", compat.Additive, "", "event_reactivated"},
		{"record command", "record Order { state { x: int } command Place -> E } event E", "record Order { state { x: int } } event E", compat.Breaking, "", "declaration_removed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := parse(t, "service demo\n"+tc.old), parse(t, "service demo\n"+tc.next)
			r := compare(t, []*schema.Schema{a}, []*schema.Schema{b})
			if r.Breaking != (tc.level == compat.Breaking) {
				t.Fatalf("breaking = %v", r.Breaking)
			}
			if tc.level == "" {
				if len(r.Changes) != 0 {
					t.Fatalf("unexpected changes %+v", r.Changes)
				}
				return
			}
			if len(r.Changes) != 1 {
				t.Fatalf("unexpected changes %+v", r.Changes)
			}
			c := r.Changes[0]
			if c.Path != tc.path || c.Rule != tc.rule || c.Severity != tc.level {
				t.Errorf("unexpected change %+v", c)
			}
		})
	}
}

func TestRoadmapCompatInvalidSnapshots(t *testing.T) {
	valid := []*schema.Schema{fixture(t, "shipping")}
	for _, invalid := range [][]*schema.Schema{nil, {nil}, {valid[0], valid[0]}} {
		if _, err := compat.Compare(invalid, valid); err == nil {
			t.Error("accepted invalid baseline")
		}
		if _, err := compat.Compare(valid, invalid); err == nil {
			t.Error("accepted invalid candidate")
		}
	}
}

func TestRoadmapCompatImpactUsesSeparateSnapshots(t *testing.T) {
	// Only the baseline has E -> react, and only the candidate has Send -> Delivered.
	// A traversal across merged edges would incorrectly connect E to Delivered.
	old := parse(t, `service dispatch
 event E @publish { id: uuid }
 record Shipment { state { label: string } command Send -> Sent }
 event Sent
 process react { on E -> Send }`)
	next := parse(t, `service dispatch
 record Shipment { state { label: string } command Send -> Delivered }
 event Delivered
 process react { on Delivered -> Send }`)
	r := compare(t, []*schema.Schema{old}, []*schema.Schema{next})
	for _, change := range r.Changes {
		if change.Declaration == "event dispatch.E" && change.Rule == "declaration_removed" {
			want := []string{"command dispatch.Shipment.Send", "event dispatch.Sent", "process dispatch.react on dispatch.E"}
			if !slices.Equal(change.Impact, want) {
				t.Fatalf("removed event impact = %v, want %v", change.Impact, want)
			}
			return
		}
	}
	t.Fatal("missing removed event finding")
}

func TestRoadmapCompatEmissions(t *testing.T) {
	const prefix = "service sales\nevent Placed\nrecord Order { state { x: int } command Place"
	with := []*schema.Schema{parse(t, prefix+" -> Placed }")}
	without := []*schema.Schema{parse(t, prefix+" }")}
	for _, tc := range []struct {
		old, next     []*schema.Schema
		rule          string
		level         compat.Severity
		before, after string
	}{
		{without, with, "emission_added", compat.Additive, "", "Placed"},
		{with, without, "emission_removed", compat.Breaking, "Placed", ""},
	} {
		t.Run(tc.rule, func(t *testing.T) {
			r := compare(t, tc.old, tc.next)
			if r.Breaking != (tc.level == compat.Breaking) || len(r.Changes) != 1 {
				t.Fatalf("unexpected report %+v", r)
			}
			c := r.Changes[0]
			if c.Declaration != "command sales.Order.Place" || c.Rule != tc.rule || c.Severity != tc.level ||
				c.Before != tc.before || c.After != tc.after || !slices.Equal(c.Impact, []string{"event sales.Placed"}) {
				t.Errorf("unexpected emission change %+v", c)
			}
		})
	}
}
