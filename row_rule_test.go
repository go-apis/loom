package loom

import (
	"errors"
	"testing"

	"github.com/google/uuid"
)

// TestWhereMatch: what conditions mean on one document, and that a caller
// without the value one compares with fails it either way round.
func TestWhereMatch(t *testing.T) {
	doc := map[string]any{"namespace": "east", "id": "1", "s": "open", "n": float64(3), "none": nil, "tags": []any{"red", "blue"}, "empty": []any{}, "zero": float64(0)}
	held := Grants{Attrs: map[string]string{"me": "open", "no": ""},
		Lists: map[string]map[string][]string{"east": {"l": {"open"}, "none": {}}, "west": {"w": {"open"}}, "*": {"star": {"open"}}}}
	for _, c := range []struct {
		say  string
		cond Condition
		want bool
	}{
		{"literal", Condition{Field: "s", Values: []string{"open"}}, true},
		{"a number", Condition{Field: "n", Values: []string{"3"}}, true},
		{"in", Condition{Field: "s", Op: OpIn, Values: []string{"shut", "open"}}, true},
		{"not in", Condition{Field: "s", Op: OpIn, Not: true, Values: []string{"shut"}}, true},
		{"contains", Condition{Field: "tags", Op: OpContains, Values: []string{"blue"}}, true},
		{"part of an element", Condition{Field: "tags", Op: OpContains, Values: []string{"blu"}}, false},
		{"part of a string", Condition{Field: "s", Op: OpContains, Values: []string{"pe"}}, true},
		{"null is blank", Condition{Field: "none", Op: OpBlank}, true},
		{"an empty list is blank", Condition{Field: "empty", Op: OpBlank}, true},
		{"0 is not", Condition{Field: "zero", Op: OpBlank}, false},
		{"the caller's", Condition{Field: "s", Attr: "me"}, true},
		{"no attribute", Condition{Field: "s", Attr: "gone"}, false},
		{"not, no attribute", Condition{Field: "s", Op: OpIn, Not: true, Attr: "gone"}, false},
		{"not, an empty attribute", Condition{Field: "s", Op: OpContains, Not: true, Attr: "no"}, false},
		{"the caller's list", Condition{Field: "s", Op: OpIn, List: "l"}, true},
		{"an empty list", Condition{Field: "s", Op: OpIn, List: "none"}, false},
		{"another namespace's list", Condition{Field: "s", Op: OpIn, List: "w"}, false},
		{"not in another namespace's", Condition{Field: "s", Op: OpIn, Not: true, List: "w"}, false},
		{"a list for every namespace", Condition{Field: "s", Op: OpIn, List: "star"}, false},
	} {
		got, err := Where{held.Resolve([]Condition{c.cond})}.Match(doc)
		if err != nil || got != c.want {
			t.Errorf("%s: %v, %v", c.say, got, err)
		}
	}
	for text, want := range map[string]bool{"": true, uuid.Nil.String(): true, "0001-01-01T00:00:00Z": true,
		"0001-01-01T00:00:00+00:00": false, "0001-01-01T10:00:00+10:00": false, " ": false} {
		if got, err := (Where{{{Field: "v", Op: OpBlank}}}).Match(map[string]any{"v": text}); err != nil || got != want {
			t.Errorf("%q is blank: %v, %v", text, got, err)
		}
	}
	if ok, err := (Where{}).Match(doc); ok || err != nil {
		t.Errorf("no alternatives: %v, %v", ok, err)
	}
	if ok, err := (Where{{{Not: true, Related: &Related{Entity: "X", On: map[string]string{"a": "id"}}}}}).Match(doc); ok || err == nil {
		t.Errorf("a related row with nowhere to look: %v, %v", ok, err)
	}
}

// TestZeroInstant: the zero time of a time column is blank on whatever
// clock PostgreSQL writes it, and the same text in a string column is not.
func TestZeroInstant(t *testing.T) {
	m := rowMatcher{table: &TableDef{Columns: []TableColumn{{Name: "at", Type: "timestamptz"}, {Name: "s", Type: "text"}}}}
	for text, want := range map[string]bool{
		"0001-01-01T00:00:00+00:00":       true,
		"0001-01-01T10:04:52+10:04:52":    true,
		"0001-12-31T19:03:58-04:56:02 BC": true,
		"0001-01-01T00:00:00+10:00":       false,
		"2026-01-01T00:00:00+00:00":       false,
	} {
		if got := m.zeroInstant("at", text); got != want {
			t.Errorf("%s: %v", text, got)
		}
		if m.zeroInstant("s", text) {
			t.Errorf("%s is blank in a string", text)
		}
	}
}

type crateState struct {
	Serial  int64   `json:"serial"`
	Batches []int64 `json:"batches"`
}

func (*crateState) Fold(string, any) error { return nil }

// TestApprovalRowRuleIsExact: an answerer's rule on a whole number tells
// 2^53 from the next, which is the same float64.
func TestApprovalRowRuleIsExact(t *testing.T) {
	const n = 1<<53 + 1
	r := ApprovalRecord{Namespace: "east", ID: uuid.New()}
	for _, c := range []struct {
		cond Condition
		want bool
	}{
		{Condition{Field: "serial", Values: []string{"9007199254740993"}}, true},
		{Condition{Field: "serial", Values: []string{"9007199254740992"}}, false},
		{Condition{Field: "serial", Op: OpIn, Not: true, Values: []string{"9007199254740992"}}, true},
		{Condition{Field: "batches", Op: OpContains, Values: []string{"9007199254740993"}}, true},
		{Condition{Field: "batches", Op: OpContains, Values: []string{"9007199254740992"}}, false},
	} {
		def := &CommandDef{Name: "SealCrate", Allow: []Rule{{Where: []Condition{c.cond}}}}
		err := def.grants(r, &crateState{Serial: n, Batches: []int64{n}}, ApprovalAnswer{})
		if err != nil && !errors.Is(err, ErrNotYourApproval) || (err == nil) != c.want {
			t.Errorf("%+v: %v", c.cond, err)
		}
	}
}

// TestWhereMatchRoundedNumber: a document that brings a number already
// rounded to a float64 does not say which it was, so no comparison with it
// holds, whichever way round.
func TestWhereMatchRoundedNumber(t *testing.T) {
	doc := map[string]any{"n": float64(1 << 53), "list": []any{float64(1), float64(1 << 53)}}
	for _, c := range []Condition{
		{Field: "n", Values: []string{"9007199254740992"}},
		{Field: "n", Op: OpIn, Not: true, Values: []string{"9007199254740993"}},
		{Field: "list", Op: OpContains, Values: []string{"9007199254740992"}},
		{Field: "list", Op: OpContains, Not: true, Values: []string{"9007199254740993"}},
	} {
		if ok, err := (Where{{c}}).Match(doc); ok || err != nil {
			t.Errorf("%+v: %v, %v", c, ok, err)
		}
	}
}

// TestRuleContainsComparable: contains is refused for a list whose values
// are not compared exactly on both sides, as a float field is.
func TestRuleContainsComparable(t *testing.T) {
	c := &Client{}
	typ := newRowType(&struct {
		Ints   []int64     `json:"ints"`
		UUIDs  []uuid.UUID `json:"uuids"`
		Floats []float64   `json:"floats"`
		Lists  [][]string  `json:"lists"`
	}{})
	for field, ok := range map[string]bool{"ints": true, "uuids": true, "floats": false, "lists": false} {
		if err := c.checkCondition("Crate", typ, Condition{Field: field, Op: OpContains, Attr: "x"}); (err == nil) != ok {
			t.Errorf("contains on %s: %v", field, err)
		}
		if err := c.checkCondition("Crate", typ, Condition{Field: field, Op: OpBlank}); err != nil {
			t.Errorf("blank on %s: %v", field, err)
		}
	}
}
