package sdl

import (
	"reflect"
	"strings"
	"testing"

	"github.com/go-apis/loom/schema"
)

// TestRowRulesParse: every comparison an @allow can make with the stored
// row, on its own and through a scope declared after it is used.
func TestRowRulesParse(t *testing.T) {
	s, err := Parse(`service shop
aggregate Parcel @table
  @allow(kind in [agent, lead], use live, this.region in caller.regions, this.owner: caller.user,
    this.tags not contains any [lost, "on hold"], this.name contains caller.prefix,
    exists Grant(depot_id: this.depot_id, status: active), not exists Hold(parcel_id: this.id, reason not blank)) {
  state {
    region: string  owner: string  name: string  status: string  tags: [string]  depot_id: uuid  closed_at: timestamp?
    cents: int @allow(kind: lead) @allow(use live)
  }
}
scope live(this.closed_at blank, this.status not in [draft, "blank"])
entity Grant { depot_id: uuid status: string }
entity Hold { parcel_id: uuid reason: string }
`)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	live := []*schema.Condition{
		{Field: "closed_at", Op: schema.OpBlank},
		{Field: "status", Op: schema.OpIn, Not: true, Values: []string{"draft", "blank"}},
	}
	want := []*schema.Rule{{
		CallerIn: map[string][]string{"kind": {"agent", "lead"}},
		Where: append([]*schema.Condition{
			{Field: "region", Op: schema.OpIn, List: "regions"},
			{Field: "owner", Op: schema.OpEq, Attr: "user"},
			{Field: "tags", Op: schema.OpContains, Not: true, Values: []string{"lost", "on hold"}},
			{Field: "name", Op: schema.OpContains, Attr: "prefix"},
			{Related: &schema.Related{Entity: "Grant", On: map[string]string{"depot_id": "depot_id"},
				Where: []*schema.Condition{{Field: "status", Op: schema.OpEq, Values: []string{"active"}}}}},
			{Not: true, Related: &schema.Related{Entity: "Hold", On: map[string]string{"parcel_id": "id"},
				Where: []*schema.Condition{{Field: "reason", Op: schema.OpBlank, Not: true}}}},
		}, live...),
	}}
	if got := s.Aggregates[0].ReadAllow; !reflect.DeepEqual(got, want) {
		t.Errorf("rules = %+v", got)
	}
	if got := s.Aggregates[0].State.Properties["cents"].Allow; len(got) != 2 || !reflect.DeepEqual(got[1].Where, live) {
		t.Errorf("field rules = %+v", got)
	}
}

// TestRowRulesRefused: a rule that could not mean what it says does not
// validate, so it is never one that silently lets everybody or nobody in.
func TestRowRulesRefused(t *testing.T) {
	const state = ` { state { n: int  s: string  at: timestamp?  email: string @pii  tags: [string]  rates: [float] } }
entity Row { s: string }
aggregate Bare { state { s: string } }`
	for rule, wantErr := range map[string]string{
		`@allow(use nothing)`:                          "no scope nothing is declared",
		`@allow(this.gone: x)`:                         "not in the state",
		`@allow(this.email: x)`:                        "encrypted at rest",
		`@allow(this.n: many)`:                         "not a whole number",
		`@allow(this.n contains 1)`:                    "only a string, or a list of strings",
		`@allow(this.rates contains 1)`:                "only a string, or a list of strings",
		`@allow(this.s: blank)`:                        "is not a value",
		`@allow(this.s: null)`:                         "is not a value",
		`@allow(this.s: "")`:                           "compared as blank",
		`@allow(this.at: "2026-01-01")`:                "only blank or not",
		`@allow(this.s is x)`:                          "expected `:`, in, contains or blank",
		`@allow(exists Nope(s: this.s))`:               "no entity, record or @table aggregate",
		`@allow(exists Bare(s: this.s))`:               "only with @table",
		`@allow(kind: a, kind in [a, b])`:              "twice",
		"@allow(use a)\nscope a(use b)\nscope b(k: v)": "a scope is made of conditions",
	} {
		decl, scopes, _ := strings.Cut(rule, "\n")
		s, err := Parse("service s\n" + scopes + "\naggregate A " + decl + state)
		if err == nil {
			err = s.Validate()
		}
		if err == nil || !strings.Contains(err.Error(), wantErr) {
			t.Errorf("%s: err = %v, want one saying %q", rule, err, wantErr)
		}
	}
	if _, err := Parse("service s\nscope a(k: v)\nscope a(k: w)"); err == nil || !strings.Contains(err.Error(), "declared twice") {
		t.Errorf("a scope twice: %v", err)
	}
}
