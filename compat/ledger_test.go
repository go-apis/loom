package compat

import (
	"slices"
	"testing"

	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

func TestLedgerSchema(t *testing.T) {
	const head = "service books\nledger Payouts {\n"
	const base = "unit currency { scale: 2 }\naccount org(id: uuid) { min: 5 }\naccount fees\naccount bank\ntransfer Fee { from org, to fees }\n}"
	parse := func(body string) []*schema.Schema {
		t.Helper()
		s, err := sdl.Parse(head + body)
		if err != nil {
			t.Fatal(err)
		}
		return []*schema.Schema{s}
	}
	for _, tc := range []struct {
		name, next, path, rule string
		breaking               bool
	}{
		{"another unit", "unit credit { scale: 2 }\naccount org(id: uuid) { min: 5 }\naccount fees\naccount bank\ntransfer Fee { from org, to fees }\n}", "unit", "unit_changed", true},
		{"another scale", "unit currency { scale: 3 }\naccount org(id: uuid) { min: 5 }\naccount fees\naccount bank\ntransfer Fee { from org, to fees }\n}", "scale", "scale_changed", true},
		{"an account less", "unit currency { scale: 2 }\naccount org(id: uuid) { min: 5 }\naccount fees\ntransfer Fee { from org, to fees }\n}", "bank", "account_removed", true},
		{"an account more", "unit currency { scale: 2 }\naccount org(id: uuid) { min: 5 }\naccount fees\naccount bank\naccount tax\ntransfer Fee { from org, to fees }\n}", "tax", "account_added", false},
		{"an account that has ids now", "unit currency { scale: 2 }\naccount org(id: uuid) { min: 5 }\naccount fees\naccount bank(id: uuid)\ntransfer Fee { from org, to fees }\n}", "bank", "account_id_changed", true},
		{"a higher minimum", "unit currency { scale: 2 }\naccount org(id: uuid) { min: 6 }\naccount fees\naccount bank\ntransfer Fee { from org, to fees }\n}", "org", "minimum_raised", true},
		{"no minimum", "unit currency { scale: 2 }\naccount org(id: uuid)\naccount fees\naccount bank\ntransfer Fee { from org, to fees }\n}", "org", "minimum_lowered", false},
		{"other accounts", "unit currency { scale: 2 }\naccount org(id: uuid) { min: 5 }\naccount fees\naccount bank\ntransfer Fee { from org, to bank }\n}", "Fee", "transfer_accounts_changed", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := Compare(parse(base), parse(tc.next))
			if err != nil {
				t.Fatal(err)
			}
			if r.Breaking != tc.breaking || !slices.ContainsFunc(r.Changes, func(c Change) bool {
				return c.Declaration == "ledger books.Payouts" && c.Path == tc.path && c.Rule == tc.rule && (c.Severity == Breaking) == tc.breaking
			}) {
				t.Fatalf("got %+v, want %s of %s", r, tc.rule, tc.path)
			}
		})
	}
	t.Run("a transfer less", func(t *testing.T) {
		r, err := Compare(parse(base), parse("unit currency { scale: 2 }\naccount org(id: uuid) { min: 5 }\naccount fees\naccount bank\n}"))
		if err != nil {
			t.Fatal(err)
		}
		if !r.Breaking || !slices.ContainsFunc(r.Changes, func(c Change) bool {
			return c.Declaration == "command books.Payouts.PostFee" && c.Rule == "declaration_removed"
		}) {
			t.Fatalf("got %+v", r)
		}
	})
	t.Run("the same", func(t *testing.T) {
		r, err := Compare(parse(base), parse(base))
		if err != nil || len(r.Changes) != 0 {
			t.Fatalf("got %+v, %v", r, err)
		}
	})
}

func TestLedgerTotals(t *testing.T) {
	parse := func(totals string) []*schema.Schema {
		t.Helper()
		s, err := sdl.Parse("service books\nledger Payouts {\nunit credit\naccount org(id: uuid)\naccount fees\naccount bank\n" +
			"transfer Fee { from org, to fees }\ntransfer Fine { from org, to fees }\ntransfer Out { from fees, to bank }\n" + totals + "\n}")
		if err != nil {
			t.Fatal(err)
		}
		return []*schema.Schema{s}
	}
	const base = `total got on fees by year("UTC") { pending Fee, Fine }`
	for name, tc := range map[string]struct {
		old, next, rule string
		breaking        bool
	}{
		"the same":        {base, `total got on fees by year("UTC") { pending Fine, Fee }`, "", false},
		"a new one":       {"", base, "total_added", false},
		"one less":        {base, "", "total_removed", true},
		"another zone":    {base, `total got on fees by year("Etc/UTC") { pending Fee, Fine }`, "total_changed", true},
		"another step":    {base, `total got on fees by year("UTC") { settled Fee, Fine }`, "total_changed", true},
		"another account": {base, `total got on bank by year("UTC") { pending Out }`, "total_changed", true},
		"a transfer less": {base, `total got on fees by year("UTC") { pending Fee }`, "total_changed", true},
	} {
		r, err := Compare(parse(tc.old), parse(tc.next))
		if err != nil {
			t.Fatal(err)
		}
		if r.Breaking != tc.breaking || tc.rule == "" && len(r.Changes) != 0 || tc.rule != "" && !slices.ContainsFunc(r.Changes, func(c Change) bool {
			return c.Declaration == "ledger books.Payouts" && c.Path == "got" && c.Rule == tc.rule
		}) {
			t.Errorf("%s: got %+v, want %q", name, r, tc.rule)
		}
	}
}
