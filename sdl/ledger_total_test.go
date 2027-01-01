package sdl_test

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

// specTotal is the ledger Payouts of section 2 of the spec, with the total that section 9
// adds to it, word for word.
func specTotal(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../specs/loom-ledger.md")
	if err != nil {
		t.Fatal(err)
	}
	_, section, ok := strings.Cut(string(raw), "\n## 9. Yearly totals\n")
	_, block, open := strings.Cut(section, "```\nledger Payouts {\n  …\n")
	block, _, closed := strings.Cut(block, "\n```\n")
	payouts, credits, two := strings.Cut(specLedgers(t), "\n}\n")
	if !ok || !open || !closed || !two || !strings.Contains(block, "total ") {
		t.Fatal("section 9 of the spec no longer adds a total to Payouts")
	}
	return payouts + "\n" + block + "\n" + credits
}

func TestLedgerTotals(t *testing.T) {
	t.Run("the total of the spec", func(t *testing.T) {
		s, err := sdl.Parse("service books\n" + specTotal(t))
		if err != nil {
			t.Fatal(err)
		}
		want := []*schema.LedgerTotal{{Name: "earnings", On: "payee", Zone: "America/New_York", Step: "pending", Transfers: []string{"Pay"}}}
		if got := s.Ledgers[1].Totals; !reflect.DeepEqual(got, want) {
			t.Fatalf("the totals are\n%s\nwant\n%s", asJSON(t, got), asJSON(t, want))
		}
		if len(s.Ledgers[0].Totals) != 0 {
			t.Errorf("Credits has %s", asJSON(t, s.Ledgers[0].Totals))
		}
		if text := s.Ledgers[1].Format(); !strings.Contains(text, "\n"+`  total earnings on payee by year("America/New_York") { pending Pay }`+"\n") {
			t.Errorf("it is formatted as\n%s", text)
		}
	})

	const head = "service books\nledger Payouts {\n  unit currency { scale: 2 }\n\n  account org(id: uuid)\n  account payee(id: uuid)\n\n" +
		"  transfer Bonus {\n    from org, to payee\n    instant\n  }\n  transfer Pay {\n    from org, to payee\n  }\n"
	const formatted = `
  /// What a payee got,
  /// for the form.
  total got on payee by year("Europe/Berlin") { settled Bonus, Pay }
  total earnings on payee by year("America/New_York") { pending Pay }
}
`
	t.Run("format, artifact and parse again", func(t *testing.T) {
		first, err := sdl.Parse(head + "total got on payee by year ( \"Europe/Berlin\" ) {settled Pay\n Bonus,}\n" + strings.Replace(formatted, "{ settled Bonus, Pay }", "{ settled Pay }", 1))
		if err == nil || !strings.Contains(err.Error(), "total got is declared twice") {
			t.Fatalf("got %v, %v", first, err)
		}
		// the order of declaration does not matter, nor do commas and lines
		for name, src := range map[string]string{
			"as formatted": head + formatted,
			"another way": head + "  total earnings on payee by year(\"America/New_York\") {\n pending\n Pay }\n" +
				"/// What a payee got,\n/// for the form.\ntotal got on payee by year ( \"Europe/Berlin\" ) {settled Pay\n Bonus,}\n}\n",
		} {
			s, err := sdl.Parse(src)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			text := s.Ledgers[0].Format()
			want := `
  total earnings on payee by year("America/New_York") { pending Pay }
  /// What a payee got, for the form.
  total got on payee by year("Europe/Berlin") { settled Bonus, Pay }
}
`
			if _, totals, _ := strings.Cut(text, "from org, to payee\n  }\n"); totals != want {
				t.Fatalf("%s: Format writes\n%s\nwant it to end with\n%s", name, text, want)
			}
			again, err := sdl.Parse("service books\n" + text)
			if err != nil {
				t.Fatalf("%s: what Format writes does not parse: %v", name, err)
			}
			if !reflect.DeepEqual(s.Ledgers, again.Ledgers) {
				t.Errorf("%s: read back it is\n%s\nand not\n%s", name, asJSON(t, again.Ledgers), asJSON(t, s.Ledgers))
			}
			var back schema.Schema
			if err := json.Unmarshal([]byte(asJSON(t, s)), &back); err != nil {
				t.Fatal(err)
			}
			if err := back.Validate(); err != nil {
				t.Errorf("%s: the artifact that was read back: %v", name, err)
			}
			s.Ledgers[0].Totals[1].Doc = "" // which no artifact has
			if !reflect.DeepEqual(s.Ledgers[0].Totals, back.Ledgers[0].Totals) {
				t.Errorf("%s: the artifact has %s", name, asJSON(t, back.Ledgers[0].Totals))
			}
		}
	})

	t.Run("a ledger without a total says nothing of one", func(t *testing.T) {
		s, err := sdl.Parse("service books\n" + specLedgers(t))
		if err != nil {
			t.Fatal(err)
		}
		if text := asJSON(t, s) + s.Ledgers[0].Format() + s.Ledgers[1].Format(); strings.Contains(text, "total") {
			t.Fatal(text)
		}
	})

	const accounts = "unit currency { scale: 2 }\naccount org(id: uuid)\naccount payee(id: uuid)\naccount fees\n" +
		"transfer Pay { from org, to payee }\ntransfer Fee { from org, to fees  instant }\n" // lines 2 to 7
	const good = `total earnings on payee by year("America/New_York") { pending Pay }`
	for _, tc := range []struct {
		name, body string
		line       int
		want       string
	}{
		// what section 9 of the spec lists
		{"declared twice", good + "\n" + good, 9, "total earnings is declared twice"},
		{"an unknown account", "total earnings\n on nobody\n by year(\"America/New_York\") { pending Pay }", 9, "total earnings is on nobody, which is no account of the ledger"},
		{"an unknown transfer", "total earnings on payee by year(\"America/New_York\") {\n pending Pay,\n Tip }", 10, "total earnings counts Tip, which is no transfer of the ledger"},
		{"an unknown zone", "total earnings on payee by\n year(\"America/Nowhere\") { pending Pay }", 9, `"America/Nowhere" is no time zone of the IANA list`},
		{"a transfer to another account", "total earnings on payee by year(\"America/New_York\") {\n pending Pay,\n Fee }", 10, "transfer Fee pays into fees"},
		{"a transfer out of the account", "transfer Back { from payee, to org }\ntotal earnings on payee by year(\"America/New_York\") {\n pending Back }", 10, "transfer Back pays into org"},
		{"no transfers", "\ntotal earnings on payee by year(\"America/New_York\") { }", 9, "total earnings names no transfer"},
		{"a step and no transfers", "\ntotal earnings on payee by year(\"America/New_York\") { pending }", 9, "total earnings names no transfer"},

		// what else cannot be read
		{"no zone", "total earnings on payee\n by year { pending Pay }", 9, "year takes its time zone"},
		{"an empty zone", "total earnings on payee\n by year(\"\") { pending Pay }", 9, `"" is no time zone`},
		{"the zone of the machine", "total earnings on payee\n by year(\"Local\") { pending Pay }", 9, `"Local" is no time zone`},
		{"a zone without quotes", "total earnings on payee\n by year(UTC) { pending Pay }", 9, "in quotes"},
		{"another period", "total earnings on payee\n by month(\"UTC\") { pending Pay }", 9, `expected "year"`},
		{"no step", "total earnings on payee by year(\"UTC\") {\n Pay }", 9, `the step that counts comes first, pending or settled, not "Pay"`},
		{"another step", "total earnings on payee by year(\"UTC\") {\n returned Pay }", 9, `not "returned"`},
		{"two steps", "total earnings on payee by year(\"UTC\") { pending Pay,\n settled Pay }", 9, "one step counts for all its transfers"},
		{"a transfer twice", "total earnings on payee by year(\"UTC\") { pending Pay,\n Pay }", 9, "names transfer Pay twice"},
		{"a name in capitals", "total Earnings on payee by year(\"UTC\") { pending Pay }", 8, "must match [a-z][a-z0-9_]*"},
		{"no account", "total earnings by year(\"UTC\") { pending Pay }", 8, `expected "on"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sdl.ParseFiles([]sdl.File{
				{Path: "service.loom", Src: "service books"},
				{Path: "money/payouts.loom", Src: "ledger Payouts {\n" + accounts + tc.body + "\n}"},
			})
			refusedAt(t, err, "money/payouts.loom", tc.line, tc.want)
		})
	}
}
