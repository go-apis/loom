package schema

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestLedgerTotals checks totals that no parser read.
func TestLedgerTotals(t *testing.T) {
	build := func() *Schema {
		s := &Schema{Service: "books", Ledgers: []*Ledger{{
			Name:     "Payouts",
			Unit:     &LedgerUnit{Name: "point"},
			Accounts: []*LedgerAccount{{Name: "org", ID: "uuid"}, {Name: "payee", ID: "uuid"}},
			Transfers: []*LedgerTransfer{
				{Name: "Pay", From: "org", To: "payee"}, {Name: "Bonus", From: "org", To: "payee", Instant: true}, {Name: "Back", From: "payee", To: "org"},
			},
			Totals: []*LedgerTotal{
				{Name: "got", On: "payee", Zone: "UTC", Step: TotalSettled, Transfers: []string{"Pay", "Bonus"}},
				{Name: "earned", On: "payee", Zone: "America/New_York", Step: TotalPending, Transfers: []string{"Pay"}},
			},
		}}}
		s.Sort()
		return s
	}
	s := build()
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	if text, _ := json.Marshal(s.Ledgers[0].Totals); string(text) != `[{"name":"earned","on":"payee","zone":"America/New_York","step":"pending","transfers":["Pay"]},`+
		`{"name":"got","on":"payee","zone":"UTC","step":"settled","transfers":["Bonus","Pay"]}]` {
		t.Errorf("sorted, the totals are %s", text)
	}
	for name, tc := range map[string]struct {
		change func(*Ledger, *LedgerTotal)
		want   string
	}{
		"twice":                 {func(l *Ledger, d *LedgerTotal) { l.Totals[1].Name = d.Name }, "total earned is declared twice"},
		"an unknown account":    {func(_ *Ledger, d *LedgerTotal) { d.On = "nobody" }, "is on nobody"},
		"an unknown transfer":   {func(_ *Ledger, d *LedgerTotal) { d.Transfers = []string{"Tip"} }, "counts Tip, which is no transfer"},
		"an unknown zone":       {func(_ *Ledger, d *LedgerTotal) { d.Zone = "Mars/Base" }, `"Mars/Base" is no time zone`},
		"another way":           {func(_ *Ledger, d *LedgerTotal) { d.Transfers = []string{"Back"} }, "transfer Back pays into org"},
		"no transfers":          {func(_ *Ledger, d *LedgerTotal) { d.Transfers = nil }, "names no transfer"},
		"a step that is no sum": {func(_ *Ledger, d *LedgerTotal) { d.Step = "failed" }, `is pending or settled, not "failed"`},
		"no step":               {func(_ *Ledger, d *LedgerTotal) { d.Step = "" }, `is pending or settled, not ""`},
		"a transfer twice":      {func(_ *Ledger, d *LedgerTotal) { d.Transfers = []string{"Pay", "Pay"} }, "names transfer Pay twice"},
		"no name":               {func(_ *Ledger, d *LedgerTotal) { d.Name = "" }, "must match [a-z][a-z0-9_]*"},
	} {
		t.Run(name, func(t *testing.T) {
			s := build()
			tc.change(s.Ledgers[0], s.Ledgers[0].Totals[0])
			if err := s.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}
