package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-apis/loom/adopt"
	"github.com/go-apis/loom/depgraph"
)

// booksFixture is a service with the two ledgers of the spec, a policy that
// posts a transfer, and a process and a projection that read its steps.
const booksFixture = "../../internal/e2e/books"

func TestLedgerSchema(t *testing.T) {
	t.Run("generate, then check", func(t *testing.T) {
		dir := t.TempDir()
		for _, name := range []string{"loom.yml", "schema/books.loom", "schema/ledgers.loom"} {
			raw, err := os.ReadFile(filepath.Join(booksFixture, name))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, name), raw, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		var out bytes.Buffer
		if err := runGenerate([]string{"--dir", dir}, &out); err != nil {
			t.Fatalf("%v\n%s", err, &out)
		}
		for _, name := range []string{"payouts_ledger_gen.go", "credits_ledger_gen.go"} {
			if !strings.Contains(out.String(), "loomgen/"+name) {
				t.Errorf("generate does not say that it wrote %s:\n%s", name, &out)
			}
		}
		if err := runGenerate([]string{"--dir", dir, "--check"}, &out); err != nil {
			t.Fatalf("what was generated is stale at once: %v\n%s", err, &out)
		}
	})

	t.Run("the fixture is up to date", func(t *testing.T) {
		var out bytes.Buffer
		if err := runGenerate([]string{"--dir", booksFixture, "--check"}, &out); err != nil {
			t.Fatalf("%v\n%s", err, &out)
		}
	})

	t.Run("the graph", func(t *testing.T) {
		var g depgraph.Graph
		if err := json.Unmarshal([]byte(graphOutput(t, "--format", "json", booksFixture)), &g); err != nil {
			t.Fatal(err)
		}
		if len(g.Cycles) != 0 {
			t.Errorf("cycles %v", g.Cycles)
		}
		kinds := map[string]string{}
		for _, n := range g.Nodes {
			kinds[n.ID] = n.Kind
		}
		for _, e := range []depgraph.Edge{
			{From: "policy books.payApproved on books.PaymentApproved", Kind: "dispatches", To: "command books.Payouts.PostPay"},
			{From: "command books.Payouts.PostPay", Kind: "takes from", To: "account books.Payouts.org"},
			{From: "command books.Payouts.PostPay", Kind: "pays into", To: "account books.Payouts.payee"},
			{From: "command books.Payouts.PostPay", Kind: "emits", To: "event books.PayoutsPending"},
			{From: "command books.Payouts.PostFee", Kind: "emits", To: "event books.PayoutsSettled"},
			{From: "command books.Payouts.SettlePayouts", Kind: "emits", To: "event books.PayoutsSettled"},
			{From: "command books.Payouts.FailPayouts", Kind: "emits", To: "event books.PayoutsFailed"},
			{From: "command books.Payouts.ReturnPayouts", Kind: "emits", To: "event books.PayoutsReturned"},
			{From: "event books.PayoutsSettled", Kind: "folds into", To: "ledger books.Payouts"},
			{From: "event books.PayoutsSettled", Kind: "triggers", To: "process books.closePayment on books.PayoutsSettled"},
			{From: "event books.PayoutsPending", Kind: "feeds", To: "projection books.movements"},
			{From: "command books.Credits.PostUnlock", Kind: "takes from", To: "account books.Credits.customer"},
			{From: "command books.Wages.PostSalary", Kind: "counts in", To: "total books.Wages.earned"},
			{From: "command books.Wages.PostLend", Kind: "counts in", To: "total books.Wages.paid"},
		} {
			if !slices.Contains(g.Edges, e) {
				t.Errorf("the graph is missing %+v", e)
			}
		}
		for _, e := range g.Edges {
			for _, id := range []string{e.From, e.To} {
				if kinds[id] == "" {
					t.Errorf("%+v: no node %q", e, id)
				}
			}
		}
		// what a transfer reaches, in every format
		for _, format := range []string{"human", "json", "mermaid"} {
			out := graphOutput(t, "--format", format, "--impact", "books.PaymentApproved", booksFixture)
			for _, want := range []string{"account books.Payouts.payee", "ledger books.Payouts", "projection books.movements"} {
				if format != "mermaid" && !strings.Contains(out, want) || !strings.Contains(out, want[strings.LastIndex(want, ".")+1:]) {
					t.Errorf("%s: the impact of an approved payment is missing %q:\n%s", format, want, out)
				}
			}
			if strings.Contains(out, "Credits") {
				t.Errorf("%s: the other ledger is not reached:\n%s", format, out)
			}
		}
	})

	t.Run("adopt", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "wallet.loom"), []byte("service shop\nrecord Wallet {\n  state { balance: int }\n}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		for root, want := range map[string]int{dir: 1, booksFixture: 0} {
			var out bytes.Buffer
			if err := runAdopt([]string{"--json", "--root", root}, &out); err != nil {
				t.Fatal(err)
			}
			var found []adopt.Finding
			if err := json.Unmarshal(out.Bytes(), &found); err != nil {
				t.Fatal(err)
			}
			if len(found) != want {
				t.Fatalf("%s: found %+v, want %d", root, found, want)
			}
			if want == 1 && (found[0].Rule != "hand-kept-balance" || !strings.Contains(found[0].Feature, "ledger")) {
				t.Fatalf("found %+v", found)
			}
		}
	})

	t.Run("the skill", func(t *testing.T) {
		dir := t.TempDir()
		t.Chdir(dir)
		var out bytes.Buffer
		if err := runSkill(nil, &out); err != nil {
			t.Fatal(err)
		}
		var text string
		if err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			raw, err := os.ReadFile(path)
			text += string(raw)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"ledger Payouts {", "unit currency", "account org(id: uuid)", "transfer Pay", "loomgen.PostPay{", "`hand-kept-balance`"} {
			if !strings.Contains(text, want) {
				t.Errorf("the skill does not show %q", want)
			}
		}
	})
}
