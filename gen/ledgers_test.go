package gen_test

import (
	"bytes"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

const ledgerSchema = `
/// Money that we owe.
ledger Payouts {
  unit currency { scale: 2 }
  account org(id: uuid) { min: 0 }
  account payee(id: uuid)
  account fees
  transfer Pay { from org, to payee  timeout: 7d  fields { payment_id: uuid! method: Tier } }
  transfer Fee { from org, to fees  instant }
  transfer Move { from org, to org }
}

ledger Credits {
  unit credit
  account customer(id: uuid)
  account sales
  transfer Purchase { from sales, to customer  instant }
}
`

func TestLedgerSchema(t *testing.T) {
	render := func(t *testing.T, src string, split bool) map[string]string {
		t.Helper()
		s, err := sdl.ParseFiles([]sdl.File{{Path: "shop.loom", Src: src}})
		if err != nil {
			t.Fatal(err)
		}
		files, err := gen.Render(s, gen.Config{Dir: "/svc", Package: "shop", Module: "example.com/shop", SplitGenerated: split})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]string{}
		for path, raw := range files {
			rel, err := filepath.Rel("/svc", path)
			if err != nil {
				t.Fatal(err)
			}
			out[rel] = string(raw)
		}
		return out
	}

	t.Run("one file for each ledger", func(t *testing.T) {
		files := render(t, perFileSchema+ledgerSchema, false)
		has := func(file string, wants ...string) {
			t.Helper()
			text := strings.Join(strings.Fields(files[file]), " ") // gofmt aligns fields
			for _, want := range wants {
				if !strings.Contains(text, want) {
					t.Errorf("%s is missing %q:\n%s", file, want, files[file])
				}
			}
		}
		has("loomgen/payouts_ledger_gen.go",
			"type PayoutsOrg uuid.UUID", "type PayoutsPayee uuid.UUID", "type PayoutsFees struct{}",
			"type PostPay struct {", "Org PayoutsOrg `json:\"org\"`", "Payee PayoutsPayee `json:\"payee\"`",
			"Amount int64", "Unit string", "PaymentID uuid.UUID `json:\"payment_id\"`", "Method Tier", "func (c *PostPay) Validate() error {",
			"type PostFee struct {",
			"type PostMove struct {", "FromOrg PayoutsOrg `json:\"from_org\"`", "ToOrg PayoutsOrg `json:\"to_org\"`",
			"type SettlePayouts struct {", "type FailPayouts struct {", "type ReturnPayouts struct {", "ReturnID uuid.UUID",
			"type PayoutsPending struct {", "type PayoutsSettled struct {", "type PayoutsFailed struct {", "type PayoutsReturned struct {",
			"minOrg := int64(0)", "Timeout: 604800000000000, // 7d", `Doc: "Money that we owe."`,
		)
		has("loomgen/credits_ledger_gen.go", "type CreditsCustomer uuid.UUID", "type PostPurchase struct {", "type CreditsSettled struct {")
		if strings.Contains(files["loomgen/credits_ledger_gen.go"], "\tUnit string") || strings.Contains(files["loomgen/credits_ledger_gen.go"], "Payouts") {
			t.Errorf("a ledger of one fixed unit takes none, and has nothing of another:\n%s", files["loomgen/credits_ledger_gen.go"])
		}
	})

	// what a ledger adds is its own file, and one line that sorts the ledgers
	for name, split := range map[string]bool{"without a ledger, one file for each schema file": false, "without a ledger, split": true} {
		t.Run(name, func(t *testing.T) {
			without, with := render(t, perFileSchema, split), render(t, perFileSchema+ledgerSchema, split)
			sorts := "\tsort.Slice(r.Ledgers, func(i, j int) bool { return r.Ledgers[i].Name < r.Ledgers[j].Name })\n"
			if strings.Count(with["loomgen/loom_gen.go"], sorts) != 1 {
				t.Fatalf("loom_gen.go does not sort the ledgers:\n%s", with["loomgen/loom_gen.go"])
			}
			with["loomgen/loom_gen.go"] = strings.Replace(with["loomgen/loom_gen.go"], sorts, "", 1)
			for _, own := range []string{"loomgen/payouts_ledger_gen.go", "loomgen/credits_ledger_gen.go"} {
				if with[own] == "" {
					t.Fatalf("no %s among %v", own, slices.Sorted(maps.Keys(with)))
				}
				delete(with, own)
			}
			if !maps.Equal(with, without) {
				for file := range with {
					if with[file] != without[file] {
						t.Errorf("a ledger changes %s", file)
					}
				}
				t.Fatalf("files %v, want %v", slices.Sorted(maps.Keys(with)), slices.Sorted(maps.Keys(without)))
			}
		})
	}

	// The fixtures' files are from the generator as it was before ledgers.
	// Of billing, which has one now, that holds for the files of its other declarations.
	t.Run("the same bytes as before", func(t *testing.T) {
		for _, name := range []string{"billing", "clock", "orders", "solo"} {
			dir := filepath.Join("..", "internal", "e2e", name)
			s, err := sdl.ParseDir(filepath.Join(dir, "schema"))
			if err != nil {
				t.Fatal(err)
			}
			files, err := gen.Render(s, gen.Config{Dir: dir, Package: name, Module: "github.com/go-apis/loom/internal/e2e/" + name})
			if err != nil {
				t.Fatal(err)
			}
			compared := 0
			for path, raw := range files {
				if filepath.Base(filepath.Dir(path)) != "loomgen" {
					continue // a stub, which is the service's own once written
				}
				had, err := os.ReadFile(path)
				if err != nil || !bytes.Equal(raw, had) {
					t.Errorf("%s is not what is checked in (%v)", path, err)
				}
				compared++
			}
			if compared < 5 {
				t.Errorf("%s: only %d files compared", name, compared)
			}
		}
	})

	t.Run("the order of declaration", func(t *testing.T) {
		pay, fee := "  transfer Pay { from org, to fees }\n", "  transfer Fee { from org, to fees  instant }\n"
		org, fees := "  account org(id: uuid)\n", "  account fees\n"
		one := render(t, "service shop\nledger Payouts {\n  unit credit\n"+org+fees+pay+fee+"}\n", false)
		other := render(t, "service shop\nledger Payouts {\n"+fee+pay+fees+org+"  unit credit\n}\n", false)
		if !maps.Equal(one, other) {
			t.Fatal("another order of accounts and transfers generates other files")
		}
	})

	t.Run("two names that need one file", func(t *testing.T) {
		body := " {\n unit credit\n account a\n account b\n transfer "
		files := render(t, "service shop\nledger AbC"+body+"X { from a, to b }\n}\nledger AbCLedger"+body+"Y { from a, to b }\n}\naggregate AbCLedger2 { state { a: string } }", false)
		found := 0
		for path, text := range files {
			if strings.HasSuffix(path, "_gen.go") && strings.Contains(text, "loom.LedgerDef{") {
				found++
			}
		}
		if found != 2 {
			t.Fatalf("%d ledger files among %v", found, slices.Sorted(maps.Keys(files)))
		}
	})

	t.Run("a clash that only Go has", func(t *testing.T) {
		// the constant of the enum is PostFee, as is the command of the transfer
		s, err := sdl.Parse("service shop\nenum Post { fee }\nledger Payouts {\n unit credit\n account org\n account fees\n transfer Fee { from org, to fees }\n}")
		if err != nil {
			t.Fatal(err)
		}
		_, err = gen.Render(s, gen.Config{Dir: "/svc", Package: "shop", Module: "example.com/shop"})
		if err == nil || !strings.Contains(err.Error(), "ledger Payouts conflicts with a declaration") || !strings.Contains(err.Error(), "PostFee") {
			t.Fatalf("got %v", err)
		}
	})

	t.Run("it compiles", func(t *testing.T) {
		s, err := sdl.ParseFiles([]sdl.File{{Path: "shop.loom", Src: perFileSchema + ledgerSchema}})
		if err != nil {
			t.Fatal(err)
		}
		cfg := gen.Config{Dir: t.TempDir(), Package: "shop", Module: "example.com/shop", SplitGenerated: true}
		if _, err := gen.Generate(s, cfg); err != nil {
			t.Fatal(err)
		}
		vetGenerated(t, cfg.Dir, cfg.Module)
	})
}

// TestLedgerTotals: a total is in the definition of its ledger, and adds nothing else. The
// files of a ledger without one are as they were: those of the books fixture are checked in.
func TestLedgerTotals(t *testing.T) {
	const total = "  /// For the form.\n  total earned on payee by year(\"America/New_York\") { pending Pay }\n" +
		"  total got on payee by year(\"UTC\") { settled Pay }\n"
	const last = "  transfer Move { from org, to org }\n"
	render := func(src string) (*schema.Schema, map[string][]byte) {
		t.Helper()
		s, err := sdl.ParseFiles([]sdl.File{{Path: "shop.loom", Src: src}})
		if err != nil {
			t.Fatal(err)
		}
		files, err := gen.Render(s, gen.Config{Dir: "/svc", Package: "shop", Module: "example.com/shop"})
		if err != nil {
			t.Fatal(err)
		}
		return s, files
	}
	_, without := render(perFileSchema + ledgerSchema)
	s, with := render(perFileSchema + strings.Replace(ledgerSchema, last, last+total, 1))
	const file = "/svc/loomgen/payouts_ledger_gen.go"
	text := strings.Join(strings.Fields(string(with[file])), " ")
	for _, want := range []string{
		`Totals: []loom.LedgerTotalDef{ {Name: "earned", On: "payee", Zone: "America/New_York", Step: loom.TransferPending, Transfers: []string{"Pay"}, Doc: "For the form."},`,
		`{Name: "got", On: "payee", Zone: "UTC", Step: loom.TransferSettled, Transfers: []string{"Pay"}}, },`,
		`// total got on payee by year("UTC") { settled Pay }`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the ledger is missing %q:\n%s", want, with[file])
		}
	}
	if bytes.Contains(without[file], []byte("otal")) {
		t.Errorf("a ledger without a total says something of one:\n%s", without[file])
	}
	for path := range with {
		if path != file && !bytes.Equal(with[path], without[path]) {
			t.Errorf("a total changes %s", path)
		}
	}
	if len(with) != len(without) {
		t.Errorf("%d files with a total, and %d without", len(with), len(without))
	}
	dir := t.TempDir()
	if _, err := gen.Generate(s, gen.Config{Dir: dir, Package: "shop", Module: "example.com/shop"}); err != nil {
		t.Fatal(err)
	}
	vetGenerated(t, dir, "example.com/shop")
}

// TestLedgerGates: who may read an account and give a command is in the definition of the ledger,
// and the books fixture is what the generator writes now.
func TestLedgerGates(t *testing.T) {
	dir := filepath.Join("..", "internal", "e2e", "books")
	s, err := sdl.ParseDir(filepath.Join(dir, "schema"))
	if err != nil {
		t.Fatal(err)
	}
	files, err := gen.Render(s, gen.Config{Dir: dir, Package: "books", Module: "github.com/go-apis/loom/internal/e2e/books"})
	if err != nil {
		t.Fatal(err)
	}
	text := ""
	for _, name := range []string{"payouts", "credits", "stock", "wages"} {
		path := filepath.Join(dir, "loomgen", name+"_ledger_gen.go")
		had, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(files[path], had) {
			t.Errorf("%s is not what is checked in (%v)", path, err)
		}
		text += strings.Join(strings.Fields(string(had)), " ")
	}
	for _, want := range []string{
		`{Name: "org", HasID: true, ReadRoles: []string{"finance"}}`,
		`{Name: "customer", HasID: true, Min: &minCustomer, ReadAllow: []loom.Rule{`,
		`Settle: loom.LedgerStepDef{Command: "SettlePayouts", Event: "PayoutsSettled", New: func() loom.Command { return &SettlePayouts{} }, Roles: []string{"clerk", "finance"}}`,
		`Fail: loom.LedgerStepDef{Command: "FailPayouts", Event: "PayoutsFailed", New: func() loom.Command { return &FailPayouts{} }}`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the ledgers of the fixture are missing %q", want)
		}
	}
}
