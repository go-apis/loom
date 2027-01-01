package sdl_test

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

// specLedgers is the schema that section 2 of the spec shows, word for word.
func specLedgers(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../specs/loom-ledger.md")
	if err != nil {
		t.Fatal(err)
	}
	_, section, ok := strings.Cut(string(raw), "\n## 2. Schema\n\n```\n")
	block, _, closed := strings.Cut(section, "\n```\n")
	if !ok || !closed {
		t.Fatal("section 2 of the spec no longer opens with its schema")
	}
	return block
}

func TestLedgerSchema(t *testing.T) {
	t.Run("the schema of the spec", func(t *testing.T) {
		s, err := sdl.Parse("service books\n" + specLedgers(t))
		if err != nil {
			t.Fatal(err)
		}
		zero := int64(0)
		want := []*schema.Ledger{
			{
				Name:     "Credits",
				Unit:     &schema.LedgerUnit{Name: "credit"},
				Accounts: []*schema.LedgerAccount{{Name: "customer", ID: "uuid", Min: &zero}, {Name: "sales"}},
				Transfers: []*schema.LedgerTransfer{
					{Name: "Purchase", From: "sales", To: "customer", Instant: true},
					{Name: "Unlock", From: "customer", To: "sales", Instant: true},
				},
			},
			{
				Name:     "Payouts",
				Unit:     &schema.LedgerUnit{Name: "currency", Scale: 8},
				Accounts: []*schema.LedgerAccount{{Name: "fees"}, {Name: "org", ID: "uuid"}, {Name: "payee", ID: "uuid"}, {Name: "provider", ID: "uuid"}},
				Transfers: []*schema.LedgerTransfer{
					{Name: "Fee", From: "org", To: "fees", Instant: true},
					{Name: "Pay", From: "org", To: "payee", Fields: &schema.Payload{
						Type:       "object",
						Properties: map[string]*schema.Payload{"payment_id": {Type: "string", Format: "uuid"}},
						Required:   []string{"payment_id"},
					}},
					{Name: "PayOut", From: "payee", To: "provider"},
				},
			},
		}
		if !reflect.DeepEqual(s.Ledgers, want) {
			t.Fatalf("the ledgers are\n%s\nwant\n%s", asJSON(t, s.Ledgers), asJSON(t, want))
		}
		var events []string
		for _, e := range s.Events {
			events = append(events, e.Name)
		}
		if got := strings.Join(events, " "); got != "CreditsFailed CreditsPending CreditsReturned CreditsSettled PayoutsFailed PayoutsPending PayoutsReturned PayoutsSettled" {
			t.Fatalf("the events are %s", got)
		}
	})

	t.Run("format and parse again", func(t *testing.T) {
		for name, src := range map[string]string{"the spec": specLedgers(t), "everything": everyLedgerForm} {
			first, err := sdl.Parse("service books\n" + src)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			var text strings.Builder
			for _, l := range first.Ledgers {
				text.WriteString("\n" + l.Format())
			}
			again, err := sdl.Parse("service books\nenum Method { ach wire }\n" + text.String())
			if err != nil {
				t.Fatalf("%s: what Format writes does not parse: %v\n%s", name, err, text.String())
			}
			if !reflect.DeepEqual(first.Ledgers, again.Ledgers) {
				t.Errorf("%s: formatted as\n%s\nit is\n%s\nand not\n%s", name, text.String(), asJSON(t, again.Ledgers), asJSON(t, first.Ledgers))
			}
			for i, l := range again.Ledgers {
				if l.Format() != first.Ledgers[i].Format() {
					t.Errorf("%s: ledger %s is formatted in another way the second time", name, l.Name)
				}
			}
		}
	})

	t.Run("the examples in the docs", func(t *testing.T) {
		for _, file := range []string{"../README.md", "../skill/files/SKILL.md", "../docs/features.md"} {
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			_, rest, ok := strings.Cut(string(raw), "\nledger ")
			body, _, closed := strings.Cut(rest, "\n}\n")
			if !ok || !closed {
				t.Fatalf("%s shows no ledger", file)
			}
			if _, err := sdl.Parse("service books\nledger " + body + "\n}\n"); err != nil {
				t.Errorf("%s: %v", file, err)
			}
		}
	})

	t.Run("the canonical form", func(t *testing.T) {
		s, err := sdl.Parse("service books\n" + everyLedgerForm)
		if err != nil {
			t.Fatal(err)
		}
		if got := s.Ledgers[0].Format(); got != everyLedgerFormatted {
			t.Fatalf("Format writes\n%s\nwant\n%s", got, everyLedgerFormatted)
		}
	})

	t.Run("the JSON artifact", func(t *testing.T) {
		s, err := sdl.Parse("service books\n" + specLedgers(t) + "\npolicy bill {\n  on PayoutsSettled -> PostFee\n}\n")
		if err != nil {
			t.Fatal(err)
		}
		text := asJSON(t, s)
		var back schema.Schema
		if err := json.Unmarshal([]byte(text), &back); err != nil {
			t.Fatal(err)
		}
		if err := back.Validate(); err != nil {
			t.Fatalf("the schema that was read back: %v", err)
		}
		if !reflect.DeepEqual(s, &back) {
			t.Fatalf("read back it is\n%s\nand not\n%s", asJSON(t, &back), text)
		}
		for _, want := range []string{`"scale": 8`, `"min": 0`, `"instant": true`, `"id": "uuid"`} {
			if !strings.Contains(text, want) {
				t.Errorf("the artifact is missing %s\n%s", want, text)
			}
		}
	})

	t.Run("a schema without a ledger says nothing of one", func(t *testing.T) {
		s, err := sdl.Parse("service books\naggregate Order {\n  state { status: string }\n}")
		if err != nil {
			t.Fatal(err)
		}
		if text := asJSON(t, s); strings.Contains(text, "ledger") || len(s.Events) != 0 {
			t.Fatal(text)
		}
	})

	const accounts = "unit currency { scale: 2 }\naccount org(id: uuid)\naccount fees\n" // lines 2 to 4
	for _, tc := range []struct {
		name, body string
		line       int
		want       string
	}{
		// what section 2 of the spec lists
		{"pii in fields", accounts + "transfer Fee { from org, to fees\n  fields {\n    ref: string\n    name: string @pii\n  }\n}", 8, "field name is @pii"},
		{"secret in fields", accounts + "transfer Fee { from org, to fees\n  fields { token: string @secret } }", 6, "field token is @secret"},
		{"an account declared twice", accounts + "account org", 5, "account org is declared twice"},
		{"a transfer declared twice", accounts + "transfer Fee { from org, to fees }\ntransfer Fee { from fees, to org }", 6, "transfer Fee is declared twice"},
		{"an unknown account to take from", accounts + "transfer Fee {\n  from nobody\n  to fees }", 6, "takes from nobody, which is no account of the ledger"},
		{"an unknown account to pay into", accounts + "transfer Fee {\n  from org\n  to nobody }", 7, "pays into nobody, which is no account of the ledger"},
		{"the same account without an id", accounts + "transfer Fee {\n  from fees\n  to fees }", 7, "from and to are both fees"},
		{"a timeout on instant", accounts + "transfer Fee {\n  from org, to fees\n  instant\n  timeout: 3d }", 8, "timeout on an instant transfer"},

		// what two calls could not be compared by
		{"free JSON in fields", accounts + "transfer Fee { from org, to fees\n  fields {\n    ref: string\n    more: any\n  }\n}", 8, "field more is any, which does not compare exactly"},
		{"a map in fields", accounts + "transfer Fee { from org, to fees\n  fields {\n    more: map } }", 7, "field more is map"},
		{"an object in fields", accounts + "transfer Fee { from org, to fees\n  fields {\n    more: { city: string } } }", 7, "field more is object"},
		{"a file in fields", accounts + "transfer Fee { from org, to fees\n  fields {\n    more: file } }", 7, "field more is file"},
		{"bytes in fields", accounts + "transfer Fee { from org, to fees\n  fields {\n    more: bytes? } }", 7, "field more is bytes?"},
		{"bytes by their format", accounts + "transfer Fee { from org, to fees\n  fields {\n    more: string(byte) } }", 7, "field more is bytes"},
		{"a number with a fraction in fields", accounts + "transfer Fee { from org, to fees\n  fields {\n    more: float! } }", 7, "field more is float"},
		{"a list of such numbers", accounts + "transfer Fee { from org, to fees\n  fields {\n    more: [float] } }", 7, "field more is [float]"},
		{"a list of maps", accounts + "transfer Fee { from org, to fees\n  fields {\n    more: [map] } }", 7, "field more is [map]"},
		{"a list of lists", accounts + "transfer Fee { from org, to fees\n  fields {\n    more: [[string]] } }", 7, "field more is [[string]]"},
		{"a type of the product's own", accounts + "transfer Fee { from org, to fees\n  fields {\n    more: Address } }", 7, "field more is Address, which is no declared enum"},
		{"a list of such a type", accounts + "transfer Fee { from org, to fees\n  fields {\n    more: [Address]? } }", 7, "field more is [Address]?, which is no declared enum"},
		{"a type that nobody declares", accounts + "transfer Fee { from org, to fees\n  fields {\n    more: Nothing } }", 7, "field more is Nothing, which is no declared enum"},

		// what cannot be read, or would not generate
		{"no unit", "account org(id: uuid)", 1, "declares no unit"},
		{"two units", "unit credit\nunit point", 3, "unit is declared twice"},
		{"a scale above 8", "unit currency { scale: 9 }", 2, "scale is 0 to 8 decimals, not 9"},
		{"a scale that is no number", "unit currency { scale: two }", 2, `scale is 0 to 8 decimals, not "two"`},
		{"an unknown option of a unit", "unit currency { digits: 2 }", 2, `unknown "digits"`},
		{"an unknown option of an account", "unit credit\naccount org {\n max: 3 }", 4, `unknown "max"`},
		{"an option twice", "unit credit\naccount org { min: 0,\n min: 1 }", 4, "min is given twice"},
		{"a minimum that does not fit", "unit credit\naccount org { min: 9223372036854775808 }", 3, "min is a whole number"},
		{"a minimum with decimals", "unit credit\naccount org { min: 0.5 }", 3, `expected identifier, got "."`},
		{"an id that is no uuid", "unit credit\naccount org(id: string)", 3, "id of an account is a uuid"},
		{"a key that is not id", "unit credit\naccount org(org_id: uuid)", 3, `expected "id"`},
		{"an account in capitals", "unit credit\naccount Org", 3, "must match [a-z][a-z0-9_]*"},
		{"a transfer in lower case", accounts + "transfer fee { from org, to fees }", 5, "must match [A-Z][A-Za-z0-9]*"},
		{"no account to take from", accounts + "transfer Fee { to fees }", 5, "says no account to take from"},
		{"no account to pay into", accounts + "transfer Fee { from org }", 5, "says no account to pay into"},
		{"from twice", accounts + "transfer Fee { from org\n from fees, to fees }", 6, "from is given twice"},
		{"a timeout that is no duration", accounts + "transfer Fee { from org, to fees\n timeout: 0s }", 6, "timeout wants a positive duration"},
		{"an unknown word in a transfer", accounts + "transfer Fee { from org, to fees\n later }", 6, `unexpected "later"`},
		{"a directive on a field", accounts + "transfer Fee { from org, to fees\n fields { ref: string @allow(kind: staff) } }", 6, "field ref takes no @allow"},
		{"a field twice", accounts + "transfer Fee { from org, to fees\n fields { ref: string\n ref: int } }", 7, "field ref is declared twice"},
		{"a field with the name of its own account", accounts + "transfer Fee { from org, to fees\n fields { org: string } }", 6, "field org"},
		{"a field with a name of the step", accounts + "transfer Fee { from org, to fees\n fields { ref: string\n amount: int } }", 7, "field amount"},
		{"a field of two types", accounts + "transfer Fee { from org, to fees fields { ref: string } }\ntransfer Back { from fees, to org\n fields { ref: int } }", 7, "field ref"},
		{"an account with the name of an event", accounts + "account pending", 5, "PayoutsPending"},
		{"two accounts of one Go name", accounts + "account org_\n", 5, "PayoutsOrg"},
		{"an account with a name of the command", accounts + "account amount(id: uuid)\ntransfer Fee { from org\n to amount }", 7, "account amount"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sdl.ParseFiles([]sdl.File{
				{Path: "service.loom", Src: "service books\ntype Address { city: string }"},
				{Path: "money/payouts.loom", Src: "ledger Payouts {\n" + tc.body + "\n}"},
			})
			refusedAt(t, err, "money/payouts.loom", tc.line, tc.want)
		})
	}

	// what clashes with the rest of the schema
	const ledger = "ledger Payouts {\nunit credit\naccount org(id: uuid)\naccount fees\ntransfer Fee { from org, to fees }\n}"
	for _, tc := range []struct {
		name, other string
		line        int
		want        string
	}{
		{"a ledger declared twice", "ledger Payouts {\nunit credit\n}", 1, "ledger Payouts is declared twice"},
		{"an aggregate of the ledger's name", "aggregate Payouts { state { a: string } }", 1, "aggregate Payouts"},
		{"a record of the ledger's name", "record Payouts { state { a: string } }", 1, "record Payouts"},
		{"an event of its name", "event PayoutsPending { a: string }", 1, "PayoutsPending"},
		{"a consumed event of its name", "consume bank.PayoutsPending { a: string }", 1, "PayoutsPending"},
		{"an event with its name as an alias", "event Sent @alias(PayoutsPending) { a: string }", 1, "PayoutsPending"},
		{"an upcast of its event", "upcast PayoutsPending @from(1)", 1, "PayoutsPending"},
		{"a command of its name", "aggregate Order { state { a: string }\ncommand SettlePayouts -> Done\nevent Done {} }", 1, "SettlePayouts"},
		{"a type of an account's name", "type PayoutsOrg { a: string }", 3, "PayoutsOrg"},
		{"an enum of an account's name", "enum PayoutsFees { a }", 4, "PayoutsFees"},
		{"an entity of a command's name", "entity PostFee { a: string }", 5, "PostFee"},
		{"another ledger's transfer", "ledger Bills {\nunit credit\naccount org(id: uuid)\naccount fees\ntransfer Fee { from org, to fees }\n}", 5, "PostFee"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// the later of two ledgers is the one that is refused
			file := "money/payouts.loom"
			_, err := sdl.ParseFiles([]sdl.File{
				{Path: "service.loom", Src: "service books\n" + tc.other},
				{Path: file, Src: ledger},
			})
			refusedAt(t, err, file, tc.line, tc.want)
		})
	}

	t.Run("names of its own that clash", func(t *testing.T) {
		_, err := sdl.ParseFiles([]sdl.File{{Path: "post.loom", Src: "service books\nledger Post {\nunit credit\naccount pay\naccount sales\ntransfer Pay { from pay, to sales }\n}"}})
		refusedAt(t, err, "post.loom", 6, "PostPay")
	})

	for name, src := range map[string]string{
		"an aggregate that emits a step":   "aggregate Order { state { a: string }\ncommand Place -> PayoutsPending }",
		"a record that emits a step":       "record Order { state { a: string }\ncommand Place -> PayoutsSettled }",
		"an undeclared type in the fields": "ledger Bills {\nunit credit\naccount a\naccount b\ntransfer Move { from a, to b fields { x: Nothing } }\n}",
	} {
		t.Run(name, func(t *testing.T) {
			if s, err := sdl.Parse("service books\n" + ledger + "\n" + src); err == nil {
				t.Fatalf("accepted: %s", asJSON(t, s))
			}
		})
	}
}

func refusedAt(t *testing.T, err error, file string, line int, want string) {
	t.Helper()
	pos := fmt.Sprintf("%s:%d: ", file, line)
	if err == nil || !strings.HasPrefix(err.Error(), pos) || !strings.Contains(err.Error(), want) {
		t.Fatalf("got %v, want %s with %q", err, pos, want)
	}
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

const everyLedgerForm = `
enum Method { ach wire }
/// What we owe,
/// and to whom.
///
/// Read it with care.
ledger Everything {
  transfer Move { timeout: 7d to org, from org
    /// How it goes.
    fields {
      /// The bank's way.
      method: Method! days: [int] tags: [string?]? sent: timestamp? ways: [Method]
      ok: bool! code: string(iban) id_of: uuid }
  }
  /// Money that is ours.
  transfer Take { instant, from org, to house_fees }
  account house_fees { min: 9223372036854775807 }
  /// Who pays.
  account org ( id : uuid ) {min:0}
  unit currency
}`

const everyLedgerFormatted = `/// What we owe, and to whom.
///
/// Read it with care.
ledger Everything {
  unit currency

  account house_fees { min: 9223372036854775807 }
  /// Who pays.
  account org(id: uuid) { min: 0 }

  transfer Move {
    from org, to org
    timeout: 7d
    fields {
      code: string(iban)
      days: [int]
      id_of: uuid
      /// The bank's way.
      method: Method!
      ok: bool!
      sent: timestamp?
      tags: [string?]?
      ways: [Method]
    }
  }
  /// Money that is ours.
  transfer Take {
    from org, to house_fees
    instant
  }
}
`
