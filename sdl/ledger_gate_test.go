package sdl_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

// TestLedgerGates: who outside may read an account, and who may give a command.
func TestLedgerGates(t *testing.T) {
	const gated = `
ledger Payouts {
  unit currency { scale: 2 }
  account org(id: uuid) @role(finance) { min: 0 }
  account payee(id: uuid) @allow(kind: "two words") @allow(id: caller.payee, plan: pro)
  account fees
  transfer Pay @role(clerk, finance) @allow(org: caller.org) { from org, to payee }
  transfer Fee { from org, to fees  instant }
  transfer Move @allow(from_org: caller.org, to_org: caller.org) { from org, to org }
  settle @role(clerk) @allow(kind: staff)
  return @role(finance)
}
`
	s, err := sdl.Parse("service books\n" + gated)
	if err != nil {
		t.Fatal(err)
	}
	l := s.Ledgers[0]
	if a := l.Accounts[1]; a.Name != "org" || !reflect.DeepEqual(a.ReadRoles, []string{"finance"}) || a.ReadAllow != nil || a.Min == nil {
		t.Errorf("org is %s", asJSON(t, a))
	}
	if a, want := l.Accounts[2], []*schema.Rule{{Caller: map[string]string{"kind": "two words"}}, {Caller: map[string]string{"plan": "pro"}, Own: map[string]string{"id": "payee"}}}; asJSON(t, a.ReadAllow) != asJSON(t, want) {
		t.Errorf("payee is %s", asJSON(t, a))
	}
	var open []string
	for _, c := range l.OpenCommands() {
		open = append(open, c.Name+" "+strings.Join(c.Roles, ","))
	}
	if got := strings.Join(open, "; "); got != "PostMove ; PostPay clerk,finance; SettlePayouts clerk; ReturnPayouts finance" {
		t.Errorf("open are %s", got)
	}
	for _, closed := range []string{"PostFee", "FailPayouts", "Nothing"} {
		if gate := l.Gate(closed); gate != nil {
			t.Errorf("%s is open to %+v", closed, gate)
		}
	}
	again, err := sdl.Parse("service books\n" + l.Format())
	if err != nil {
		t.Fatalf("what Format writes does not parse: %v\n%s", err, l.Format())
	}
	if !reflect.DeepEqual(s.Ledgers, again.Ledgers) || again.Ledgers[0].Format() != l.Format() {
		t.Errorf("formatted as\n%s\nit is\n%s", l.Format(), asJSON(t, again.Ledgers))
	}

	const head = "unit credit\naccount org(id: uuid)\naccount fees\n" // lines 2 to 4
	for _, tc := range []struct {
		name, body string
		line       int
		want       string
	}{
		{"another directive on an account", "unit credit\naccount org @publish", 3, "account org: unknown directive @publish (it takes @role and @allow)"},
		{"another directive on a transfer", head + "transfer Fee @plan { from org, to fees }", 5, "transfer Fee: unknown directive @plan"},
		{"a role without a name", "unit credit\naccount org @role()", 3, `")"`},
		{"@role twice", "unit credit\naccount org @role(a) @role(b)", 3, "@role is given twice"},
		{"a role twice", "unit credit\naccount org @role(a, a)", 3, "@role a is given twice"},
		{"an empty @allow", "unit credit\naccount org @allow()", 3, `")"`},
		{"an account without an id", "unit credit\naccount fees @allow(id: caller.org)", 3, "there is no id of an account to compare here"},
		{"a rule on what is not its id", "unit credit\naccount org(id: uuid) @allow(unit: caller.unit)", 3, "@allow compares unit, and a rule here compares id alone"},
		{"a rule on what the caller claims", head + "transfer Fee @allow(ref: caller.ref) { from org, to fees\nfields { ref: string } }", 5, "@allow compares ref, and a rule here compares org alone"},
		{"a rule on an account of the other direction", head + "transfer Move @allow(org: caller.org) { from org, to org }", 5, "compares from_org or to_org alone"},
		{"a step without who", head + "settle", 5, "settle says who outside may do it"},
		{"a step twice", head + "settle @role(a)\nsettle @role(b)", 6, "settle is given twice"},
		{"a rule on a step", head + "fail @allow(org: caller.org)", 5, "fail: @allow compares org, and there is no id"},
		{"another directive on a step", head + "return @publish", 5, "return: unknown directive @publish"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sdl.ParseFiles([]sdl.File{{Path: "service.loom", Src: "service books"}, {Path: "payouts.loom", Src: "ledger Payouts {\n" + tc.body + "\n}"}})
			refusedAt(t, err, "payouts.loom", tc.line, tc.want)
		})
	}

	// the gateway has one name for each read
	for name, tc := range map[string]struct {
		other string
		line  int
		want  string
	}{
		"an entity with the name of a balance":  {"entity PayoutsOrgBalance { a: string }", 3, "would call a read payoutsOrgBalance"},
		"a type with the name of a gateway's":   {"type LedgerBalance { a: string }", 1, "answers reads of a ledger as LedgerBalance"},
		"an entity with the name of a transfer": {"entity PayoutsTransfer { a: string }", 1, "would call a read payoutsTransfer"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := sdl.ParseFiles([]sdl.File{{Path: "service.loom", Src: "service books\n" + tc.other}, {Path: "payouts.loom", Src: "ledger Payouts {\n" + head + "}"}})
			refusedAt(t, err, "payouts.loom", tc.line, tc.want)
		})
	}
}
