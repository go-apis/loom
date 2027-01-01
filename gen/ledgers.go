package gen

import (
	"fmt"
	"go/ast"
	"maps"
	"path/filepath"
	"slices"
	"strings"

	"github.com/go-apis/loom/schema"
)

// --- one file per ledger ---

// ledgered is a ledger and the loomgen file it is rendered into.
type ledgered struct {
	file string
	l    *schema.Ledger
}

// ledgers lists the ledgers in schema order, each with its file: <snake
// name>_ledger_gen.go, numbered when two names snake the same way.
func (g *generator) ledgers() []ledgered {
	taken := map[string]bool{}
	var out []ledgered
	for _, l := range g.s.Ledgers {
		out = append(out, ledgered{file: uniqueStem(toSnake(l.Name)+"_ledger", taken) + "_gen.go", l: l})
	}
	return out
}

// ledgerFile renders one ledger: a type for each account, the command of each
// transfer, those of the later steps, the four events, and an init that adds
// its definition to the registry. A ledger needs no implementation.
func (g *generator) ledgerFile(l *schema.Ledger) string {
	var b strings.Builder
	b.WriteString(header)
	fmt.Fprintf(&b, "package %s\n\n", g.genPkg)
	b.WriteString(`import (
	"fmt"
	"time"

	"github.com/go-apis/loom"
	"github.com/google/uuid"
)

var (
	_ = fmt.Sprintf
	_ = time.Time{}
	_ = uuid.UUID{}
)

`)
	fmt.Fprintf(&b, "// The ledger %s, as the schema declares it:\n//\n", l.Name)
	for _, line := range strings.Split(strings.TrimSuffix(l.Format(), "\n"), "\n") {
		b.WriteString(strings.TrimRight("//\t"+line, "\t") + "\n")
	}
	b.WriteString("\n")

	for _, a := range l.Accounts {
		ledgerAccount(&b, l, a)
	}
	commands := l.Commands()
	for i, t := range l.Transfers {
		g.ledgerPost(&b, l, t, commands[i])
	}
	ledgerSteps(&b, l)
	for _, e := range g.s.Events {
		if g.s.LedgerOf(e.Name) == l {
			fmt.Fprintf(&b, "// %s\n", ledgerEventDoc(l, e.Name))
			g.eventDef(&b, e)
		}
	}
	g.ledgerRegistration(&b, l)
	return b.String()
}

func ledgerAccount(b *strings.Builder, l *schema.Ledger, a *schema.LedgerAccount) {
	name := l.AccountType(a)
	if a.ID == "" {
		fmt.Fprintf(b, "// %s is the account %s of ledger %s, one in each namespace.\ntype %s struct{}\n\n", name, a.Name, l.Name, name)
		fmt.Fprintf(b, "func (%s) LoomAccount() loom.LedgerAccount {\n\treturn loom.LedgerAccount{Ledger: %q, Name: %q}\n}\n\n", name, l.Name, a.Name)
		return
	}
	fmt.Fprintf(b, "// %s is an account %s of ledger %s, by its id: %s(id).\ntype %s uuid.UUID\n\n", name, a.Name, l.Name, name, name)
	fmt.Fprintf(b, "func (a %s) LoomAccount() loom.LedgerAccount {\n\treturn loom.LedgerAccount{Ledger: %q, Name: %q, ID: uuid.UUID(a)}\n}\n\n", name, l.Name, a.Name)
	// a type of its own has none of uuid.UUID's methods, and JSON would show
	// it as a list of bytes
	fmt.Fprintf(b, "func (a %[1]s) String() string { return uuid.UUID(a).String() }\n\nfunc (a %[1]s) MarshalText() ([]byte, error) { return uuid.UUID(a).MarshalText() }\n\nfunc (a *%[1]s) UnmarshalText(text []byte) error { return (*uuid.UUID)(a).UnmarshalText(text) }\n\n", name)
}

// unitDoc says what an amount counts.
func unitDoc(l *schema.Ledger) string {
	of := l.Unit.Name
	if l.Unit.PerTransfer() {
		of = "Unit"
	}
	if l.Unit.Scale == 0 {
		return "whole " + of + ", without decimals"
	}
	return fmt.Sprintf("the smallest part of %s, with %d decimals: 1%s is 1", of, l.Unit.Scale, strings.Repeat("0", l.Unit.Scale))
}

const ledgerAt = "\t// At is when it happened, if that is not now.\n\tAt time.Time `json:\"at,omitzero\"`\n"

func ledgerHead(b *strings.Builder, name, transferDoc string) {
	fmt.Fprintf(b, "type %s struct {\n\tNamespace string `json:\"namespace\"`\n\t// TransferID %s\n\tTransferID uuid.UUID `json:\"transfer_id\"`\n", name, transferDoc)
}

func ledgerTarget(b *strings.Builder, name string) {
	fmt.Fprintf(b, "func (*%[1]s) LoomCommand() string { return %[1]q }\n\nfunc (c %[1]s) CommandTarget() (string, uuid.UUID) { return c.Namespace, c.TransferID }\n\n", name)
}

func (g *generator) ledgerPost(b *strings.Builder, l *schema.Ledger, t *schema.LedgerTransfer, c *schema.Command) {
	how := "It waits as pending until " + l.SettleCommand() + " or " + l.FailCommand() + "."
	if t.Timeout != "" {
		how = fmt.Sprintf("It waits as pending until %s or %s, and fails after %s.", l.SettleCommand(), l.FailCommand(), t.Timeout)
	}
	if t.Instant {
		how = "It settles at once."
	}
	fmt.Fprintf(b, "// %s posts a transfer %s of ledger %s, from %s to %s.\n// %s\n", c.Name, t.Name, l.Name, t.From, t.To, how)
	ledgerHead(b, c.Name, "names the transfer. The same one again does nothing.")
	from, to := l.AccountFields(t)
	for _, f := range [][2]string{{from, t.From}, {to, t.To}} {
		if f[0] != "" {
			fmt.Fprintf(b, "\t%s %s `json:%q`\n", schema.LedgerGoName(f[0]), l.AccountType(l.Account(f[1])), f[0])
		}
	}
	fmt.Fprintf(b, "\t// Amount is in %s.\n\tAmount int64 `json:\"amount\"`\n", unitDoc(l))
	if l.Unit.PerTransfer() {
		b.WriteString("\t// Unit is what is moved, such as USD.\n\tUnit string `json:\"unit\"`\n")
	}
	if t.Fields != nil {
		for _, name := range sortedKeys(boolKeys(t.Fields.Properties)) {
			fmt.Fprintf(b, "\t%s %s `json:%q`\n", schema.LedgerGoName(name), g.goType(t.Fields.Properties[name]), name)
		}
	}
	b.WriteString(ledgerAt)
	b.WriteString("\t// Replaces is the transfer that this one is posted in place of, if any. It\n\t// failed or came back in full, and has no other live replacement.\n\tReplaces uuid.UUID `json:\"replaces,omitzero\"`\n}\n\n")
	ledgerTarget(b, c.Name)
	g.validateDef(b, c.Name, t.Fields, schema.LedgerGoName)
}

func ledgerSteps(b *strings.Builder, l *schema.Ledger) {
	step := func(name, doc, fields string) {
		fmt.Fprintf(b, "// %s %s\n", name, doc)
		ledgerHead(b, name, "names the transfer.")
		b.WriteString(fields + ledgerAt + "}\n\n")
		ledgerTarget(b, name)
	}
	step(l.SettleCommand(), "records that a pending transfer of ledger "+l.Name+" arrived.", "")
	step(l.FailCommand(), "records that a pending transfer of ledger "+l.Name+" failed, and gives the\n// amount back.",
		"\tReason string `json:\"reason\"`\n")
	step(l.ReturnCommand(), "records that a settled transfer of ledger "+l.Name+" came back, all of it\n// or a part.",
		"\t// ReturnID names this return. The same one again does nothing.\n\tReturnID uuid.UUID `json:\"return_id\"`\n"+
			"\t// Amount is what came back, in "+unitDoc(l)+".\n\tAmount int64 `json:\"amount\"`\n"+
			"\tReason string `json:\"reason\"`\n")
}

func ledgerEventDoc(l *schema.Ledger, event string) string {
	switch event {
	case l.PendingEvent():
		return event + " is a transfer that was posted and waits."
	case l.SettledEvent():
		return event + " is a transfer that arrived. It is the only step of an instant one."
	case l.FailedEvent():
		return event + " is a transfer that failed while it was pending."
	default:
		return event + " is a settled transfer that came back. Amount is what came back with this\n// step, Returned what did so far, and Left what still may."
	}
}

func (g *generator) ledgerRegistration(b *strings.Builder, l *schema.Ledger) {
	b.WriteString("func init() {\n\tloomStatic(func(impl Impl, r *loom.Registry) {\n")
	for _, a := range l.Accounts {
		if a.Min != nil {
			fmt.Fprintf(b, "\t\tmin%s := int64(%d)\n", schema.LedgerGoName(a.Name), *a.Min)
		}
	}
	fmt.Fprintf(b, "\t\tr.Ledgers = append(r.Ledgers, &loom.LedgerDef{\n\t\t\tName: %q,\n\t\t\tUnit: %q,\n", l.Name, l.Unit.Name)
	if l.Unit.PerTransfer() {
		b.WriteString("\t\t\tUnitPerTransfer: true,\n")
	}
	fmt.Fprintf(b, "\t\t\tScale: %d,\n\t\t\tAccounts: []loom.LedgerAccountDef{\n", l.Unit.Scale)
	for _, a := range l.Accounts {
		fmt.Fprintf(b, "\t\t\t\t{Name: %q", a.Name)
		if a.ID != "" {
			b.WriteString(", HasID: true")
		}
		if a.Min != nil {
			fmt.Fprintf(b, ", Min: &min%s", schema.LedgerGoName(a.Name))
		}
		if a.Doc != "" {
			fmt.Fprintf(b, ", Doc: %q", a.Doc)
		}
		b.WriteString(inlineGate("ReadRoles", a.ReadRoles, "ReadAllow", a.ReadAllow) + "},\n")
	}
	b.WriteString("\t\t\t},\n\t\t\tTransfers: []loom.LedgerTransferDef{\n")
	for _, t := range l.Transfers {
		fmt.Fprintf(b, "\t\t\t\t{\n\t\t\t\t\tName: %q,\n\t\t\t\t\tFrom: %q,\n\t\t\t\t\tTo: %q,\n", t.Name, t.From, t.To)
		if t.Instant {
			b.WriteString("\t\t\t\t\tInstant: true,\n")
		}
		if t.Timeout != "" {
			d, _ := t.Duration() // Validate has parsed it
			fmt.Fprintf(b, "\t\t\t\t\tTimeout: %d, // %s\n", int64(d), t.Timeout)
		}
		fmt.Fprintf(b, "\t\t\t\t\tCommand: %q,\n\t\t\t\t\tNew: func() loom.Command { return &%s{} },\n", t.Command(), t.Command())
		writeDocs(b, "\t\t\t\t\t", "Doc", t.Doc, "FieldDocs", t.Fields)
		if t.Fields != nil && len(t.Fields.Required) > 0 {
			fmt.Fprintf(b, "\t\t\t\t\tRequired: %s,\n", stringSlice(slices.Sorted(slices.Values(t.Fields.Required))))
		}
		if len(t.Roles) > 0 {
			fmt.Fprintf(b, "\t\t\t\t\tRoles: %s,\n", stringSlice(t.Roles))
		}
		writeRules(b, "\t\t\t\t\t", "Allow", t.Allow)
		b.WriteString("\t\t\t\t},\n")
	}
	b.WriteString("\t\t\t},\n")
	if len(l.Totals) > 0 {
		b.WriteString("\t\t\tTotals: []loom.LedgerTotalDef{\n")
		for _, t := range l.Totals {
			fmt.Fprintf(b, "\t\t\t\t{Name: %q, On: %q, Zone: %q, Step: loom.Transfer%s, Transfers: %#v", t.Name, t.On, t.Zone, schema.GoName(t.Step), t.Transfers)
			if t.Doc != "" {
				fmt.Fprintf(b, ", Doc: %q", t.Doc)
			}
			b.WriteString("},\n")
		}
		b.WriteString("\t\t\t},\n")
	}
	for _, s := range [][3]string{
		{"Settle", l.SettleCommand(), l.SettledEvent()},
		{"Fail", l.FailCommand(), l.FailedEvent()},
		{"Return", l.ReturnCommand(), l.ReturnedEvent()},
	} {
		opened := ""
		if gate := l.Gate(s[1]); gate != nil {
			opened = inlineGate("Roles", gate.Roles, "Allow", gate.Allow)
		}
		fmt.Fprintf(b, "\t\t\t%s: loom.LedgerStepDef{Command: %q, Event: %q, New: func() loom.Command { return &%s{} }%s},\n", s[0], s[1], s[2], s[1], opened)
	}
	fmt.Fprintf(b, "\t\t\tPending: %q,\n", l.PendingEvent())
	if l.Doc != "" {
		fmt.Fprintf(b, "\t\t\tDoc: %q,\n", l.Doc)
	}
	b.WriteString("\t\t})\n\t\tr.Events = append(r.Events,\n")
	for _, e := range g.s.Events {
		if g.s.LedgerOf(e.Name) == l {
			fmt.Fprintf(b, "\t\t\t&loom.EventDef%s,\n", g.eventDefEntry(e))
		}
	}
	b.WriteString("\t\t)\n\t})\n}\n")
}

// inlineGate is a @role and the @allow rules as fields that follow others on their line.
func inlineGate(rolesKey string, roles []string, rulesKey string, rules []*schema.Rule) string {
	out := ""
	if len(roles) > 0 {
		out = ", " + rolesKey + ": " + stringSlice(roles)
	}
	if len(rules) > 0 {
		var b strings.Builder
		writeRules(&b, "", rulesKey, rules)
		out += ", " + strings.TrimSuffix(b.String(), ",\n")
	}
	return out
}

// checkLedgerNames refuses a name in a ledger's file that another generated
// file has too. The schema refuses most of them where they are declared; the
// constants of an enum, for one, only show here.
func (g *generator) checkLedgerNames(genDir string, files map[string]string) error {
	owner := map[string]string{} // by name, the ledger
	mine := map[string]bool{}
	for _, l := range g.ledgers() {
		path := filepath.Join(genDir, l.file)
		mine[path] = true
		var clash error
		err := eachGeneratedName(path, files[path], func(id *ast.Ident) {
			if id.Name == "_" || id.Name == "init" {
				return
			}
			if other, ok := owner[id.Name]; ok && clash == nil {
				clash = fmt.Errorf("ledger %s conflicts with ledger %s at generated Go identifier %s", l.l.Name, other, id.Name)
			}
			owner[id.Name] = l.l.Name
		})
		if err != nil {
			return err
		}
		if clash != nil {
			return clash
		}
	}
	if len(owner) == 0 {
		return nil
	}
	for _, path := range slices.Sorted(maps.Keys(files)) {
		if mine[path] || filepath.Dir(path) != genDir || filepath.Ext(path) != ".go" {
			continue
		}
		var clash error
		err := eachGeneratedName(path, files[path], func(id *ast.Ident) {
			if name, ok := owner[id.Name]; ok && clash == nil {
				clash = fmt.Errorf("ledger %s conflicts with a declaration in %s at generated Go identifier %s", name, filepath.Base(path), id.Name)
			}
		})
		if err != nil {
			return err
		}
		if clash != nil {
			return clash
		}
	}
	return nil
}
