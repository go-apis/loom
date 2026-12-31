package schema

import (
	"cmp"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-apis/loom/internal/ledgername"
	"github.com/go-apis/loom/internal/zone"
)

// Ledger counts money, credits or stock (ADR 0023): transfers move an amount
// from one account to another, and Loom keeps the balances.
//
// Its commands (Commands) and events (Events) are not declared, they follow
// from it. Schema.Sort puts the events in Schema.Events, where processes,
// policies and projections find them like any other.
type Ledger struct {
	// Name is also the type of the stream that each transfer is.
	Name string `yaml:"name" json:"name"`
	// File — see Event.File.
	File string `yaml:"-" json:"-"`
	// Doc — see Aggregate.Doc.
	Doc       string            `yaml:"doc,omitempty" json:"-"`
	Unit      *LedgerUnit       `yaml:"unit" json:"unit"`
	Accounts  []*LedgerAccount  `yaml:"accounts,omitempty" json:"accounts,omitempty"`
	Transfers []*LedgerTransfer `yaml:"transfers,omitempty" json:"transfers,omitempty"`
	Totals    []*LedgerTotal    `yaml:"totals,omitempty" json:"totals,omitempty"`
	// Settle, Fail and Return say who outside may give the commands for the later steps
	// (`settle @role(treasury)`). Nil is nobody.
	Settle *LedgerGate `yaml:"settle,omitempty" json:"settle,omitempty"`
	Fail   *LedgerGate `yaml:"fail,omitempty" json:"fail,omitempty"`
	Return *LedgerGate `yaml:"return,omitempty" json:"return,omitempty"`
}

// LedgerGate opens a command of a ledger to callers from outside: to those with one of
// the roles (@role) for whom one of the rules holds (@allow). A command without either is
// for the service itself, and no gateway serves it.
type LedgerGate struct {
	Roles []string `yaml:"roles,omitempty" json:"roles,omitempty"`
	Allow []*Rule  `yaml:"allow,omitempty" json:"allow,omitempty"`
}

// Open reports whether anybody outside may give the command.
func (g *LedgerGate) Open() bool { return g != nil && len(g.Roles)+len(g.Allow) > 0 }

// Gate is who outside may give a command of the ledger, nil for nobody.
func (l *Ledger) Gate(command string) *LedgerGate {
	gate := (*LedgerGate)(nil)
	switch command {
	case l.SettleCommand():
		gate = l.Settle
	case l.FailCommand():
		gate = l.Fail
	case l.ReturnCommand():
		gate = l.Return
	default:
		for _, t := range l.Transfers {
			if t.Command() == command {
				gate = &LedgerGate{Roles: t.Roles, Allow: t.Allow}
			}
		}
	}
	if !gate.Open() {
		return nil
	}
	return gate
}

// OpenCommands are the commands that somebody outside may give.
func (l *Ledger) OpenCommands() (open []*Command) {
	for _, c := range l.Commands() {
		if l.Gate(c.Name) != nil {
			open = append(open, c)
		}
	}
	return open
}

// LedgerUnit is what a ledger counts. Its name is one fixed unit (`credit`),
// unless it is CurrencyUnit: then each transfer says its unit.
type LedgerUnit struct {
	Name string `yaml:"name" json:"name"`
	// Scale is the number of decimals: amounts are whole numbers of the
	// smallest part. At scale 2 an amount of 150 is 1.50.
	Scale int `yaml:"scale" json:"scale"`
}

const (
	// CurrencyUnit is the name of the unit that each transfer gives itself
	// (USD). The ledger keeps a balance for each.
	CurrencyUnit = "currency"
	// MaxLedgerScale is the most decimals of a unit.
	MaxLedgerScale = 8
)

// PerTransfer reports that each transfer says its unit.
func (u *LedgerUnit) PerTransfer() bool { return u != nil && u.Name == CurrencyUnit }

// LedgerAccount is a kind of account.
type LedgerAccount struct {
	Name string `yaml:"name" json:"name"`
	// Doc — see Aggregate.Doc.
	Doc string `yaml:"doc,omitempty" json:"-"`
	// ID is the type of the id that tells its accounts apart, "uuid". Empty
	// is one account in each namespace.
	ID string `yaml:"id,omitempty" json:"id,omitempty"`
	// Min is the balance, in the smallest part of the unit, that no new
	// transfer takes it below. Nil is no minimum.
	Min *int64 `yaml:"min,omitempty" json:"min,omitempty"`
	// ReadRoles (@role) and ReadAllow (@allow) say who may read an account of this kind at the
	// gateway: its balance, its statement and its totals, and a transfer that it is in. A rule
	// may compare its id. Without either, whoever has the namespace may.
	ReadRoles []string `yaml:"read_roles,omitempty" json:"read_roles,omitempty"`
	ReadAllow []*Rule  `yaml:"read_allow,omitempty" json:"read_allow,omitempty"`
}

// LedgerTransfer is a kind of transfer: from one account to another.
type LedgerTransfer struct {
	Name string `yaml:"name" json:"name"`
	// Doc — see Aggregate.Doc.
	Doc  string `yaml:"doc,omitempty" json:"-"`
	From string `yaml:"from" json:"from"`
	To   string `yaml:"to" json:"to"`
	// Instant settles the transfer in the step that posts it.
	Instant bool `yaml:"instant,omitempty" json:"instant,omitempty"`
	// Timeout is how long the transfer may be pending before it fails (30s,
	// 5m, 1h, 1d). Empty is for ever.
	Timeout string `yaml:"timeout,omitempty" json:"timeout,omitempty"`
	// Fields are what else the transfer carries, in its command and in each
	// of its events: only what compares exactly (comparesExactly).
	Fields *Payload `yaml:"fields,omitempty" json:"fields,omitempty"`
	// Roles and Allow open its command to callers from outside: see LedgerGate. A rule may
	// compare the accounts, by the names that the command has for them.
	Roles []string `yaml:"roles,omitempty" json:"roles,omitempty"`
	Allow []*Rule  `yaml:"allow,omitempty" json:"allow,omitempty"`
}

// Duration is Timeout, 0 for none.
func (t *LedgerTransfer) Duration() (time.Duration, error) {
	if t.Timeout == "" {
		return 0, nil
	}
	d, err := ParseResourceTimeout(t.Timeout)
	if err != nil {
		return 0, fmt.Errorf("transfer %s: timeout wants a positive duration (30s, 5m, 1h, 1d), got %q", t.Name, t.Timeout)
	}
	return d, nil
}

// LedgerTotal sums what some transfers bring into the accounts of one kind in each
// calendar year.
type LedgerTotal struct {
	Name string `yaml:"name" json:"name"`
	// Doc — see Aggregate.Doc.
	Doc string `yaml:"doc,omitempty" json:"-"`
	// On is the kind of account.
	On string `yaml:"on" json:"on"`
	// Zone is the IANA name of the time zone whose years it counts by.
	Zone string `yaml:"zone" json:"zone"`
	// Step is the step that counts, and whose date gives the year: TotalPending or
	// TotalSettled. An instant transfer has both at once.
	Step string `yaml:"step" json:"step"`
	// Transfers are the names of those that count.
	Transfers []string `yaml:"transfers" json:"transfers"`
}

const (
	TotalPending = "pending"
	TotalSettled = "settled"
)

// Transfer is the transfer of that name, nil for none.
func (l *Ledger) Transfer(name string) *LedgerTransfer {
	for _, t := range l.Transfers {
		if t.Name == name {
			return t
		}
	}
	return nil
}

// Account is the account of that name, nil for none.
func (l *Ledger) Account(name string) *LedgerAccount {
	for _, a := range l.Accounts {
		if a.Name == name {
			return a
		}
	}
	return nil
}

// LedgerGoName is GoName with ID for id, as the fields of a ledger's commands
// and its account references are called.
func LedgerGoName(name string) string {
	parts := strings.Split(name, "_")
	for i, p := range parts {
		if p == "id" {
			parts[i] = "ID"
		}
	}
	return GoName(strings.Join(parts, "_"))
}

// AccountType is the Go type that refers to an account of this kind.
func (l *Ledger) AccountType(a *LedgerAccount) string { return l.Name + LedgerGoName(a.Name) }

// Command is the name of the command that posts the transfer.
func (t *LedgerTransfer) Command() string { return "Post" + t.Name }

// The names of the commands for the later steps, and of the four events.
func (l *Ledger) SettleCommand() string { return "Settle" + l.Name }
func (l *Ledger) FailCommand() string   { return "Fail" + l.Name }
func (l *Ledger) ReturnCommand() string { return "Return" + l.Name }
func (l *Ledger) PendingEvent() string  { return l.Name + "Pending" }
func (l *Ledger) SettledEvent() string  { return l.Name + "Settled" }
func (l *Ledger) FailedEvent() string   { return l.Name + "Failed" }
func (l *Ledger) ReturnedEvent() string { return l.Name + "Returned" }

// AccountFields names the fields of the transfer's command that hold the ids of
// its two accounts. An account without an id has none. Between two accounts
// of one kind they are from_<account> and to_<account>.
func (l *Ledger) AccountFields(t *LedgerTransfer) (from, to string) {
	if a := l.Account(t.From); a != nil && a.ID != "" {
		from = t.From
	}
	if a := l.Account(t.To); a != nil && a.ID != "" {
		to = t.To
	}
	if from != "" && from == to {
		return "from_" + from, "to_" + to
	}
	return from, to
}

func uuidField() *Payload   { return &Payload{Type: "string", Format: "uuid"} }
func textField() *Payload   { return &Payload{Type: "string"} }
func amountField() *Payload { return &Payload{Type: "integer"} }
func timeField() *Payload   { return &Payload{Type: "string", Format: "date-time"} }

func ledgerPayload(required []string, props map[string]*Payload) *Payload {
	slices.Sort(required)
	return &Payload{Type: "object", Properties: props, Required: required}
}

// Commands are the commands of the ledger: one for each transfer, in the order
// of Transfers, then settle, fail and return. A transfer is named by its
// transfer_id, which is the id of its stream.
func (l *Ledger) Commands() []*Command {
	var out []*Command
	for _, t := range l.Transfers {
		props := map[string]*Payload{"transfer_id": uuidField(), "amount": amountField(), "at": timeField(), "replaces": uuidField()}
		required := []string{"transfer_id", "amount"}
		from, to := l.AccountFields(t)
		for _, name := range []string{from, to} {
			if name != "" {
				props[name] = uuidField()
				required = append(required, name)
			}
		}
		if l.Unit.PerTransfer() {
			props["unit"] = textField()
			required = append(required, "unit")
		}
		if t.Fields != nil {
			maps.Copy(props, t.Fields.Properties)
			required = append(required, t.Fields.Required...)
		}
		// a timeout makes the transfer fail later, which this command does not emit
		emits := l.PendingEvent()
		if t.Instant {
			emits = l.SettledEvent()
		}
		out = append(out, &Command{Name: t.Command(), Doc: t.Doc, Payload: ledgerPayload(required, props), Emits: []string{emits}, Roles: t.Roles, Allow: t.Allow})
	}
	out = append(out,
		&Command{Name: l.SettleCommand(), Emits: []string{l.SettledEvent()}, Payload: ledgerPayload(
			[]string{"transfer_id"},
			map[string]*Payload{"transfer_id": uuidField(), "at": timeField()})},
		&Command{Name: l.FailCommand(), Emits: []string{l.FailedEvent()}, Payload: ledgerPayload(
			[]string{"transfer_id", "reason"},
			map[string]*Payload{"transfer_id": uuidField(), "reason": textField(), "at": timeField()})},
		&Command{Name: l.ReturnCommand(), Emits: []string{l.ReturnedEvent()}, Payload: ledgerPayload(
			[]string{"transfer_id", "return_id", "amount", "reason"},
			map[string]*Payload{"transfer_id": uuidField(), "return_id": uuidField(), "amount": amountField(), "reason": textField(), "at": timeField()})},
	)
	for i, gate := range []*LedgerGate{l.Settle, l.Fail, l.Return} {
		if c := out[len(l.Transfers)+i]; gate != nil {
			c.Roles, c.Allow = gate.Roles, gate.Allow
		}
	}
	return out
}

// Events are the four steps of a transfer, as the log holds them. Each says the
// whole transfer, so that who reads one needs no other:
//
//   - transfer, from, to: the declared names; from_id and to_id: the accounts'
//     ids, all zeros for an account without one.
//   - amount: what this step moved, in the smallest part of the unit.
//   - at: when it happened, as reported; counts_from: the date from which it counts.
//   - replaces: the transfer that this one is posted in place of.
//   - the fields of every transfer of the ledger, each null if the caller did not set
//     it, or the transfer has no such field. Only a field that is declared with ? can be set
//     to zero, false or empty text: Go has one value for that and for not set in any
//     other. They are never required: a transfer may be given a field later, and the
//     steps before that do not have it.
//
// An instant transfer has one event, Settled.
func (l *Ledger) Events() []*Event {
	event := func(name string, more map[string]*Payload) *Event {
		replaces := uuidField()
		replaces.Nullable = true
		props := map[string]*Payload{
			"transfer": textField(),
			"from":     textField(), "from_id": uuidField(),
			"to": textField(), "to_id": uuidField(),
			"amount": amountField(), "unit": textField(),
			"at": timeField(), "counts_from": timeField(),
		}
		maps.Copy(props, more)
		required := slices.Collect(maps.Keys(props))
		props["replaces"] = replaces
		for _, t := range l.Transfers {
			if t.Fields == nil {
				continue
			}
			for name, f := range t.Fields.Properties {
				field := *f
				field.Nullable = true
				if had := props[name]; had == nil || had.Doc == "" { // the first doc, in the order of Transfers
					props[name] = &field
				}
			}
		}
		return &Event{Name: name, File: l.File, Version: 1, Payload: ledgerPayload(required, props)}
	}
	return []*Event{
		event(l.PendingEvent(), nil),
		event(l.SettledEvent(), nil),
		event(l.FailedEvent(), map[string]*Payload{"reason": textField()}),
		event(l.ReturnedEvent(), map[string]*Payload{
			"return_id": uuidField(), "reason": textField(),
			// of the transfer: what came back with this step and before it, and
			// what may still come back
			"returned": amountField(), "left": amountField(),
		}),
	}
}

// LedgerOf is the ledger that writes the event, nil for any other event.
func (s *Schema) LedgerOf(event string) *Ledger {
	for _, l := range s.Ledgers {
		switch event {
		case l.PendingEvent(), l.SettledEvent(), l.FailedEvent(), l.ReturnedEvent():
			return l
		}
	}
	return nil
}

func (s *Schema) findLedgerCommand(name string) *Command {
	for _, l := range s.Ledgers {
		for _, c := range l.Commands() {
			if c.Name == name {
				return c
			}
		}
	}
	return nil
}

func (s *Schema) sortLedgers() {
	slices.SortStableFunc(s.Ledgers, func(a, b *Ledger) int { return cmp.Compare(a.Name, b.Name) })
	for _, l := range s.Ledgers {
		slices.SortStableFunc(l.Accounts, func(a, b *LedgerAccount) int { return cmp.Compare(a.Name, b.Name) })
		slices.SortStableFunc(l.Transfers, func(a, b *LedgerTransfer) int { return cmp.Compare(a.Name, b.Name) })
		slices.SortStableFunc(l.Totals, func(a, b *LedgerTotal) int { return cmp.Compare(a.Name, b.Name) })
		for _, t := range l.Totals {
			slices.Sort(t.Transfers)
		}
	}
	for _, l := range s.Ledgers {
		for _, e := range l.Events() {
			if !slices.ContainsFunc(s.Events, func(o *Event) bool { return o.Name == e.Name }) {
				s.Events = append(s.Events, e)
			}
		}
	}
}

// LedgerPart is a part of a ledger's declaration, so that a problem can be
// shown where it is.
type LedgerPart struct {
	// Of is the *Ledger, *LedgerAccount, *LedgerTransfer or *LedgerTotal.
	Of any
	// Key is what of it: "" for all, a word of the declaration ("scale", "min",
	// "from", "to", "timeout", "on", "zone", "step", "settle", "fail", "return"), "fields." and the name of a field, or
	// "transfers." and the name of a transfer.
	Key string
}

// LedgerProblem is why a ledger is refused.
type LedgerProblem struct {
	Part LedgerPart
	Text string
}

var (
	ledgerName    = regexp.MustCompile(`^[A-Z][A-Za-z0-9]*$`)
	accountName   = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	ledgerUnitRef = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]*$`)
)

// Names that a ledger's commands and events have themselves, as goKey writes
// them: a field or an account with one would be lost behind it.
var ledgerCommandNames = goKeys("namespace", "aggregate_id", "transfer_id", "amount", "unit", "at", "replaces",
	"loom_command", "command_target", "validate")
var ledgerFieldNames = append(goKeys("transfer", "from", "from_id", "to", "to_id", "counts_from", "reason", "return_id",
	"returned", "left", "loom_event"), ledgerCommandNames...)

// goKey is equal for names that Go or a reader could take for one another.
func goKey(name string) string { return strings.ToLower(GoName(name)) }

func goKeys(names ...string) []string {
	for i, n := range names {
		names[i] = goKey(n)
	}
	return names
}

// Problems lists what is wrong within the ledger, whatever else the schema has.
func (l *Ledger) Problems() []LedgerProblem {
	var out []LedgerProblem
	fail := func(of any, key, format string, args ...any) {
		out = append(out, LedgerProblem{LedgerPart{of, key}, "ledger " + l.Name + ": " + fmt.Sprintf(format, args...)})
	}
	if !ledgerName.MatchString(l.Name) {
		fail(l, "", "its name must match [A-Z][A-Za-z0-9]*")
	}
	switch {
	case l.Unit == nil:
		fail(l, "", "declares no unit: `unit <name>` for one that is fixed, or `unit %s` if each transfer says it", CurrencyUnit)
	case !ledgerUnitRef.MatchString(l.Unit.Name):
		fail(l, "unit", "the name of unit %q must match [A-Za-z][A-Za-z0-9_]*", l.Unit.Name)
	case l.Unit.Scale < 0 || l.Unit.Scale > MaxLedgerScale:
		fail(l, "scale", "scale is 0 to %d decimals, not %d", MaxLedgerScale, l.Unit.Scale)
	}

	types := map[string]string{} // what is called what in Go
	for _, e := range []string{l.PendingEvent(), l.SettledEvent(), l.FailedEvent(), l.ReturnedEvent()} {
		types[strings.ToLower(e)] = "event " + e
	}
	accounts := map[string]bool{}
	for _, a := range l.Accounts {
		switch goType := l.AccountType(a); {
		case accounts[a.Name]:
			fail(a, "", "account %s is declared twice", a.Name)
			continue
		case !accountName.MatchString(a.Name):
			fail(a, "", "the name of account %s must match [a-z][a-z0-9_]*", a.Name)
		case types[strings.ToLower(goType)] != "":
			fail(a, "", "account %s would be %s in Go, and so is %s: rename it", a.Name, goType, types[strings.ToLower(goType)])
		default:
			types[strings.ToLower(goType)] = "account " + a.Name
		}
		accounts[a.Name] = true
		if a.ID != "" && a.ID != "uuid" {
			fail(a, "id", "account %s: the id of an account is a uuid, not %s", a.Name, a.ID)
		}
		if a.Min != nil && *a.Min < 0 {
			fail(a, "min", "account %s: min is a whole number, 0 or more", a.Name)
		}
		own := []string{"id"}
		if a.ID == "" {
			own = nil
		}
		if problem := gateProblem(a.ReadRoles, a.ReadAllow, own); problem != "" {
			fail(a, "", "account %s: %s", a.Name, problem)
		}
	}
	for _, step := range []struct {
		word string
		gate *LedgerGate
	}{{"settle", l.Settle}, {"fail", l.Fail}, {"return", l.Return}} {
		if step.gate == nil {
			continue
		}
		if !step.gate.Open() {
			fail(l, step.word, "%s says who outside may do it: `%s @role(<role>)` or @allow(…)", step.word, step.word)
		} else if problem := gateProblem(step.gate.Roles, step.gate.Allow, nil); problem != "" {
			fail(l, step.word, "%s: %s", step.word, problem)
		}
	}

	type declaredField struct {
		transfer, name string
		payload        *Payload
	}
	transfers, fields := map[string]bool{}, map[string]declaredField{}
	for _, t := range l.Transfers {
		if transfers[t.Name] {
			fail(t, "", "transfer %s is declared twice", t.Name)
			continue
		}
		transfers[t.Name] = true
		if !ledgerName.MatchString(t.Name) {
			fail(t, "", "the name of transfer %s must match [A-Z][A-Za-z0-9]*", t.Name)
		}
		from, to := l.Account(t.From), l.Account(t.To)
		switch {
		case t.From == "":
			fail(t, "", "transfer %s says no account to take from: `from <account>`", t.Name)
		case from == nil:
			fail(t, "from", "transfer %s takes from %s, which is no account of the ledger", t.Name, t.From)
		}
		switch {
		case t.To == "":
			fail(t, "", "transfer %s says no account to pay into: `to <account>`", t.Name)
		case to == nil:
			fail(t, "to", "transfer %s pays into %s, which is no account of the ledger", t.Name, t.To)
		case from == to && to.ID == "":
			fail(t, "to", "transfer %s: from and to are both %s, which is one account, so nothing would move", t.Name, t.To)
		}
		if _, err := t.Duration(); err != nil {
			fail(t, "timeout", "%v", err)
		} else if t.Instant && t.Timeout != "" {
			fail(t, "timeout", "transfer %s: timeout on an instant transfer, which is never pending", t.Name)
		}
		own := map[string]string{}
		fromField, toField := l.AccountFields(t)
		for _, f := range []struct{ field, key, account string }{{fromField, "from", t.From}, {toField, "to", t.To}} {
			if f.field == "" {
				continue
			}
			if slices.Contains(ledgerCommandNames, goKey(f.field)) {
				fail(t, f.key, "transfer %s: account %s has the name of a field that its command has itself: rename it", t.Name, f.account)
			}
			own[goKey(f.field)] = f.account
		}
		if problem := gateProblem(t.Roles, t.Allow, slices.DeleteFunc([]string{fromField, toField}, func(f string) bool { return f == "" })); problem != "" {
			fail(t, "", "transfer %s: %s", t.Name, problem)
		}
		for _, name := range slices.Sorted(maps.Keys(payloadProps(t.Fields))) {
			f, key := t.Fields.Properties[name], "fields."+name
			switch {
			case secretWithin(f):
				fail(t, key, "transfer %s: field %s is @secret: the steps of a transfer are permanent, so they hold ids and never what must be deleted", t.Name, name)
			case piiWithin(f):
				fail(t, key, "transfer %s: field %s is @pii: the steps of a transfer are permanent, so they hold ids and never names", t.Name, name)
			case len(f.Allow) > 0:
				fail(t, key, "transfer %s: field %s takes no @allow", t.Name, name)
			case !comparesExactly(f):
				fail(t, key, "transfer %s: field %s is %s, which does not compare exactly. A field is a uuid, a string, an int, a bool, a timestamp or a declared enum, or a list of one of these: keep anything else in the product, and name it here by its id", t.Name, name, formatType(f))
			}
			if slices.Contains(ledgerFieldNames, goKey(name)) {
				fail(t, key, "transfer %s: field %s has the name of a field that the ledger's commands or events have themselves: rename it", t.Name, name)
			} else if account := own[goKey(name)]; account != "" {
				fail(t, key, "transfer %s: field %s clashes with its account %s: rename it", t.Name, name, account)
			}
			// the events hold the fields of all transfers side by side
			had, ok := fields[goKey(name)]
			if !ok {
				fields[goKey(name)] = declaredField{t.Name, name, f}
			} else if had.name != name || !sameType(had.payload, f) {
				fail(t, key, "transfer %s: field %s is not what field %s of transfer %s is: the ledger's events hold both, so give them one name and type, or two names", t.Name, name, had.name, had.transfer)
			}
		}
	}

	totals := map[string]bool{}
	for _, t := range l.Totals {
		if totals[t.Name] {
			fail(t, "", "total %s is declared twice", t.Name)
			continue
		}
		totals[t.Name] = true
		if !accountName.MatchString(t.Name) {
			fail(t, "", "the name of total %s must match [a-z][a-z0-9_]*", t.Name)
		}
		if l.Account(t.On) == nil {
			fail(t, "on", "total %s is on %s, which is no account of the ledger", t.Name, t.On)
		}
		if _, err := zone.Load(t.Zone); err != nil {
			fail(t, "zone", "total %s: %v", t.Name, err)
		}
		if len(t.Transfers) == 0 {
			fail(t, "", "total %s names no transfer to count", t.Name)
		}
		if t.Step != TotalPending && t.Step != TotalSettled {
			fail(t, "step", "total %s: the step that counts is %s or %s, not %q", t.Name, TotalPending, TotalSettled, t.Step)
		}
		listed := map[string]bool{}
		for _, name := range t.Transfers {
			key := "transfers." + name
			switch tr := l.Transfer(name); {
			case listed[name]:
				fail(t, key, "total %s names transfer %s twice", t.Name, name)
			case tr == nil:
				fail(t, key, "total %s counts %s, which is no transfer of the ledger", t.Name, name)
			case tr.To != t.On:
				fail(t, key, "total %s is on %s, and transfer %s pays into %s: a total counts what comes in", t.Name, t.On, name, tr.To)
			}
			listed[name] = true
		}
	}
	return out
}

// gateProblem is what is wrong with a @role or an @allow, empty for nothing. own are the fields that a
// rule may compare with the caller: what says whose the account is, and nothing that a caller
// can claim beside it.
func gateProblem(roles []string, rules []*Rule, own []string) string {
	for i, role := range roles {
		if slices.Contains(roles[:i], role) {
			return "@role " + role + " is given twice"
		}
	}
	for _, r := range rules {
		if len(r.Caller) == 0 && len(r.Own) == 0 {
			return "an empty @allow"
		}
		for _, field := range slices.Sorted(maps.Keys(r.Own)) {
			if !slices.Contains(own, field) {
				if len(own) == 0 {
					return "@allow compares " + field + ", and there is no id of an account to compare here: say what the caller has to be, such as kind: staff"
				}
				return "@allow compares " + field + ", and a rule here compares " + strings.Join(own, " or ") + " alone, which says whose the account is"
			}
		}
	}
	return ""
}

// comparesExactly reports whether two values of the field are the same or not without
// doubt, which is how a repeated transfer is told from another one. That a type
// with a name is an enum shows once the whole schema is read (LedgerClashes).
func comparesExactly(f *Payload) bool {
	if f.Type == "array" && f.Items != nil {
		f = f.Items
	}
	switch f.Type {
	case "string":
		return f.Format != "byte"
	case "integer", "boolean":
		return true
	}
	return f.Ref != ""
}

func secretWithin(pl *Payload) bool {
	return within(pl, func(p *Payload) bool { return p.Secret })
}

func piiWithin(pl *Payload) bool { return within(pl, func(p *Payload) bool { return p.PII }) }

func within(pl *Payload, is func(*Payload) bool) bool {
	if pl == nil {
		return false
	}
	return is(pl) || within(pl.Items, is)
}

// sameType compares two fields without what an event leaves out of them.
func sameType(a, b *Payload) bool {
	x, y := *a, *b
	x.Doc, y.Doc = "", ""
	x.Nullable, y.Nullable = false, false
	return reflect.DeepEqual(x, y)
}

// LedgerClashes lists what is wrong between a ledger and the other declarations of
// the schema. Its own name is the type of its streams, and its commands, events
// and account references are Go types beside those of the others. A type that one of
// its fields names is an enum. isOwn tells the ledgers' events from those that
// others declare.
func (s *Schema) LedgerClashes(isOwn func(*Event) bool) []LedgerProblem {
	if len(s.Ledgers) == 0 {
		return nil
	}
	taken := map[string]string{}
	take := func(kind, name string) { taken[strings.ToLower(name)] = kind + " " + name }
	for _, t := range s.Types {
		take("type", t.Name)
	}
	for _, e := range s.Enums {
		take("enum", e.Name)
	}
	for _, e := range s.Entities {
		take("entity", e.Name)
	}
	for _, sr := range s.Series {
		take("series", sr.Name)
	}
	for _, e := range s.Events {
		if isOwn(e) {
			continue
		}
		take("event", e.Name)
		for _, alias := range e.Aliases {
			taken[strings.ToLower(alias)] = fmt.Sprintf("event %s, whose alias is %s", e.Name, alias)
		}
	}
	for _, c := range s.allCommands() {
		take("command", c.Name)
	}
	for _, r := range s.Records {
		take("record", r.Name)
	}
	for _, a := range s.Aggregates {
		take("aggregate", a.Name)
	}
	var out []LedgerProblem
	names := map[string]bool{}
	queries := s.queryNames()
	for _, l := range s.Ledgers {
		if names[l.Name] {
			out = append(out, LedgerProblem{LedgerPart{l, ""}, fmt.Sprintf("ledger %s is declared twice", l.Name)})
			continue
		}
		names[l.Name] = true
		mine := map[string]string{}
		claim := func(of any, what, name string) {
			key := strings.ToLower(name)
			if other := cmp.Or(taken[key], mine[key]); other != "" {
				out = append(out, LedgerProblem{LedgerPart{of, ""}, fmt.Sprintf("ledger %s: %s %s clashes with %s: rename one of them", l.Name, what, name, other)})
			}
			mine[key] = fmt.Sprintf("%s %s of ledger %s", what, name, l.Name)
		}
		claim(l, "its name", l.Name)
		for _, name := range ledgername.Types {
			if other := taken[strings.ToLower(name)]; other != "" && len(names) == 1 {
				out = append(out, LedgerProblem{LedgerPart{l, ""}, fmt.Sprintf("ledger %s: the gateway answers reads of a ledger as %s, and so is %s called: rename it", l.Name, name, other)})
			}
		}
		query := func(of any, name string) {
			if other := queries[name]; other != "" {
				out = append(out, LedgerProblem{LedgerPart{of, ""}, fmt.Sprintf("ledger %s: the gateway would call a read %s, and has that of %s by this name: rename one of them", l.Name, name, other)})
			}
			queries[name] = "ledger " + l.Name
		}
		query(l, ledgername.Transfer(l.Name))
		for _, a := range l.Accounts {
			query(a, ledgername.Balance(l.Name, a.Name))
			query(a, ledgername.Statement(l.Name, a.Name))
		}
		for _, t := range l.Totals {
			query(t, ledgername.Total(l.Name, t.On, t.Name))
		}
		for _, e := range l.Events() {
			claim(l, "its event", e.Name)
		}
		for _, a := range l.Accounts {
			claim(a, "the account reference", l.AccountType(a))
		}
		for _, t := range l.Transfers {
			claim(t, "the command", t.Command())
			for _, name := range slices.Sorted(maps.Keys(payloadProps(t.Fields))) {
				f := t.Fields.Properties[name]
				ref := f.Ref
				if f.Items != nil {
					ref = f.Items.Ref
				}
				if ref != "" && s.FindEnum(ref) == nil {
					out = append(out, LedgerProblem{LedgerPart{t, "fields." + name}, fmt.Sprintf("ledger %s: transfer %s: field %s is %s, which is no declared enum: keep a type of the product's own in the product, and name it here by its id", l.Name, t.Name, name, formatType(f))})
				}
			}
		}
		for _, name := range []string{l.SettleCommand(), l.FailCommand(), l.ReturnCommand()} {
			claim(l, "its command", name)
		}
		maps.Copy(taken, mine)
	}
	return out
}

// queryNames are the reads that the gateway has of everything but the ledgers, and of what each is.
func (s *Schema) queryNames() map[string]string {
	out := map[string]string{}
	add := func(kind, name string, suffixes ...string) {
		for _, suffix := range suffixes {
			out[ledgername.Command(name)+suffix] = kind + " " + name
		}
	}
	for _, a := range s.Aggregates {
		add("aggregate", a.Name, "", "s")
	}
	for _, r := range s.Records {
		add("record", r.Name, "", "s")
	}
	for _, e := range s.Entities {
		add("entity", e.Name, "", "s")
	}
	for _, sr := range s.Series {
		add("series", sr.Name, "s", "Buckets")
	}
	return out
}

// validateLedgers is what Validate asks of the ledgers.
func (s *Schema) validateLedgers(fail func(string, ...any)) {
	derived := map[string]*Event{}
	for _, l := range s.Ledgers {
		problems := l.Problems()
		for _, p := range problems {
			fail("%s", p.Text)
		}
		if len(problems) > 0 {
			return // its events and commands may be nonsense
		}
		for _, e := range l.Events() {
			derived[e.Name] = e
		}
	}
	own := func(e *Event) bool { return derived[e.Name] != nil && reflect.DeepEqual(e, derived[e.Name]) }
	for _, p := range s.LedgerClashes(own) {
		fail("%s", p.Text)
	}
	for name := range derived {
		if !slices.ContainsFunc(s.Events, func(e *Event) bool { return e.Name == name }) {
			fail("ledger %s: its event %s is missing from the schema's events: call Schema.Sort", s.LedgerOf(name).Name, name)
		}
	}
	for _, a := range s.Aggregates {
		for _, e := range a.Events {
			if l := s.LedgerOf(e); l != nil {
				fail("aggregate %s declares %s, which is an event of ledger %s", a.Name, e, l.Name)
			}
		}
	}
	for _, c := range s.allCommands() {
		for _, e := range c.Emits {
			if l := s.LedgerOf(e); l != nil {
				fail("command %s emits %s, which only ledger %s writes, together with its balances: dispatch the ledger's command instead", c.Name, e, l.Name)
			}
		}
	}
}

// Format writes the ledger as its declaration in the .loom language: parsed
// again, it is the same ledger.
func (l *Ledger) Format() string {
	var b strings.Builder
	formatDoc(&b, "", l.Doc)
	fmt.Fprintf(&b, "ledger %s {\n", l.Name)
	if l.Unit != nil {
		fmt.Fprintf(&b, "  unit %s", l.Unit.Name)
		if l.Unit.Scale != 0 {
			fmt.Fprintf(&b, " { scale: %d }", l.Unit.Scale)
		}
		b.WriteString("\n")
	}
	if len(l.Accounts) > 0 {
		b.WriteString("\n")
	}
	for _, a := range l.Accounts {
		formatDoc(&b, "  ", a.Doc)
		b.WriteString("  account " + a.Name)
		if a.ID != "" {
			fmt.Fprintf(&b, "(id: %s)", a.ID)
		}
		b.WriteString(formatGate(a.ReadRoles, a.ReadAllow))
		if a.Min != nil {
			fmt.Fprintf(&b, " { min: %d }", *a.Min)
		}
		b.WriteString("\n")
	}
	if len(l.Transfers) > 0 {
		b.WriteString("\n")
	}
	for _, t := range l.Transfers {
		formatDoc(&b, "  ", t.Doc)
		fmt.Fprintf(&b, "  transfer %s%s {\n    from %s, to %s\n", t.Name, formatGate(t.Roles, t.Allow), t.From, t.To)
		if t.Instant {
			b.WriteString("    instant\n")
		}
		if t.Timeout != "" {
			fmt.Fprintf(&b, "    timeout: %s\n", t.Timeout)
		}
		if t.Fields != nil {
			b.WriteString("    fields {\n")
			for _, name := range slices.Sorted(maps.Keys(t.Fields.Properties)) {
				f := t.Fields.Properties[name]
				formatDoc(&b, "      ", f.Doc)
				fmt.Fprintf(&b, "      %s: %s", name, formatType(f))
				if slices.Contains(t.Fields.Required, name) {
					b.WriteString("!")
				}
				b.WriteString("\n")
			}
			b.WriteString("    }\n")
		}
		b.WriteString("  }\n")
	}
	if len(l.Totals) > 0 {
		b.WriteString("\n")
	}
	for _, t := range l.Totals {
		formatDoc(&b, "  ", t.Doc)
		fmt.Fprintf(&b, "  total %s on %s by year(%q) { %s %s }\n", t.Name, t.On, t.Zone, t.Step, strings.Join(t.Transfers, ", "))
	}
	steps := ""
	for _, step := range []struct {
		word string
		gate *LedgerGate
	}{{"settle", l.Settle}, {"fail", l.Fail}, {"return", l.Return}} {
		if step.gate != nil {
			steps += "  " + step.word + formatGate(step.gate.Roles, step.gate.Allow) + "\n"
		}
	}
	if steps != "" {
		b.WriteString("\n" + steps)
	}
	b.WriteString("}\n")
	return b.String()
}

// formatGate writes the directives with a space before each.
func formatGate(roles []string, rules []*Rule) string {
	var b strings.Builder
	word := func(s string) string {
		if ledgerUnitRef.MatchString(s) && s != "caller" {
			return s
		}
		return strconv.Quote(s)
	}
	if len(roles) > 0 {
		words := make([]string, len(roles))
		for i, role := range roles {
			words[i] = word(role)
		}
		b.WriteString(" @role(" + strings.Join(words, ", ") + ")")
	}
	for _, r := range rules {
		var pairs []string
		for _, attr := range slices.Sorted(maps.Keys(r.Caller)) {
			pairs = append(pairs, attr+": "+word(r.Caller[attr]))
		}
		for _, field := range slices.Sorted(maps.Keys(r.Own)) {
			pairs = append(pairs, field+": caller."+r.Own[field])
		}
		b.WriteString(" @allow(" + strings.Join(pairs, ", ") + ")")
	}
	return b.String()
}

func formatDoc(b *strings.Builder, indent, doc string) {
	if doc == "" {
		return
	}
	for _, line := range strings.Split(doc, "\n") {
		b.WriteString(strings.TrimRight(indent+"/// "+line, " ") + "\n")
	}
}

func formatType(p *Payload) string {
	text := "any"
	switch {
	case p.Ref != "":
		text = p.Ref
	case p.Type == "array":
		text = "[" + formatType(p.Items) + "]"
	case p.Type == "object" && p.Format == "file":
		text = "file"
	case p.Type == "object" && p.Properties != nil:
		text = "object"
	case p.Type == "object":
		text = "map"
	case p.Format == "uuid":
		text = "uuid"
	case p.Format == "date-time":
		text = "timestamp"
	case p.Format == "byte":
		text = "bytes"
	case p.Type != "":
		text = map[string]string{"string": "string", "integer": "int", "number": "float", "boolean": "bool"}[p.Type]
		if p.Format != "" {
			text += "(" + p.Format + ")"
		}
	}
	if p.Nullable {
		text += "?"
	}
	return text
}
