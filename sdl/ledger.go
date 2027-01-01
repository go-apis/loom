package sdl

import (
	"strconv"

	"github.com/go-apis/loom/schema"
)

// ledger parses a ledger (ADR 0023):
//
//	ledger Payouts {
//	  unit currency { scale: 8 }
//	  account org(id: uuid) @role(finance) { min: 0 }
//	  account fees
//	  transfer Fee @role(finance) { from org, to fees  instant  fields { payment_id: uuid! } }
//	  total charged on fees by year("America/New_York") { settled Fee }
//	  return @role(finance)
//	}
//
// What is wrong with it is said by schema.Ledger, which also checks schemas
// that no parser read. The parser keeps where each part is, to show it there.
func (p *parser) ledger() error {
	at := p.next()
	name, err := p.ident()
	if err != nil {
		return err
	}
	l := &schema.Ledger{Name: name, File: at.file, Doc: at.doc}
	p.ledgerPart(l, "", at)
	if err := p.expect("{"); err != nil {
		return err
	}
	for !p.accept("}") {
		t := p.peek()
		switch t.text {
		case "unit":
			if l.Unit != nil {
				return p.errf(t, "ledger %s: its unit is declared twice", name)
			}
			err = p.ledgerUnit(l)
		case "account":
			err = p.ledgerAccount(l)
		case "transfer":
			err = p.ledgerTransfer(l)
		case "total":
			err = p.ledgerTotal(l)
		case "settle", "fail", "return":
			err = p.ledgerStep(l)
		default:
			err = p.errf(t, "unexpected %q in ledger %s", t.text, name)
		}
		if err != nil {
			return err
		}
	}
	p.out.Ledgers = append(p.out.Ledgers, l)
	return p.ledgerProblem(l.Problems())
}

func (p *parser) ledgerPart(of any, key string, at token) {
	if p.ledgerParts == nil {
		p.ledgerParts = map[schema.LedgerPart]token{}
	}
	p.ledgerParts[schema.LedgerPart{Of: of, Key: key}] = at
}

// ledgerProblem is the first problem as an error at its place.
func (p *parser) ledgerProblem(problems []schema.LedgerProblem) error {
	if len(problems) == 0 {
		return nil
	}
	first := problems[0]
	at, ok := p.ledgerParts[first.Part]
	if !ok {
		at = p.ledgerParts[schema.LedgerPart{Of: first.Part.Of}]
	}
	return p.errf(at, "%s", first.Text)
}

// checkLedgers compares the ledgers with the other declarations, once all are
// read. No event is a ledger's own yet: Sort adds those.
func (p *parser) checkLedgers() error {
	return p.ledgerProblem(p.out.LedgerClashes(func(*schema.Event) bool { return false }))
}

// ledgerGate reads the @role and @allow after what they are about.
func (p *parser) ledgerGate(what string) (*schema.LedgerGate, error) {
	at := p.peek()
	dirs, err := p.directives()
	if err != nil {
		return nil, err
	}
	for d := range dirs {
		if d != "role" && d != "allow" {
			return nil, p.errf(at, "%s: unknown directive @%s (it takes @role and @allow)", what, d)
		}
	}
	if again, ok := p.repeated["role"]; ok {
		return nil, p.errf(again, "%s: @role is given twice: name all roles in one", what)
	}
	roles, ok := dirs["role"]
	if ok && len(roles) == 0 {
		return nil, p.errf(at, "%s: @role wants at least one role name", what)
	}
	return &schema.LedgerGate{Roles: roles, Allow: p.allows}, nil
}

// ledgerStep reads `settle @role(treasury)`, which opens the command for that step.
func (p *parser) ledgerStep(l *schema.Ledger) error {
	at := p.next()
	gate := map[string]**schema.LedgerGate{"settle": &l.Settle, "fail": &l.Fail, "return": &l.Return}[at.text]
	if *gate != nil {
		return p.errf(at, "ledger %s: %s is given twice", l.Name, at.text)
	}
	p.ledgerPart(l, at.text, at)
	var err error
	*gate, err = p.ledgerGate("ledger " + l.Name + ": " + at.text)
	return err
}

func (p *parser) ledgerUnit(l *schema.Ledger) error {
	p.ledgerPart(l, "unit", p.next())
	name, err := p.ident()
	if err != nil {
		return err
	}
	l.Unit = &schema.LedgerUnit{Name: name}
	return p.ledgerOptions("ledger "+l.Name+": unit "+name, func(key, value token) error {
		if key.text != "scale" {
			return p.errf(key, "ledger %s: unknown %q (a unit takes scale)", l.Name, key.text)
		}
		n, err := strconv.Atoi(value.text)
		if value.kind != tNumber || err != nil {
			return p.errf(value, "ledger %s: scale is 0 to %d decimals, not %q", l.Name, schema.MaxLedgerScale, value.text)
		}
		l.Unit.Scale = n
		p.ledgerPart(l, "scale", value)
		return nil
	})
}

func (p *parser) ledgerAccount(l *schema.Ledger) error {
	at := p.next()
	name, err := p.ident()
	if err != nil {
		return err
	}
	a := &schema.LedgerAccount{Name: name, Doc: at.doc}
	l.Accounts = append(l.Accounts, a)
	p.ledgerPart(a, "", at)
	if p.accept("(") {
		if err := p.expect("id"); err != nil {
			return err
		}
		if err := p.expect(":"); err != nil {
			return err
		}
		t := p.peek()
		if a.ID, err = p.ident(); err != nil {
			return err
		}
		p.ledgerPart(a, "id", t)
		if err := p.expect(")"); err != nil {
			return err
		}
	}
	gate, err := p.ledgerGate("ledger " + l.Name + ": account " + name)
	if err != nil {
		return err
	}
	a.ReadRoles, a.ReadAllow = gate.Roles, gate.Allow
	return p.ledgerOptions("ledger "+l.Name+": account "+name, func(key, value token) error {
		if key.text != "min" {
			return p.errf(key, "ledger %s: account %s: unknown %q (an account takes min)", l.Name, name, key.text)
		}
		n, err := strconv.ParseInt(value.text, 10, 64)
		if value.kind != tNumber || err != nil {
			return p.errf(value, "ledger %s: account %s: min is a whole number of the smallest part of the unit, in 64 bits, not %q", l.Name, name, value.text)
		}
		a.Min = &n
		p.ledgerPart(a, "min", value)
		return nil
	})
}

// ledgerOptions reads an optional `{ key: value, … }`, each key once and the
// commas optional.
func (p *parser) ledgerOptions(what string, set func(key, value token) error) error {
	if !p.accept("{") {
		return nil
	}
	seen := map[string]bool{}
	for !p.accept("}") {
		key := p.peek()
		if _, err := p.ident(); err != nil {
			return err
		}
		if err := p.expect(":"); err != nil {
			return err
		}
		if seen[key.text] {
			return p.errf(key, "%s: %s is given twice", what, key.text)
		}
		seen[key.text] = true
		if err := set(key, p.next()); err != nil {
			return err
		}
		p.accept(",")
	}
	return nil
}

func (p *parser) ledgerTransfer(l *schema.Ledger) error {
	at := p.next()
	name, err := p.ident()
	if err != nil {
		return err
	}
	tr := &schema.LedgerTransfer{Name: name, Doc: at.doc}
	l.Transfers = append(l.Transfers, tr)
	p.ledgerPart(tr, "", at)
	what := "ledger " + l.Name + ": transfer " + name
	gate, err := p.ledgerGate(what)
	if err != nil {
		return err
	}
	tr.Roles, tr.Allow = gate.Roles, gate.Allow
	if err := p.expect("{"); err != nil {
		return err
	}
	seen := map[string]bool{}
	for !p.accept("}") {
		word := p.peek()
		if _, err := p.ident(); err != nil {
			return err
		}
		if seen[word.text] {
			return p.errf(word, "%s: %s is given twice", what, word.text)
		}
		seen[word.text] = true
		value := p.peek()
		switch word.text {
		case "from":
			tr.From, err = p.ident()
		case "to":
			tr.To, err = p.ident()
		case "instant":
			tr.Instant = true
		case "timeout":
			if err = p.expect(":"); err == nil {
				value = p.next()
				if tr.Timeout = value.text; value.kind != tNumber {
					err = p.errf(value, "%s: timeout wants a positive duration (30s, 5m, 1h, 1d), got %q", what, value.text)
				}
			}
		case "fields":
			if err = p.ledgerFields(tr, what); err == nil {
				tr.Fields, err = p.fieldBlock()
			}
		default:
			err = p.errf(word, "%s: unexpected %q (a transfer takes from, to, instant, timeout and fields)", what, word.text)
		}
		if err != nil {
			return err
		}
		p.ledgerPart(tr, word.text, value)
		p.accept(",")
	}
	return nil
}

// ledgerFields looks ahead at the block that follows, to keep where each field
// is and to refuse one that is there twice, of which fieldBlock keeps the last.
func (p *parser) ledgerFields(tr *schema.LedgerTransfer, what string) error {
	depth := 0
	seen := map[string]bool{}
	for i := 0; ; i++ {
		t := p.peekAt(i)
		switch {
		case t.kind == tEOF:
			return nil // fieldBlock says so
		case t.kind == tPunct && (t.text == "{" || t.text == "(" || t.text == "["):
			depth++
		case t.kind == tPunct && (t.text == "}" || t.text == ")" || t.text == "]"):
			if depth--; depth <= 0 {
				return nil
			}
		case depth == 1 && t.kind == tIdent && p.peekAt(i+1).text == ":":
			if seen[t.text] {
				return p.errf(t, "%s: field %s is declared twice", what, t.text)
			}
			seen[t.text] = true
			p.ledgerPart(tr, "fields."+t.text, t)
		}
	}
}

// ledgerTotal reads `total earnings on payee by year("America/New_York") { pending Pay, Bonus }`.
func (p *parser) ledgerTotal(l *schema.Ledger) error {
	at := p.next()
	name, err := p.ident()
	if err != nil {
		return err
	}
	t := &schema.LedgerTotal{Name: name, Doc: at.doc}
	l.Totals = append(l.Totals, t)
	p.ledgerPart(t, "", at)
	what := "ledger " + l.Name + ": total " + name
	if err := p.expect("on"); err != nil {
		return err
	}
	p.ledgerPart(t, "on", p.peek())
	if t.On, err = p.ident(); err != nil {
		return err
	}
	for _, word := range []string{"by", "year"} {
		if err := p.expect(word); err != nil {
			return err
		}
	}
	if !p.accept("(") {
		return p.errf(p.peek(), `%s: year takes its time zone, since a year ends at another moment in each: year("America/New_York")`, what)
	}
	zone := p.next()
	if zone.kind != tString {
		return p.errf(zone, `%s: year takes the name of a time zone in quotes, such as "America/New_York", not %q`, what, zone.text)
	}
	t.Zone = zone.text
	p.ledgerPart(t, "zone", zone)
	for _, word := range []string{")", "{"} {
		if err := p.expect(word); err != nil {
			return err
		}
	}
	if p.accept("}") {
		return nil // Problems says that it names no transfer
	}
	step := p.next()
	if step.text != schema.TotalPending && step.text != schema.TotalSettled {
		return p.errf(step, "%s: the step that counts comes first, %s or %s, not %q", what, schema.TotalPending, schema.TotalSettled, step.text)
	}
	t.Step = step.text
	p.ledgerPart(t, "step", step)
	for !p.accept("}") {
		transfer := p.peek()
		if _, err := p.ident(); err != nil {
			return err
		}
		if transfer.text == schema.TotalPending || transfer.text == schema.TotalSettled {
			return p.errf(transfer, "%s: one step counts for all its transfers: declare another total for the others", what)
		}
		t.Transfers = append(t.Transfers, transfer.text)
		p.ledgerPart(t, "transfers."+transfer.text, transfer)
		p.accept(",")
	}
	return nil
}
