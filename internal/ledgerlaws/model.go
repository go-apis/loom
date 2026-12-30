// Package ledgerlaws tries to break the laws of a ledger (specs/loom-ledger-laws.md) at random. It has a small model of what
// must be true, written from the laws and from the picture in section 1 of specs/loom-ledger.md, a language in which a
// case is written down, a source of random cases, and what finds the shortest case that still breaks a law.
//
// It knows nothing of how Loom keeps a ledger: it imports no package of Loom, and no test of it may. The
// ledger that it is compared with is behind Store. TestLedgerLaws, in the root package, has those of Loom.
package ledgerlaws

import (
	"fmt"
	"maps"
	"math/big"
	"slices"
	"strings"
	"time"
)

// Each ledger of a case has the same accounts and transfers. Cash takes the unit with each transfer, and Coins has one.
var (
	Ledgers  = []string{"Cash", "Coins"}
	Accounts = []string{"box", "hand", "maker"} // box is one in each namespace, the others have an id
	Kinds    = map[string][2]string{"Give": {"maker", "hand"}, "Lend": {"hand", "hand"}, "Put": {"hand", "box"}, "Take": {"box", "hand"}}
)

// Coin is the one unit of Coins.
const Coin = "coin"

// Rules are what a case declares of its ledgers. The names of its maps and lists are a ledger and a transfer or an
// account, such as "Cash Put".
type Rules struct {
	Instant []string
	Min     map[string]int64
	Totals  []Total
}

// Total is a declared yearly total.
type Total struct {
	Ledger, Name, On, Step, Zone string
	Transfers                    []string
}

// Command is a transfer, or a later step of one.
type Command struct {
	NS, Ledger, Step string // the step is post, settle, fail or return
	ID               int    // of the transfer
	Kind             string
	From, To         string // such as hand1, or box
	Amount           int64
	Unit             string
	At               time.Time // zero if the caller gives none
	Replaces         int       // 0 for none
	Note             string
	Memo             *string
	Return           int
	Reason           string
}

// Step is a step that a ledger has recorded: the transfer as it was posted, and what this step says.
type Step struct {
	Command
	Version        int
	State          string // pending, settled, failed or returned
	Moved          int64  // the amount of this step
	Happened       time.Time
	CountsFrom     time.Time
	Reason         string
	Return         int
	Returned, Left int64
	// given is whether a caller gave the date
	given bool
}

func (s Step) transfer() string { return fmt.Sprintf("%s %s t%d", s.NS, s.Ledger, s.ID) }

// String is all of a step that a ledger must have kept.
func (s Step) String() string {
	memo := "no memo"
	if s.Memo != nil {
		memo = fmt.Sprintf("memo %q", *s.Memo)
	}
	return fmt.Sprintf("%s v%d %s %d of %s %s>%s %d %q at %s counts from %s, replaces t%d, note %q, %s, reason %q, r%d, returned %d, left %d", s.transfer(), s.Version, s.State,
		s.Moved, s.Kind, s.From, s.To, s.Amount, s.Unit, Date(s.Happened), Date(s.CountsFrom), s.Replaces, s.Note, memo, s.Reason, s.Return, s.Returned, s.Left)
}

// Date is how a date is written.
func Date(at time.Time) string { return at.UTC().Format(time.RFC3339Nano) }

// Half is what no sum passes within the bounds of the laws.
const Half = 1<<62 - 1

// Book is the model: the steps that were taken, in their order. All else follows from them.
type Book struct {
	Rules *Rules
	// Zone is a time zone by its name.
	Zone  func(name string) *time.Location
	Steps []Step
	Plain map[int][]int64 // what was added to each counter of the service without a ledger
}

func (b *Book) copy() *Book {
	c := *b
	c.Steps, c.Plain = slices.Clone(b.Steps), maps.Clone(b.Plain)
	return &c
}

// sums are available, balance, pending in and pending out.
type sums [4]big.Int

func (s *sums) add(by [4]int64) {
	for i := range s {
		s[i].Add(&s[i], big.NewInt(by[i]))
	}
}

func (s *sums) fits() bool {
	return !slices.ContainsFunc(s[:], func(n big.Int) bool { return !n.IsInt64() })
}

func (s *sums) String() string { return fmt.Sprintf("%v %v %v %v", &s[0], &s[1], &s[2], &s[3]) }

// moves is the table of the picture: what a step does to the payer and to the receiver.
func (s Step) moves() (payer, receiver [4]int64) {
	n := s.Moved
	switch {
	case s.State == "pending":
		return [4]int64{-n, -n, 0, n}, [4]int64{0, n, n, 0}
	case s.State == "settled" && s.Version == 1: // instant: both steps at once
		return [4]int64{-n, -n, 0, 0}, [4]int64{n, n, 0, 0}
	case s.State == "settled":
		return [4]int64{0, 0, 0, -n}, [4]int64{n, 0, -n, 0}
	case s.State == "failed":
		return [4]int64{n, n, 0, -n}, [4]int64{0, -n, -n, 0}
	}
	return [4]int64{n, n, 0, 0}, [4]int64{-n, -n, 0, 0}
}

// AccountKey names an account and unit.
func AccountKey(ns, ledger, account, unit string) string {
	return fmt.Sprintf("%s %s %s %q", ns, ledger, account, unit)
}

// balances are those of every account after the steps that count.
func balances(steps []Step, counts func(int, Step) bool) map[string]*sums {
	out := map[string]*sums{}
	for i, s := range steps {
		if !counts(i, s) {
			continue
		}
		payer, receiver := s.moves()
		for account, by := range map[string][4]int64{s.From: payer, s.To: receiver} {
			key := AccountKey(s.NS, s.Ledger, account, s.Unit)
			if out[key] == nil {
				out[key] = &sums{}
			}
			out[key].add(by)
		}
	}
	return out
}

func every(int, Step) bool { return true }

func (b *Book) balance(ns, ledger, account, unit string) *sums {
	if s := balances(b.Steps, every)[AccountKey(ns, ledger, account, unit)]; s != nil {
		return s
	}
	return &sums{}
}

// outside reports whether an account of the transfer has moved more than half of 64 bits, with more. The laws then
// let a ledger refuse what it likes, but not break laws 1, 2, 6 and 7.
func (b *Book) outside(c Command, more int64) bool {
	for _, account := range []string{c.From, c.To} {
		if b.moved(AccountKey(c.NS, c.Ledger, account, c.Unit), more) {
			return true
		}
	}
	return false
}

func (b *Book) moved(key string, more int64) bool {
	in, out := big.NewInt(more), big.NewInt(more)
	for _, s := range b.Steps {
		if s.Version > 1 {
			continue
		}
		if AccountKey(s.NS, s.Ledger, s.To, s.Unit) == key {
			in.Add(in, big.NewInt(s.Amount))
		}
		if AccountKey(s.NS, s.Ledger, s.From, s.Unit) == key {
			out.Add(out, big.NewInt(s.Amount))
		}
	}
	half := big.NewInt(Half)
	return in.Cmp(half) > 0 || out.Cmp(half) > 0
}

// mayBeUnread is whether a total may say that it is not ready: if one of its accounts is outside of the bounds. It must
// not give a wrong number then either, and the other accounts of it have theirs.
func (b *Book) mayBeUnread(ledger, total string) bool {
	t := b.Rules.total(ledger, total)
	if t == nil {
		return false
	}
	for key := range balances(b.Steps, every) {
		if f := strings.SplitN(key, " ", 4); f[1] == ledger && kindOf(f[2]) == t.On && b.moved(key, 0) {
			return true
		}
	}
	return false
}

// of are the steps of a transfer.
func (b *Book) of(ns, ledger string, id int) (steps []Step) {
	for _, s := range b.Steps {
		if s.NS == ns && s.Ledger == ledger && s.ID == id {
			steps = append(steps, s)
		}
	}
	return steps
}

// state is where a transfer is after these steps: none, pending, settled, failed or returned.
func state(steps []Step) string {
	if len(steps) == 0 {
		return "none"
	}
	last := steps[len(steps)-1]
	if last.State == "returned" && last.Left > 0 {
		return "settled"
	}
	return last.State
}

func over(state string) bool { return state == "failed" || state == "returned" }

func left(steps []Step) int64 {
	if state(steps) != "settled" {
		return 0
	}
	n := steps[0].Amount
	for _, s := range steps {
		if s.State == "returned" {
			n -= s.Moved
		}
	}
	return n
}

// refusal is an answer that a ledger may give, and the law that asks for it.
type refusal struct {
	law  int
	says string
}

// try is what the laws say to a command: the step that it takes, or why it may be refused, each reason
// that there is. A repeat takes no step and has no reason. With free the ledger may refuse it as well.
func (b *Book) try(c Command, now time.Time) (step *Step, why []refusal, free bool) {
	if c.Step == "post" {
		return b.tryPost(c, now)
	}
	return b.tryLater(c, now)
}

func (b *Book) tryPost(c Command, now time.Time) (*Step, []refusal, bool) {
	if was := b.of(c.NS, c.Ledger, c.ID); len(was) > 0 { // law 2
		if differs := c.differs(was[0]); len(differs) > 0 {
			return nil, []refusal{{2, fmt.Sprintf("mismatch of t%d: %v", c.ID, differs)}}, false
		}
		return nil, nil, false
	}
	var why []refusal
	if c.Amount <= 0 || c.From == c.To {
		why = append(why, refusal{3, "invalid"})
	}
	if c.Replaces != 0 {
		if at := state(b.of(c.NS, c.Ledger, c.Replaces)); !over(at) {
			why = append(why, refusal{9, fmt.Sprintf("t%d is %s, not replaced, 0 left of 0", c.Replaces, at)})
		} else if by := b.replacement(c); by != 0 {
			why = append(why, refusal{9, fmt.Sprintf("t%d is replaced by t%d", c.Replaces, by)})
		}
	}
	free := c.Amount > 0 && b.outside(c, c.Amount)
	if least, ok := b.Rules.Min[c.Ledger+" "+kindOf(c.From)]; ok { // law 4
		has := &b.balance(c.NS, c.Ledger, c.From, c.Unit)[0]
		if rest := new(big.Int).Sub(has, big.NewInt(c.Amount)); rest.Cmp(big.NewInt(least)) < 0 {
			why = append(why, refusal{4, fmt.Sprintf("%s %s %q has %v, not %d above %d", c.Ledger, c.From, c.Unit, has, c.Amount, least)})
		}
	}
	if len(why) > 0 {
		return nil, why, free
	}
	at := when(c.At, now)
	s := &Step{Command: c, Version: 1, State: "pending", Moved: c.Amount, Happened: at, CountsFrom: at, given: !c.At.IsZero()}
	if slices.Contains(b.Rules.Instant, c.Ledger+" "+c.Kind) {
		s.State = "settled"
	}
	return s, nil, free
}

func when(given, now time.Time) time.Time {
	if given.IsZero() {
		return now
	}
	return given
}

// differs are the fields in which a transfer is not the one that was posted.
func (c Command) differs(was Step) (fields []string) {
	differs := func(field string, is bool) {
		if is {
			fields = append(fields, field)
		}
	}
	differs("amount", c.Amount != was.Amount)
	differs("at", !c.sameDate(was))
	differs("from", kindOf(c.From) != kindOf(was.From))
	differs("from_id", numberOf(c.From) != numberOf(was.From))
	differs("memo", (c.Memo == nil) != (was.Memo == nil) || c.Memo != nil && *c.Memo != *was.Memo)
	differs("note", c.Note != was.Note)
	differs("replaces", c.Replaces != was.Replaces)
	differs("to", kindOf(c.To) != kindOf(was.To))
	differs("to_id", numberOf(c.To) != numberOf(was.To))
	differs("transfer", c.Kind != was.Kind)
	differs("unit", c.Unit != was.Unit)
	return fields
}

// sameDate: what is compared is what the caller asked, without a date that the ledger filled in.
func (c Command) sameDate(was Step) bool {
	if c.At.IsZero() {
		return !was.given
	}
	return was.given && c.At.Equal(was.Happened)
}

func kindOf(account string) string   { return strings.TrimRight(account, "0123456789") }
func numberOf(account string) string { return strings.TrimPrefix(account, kindOf(account)) }

// replacement is the live replacement of what c replaces, 0 for none: one that has not failed or come back in full (law 9).
func (b *Book) replacement(c Command) int {
	for _, s := range b.Steps {
		if s.Version == 1 && s.NS == c.NS && s.Ledger == c.Ledger && s.Replaces == c.Replaces && s.ID != c.ID && !over(state(b.of(s.NS, s.Ledger, s.ID))) {
			return s.ID
		}
	}
	return 0
}

var becomes = map[string]string{"settle": "settled", "fail": "failed", "return": "returned"}

func (b *Book) tryLater(c Command, now time.Time) (*Step, []refusal, bool) {
	was, to := b.of(c.NS, c.Ledger, c.ID), becomes[c.Step]
	for _, s := range was { // law 2: a transfer settles or fails once, and each return has an id
		if s.Version == 1 || s.State != to || s.Return != c.Return {
			continue
		}
		var fields []string
		if to == "returned" && c.Amount != s.Moved {
			fields = append(fields, "amount")
		}
		if !c.sameDate(s) {
			fields = append(fields, "at")
		}
		if c.Reason != s.Reason {
			fields = append(fields, "reason")
		}
		if len(fields) > 0 {
			return nil, []refusal{{2, fmt.Sprintf("mismatch of t%d, %s r%d: %v", c.ID, to, c.Return, fields)}}, false
		}
		return nil, nil, false
	}
	at, amount, from := state(was), int64(0), "pending" // law 3
	if len(was) > 0 {
		amount = was[0].Amount
	}
	refused := refusal{3, fmt.Sprintf("t%d is %s, not %s, 0 left of 0", c.ID, at, to)}
	if to == "returned" {
		from, amount = "settled", c.Amount
		refused.says = fmt.Sprintf("t%d is %s, not returned, %d left of %d", c.ID, at, left(was), c.Amount)
	}
	var why []refusal
	if amount <= 0 && to == "returned" {
		why = append(why, refusal{3, "invalid"})
	}
	if at != from || to == "returned" && amount > left(was) {
		why = append(why, refused)
	}
	if len(why) > 0 {
		return nil, why, false
	}
	s := was[0]
	last := was[len(was)-1]
	s.Version, s.State, s.Moved, s.Happened, s.given = last.Version+1, to, amount, when(c.At, now), !c.At.IsZero()
	s.CountsFrom = s.Happened
	if last.CountsFrom.After(s.Happened) { // no step counts from before the one before it
		s.CountsFrom = last.CountsFrom
	}
	s.Reason = c.Reason
	if to == "returned" {
		s.Return, s.Left = c.Return, left(was)-amount
		s.Returned = s.Amount - s.Left
	}
	return &s, nil, b.outside(s.Command, 0) // law 5: nothing else stops it
}

// changes are what the steps do to a yearly total (law 8), each with the account and unit and the year.
type change struct {
	step              int // its place, from 1
	account, unit     string
	year              int
	counted, takenOff int64
}

func (b *Book) changes(t Total, ns string, known int) (out []change) {
	zone := b.Zone(t.Zone)
	years := map[int]int{} // in which a transfer was counted
	for i, s := range b.Steps[:min(known, len(b.Steps))] {
		if s.NS != ns || s.Ledger != t.Ledger || kindOf(s.To) != t.On || !slices.Contains(t.Transfers, s.Kind) {
			continue
		}
		c := change{step: i + 1, account: s.To, unit: s.Unit}
		counts := s.State == t.Step || s.State == "settled" && s.Version == 1 // which is both at once
		year, counted := years[s.ID]
		switch {
		case counts:
			c.year, c.counted = s.CountsFrom.In(zone).Year(), s.Moved
			years[s.ID] = c.year
		case counted && over(s.State): // also a part that came back
			c.year, c.takenOff = year, s.Moved
		default:
			continue
		}
		out = append(out, c)
	}
	return out
}

type yearOf struct {
	account, unit string
	year          int
}

// totals are the sums of the changes.
func (b *Book) totals(t Total, ns string, known int) map[yearOf][2]*big.Int {
	out := map[yearOf][2]*big.Int{}
	for _, c := range b.changes(t, ns, known) {
		of := yearOf{c.account, c.unit, c.year}
		if out[of][0] == nil {
			out[of] = [2]*big.Int{new(big.Int), new(big.Int)}
		}
		out[of][0].Add(out[of][0], big.NewInt(c.counted))
		out[of][1].Add(out[of][1], big.NewInt(c.takenOff))
	}
	return out
}
