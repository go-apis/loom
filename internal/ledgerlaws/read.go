package ledgerlaws

import (
	"fmt"
	"math"
	"math/big"
	"slices"
	"strings"
	"time"
)

// Read is a question to the ledgers. By and After are places in the order of the steps: By is how many of them
// were known then, and -1 for all, and After is the last one of the page before.
type Read struct {
	What, NS, Ledger, Account, Unit, Total string
	ID, Year, By, After, Limit             int
	Least                                  int64
	At                                     time.Time
}

// Reads are the questions that there are. The last two are answered with "sound" by a ledger in which nothing is wrong.
var Reads = []string{"balance", "balanceat", "statement", "transfer", "total", "totals", "changes", "pending", "overdrawn", "verify", "rebuild"}

// lawOf is the law that a wrong answer breaks.
func (r *Read) lawOf() int {
	switch r.What {
	case "total", "totals", "changes":
		return 8
	case "pending", "transfer":
		return 3
	case "overdrawn":
		return 4
	}
	return 7
}

// answer is what a ledger has to answer.
func (b *Book) answer(r Read) string {
	key := AccountKey(r.NS, r.Ledger, r.Account, r.Unit)
	known := len(b.Steps)
	if r.By >= 0 {
		known = min(known, r.By)
	}
	var lines []string
	line := func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	switch r.What {
	case "balance":
		line("%v", b.balance(r.NS, r.Ledger, r.Account, r.Unit))
	case "balanceat":
		s := balances(b.Steps, func(i int, s Step) bool { return i < known && !s.CountsFrom.After(r.At) })[key]
		if s == nil {
			s = &sums{}
		}
		if !s.fits() {
			return "too large"
		}
		line("%v", s)
	case "statement":
		for i, s := range b.Steps {
			payer, receiver := s.moves()
			for _, side := range []struct {
				account string
				by      [4]int64
			}{{s.From, payer}, {s.To, receiver}} {
				if i+1 > r.After && len(lines) < r.Limit && s.NS == r.NS && s.Ledger == r.Ledger && side.account == r.Account && (r.Unit == "" || r.Unit == s.Unit) {
					line("%d: t%d v%d %s %v %q at %s counts from %s", i+1, s.ID, s.Version, s.State, side.by, s.Unit, Date(s.Happened), Date(s.CountsFrom))
				}
			}
		}
	case "transfer":
		for i, s := range b.Steps {
			if s.NS == r.NS && s.Ledger == r.Ledger && s.ID == r.ID {
				line("%d: %s", i+1, s)
			}
		}
		if len(lines) > 0 {
			was := b.of(r.NS, r.Ledger, r.ID)
			back := int64(0)
			for _, s := range was {
				if s.State == "returned" {
					back += s.Moved
				}
			}
			line("%s, returned %d, left %d", state(was), back, left(was))
		}
	case "total", "totals":
		t := b.Rules.total(r.Ledger, r.Total)
		if t == nil {
			return "no such total"
		}
		all := b.totals(*t, r.NS, known)
		if r.What == "total" {
			n, ok := all[yearOf{r.Account, r.Unit, r.Year}]
			if !ok {
				return "0 0 0"
			}
			return fmt.Sprintf("%v %v %v", n[0], n[1], new(big.Int).Sub(n[0], n[1]))
		}
		for of, n := range all { // on all pages, in any order
			net := new(big.Int).Sub(n[0], n[1])
			if of.year == r.Year && (r.Unit == "" || r.Unit == of.unit) && net.Cmp(big.NewInt(r.Least)) >= 0 {
				line("%s %q %v %v %v", of.account, of.unit, n[0], n[1], net)
			}
		}
		slices.Sort(lines)
	case "changes":
		t := b.Rules.total(r.Ledger, r.Total)
		if t == nil {
			return "no such total"
		}
		for _, c := range b.changes(*t, r.NS, math.MaxInt) {
			if c.year == r.Year && c.step > r.After && len(lines) < r.Limit {
				s := b.Steps[c.step-1]
				line("%d: t%d v%d %s %s %q %d %d at %s counts from %s", c.step, s.ID, s.Version, s.State, c.account, c.unit, c.counted, c.takenOff, Date(s.Happened), Date(s.CountsFrom))
			}
		}
	case "pending":
		for i, s := range b.Steps {
			if s.Version == 1 && i+1 > r.After && len(lines) < r.Limit && state(b.of(s.NS, s.Ledger, s.ID)) == "pending" {
				line("%d: %s %s %s>%s %d %q at %s", i+1, s.transfer(), s.Kind, s.From, s.To, s.Amount, s.Unit, Date(s.Happened))
			}
		}
	case "overdrawn":
		for key, s := range balances(b.Steps, every) {
			f := strings.SplitN(key, " ", 4)
			if least, ok := b.Rules.Min[f[1]+" "+kindOf(f[2])]; ok && s[0].Cmp(big.NewInt(least)) < 0 {
				line("%s %v %v %d", key, &s[0], &s[1], least)
			}
		}
		slices.Sort(lines)
	default:
		return "sound"
	}
	return strings.Join(lines, "\n")
}

func (r *Rules) total(ledger, name string) *Total {
	for i := range r.Totals {
		if r.Totals[i].Ledger == ledger && r.Totals[i].Name == name {
			return &r.Totals[i]
		}
	}
	return nil
}
