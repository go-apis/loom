package ledgerlaws

import (
	"maps"
	"slices"
	"time"
)

// Shrink makes a case shorter for as long as it still breaks the law, or until the time is over. broken says which law a case breaks, nil for none.
// It gives a case away for one that breaks another law only where the first one was law 10, which is what there is
// to say of calls at one moment. If one of them breaks a law alone, that is the law.
//
// Calls one after the other take more words than the same at one moment, and are tried all the same, as they may lead to
// less. What it answers is the shortest case of all that it saw break the law that it ends with.
func Shrink(c *Case, found *Break, until time.Time, broken func(*Case) *Break) (*Case, *Break) {
	s := &shrinker{best: c, found: found, least: c, leastFound: found, until: until, broken: broken}
	if n := found.Move; n < len(c.Moves) { // what came later has not even been done
		s.try(&Case{Rules: c.Rules, Moves: c.Moves[:n]})
	}
	if at := len(s.best.Moves) - 1; at >= 0 && s.best.Moves[at].Overlap {
		s.split(at)
	}
	for size := -1; size != s.size() && !s.over(); {
		size = s.size()
		s.moves()
		s.calls()
		s.commands()
		s.rules()
	}
	return s.least, s.leastFound
}

type shrinker struct {
	best  *Case // to go on from
	found *Break
	// least is the shortest that broke the law of found.
	least      *Case
	leastFound *Break
	until      time.Time
	broken     func(*Case) *Break
}

func (s *shrinker) over() bool { return time.Now().After(s.until) }

func (s *shrinker) size() int { return len(s.best.String()) }

func (s *shrinker) try(c *Case) bool {
	if s.over() || len(c.Moves) == 0 {
		return false
	}
	found := s.broken(c)
	if found == nil || found.Law != s.found.Law && s.found.Law != 10 {
		return false
	}
	if s.best, s.found = c, found; found.Law != s.leastFound.Law || len(c.String()) <= len(s.least.String()) {
		s.least, s.leastFound = c, found
	}
	return true
}

// moves leaves out as many moves as it can: half of them at once, then a quarter, and so on.
func (s *shrinker) moves() {
	for n := (len(s.best.Moves) + 1) / 2; n > 0; n /= 2 {
		for at := len(s.best.Moves) - n; at > -n; at -= n {
			from := max(at, 0)
			if to := min(at+n, len(s.best.Moves)); from < to {
				s.try(&Case{Rules: s.best.Rules, Moves: slices.Delete(slices.Clone(s.best.Moves), from, to)})
			}
		}
	}
}

// change tries a case in which one move is another one, or several.
func (s *shrinker) change(at int, moves ...Move) bool {
	return s.try(&Case{Rules: s.best.Rules, Moves: slices.Replace(slices.Clone(s.best.Moves), at, at+1, moves...)})
}

// split makes the calls of an overlap one after the other.
func (s *shrinker) split(at int) bool {
	var turns []Move
	for _, call := range s.best.Moves[at].Calls {
		turns = append(turns, Move{Now: s.best.Moves[at].Now, Calls: []Call{call}})
	}
	return s.change(at, turns...)
}

// calls has fewer calls at the same moment, or none.
func (s *shrinker) calls() {
	for at := len(s.best.Moves) - 1; at >= 0; at-- {
		m := s.best.Moves[at]
		if !m.Overlap {
			continue
		}
		if s.split(at) {
			continue
		}
		for i := len(m.Calls) - 1; i >= 0 && len(m.Calls) > 2; i-- {
			less := m
			less.Calls = slices.Delete(slices.Clone(m.Calls), i, i+1)
			for order := range uint64(6) { // the others may now need another one
				if less.Order = order; order == 0 {
					less.Order = m.Order
				}
				if s.change(at, less) {
					m = less
					break
				}
			}
		}
	}
}

// commands leaves out commands and all that they need not say.
func (s *shrinker) commands() {
	for at := range s.best.Moves {
		for i := range s.best.Moves[at].Calls {
			call := func(change func(*Call)) bool {
				m := s.best.Moves[at]
				m.Calls = slices.Clone(m.Calls)
				m.Calls[i].Do = slices.Clone(m.Calls[i].Do)
				was := m.Calls[i].String()
				if change(&m.Calls[i]); m.Calls[i].String() == was {
					return false
				}
				return s.change(at, m)
			}
			for n := len(s.best.Moves[at].Calls[i].Do) - 1; n >= 0; n-- {
				if len(s.best.Moves[at].Calls[i].Do) > 1 {
					call(func(c *Call) { c.Do = slices.Delete(c.Do, n, n+1) })
				}
			}
			call(func(c *Call) { c.Cut = Cut{} })
			call(func(c *Call) { c.Client = 0 })
			for n := range s.best.Moves[at].Calls[i].Do {
				call(func(c *Call) {
					cmd := &c.Do[n]
					cmd.At, cmd.Note, cmd.Memo, cmd.Reason = time.Time{}, "", nil, ""
				})
				for _, change := range []func(*Command){
					func(c *Command) { c.At = time.Time{} },
					func(c *Command) { c.At = c.At.UTC() },
					func(c *Command) { c.Note = "" },
					func(c *Command) { c.Memo = nil },
					func(c *Command) { c.Reason = "" },
					func(c *Command) { c.Replaces = 0 },
					func(c *Command) {
						if c.Ledger == "Cash" && c.Step == "post" {
							c.Unit = "USD"
						}
					},
					func(c *Command) { c.Amount = min(c.Amount, 1) },
					func(c *Command) { c.Amount = min(c.Amount, 5) },
				} {
					call(func(c *Call) { change(&c.Do[n]) })
				}
			}
		}
	}
}

// rules declares less.
func (s *shrinker) rules() {
	try := func(change func(*Rules)) {
		r := s.best.Rules
		r.Instant, r.Min, r.Totals = slices.Clone(r.Instant), maps.Clone(r.Min), slices.Clone(r.Totals)
		change(&r)
		s.try(&Case{Rules: r, Moves: s.best.Moves})
	}
	for i := len(s.best.Rules.Totals) - 1; i >= 0; i-- {
		if !slices.ContainsFunc(s.best.Moves, func(m Move) bool { // that a question names no total is no break
			return slices.ContainsFunc(m.Calls, func(c Call) bool { return c.Read != nil && c.Read.Total != "" })
		}) {
			try(func(r *Rules) { r.Totals = slices.Delete(r.Totals, i, i+1) })
		}
	}
	for i := len(s.best.Rules.Instant) - 1; i >= 0; i-- {
		try(func(r *Rules) { r.Instant = slices.Delete(r.Instant, i, i+1) })
	}
	for _, name := range slices.Sorted(maps.Keys(s.best.Rules.Min)) {
		try(func(r *Rules) { delete(r.Min, name) })
	}
}
