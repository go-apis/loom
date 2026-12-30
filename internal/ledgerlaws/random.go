package ledgerlaws

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"
)

// Limits are what a store can take.
type Limits struct {
	// Clients is how many processes may use it, 1 for one.
	Clients int
	// Alone leaves out calls at the same moment, dispatches that are cut off, clocks that go back and the service without a ledger.
	Alone bool
	// NoNUL leaves out the character U+0000, which PostgreSQL has in no JSON and no text, so no event of Loom may have it there.
	NoNUL bool
}

// Random is a case of its own for each seed.
func Random(seed uint64, zones []string, zone func(string) *time.Location, l Limits) *Case {
	g := &generator{Rand: rand.New(rand.NewPCG(seed, 14)), zones: zones, limits: l, serial: 1}
	g.c = &Case{Rules: g.rules()}
	g.book = &Book{Rules: &g.c.Rules, Zone: zone, Plain: map[int][]int64{}}
	g.now = g.newYear().Add(-time.Duration(g.IntN(72)) * time.Hour)
	if g.now.Year() < 2000 { // for the clock itself, on which simulated time begins then
		g.now = g.now.AddDate(100, 0, 0)
	}
	var story []func(*generator) Command
	switch g.IntN(3) {
	case 0:
		story = g.replaced()
	case 1:
		story = g.spent()
	}
	for range 12 + g.IntN(24) {
		g.move()
		if len(story) > 0 && !g.one(3) {
			g.now = g.now.Add(time.Second)
			g.c.Moves = append(g.c.Moves, Move{Now: g.now, Calls: []Call{{Do: []Command{g.ask(story[0](g))}}}})
			story = story[1:]
		}
	}
	return g.c
}

// replaced is a payment that fails, is replaced, and whose replacement comes back in part. It and spent are rows of steps that chance alone
// seldom makes. Between them it does whatever else it does, also to these transfers.
func (g *generator) replaced() []func(*generator) Command {
	var first, second Command
	later := func(of *Command, step string) func(*generator) Command {
		return func(g *generator) Command {
			c := Command{Step: step, NS: of.NS, Ledger: of.Ledger, ID: of.ID, At: g.date()}
			if step == "return" {
				c.Return, c.Amount = 1, 1+g.Int64N(of.Amount-1)
			}
			return c
		}
	}
	again := func(g *generator) Command { return g.instead(Step{Command: first}) }
	return []func(*generator) Command{
		func(g *generator) Command {
			first = g.post()
			first.Kind, first.From, first.To, first.Amount = "Give", "maker1", "hand1", 2+g.Int64N(12)
			return first
		},
		later(&first, "fail"),
		func(g *generator) Command {
			second = again(g)
			second.Amount = first.Amount
			return second
		},
		later(&first, "settle"),
		later(&second, "settle"),
		later(&second, "return"),
		again,
	}
}

type generator struct {
	*rand.Rand
	zones  []string
	limits Limits
	c      *Case
	// book is what the case has come to, if all goes well and calls at one moment take turns as they are written
	book   *Book
	now    time.Time
	serial int // of the transfer to come
	asked  []Command
	big    bool
}

func pick[T any](g *generator, of []T) T { return of[g.IntN(len(of))] }

func (g *generator) one(in int) bool { return g.IntN(in) == 0 }

func (g *generator) rules() Rules {
	r := Rules{Min: map[string]int64{}}
	g.big = g.one(6)
	for _, ledger := range Ledgers {
		for _, kind := range []string{"Give", "Lend", "Put", "Take"} {
			if g.one(3) {
				r.Instant = append(r.Instant, ledger+" "+kind)
			}
		}
		for _, account := range Accounts {
			if account == "hand" && g.one(2) || g.one(12) {
				r.Min[ledger+" "+account] = pick(g, []int64{0, 0, 1, 5})
			}
		}
		for i := range g.IntN(3) {
			t := Total{Ledger: ledger, Name: []string{"earned", "paid"}[i], On: "hand", Step: pick(g, []string{"pending", "settled"}), Zone: pick(g, g.zones)}
			for _, kind := range []string{"Give", "Lend", "Take"} {
				if !g.one(3) {
					t.Transfers = append(t.Transfers, kind)
				}
			}
			if len(t.Transfers) == 0 {
				t.On, t.Transfers = "box", []string{"Put"}
			}
			r.Totals = append(r.Totals, t)
		}
	}
	return r
}

// newYear is a moment close to one in the zone of a total: a microsecond, some minutes or some hours from it.
func (g *generator) newYear() time.Time {
	loc := time.UTC
	if len(g.c.Rules.Totals) > 0 {
		loc = g.book.Zone(pick(g, g.c.Rules.Totals).Zone)
	}
	year := 1901 + g.IntN(299)
	if g.one(3) { // where the zones have changed most
		year = 1901 + g.IntN(130)
	}
	at := time.Date(year, 1, 1, 0, 0, 0, 0, loc)
	return at.Add(pick(g, []time.Duration{0, 0, -time.Microsecond, time.Microsecond, -time.Second, 20 * time.Minute, -20 * time.Minute, time.Hour, -time.Hour, 5 * time.Hour, -14 * time.Hour})).UTC()
}

// date is one that a caller gives, or none.
func (g *generator) date() time.Time {
	var at time.Time
	switch g.IntN(6) {
	case 0, 1:
		return at
	case 2:
		at = g.now.Add(time.Duration(g.IntN(200)-100) * time.Hour)
	case 3:
		if len(g.asked) > 0 { // one that is there already
			at = pick(g, g.asked).At
		}
	case 4:
		at = g.now // which is also what the ledger fills in
	}
	if at.IsZero() {
		at = g.newYear()
	}
	return g.elsewhere(at)
}

// elsewhere is the same moment on another clock.
func (g *generator) elsewhere(at time.Time) time.Time {
	if at.IsZero() || g.one(2) {
		return at.UTC()
	}
	minutes := pick(g, []int{-12 * 60, -5 * 60, -210, 60, 345, 14 * 60})
	return at.In(time.FixedZone("", minutes*60))
}

func (g *generator) text() string {
	text := pick(g, []string{"", "", "R01", "r01", "é", "e\u0301", "\u2028<&>\\\"'", "null", "\ufffd", "😀", " ", "a\nb", "%s $1 {id}", "\u007f\u0080", "\x00", strings.Repeat("long ", 60)})
	if g.limits.NoNUL {
		text = strings.ReplaceAll(text, "\x00", "")
	}
	return text
}

func (g *generator) amount() int64 {
	if g.big && g.one(4) {
		return pick(g, []int64{1 << 60, 1 << 61, Half - 1, Half, Half + 1, 1<<63 - 1})
	}
	if g.one(30) {
		return -int64(g.IntN(2))
	}
	return int64(1 + g.IntN(12))
}

func (g *generator) unit(ledger string) string {
	if ledger == "Coins" {
		return Coin
	}
	return pick(g, []string{"USD", "USD", "USD", "USD", "EUR", "usd", "Ünit 1", "\"'"})
}

func (g *generator) account(kind string) string {
	if kind == "box" {
		return kind
	}
	return fmt.Sprintf("%s%d", kind, 1+g.IntN(2))
}

func (g *generator) space() (ns, ledger string) {
	ns, ledger = "eu", "Cash"
	if g.one(5) {
		ns = "us"
	}
	if g.one(3) {
		ledger = "Coins"
	}
	return ns, ledger
}

func (g *generator) post() Command {
	c := Command{Step: "post", ID: g.serial, Kind: pick(g, []string{"Give", "Give", "Give", "Lend", "Put", "Take"}), At: g.date(), Note: g.text()}
	c.NS, c.Ledger = g.space()
	if g.serial++; g.one(6) {
		c.ID = 1 + g.IntN(g.serial) // maybe one that is there, or in another ledger
	}
	c.From, c.To, c.Amount, c.Unit = g.account(Kinds[c.Kind][0]), g.account(Kinds[c.Kind][1]), g.amount(), g.unit(c.Ledger)
	if c.From == c.To && !g.one(8) {
		c.To = map[string]string{"hand1": "hand2", "hand2": "hand1"}[c.From]
	}
	if least, ok := g.c.Rules.Min[c.Ledger+" "+kindOf(c.From)]; ok && !g.one(3) { // all that it may take, or one more
		has := &g.book.balance(c.NS, c.Ledger, c.From, c.Unit)[0]
		if has.IsInt64() && has.Int64() > least && has.Int64() < Half {
			c.Amount = has.Int64() - least + int64(g.IntN(2))
		}
	}
	if g.one(3) {
		memo := g.text()
		c.Memo = &memo
	}
	return c
}

// clash are two calls at the same moment of which only one can be done, whichever comes first: nil if there is no transfer yet.
func (g *generator) clash() []Call {
	if len(g.book.Steps) == 0 {
		return nil
	}
	s := pick(g, g.book.Steps[max(0, len(g.book.Steps)-1-g.IntN(12)):])
	was := g.book.of(s.NS, s.Ledger, s.ID)
	var cmds [2]Command
	for i := range cmds {
		c := Command{NS: s.NS, Ledger: s.Ledger, ID: s.ID, At: g.date()}
		switch at := state(was); {
		case at == "pending":
			c.Step = []string{"settle", "fail"}[i]
		case at == "settled":
			c.Step, c.Return, c.Amount = "return", 5+i, left(was)
		default:
			c = g.instead(s)
		}
		cmds[i] = c
	}
	var calls []Call
	for i, c := range cmds {
		calls = append(calls, Call{Client: i % g.limits.Clients, Do: []Command{g.ask(c)}})
	}
	return calls
}

// later is a step of a transfer that is there, most often one that it can take.
func (g *generator) later() Command {
	if len(g.book.Steps) == 0 {
		return g.post()
	}
	s := pick(g, g.book.Steps[max(0, len(g.book.Steps)-1-g.IntN(12)):])
	c := Command{NS: s.NS, Ledger: s.Ledger, ID: s.ID, At: g.date()}
	was := g.book.of(s.NS, s.Ledger, s.ID)
	switch at := state(was); {
	case g.one(8):
		c.Step = pick(g, []string{"settle", "fail", "return"})
	case at == "pending":
		c.Step = pick(g, []string{"settle", "settle", "fail"})
	case at == "settled":
		c.Step = "return"
	case g.one(3): // what is over takes no step any more
		c.Step = pick(g, []string{"settle", "fail", "return"})
	default:
		return g.instead(s)
	}
	if c.Step != "settle" {
		c.Reason = g.text()
	}
	if c.Step == "return" {
		c.Return, c.Amount = 1+g.IntN(4), left(was)
		if !g.one(3) && c.Amount > 1 {
			c.Amount = 1 + g.Int64N(c.Amount)
		}
		if g.one(8) {
			c.Amount++
		}
	}
	return c
}

// instead is a transfer in the place of another one, most often of one that is over.
func (g *generator) instead(s Step) Command {
	c := s.Command
	c.Replaces, c.ID, c.At = s.ID, g.serial, g.date()
	g.serial++
	if g.one(3) {
		c.Amount = g.amount()
	}
	return c
}

// again is a command that was asked already, as it was or with one thing changed.
func (g *generator) again() Command {
	if len(g.asked) == 0 {
		return g.post()
	}
	c := pick(g, g.asked[max(0, len(g.asked)-1-g.IntN(10)):])
	c.At = g.elsewhere(c.At)
	if !g.one(3) {
		return c
	}
	switch g.IntN(5) {
	case 0:
		c.At = g.date()
	case 1:
		if c.Step != "settle" && c.Step != "fail" {
			c.Amount = g.amount()
		}
	case 2:
		if c.Step == "post" {
			c.Note = g.text()
		} else if c.Step != "settle" {
			c.Reason = g.text()
		}
	case 3:
		if c.Step == "post" {
			c.Unit = g.unit(c.Ledger)
		}
	case 4:
		if c.Step == "post" {
			c.From = g.account(Kinds[c.Kind][0])
		}
	}
	return c
}

func (g *generator) command() Command {
	switch n := g.IntN(20); {
	case n < 7:
		return g.post()
	case n < 14:
		return g.later()
	case n < 17:
		return g.rival()
	}
	return g.again()
}

// rival is a second replacement of a transfer that has one, or takes the first one a step on: it is live until it failed or came back in full.
func (g *generator) rival() Command {
	for _, s := range slices.Backward(g.book.Steps) {
		if s.Version > 1 || s.Replaces == 0 {
			continue
		}
		was := g.book.of(s.NS, s.Ledger, s.ID)
		c := Command{NS: s.NS, Ledger: s.Ledger, ID: s.ID, At: g.date()}
		switch at := state(was); {
		case at == "pending" && g.one(2):
			c.Step = "settle"
			return c
		case at == "settled" && left(was) == s.Amount && s.Amount > 1 && !g.one(3):
			c.Step, c.Return, c.Amount = "return", 1, 1+g.Int64N(s.Amount-1)
			return c
		}
		for _, first := range g.book.of(s.NS, s.Ledger, s.Replaces)[:1] {
			return g.instead(first)
		}
	}
	return g.later()
}

// spent is money that an account with a minimum receives, and then pays out down to it, or to one less.
func (g *generator) spent() []func(*generator) Command {
	var in Command
	least := pick(g, []int64{0, 1, 5})
	pays := func(more int64) func(*generator) Command {
		return func(g *generator) Command {
			c := g.post()
			c.NS, c.Ledger, c.Unit, c.Kind, c.From, c.To = in.NS, in.Ledger, in.Unit, "Put", in.To, "box"
			if has := &g.book.balance(c.NS, c.Ledger, c.From, c.Unit)[0]; has.IsInt64() && has.Int64() > least && has.Int64() < Half {
				c.Amount = has.Int64() - least + more
			}
			return c
		}
	}
	ledger := pick(g, Ledgers)
	g.c.Rules.Min[ledger+" hand"] = least
	return []func(*generator) Command{
		func(g *generator) Command {
			in = g.post()
			in.Ledger, in.Unit = ledger, g.unit(ledger)
			in.Kind, in.From, in.To, in.Amount = "Give", "maker2", "hand2", 6+g.Int64N(12)
			return in
		},
		func(g *generator) Command {
			return Command{Step: "settle", NS: in.NS, Ledger: in.Ledger, ID: in.ID, At: g.date()}
		},
		pays(1),
		pays(0),
	}
}

// ask notes that a command is asked, and what becomes of it.
func (g *generator) ask(cmd Command) Command {
	g.asked = append(g.asked, cmd)
	if next, _, _ := g.book.dispatch([]Command{cmd}, g.now); next != nil {
		g.book.Steps = next.Steps
	}
	return cmd
}

func (g *generator) dispatch() Call {
	c := Call{Client: g.IntN(g.limits.Clients)}
	for {
		c.Do = append(c.Do, g.ask(g.command()))
		if !g.one(4) {
			break
		}
	}
	if !g.limits.Alone && g.one(9) {
		c.Cut = Cut{How: pick(g, []string{"fail", "crash", "crash", "lost"}), At: 1 + g.IntN(18*len(c.Do))}
		if c.Cut.How == "lost" {
			c.Cut.At = 0
		}
	}
	return c
}

func (g *generator) read() Call {
	r := &Read{What: pick(g, Reads), By: -1, Limit: 1 + g.IntN(12)}
	if r.What == "rebuild" && !g.one(4) {
		r.What = "transfer"
	}
	call := Call{Client: g.IntN(g.limits.Clients), Read: r}
	if r.What == "pending" || r.What == "overdrawn" || r.What == "verify" || r.What == "rebuild" {
		return call
	}
	r.NS, r.Ledger = g.space()
	r.Account, r.Unit, r.ID = g.account(pick(g, []string{"hand", "hand", "maker", "box"})), g.unit(r.Ledger), 1+g.IntN(g.serial)
	if len(g.book.Steps) > 0 && !g.one(6) {
		s := pick(g, g.book.Steps)
		r.NS, r.Ledger, r.Account, r.Unit, r.ID = s.NS, s.Ledger, pick(g, []string{s.From, s.To}), s.Unit, s.ID
	}
	if g.one(2) {
		r.By = g.IntN(len(g.book.Steps) + 1)
	}
	if g.one(3) {
		r.After = g.IntN(len(g.book.Steps) + 1)
	}
	switch r.What {
	case "balanceat":
		if r.At = g.date(); r.At.IsZero() {
			r.At = g.now
		}
	case "total", "totals", "changes":
		totals := g.c.Rules.Totals
		if len(totals) == 0 {
			r.What = "balance"
			return call
		}
		t := pick(g, totals)
		r.Ledger, r.Total, r.Year = t.Ledger, t.Name, g.now.Year()
		if changes := g.book.changes(t, r.NS, len(g.book.Steps)); len(changes) > 0 {
			c := pick(g, changes)
			r.Account, r.Unit, r.Year = c.account, c.unit, c.year
		}
		if kindOf(r.Account) != t.On {
			r.Account = g.account(t.On)
		}
		if t.Ledger == "Coins" {
			r.Unit = Coin
		}
		if r.What != "total" {
			r.Unit = ""
		}
		if r.What == "totals" {
			r.Least = int64(g.IntN(3))
		}
	}
	return call
}

func (g *generator) move() {
	g.now = g.now.Add(time.Duration(g.IntN(90*60)) * time.Second).Truncate(time.Microsecond)
	if !g.limits.Alone && g.one(20) {
		g.now = g.now.Add(-2 * time.Second) // a clock that steps back
	}
	m := Move{Now: g.now}
	switch n := g.IntN(20); {
	case n < 5:
		m.Calls = []Call{g.read()}
	case n < 7 && !g.limits.Alone:
		p := &Plain{What: pick(g, Plains), ID: 1 + g.IntN(2), Amount: int64(1 + g.IntN(9))}
		if len(g.book.Plain[p.ID]) == 0 && !g.one(5) { // the others have little to do then
			p.What = pick(g, []string{"add", "planned"})
		}
		switch p.What {
		case "add", "planned":
			g.book.Plain[p.ID] = append(g.book.Plain[p.ID], p.Amount)
		case "delete":
			g.book.Plain[p.ID] = nil
		}
		m.Calls = []Call{{Plain: p}}
	case n < 12 && !g.limits.Alone:
		m.Overlap, m.Order = true, uint64(g.IntN(1000))
		more := 2 + g.IntN(3)
		if g.one(2) {
			m.Calls = g.clash()
			more = max(more-len(m.Calls), 0)
		}
		for range more {
			if g.one(5) {
				m.Calls = append(m.Calls, g.read())
				continue
			}
			call := g.dispatch()
			if len(m.Calls) > 0 && m.Calls[len(m.Calls)-1].Do != nil && g.one(4) { // the same again, at the same moment
				call.Do = m.Calls[len(m.Calls)-1].Do
			}
			m.Calls = append(m.Calls, call)
		}
	default:
		m.Calls = []Call{g.dispatch()}
	}
	g.c.Moves = append(g.c.Moves, m)
	if call := m.Calls[0]; !m.Overlap && call.Cut.How != "" && !g.one(4) {
		call.Cut = Cut{} // the caller does not know, and asks again
		g.c.Moves = append(g.c.Moves, Move{Now: g.now, Calls: []Call{call}})
	}
}
