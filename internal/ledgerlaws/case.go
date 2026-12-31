package ledgerlaws

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Case is what is done to the ledgers of an empty store. Its text (String) is read again by Parse:
//
//	min Cash hand 5
//	instant Cash Take
//	total Cash earned on hand pending America/New_York Give,Lend
//	2031-12-31T23:00:00Z c0 post eu Cash t1 Give maker1 hand1 500 "USD" note="x" + settle eu Cash t1 at=2032-01-01T09:00:00+09:00
//	2031-12-31T23:00:01Z overlap 77
//	| c0 crash@7 return eu Cash t1 r1 200 reason="R01"
//	| c1 read total ns=eu ledger=Cash account=hand1 unit="USD" total=earned year=2031
//	2031-12-31T23:00:02Z c0 plain add 1 5
//
// A line is one call at that time of the service, and the lines after an overlap are calls at the same moment. The number of the overlap
// decides in which order the calls send their statements. c0 is the client that calls. Commands with a + between them are one dispatch.
type Case struct {
	Rules Rules
	Moves []Move
}

// Move is a call, or several at the same moment.
type Move struct {
	Now     time.Time
	Overlap bool
	Order   uint64
	Calls   []Call
}

// Call is one of: the commands of a dispatch, a question, or something that the service without a ledger does.
type Call struct {
	Client int
	Do     []Command
	Read   *Read
	Plain  *Plain
	Cut    Cut
}

// Plain is a call to a service that has no ledger: add an amount to a counter, add it again under the same idempotency key, plan to add it, run a
// plan to add it, read the counter, preview its deletion, or delete it.
type Plain struct {
	What   string
	ID     int
	Amount int64
}

// Plains are the calls that there are.
var Plains = []string{"add", "again", "plan", "planned", "read", "preview", "delete"}

// Cut ends a dispatch at one of its statements, counted from 1: the store answers with an error (fail), or the process of the client
// dies before it (crash). With lost the process dies after the commit, before anybody hears of it: after the first
// one that is that statement or a later one, and so the first of all for lost@0.
type Cut struct {
	How string
	At  int
}

func (c *Case) String() string {
	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	for _, name := range c.Rules.Instant {
		line("instant %s", name)
	}
	for _, name := range slices.Sorted(maps.Keys(c.Rules.Min)) {
		line("min %s %d", name, c.Rules.Min[name])
	}
	for _, t := range c.Rules.Totals {
		line("total %s %s on %s %s %s %s", t.Ledger, t.Name, t.On, t.Step, t.Zone, strings.Join(t.Transfers, ","))
	}
	for _, m := range c.Moves {
		now := m.Now.Format(time.RFC3339Nano)
		if !m.Overlap {
			line("%s %s", now, m.Calls[0])
			continue
		}
		line("%s overlap %d", now, m.Order)
		for _, call := range m.Calls {
			line("| %s", call)
		}
	}
	return b.String()
}

func (c Call) String() string {
	words := []string{fmt.Sprintf("c%d", c.Client)}
	if c.Cut.How != "" {
		words = append(words, fmt.Sprintf("%s@%d", c.Cut.How, c.Cut.At))
	}
	switch {
	case c.Read != nil:
		words = append(words, "read", c.Read.What)
		r := c.Read
		for _, f := range []struct {
			key, value string
			leave      bool
		}{
			{"ns", r.NS, r.NS == ""}, {"ledger", r.Ledger, r.Ledger == ""}, {"account", r.Account, r.Account == ""}, {"unit", strconv.Quote(r.Unit), r.Unit == ""},
			{"total", r.Total, r.Total == ""}, {"id", strconv.Itoa(r.ID), r.ID == 0}, {"year", strconv.Itoa(r.Year), r.Year == 0}, {"by", strconv.Itoa(r.By), r.By < 0},
			{"after", strconv.Itoa(r.After), r.After == 0}, {"limit", strconv.Itoa(r.Limit), r.Limit == 0}, {"least", strconv.FormatInt(r.Least, 10), r.Least == 0},
			{"at", r.At.Format(time.RFC3339Nano), r.At.IsZero()},
		} {
			if !f.leave {
				words = append(words, f.key+"="+f.value)
			}
		}
	case c.Plain != nil:
		words = append(words, "plain", c.Plain.What, strconv.Itoa(c.Plain.ID), strconv.FormatInt(c.Plain.Amount, 10))
	default:
		for i, cmd := range c.Do {
			if i > 0 {
				words = append(words, "+")
			}
			words = append(words, cmd.String())
		}
	}
	return strings.Join(words, " ")
}

func (c Command) String() string {
	words := []string{c.Step, c.NS, c.Ledger, fmt.Sprintf("t%d", c.ID)}
	switch c.Step {
	case "post":
		words = append(words, c.Kind, c.From, c.To, strconv.FormatInt(c.Amount, 10), strconv.Quote(c.Unit))
	case "return":
		words = append(words, fmt.Sprintf("r%d", c.Return), strconv.FormatInt(c.Amount, 10))
	}
	if !c.At.IsZero() {
		words = append(words, "at="+c.At.Format(time.RFC3339Nano))
	}
	if c.Replaces != 0 {
		words = append(words, fmt.Sprintf("replaces=t%d", c.Replaces))
	}
	if c.Note != "" {
		words = append(words, "note="+strconv.Quote(c.Note))
	}
	if c.Memo != nil {
		words = append(words, "memo="+strconv.Quote(*c.Memo))
	}
	if c.Reason != "" {
		words = append(words, "reason="+strconv.Quote(c.Reason))
	}
	return strings.Join(words, " ")
}

// words cuts a line at its spaces, but not at those in quotes, and takes the quotes away.
func words(line string) (out []string, err error) {
	word, begun := "", false
	for len(line) > 0 {
		switch {
		case line[0] == ' ':
			if begun {
				out = append(out, word)
			}
			word, begun, line = "", false, line[1:]
		case line[0] == '"':
			quoted, err := strconv.QuotedPrefix(line)
			if err != nil {
				return nil, fmt.Errorf("%w in %s", err, line)
			}
			text, err := strconv.Unquote(quoted)
			if err != nil {
				return nil, err
			}
			word, begun, line = word+text, true, line[len(quoted):]
		default:
			word, begun, line = word+line[:1], true, line[1:]
		}
	}
	if begun {
		out = append(out, word)
	}
	return out, nil
}

// reader takes the words of a line one after the other, and keeps the first thing that is wrong.
type reader struct {
	words []string
	err   error
}

func (r *reader) word() string {
	if len(r.words) == 0 {
		if r.err == nil {
			r.err = fmt.Errorf("a word is missing at the end")
		}
		return ""
	}
	w := r.words[0]
	r.words = r.words[1:]
	return w
}

func (r *reader) keep(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *reader) of(known ...string) string {
	w := r.word()
	if !slices.Contains(known, w) {
		r.keep(fmt.Errorf("%q is none of %q", w, known))
	}
	return w
}

func (r *reader) int64(prefix, word string) int64 {
	digits, ok := strings.CutPrefix(word, prefix)
	n, err := strconv.ParseInt(digits, 10, 64)
	if !ok || err != nil {
		r.keep(fmt.Errorf("%q is no number after %q", word, prefix))
	}
	return n
}

func (r *reader) number(prefix string) int { return int(r.int64(prefix, r.word())) }

func (r *reader) date(word string) time.Time {
	at, err := time.Parse(time.RFC3339Nano, word)
	r.keep(err)
	return at
}

// Parse reads the text of a case. A line that begins with # says nothing.
func Parse(text string) (*Case, error) {
	c := &Case{Rules: Rules{Min: map[string]int64{}}}
	for i, line := range strings.Split(text, "\n") {
		if line = strings.TrimSpace(line); line == "" || line[0] == '#' {
			continue
		}
		split, err := words(line)
		r := &reader{words: split, err: err}
		c.line(r)
		if r.err == nil && len(r.words) > 0 {
			r.err = fmt.Errorf("%q is too much", r.words)
		}
		if r.err != nil {
			return nil, fmt.Errorf("line %d, %s: %w", i+1, line, r.err)
		}
	}
	return c, nil
}

func (c *Case) line(r *reader) {
	switch first := r.word(); first {
	case "instant":
		c.Rules.Instant = append(c.Rules.Instant, r.of(Ledgers...)+" "+r.of("Give", "Lend", "Put", "Take"))
	case "min":
		name := r.of(Ledgers...) + " " + r.of(Accounts...)
		c.Rules.Min[name] = r.int64("", r.word())
	case "total":
		t := Total{Ledger: r.of(Ledgers...), Name: r.word()}
		r.of("on")
		t.On, t.Step, t.Zone, t.Transfers = r.of(Accounts...), r.of("pending", "settled"), r.word(), strings.Split(r.word(), ",")
		c.Rules.Totals = append(c.Rules.Totals, t)
	case "|":
		if len(c.Moves) == 0 || !c.Moves[len(c.Moves)-1].Overlap {
			r.keep(fmt.Errorf("it belongs to no overlap"))
			return
		}
		m := &c.Moves[len(c.Moves)-1]
		m.Calls = append(m.Calls, r.call())
	default:
		m := Move{Now: r.date(first)}
		if len(r.words) > 0 && r.words[0] == "overlap" {
			r.word()
			n, err := strconv.ParseUint(r.word(), 10, 64)
			r.keep(err)
			m.Overlap, m.Order = true, n
		} else {
			m.Calls = []Call{r.call()}
		}
		c.Moves = append(c.Moves, m)
	}
}

func (r *reader) call() (c Call) {
	c.Client = r.number("c")
	if len(r.words) > 0 {
		if how, at, ok := strings.Cut(r.words[0], "@"); ok {
			r.word()
			c.Cut = Cut{How: how, At: int(r.int64("", at))}
			if !slices.Contains([]string{"fail", "crash", "lost"}, how) {
				r.keep(fmt.Errorf("a dispatch is not cut by %q", how))
			}
		}
	}
	if len(r.words) > 0 && r.words[0] == "read" {
		r.word()
		c.Read = r.read()
		return c
	}
	if len(r.words) > 0 && r.words[0] == "plain" {
		r.word()
		c.Plain = &Plain{What: r.of(Plains...), ID: r.number(""), Amount: r.int64("", r.word())}
		return c
	}
	c.Do = append(c.Do, r.command())
	for r.err == nil && len(r.words) > 0 {
		r.of("+")
		c.Do = append(c.Do, r.command())
	}
	return c
}

func (r *reader) read() *Read {
	q := &Read{What: r.of(Reads...), By: -1}
	for r.err == nil && len(r.words) > 0 {
		key, value, _ := strings.Cut(r.word(), "=")
		switch key {
		case "ns":
			q.NS = value
		case "ledger":
			q.Ledger = value
		case "account":
			q.Account = value
		case "unit":
			q.Unit = value
		case "total":
			q.Total = value
		case "id":
			q.ID = int(r.int64("", value))
		case "year":
			q.Year = int(r.int64("", value))
		case "by":
			q.By = int(r.int64("", value))
		case "after":
			q.After = int(r.int64("", value))
		case "limit":
			q.Limit = int(r.int64("", value))
		case "least":
			q.Least = r.int64("", value)
		case "at":
			q.At = r.date(value)
		default:
			r.keep(fmt.Errorf("a question has no %q", key))
		}
	}
	return q
}

func (r *reader) command() (c Command) {
	c.Step, c.NS, c.Ledger, c.ID = r.of("post", "settle", "fail", "return"), r.word(), r.of(Ledgers...), r.number("t")
	switch c.Step {
	case "post":
		c.Kind, c.From, c.To = r.of("Give", "Lend", "Put", "Take"), r.word(), r.word()
		if kinds := Kinds[c.Kind]; r.err == nil && (kindOf(c.From) != kinds[0] || kindOf(c.To) != kinds[1]) {
			r.keep(fmt.Errorf("%s does not go from %s to %s", c.Kind, c.From, c.To))
		}
		c.Amount, c.Unit = r.int64("", r.word()), r.word()
	case "return":
		c.Return, c.Amount = r.number("r"), r.int64("", r.word())
	}
	for r.err == nil && len(r.words) > 0 && r.words[0] != "+" {
		key, value, _ := strings.Cut(r.word(), "=")
		switch key {
		case "at":
			c.At = r.date(value)
		case "replaces":
			c.Replaces = int(r.int64("t", value))
		case "note":
			c.Note = value
		case "memo":
			c.Memo = &value
		case "reason":
			c.Reason = value
		default:
			r.keep(fmt.Errorf("a command has no %q", key))
		}
	}
	return c
}

// Alone turns the case into one for a store that has one caller, who is never cut off, and no service without a ledger.
func (c *Case) Alone() {
	var moves []Move
	for _, m := range c.Moves {
		if n := len(moves); n > 0 && m.Now.Before(moves[n-1].Now) {
			m.Now = moves[n-1].Now
		}
		for _, call := range m.Calls {
			if call.Client, call.Cut = 0, (Cut{}); call.Plain == nil {
				moves = append(moves, Move{Now: m.Now, Calls: []Call{call}})
			}
		}
	}
	c.Moves = moves
}
