package ledgerlaws

import (
	"fmt"
	"maps"
	"math/big"
	"slices"
	"strings"
	"time"
)

// Laws are the headings of specs/loom-ledger-laws.md. 0 is for what is wrong and breaks none of them.
var Laws = map[int]string{
	0:  "No law covers this",
	1:  "Money only moves",
	2:  "A transfer counts once",
	3:  "Only the steps in the picture happen",
	4:  "A minimum holds",
	5:  "What has happened outside is always recorded",
	6:  "All or nothing",
	7:  "History stays",
	8:  "A yearly total is right or says that it is not ready",
	9:  "A payment is replaced once",
	10: "Turns do not matter",
	11: "Nobody else notices",
}

// Store has the ledgers that a case declares, and a service without one beside them.
type Store interface {
	// Do makes the calls of a move, at the same moment if they are more than one, and answers when all have ended.
	Do(Move) []Result
	// State is what the store has now. No call is under way.
	State() *State
}

// Result is what a caller was told.
type Result struct {
	// Says is "done", or why it was refused in the words of the model, or the answer to a question. place is the place of a
	// step in the order of all steps, from 1, by its position in the log of the ledger.
	Says func(place func(position int64) int) string
	// Cut is a dispatch that was ended by its Cut, so that the caller does not know what became of it.
	Cut bool
	// Unasked is a question that this store has no answer to, as the ledger in memory.
	Unasked bool
	// More is what the service without a ledger sent that it did not send before there were ledgers, empty for nothing.
	More string
}

// State is what a store has of its ledgers.
type State struct {
	// Steps are those in the log, in their order, and Positions where each is.
	Steps     []Step
	Positions []int64
	// Rows are all rows that must stay as they are, word by word.
	Rows []string
	// Entries are the positions of the steps that the accounts know of, twice for each step.
	Entries []int64
	// Balances and Sums are what each account has, and what its entries add up to, by AccountKey: available, balance, pending in and pending out.
	Balances, Sums map[string][4]int64
	// Totals are what each year has counted and taken off, by TotalKey.
	Totals map[string][2]int64
	// Unread are the totals that say that they are not ready, each as its ledger and its name.
	Unread []string
}

// TotalKey names a year of a total.
func TotalKey(ns, ledger, total, account, unit string, year int) string {
	return fmt.Sprintf("%s %s %s %s %q %d", ns, ledger, total, account, unit, year)
}

// Break is a law that does not hold.
type Break struct {
	Law  int
	Says string
	Move int // which of the case, from 1, and one more than there are for what was asked after them
}

func (b *Break) Error() string {
	return fmt.Sprintf("law %d, %s: %s", b.Law, Laws[b.Law], b.Says)
}

// ahead is how far the clock of each client is ahead of the first one's: those of several processes never agree.
const ahead = 1500 * time.Millisecond

// At is the time that a client's clock shows in a move.
func (m Move) At(client int) time.Time { return m.Now.Add(time.Duration(client) * ahead) }

// Check does what the case says, and compares what is said and kept with the laws after each move.
// It is nil if they all hold.
func Check(c *Case, zone func(string) *time.Location, s Store) *Break {
	book := &Book{Rules: &c.Rules, Zone: zone, Plain: map[int][]int64{}}
	before := s.State()
	for i, m := range c.Moves {
		next, after, wrong := book.move(m, before, s)
		if wrong != nil {
			wrong.Move = i + 1
			return wrong
		}
		book, before = next, after
	}
	for _, r := range book.lastReads() {
		m := Move{Calls: []Call{{Read: &r}}}
		if len(c.Moves) > 0 {
			m.Now = c.Moves[len(c.Moves)-1].Now
		}
		if _, _, wrong := book.move(m, before, s); wrong != nil {
			wrong.Move = len(c.Moves) + 1
			return wrong
		}
	}
	if wrong := book.audit(before, s.State()); wrong != nil { // the questions changed nothing
		wrong.Move = len(c.Moves) + 1
		return wrong
	}
	return nil
}

// lastReads ask for every balance and total that there is, and for a proof.
func (b *Book) lastReads() (reads []Read) {
	units := map[Read]bool{}
	for _, s := range b.Steps {
		for _, account := range []string{s.From, s.To} {
			units[Read{What: "balance", NS: s.NS, Ledger: s.Ledger, Account: account, Unit: s.Unit, By: -1}] = true
		}
	}
	for i, t := range b.Rules.Totals {
		for _, ns := range []string{"eu", "us"} {
			for of := range b.totals(t, ns, len(b.Steps)) {
				units[Read{What: "totals", NS: ns, Ledger: t.Ledger, Total: b.Rules.Totals[i].Name, Year: of.year, By: -1, Limit: 3}] = true
			}
		}
	}
	reads = slices.SortedFunc(maps.Keys(units), func(a, b Read) int {
		return strings.Compare(Call{Read: &a}.String(), Call{Read: &b}.String())
	})
	return append(reads, Read{What: "verify", By: -1})
}

// move makes a move, and answers the model after it.
func (b *Book) move(m Move, before *State, s Store) (*Book, *State, *Break) {
	m.Calls = slices.Clone(m.Calls)
	for i, call := range m.Calls {
		if call.Read != nil { // a place that is not there yet is the last one
			r := *call.Read
			r.By, r.After = min(r.By, len(b.Steps)), min(r.After, len(b.Steps))
			m.Calls[i].Read = &r
		}
	}
	if len(m.Calls) == 1 && m.Calls[0].Plain != nil {
		return b.plain(m, before, s)
	}
	next, after, wrong := b.judge(m, s.Do(m), before, s)
	if wrong != nil && m.Overlap && wrong.Law != 10 {
		// It is law 10 for as long as nobody has seen it without the overlap. Shrink tries that first, and then has the law that is broken alone.
		wrong.Law, wrong.Says = 10, wrong.Error()
	}
	return next, after, wrong
}

// judge compares what a move has answered and left with the laws.
func (b *Book) judge(m Move, results []Result, before *State, s Store) (*Book, *State, *Break) {
	after := before
	if slices.ContainsFunc(m.Calls, func(c Call) bool { return c.Read == nil || c.Read.What == "rebuild" }) {
		after = s.State()
	} // if another question changes anything, the next look at the store finds it, and there is one at the end
	if wrong := b.audit(before, after); wrong != nil {
		refused := false
		for i, r := range results {
			refused = refused || m.Calls[i].Read == nil && (r.Cut || r.Says(after.place) != "done")
		}
		if refused && len(after.Steps) == len(before.Steps) {
			wrong.Law, wrong.Says = 6, "it was refused or cut off, and left something without its step: "+wrong.Says
		}
		wrong.Says += "\n" + b.told(m, results, after)
		return nil, nil, wrong
	}
	if next := b.explain(m, results, after); next != nil {
		return next, after, nil
	}
	wrong := &Break{Law: 10, Says: "no order of these calls gives what was answered and kept"}
	if len(m.Calls) == 1 {
		wrong = b.blame(m, results[0], after)
	}
	wrong.Says += "\n" + b.told(m, results, after)
	return nil, nil, wrong
}

func (b *Book) told(m Move, results []Result, after *State) string {
	var out strings.Builder
	for i, call := range m.Calls {
		says := results[i].Says(after.place)
		if results[i].Cut {
			says = "cut off: " + says
		}
		fmt.Fprintf(&out, "  %s\n    was told: %s\n", call, strings.ReplaceAll(says, "\n", "\n      "))
	}
	for _, s := range after.Steps[min(len(b.Steps), len(after.Steps)):] {
		fmt.Fprintf(&out, "  the log got: %s\n", s)
	}
	return strings.TrimRight(out.String(), "\n")
}

func (s *State) place(position int64) int { return slices.Index(s.Positions, position) + 1 }

// explain finds an order in which the model gives the same answers, and ends with what the store has.
func (b *Book) explain(m Move, results []Result, after *State) *Book {
	says := make([]string, len(results))
	for i, r := range results {
		says[i] = r.Says(after.place)
	}
	done := make([]bool, len(results))
	var walk func(b *Book, n int) *Book
	walk = func(b *Book, n int) *Book {
		if n == len(results) {
			if len(b.Steps) == len(after.Steps) {
				return b
			}
			return nil
		}
		for i, call := range m.Calls {
			if done[i] {
				continue
			}
			done[i] = true
			for _, next := range b.after(call, m.At(call.Client), says[i], results[i]) {
				if n := len(next.Steps); n > len(after.Steps) || n > len(b.Steps) && !next.agrees(after, len(b.Steps)) {
					continue
				}
				if end := walk(next, n+1); end != nil {
					return end
				}
			}
			done[i] = false
		}
		return nil
	}
	return walk(b, 0)
}

func (b *Book) agrees(after *State, from int) bool {
	for i := from; i < len(b.Steps); i++ {
		if b.Steps[i].String() != after.Steps[i].String() {
			return false
		}
	}
	return true
}

// dispatch is what the model says to the commands of a dispatch: the book after them, nil if they have to be refused, why that may be,
// and whether it may be for another reason.
func (b *Book) dispatch(cmds []Command, now time.Time) (next *Book, why []refusal, free bool) {
	next = b.copy()
	for _, cmd := range cmds {
		step, refused, any := next.try(cmd, now)
		free = free || any
		if len(refused) > 0 {
			return nil, refused, free
		}
		if step != nil {
			next.Steps = append(next.Steps, *step)
		}
	}
	return next, nil, free
}

// after are the books that there may be after a call that was answered so.
func (b *Book) after(call Call, now time.Time, says string, r Result) []*Book {
	if call.Read != nil {
		if r.Cut || r.Unasked {
			return []*Book{b}
		}
		if says == b.answer(*call.Read) || strings.HasPrefix(says, "an error: ") && call.Read.lawOf() == 8 && b.mayBeUnread(call.Read.Ledger, call.Read.Total) {
			return []*Book{b}
		}
		return nil
	}
	next, why, free := b.dispatch(call.Do, now)
	switch {
	case r.Cut && next != nil:
		return []*Book{next, b}
	case r.Cut:
		return []*Book{b}
	case says == "done":
		if next == nil {
			return nil
		}
		return []*Book{next}
	case free || slices.ContainsFunc(why, func(r refusal) bool { return r.says == says }):
		return []*Book{b}
	}
	return nil
}

// blame finds the law that a call broke which was alone.
func (b *Book) blame(m Move, r Result, after *State) *Break {
	call, says := m.Calls[0], r.Says(after.place)
	if call.Read != nil {
		return &Break{Law: call.Read.lawOf(), Says: "the answer should be:\n" + b.answer(*call.Read)}
	}
	next, why, _ := b.dispatch(call.Do, m.At(call.Client))
	took := len(after.Steps) - len(b.Steps)
	switch {
	case r.Cut:
		return &Break{Law: 6, Says: fmt.Sprintf("it was cut off, and %d steps are kept", took)}
	case says != "done" && took > 0:
		return &Break{Law: 6, Says: fmt.Sprintf("it was refused, and %d steps are kept", took)}
	case len(why) > 0:
		return &Break{Law: why[0].law, Says: fmt.Sprintf("it should be refused: %s", why[0].says)}
	case says != "done":
		wrong := &Break{Law: 0, Says: "it was refused, and no law asks for that"}
		switch {
		case strings.HasPrefix(says, "mismatch"):
			wrong.Law = 2
		case strings.Contains(says, "replaced"):
			wrong.Law = 9
		case slices.ContainsFunc(call.Do, func(c Command) bool { return c.Step != "post" }):
			wrong.Law = 5
		}
		return wrong
	case took > len(next.Steps)-len(b.Steps):
		return &Break{Law: 2, Says: fmt.Sprintf("it takes %d steps, and should take %d", took, len(next.Steps)-len(b.Steps))}
	case took < len(next.Steps)-len(b.Steps):
		return &Break{Law: 6, Says: fmt.Sprintf("it takes %d steps, and should take %d", took, len(next.Steps)-len(b.Steps))}
	}
	return &Break{Law: 7, Says: fmt.Sprintf("the last step should be:\n  %s", next.Steps[len(next.Steps)-1])}
}

// audit checks what the store has by itself, whatever anybody was told.
func (b *Book) audit(before, after *State) *Break {
	broken := func(law int, format string, args ...any) *Break {
		return &Break{Law: law, Says: fmt.Sprintf(format, args...)}
	}
	zero := map[string]*big.Int{}
	for key, n := range after.Balances {
		f := strings.SplitN(key, " ", 4)
		of := f[0] + " " + f[1] + " " + f[3]
		if zero[of] == nil {
			zero[of] = new(big.Int)
		}
		zero[of].Add(zero[of], big.NewInt(n[1]))
	}
	for _, of := range slices.Sorted(maps.Keys(zero)) {
		if zero[of].Sign() != 0 {
			return broken(1, "the balances of %s add up to %v", of, zero[of])
		}
	}
	rows := map[string]bool{}
	for _, row := range after.Rows {
		rows[row] = true
	}
	for _, row := range before.Rows {
		if !rows[row] {
			return broken(7, "this row was changed or deleted:\n  %s", row)
		}
	}
	entries := map[int64]int{}
	for _, at := range after.Entries {
		entries[at]++
	}
	for i, at := range after.Positions {
		if entries[at] != 2 {
			return broken(6, "a step has %d entries, and not one for each of its two accounts: %s", entries[at], after.Steps[i])
		}
		delete(entries, at)
	}
	if len(entries) > 0 {
		return broken(6, "%d steps have entries and are not in the log", len(entries))
	}

	book := &Book{Rules: b.Rules, Zone: b.Zone}
	for i, s := range after.Steps {
		if i >= len(b.Steps) { // the others were looked at after an earlier move
			if law, why := book.allows(s); law > 0 {
				return broken(law, "%s: %s", why, s)
			}
		}
		book.Steps = append(book.Steps, s)
	}
	want := balances(book.Steps, every)
	for _, kept := range []struct {
		what string
		has  map[string][4]int64
	}{{"the entries add up to", after.Sums}, {"the balance is", after.Balances}} {
		for _, key := range slices.Sorted(maps.Keys(want)) {
			var has sums
			has.add(kept.has[key])
			if has.String() != want[key].String() {
				return broken(7, "of %s %s %v, and the steps to %v", key, kept.what, &has, want[key])
			}
		}
		for _, key := range slices.Sorted(maps.Keys(kept.has)) {
			if want[key] == nil && kept.has[key] != [4]int64{} {
				return broken(7, "of %s, which has no steps, %s %v", key, kept.what, kept.has[key])
			}
		}
	}
	for _, name := range after.Unread {
		if ledger, total, _ := strings.Cut(name, " "); !book.mayBeUnread(ledger, total) {
			return broken(8, "%s is not ready, and nothing has made it so", name)
		}
	}
	years, unread := map[string]string{}, map[string]bool{}
	for _, t := range b.Rules.Totals {
		for _, ns := range []string{"eu", "us"} {
			for of, n := range book.totals(t, ns, len(book.Steps)) {
				key := TotalKey(ns, t.Ledger, t.Name, of.account, of.unit, of.year)
				if slices.Contains(after.Unread, t.Ledger+" "+t.Name) && book.moved(AccountKey(ns, t.Ledger, of.account, of.unit), 0) {
					unread[key] = true // it says so, whatever it has kept
					continue
				}
				years[key] = fmt.Sprintf("%v %v", n[0], n[1])
			}
		}
	}
	for key, n := range after.Totals {
		if _, ok := years[key]; !ok && !unread[key] && n != [2]int64{} {
			return broken(8, "%s has counted and taken off %v, and nothing came in", key, n)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(years)) {
		if has := fmt.Sprintf("%d %d", after.Totals[key][0], after.Totals[key][1]); has != years[key] {
			return broken(8, "%s has counted and taken off %s, and should have %s", key, has, years[key])
		}
	}
	return nil
}

// allows is the law that forbids the step after those of the book, 0 for none.
func (b *Book) allows(s Step) (law int, why string) {
	was := b.of(s.NS, s.Ledger, s.ID)
	at := state(was)
	if s.Version == 1 {
		switch {
		case len(was) > 0:
			return 2, "it is posted a second time"
		case (s.State == "settled") != slices.Contains(b.Rules.Instant, s.Ledger+" "+s.Kind) || s.State != "settled" && s.State != "pending":
			return 3, "it does not begin so"
		case s.Replaces != 0 && !over(state(b.of(s.NS, s.Ledger, s.Replaces))):
			return 9, "it replaces a transfer that has not failed or come back in full"
		case s.Replaces != 0 && b.replacement(s.Command) != 0:
			return 9, fmt.Sprintf("it is the second live replacement, beside t%d", b.replacement(s.Command))
		}
		if least, ok := b.Rules.Min[s.Ledger+" "+kindOf(s.From)]; ok {
			rest := &b.balance(s.NS, s.Ledger, s.From, s.Unit)[0]
			if rest.Sub(rest, big.NewInt(s.Moved)).Cmp(big.NewInt(least)) < 0 {
				return 4, fmt.Sprintf("it leaves %s with %v, below %d", s.From, rest, least)
			}
		}
		return 0, ""
	}
	for _, other := range was {
		if other.Version > 1 && other.State == s.State && other.Return == s.Return {
			return 2, "it takes a step a second time"
		}
	}
	switch {
	case s.Version != len(was)+1:
		return 3, fmt.Sprintf("it follows on step %d", len(was))
	case s.State == "returned" && at == "settled" && s.Moved > 0 && s.Moved <= left(was):
	case (s.State == "settled" || s.State == "failed") && at == "pending" && s.Moved == was[0].Amount:
	default:
		return 3, fmt.Sprintf("it was %s with %d left", at, left(was))
	}
	return 0, ""
}

// plain makes a call to the service without a ledger. Its ledgers stay as they are.
func (b *Book) plain(m Move, before *State, s Store) (*Book, *State, *Break) {
	p := m.Calls[0].Plain
	next := b.copy()
	was, known := b.Plain[p.ID]
	want := "done"
	switch p.What {
	case "add", "planned":
		next.Plain[p.ID] = append(slices.Clone(was), p.Amount)
	case "again":
		if !known {
			want = "none"
		}
	case "read":
		sum := int64(0)
		for _, n := range was {
			sum += n
		}
		want = fmt.Sprintf("%d in %d", sum, len(was))
	case "preview", "delete":
		if want = fmt.Sprintf("%d events", len(was)); len(was) == 0 {
			want = "none"
		}
		if p.What == "delete" && known {
			next.Plain[p.ID] = []int64{}
		}
	}
	r := s.Do(m)[0]
	if r.More != "" {
		return nil, nil, &Break{Law: 11, Says: fmt.Sprintf("a service without a ledger %s", r.More)}
	}
	if says := r.Says(before.place); says != want {
		return nil, nil, &Break{Law: 11, Says: fmt.Sprintf("a service without a ledger was told %q for %s, and should be told %q", says, m.Calls[0], want)}
	}
	return next, before, nil
}
