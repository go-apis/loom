package ledgerlaws

import (
	"fmt"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

var someZones = []string{"UTC", "Asia/Kathmandu"}

func someZone(name string) *time.Location {
	if name == "UTC" {
		return time.UTC
	}
	return time.FixedZone(name, 345*60)
}

// TestNothingOfLoom: the model shares no code with the ledger that it is compared with.
func TestNothingOfLoom(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) < 5 {
		t.Fatalf("the files of the package: %q, %v", files, err)
	}
	for _, file := range files {
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, i := range f.Imports {
			if strings.Contains(i.Path.Value, ".") {
				t.Errorf("%s imports %s: only the standard library may be in it", file, i.Path.Value)
			}
		}
	}
}

// TestCaseText: what is printed of a case is the whole case, and a seed always makes the same one.
func TestCaseText(t *testing.T) {
	for _, limits := range []Limits{{Clients: 1}, {Clients: 3, NoNUL: true}, {Clients: 1, Alone: true}} {
		did := map[string]int{}
		for seed := range uint64(150) {
			c := Random(seed, someZones, someZone, limits)
			text := c.String()
			if again := Random(seed, someZones, someZone, limits).String(); again != text {
				t.Fatalf("seed %d made\n%s\nand then\n%s", seed, text, again)
			}
			read, err := Parse(text)
			if err != nil {
				t.Fatalf("seed %d: %v\n%s", seed, err, text)
			}
			if got := read.String(); got != text {
				t.Fatalf("seed %d made\n%s\nwhich is read as\n%s", seed, text, got)
			}
			for _, m := range c.Moves {
				if m.Overlap {
					did["overlap"]++
				}
				for _, call := range m.Calls {
					if call.Client >= limits.Clients {
						t.Fatalf("seed %d has a client %d of %d", seed, call.Client, limits.Clients)
					}
					did[call.Cut.How]++
					if call.Plain != nil {
						did[call.Plain.What]++
					}
					if call.Read != nil {
						did[call.Read.What]++
					}
					for _, cmd := range call.Do {
						if did[cmd.Step]++; cmd.Replaces != 0 {
							did["replaces"]++
						}
						if limits.NoNUL && strings.Contains(cmd.Note+cmd.Reason, "\x00") {
							t.Fatalf("seed %d has U+0000 in a text", seed)
						}
					}
				}
			}
		}
		want := slices.Concat([]string{"post", "settle", "fail", "return", "replaces"}, Reads)
		if !limits.Alone {
			want = slices.Concat(want, []string{"overlap", "crash", "lost"}, Plains)
		}
		for _, what := range want {
			if did[what] < 4 {
				t.Errorf("150 cases have %d times %s, with %+v", did[what], what, limits)
			}
		}
	}
}

func TestParseRefuses(t *testing.T) {
	for _, text := range []string{"min Cash", "2031-01-01T00:00:00Z c0 post eu Cash", "2031-01-01T00:00:00Z c0 post eu Cash t1 Give hand1 maker1 5 \"USD\"", "nonsense"} {
		if c, err := Parse(text); err == nil {
			t.Errorf("%q was read as\n%s", text, c)
		}
	}
}

// TestShrink: of a long case, what is left is what breaks the law and nothing else, and it is still that law.
func TestShrink(t *testing.T) {
	// as if a return after a settlement broke law 3, and any case without a replacement but with a read broke law 8
	broken := func(c *Case) *Break {
		settled := map[string]bool{}
		for i, m := range c.Moves {
			for _, call := range m.Calls {
				for _, cmd := range call.Do {
					key := cmd.NS + cmd.Ledger + string(rune(cmd.ID))
					if cmd.Step == "settle" {
						settled[key] = true
					}
					if cmd.Step == "return" && settled[key] {
						return &Break{Law: 3, Move: i + 1}
					}
				}
			}
		}
		if len(c.Moves) > 0 {
			return &Break{Law: 8, Move: 1}
		}
		return nil
	}
	shrunk := 0
	for seed := range uint64(60) {
		c := Random(seed, someZones, someZone, Limits{Clients: 3})
		found := broken(c)
		if found.Law != 3 {
			continue
		}
		shrunk++
		shortest := len(c.String())
		least, still := Shrink(c, found, time.Now().Add(time.Minute), func(c *Case) *Break {
			found := broken(c)
			if found != nil && found.Law == 3 {
				shortest = min(shortest, len(c.String()))
			}
			return found
		})
		if n := len(least.String()); n > shortest {
			t.Errorf("seed %d: the answer has %d characters, and one with %d broke the law:\n%s", seed, n, shortest, least)
		}
		if still.Law != 3 {
			t.Fatalf("seed %d broke law 3, and the shortest case law %d", seed, still.Law)
		}
		commands := 0
		for _, m := range least.Moves {
			for _, call := range m.Calls {
				commands += len(call.Do)
			}
		}
		if len(least.Moves) > 2 || commands != 2 || len(least.Rules.Min)+len(least.Rules.Totals)+len(least.Rules.Instant) > 0 {
			t.Errorf("seed %d was made no shorter than\n%s", seed, least)
		}
	}
	if shrunk < 10 {
		t.Errorf("only %d of 60 cases had what this looks for", shrunk)
	}
}

// TestShrinkSplits: calls one after the other take more words than at one moment. They are only the answer if they break a law that needs no overlap.
func TestShrinkSplits(t *testing.T) {
	c, err := Parse(`2031-01-01T00:00:00Z overlap 3
| c0 post eu Cash t1 Give maker1 hand1 5 "USD"
| c1 post eu Cash t2 Give maker1 hand1 5 "USD"`)
	if err != nil {
		t.Fatal(err)
	}
	for _, alone := range []int{10, 9} {
		least, found := Shrink(c, &Break{Law: 10, Move: 1}, time.Now().Add(time.Minute), func(c *Case) *Break {
			calls := 0
			for _, m := range c.Moves {
				calls += len(m.Calls)
			}
			if calls < 2 {
				return nil
			}
			law := alone
			if c.Moves[0].Overlap {
				law = 10
			}
			return &Break{Law: law, Move: len(c.Moves)}
		})
		if found.Law != alone || least.Moves[0].Overlap != (alone == 10) || alone == 10 && len(least.String()) > len(c.String()) {
			t.Errorf("if they break law %d alone, the answer is law %d:\n%s", alone, found.Law, least)
		}
	}
}

// fakeStore does what the model says, and then what the test adds.
type fakeStore struct {
	book *Book
	// tells is what a caller is told in the place of what is right, empty for that.
	tells func(Read) string
	// spoils changes what is kept.
	spoils func(*State)
	// both takes every step of an overlap, as if none of its calls had seen another.
	both bool
}

func (s *fakeStore) Do(m Move) (out []Result) {
	begun := s.book.copy()
	for _, call := range m.Calls {
		says := "done"
		if call.Read != nil {
			if says = s.book.answer(*call.Read); s.tells != nil {
				if told := s.tells(*call.Read); told != "" {
					says = told
				}
			}
		} else {
			on := s.book
			if s.both {
				on = begun
			}
			next, why, _ := on.dispatch(call.Do, m.At(call.Client))
			if next == nil {
				says = why[0].says
			} else {
				s.book.Steps = append(s.book.Steps, next.Steps[len(on.Steps):]...)
			}
		}
		out = append(out, Result{Says: func(func(int64) int) string { return says }})
	}
	return out
}

func (s *fakeStore) State() *State {
	out := &State{Steps: slices.Clone(s.book.Steps), Balances: map[string][4]int64{}, Totals: map[string][2]int64{}}
	for i := range out.Steps {
		at := int64(i + 1)
		out.Positions, out.Entries = append(out.Positions, at), append(out.Entries, at, at)
	}
	for key, n := range balances(out.Steps, every) {
		out.Balances[key] = [4]int64{n[0].Int64(), n[1].Int64(), n[2].Int64(), n[3].Int64()}
	}
	out.Sums = out.Balances
	for _, t := range s.book.Rules.Totals {
		for _, ns := range []string{"eu", "us"} {
			for of, n := range s.book.totals(t, ns, len(out.Steps)) {
				out.Totals[TotalKey(ns, t.Ledger, t.Name, of.account, of.unit, of.year)] = [2]int64{n[0].Int64(), n[1].Int64()}
			}
		}
	}
	if s.spoils != nil {
		s.spoils(out)
	}
	return out
}

func checkFake(t *testing.T, text string, s *fakeStore) *Break {
	t.Helper()
	c, err := Parse(text)
	if err != nil {
		t.Fatal(err)
	}
	s.book = &Book{Rules: &c.Rules, Zone: someZone}
	return Check(c, someZone, s)
}

// TestOneAccountHidesNoOther: an account past the bounds of the laws frees no other one from them, and no proof.
func TestOneAccountHidesNoOther(t *testing.T) {
	const rules, large = "instant Cash Give\ntotal Cash earned on hand pending UTC Give\ntotal Cash paid on hand pending UTC Give\n", 1 << 62
	text := rules + `2031-01-01T00:00:00Z c0 post eu Cash t1 Give maker1 hand1 ` + strconv.Itoa(large) + ` "USD"
2031-01-01T00:00:01Z c0 post eu Cash t2 Give maker2 hand2 5 "USD"`
	key := func(total, hand string) string { return TotalKey("eu", "Cash", total, hand, "USD", 2031) }
	notReady := func(s *State) {
		if len(s.Steps) > 0 {
			s.Unread = []string{"Cash earned"}
			delete(s.Totals, key("earned", "hand1"))
		}
	}
	tells := func(what, answer string) func(Read) string {
		return func(r Read) string {
			if r.What == what && (r.Total == "" || r.Total == "earned") {
				return answer
			}
			return ""
		}
	}
	for _, c := range []struct {
		what  string
		store fakeStore
		law   int
	}{
		{"nothing is wrong", fakeStore{}, 0},
		{"the total of the large account is not ready", fakeStore{spoils: notReady, tells: tells("totals", "an error: it does not fit")}, 0},
		{"the large account has another total", fakeStore{spoils: func(s *State) { s.Totals[key("earned", "hand1")] = [2]int64{-1, 0} }}, 8},
		{"another account has another total", fakeStore{spoils: func(s *State) {
			if len(s.Steps) > 1 {
				s.Totals[key("earned", "hand2")] = [2]int64{6, 0}
			}
		}}, 8},
		{"and the total of the large account is not ready", fakeStore{spoils: func(s *State) {
			notReady(s)
			if len(s.Steps) > 1 {
				s.Totals[key("earned", "hand2")] = [2]int64{6, 0}
			}
		}}, 8},
		{"a wrong answer for a total", fakeStore{tells: tells("totals", `hand1 "USD" 1 0 1`)}, 8},
		{"verify finds something", fakeStore{tells: tells("verify", "an error: it differs in 1 place")}, 7},
	} {
		found := checkFake(t, text, &c.store)
		if law := 0; found != nil {
			if law = found.Law; law != c.law {
				t.Errorf("%s: %v, want law %d", c.what, found, c.law)
			}
		} else if c.law != 0 {
			t.Errorf("%s: no law is broken, want law %d", c.what, c.law)
		}
	}
	small := &fakeStore{spoils: func(s *State) { s.Unread = []string{"Cash earned"} }}
	if found := checkFake(t, rules+`2031-01-01T00:00:01Z c0 post eu Cash t2 Give maker2 hand2 5 "USD"`, small); found == nil || found.Law != 8 {
		t.Errorf("a total that has room is not ready: got %v, want law 8", found)
	}
}

// TestAnOverlapIsLaw10: what goes wrong between calls at one moment is law 10, and says which law was broken by it.
func TestAnOverlapIsLaw10(t *testing.T) {
	const posted = `instant Cash Give
2031-01-01T00:00:00Z c0 post eu Cash t1 Give maker1 hand1 5 "USD"
2031-01-01T00:00:01Z c0 return eu Cash t1 r1 5
`
	found := checkFake(t, posted+`2031-01-01T00:00:02Z overlap 1
| c0 post eu Cash t2 Give maker1 hand1 5 "USD" replaces=t1
| c1 post eu Cash t3 Give maker1 hand1 5 "USD" replaces=t1`, &fakeStore{both: true})
	if found == nil || found.Law != 10 || !strings.Contains(found.Says, fmt.Sprintf("law 9, %s", Laws[9])) {
		t.Errorf("two replacements at one moment: got %v, want law 10 by law 9", found)
	}
}
