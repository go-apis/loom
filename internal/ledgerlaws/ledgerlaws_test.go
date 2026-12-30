package ledgerlaws

import (
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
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
		least, still := Shrink(c, found, time.Now().Add(time.Minute), broken)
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
