package loom

import (
	"archive/zip"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/ledgerlaws"
)

// lawZones is the list of time zones, read by the test itself: the model shares nothing with the ledger.
var lawZones = sync.OnceValues(func() ([]string, func(string) *time.Location) {
	archive, err := zip.OpenReader("internal/zone/zoneinfo.zip")
	if err != nil {
		panic(err)
	}
	defer archive.Close()
	zones := map[string]*time.Location{}
	var names []string
	for _, f := range archive.File {
		if strings.HasSuffix(f.Name, "/") {
			continue
		}
		r, err := f.Open()
		if err != nil {
			panic(err)
		}
		raw, err := io.ReadAll(r)
		if err == nil {
			zones[f.Name], err = time.LoadLocationFromTZData(f.Name, raw)
		}
		if err != nil {
			panic(err)
		}
		names = append(names, f.Name)
	}
	slices.Sort(names)
	return names, func(name string) *time.Location {
		if zones[name] == nil {
			panic("no zone " + name)
		}
		return zones[name]
	}
})

// TestLedgerLaws tries to break the laws of a ledger (specs/loom-ledger-laws.md) at random, on both stores and in the ledger in memory. What must
// be true is said by internal/ledgerlaws, which has a small model written from the laws and shares no code with the ledger.
//
// It prints a seed, and does the same again with LOOM_LAWS_SEED set to it. If a law breaks, it names the law and prints the shortest case that it
// finds. That case in a file of testdata/ledgerlaws is a test of its own, on every store. With LOOM_LAWS_FOR=20m it goes on with new
// cases for so long. docs/measurements/ledger.md has what it finds if the ledger is broken on purpose.
//
// Timeouts of transfers are not in it, as a case has no poller: TestLedgerTimeout has those.
func TestLedgerLaws(t *testing.T) {
	seed := rand.Uint64N(1e12)
	if text := os.Getenv("LOOM_LAWS_SEED"); text != "" {
		var err error
		if seed, err = strconv.ParseUint(text, 10, 64); err != nil {
			t.Fatalf("LOOM_LAWS_SEED: %v", err)
		}
	}
	var long time.Duration
	if text := os.Getenv("LOOM_LAWS_FOR"); text != "" {
		var err error
		if long, err = time.ParseDuration(text); err != nil {
			t.Fatalf("LOOM_LAWS_FOR: %v", err)
		}
	}
	shrink := lawShrink
	if text := os.Getenv("LOOM_LAWS_SHRINK"); text != "" {
		var err error
		if shrink, err = time.ParseDuration(text); err != nil {
			t.Fatalf("LOOM_LAWS_SHRINK: %v", err)
		}
	}
	// also if the test never ends
	fmt.Printf("TestLedgerLaws: LOOM_LAWS_SEED=%d\n", seed)
	run := func(t *testing.T, store string) {
		t.Parallel()
		run := &lawRun{store: store, seed: seed, long: long, shrink: shrink, limits: ledgerlaws.Limits{Clients: 1}}
		switch store {
		case "postgres":
			run.limits = ledgerlaws.Limits{Clients: 3, NoNUL: true}
		case "memory":
			run.limits.Alone = true
		}
		t.Run("kept", func(t *testing.T) {
			t.Parallel()
			run.kept(t, run.home(t))
		})
		t.Run("same", func(t *testing.T) {
			t.Parallel()
			run.same(t)
		})
		for part := range lawParts {
			t.Run(fmt.Sprintf("random%d", part+1), func(t *testing.T) {
				t.Parallel()
				run.random(t, part)
			})
		}
	}
	w05Stores(t, run)
	t.Run("memory", func(t *testing.T) { run(t, "memory") })
}

const (
	// lawParts run beside each other, each with a store of its own.
	lawParts = 4
	// lawCases is how many cases each has in a normal run.
	lawCases = 10
)

type lawRun struct {
	store  string
	seed   uint64
	long   time.Duration
	shrink time.Duration
	limits ledgerlaws.Limits
}

func (r *lawRun) random(t *testing.T, part int) {
	h := r.home(t)
	names, zone := lawZones()
	begin, moves, cases := time.Now(), 0, 0
	for ; cases < lawCases || time.Since(begin) < r.long; cases++ {
		seed := r.seed + uint64(part+cases*lawParts)
		c := ledgerlaws.Random(seed, names, zone, r.limits)
		moves += len(c.Moves)
		if b := r.check(h, c); b != nil {
			r.report(t, h, c, b, fmt.Sprintf("It is from seed %d, after %d others in %v.", seed, cases, time.Since(begin).Round(time.Millisecond)))
			return
		}
	}
	t.Logf("no law broke in %d cases with %d moves, from LOOM_LAWS_SEED=%d", cases, moves, r.seed)
}

// home is where the cases of a test find their ledgers. The ledger in memory needs none.
func (r *lawRun) home(t *testing.T) *lawHome {
	if r.store == "memory" {
		return &lawHome{t: t}
	}
	return newLawHome(t, r.store)
}

func (r *lawRun) check(h *lawHome, c *ledgerlaws.Case) *ledgerlaws.Break { return r.listen(h, c, nil) }

// listen is check, and writes down what the store says if heard is not nil.
func (r *lawRun) listen(h *lawHome, c *ledgerlaws.Case, heard *strings.Builder) (b *ledgerlaws.Break) {
	_, zone := lawZones()
	check := func(s ledgerlaws.Store) {
		if heard != nil {
			s = &lawHeard{s, heard}
		}
		b = ledgerlaws.Check(c, zone, s)
	}
	if r.store == "memory" {
		lawInMemory(h.t.(*testing.T), &c.Rules, check)
		return b
	}
	s := h.begin(&c.Rules, r.limits.Clients)
	defer s.end()
	check(s)
	return b
}

// report fails with the shortest case that breaks the law.
func (r *lawRun) report(t *testing.T, h *lawHome, c *ledgerlaws.Case, b *ledgerlaws.Break, from string) {
	t.Helper()
	all := len(c.Moves)
	c, b = ledgerlaws.Shrink(c, b, time.Now().Add(r.shrink), func(c *ledgerlaws.Case) *ledgerlaws.Break { return r.check(h, c) })
	t.Errorf(`%v

%s This is the shortest case with that, and has %d of its %d moves. To keep it as a test, put it into a file testdata/ledgerlaws/NAME.txt,
and run it with: go test -count=1 -run '^TestLedgerLaws$/^%s$/^kept$/^NAME$' .
The whole run again: LOOM_LAWS_SEED=%d go test -count=1 -run '^TestLedgerLaws$/^%s$' .

# law %d, %s
%s`, b, from, len(c.Moves), all, r.store, r.seed, r.store, b.Law, ledgerlaws.Laws[b.Law], c)
}

// lawShrink is how long it looks for a shorter case, if LOOM_LAWS_SHRINK does not say it.
const lawShrink = 20 * time.Second

// kept runs the cases in testdata/ledgerlaws, each of which has broken a law once or must not.
func (r *lawRun) kept(t *testing.T, h *lawHome) {
	files, err := filepath.Glob("testdata/ledgerlaws/*.txt")
	if err != nil || len(files) == 0 {
		t.Fatalf("no kept cases: %v", err)
	}
	for _, file := range files {
		t.Run(strings.TrimSuffix(filepath.Base(file), ".txt"), func(t *testing.T) {
			h.t = t
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			c, err := ledgerlaws.Parse(string(raw))
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range c.Moves {
				for i := range m.Calls { // SQLite has one process
					m.Calls[i].Client = min(m.Calls[i].Client, r.limits.Clients-1)
				}
			}
			if r.limits.Alone {
				c.Alone()
			}
			if b := r.check(h, c); b != nil {
				t.Errorf("move %d: %v", b.Move, b)
			}
		})
	}
}

// same runs a few cases twice, and wants the same answers and the same log.
func (r *lawRun) same(t *testing.T) {
	names, zone := lawZones()
	var heard [2]strings.Builder
	for i := range heard {
		h := r.home(t)
		for n := range uint64(3) {
			c := ledgerlaws.Random(r.seed+n, names, zone, r.limits)
			fmt.Fprintf(&heard[i], "%v\n", r.listen(h, c, &heard[i]))
		}
	}
	first, second := strings.Split(heard[0].String(), "\n"), strings.Split(heard[1].String(), "\n")
	for i, line := range first {
		if i >= len(second) || second[i] != line {
			t.Fatalf("with one seed, %d, line %d of what was heard is\n  %s\nand the second time\n  %s", r.seed, i+1, line, strings.Join(second[min(i, len(second)):min(i+1, len(second))], ""))
		}
	}
	if len(second) != len(first) || len(first) < 100 {
		t.Fatalf("with one seed, %d, there were %d lines and the second time %d", r.seed, len(first), len(second))
	}
}

// lawHeard writes down what a store says.
type lawHeard struct {
	ledgerlaws.Store
	heard *strings.Builder
}

func (l *lawHeard) Do(m ledgerlaws.Move) []ledgerlaws.Result {
	results := l.Store.Do(m)
	for i, r := range results {
		if r.Cut { // it has no answer, and how the connection says so depends on the system
			fmt.Fprintf(l.heard, "%s\n  cut %s\n", m.Calls[i], r.More)
			continue
		}
		// where a step is in the log is only known once the store was read again
		fmt.Fprintf(l.heard, "%s\n  %s %s\n", m.Calls[i], r.More, r.Says(func(int64) int { return 0 }))
	}
	return results
}

func (l *lawHeard) State() *ledgerlaws.State {
	state := l.Store.State()
	for _, s := range state.Steps {
		fmt.Fprintf(l.heard, "%s\n", s)
	}
	return state
}
