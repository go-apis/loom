package loom

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestLedgerCrash kills a process with SIGKILL before each statement of a post and of each later step, and once more after the commit, before
// anybody has heard of it. The process is this test binary again: a test that finds lawCrashEnv set is the child, which dispatches
// one command and stops where it is to be killed. Then another process asks for the same again, and internal/ledgerlaws checks each time that all or
// nothing was kept, that the repeat ends right, that each balance and total is what the steps add up to, and that verify finds nothing.
// It has the posts, and the tests after it have the later steps.
func TestLedgerCrash(t *testing.T) {
	if raw := os.Getenv(lawCrashEnv); raw != "" {
		lawCrashChild(t, raw)
		return
	}
	lawCrashes(t, "post", "instant post")
}

func TestLedgerCrashLater(t *testing.T) { lawCrashes(t, "settle", "return") }

func TestLedgerCrashFailure(t *testing.T) { lawCrashes(t, "fail", "time out") }

func TestLedgerCrashTogether(t *testing.T) { lawCrashes(t, "two at once") }

// lawCrashes kills processes that take these steps. It is a test for some of them at a time, so that each ends within 5 seconds.
func lawCrashes(t *testing.T, names ...string) {
	const rules = `instant Cash Take
min Cash hand 0
total Cash earned on hand pending America/New_York Lend,Take
total Cash paid on hand settled UTC Give,Lend
`
	// {1}, {2} and {3} are numbers that each place to be killed at has for itself.
	funded := []string{`post eu Cash t{1} Give maker1 hand{1} 100 "USD"`, `settle eu Cash t{1}`}
	lent := append(slices.Clip(funded), `post eu Cash t{2} Lend hand{1} hand{2} 40 "USD" note="n"`)
	failed := append(slices.Clip(lent), `fail eu Cash t{2} reason="R01"`)
	settled := append(slices.Clip(lent), `settle eu Cash t{2}`)
	w05Stores(t, func(t *testing.T, store string) {
		t.Parallel()
		found := 0
		for _, step := range []struct {
			name   string
			before []string
			do     string
			steps  int // that it takes
		}{
			{"post", failed, `post eu Cash t{3} Lend hand{1} hand{2} 100 "USD" replaces=t{2}`, 1},
			{"instant post", nil, `post eu Cash t{3} Take box hand{1} 7 "USD"`, 1},
			{"settle", lent, `settle eu Cash t{2}`, 1},
			{"fail", lent, `fail eu Cash t{2} reason="R01"`, 1},
			{"time out", lent, `fail eu Cash t{2} reason="` + ReasonTimedOut + `"`, 1},
			{"return", settled, `return eu Cash t{2} r1 15 reason="R01"`, 1},
			{"two at once", lent, `fail eu Cash t{2} reason="R01" + post eu Cash t{3} Lend hand{1} hand{2} 40 "USD" replaces=t{2}`, 2},
		} {
			if !slices.Contains(names, step.name) {
				continue
			}
			found++
			t.Run(step.name, func(t *testing.T) {
				t.Parallel()
				_, zone := lawZones()
				// check kills one process for each cut, and has the next one ask again and prove the ledgers.
				check := func(h *lawHome, cuts ...string) *lawCrashStore {
					t := h.t
					text := strings.Builder{}
					text.WriteString(rules)
					for i, cut := range cuts {
						now := time.Date(2031, 12, 31, 23, 0, 0, 0, time.UTC).Add(time.Duration(i) * 48 * time.Hour)
						number := strings.NewReplacer("{1}", fmt.Sprint(3*i+1), "{2}", fmt.Sprint(3*i+2), "{3}", fmt.Sprint(3*i+3))
						line := func(call string) {
							fmt.Fprintf(&text, "%s c0 %s\n", now.Format(time.RFC3339), number.Replace(call))
							now = now.Add(time.Second)
						}
						for _, call := range step.before {
							line(call)
						}
						now = now.Add(24 * time.Hour)
						line(cut + " " + step.do)
						now = now.Add(time.Hour)
						line(step.do)
						line("read verify")
					}
					c, err := ledgerlaws.Parse(text.String())
					if err != nil {
						t.Fatal(err)
					}
					s := &lawCrashStore{lawStore: h.begin(&c.Rules, 1)}
					defer s.end()
					s.reopen()
					if b := ledgerlaws.Check(c, zone, s); b != nil {
						t.Fatalf("move %d, killed at %q: %v\n%s", b.Move, s.at, b, c)
					}
					if got, want := len(s.last.Steps), len(cuts)*(len(step.before)+step.steps); got != want {
						t.Fatalf("killed at %q, and each asked again: the log has %d steps, want %d\n%s", s.at, got, want, c)
					}
					return s
				}

				whole := check(newLawHome(t, store), "crash@1000") // which it does not have
				if len(whole.at) > 0 || whole.sent < 8 {
					t.Fatalf("a dispatch sends %d statements, and was killed at %q", whole.sent, whole.at)
				}
				var cuts []string
				for n := range whole.sent {
					cuts = append(cuts, fmt.Sprintf("crash@%d", n+1))
				}
				// A timer goes on after the commit of what it dispatched, and the first of its commits is that of its claim. What it sends
				// depends on the timers that are there, so it has a store for each cut. On SQLite its last commit is also the last that it sends.
				timer := step.name == "time out"
				lost := "lost@0"
				if timer {
					lost = fmt.Sprintf("lost@%d", whole.lastCommit)
				}
				cuts = append(cuts, lost)
				stopped := make([]string, len(cuts))
				kept := make([]int, len(cuts))
				t.Run("killed", func(t *testing.T) {
					const parts = 4
					for part := range parts {
						t.Run(fmt.Sprint("part", part+1), func(t *testing.T) {
							t.Parallel()
							h := newLawHome(t, store)
							var mine []string
							for i := part; i < len(cuts); i += parts {
								mine = append(mine, cuts[i])
							}
							for i, each := range slices.Collect(slices.Chunk(mine, map[bool]int{true: 1, false: len(mine)}[timer])) {
								s := check(h, each...)
								if len(s.at) != len(each) {
									t.Fatalf("killed %d times, at %q, want %d", len(s.at), s.at, len(each))
								}
								for n := range each {
									at := part + (i+n)*parts // one of them is always 0
									stopped[at], kept[at] = s.at[n], s.kept[n]
								}
							}
						})
					}
				})
				committed := false
				for i, at := range stopped {
					committed = committed || cuts[i] == lost || timer && kept[i] > 0 // and from then on
					if want := map[bool]int{true: step.steps}[committed]; kept[i] != want {
						t.Errorf("%s, killed %s, and %d steps are kept, want %d", cuts[i], at, kept[i], want)
					}
				}
				if !committed || !slices.Contains(stopped, "before commit") {
					t.Errorf("it was never killed after the commit, or never before it: %q", stopped)
				}
				t.Logf("killed before each of %d statements, and after the commit", whole.sent)
			})
		}
		if found != len(names) {
			t.Errorf("%d of the steps %q are there", found, names)
		}
	})
}

const lawCrashEnv = "LOOM_TEST_LEDGER_CRASH"

// lawCrash is what the child needs: where the store is, and a case with the one call that it makes.
type lawCrash struct {
	DSN, Name string // of PostgreSQL, and the database there
	Path      string // or the file of SQLite
	Service   string
	Case      string
}

// lawCrashStore lets a process of its own make the calls that are cut off, and kills it.
type lawCrashStore struct {
	*lawStore
	at   []string // where each process was killed
	kept []int    // how many steps the log then had more
	sent int      // the statements of the last one that was not
	// lastCommit is which of these was the last commit
	lastCommit int
}

// lawCrashRegistry has a timeout for what is lent, which is over before any call that is cut off.
func lawCrashRegistry(service string, rules *ledgerlaws.Rules) *Registry {
	reg := lawRegistry(service, rules)
	for _, l := range reg.Ledgers {
		l.Transfers[1].Timeout = time.Hour
	}
	return reg
}

// lawTimesOut is whether a call is that of a timer, and of no caller.
func lawTimesOut(c ledgerlaws.Call) bool {
	return len(c.Do) == 1 && c.Do[0].Reason == ReasonTimedOut
}

func lawFireTimeouts(ctx context.Context, c *Client) error {
	_, err := c.fireDueTimers(ctx, 1)
	return err
}

// reopen starts the next process, which has the timeouts.
func (s *lawCrashStore) reopen() {
	s.close(s.clients[0])
	s.clients[0] = s.open(lawCrashRegistry(s.service, s.rules), s.file, s.turns)
}

func (s *lawCrashStore) Do(m ledgerlaws.Move) []ledgerlaws.Result {
	call := m.Calls[0]
	if call.Cut.How == "" {
		if !lawTimesOut(call) {
			return s.lawStore.Do(m)
		}
		c := s.clients[0]
		c.clock.Jump(m.Now.Sub(c.clock.Now()))
		err := lawFireTimeouts(s.t.Context(), c.c)
		return []ledgerlaws.Result{{Says: func(func(int64) int) string { return lawRefusal(err) }}}
	}

	child := lawCrash{Path: s.file, Service: s.service, Case: (&ledgerlaws.Case{Rules: *s.rules, Moves: []ledgerlaws.Move{m}}).String()}
	if s.pool != nil {
		child.DSN, child.Name = s.pool.Config().ConnString(), s.pool.Config().ConnConfig.Database
	}
	before := len(s.State().Steps)
	s.close(s.clients[0]) // SQLite is for one process
	at, sent, lastCommit := child.killed(s.t)
	s.clients[0] = s.open(lawCrashRegistry(s.service, s.rules), s.file, s.turns)
	if at == "" {
		s.sent, s.lastCommit = sent, lastCommit
	} else {
		s.at, s.kept = append(s.at, at), append(s.kept, len(s.State().Steps)-before)
	}
	return []ledgerlaws.Result{{Says: func(func(int64) int) string { return "done" }, Cut: at != ""}}
}

// What the child prints, each on a line of its own.
const lawCrashStops, lawCrashOver = "stops ", "is over after "

// killed runs the child until it stops, and kills it. It answers where that was, or how many statements the child sent if it ended its call,
// and which of them was its last commit.
func (k lawCrash) killed(t testing.TB) (at string, sent, lastCommit int) {
	t.Helper()
	raw, err := json.Marshal(k)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLedgerCrash$", "-test.v")
	cmd.Env = append(os.Environ(), lawCrashEnv+"="+string(raw))
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var all strings.Builder
	over, stopped := false, false
	for lines := bufio.NewScanner(io.TeeReader(out, &all)); !over && lines.Scan(); {
		if at, stopped = strings.CutPrefix(lines.Text(), lawCrashStops); stopped {
			break
		}
		at = ""
		if n, ok := strings.CutPrefix(lines.Text(), lawCrashOver); ok {
			_, err = fmt.Sscan(n, &sent, &lastCommit)
			over = err == nil
		}
	}
	_ = cmd.Process.Kill() // SIGKILL
	_ = cmd.Wait()
	if !stopped && !over {
		t.Fatalf("the child neither stopped nor ended its call:\n%s", all.String())
	}
	return at, sent, lastCommit
}

// lawCrashChild is the whole of the child.
func lawCrashChild(t *testing.T, raw string) {
	var k lawCrash
	if err := json.Unmarshal([]byte(raw), &k); err != nil {
		t.Fatal(err)
	}
	c, err := ledgerlaws.Parse(k.Case)
	if err != nil {
		t.Fatal(err)
	}
	h := &lawHome{t: t}
	if k.DSN != "" {
		cfg, err := pgxpool.ParseConfig(k.DSN)
		if err != nil {
			t.Fatal(err)
		}
		cfg.ConnConfig.Database = k.Name
		cfg.ConnConfig.Tracer = &lawTracer{end: func(...*pgx.Conn) {}}
		if h.pool, err = pgxpool.NewWithConfig(t.Context(), cfg); err != nil {
			t.Fatal(err)
		}
	}
	m := c.Moves[0]
	turns, task := newLawTurns(h.waiting()), &lawTask{cut: m.Calls[0].Cut}
	p := h.open(lawCrashRegistry(k.Service, &c.Rules), k.Path, turns)
	p.clock.Jump(m.Now.Sub(p.clock.Now()))
	task.process = p.lawProcess
	p.die = func() {
		when := "before "
		if task.cut.How == "lost" {
			when = "after "
		}
		fmt.Println(lawCrashStops + when + task.sent[len(task.sent)-1])
		select {} // until the parent kills it
	}
	var failed error
	err = turns.run(t.Context(), 0, []*lawTask{task}, func(ctx context.Context, _ int) {
		if lawTimesOut(m.Calls[0]) {
			failed = lawFireTimeouts(ctx, p.c)
			return
		}
		var cmds []Command
		for _, cmd := range m.Calls[0].Do {
			cmds = append(cmds, lawCommand(cmd))
		}
		failed = p.c.Dispatch(ctx, cmds...)
	})
	if err != nil || failed != nil {
		t.Fatalf("the call failed: %v, %v", err, failed)
	}
	fmt.Printf("%s%d %d\n", lawCrashOver, len(task.sent), task.lastCommit)
}
