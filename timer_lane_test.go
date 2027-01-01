package loom

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
)

// rowRecorder keeps the last query for one row that was sent through a Storage, which
// does not get it.
type rowRecorder struct {
	Storage
	sql  string
	args []any
}

func (r *rowRecorder) QueryRow(_ context.Context, sql string, args ...any) ScanRow {
	r.sql, r.args = sql, args
	return failedRow{}
}

// A claim asks whether anything of its lane goes before its row, and nearly always there is
// nothing. However long the lane is and whatever else is due, it looks in the index of
// the lanes alone.
func TestAClaimReadsItsLaneAlone(t *testing.T) {
	const timers = 5000
	// The whole range that can matter is a condition on the index, and not on what it finds.
	sqlite := regexp.MustCompile(`(?s)loom_timers_lane \(service=\? AND <expr>=\? AND <expr>=\? AND <expr><\?\).*` +
		`loom_timers_lane \(service=\? AND <expr>=\? AND <expr>=\? AND <expr>=\? AND \(fire_at,key\)<\(\?,\?\)\)`)
	postgres := regexp.MustCompile(`(?s)loom_timers_lane [^\n]*\n\s*Index Cond: \(\(hashtextextended\([^\n]* AND \(ROW\(COALESCE\([^\n]*, fire_at, "left"\(key, 100\), hashtextextended\(key, [^\n]*\) < ROW\(`)
	others := regexp.MustCompile(`Seq Scan|SCAN loom_timers`)
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, instances := range []int{1, 3, timers} {
			c := openCloseTest(t, timerConfig(store.Another(t)))
			timerBacklogOf(t, c, timers, instances, nowUTC().Add(-time.Hour))
			rows, err := c.timerRows(t.Context(), `key = $2`, fmt.Sprint("n", timers))
			if err != nil || len(rows) != 1 {
				t.Fatal(rows, err)
			}
			rec := &rowRecorder{Storage: c.db}
			claim := func(fired *dueTimer) {
				c.db = rec
				_, _, _ = c.claimTimer(t.Context(), rows[0], &timerHold{}, fired)
				c.db = rec.Storage
			}
			for _, analyzed := range []bool{false, true} {
				if analyzed {
					execResource(t, c, `ANALYZE loom_timers`)
				}
				claim(nil)
				if c.pool == nil {
					if len(rec.sql) > 4096 {
						t.Errorf("the claim has %d bytes, more than are kept translated", len(rec.sql))
					}
					plan := explainLines(t, c.db, 3, `EXPLAIN QUERY PLAN `+rec.sql, rec.args...)
					if !sqlite.MatchString(plan) || others.MatchString(plan) {
						t.Errorf("%d instances, analyzed: %t: the plan is\n%s", instances, analyzed, plan)
					}
					continue
				}
				for name, fired := range map[string]*dueTimer{"claimed": nil, "handed over": {key: "n1"}} {
					claim(fired)
					for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
						plan := claimPlan(t, c, mode, rec.sql, rec.args)
						if !postgres.MatchString(plan) || others.MatchString(plan) {
							t.Errorf("%d instances, analyzed: %t, %s, %s: the plan is\n%s", instances, analyzed, name, mode, plan)
						}
					}
				}
			}
		}
	})
}

// A page of the due rows is read from its place in the index of the due order, however many are due, also at the same time.
func TestAPageIsReadInTheDueOrder(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if !store.Postgres() {
			return // its index has the whole key
		}
		c := openCloseTest(t, timerConfig(store))
		at := nowUTC().Add(-time.Hour)
		timerBacklogOf(t, c, 20_000, 1, at)
		b, place := &timerBacklog{timerSizes: timerSizes{page: timerPage}}, timerPos{at, "n15"}
		for _, together := range []bool{false, true} {
			if together {
				execResource(t, c, `UPDATE loom_timers SET fire_at=$1`, at)
			}
			execResource(t, c, `ANALYZE loom_timers`)
			for name, p := range map[string]*timerRead{
				"first page": {of: b}, "next page": {of: b, from: place}, "look back": {of: b, back: true, before: &place},
			} {
				rec := &pageRecorder{Storage: c.db}
				c.db = rec
				_ = c.readTimers(t.Context(), p, false)
				c.db = rec.Storage
				plan := claimPlan(t, c, "force_custom_plan", rec.sql, rec.args)
				if !strings.Contains(plan, "loom_timers_order") || strings.Contains(plan, "Sort  (") {
					t.Errorf("%s, all at once: %t: the plan is\n%s", name, together, plan)
				}
			}
		}
	})
}

// pageRecorder keeps the first query for rows that was sent through a Storage, which does not get it.
type pageRecorder struct {
	Storage
	sql  string
	args []any
}

func (r *pageRecorder) Query(_ context.Context, sql string, args ...any) (Rows, error) {
	if r.sql == "" {
		r.sql, r.args = sql, args
	}
	return nil, errors.New("scripted")
}

// The lane of commands that do not say in their JSON where they go has no such index. A
// claim passes what is due before it to others, and never reads the whole table.
func TestAClaimInAWideLane(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c := openCloseTest(t, bareConfig(store))
		timerBacklogOf(t, c, 5000, 1, nowUTC().Add(-time.Hour))
		execResource(t, c, `UPDATE loom_timers SET command_type='BareNote'`)
		execResource(t, c, `ANALYZE loom_timers`)
		rows, err := c.timerRows(t.Context(), `key = 'n1'`)
		if err != nil || len(rows) != 1 {
			t.Fatal(rows, err)
		}
		rec := &rowRecorder{Storage: c.db}
		for _, fired := range []*dueTimer{nil, {key: "n0"}} {
			c.db = rec
			_, _, _ = c.claimTimer(t.Context(), rows[0], &timerHold{}, fired)
			c.db = rec.Storage
			var plan string
			if c.pool == nil {
				plan = explainLines(t, c.db, 3, `EXPLAIN QUERY PLAN `+rec.sql, rec.args...)
			} else {
				plan = claimPlan(t, c, "force_generic_plan", rec.sql, rec.args)
			}
			if strings.Contains(plan, "Seq Scan") || strings.Contains(plan, "SCAN loom_timers") {
				t.Errorf("after %+v the plan is\n%s", fired, plan)
			}
		}
	})
}

// randomText is what no store can compress, so many bytes of it.
func randomText(n int) string {
	raw := make([]byte, n)
	_, _ = cryptorand.Read(raw)
	return base64.RawURLEncoding.EncodeToString(raw)[:n]
}

// wideText is that, with so many characters of four bytes each.
func wideText(n int) string {
	out := make([]rune, n)
	for i := range out {
		out[i] = 0x20000 + rand.Int32N(0xa000)
	}
	return string(out)
}

// An entry of an index on PostgreSQL has room for about 2,700 bytes, and v0.223.0 has no index with more of a timer than
// its service and its key. So whatever those two allow is armed, claimed and fired, and a store that has it migrates. Those
// of one instance keep their order, and each fires once if they are due at the same time and their keys differ late.
func TestLongNamesOfATimer(t *testing.T) {
	names := map[string]struct{ service, namespace, key string }{
		"a namespace and a key":            {"Lease", randomText(1500), randomText(1500)},
		"as long a key as v0.223.0 stores": {"Lease", randomText(1500), randomText(2670)},
		"four bytes for each character":    {"Lease", wideText(375), wideText(660)},
		"a service and a key":              {randomText(1300), "ns", randomText(1300)},
		"as long a service":                {randomText(2580), "ns", randomText(99)},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, long := range names {
			for _, made := range []string{"this release", "v0.223.0"} {
				t.Run(name+", stored by "+made, func(t *testing.T) {
					store := store.Another(t)
					cfg := timerConfig(store)
					cfg.Registry.Service = long.service
					c := openTimerTest(t, cfg, faultschedule.NewClock(timerTestStart))
					log := &noteLog{}
					note := log.note(t)
					arm := timerSchedule
					if made == "v0.223.0" {
						for _, index := range []string{"loom_timers_order", "loom_timers_claimed", "loom_timers_lane"} { // which it does not have
							execResource(t, c, `DROP INDEX `+index)
						}
						arm = oldTimer
					}
					at := timerTestStart.Add(-time.Hour)
					for n, due := range map[string]time.Time{"3": at, "1": at.Add(-time.Second), "2": at.Add(-time.Microsecond), "4": at, "5": at} {
						cmd := note(n).(*timerNote)
						cmd.Namespace = long.namespace
						arm(t, c, cmd, due, long.key+n)
					}
					for range 2 {
						if err := c.Migrate(context.WithValue(t.Context(), workflowMigrationKey{}, true)); err != nil {
							t.Fatal(err)
						}
					}
					timersOf(t, c, 4).untilIdle()
					slices.Sort(log.ran[2:]) // due at the same time
					log.want(t, "1", "2", "3", "4", "5")
				})
			}
		}
	})
}

// claimPlan is PostgreSQL's plan for a claim, which it does not run.
func claimPlan(t *testing.T, c *Client, mode, sql string, args []any) string {
	t.Helper()
	conn, err := c.db.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	defer func() {
		for _, sql := range []string{`DEALLOCATE claim`, `RESET plan_cache_mode`} {
			if _, err := conn.Exec(context.WithoutCancel(t.Context()), sql); err != nil {
				t.Error(err)
			}
		}
	}()
	values := make([]string, len(args))
	for i, a := range args {
		switch a := a.(type) {
		case time.Time:
			values[i] = "'" + a.Format(time.RFC3339Nano) + "'"
		case []string:
			values[i] = "ARRAY['" + strings.Join(a, "','") + "']"
		default:
			values[i] = "'" + fmt.Sprint(a) + "'"
		}
	}
	for _, sql := range []string{`SET plan_cache_mode=` + mode, `PREPARE claim AS ` + sql} {
		if _, err := conn.Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	return explainLines(t, conn, 0, `EXPLAIN EXECUTE claim(`+strings.Join(values, ", ")+`)`)
}

// listed fails unless whoever lists timers says of the only one that it goes to that instance at that time, and
// not to one in the namespace "another".
func listed(t *testing.T, c *Client, to timerNote, at time.Time) {
	t.Helper()
	w := httptest.NewRecorder()
	c.apiTimers(w, httptest.NewRequest(http.MethodGet, "/", nil))
	if body := w.Body.String(); !strings.Contains(body, `"namespace":"ns"`) || strings.Contains(body, "another") {
		t.Errorf("the console lists %s", body)
	}
	// Whoever looks at an instance, or takes a fixture of it, sees the timers that are its own.
	for _, id := range []uuid.UUID{to.AggregateID, timerBacklogInstance(9)} {
		for _, ns := range []string{"ns", "another"} {
			if err := c.Dispatch(t.Context(), &timerNote{CommandBase: CommandBase{id, ns}, Name: "an event"}); err != nil {
				t.Fatal(err)
			}
			execResource(t, c, `INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look) VALUES ($1,'Lease',$2,$3,$4)
				ON CONFLICT DO NOTHING`, c.reg.Service, ns, id, at)
			want := 0
			if id == to.AggregateID && ns == "ns" {
				want = 1
			}
			s, ok, err := c.readWorkflow(t.Context(), c.db, loopInstance{"Lease", ns, id})
			if err != nil || !ok || len(s.Open.Commands) != want {
				t.Errorf("open in %s for %s: %+v, %t, %v", ns, id, s.Open.Commands, ok, err)
			}
			for _, o := range s.Open.Commands {
				if o.Owner != "timer" || o.Deadline == nil || o.Deadline.Sub(at).Abs() > time.Second || o.Version != 1 {
					t.Errorf("it is open as %+v", o)
				}
			}
			f, err := c.CaptureFixture(t.Context(), CaptureOptions{Aggregate: "Lease", Namespace: ns, ID: id, At: at})
			if err != nil {
				t.Fatal(err)
			}
			if n := len(f.Tables["loom_timers"]); n != want {
				t.Errorf("a fixture in %s for %s has %d timers", ns, id, n)
			}
		}
	}
	replayed := &replayRun{c: c, i: &isolation{now: nowUTC}, seen: map[string]bool{}}
	if err := replayed.collect(t.Context()); err != nil {
		t.Error(err)
	}
	for _, d := range replayed.deadlines {
		if d.Kind == "timer" && d.Instance.Namespace != "ns" {
			t.Errorf("a replay reports %+v", d)
		}
	}
}

// v0.223.0 leaves the namespace column of a key as it was when the key is armed again for
// another one. The command says where it goes, to whoever asks.
func TestATimerIsInTheNamespaceOfItsCommand(t *testing.T) {
	commands := map[string]struct {
		config  func(e2e.ResourceStore) Config
		command func(timerNote) Command
	}{
		"embeds CommandBase": {timerConfig, func(n timerNote) Command { return &n }},
		"says it by hand":    {bareConfig, func(n timerNote) Command { return &bareNote{n.Namespace, n.AggregateID, n.Name} }},
		"cannot be read": {func(store e2e.ResourceStore) Config {
			cfg := timerConfig(store)
			notes := cfg.Registry.Aggregates[0].Commands
			notes[len(notes)-1].New = nil
			return cfg
		}, func(n timerNote) Command { return &n }},
		"overrides its target": {overriddenConfig, func(n timerNote) Command { return overridden(n, timerBacklogInstance(9)) }},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, kind := range commands {
			t.Run(name, func(t *testing.T) {
				c := openCloseTest(t, kind.config(store.Another(t)))
				to := *timerNoteTo(t, func(string) error { return nil })("note").(*timerNote)
				from := to
				from.Namespace = "another"
				at := nowUTC().Add(time.Hour)
				oldTimer(t, c, kind.command(from), at, "key")
				oldTimer(t, c, kind.command(to), at, "key")

				listed(t, c, to, at)
				// This release corrects the column as well.
				timerSchedule(t, c, kind.command(to), at, "key")
				if n := countResource(t, c, `SELECT count(*) FROM loom_timers WHERE namespace='ns'`); n != 1 {
					t.Error("the column still has the namespace it was armed for first")
				}
			})
		}
	})
}

// A timerNote that goes elsewhere than its CommandBase says.
type movedNote struct{ timerNote }

func (n *movedNote) CommandTarget() (string, uuid.UUID) { return "moved", n.AggregateID }

// One whose namespace has another name in its JSON, though it reads the usual one too.
type renamedNote struct {
	AggregateID uuid.UUID `json:"aggregate_id"`
	Namespace   string
}

func (n *renamedNote) CommandTarget() (string, uuid.UUID) { return n.Namespace, n.AggregateID }
func (*renamedNote) LoomCommand() string                  { return "Renamed" }

// The same, in one whose own method only a pointer to it has.
type pointedNote struct {
	timerNote
	CommandBase
}

func (n *pointedNote) CommandTarget() (string, uuid.UUID) {
	if n.Name != "" {
		return n.Name, n.CommandBase.AggregateID
	}
	return n.CommandBase.CommandTarget()
}

// One that writes its JSON itself.
type encodedNote struct {
	CommandBase
	Name string
}

func (encodedNote) LoomCommand() string { return "Encoded" }
func (n encodedNote) MarshalJSON() ([]byte, error) {
	if n.Name == "" {
		return json.Marshal(n.CommandBase)
	}
	return json.Marshal(map[string]string{"name": n.Name})
}

// One with a field of its own by a name that CommandBase uses.
type shadowingNote struct {
	CommandBase
	Space string `json:"namespace"`
}

func (shadowingNote) LoomCommand() string { return "Shadowing" }

// Its CommandBase is under a name of its own.
type nestedNote struct {
	CommandBase `json:"to"`
}

func (nestedNote) LoomCommand() string { return "Nested" }

// One that does without a target.
type panickyNote struct{ timerNote }

func (n *panickyNote) CommandTarget() (string, uuid.UUID) { panic("no " + n.Name) }

// The statements read from a command's JSON where it goes, so they are asked only about
// commands that say it there.
func TestTargetInJSON(t *testing.T) {
	for _, tc := range []struct {
		command func() Command
		want    bool
	}{
		{func() Command { return &timerNote{} }, true},
		{func() Command { return &bareNote{} }, false},
		{func() Command { return &sqtSetThing{} }, false},
		{func() Command { return &movedNote{} }, false},
		{func() Command { return &renamedNote{} }, false},
		{func() Command { return &panickyNote{} }, false},
		{func() Command { return &overriddenNote{} }, false},
		{func() Command { return &pointedNote{} }, false},
		{func() Command { return &encodedNote{} }, false},
		{func() Command { return &shadowingNote{} }, false},
		{func() Command { return &nestedNote{} }, false},
	} {
		if got := targetInJSON(tc.command); got != tc.want {
			t.Errorf("%T: %t", tc.command(), got)
		}
	}
}

// oldSpellings are ways in which a command that was written by hand can have stored its target. This build
// reads each, as its CommandBase does, and a statement finds something else, or nothing.
var oldSpellings = map[string]func(ns string, id uuid.UUID) map[string]any{
	"another case of namespace": func(ns string, id uuid.UUID) map[string]any {
		return map[string]any{"aggregate_id": id, "Namespace": ns}
	},
	"another case of aggregate_id": func(ns string, id uuid.UUID) map[string]any {
		return map[string]any{"Aggregate_ID": id, "namespace": ns}
	},
	"an ID without hyphens": func(ns string, id uuid.UUID) map[string]any {
		return map[string]any{"aggregate_id": strings.ReplaceAll(id.String(), "-", ""), "namespace": ns}
	},
	"an ID in capitals": func(ns string, id uuid.UUID) map[string]any {
		return map[string]any{"aggregate_id": strings.ToUpper(id.String()), "namespace": ns}
	},
	"an ID as a URN": func(ns string, id uuid.UUID) map[string]any {
		return map[string]any{"aggregate_id": id.URN(), "namespace": ns}
	},
	"an ID in braces": func(ns string, id uuid.UUID) map[string]any {
		return map[string]any{"aggregate_id": "{" + id.String() + "}", "namespace": ns}
	},
}

// spellTimer has a timer's command as an older build may have stored it. The row's column has the namespace
// that its key was armed for first.
func spellTimer(t *testing.T, c *Client, key string, spelling map[string]any) {
	t.Helper()
	spelling["Name"] = key
	old, err := json.Marshal(spelling)
	if err != nil {
		t.Fatal(err)
	}
	execResource(t, c, `UPDATE loom_timers SET namespace='another', command=$1 WHERE key=$2`, old, key)
}

// Before the type of a command embedded CommandBase it may have been written by hand, with JSON that is still
// read, but where a statement does not find its target. If an older build also armed its key again for another
// namespace, the row says the wrong one. Such timers keep their order among the others of their instance, in one client
// and between two.
func TestAnOldSpellingKeepsTheOrder(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, spelling := range oldSpellings {
			for clients := 1; clients <= 2; clients++ {
				t.Run(fmt.Sprintf("%s, %d clients", name, clients), func(t *testing.T) {
					t.Parallel()
					store := store.Own(t)
					log := &noteLog{}
					note := log.note(t, "1")
					var all []*Client
					var looked []func()
					for range clients {
						cfg := timerConfig(store)
						cfg.DB = timerPool(t, store, 8)
						all = append(all, openCloseTest(t, cfg))
					}
					c := all[0]
					past := nowUTC().Add(-time.Hour)
					for i, name := range []string{"1", "2", "3"} {
						cmd := note(name).(*timerNote)
						timerSchedule(t, c, cmd, past.Add(time.Duration(i)*time.Second), name)
						if name == "1" {
							spellTimer(t, c, name, spelling(cmd.Namespace, cmd.AggregateID))
						}
					}
					for _, c := range all {
						looked = append(looked, startPolled(t, c))
					}
					log.gates["1"].reached(t, "the first timer")
					for _, looked := range looked {
						looked()
					}
					log.gates["1"].release()
					eventually(t, "all of them", func() bool { return countResource(t, c, `SELECT count(*) FROM loom_timers`) == 0 })
					log.want(t, "1", "2", "3")
				})
			}
		}
	})
}

// Whoever lists such timers sees them where they go too, also in a client that has started no runner.
func TestAnOldSpellingIsListedWhereItGoes(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, spelling := range oldSpellings {
			t.Run(name, func(t *testing.T) {
				c := openCloseTest(t, timerConfig(store.Another(t)))
				to := *timerNoteTo(t, func(string) error { return nil })("key").(*timerNote)
				at := nowUTC().Add(time.Hour)
				timerSchedule(t, c, &to, at, "key")
				spellTimer(t, c, "key", spelling(to.Namespace, to.AggregateID))
				listed(t, c, to, at)
			})
		}
	})
}

// SQLite stores a text with any bytes, and a lane names them as they are: a key, a service, a type or an aggregate that is no
// UTF-8 fires as any other. PostgreSQL refuses such a text, so there nothing is armed.
func TestATimerFiresWhateverBytesItsNamesHave(t *testing.T) {
	const odd = "\xff\x00\xc3" // no UTF-8, with a NUL, and with the start of a character at the end
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, name := range []string{"Every", "ScheduleDef", "key", "namespace", "command type", "another command's type", "aggregate", "aggregate with one lane", "event's service", "event's namespace", "event's aggregate"} {
			t.Run(name, func(t *testing.T) {
				var ran atomic.Int64
				cfg := timerConfig(store.Another(t))
				agg := cfg.Registry.Aggregates[0]
				note := &oddNote{CommandBase: CommandBase{Namespace: "ns", AggregateID: uuid.New()}, name: "OddNote"}
				def := &CommandDef{Name: "OddNote", New: func() Command { return &oddNote{name: note.name} }, Emits: []string{"LeaseNoted"},
					Handle: func(context.Context, AggregateState, Command) ([]any, error) {
						ran.Add(1)
						return []any{&intentEvent{}}, nil
					}}
				evt := &Event{Service: "Lease", Namespace: "ns", AggregateType: "Lease", AggregateID: uuid.New(), GlobalSeq: 1000,
					Version: 1, Type: "LeaseNoted", SchemaVersion: 1, Data: &intentEvent{}}
				key := "key"
				switch name {
				case "ScheduleDef":
					cfg.Registry.Schedules = []*ScheduleDef{{Name: odd, Command: "OddNote", Every: time.Hour, New: func() Command { return note }}}
				case "key":
					key = odd
				case "namespace":
					note.Namespace = odd
				case "command type":
					note.name, def.Name = odd, odd
				case "another command's type":
					agg.Commands = append(agg.Commands, &CommandDef{Name: odd, New: func() Command { return &oddNote{name: odd} }})
				case "aggregate":
					agg.Name = odd
				case "aggregate with one lane":
					agg.Name = odd
					def.New = func() Command { return &wideOddNote{oddNote{name: note.name}} }
				case "event's service":
					evt.Service = odd
				case "event's namespace":
					evt.Namespace = odd
				case "event's aggregate":
					evt.AggregateType = odd
				}
				agg.Commands = append(agg.Commands, def)
				react := &ReactorDef{Name: "react", Events: []string{"LeaseNoted"}, Retry: &RetryPolicy{Max: 3, Min: time.Second, MaxBackoff: time.Second},
					React: func(context.Context, *Event) ([]Command, error) { ran.Add(1); return nil, nil }}
				cfg.Registry.Processes = []*ReactorDef{react}
				clock := faultschedule.NewClock(timerTestStart)
				c, other := openTimerTest(t, cfg, clock), openTimerTest(t, cfg, clock)

				var err error
				switch {
				case strings.HasPrefix(name, "event"):
					err = c.exhausted(t.Context(), "process:react", react, evt, errors.New("scripted"), 3)
				case name == "Every":
					for _, c := range []*Client{c, other} {
						if err := c.Every(odd, time.Hour, func(context.Context) error { ran.Add(1); return nil }); err != nil {
							t.Fatal(err)
						}
					}
					fallthrough
				case name == "ScheduleDef":
					err = c.ensureSchedules(t.Context())
				default:
					err = c.Schedule(t.Context(), WithKey(At(note, timerTestStart.Add(-time.Hour)), key))
				}
				inRow := !strings.HasPrefix(name, "aggregate") && name != "another command's type"
				if store.Postgres() && inRow {
					if err == nil || countResource(t, c, `SELECT count(*) FROM loom_timers`) != 0 {
						t.Fatalf("it was armed: %v", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}

				// Another client has it first, and gives it back. This one has seen that, and asks for that very row.
				execResource(t, c, `UPDATE loom_timers SET fire_at=$1`, timerTestStart.Add(-time.Hour))
				rows, err := c.timerRows(t.Context(), "true")
				if err != nil || len(rows) != 1 {
					t.Fatal(rows, err)
				}
				giveBack := claimTimerBy(t, other, rows[0].key)
				r := timersOf(t, c, 4)
				r.step()
				r.fires()
				giveBack()
				b := r.backlogOf(rows[0].lane)
				if b.queue(rows[0].lane).head != rows[0].key {
					t.Fatalf("it does not know who has %q", rows[0].lane)
				}
				r.poll()
				b.order = []int{timerCheck, timerBack, timerRefill, timerSweep}
				r.backlogs = append([]*timerBacklog{b}, slices.DeleteFunc(r.backlogs, func(other *timerBacklog) bool { return other == b })...)
				p := r.wants()
				if len(p.heads) != 1 {
					t.Fatalf("it reads %+v, and does not ask for the row", p)
				}
				if err := c.readTimers(t.Context(), p, true); err != nil {
					t.Fatal(err)
				}
				if len(p.rows) != 1 || p.rows[0].key != rows[0].key || p.rows[0].lane != rows[0].lane {
					t.Fatalf("it found %+v for %q", p.rows, p.heads)
				}
				if err := r.took(p); err != nil {
					t.Fatal(err)
				}
				r.refill()
				r.fires(rows[0].key)
				r.ends()
				if store.Postgres() && agg.Name == odd { // it refuses the event
					if n := countResource(t, c, `SELECT count(*) FROM loom_dead_letters`); n != 1 {
						t.Fatalf("%d are parked", n)
					}
				} else if n := ran.Load(); n != 1 {
					t.Fatalf("it ran %d times", n)
				}
				left := 0
				if name == "Every" || name == "ScheduleDef" {
					left = 1
				}
				if n := countResource(t, c, `SELECT count(*) FROM loom_timers WHERE fire_at > now()`); n != left {
					t.Fatalf("%d timers wait, want %d", n, left)
				}
				if n := countResource(t, c, `SELECT count(*) FROM loom_timers WHERE fire_at <= now()`); n != 0 {
					t.Fatal("it is due still")
				}
			})
		}
	})
}

// oddNote is a command of a type that is only known when it runs.
type oddNote struct {
	CommandBase
	name string
}

func (n *oddNote) LoomCommand() string { return n.name }

// wideOddNote is one whose type does not show that its target is in the JSON.
type wideOddNote struct{ oddNote }

// No two lanes have one name, and each says what it was made of.
func TestALaneKeepsEachByte(t *testing.T) {
	seen := map[string][]string{}
	for _, parts := range [][]string{{"tick", "a"}, {"tick", "\xff"}, {"tick", "\xfe"}, {"tick", "\ufffd"}, {"tick", "\x00"}, {"tick", ""}, {"tick"},
		{"command", "a", "b:1", "c"}, {"command", "a", "b", ":1c"}, {"command", "a", "b", "1:c"}, {"command", "a1:b", "", "c"}, {"command", "3:a", "\"", "\n"}} {
		lane := timerLane(parts...)
		if other, ok := seen[lane]; ok {
			t.Errorf("%q and %q are one lane", parts, other)
		}
		seen[lane] = parts
		if got, ok := laneParts(lane); !ok || !slices.Equal(got, parts) {
			t.Errorf("%q came back as %q", parts, got)
		}
	}
	for _, lane := range []string{"tick", "4:tic", "-1:", "x:tick", "4:tick3:ab", ":", "99999999999999999999:a"} {
		if parts, ok := laneParts(lane); ok {
			t.Errorf("%q is no lane, and was read as %q", lane, parts)
		}
	}
}

const shapeID = "6c1f3d0e-8a52-4b7c-9d3e-2f5a7b9c1d4e"

func nestedCommand(name string, lists int) string {
	return `{"aggregate_id":"` + shapeID + `","namespace":"ns","Name":"` + name + `","p":` + strings.Repeat("[", lists) + strings.Repeat("]", lists) + `}`
}

// storedShapes are the texts that the columns command and meta can hold, whoever wrote them. The outcome is that of v0.223.0
// (docs/measurements/release-candidate/results/timer-shapes-v0.223.0.txt).
func storedShapes() (shapes []storedShape) {
	const id, ns = `"aggregate_id":"` + shapeID + `"`, `"namespace":"ns"`
	for name, command := range map[string]string{
		"999 levels": nestedCommand("", 998), "1000 levels": nestedCommand("", 999), "1001 levels": nestedCommand("", 1000), "5000 levels": nestedCommand("", 4999),
		"id twice": `{` + id + `,` + id + `,` + ns + `}`, "namespace twice": `{` + id + `,"namespace":"a",` + ns + `}`,
		"id null": `{"aggregate_id":null,` + ns + `}`, "event is a list": `{` + id + `,` + ns + `,"event":[1]}`,
		"large": `{` + id + `,` + ns + `,"p":"` + strings.Repeat("x", 1<<20) + `"}`,
	} {
		shapes = append(shapes, storedShape{name, command, `{}`, true})
	}
	for name, command := range map[string]string{ // which Go cannot make a command of, or not one that may run
		"list": `[1]`, "text": `"a"`, "number": `5`, "null": `null`, "empty object": `{}`, "empty text": ``,
		"namespace null": `{` + id + `,"namespace":null}`, "id number": `{"aggregate_id":5,` + ns + `}`, "id list": `{"aggregate_id":[1],` + ns + `}`,
		"namespace number": `{` + id + `,"namespace":5}`, "namespace fraction": `{` + id + `,"namespace":1.50}`, "namespace true": `{` + id + `,"namespace":true}`,
		"namespace list": `{` + id + `,"namespace":["ns", 1]}`, "namespace object": `{` + id + `,"namespace":{"a": 1}}`,
	} {
		shapes = append(shapes, storedShape{name, command, `{}`, false})
	}
	for name, meta := range map[string]string{"list": `[1]`, "text": `"a"`, "number": `5`, "null": `null`, "empty text": ``, "name twice": `{"actor":"a","actor":"b"}`,
		"deep": strings.Repeat("[", 1001) + strings.Repeat("]", 1001), "large": `{"actor":"` + strings.Repeat("x", 1<<20) + `"}`} {
		shapes = append(shapes, storedShape{"meta " + name, `{` + id + `,` + ns + `}`, meta, true})
	}
	slices.SortFunc(shapes, func(a, b storedShape) int { return strings.Compare(a.name, b.name) })
	return shapes
}

type storedShape struct {
	name, command, meta string
	runs                bool // or it is parked
}

// SQLite cannot read each text that Go stores: it gives up at 1,000 levels. PostgreSQL has functions that fail for what is not an
// object. Whatever a store holds, it can be migrated, v0.223.0 can go on writing it, each timer fires, and so do the ordinary ones beside it.
func TestATimerFiresWhateverIsStoredOfIt(t *testing.T) { fireStoredShapes(t, true) }

// The others of its aggregate share a lane with a command that does not say where it goes. Alone each has the lane that it says.
func TestATimerFiresWhateverIsStoredOfItAlone(t *testing.T) { fireStoredShapes(t, false) }

func fireStoredShapes(t *testing.T, together bool) {
	shapes := storedShapes()
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		store = store.Own(t)
		const kinds = 3 // a command, a retry, a tick
		var mu sync.Mutex
		ran := 0
		cfg := timerConfig(store)
		notes := cfg.Registry.Aggregates[0].Commands
		notes[len(notes)-1].Handle = func(context.Context, AggregateState, Command) ([]any, error) {
			mu.Lock()
			defer mu.Unlock()
			ran++
			return []any{&intentEvent{}}, nil
		}
		clock := faultschedule.NewClock(timerTestStart)
		open := func(t *testing.T) *Client {
			c := openTimerTest(t, cfg, clock)
			for _, shape := range shapes {
				if err := c.Every(shape.name, 1000*time.Hour, func(context.Context) error { mu.Lock(); defer mu.Unlock(); ran++; return nil }); err != nil {
					t.Fatal(err)
				}
			}
			return c
		}
		types := [kinds]string{"NoteTimer", retryTimerType, tickType}
		keys := [kinds]string{"command ", retryTimerType + ":process:react/Lease:", scheduleKeyPrefix}
		at := timerTestStart.Add(-time.Hour)
		insert := func(t *testing.T, c *Client, kind int, shape storedShape) {
			t.Helper()
			execResource(t, c, `INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at) VALUES ('Lease','ns',$1,$2,$3,$4,$5)`,
				keys[kind]+shape.name, types[kind], []byte(shape.command), []byte(shape.meta), at)
		}
		refused := func(shape storedShape) bool { return store.Postgres() && (shape.command == "" || shape.meta == "") }
		ordinary := storedShape{"ordinary", nestedCommand("ordinary", 1), `{}`, true}
		// fire has a new client, which knows nothing yet, fire all there is.
		fire := func(t *testing.T, wantRan, wantParked, ticks int) {
			t.Helper()
			c := open(t)
			if err := c.widenLanes(t.Context()); err != nil {
				t.Fatal(err)
			}
			timersOf(t, c, 4).untilIdle()
			mu.Lock()
			defer mu.Unlock()
			if parked := countResource(t, c, `SELECT count(*) FROM loom_dead_letters`); ran != wantRan || parked != wantParked {
				t.Errorf("%d ran and %d are parked, want %d and %d", ran, parked, wantRan, wantParked)
			}
			if due, waits := countResource(t, c, `SELECT count(*) FROM loom_timers WHERE fire_at <= now()`), countResource(t, c, `SELECT count(*) FROM loom_timers`); due != 0 || waits != ticks {
				t.Errorf("%d are due still, and %d wait, want %d", due, waits, ticks)
			}
			ran = 0
			execResource(t, c, `DELETE FROM loom_dead_letters`)
			execResource(t, c, `DELETE FROM loom_timers`)
		}

		if together { // in a store of v0.223.0
			c := open(t)
			for _, index := range []string{"loom_timers_order", "loom_timers_claimed", "loom_timers_lane"} { // which it does not have
				execResource(t, c, `DROP INDEX `+index)
			}
			insert(t, c, 0, ordinary)
			wantRan, wantParked, ticks := 1, 0, 0
			for _, shape := range shapes {
				if refused(shape) {
					continue
				}
				for kind := range kinds {
					insert(t, c, kind, shape)
				}
				ticks++
				wantRan++    // the tick
				wantParked++ // the retry
				if shape.runs {
					wantRan++
				} else {
					wantParked++
				}
			}
			for range 2 {
				if err := c.Migrate(context.WithValue(t.Context(), workflowMigrationKey{}, true)); err != nil {
					t.Fatal(err)
				}
			}
			// Whoever lists them reads each too.
			recorder := httptest.NewRecorder()
			if c.apiTimers(recorder, httptest.NewRequest(http.MethodGet, "/timers?limit=1000", nil)); recorder.Code != http.StatusOK {
				t.Errorf("/timers: %d %s", recorder.Code, recorder.Body)
			}
			if page, err := c.Retries(t.Context(), RetryFilter{}); err != nil || len(page.Items) != ticks {
				t.Errorf("%d retries, want %d: %v", len(page.Items), ticks, err)
			}
			if _, err := c.WorkflowVersions(t.Context()); err != nil {
				t.Errorf("the open work at each version: %v", err)
			}
			fire(t, wantRan, wantParked, ticks)
			return
		}
		c := open(t)
		for _, shape := range shapes {
			if refused(shape) {
				continue
			}
			t.Run(shape.name, func(t *testing.T) {
				insert(t, c, 0, ordinary)
				for kind := range kinds {
					insert(t, c, kind, shape)
				}
				if shape.runs {
					fire(t, 3, 1, 1)
				} else {
					fire(t, 2, 2, 1)
				}
			})
		}
	})
}

// A build may find commands that it does not know, of any name: also one that reads like an aggregate or a record that it has. Each is
// claimed and parked, as in v0.223.0, and holds up none of theirs, also if it does not say where it goes. Those of the
// aggregate have a lane for each instance, and those of the record share one (targetInJSON).
func TestAnUnknownCommandIsNoneOfAnAggregateOrRecord(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		unknown := []string{"aggregate Lease", "record Card", "aggregate", "record", "Lease", "Card", "command NoteTimer", "retry"}
		for name, stored := range map[string]string{"with a target": nestedCommand("", 1), "without a target": `{}`} {
			t.Run(name, func(t *testing.T) {
				var notes, cards atomic.Int64
				cfg := timerConfig(store.Another(t))
				known := cfg.Registry.Aggregates[0].Commands
				known[len(known)-1].Handle = func(context.Context, AggregateState, Command) ([]any, error) {
					notes.Add(1)
					return []any{&intentEvent{}}, nil
				}
				cfg.Registry.Records = []*RecordDef{{Name: "Card", NewState: func() any { return new(tinState) },
					Commands: []*RecordCommandDef{{Name: "SetCard", New: func() Command { return new(cardCmd) },
						Handle: func(context.Context, any, Command) ([]any, error) { cards.Add(1); return nil, nil }}}}}
				c := openTimerTest(t, cfg, faultschedule.NewClock(timerTestStart))
				if err := c.widenLanes(t.Context()); err != nil {
					t.Fatal(err)
				}
				base := CommandBase{Namespace: "ns", AggregateID: uuid.MustParse(shapeID)}
				at := func(n int) time.Time { return timerTestStart.Add(time.Duration(n-100) * time.Second) }
				for i, due := range []int{1, 3} { // one behind the unknown ones too
					timerSchedule(t, c, &timerNote{CommandBase: base}, at(due), fmt.Sprint("note ", i))
					timerSchedule(t, c, &cardCmd{tinCmd{CommandBase: base}}, at(due), fmt.Sprint("card ", i))
				}
				for _, name := range unknown {
					execResource(t, c, `INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at) VALUES ('Lease','ns',$1,$1,$2,'{}',$3)`,
						name, []byte(stored), at(2))
				}
				timersOf(t, c, 4).untilIdle()
				if n, m := notes.Load(), cards.Load(); n != 2 || m != 2 {
					t.Errorf("%d commands of the aggregate ran and %d of the record, want 2 of each", n, m)
				}
				rows, err := c.db.Query(t.Context(), `SELECT envelope->>'command_type' FROM loom_dead_letters`)
				if err != nil {
					t.Fatal(err)
				}
				parked, err := collectRows(rows, func(row ScanRow) (name string, err error) { return name, row.Scan(&name) })
				if err != nil {
					t.Fatal(err)
				}
				want := slices.Sorted(slices.Values(unknown))
				if slices.Sort(parked); !slices.Equal(parked, want) {
					t.Errorf("parked are %q, want %q", parked, want)
				}
				if n := countResource(t, c, `SELECT count(*) FROM loom_timers`); n != 0 {
					t.Errorf("%d are left", n)
				}
				if c.wideLane(c.commandOwner("NoteTimer")) {
					t.Error("the commands of the aggregate share a lane, for one that is not theirs")
				}
			})
		}
	})
}

// A registry that was written by hand may have several entries of one name, or one command in two entries. Each command that
// it holds is in the group of its own owner, once, and in no other.
func TestEachCommandIsInTheGroupOfItsOwner(t *testing.T) {
	type entry struct {
		kind, name string
		commands   []string
	}
	agg := func(name string, commands ...string) entry { return entry{ownerAggregate, name, commands} }
	rec := func(name string, commands ...string) entry { return entry{ownerRecord, name, commands} }
	// The last three are the later steps, and its timeout comes by itself.
	led := func(name string, commands ...string) entry { return entry{ownerLedger, name, commands} }
	for name, entries := range map[string][]entry{
		"nothing":                                {},
		"an entry without commands":              {agg("A"), rec("R")},
		"ordinary ones":                          {agg("A", "a", "b"), agg("B", "c"), rec("R", "d")},
		"two of one name, different commands":    {agg("A", "a"), agg("B", "b"), agg("A", "c"), rec("R", "d"), rec("R", "e")},
		"two of one name, the same commands":     {agg("A", "a", "b"), agg("A", "a", "b"), rec("R", "c"), rec("R", "c")},
		"two of one name, some commands in both": {agg("A", "a", "b"), agg("A", "b", "c"), rec("R", "d", "e"), rec("R", "e", "f")},
		"an aggregate and a record of one name":  {agg("A", "a"), rec("A", "b")},
		"these two with one command":             {agg("A", "a"), rec("A", "a", "b")},
		"one command in two entries":             {agg("A", "a"), agg("B", "a", "b"), rec("R", "a", "c"), rec("S", "c", "d")},
		"one command twice in an entry":          {agg("A", "a", "a"), rec("R", "b", "b")},
		"entries whose commands are all others'": {agg("A", "a"), agg("B", "a"), rec("R", "a")},
		"ledgers":                                {led("L", "p", "q", "s", "f", "r"), led("M", "s2", "f2", "r2"), agg("A", "a"), rec("R", "d")},
		"a ledger named like an aggregate":       {agg("L", "a"), led("L", "p", "s", "f", "r")},
		"commands named like owners":             {agg("A", "R", "record R"), rec("R", "A", "aggregate A", "")},
	} {
		t.Run(name, func(t *testing.T) {
			c := &Client{reg: &Registry{}}
			owners, known := map[timerOwner]bool{retryOwner: true}, map[string]bool{}
			for _, e := range entries {
				owners[timerOwner{e.kind, e.name}] = true
				a, r := &AggregateDef{Name: e.name}, &RecordDef{Name: e.name}
				for _, command := range e.commands {
					known[command] = true
					a.Commands = append(a.Commands, &CommandDef{Name: command})
					r.Commands = append(r.Commands, &RecordCommandDef{Name: command})
				}
				switch e.kind {
				case ownerAggregate:
					c.reg.Aggregates = append(c.reg.Aggregates, a)
				case ownerRecord:
					c.reg.Records = append(c.reg.Records, r)
				case ownerLedger:
					posts, steps := e.commands[:len(e.commands)-3], e.commands[len(e.commands)-3:]
					l := &LedgerDef{Name: e.name, Settle: LedgerStepDef{Command: steps[0]}, Fail: LedgerStepDef{Command: steps[1]}, Return: LedgerStepDef{Command: steps[2]}}
					for _, post := range posts {
						l.Transfers = append(l.Transfers, LedgerTransferDef{Name: post, Command: post})
					}
					c.reg.Ledgers, known[timeoutCommand(e.name)] = append(c.reg.Ledgers, l), true
				}
			}
			in := map[string][]timerOwner{}
			for owner := range owners {
				names, defs := c.ownedCommands(owner)
				if len(names) != len(defs) {
					t.Errorf("%v has %d names and %d commands", owner, len(names), len(defs))
				}
				for _, name := range names {
					in[name] = append(in[name], owner)
				}
			}
			for command := range known {
				if want := []timerOwner{c.commandOwner(command)}; !slices.Equal(in[command], want) || !owners[want[0]] {
					t.Errorf("%q is in the groups %v, want %v", command, in[command], want)
				}
			}
			if len(in) != len(known) {
				t.Errorf("%v are in groups, and the registry has %v", in, known)
			}
			unknown := c.commandOwner("unknown")
			if names, _ := c.ownedCommands(unknown); owners[unknown] || !slices.Equal(names, []string{"unknown"}) {
				t.Errorf("an unknown command is of %v, which has %q", unknown, names)
			}
		})
	}
}

// The commands of all entries of a name share the lanes, and a timer for one of any entry fires, in due order.
func TestEntriesOfOneNameShareTheirLanes(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, kind := range []string{ownerAggregate, ownerRecord} {
			t.Run(kind, func(t *testing.T) {
				var mu sync.Mutex
				var ran []string
				cfg := timerConfig(store.Another(t))
				entry := func(name string, commands ...string) {
					agg := &AggregateDef{Name: name, NewState: func() AggregateState { return &intentState{} }}
					rec := &RecordDef{Name: name, NewState: func() any { return new(tinState) }}
					for _, command := range commands {
						runs := func() { mu.Lock(); defer mu.Unlock(); ran = append(ran, command) }
						made := func() Command { return &oddNote{name: command} }
						agg.Commands = append(agg.Commands, &CommandDef{Name: command, New: made, Emits: []string{"LeaseNoted"},
							Handle: func(context.Context, AggregateState, Command) ([]any, error) {
								runs()
								return []any{&intentEvent{}}, nil
							}})
						rec.Commands = append(rec.Commands, &RecordCommandDef{Name: command, New: made,
							Handle: func(context.Context, any, Command) ([]any, error) { runs(); return nil, nil }})
					}
					if kind == ownerAggregate {
						cfg.Registry.Aggregates = append(cfg.Registry.Aggregates, agg)
					} else {
						cfg.Registry.Records = append(cfg.Registry.Records, rec)
					}
				}
				entry("Twice", "First")
				entry("Another", "First", "Third")
				entry("Twice", "Second", "Third")
				c := openTimerTest(t, cfg, faultschedule.NewClock(timerTestStart))
				base := CommandBase{Namespace: "ns", AggregateID: uuid.New()}
				arm := func(command string, at int, key string) {
					timerSchedule(t, c, &oddNote{base, command}, timerTestStart.Add(time.Duration(at-100)*time.Second), key)
				}
				arm("Second", 1, "a")
				arm("First", 5, "b")
				arm("Second", 3, "c")
				arm("Second", 2, "d")
				arm("First", 2, "d") // the same key and time, for a command of the other entry
				arm("Third", 4, "e") // of another name, and so of another lane
				rows, err := c.timerRows(t.Context(), `key = 'b'`)
				if err != nil || len(rows) != 1 {
					t.Fatal(rows, err)
				}
				if err := fireTimerBy(t, c, rows[0]); err == nil {
					t.Error("the last was claimed before the others")
				}
				timersOf(t, c, 4).untilIdle()
				twice := slices.DeleteFunc(slices.Clone(ran), func(command string) bool { return command == "Third" })
				if want := []string{"Second", "First", "Second", "First"}; !slices.Equal(twice, want) || len(ran) != len(want)+1 {
					t.Errorf("%q ran, want %q in this order, and the third", ran, want)
				}
				if n := countResource(t, c, `SELECT count(*) FROM loom_timers`); n != 0 {
					t.Errorf("%d are left", n)
				}
			})
		}
	})
}

// A command that SQLite cannot read may be stored while the runner knows other timers of the instance, which has a lane of its own until
// then. They keep the order all the same. So do the durable retries.
func TestAnUnreadableTimerKeepsTheOrder(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		at := func(n int) time.Time { return timerTestStart.Add(time.Duration(n-100) * time.Second) }
		deep := strings.Repeat("[", 2000) + strings.Repeat("]", 2000)
		t.Run("commands", func(t *testing.T) {
			c := openTimerTest(t, timerConfig(store.Another(t)), faultschedule.NewClock(timerTestStart))
			log := &noteLog{}
			note := log.note(t, "1")
			timerSchedule(t, c, note("1"), at(1), "1")
			timerSchedule(t, c, note("3"), at(3), "3")
			timerSchedule(t, c, note("4"), at(4), "4")
			r := timersOf(t, c, 4)
			r.step()
			log.gates["1"].reached(t, "the first")
			cmd := note("2").(*timerNote)
			timerSchedule(t, c, &deepNote{timerNote: *cmd, P: json.RawMessage(deep)}, at(2), "2")
			r.step()
			log.gates["1"].release()
			for len(r.firing) > 0 {
				r.ends()
			}
			r.untilIdle()
			log.want(t, "1", "2", "3", "4")
		})
		t.Run("retries", func(t *testing.T) {
			var mu sync.Mutex
			var order []int64
			running := 0
			g := newCloseGate(t)
			react := &ReactorDef{Name: "react", Events: []string{"LeaseNoted"}, Retry: &RetryPolicy{Max: 3, Min: time.Second, MaxBackoff: time.Second},
				React: func(_ context.Context, evt *Event) ([]Command, error) {
					mu.Lock()
					if running++; running > 1 {
						t.Errorf("%d runs beside another of its instance", evt.GlobalSeq)
					}
					order = append(order, evt.GlobalSeq)
					mu.Unlock()
					if evt.GlobalSeq == 1 {
						g.wait()
					}
					mu.Lock()
					defer mu.Unlock()
					running--
					return nil, nil
				}}
			cfg := timerConfig(store.Another(t))
			cfg.Registry.Processes = []*ReactorDef{react}
			c := openTimerTest(t, cfg, faultschedule.NewClock(timerTestStart))
			id := uuid.New()
			arm := func(seq int64, data any) {
				evt := &Event{Service: "Lease", Namespace: "ns", AggregateType: "Lease", AggregateID: id, GlobalSeq: seq,
					Version: 1, Type: "LeaseNoted", SchemaVersion: 1, Data: data}
				if err := c.exhausted(t.Context(), "process:react", react, evt, errors.New("scripted"), 3); err != nil {
					t.Fatal(err)
				}
				execResource(t, c, `UPDATE loom_timers SET fire_at=$2 WHERE key=$1`, retryKey("react", evt), at(int(seq)))
			}
			arm(1, &intentEvent{})
			arm(3, &intentEvent{})
			r := timersOf(t, c, 4)
			r.step()
			g.reached(t, "the first")
			arm(2, map[string]any{"p": json.RawMessage(deep)})
			r.step()
			g.release()
			for len(r.firing) > 0 {
				r.ends()
			}
			r.untilIdle()
			if !slices.Equal(order, []int64{1, 2, 3}) {
				t.Errorf("reacted to %v", order)
			}
			if n := countResource(t, c, `SELECT count(*) FROM loom_timers`); n != 0 {
				t.Errorf("%d are left", n)
			}
		})
	})
}

// deepNote is a timerNote with more in it.
type deepNote struct {
	timerNote
	P json.RawMessage `json:"p"`
}
