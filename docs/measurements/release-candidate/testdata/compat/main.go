// Command compat is one small service that builds against v0.223.0 and against
// the release candidate. upgrade.sh runs both builds on one database: see
// ../../README.md. Build the old one with -tags v0223.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/go-apis/loom"
)

var (
	mode   = flag.String("mode", "", "createdb, seed, dump, migrate, upgrade, serve or check")
	pg     = flag.String("pg", "", "PostgreSQL DSN")
	sqlite = flag.String("sqlite", "", "SQLite file")
	dir    = flag.String("dir", "", "directory for the journal and the gates")
	length = flag.Duration("for", 30*time.Second, "serve: how long to dispatch")
	times  = flag.Int("times", 2, "migrate: how often")
	gen    = flag.Int64("gen", -1, "serve: Config.Generation")
)

const (
	streams  = 20 // seeded, of 7 events each: a snapshot at 5
	shared   = 10 // written by both builds in serve
	near     = 20 // timers that come due after the seeding process was killed
	waiting  = 3  // reactions left waiting under @retry
	snapshot = 5
	ns       = "default"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func check(ok bool, format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	if !ok {
		fmt.Println("FAIL", line)
		os.Exit(1)
	}
	fmt.Println("ok  ", line)
}

func deadlocked(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && pg.Code == "40P01"
}

// alive repeats what a migration's deadlock ended, as a caller would.
func alive(f func() error) {
	err := f()
	for ; deadlocked(err); err = f() {
		note("deadlock", "")
	}
	must(err)
}

func within(limit time.Duration, f func() bool) bool {
	for end := time.Now().Add(limit); !f(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			return false
		}
	}
	return true
}

func id(kind string, n int) uuid.UUID {
	return uuid.NewSHA1(uuid.NameSpaceOID, fmt.Appendf(nil, "%s %d", kind, n))
}

// The journal is what the application saw, outside the store.
type entry struct{ Build, What, Key string }

func note(what, key string) {
	raw, err := json.Marshal(entry{build, what, key})
	must(err)
	f, err := os.OpenFile(*dir+"/journal", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	must(err)
	_, err = f.Write(append(raw, '\n'))
	must(errors.Join(err, f.Close()))
}

func journal() (all []entry) {
	raw, _ := os.ReadFile(*dir + "/journal")
	for line := range bytes.Lines(raw) {
		var e entry
		must(json.Unmarshal(line, &e))
		all = append(all, e)
	}
	return all
}

// noted counts a kind of entry, how many different ones there are, and by build.
func noted(what string) (n, keys int, by map[string]int) {
	seen := map[string]bool{}
	by = map[string]int{}
	for _, e := range journal() {
		if e.What == what {
			n++
			by[e.Build]++
			seen[e.Key] = true
		}
	}
	return n, len(seen), by
}

func open(gate string) bool { _, err := os.Stat(*dir + "/" + gate); return err == nil }

type edited struct {
	N    int    `json:"n"`
	Tin  string `json:"tin"`
	Kind string `json:"kind"`
	Key  string `json:"key"`
}

func (*edited) LoomEvent() string { return "Edited" }

// doc's values follow from the number of events, so a fold that began at a
// wrong snapshot shows.
type doc struct {
	Count int    `json:"count"`
	Sum   int    `json:"sum"`
	Tin   string `json:"tin"`
}

func (d *doc) Fold(_ string, data any) error {
	e := data.(*edited)
	d.Count, d.Sum, d.Tin = d.Count+1, d.Sum+e.N, e.Tin
	return nil
}

func (d *doc) right(version int) bool {
	return d.Count == version && d.Sum == version*(version+1)/2 && (version == 0 || d.Tin == fmt.Sprintf("tin-%d", version))
}

type edit struct {
	loom.CommandBase
	Kind string `json:"kind"`
	Key  string `json:"key"`
}

func (*edit) LoomCommand() string { return "Edit" }

func handle(_ context.Context, state loom.AggregateState, cmd loom.Command) ([]any, error) {
	d, c := state.(*doc), cmd.(*edit)
	if !d.right(d.Count) {
		note("wrong state", fmt.Sprintf("%s %+v", c.AggregateID, d))
		return nil, fmt.Errorf("wrong state %+v", d)
	}
	switch c.Kind {
	case "kill":
		if *mode == "seed" { // while the timer that carries this command fires
			must(syscall.Kill(os.Getpid(), syscall.SIGKILL))
			select {}
		}
	case "refused":
		return nil, errors.New("the handler refuses this")
	}
	return []any{&edited{N: d.Count + 1, Tin: fmt.Sprintf("tin-%d", d.Count+1), Kind: c.Kind, Key: c.Key}}, nil
}

func react(_ context.Context, evt *loom.Event) ([]loom.Command, error) {
	e := evt.Data.(*edited)
	switch {
	case e.Kind == "wait" && !open("ready"):
		return nil, loom.NotYet("waiting for the gate")
	case e.Kind == "slow" && time.Since(evt.At) < 1500*time.Millisecond:
		return nil, loom.NotYet("too soon")
	case e.Kind == "poison" && !open("healed"):
		return nil, loom.Persistent(errors.New("a poisoned event"))
	}
	note("reacted", fmt.Sprint(evt.GlobalSeq))
	if e.Kind == "timer" || e.Kind == "kill" {
		note("fired", e.Key)
	}
	return nil, nil
}

func registry() *loom.Registry {
	return &loom.Registry{
		Service: "compat",
		Aggregates: []*loom.AggregateDef{shaped(&loom.AggregateDef{
			Name: "Doc", SnapshotEvery: snapshot, StatePII: []string{"tin"}, NewState: func() loom.AggregateState { return new(doc) },
			Commands: []*loom.CommandDef{{Name: "Edit", New: func() loom.Command { return new(edit) }, Emits: []string{"Edited"}, Handle: handle}},
		})},
		Events: []*loom.EventDef{{Name: "Edited", SchemaVersion: 1, PII: []string{"tin"}, New: func() any { return new(edited) }}},
		Processes: []*loom.ReactorDef{{Name: "react", Events: []string{"Edited"}, React: react, From: loom.FromOrigin,
			Retry: &loom.RetryPolicy{Max: 200, Min: 500 * time.Millisecond, MaxBackoff: time.Second}}},
		Schedules: []*loom.ScheduleDef{{Name: "tick", Every: time.Second, Command: "Edit", New: func() loom.Command {
			return &edit{CommandBase: loom.ScheduleTarget("compat", "tick", ns, ""), Kind: "tick"}
		}}},
	}
}

func db() (*sql.DB, *pgxpool.Pool) {
	if *sqlite != "" {
		d, err := sql.Open("sqlite", "file:"+*sqlite+"?_pragma=busy_timeout(5000)")
		must(err)
		return d, nil
	}
	cfg, err := pgxpool.ParseConfig(*pg)
	must(err)
	cfg.MaxConns = 20
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	must(err)
	return stdlib.OpenDBFromPool(pool), pool
}

func client(pool *pgxpool.Pool, opts ...func(*loom.Config)) *loom.Client {
	keys, err := loom.LocalKeys(bytes.Repeat([]byte("k"), 32))
	must(err)
	logs, err := os.OpenFile(*dir+"/"+build+".log", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	must(err)
	cfg := loom.Config{Registry: registry(), DB: pool, SQLitePath: *sqlite, Keys: keys, ConflictRetries: 50, Generation: -1,
		Logger: slog.New(slog.NewTextHandler(logs, nil))}
	for _, opt := range opts {
		opt(&cfg)
	}
	c, err := loom.New(cfg)
	must(err)
	return c
}

func command(stream uuid.UUID, kind, key string) *edit {
	return &edit{CommandBase: loom.CommandBase{Namespace: ns, AggregateID: stream}, Kind: kind, Key: key}
}

func loads(ctx context.Context, c *loom.Client, stream uuid.UUID) int {
	state, version, err := c.Load(ctx, "Doc", ns, stream)
	must(err)
	if d := state.(*doc); !d.right(version) {
		check(false, "stream %s at version %d is %+v", stream, version, d)
	}
	return version
}

func count(d *sql.DB, query string, args ...any) (n int) {
	must(d.QueryRow(query, args...).Scan(&n))
	return n
}

// seed leaves a store as a killed v0.223.0 does.
func seed(ctx context.Context, d *sql.DB, c *loom.Client) {
	must(c.Migrate(ctx))
	must(c.Start(ctx, 50*time.Millisecond))
	for s := range streams {
		for range 7 {
			must(c.Dispatch(ctx, command(id("stream", s), "", "")))
		}
	}
	for n := range waiting {
		must(c.Dispatch(ctx, command(id("waiting", n), "wait", "")))
		must(c.Dispatch(ctx, command(id("poisoned", n), "poison", "")))
	}
	for n := range 2 {
		must(c.Schedule(ctx, loom.At(command(id("refused", n), "refused", ""), time.Now())))
	}
	must(c.Schedule(ctx, loom.At(command(id("far", 0), "timer", "far"), time.Now().Add(24*time.Hour))))
	if !within(20*time.Second, func() bool {
		return count(d, `SELECT count(*) FROM loom_dead_letters`) == waiting+2 &&
			count(d, `SELECT count(*) FROM loom_timers WHERE command_type='loom:retry'`) == waiting &&
			count(d, `SELECT count(*) FROM loom_timers WHERE key LIKE 'loom:schedule:%'`) == 1
	}) {
		check(false, "the store was not seeded")
	}
	time.Sleep(2 * time.Second) // some attempts and ticks
	for n := range near {
		must(c.Schedule(ctx, loom.At(command(id("near", n), "timer", fmt.Sprint("near ", n)), time.Now().Add(5*time.Second))))
	}
	must(c.Schedule(ctx, loom.At(command(id("killed", 0), "kill", "killed"), time.Now())))
	time.Sleep(20 * time.Second)
	check(false, "the process was not killed")
}

// dump prints each table of v0.223.0 with its rows and a hash of them. Given
// the dump from before, it reads the columns that were there then.
func dump(d *sql.DB, before string) string {
	type table struct {
		Name, Columns, Hash string
		Rows                int
	}
	var tables []table
	if before != "" {
		raw, err := os.ReadFile(before)
		must(err)
		must(json.Unmarshal(raw, &tables))
	} else {
		query := `SELECT m.name, group_concat('"' || c.name || '"') FROM sqlite_master m JOIN pragma_table_info(m.name) c
			WHERE m.type='table' AND m.name LIKE 'loom_%' GROUP BY 1 ORDER BY 1`
		if *pg != "" {
			query = `SELECT table_name, string_agg('"' || column_name || '"', ',') FROM information_schema.columns
				WHERE table_schema='public' AND table_name LIKE 'loom_%' GROUP BY 1 ORDER BY 1`
		}
		rows, err := d.Query(query)
		must(err)
		for rows.Next() {
			var t table
			must(rows.Scan(&t.Name, &t.Columns))
			tables = append(tables, t)
		}
		must(errors.Join(rows.Err(), rows.Close()))
	}
	for i := range tables {
		t := &tables[i]
		var each []string
		names := strings.Split(t.Columns, ",")
		rows, err := d.Query(`SELECT ` + t.Columns + ` FROM ` + t.Name)
		must(err)
		for rows.Next() {
			values := make([]any, len(names))
			for i := range values {
				values[i] = new(any)
			}
			must(rows.Scan(values...))
			var row strings.Builder
			for _, v := range values {
				fmt.Fprintf(&row, "%v|", *v.(*any))
			}
			each = append(each, row.String())
		}
		must(errors.Join(rows.Err(), rows.Close()))
		slices.Sort(each)
		t.Rows, t.Hash = len(each), fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(each, "\n"))))
	}
	raw, err := json.MarshalIndent(tables, "", " ")
	must(err)
	return string(raw)
}

// serve is one instance of a running service. It writes to the streams that
// the other build writes to.
func serve(ctx context.Context, d *sql.DB, c *loom.Client) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	must(c.Start(ctx, 100*time.Millisecond))
	note("started", "")
	var wg sync.WaitGroup
	end := time.Now().Add(*length)
	for range 3 {
		wg.Go(func() {
			for time.Now().Before(end) {
				stream := id("shared", rand.IntN(shared))
				key, kind := uuid.NewString(), ""
				switch n := rand.IntN(60); {
				case n < 6:
					at := time.Now().Add(time.Duration(rand.IntN(2000)) * time.Millisecond)
					alive(func() error { return c.Schedule(ctx, loom.WithKey(loom.At(command(stream, "timer", key), at), key)) })
					note("timer", key)
				case n < 7:
					alive(func() error {
						return c.Schedule(ctx, loom.WithKey(loom.At(command(stream, "refused", key), time.Now()), key))
					})
					note("refused", key)
				case n < 10:
					kind = "slow"
				case n < 11:
					kind = "poison"
				}
				alive(func() error { return c.Dispatch(ctx, command(stream, kind, key)) })
				note("dispatched", key)
				if kind == "poison" {
					note("poisoned", key)
				}
				loads(ctx, c, stream)
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
	wg.Wait()
	time.Sleep(4 * time.Second) // what it began may end here or in the other
	stop(cancel, c)
}

// settled checks a store that both builds have served, after both stopped.
func settled(ctx context.Context, d *sql.DB, c *loom.Client) {
	events := count(d, `SELECT count(*) FROM loom_events`)
	most := 0
	for n := range shared {
		most = max(most, loads(ctx, c, id("shared", n)))
	}
	check(true, "%s folds all %d shared streams rightly, the longest of %d events", build, shared, most)
	wrong, _, _ := noted("wrong state")
	check(wrong == 0, "no handler of either build was given a wrong state")
	dispatched, _, by := noted("dispatched")
	deadlocks, _, _ := noted("deadlock")
	fmt.Printf("ok   %d dispatches or schedules failed with a deadlock and were repeated\n", deadlocks)
	timers, _, _ := noted("timer")
	fired, keys, firedBy := noted("fired")
	ticks := count(d, `SELECT count(*) FROM loom_events WHERE aggregate_id=$1`, loom.ScheduleTarget("compat", "tick", ns, "").AggregateID.String())
	check(events == dispatched+fired+ticks, "%d events = %d dispatched %v + %d timers + %d schedule ticks", events, dispatched, by, fired, ticks)
	check(timers == fired && fired == keys, "each of %d timers fired once %v", timers, firedBy)
	reacted, reactions, reactedBy := noted("reacted")
	poisoned, _, _ := noted("poisoned")
	refused, _, _ := noted("refused")
	check(reactions == events-poisoned, "every event had its reaction, but for the %d poisoned: %d %v, %d of them again", poisoned, reactions, reactedBy, reacted-reactions)
	letters, err := c.DeadLetters(ctx, 1000)
	must(err)
	check(len(letters) == poisoned+refused, "%s lists %d dead letters: %d poisoned events, %d refused timers", build, len(letters), poisoned, refused)
	check(count(d, `SELECT count(*) FROM loom_timers WHERE key NOT LIKE 'loom:schedule:%'`) == 0, "no timer and no retry is left over")
	snapshots(d)
}

func main() {
	flag.Parse()
	ctx := context.Background()
	d, pool := db()
	switch *mode {
	case "createdb":
		_, err := d.Exec("CREATE DATABASE " + flag.Arg(0))
		must(err)
	case "dump":
		fmt.Println(dump(d, flag.Arg(0)))
	case "seed":
		seed(ctx, d, client(pool))
	case "migrate":
		c, deadlocks := client(pool), 0
		for range *times { // each takes the same locks, also when nothing is left to add
			for err := c.Migrate(ctx); err != nil; err = c.Migrate(ctx) {
				if !deadlocked(err) || deadlocks > 10**times {
					panic(err)
				}
				deadlocks++
			}
		}
		fmt.Printf("ok   %s migrated %d times; %d more calls failed with a deadlock and were repeated\n", build, *times, deadlocks)
	case "upgrade":
		upgrade(ctx, d, pool)
	case "serve":
		serve(ctx, d, client(pool, func(cfg *loom.Config) { cfg.Generation = *gen }))
		snapshots(d)
	case "check":
		settled(ctx, d, client(pool))
	default:
		panic("no such mode")
	}
}
