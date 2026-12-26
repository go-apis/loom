package loom

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// These tests kill a process with SIGKILL while it fires a timer. The process is
// this test binary again: a test that finds timerKillEnv set is the child, which
// fires what the parent has put in the store and hangs in it.

const timerKillEnv = "LOOM_TEST_TIMER_KILL"

// timerKill is a service that both processes run. Its first timer is of one
// kind, and two commands are due after it.
type timerKill struct {
	Kind string // "plain", "every", "schedule" or "retry"
	Path string // of the SQLite file
	DSN  string // or of the PostgreSQL server
	Name string // and the database there
	Log  string // a line for each thing that ran, in whatever process
}

var (
	timerKillKinds = []string{"plain", "every", "schedule", "retry"}
	timerKillID    = uuid.MustParse("6f1c9a52-52a7-4a5e-9d0c-6b0d1f0f7a01")
	timerKillNext  = uuid.MustParse("6f1c9a52-52a7-4a5e-9d0c-6b0d1f0f7a02")
	timerKillEvent = &Event{Service: "Lease", Namespace: "ns", AggregateType: "Lease", AggregateID: timerKillID, GlobalSeq: 1000,
		Version: 1, Type: "LeaseNoted", SchemaVersion: 1, Data: &intentEvent{}}
)

func (k timerKill) key() string {
	switch k.Kind {
	case "plain":
		return "plain"
	case "retry":
		return retryKey("react", timerKillEvent)
	}
	return scheduleKeyPrefix + k.Kind
}

func (k timerKill) note(line string) error {
	f, err := os.OpenFile(k.Log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(f, line)
	return errors.Join(err, f.Close())
}

func (k timerKill) ran(t *testing.T) []string {
	t.Helper()
	raw, err := os.ReadFile(k.Log)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return strings.Fields(string(raw))
}

// config is the service, with fire called in the first timer. open is New or a
// client on a simulated clock.
func (k timerKill) client(t *testing.T, store e2e.ResourceStore, fire func(), open func(Config) (*Client, error)) *Client {
	t.Helper()
	cfg := timerConfig(store)
	cfg.TimerConcurrency = 1 // so that the due order shows
	first := func() error {
		if err := k.note(k.Kind); err != nil {
			return err
		}
		fire()
		return nil
	}
	timerNotes.Store(timerKillID, func(string) error { return first() })
	timerNotes.Store(timerKillNext, k.note)
	t.Cleanup(func() { timerNotes.Delete(timerKillID); timerNotes.Delete(timerKillNext) })
	switch k.Kind {
	case "schedule":
		cfg.Registry.Schedules = []*ScheduleDef{{Name: "schedule", Command: "NoteTimer", Every: time.Hour, New: func() Command { return timerKillNote(timerKillID, "") }}}
	case "retry":
		cfg.Registry.Processes = []*ReactorDef{{Name: "react", Events: []string{"LeaseNoted"}, Effects: []string{"charge"},
			Retry: &RetryPolicy{Max: 3, Min: time.Second, MaxBackoff: time.Second},
			React: func(ctx context.Context, evt *Event) ([]Command, error) {
				if evt.AggregateID != timerKillID {
					return nil, nil
				}
				if err := Do(ctx, "charge", func(context.Context) error { return k.note("effect") }); err != nil {
					return nil, err
				}
				return nil, first()
			}}}
	}
	c, err := open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if k.Kind == "every" {
		if err := c.Every("every", time.Hour, func(context.Context) error { return first() }); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

func timerKillNote(id uuid.UUID, name string) Command {
	return &timerNote{CommandBase: CommandBase{Namespace: "ns", AggregateID: id}, Name: name}
}

// timerKillChild is the whole of the child. It ends only by being killed.
func timerKillChild(t *testing.T, raw string) {
	var k timerKill
	if err := json.Unmarshal([]byte(raw), &k); err != nil {
		t.Fatal(err)
	}
	store := e2e.ResourceStore{SQLitePath: k.Path}
	if k.DSN != "" {
		cfg, err := pgxpool.ParseConfig(k.DSN)
		if err != nil {
			t.Fatal(err)
		}
		cfg.ConnConfig.Database = k.Name
		if store.DB, err = pgxpool.NewWithConfig(t.Context(), cfg); err != nil {
			t.Fatal(err)
		}
	}
	c := k.client(t, store, func() { fmt.Println("timer fires"); select {} }, New)
	if err := c.Start(context.Background(), time.Hour); err != nil {
		t.Fatal(err)
	}
	select {}
}

// startTimerKill seeds the store and starts a child on it, which has claimed the
// first timer and hangs in it when this returns. kill is SIGKILL, and waits for
// the process to be gone.
func startTimerKill(t *testing.T, kind string, store e2e.ResourceStore) (k timerKill, due time.Time, kill func()) {
	t.Helper()
	k = timerKill{Kind: kind, Path: store.SQLitePath, Log: filepath.Join(t.TempDir(), "log")}
	if store.Postgres() {
		k.DSN, k.Name = store.DB.Config().ConnString(), store.DB.Config().ConnConfig.Database
	}
	due = nowUTC().Add(-time.Minute).Truncate(time.Microsecond)
	seed := k.client(t, store, func() { t.Error("the parent fired it") }, New)
	if err := seed.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	switch kind {
	case "plain":
		timerSchedule(t, seed, timerKillNote(timerKillID, ""), due, k.key())
	case "retry":
		if err := seed.exhausted(t.Context(), "process:react", seed.reg.Processes[0], timerKillEvent, errors.New("scripted"), 3); err != nil {
			t.Fatal(err)
		}
	default:
		if err := seed.ensureSchedules(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	execResource(t, seed, `UPDATE loom_timers SET fire_at=$2 WHERE key=$1`, k.key(), due)
	timerSchedule(t, seed, timerKillNote(timerKillNext, "second"), due.Add(20*time.Second), "b")
	timerSchedule(t, seed, timerKillNote(timerKillNext, "third"), due.Add(40*time.Second), "a")
	if err := seed.Close(t.Context()); err != nil {
		t.Fatal(err)
	}

	raw, err := json.Marshal(k)
	if err != nil {
		t.Fatal(err)
	}
	test, _, _ := strings.Cut(t.Name(), "/")
	cmd := exec.Command(os.Args[0], "-test.run=^"+test+"$", "-test.v")
	cmd.Env = append(os.Environ(), timerKillEnv+"="+string(raw))
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var gone bool
	kill = func() {
		if !gone {
			gone = true
			_ = cmd.Process.Kill() // SIGKILL
			if err := cmd.Wait(); err == nil || cmd.ProcessState.ExitCode() != -1 {
				t.Errorf("the child was not killed: %v", cmd.ProcessState)
			}
		}
	}
	t.Cleanup(kill)
	fires := make(chan string, 1)
	go func() {
		var all strings.Builder
		for lines := bufio.NewScanner(out); lines.Scan(); {
			if lines.Text() == "timer fires" {
				fires <- ""
				return
			}
			fmt.Fprintln(&all, lines.Text())
		}
		fires <- "the child ended: " + all.String()
	}()
	select {
	case failed := <-fires:
		if failed != "" {
			t.Fatal(failed)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("the child did not fire")
	}
	return k, due, kill
}

func timerRowAt(t *testing.T, c *Client, key string) time.Time {
	t.Helper()
	return timersByHand{&timerRunner{c: c}, t}.dueAt(key)
}

// claimedDue is the due time of the timer with this key that fires in this
// process, as its claim has it.
func claimedDue(key string) (due time.Time) {
	timersHeld.Lock()
	defer timersHeld.Unlock()
	for _, claim := range timersHeld.claims {
		if claim.Key == key {
			due = time.UnixMicro(claim.DueAt).UTC()
		}
	}
	return due
}

func timerClaimFiles(t *testing.T, path string) (names []string) {
	t.Helper()
	entries, err := os.ReadDir(path + "-timers")
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func TestSQLiteTimersResumeAfterAKill(t *testing.T) {
	if raw := os.Getenv(timerKillEnv); raw != "" {
		timerKillChild(t, raw)
	}
	for _, kind := range timerKillKinds {
		t.Run(kind, func(t *testing.T) {
			store := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
			k, due, kill := startTimerKill(t, kind, store)
			kill()

			var again atomic.Pointer[time.Time]
			c := k.client(t, store, func() { at := claimedDue(k.key()); again.Store(&at) }, New)
			if left := time.Until(timerRowAt(t, c, k.key())); left < timerLease-time.Minute {
				t.Fatalf("the lease ends in %s, so this would prove nothing", left)
			}
			// Its first poll is the only one within the hour.
			if err := c.Start(context.Background(), time.Hour); err != nil {
				t.Fatal(err)
			}
			eventually(t, "all three timers", func() bool { return slices.Contains(k.ran(t), "third") })
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := []string{kind, kind, "second", "third"}
			if kind == "retry" {
				want = slices.Insert(want, 0, "effect") // once, in the process that was killed
			}
			if got := k.ran(t); !slices.Equal(got, want) {
				t.Fatalf("ran %q, want %q", got, want)
			}
			if at := again.Load(); !at.Equal(due) {
				t.Fatalf("due at %s the second time, want %s", at, due)
			}
			if files := timerClaimFiles(t, store.SQLitePath); len(files) != 0 {
				t.Fatalf("claims left behind: %q", files)
			}
		})
	}
}

// What nobody can prove has the lease: any claim on PostgreSQL, and on SQLite
// those of a release that did not name its claims.
func TestTimerLeaseAfterAKill(t *testing.T) {
	if raw := os.Getenv(timerKillEnv); raw != "" {
		timerKillChild(t, raw)
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, kind := range timerKillKinds {
			t.Run(kind, func(t *testing.T) {
				store := store.Another(t)
				k, _, kill := startTimerKill(t, kind, store)
				kill()
				old, err := New(timerConfig(store))
				if err != nil {
					t.Fatal(err)
				}
				lease := timerRowAt(t, old, k.key())
				if !store.Postgres() {
					// An older release moved fire_at, and wrote nothing else.
					execResource(t, old, `UPDATE loom_timers SET meta='{}' WHERE key=$1`, k.key())
					if err := os.RemoveAll(store.SQLitePath + "-timers"); err != nil {
						t.Fatal(err)
					}
				}
				if err := old.Close(t.Context()); err != nil {
					t.Fatal(err)
				}

				clock := faultschedule.NewClock(lease.Add(-time.Second))
				c := k.client(t, store, func() {}, func(cfg Config) (*Client, error) { return newSimulatedClient(cfg, clock) })
				if err := c.Migrate(context.WithValue(t.Context(), workflowMigrationKey{}, true)); err != nil {
					t.Fatal(err)
				}
				before := k.ran(t)
				r := timersOf(t, c, 1)
				r.step()
				for len(r.firing) > 0 { // the two behind it
					r.ends()
				}
				if got := k.ran(t)[len(before):]; !slices.Equal(got, []string{"second", "third"}) {
					t.Fatalf("within the lease ran %q", got)
				}
				clock.Jump(time.Second)
				r.step()
				r.fires(k.key())
				r.ends()
				want := append(before, "second", "third", kind) // and no second effect
				if got := k.ran(t); !slices.Equal(got, want) {
					t.Fatalf("ran %q, want %q", got, want)
				}
			})
		}
	})
}

func TestALiveClientKeepsItsTimers(t *testing.T) {
	if raw := os.Getenv(timerKillEnv); raw != "" {
		timerKillChild(t, raw)
	}
	open := func(t *testing.T, path string, clock *faultschedule.Clock) *Client {
		return openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), clock)
	}
	// leftAlone polls within the lease and long after it. If it fails, release
	// lets what fires end before the runner is waited for.
	leftAlone := func(r timersByHand, clock *faultschedule.Clock, release func()) {
		r.t.Helper()
		r.t.Cleanup(release)
		r.step()
		r.fires()
		clock.Jump(3 * timerLease)
		r.step()
		r.fires()
	}

	t.Run("another process", func(t *testing.T) {
		store := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
		k, due, kill := startTimerKill(t, "plain", store)
		clock := faultschedule.NewClock(nowUTC())
		c := k.client(t, store, func() {}, func(cfg Config) (*Client, error) { return newSimulatedClient(cfg, clock) })
		// Later commands to the same instance wait for it too.
		execResource(t, c, `DELETE FROM loom_timers WHERE key IN ('a','b')`)
		timerSchedule(t, c, timerKillNote(timerKillID, ""), due.Add(time.Second), "behind")
		r := timersOf(t, c, 4)
		leftAlone(r, clock, kill)
		kill() // which is all that had kept it
		r.step()
		r.fires("plain")
		r.ends()
		r.fires("behind")
		r.ends()
		if got := k.ran(t); !slices.Equal(got, []string{"plain", "plain", "plain"}) {
			t.Fatalf("ran %q", got)
		}
	})

	t.Run("a second client of this process", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "loom.db")
		clock := faultschedule.NewClock(timerTestStart)
		first, second := open(t, path, clock), open(t, path, clock)
		log := &noteLog{}
		timerSchedule(t, first, log.note(t, "1")("1"), clock.Now(), "key")
		r := timersOf(t, first, 4)
		r.step()
		log.gates["1"].reached(t, "the timer")
		leftAlone(timersOf(t, second, 4), clock, log.gates["1"].release)
		log.gates["1"].release()
		r.ends()
		leftAlone(timersOf(t, second, 4), clock, func() {})
		log.want(t, "1")
	})

	// A poller that cannot check a claim takes it for a living one, however
	// long ago its lease ended. Renaming keeps the lock that the child holds.
	t.Run("another process that cannot be checked", func(t *testing.T) {
		store := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
		k, _, kill := startTimerKill(t, "plain", store)
		clock := faultschedule.NewClock(nowUTC())
		c := k.client(t, store, func() {}, func(cfg Config) (*Client, error) { return newSimulatedClient(cfg, clock) })
		var logged strings.Builder
		c.log = slog.New(slog.NewTextHandler(&logged, nil))
		execResource(t, c, `DELETE FROM loom_timers WHERE key IN ('a','b')`)
		clock.Jump(3 * timerLease)
		dir, aside := store.SQLitePath+"-timers", filepath.Join(t.TempDir(), "aside")
		move := func(from, to string) {
			t.Helper()
			if err := os.Rename(from, to); err != nil {
				t.Fatal(err)
			}
		}
		r := timersOf(t, c, 4)

		move(dir, aside) // the directory cannot be read
		if err := os.WriteFile(dir, nil, 0600); err != nil {
			t.Fatal(err)
		}
		r.poll()
		if err := r.fill(t.Context()); err == nil || !strings.Contains(err.Error(), "cannot see which") {
			t.Fatalf("without the directory: %v", err)
		}
		r.fires()
		if err := os.Remove(dir); err != nil {
			t.Fatal(err)
		}
		move(aside, dir)

		files := timerClaimFiles(t, store.SQLitePath)
		if len(files) != 1 {
			t.Fatalf("claims %q", files)
		}
		file := filepath.Join(dir, files[0])
		move(file, aside) // the file cannot be opened
		if err := os.Symlink(files[0], file); err != nil {
			t.Fatal(err)
		}
		for range 3 {
			leftAlone(r, clock, func() {})
		}
		if n := strings.Count(logged.String(), "cannot be checked"); n != 1 {
			t.Fatalf("logged %d times: %s", n, logged.String())
		}
		move(aside, file)
		leftAlone(r, clock, func() {})

		kill()
		r.step()
		r.fires("plain")
		r.ends()
		if got := k.ran(t); !slices.Equal(got, []string{"plain", "plain"}) {
			t.Fatalf("ran %q", got)
		}
	})

	// Nor does a client claim what it cannot lock: no other process could tell.
	t.Run("a claim that cannot be locked", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "loom.db")
		clock := faultschedule.NewClock(timerTestStart)
		c := open(t, path, clock)
		log := &noteLog{}
		timerSchedule(t, c, log.note(t)("1"), clock.Now(), "key")
		r := timersOf(t, c, 4)
		if err := r.read(t.Context()); err != nil || len(r.waiting) != 1 {
			t.Fatalf("read %v, %v", r.waiting, err)
		}
		if err := os.WriteFile(path+"-timers", nil, 0600); err != nil {
			t.Fatal(err)
		}
		row, _ := r.next()
		r.start(t.Context(), row)
		f := <-r.done
		r.finished(f)
		if !f.lost || f.err == nil || !strings.Contains(f.err.Error(), "cannot be locked") {
			t.Fatalf("ended with %+v", f)
		}
		log.want(t)
		if at := r.dueAt("key"); !at.Equal(timerTestStart) {
			t.Fatalf("it was claimed: due at %s", at)
		}
		if err := os.Remove(path + "-timers"); err != nil {
			t.Fatal(err)
		}
		r.step()
		r.fires("key")
		r.ends()
		log.want(t, "1")
	})

	t.Run("a client whose Close timed out", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "loom.db")
		c := openCloseTest(t, closeConfig(e2e.ResourceStore{SQLitePath: path}))
		g := newCloseGate(t)
		if err := c.Every("tick", time.Hour, func(context.Context) error { g.wait(); return nil }); err != nil {
			t.Fatal(err)
		}
		startCloseTest(t, c)
		g.reached(t, "the timer")
		if running := closeRunning(t, c); !slices.Contains(running, "timers") {
			t.Fatalf("Close waits for %q", running)
		}
		clock := faultschedule.NewClock(nowUTC())
		next := open(t, path, clock)
		var calls atomic.Int64
		if err := next.Every("tick", time.Hour, func(context.Context) error {
			if !g.left.Load() {
				t.Error("it fires beside the first")
			}
			calls.Add(1)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		r := timersOf(t, next, 4)
		leftAlone(r, clock, g.release)
		g.release()
		if err := c.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		// Close canceled that call, so it was not recorded and is due again.
		r.step()
		r.fires(scheduleKeyPrefix + "tick")
		r.ends()
		if n := calls.Load(); n != 1 {
			t.Fatalf("%d calls", n)
		}
	})

	t.Run("while another process dies", func(t *testing.T) {
		store := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
		k, _, kill := startTimerKill(t, "plain", store)
		clock := faultschedule.NewClock(nowUTC())
		lives := k.client(t, store, func() {}, func(cfg Config) (*Client, error) { return newSimulatedClient(cfg, clock) })
		execResource(t, lives, `DELETE FROM loom_timers WHERE key IN ('a','b')`)
		log := &noteLog{}
		timerSchedule(t, lives, log.note(t, "1")("1"), clock.Now(), "alive")
		one := timersOf(t, lives, 4)
		one.step()
		one.fires("alive")
		log.gates["1"].reached(t, "the timer")
		kill()
		clock.Jump(3 * timerLease)
		two := timersOf(t, open(t, store.SQLitePath, clock), 4)
		two.step()
		two.fires("plain")
		two.ends()
		leftAlone(two, clock, log.gates["1"].release)
		log.gates["1"].release()
		one.ends()
		log.want(t, "1")
	})

	// A client that lives but could not say what came of a timer does not fire
	// it, so it does not keep it either.
	t.Run("a claim that was not given back", func(t *testing.T) {
		clock := faultschedule.NewClock(timerTestStart)
		c := open(t, filepath.Join(t.TempDir(), "loom.db"), clock)
		log := &noteLog{}
		timerSchedule(t, c, log.note(t)("1"), clock.Now(), "key")
		r := timersOf(t, c, 4)
		if err := r.read(t.Context()); err != nil || len(r.waiting) != 1 {
			t.Fatalf("read %v, %v", r.waiting, err)
		}
		hold, err := c.holdTimer(t.Context(), r.waiting[0])
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := c.claimTimer(t.Context(), r.waiting[0], hold); err != nil || !ok {
			t.Fatalf("claimed %t, %v", ok, err)
		}
		r.step()
		r.fires()
		hold.end(false)
		r.step()
		r.fires("key")
		r.ends()
		log.want(t, "1")
	})
}
