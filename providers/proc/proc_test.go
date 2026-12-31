//go:build linux || darwin

package proc

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-apis/loom"
)

func TestResourceProcessLifecycle(t *testing.T) {
	run := func(name string, test func(*lab)) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(newLab(t, helperLifetime))
		})
	}
	run("a new controller adopts and stops", testAdoption)
	run("controller lost before the spawn", func(l *lab) { testUnresolved(l, "reserved") })
	run("controller lost before the handle is recorded", func(l *lab) { testUnresolved(l, "spawned") })
	run("unresolved reservation of an earlier boot", testEarlierBoot)
	run("the handle is recorded late", testLateRecord)
	run("stale and foreign processes", testForeign)
	run("a mismatched handle", testHandleMismatch)
	run("cancellation", testCancellation)
	run("a failed spawn", testFailedSpawn)
	run("concurrent starts", testConcurrentStarts)
	run("stop reaches the whole group", testGroupStop)
	run("a group outlives its leader and its controller", testLeaderless)
	run("exit codes", testExitCodes)
	t.Run("cleanup after a failed test", func(t *testing.T) {
		t.Parallel()
		testFailureCleanup(t)
	})
}

func testAdoption(l *lab) {
	key := testKey("a")
	h := l.loseController("worker", "started")
	worker := l.helper("worker")
	if want := []string{"PROC_TEST_VALUE=sentinel"}; !slices.Equal(worker.Env, want) {
		l.Errorf("environment %q, want only %q", worker.Env, want)
	}
	if worker.Group != worker.PID {
		l.Errorf("the process is in group %d, not in its own", worker.Group)
	}

	d := l.driver()
	found, ok, err := d.Find(l.Context(), key)
	if err != nil || !ok || found.Key != key || string(found.Ref) != string(h.Ref) {
		l.Fatalf("Find = %v, %v, %v; want the lost controller's handle %v", found, ok, err, h)
	}
	l.wantAlive(d, h, loom.ResourceRunning, "", nil)
	if list, err := d.List(l.Context(), key.Scope); err != nil || len(list) != 1 || string(list[0].Ref) != string(h.Ref) {
		l.Errorf("List = %v, %v", list, err)
	}
	other := key.Scope
	other.Service = "another"
	if list, err := d.List(l.Context(), other); err != nil || len(list) != 0 {
		l.Errorf("List of another scope = %v, %v", list, err)
	}
	l.refuseStart(d, key)
	l.helper("worker")

	for range 2 { // it can be repeated
		if err := d.Stop(l.Context(), h); err != nil {
			l.Fatal(err)
		}
		if !ended(l.T, worker.process) {
			l.Fatal("Stop answered before the process ended")
		}
	}
	l.wantAlive(d, h, loom.ResourceGone, loom.ResourceReasonMissing, nil)
	if _, ok, err := d.Find(l.Context(), key); ok || err != nil {
		l.Errorf("Find after Stop = %v, %v", ok, err)
	}
	if list, err := d.List(l.Context(), key.Scope); err != nil || len(list) != 0 {
		l.Errorf("List after Stop = %v, %v", list, err)
	}
	l.refuseStart(d, key) // for good
	l.helper("worker")
}

// A controller was killed with an attempt reserved. Whether or not its process
// was spawned, nothing is started or signalled.
func testUnresolved(l *lab, stage string) {
	key := testKey("a")
	l.loseController("worker", stage)
	d := l.driver()
	unresolved := func() {
		l.Helper()
		if _, ok, err := d.Find(l.Context(), key); ok || !errors.Is(err, ErrUnresolved) {
			l.Errorf("Find = %v, %v", ok, err)
		}
		if list, err := d.List(l.Context(), key.Scope); !errors.Is(err, ErrUnresolved) {
			l.Errorf("List = %v, %v; the inventory is not complete", list, err)
		}
	}
	unresolved()
	l.refuseStart(d, key)
	unresolved()

	switch workers := l.helpers("worker"); {
	case stage == "reserved" && len(workers) != 0:
		l.Fatalf("%d processes ran", len(workers))
	case stage == "spawned":
		worker := l.helper("worker") // one only
		l.mustRun(worker.process)
		// The operator ends it.
		if err := syscall.Kill(worker.PID, syscall.SIGKILL); err != nil {
			l.Fatal(err)
		}
		l.waitEnded(worker.process)
		unresolved() // the driver cannot know
	}
	if err := d.Abandon(key.Name); err != nil {
		l.Fatal(err)
	}
	if _, ok, err := d.Find(l.Context(), key); ok || err != nil {
		l.Errorf("Find after Abandon = %v, %v", ok, err)
	}
	if list, err := d.List(l.Context(), key.Scope); err != nil || len(list) != 0 {
		l.Errorf("List after Abandon = %v, %v", list, err)
	}
	l.refuseStart(d, key)

	h := l.start(d, testKey("b"), "worker")
	if err := d.Abandon(h.Key.Name); err == nil {
		l.Error("Abandon forgot a recorded process")
	}
}

func testEarlierBoot(l *lab) {
	key := testKey("a")
	l.loseController("worker", "reserved")
	d := l.driver()
	l.forge(d, key, func(rec *record) { rec.Host.Boot = "earlier" })
	if _, ok, err := d.Find(l.Context(), key); ok || err != nil {
		l.Errorf("Find = %v, %v", ok, err)
	}
	if list, err := d.List(l.Context(), key.Scope); err != nil || len(list) != 0 {
		l.Errorf("List = %v, %v", list, err)
	}
	l.refuseStart(d, key)
}

// The state directory fails between the spawn and the record.
func testLateRecord(l *lab) {
	d, key := l.driver(), testKey("a")
	away := l.state + "-away"
	d.afterSpawn = func() {
		if err := os.Rename(l.state, away); err != nil {
			l.Error(err)
		}
	}
	_, err := d.Start(l.Context(), key, specFor("worker"))
	if err == nil || isNotStarted(err) {
		l.Fatalf("Start = %v, want an ambiguous error", err)
	}
	worker := l.helper("worker") // it runs, whatever fails below
	if _, ok, err := d.Find(l.Context(), key); ok || err == nil {
		l.Errorf("Find without a state directory = %v, %v", ok, err)
	}
	if err := os.Rename(away, l.state); err != nil {
		l.Fatal(err)
	}
	h, ok, err := d.Find(l.Context(), key)
	if err != nil || !ok {
		l.Fatalf("Find = %v, %v", ok, err)
	}
	if again, ok, err := l.driver().Find(l.Context(), key); err != nil || !ok || string(again.Ref) != string(h.Ref) {
		l.Errorf("it was not recorded: %v, %v", ok, err)
	}
	if err := d.Stop(l.Context(), h); err != nil {
		l.Fatal(err)
	}
	l.waitEnded(worker.process)
}

// Records whose PID or group now belongs to something else.
func testForeign(l *lab) {
	foreign := l.foreign("family")
	descendant := l.helper("descendant")
	claim := func(p process) func(*record) {
		return func(rec *record) {
			rec.Process.PID, rec.Process.Group, rec.Process.Start, rec.Members = p.PID, p.PID, p.Start, nil
		}
	}
	d := l.driver()
	try := func(name string, change func(*record), want error) {
		l.Helper()
		key := testKey(name)
		real := l.start(d, key, "worker")
		if err := d.Stop(l.Context(), real); err != nil {
			l.Fatal(err)
		}
		if err := os.Rename(d.path(key.OwnerDigest+settledSuffix), d.path(key.OwnerDigest+activeSuffix)); err != nil {
			l.Fatal(err)
		}
		h := l.forge(d, key, change)
		status, err := d.Alive(l.Context(), h)
		if !errors.Is(err, want) || err == nil && status.State != loom.ResourceGone {
			l.Errorf("%s: Alive = %v, %v; want error %v", name, status, err, want)
		}
		if err := d.Stop(l.Context(), h); !errors.Is(err, want) {
			l.Errorf("%s: Stop = %v, want %v", name, err, want)
		}
		l.mustRun(descendant.process)
	}

	// The kernel gave the PID away, so the resource's whole group is gone.
	try("reused PID", func(rec *record) {
		start := rec.Process.Start
		claim(foreign.process)(rec)
		rec.Process.Start = start
	}, nil)
	try("same PID and start time, earlier boot", func(rec *record) {
		claim(foreign.process)(rec)
		rec.Host.Boot, rec.Process.Boot = "earlier", "earlier"
	}, nil)
	try("same PID and start time, other PID namespace", func(rec *record) {
		claim(foreign.process)(rec)
		rec.Host.Space, rec.Process.Space = "other", "other"
	}, errUnverified)
	try("not the leader of its group", claim(descendant.process), errIdentity)
	l.mustRun(foreign.process)

	l.exit("foreign", 0)
	l.waitEnded(foreign.process)
	eventually(l.T, "the leader is reaped", func() bool {
		_, found, _ := lookupProcess(foreign.PID)
		return !found
	})
	try("a group of unknown members", claim(foreign.process), errUnverified)
	try("a group with a reused member PID", func(rec *record) {
		claim(foreign.process)(rec)
		rec.Members = []member{{descendant.PID, "1"}}
	}, errUnverified)
}

func testHandleMismatch(l *lab) {
	d, key := l.driver(), testKey("a")
	h := l.start(d, key, "worker")
	worker := l.helper("worker")
	refuse := func(what string, h loom.ResourceHandle) {
		l.Helper()
		if _, err := d.Alive(l.Context(), h); err == nil {
			l.Errorf("%s: Alive accepted it", what)
		}
		if err := d.Stop(l.Context(), h); err == nil {
			l.Errorf("%s: Stop accepted it", what)
		}
		l.mustRun(worker.process)
	}
	var id identity
	if err := json.Unmarshal(h.Ref, &id); err != nil {
		l.Fatal(err)
	}
	id.Start = "1"
	ref, _ := json.Marshal(id)
	refuse("another start time", loom.ResourceHandle{Key: key, Ref: ref})
	refuse("no instance", loom.ResourceHandle{Key: key, Ref: json.RawMessage(`{}`)})
	refuse("an unknown attempt", loom.ResourceHandle{Key: testKey("b"), Ref: h.Ref})
	changed := key
	changed.SpecDigest = testKey("b").SpecDigest
	refuse("another spec", loom.ResourceHandle{Key: changed, Ref: h.Ref})
	if _, ok, err := d.Find(l.Context(), changed); ok || !errors.Is(err, errIdentity) {
		l.Errorf("Find with another spec = %v, %v", ok, err)
	}
}

func testCancellation(l *lab) {
	d, key := l.driver(), testKey("a")
	// Before the reservation, and between it and the spawn.
	canceled, cancel := context.WithCancel(l.Context())
	d.afterReserve = cancel
	for range 2 {
		if _, err := d.Start(canceled, key, specFor("stubborn")); !isNotStarted(err) {
			l.Fatalf("Start = %v, want proof that nothing started", err)
		}
		if _, ok, err := d.Find(l.Context(), key); ok || err != nil {
			l.Fatalf("Find = %v, %v", ok, err)
		}
	}
	d.afterReserve = func() {}
	if n := len(l.helpers("worker")); n != 0 {
		l.Fatalf("%d processes ran", n)
	}

	// After the spawn: the process is recorded all the same.
	canceled, cancel = context.WithCancel(l.Context())
	d.afterSpawn = cancel
	h, err := d.Start(canceled, key, specFor("stubborn"))
	if err != nil {
		l.Fatal(err)
	}
	worker := l.helper("worker")
	l.wantAlive(l.driver(), h, loom.ResourceRunning, "", nil)

	// During a stop: it is not confirmed, and can be repeated.
	d.grace = time.Minute
	short, cancel := context.WithCancel(l.Context())
	time.AfterFunc(100*time.Millisecond, cancel)
	if err := d.Stop(short, h); !errors.Is(err, context.Canceled) {
		l.Fatalf("Stop = %v, want canceled", err)
	}
	l.mustRun(worker.process) // it ignores SIGTERM
	l.wantAlive(d, h, loom.ResourceRunning, "", nil)

	// The deadline of a stop leaves time for SIGKILL. Stop waits for half of it, so it is short. A busy
	// host can take most of it to read the process table a few times, so only the group's one process
	// is looked up. The stops without a deadline read the whole table.
	d.groupMembers = func(group int) ([]process, bool, error) {
		p, found, err := lookupProcess(group)
		if !found || err != nil {
			return nil, err == nil, err
		}
		return []process{p}, true, nil
	}
	short, cancel = context.WithTimeout(l.Context(), 4*time.Second)
	defer cancel()
	if err := d.Stop(short, h); err != nil {
		l.Fatal(err)
	}
	if !ended(l.T, worker.process) {
		l.Error("Stop answered before the process ended")
	}
}

func testFailedSpawn(l *lab) {
	d, key := l.driver(), testKey("a")
	for _, template := range []string{"broken", "unresolved", "unknown"} {
		if _, err := d.Start(l.Context(), key, specFor(template)); !isNotStarted(err) {
			l.Errorf("%s: Start = %v, want proof that nothing started", template, err)
		}
		if _, ok, err := d.Find(l.Context(), key); ok || err != nil {
			l.Errorf("%s: Find = %v, %v", template, ok, err)
		}
	}
	l.start(d, key, "worker") // it is free to be tried again
	l.helper("worker")
}

func testConcurrentStarts(l *lab) {
	key := testKey("a")
	var wg sync.WaitGroup
	started := make(chan loom.ResourceHandle, 8)
	for range cap(started) {
		d := l.driver() // each has only the state directory in common
		wg.Go(func() {
			if h, err := d.Start(l.Context(), key, specFor("worker")); err == nil {
				started <- h
			} else if isNotStarted(err) {
				l.Errorf("Start = %v, for an attempt that another started", err)
			}
		})
	}
	wg.Wait()
	if len(started) != 1 {
		l.Fatalf("%d starts succeeded, want 1", len(started))
	}
	l.helper("worker")
}

func testGroupStop(l *lab) {
	d, key := l.driver(), testKey("a")
	bystander := l.foreign()
	h := l.start(d, key, "family")
	worker, descendant := l.helper("worker"), l.helper("descendant")
	if descendant.Group != worker.PID {
		l.Fatalf("the descendant is in group %d, not %d", descendant.Group, worker.PID)
	}
	// The leader ends on SIGTERM, the descendant only on SIGKILL.
	if err := d.Stop(l.Context(), h); err != nil {
		l.Fatal(err)
	}
	if !ended(l.T, worker.process) || !ended(l.T, descendant.process) {
		l.Error("Stop answered before the group ended")
	}
	if _, found, err := lookupProcess(worker.PID); found || err != nil {
		l.Errorf("the leader was not waited for: %v", err)
	}
	l.mustRun(bystander.process)
}

func testLeaderless(l *lab) {
	h := l.loseController("family", "started")
	worker, descendant := l.helper("worker"), l.helper("descendant")
	if descendant.Group != worker.PID {
		l.Fatalf("the descendant is in group %d, not %d", descendant.Group, worker.PID)
	}
	d := l.driver()
	l.wantAlive(d, h, loom.ResourceRunning, "", nil) // sees both members
	l.exit("worker", 0)
	l.waitEnded(worker.process)
	l.wantAlive(d, h, loom.ResourceExited, "", nil) // nobody learned the code
	l.mustRun(descendant.process)
	// Another controller knows the group by its remaining member.
	if err := l.driver().Stop(l.Context(), h); err != nil {
		l.Fatal(err)
	}
	if !ended(l.T, descendant.process) {
		l.Error("Stop answered before the group ended")
	}
}

func testExitCodes(l *lab) {
	d := l.driver()
	seven := 7
	h := l.start(d, testKey("a"), "family")
	worker, descendant := l.helper("worker"), l.helper("descendant")
	l.exit("worker", seven)
	l.waitEnded(worker.process)
	l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonFailed, &seven)
	l.mustRun(descendant.process) // until Stop
	// The code is durable.
	l.wantAlive(l.driver(), h, loom.ResourceExited, loom.ResourceReasonFailed, &seven)
	if _, ok, err := d.Find(l.Context(), h.Key); !ok || err != nil {
		l.Errorf("Find after the exit = %v, %v", ok, err)
	}
	if err := d.Stop(l.Context(), h); err != nil {
		l.Fatal(err)
	}
	l.waitEnded(descendant.process)

	if err := os.Remove(filepath.Join(l.registry, "exit-worker")); err != nil {
		l.Fatal(err)
	}
	h = l.start(d, testKey("b"), "worker")
	pid := d.children[h.Key.OwnerDigest].cmd.Process.Pid
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		l.Fatal(err)
	}
	eventually(l.T, "the exit is seen", func() bool {
		status, err := d.Alive(l.Context(), h)
		return err == nil && isStatus(status, loom.ResourceExited, loom.ResourceReasonKilled, nil)
	})
}

// testFailureCleanup runs TestProcessFailureFixture in another process, where
// it fails, panics or is killed. Nothing here ends what it started.
func testFailureCleanup(t *testing.T) {
	for _, mode := range []string{"fail", "panic", "kill"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			report := filepath.Join(dir, "report")
			cmd := exec.Command(os.Args[0], "-test.run=^TestProcessFailureFixture$")
			cmd.Env = append(os.Environ(), "TMPDIR="+dir, "LOOM_PROC_FAILURE="+mode, "LOOM_PROC_REPORT="+report)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("the fixture passed: %s", out)
			}
			raw, err := os.ReadFile(report)
			if err != nil {
				t.Fatalf("%v: %s", err, out)
			}
			var left []registered
			if err := json.Unmarshal(raw, &left); err != nil || len(left) != 2 {
				t.Fatalf("processes %v, %v", left, err)
			}
			for _, p := range left {
				if mode != "kill" {
					if !ended(t, p.process) {
						t.Errorf("%s %d outlived the failed test", p.Role, p.PID)
					}
					continue
				}
				// No cleanup ran. Its lifetime ends it.
				eventually(t, p.Role+" ends by itself", func() bool { return ended(t, p.process) })
			}
		})
	}
}

// TestProcessFailureFixture does nothing unless testFailureCleanup runs it.
func TestProcessFailureFixture(t *testing.T) {
	mode := os.Getenv("LOOM_PROC_FAILURE")
	if mode == "" {
		return
	}
	lifetime := helperLifetime
	if mode == "kill" {
		lifetime = 3 * time.Second
	}
	l := newLab(t, lifetime)
	l.start(l.driver(), testKey("a"), "family")
	running := []registered{l.helper("worker"), l.helper("descendant")}
	for _, p := range running {
		l.mustRun(p.process)
	}
	writeJSON(os.Getenv("LOOM_PROC_REPORT"), running)
	switch mode {
	case "fail":
		t.Fatal("failed on purpose")
	case "panic":
		panic("on purpose")
	case "kill":
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	}
}

func TestProcessConfig(t *testing.T) {
	dir := t.TempDir()
	good := Template{Path: "/bin/true", Dir: "/", Env: map[string]string{"A": "a"}}
	config := func(change func(*Config, *Template)) error {
		c, template := Config{StateDir: filepath.Join(dir, "state")}, good
		change(&c, &template)
		c.Templates = map[string]Template{"t": template}
		_, err := New(c)
		return err
	}
	if err := config(func(*Config, *Template) {}); err != nil {
		t.Fatal(err)
	}
	open := filepath.Join(dir, "open")
	if err := errors.Join(os.Mkdir(open, 0700), os.Chmod(open, 0755), os.Symlink(filepath.Join(dir, "state"), filepath.Join(dir, "link"))); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Config, *Template){
		"relative state directory":   func(c *Config, _ *Template) { c.StateDir = "state" },
		"open state directory":       func(c *Config, _ *Template) { c.StateDir = open },
		"linked state directory":     func(c *Config, _ *Template) { c.StateDir = filepath.Join(dir, "link") },
		"negative grace":             func(c *Config, _ *Template) { c.StopGrace = -1 },
		"relative path":              func(_ *Config, t *Template) { t.Path = "true" },
		"relative working directory": func(_ *Config, t *Template) { t.Dir = "" },
		"NUL in an argument":         func(_ *Config, t *Template) { t.Args = []string{"a\x00b"} },
		"value in a variable":        func(_ *Config, t *Template) { t.Env = map[string]string{"A=b": "a"} },
	} {
		if config(change) == nil {
			t.Errorf("%s: accepted", name)
		}
	}

	d, err := New(Config{StateDir: filepath.Join(dir, "state"), Templates: map[string]Template{"t": good}})
	if err != nil {
		t.Fatal(err)
	}
	if d.ReplaySafe() || !d.Local() {
		t.Error("the driver must be local and not replayable")
	}
	if err := d.ValidateSpec(json.RawMessage(`{"template":"t"}`)); err != nil {
		t.Error(err)
	}
	for _, spec := range []string{`{}`, `{"template":"other"}`, `{"template":"t","args":["x"]}`, `{"template":"t","env":{"A":"b"}}`, `"t"`} {
		if d.ValidateSpec(json.RawMessage(spec)) == nil {
			t.Errorf("accepted %s", spec)
		}
	}
	// Files of others are not records. A damaged record hides an inventory.
	scope := testKey("a").Scope
	if err := os.WriteFile(d.path("controller.lock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if list, err := d.List(t.Context(), scope); err != nil || len(list) != 0 {
		t.Errorf("List = %v, %v", list, err)
	}
	if err := os.WriteFile(d.path(testKey("a").OwnerDigest+activeSuffix), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := d.List(t.Context(), scope); err == nil || !strings.Contains(err.Error(), "not valid") {
		t.Errorf("List with a damaged record: %v", err)
	}
}

// forge changes a record as if another process had its identity, and returns
// the handle of the result.
func (l *lab) forge(d *Driver, key loom.ResourceKey, change func(*record)) loom.ResourceHandle {
	l.Helper()
	rec, err := d.read(key.OwnerDigest + activeSuffix)
	if err != nil {
		l.Fatal(err)
	}
	change(rec)
	rec.Exit = nil
	if err := d.save(rec); err != nil {
		l.Fatal(err)
	}
	h, err := rec.handle()
	if err != nil {
		l.Fatal(err)
	}
	return h
}

func (l *lab) refuseStart(d *Driver, key loom.ResourceKey) {
	l.Helper()
	if _, err := d.Start(l.Context(), key, specFor("worker")); err == nil || isNotStarted(err) {
		l.Errorf("Start = %v, want a refusal that proves nothing", err)
	}
}

func (l *lab) wantAlive(d *Driver, h loom.ResourceHandle, state, reason string, code *int) {
	l.Helper()
	if status, err := d.Alive(l.Context(), h); err != nil || !isStatus(status, state, reason, code) {
		l.Errorf("Alive = %+v, %v; want %s %s", status, err, state, reason)
	}
}

func isNotStarted(err error) bool {
	_, ok := errors.AsType[*loom.ResourceNotStarted](err)
	return ok
}
