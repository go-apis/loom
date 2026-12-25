//go:build linux || darwin

package proc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/go-apis/loom"
)

// Every process these tests start is this test binary, run as a helper. Each
// one puts its identity in the registry of a disposable directory, and ends
// when the registry is closed or removed, or its lifetime is over. The last
// holds even if the test binary is killed.

const (
	helperArg      = "loom-proc-helper"
	helperLifetime = time.Minute
	closedFile     = "closed"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == helperArg {
		runHelper(os.Args[2:])
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// registered is a helper process that ran.
type registered struct {
	Role string
	process
	Env []string
}

// runHelper runs: registry, lifetime, role, options...
func runHelper(args []string) {
	registry, role, options := args[0], args[2], args[3:]
	lifetime, err := time.ParseDuration(args[1])
	check(err)
	end := time.Now().Add(lifetime)
	time.AfterFunc(lifetime, func() { os.Exit(4) })
	var controller []string
	if role == "controller" { // state directory, template, stage
		controller, options = options, nil
	}
	var family, chain bool
	for _, option := range options {
		switch option {
		case "stubborn":
			signal.Ignore(syscall.SIGTERM)
		case "family":
			family = true
		case "chain":
			chain = true
		}
	}
	self, found, err := lookupProcess(os.Getpid())
	if check(err); !found {
		os.Exit(5)
	}
	writeJSON(filepath.Join(registry, fmt.Sprintf("%s-%d.json", role, self.PID)), registered{role, self, os.Environ()})
	if role == "link" {
		runLink(registry, end)
	}
	go func() {
		for ; ; time.Sleep(20 * time.Millisecond) {
			if isClosed(registry) {
				os.Exit(4)
			}
		}
	}()
	if family { // in the same group, and it outlives a SIGTERM
		check(exec.Command(os.Args[0], helperArg, registry, args[1], "descendant", "stubborn").Start())
	}
	if chain {
		startLink(registry, end)
	}
	if controller != nil {
		runController(registry, args[1], controller[0], controller[1], controller[2])
	}
	for ; ; time.Sleep(10 * time.Millisecond) {
		if raw, err := os.ReadFile(filepath.Join(registry, "exit-"+role)); err == nil {
			code, err := strconv.Atoi(string(raw))
			check(err)
			os.Exit(code)
		}
	}
}

func isClosed(registry string) bool {
	_, closed := os.Stat(filepath.Join(registry, closedFile))
	_, open := os.Stat(registry)
	return closed == nil || open != nil
}

// runLink is one member of a chain: it starts the next one in the same group,
// and ends once that one has registered. So one of them always runs, and the
// registry knows it. The whole chain has one lifetime.
func runLink(registry string, end time.Time) {
	time.Sleep(10 * time.Millisecond)
	if isClosed(registry) {
		os.Exit(4)
	}
	next := startLink(registry, end)
	for ; ; time.Sleep(time.Millisecond) {
		if _, err := os.Stat(filepath.Join(registry, fmt.Sprintf("link-%d.json", next))); err == nil {
			os.Exit(0)
		}
		if _, err := os.Stat(registry); err != nil {
			os.Exit(4)
		}
	}
}

func startLink(registry string, end time.Time) (pid int) {
	cmd := exec.Command(os.Args[0], helperArg, registry, time.Until(end).String(), "link", "stubborn")
	check(cmd.Start())
	return cmd.Process.Pid
}

// runController starts one resource, and stays at the given stage of it until
// it is killed.
func runController(registry, lifetime, state, template, stage string) {
	d, err := New(helperConfig(registry, state, lifetime))
	check(err)
	reached := func(h loom.ResourceHandle) {
		writeJSON(filepath.Join(registry, "reached"), h)
		select {}
	}
	switch stage {
	case "reserved":
		d.afterReserve = func() { reached(loom.ResourceHandle{}) }
	case "spawned":
		d.afterSpawn = func() { reached(loom.ResourceHandle{}) }
	}
	h, err := d.Start(context.Background(), testKey("a"), specFor(template))
	check(err)
	if stage == "leaving" { // not killed: it ends while it keeps an ended leader
		for ; ; time.Sleep(10 * time.Millisecond) {
			members, _, err := groupMembers(d.children[h.Key.OwnerDigest].cmd.Process.Pid)
			check(err)
			status, err := d.Alive(context.Background(), h)
			check(err)
			if status.State == loom.ResourceExited && len(members) == 2 {
				break
			}
		}
		if d.children[h.Key.OwnerDigest].waited {
			check(errors.New("the leader was given up"))
		}
		writeJSON(filepath.Join(registry, "reached"), h)
		os.Exit(0)
	}
	reached(h)
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(5)
	}
}

func writeJSON(name string, value any) {
	raw, err := json.Marshal(value)
	check(err)
	check(os.WriteFile(name+".part", raw, 0600))
	check(os.Rename(name+".part", name))
}

func helperConfig(registry, state, lifetime string) Config {
	exe, err := os.Executable()
	check(err)
	template := func(options ...string) Template {
		return Template{
			Path: exe, Dir: registry, Args: append([]string{helperArg, registry, lifetime}, options...),
			Env: map[string]string{"PROC_TEST_VALUE": "value"},
		}
	}
	missing := template("worker")
	missing.Env = map[string]string{"PROC_TEST_VALUE": "missing"}
	return Config{
		StateDir: state,
		Templates: map[string]Template{
			"worker": template("worker"), "stubborn": template("worker", "stubborn"), "family": template("worker", "family"),
			"chain":      template("worker", "chain"),
			"broken":     {Path: filepath.Join(registry, "not-there"), Dir: registry},
			"unresolved": missing,
		},
		LookupEnv: func(name string) (string, bool) { return "sentinel", name == "value" },
		StopGrace: 300 * time.Millisecond,
	}
}

func specFor(template string) json.RawMessage {
	raw, _ := json.Marshal(Spec{Template: template})
	return raw
}

func testKey(name string) loom.ResourceKey {
	hash := func(text string) string {
		sum := sha256.Sum256([]byte(text))
		return hex.EncodeToString(sum[:])
	}
	return loom.ResourceKey{
		Scope: loom.ResourceScope{InstallationID: "installation", Service: "service", Driver: "proc"},
		Name:  "loom-" + name, OwnerDigest: hash("owner " + name), SpecDigest: hash("spec " + name),
	}
}

// lab is a disposable directory with a state directory and a registry.
type lab struct {
	*testing.T
	state, registry string
	lifetime        time.Duration
}

func newLab(t *testing.T, lifetime time.Duration) *lab {
	t.Helper()
	dir := t.TempDir()
	l := &lab{t, filepath.Join(dir, "state"), filepath.Join(dir, "registry"), lifetime}
	if err := os.Mkdir(l.registry, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.close) // before the directory is removed, however the test ends
	return l
}

// close ends every helper that registered, by its verified identity. One that
// registers later sees the closed registry and ends itself.
func (l *lab) close() {
	if err := os.WriteFile(filepath.Join(l.registry, closedFile), nil, 0600); err != nil {
		l.Error(err)
	}
	for _, p := range l.helpers("") {
		if p.Role != "link" && !ended(l.T, p.process) {
			_ = syscall.Kill(p.PID, syscall.SIGKILL)
		}
	}
	// A link ends by itself, but only after the next one has registered.
	for waited := 0; ; {
		all := l.helpers("")
		if len(all) == waited {
			return
		}
		for _, p := range all {
			l.waitEnded(p.process)
		}
		waited = len(all)
	}
}

func (l *lab) driver() *Driver {
	l.Helper()
	d, err := New(helperConfig(l.registry, l.state, l.lifetime.String()))
	if err != nil {
		l.Fatal(err)
	}
	return d
}

// helpers lists those that ran, whether or not they still do.
func (l *lab) helpers(role string) []registered {
	l.Helper()
	return readRegistry(l.T, l.registry, role)
}

func readRegistry(t *testing.T, registry, role string) (found []registered) {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(registry, role+"*-*.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		var p registered
		raw, err := os.ReadFile(name)
		if err == nil {
			err = json.Unmarshal(raw, &p)
		}
		if err != nil {
			t.Fatal(err)
		}
		found = append(found, p)
	}
	return found
}

// helper waits for the only one of its role.
func (l *lab) helper(role string) registered {
	l.Helper()
	var found []registered
	eventually(l.T, role+" registers", func() bool {
		found = l.helpers(role)
		return len(found) > 0
	})
	if len(found) != 1 {
		l.Fatalf("%d processes ran as %s, want 1", len(found), role)
	}
	return found[0]
}

// start returns once the process has registered. Before that, close would not
// know of it, and it could still write into a directory that is being removed.
func (l *lab) start(d *Driver, key loom.ResourceKey, template string) loom.ResourceHandle {
	l.Helper()
	h, err := d.Start(l.Context(), key, specFor(template))
	if err != nil {
		l.Fatal(err)
	}
	var id identity
	if err := json.Unmarshal(h.Ref, &id); err != nil {
		l.Fatal(err)
	}
	eventually(l.T, "the started process registers", func() bool {
		return slices.ContainsFunc(l.helpers("worker"), func(p registered) bool {
			return p.PID == id.PID && p.Start == id.Start
		})
	})
	return h
}

// loseController has another process start a resource, and kills it at stage.
// It returns the handle, if that process had one.
func (l *lab) loseController(template, stage string) loom.ResourceHandle {
	l.Helper()
	cmd := l.controller(template, stage)
	defer func() {
		_ = cmd.Process.Kill() // SIGKILL
		_ = cmd.Wait()
	}()
	h := l.reached()
	if stage != "reserved" {
		l.helper("worker") // it is up before its controller dies
	}
	return h
}

// controller has another process run a controller, see runController.
func (l *lab) controller(template, stage string) *exec.Cmd {
	l.Helper()
	cmd := exec.Command(os.Args[0], helperArg, l.registry, l.lifetime.String(), "controller", l.state, template, stage)
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		l.Fatal(err)
	}
	return cmd
}

// reached waits for the controller's stage, and returns the handle it had.
func (l *lab) reached() (h loom.ResourceHandle) {
	l.Helper()
	eventually(l.T, "the controller reaches its stage", func() bool {
		raw, err := os.ReadFile(filepath.Join(l.registry, "reached"))
		return err == nil && json.Unmarshal(raw, &h) == nil
	})
	return h
}

// foreign starts a process that no driver knows of, in a group of its own.
func (l *lab) foreign(options ...string) registered {
	l.Helper()
	cmd := exec.Command(os.Args[0], append([]string{helperArg, l.registry, l.lifetime.String(), "foreign"}, options...)...)
	cmd.SysProcAttr = ownSession()
	if err := cmd.Start(); err != nil {
		l.Fatal(err)
	}
	go func() { _ = cmd.Wait() }()
	return l.helper("foreign")
}

func (l *lab) exit(role string, code int) {
	l.Helper()
	if err := os.WriteFile(filepath.Join(l.registry, "exit-"+role+".part"), []byte(strconv.Itoa(code)), 0600); err != nil {
		l.Fatal(err)
	}
	if err := os.Rename(filepath.Join(l.registry, "exit-"+role+".part"), filepath.Join(l.registry, "exit-"+role)); err != nil {
		l.Fatal(err)
	}
}

func (l *lab) waitEnded(p process) {
	l.Helper()
	eventually(l.T, fmt.Sprintf("process %d ends", p.PID), func() bool { return ended(l.T, p) })
}

func (l *lab) mustRun(p process) {
	l.Helper()
	time.Sleep(50 * time.Millisecond) // a signal sent by mistake has arrived
	if ended(l.T, p) {
		l.Errorf("process %d was signalled", p.PID)
	}
}

func ended(t *testing.T, p process) bool {
	t.Helper()
	now, found, err := lookupProcess(p.PID)
	if err != nil {
		t.Errorf("looking up process %d: %v", p.PID, err)
	}
	return err == nil && (!found || now.Start != p.Start || now.Ended)
}

func eventually(t *testing.T, what string, done func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !done(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Errorf("timed out: %s", what)
			t.FailNow()
		}
	}
}

func isStatus(status loom.ResourceStatus, state, reason string, code *int) bool {
	same := status.ExitCode == nil && code == nil || status.ExitCode != nil && code != nil && *status.ExitCode == *code
	return same && status.State == state && status.Reason == reason
}
