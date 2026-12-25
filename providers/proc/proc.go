// Package proc is a Loom resource driver for processes on this host. It
// starts trusted executable templates, each in a session and process group of
// its own, and keeps what it knows of them in a private state directory.
//
// The driver never repeats a start. It reserves an attempt's identity in the
// state directory before it spawns, and records the process after. A
// reservation without a process is unresolved: a process may run that nothing
// identifies, so the driver neither starts another nor signals anything.
package proc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-apis/loom"
)

const defaultStopGrace = 10 * time.Second

var (
	errSpec = errors.New("proc: the spec does not name a configured template")
	errKey  = errors.New("proc: invalid resource key")
	// ErrUnresolved: an attempt is reserved, and whether its process was
	// spawned is not known. See Driver.Abandon.
	ErrUnresolved = errors.New("proc: a reserved start has no recorded process")
	errReserved   = errors.New("proc: this attempt has been reserved before and is never started again")
	errIdentity   = errors.New("proc: the resource does not match its recorded identity")
	errNoRecord   = errors.New("proc: no record of this resource")
	// errUnverified: something runs that cannot be proved to be the
	// resource, or to be another. It is not signalled.
	errUnverified = errors.New("proc: the process group cannot be verified")
	errStillRuns  = errors.New("proc: the process group is not confirmed to be gone")
)

// Spec is what a loop holds. It names a template and carries nothing that is
// executed.
type Spec struct {
	Template string `json:"template"`
}

// Template is a trusted command, configured by the service.
type Template struct {
	Path string   // absolute path of the executable
	Args []string // without the executable. They are visible to other users of the host: put no secret here
	Dir  string   // absolute working directory
	// Env maps each variable of the process to the name of the reference that
	// supplies it at launch. The process inherits nothing else.
	Env map[string]string
}

type Config struct {
	// StateDir is an absolute path on persistent host-local storage, private
	// to the service's user. New creates it if it does not exist. One
	// controller at a time may use it. Loom's own Config.ResourceStateDir
	// is suitable.
	StateDir  string
	Templates map[string]Template
	// LookupEnv resolves the references that templates name. The default is
	// os.LookupEnv.
	LookupEnv func(name string) (value string, ok bool)
	// StopGrace is the time between SIGTERM and SIGKILL, 10 seconds by
	// default. Stop shortens it to half the time its context has left.
	StopGrace time.Duration
}

// Driver implements loom.ResourceDriver.
type Driver struct {
	dir       string
	templates map[string]Template
	lookupEnv func(string) (string, bool)
	grace     time.Duration
	host      host

	// mu guards the fields below and every change of the state directory. It
	// is held from the verification of a group until it is signalled, and not
	// while a process is spawned.
	mu       sync.Mutex
	starting map[string]bool   // by owner digest
	children map[string]*child // by owner digest

	// Tests lose the controller, or its state, at these points.
	afterReserve, afterSpawn func()
	// killGroup is the kernel's. Tests answer as another kernel does.
	killGroup func(group int, sig syscall.Signal) error
	// groupMembers reads the process table. Tests have it miss a member.
	groupMembers func(group int) (members []process, complete bool, err error)
}

var _ loom.ResourceDriver = (*Driver)(nil)

// child is a process this driver spawned itself. Until it is waited for, its
// PID cannot be reused.
type child struct {
	cmd    *exec.Cmd
	exit   *exit // how it ended, known before it is waited for
	waited bool  // by this driver, or by something else in this program
}

func New(cfg Config) (*Driver, error) {
	h, err := currentHost()
	if err != nil {
		return nil, fmt.Errorf("proc: identifying the host: %w", err)
	}
	if err := openStateDir(cfg.StateDir); err != nil {
		return nil, err
	}
	d := &Driver{
		dir: cfg.StateDir, templates: make(map[string]Template, len(cfg.Templates)),
		lookupEnv: cfg.LookupEnv, grace: cfg.StopGrace, host: h,
		starting: map[string]bool{}, children: map[string]*child{},
		afterReserve: func() {}, afterSpawn: func() {}, killGroup: killGroup, groupMembers: groupMembers,
	}
	if d.lookupEnv == nil {
		d.lookupEnv = os.LookupEnv
	}
	if d.grace < 0 {
		return nil, errors.New("proc: Config.StopGrace is negative")
	}
	if d.grace == 0 {
		d.grace = defaultStopGrace
	}
	for name, t := range cfg.Templates {
		if err := t.validate(); name == "" || err != nil {
			return nil, fmt.Errorf("proc: template %q: %w", name, err)
		}
		t.Args = slices.Clone(t.Args)
		env := make(map[string]string, len(t.Env))
		for variable, ref := range t.Env {
			env[variable] = ref
		}
		t.Env = env
		d.templates[name] = t
	}
	return d, nil
}

func (t Template) validate() error {
	if !filepath.IsAbs(t.Path) || !filepath.IsAbs(t.Dir) {
		return errors.New("Path and Dir must be absolute")
	}
	for _, text := range append([]string{t.Path, t.Dir}, t.Args...) {
		if strings.ContainsRune(text, 0) {
			return errors.New("a NUL byte in the command")
		}
	}
	for variable, ref := range t.Env {
		if variable == "" || ref == "" || strings.ContainsAny(variable, "=\x00") {
			return errors.New("an invalid environment reference")
		}
	}
	return nil
}

func (d *Driver) ReplaySafe() bool { return false }
func (d *Driver) Local() bool      { return true }

func (d *Driver) ValidateSpec(raw json.RawMessage) error {
	_, err := d.template(raw)
	return err
}

func (d *Driver) template(raw json.RawMessage) (string, error) {
	var spec Spec
	if err := loom.DecodeResourceSpec(raw, &spec); err != nil {
		return "", err
	}
	if _, ok := d.templates[spec.Template]; !ok {
		return "", errSpec
	}
	return spec.Template, nil
}

// notStarted marks err as proof that nothing was spawned.
func notStarted(err error) error { return errors.Join(err, &loom.ResourceNotStarted{}) }

// Start spawns the process of an attempt that was never reserved before. Once
// the process is spawned, a canceled ctx no longer matters: the process is
// recorded and returned.
func (d *Driver) Start(ctx context.Context, key loom.ResourceKey, raw json.RawMessage) (loom.ResourceHandle, error) {
	var none loom.ResourceHandle
	if err := validKey(key); err != nil {
		return none, notStarted(err)
	}
	name, err := d.template(raw)
	if err != nil {
		return none, notStarted(err)
	}
	cmd, err := d.command(d.templates[name])
	if err != nil {
		return none, notStarted(err)
	}
	if err := ctx.Err(); err != nil {
		return none, notStarted(err)
	}

	owner := key.OwnerDigest
	if err := d.reserve(record{Key: key, Template: name, Host: d.host, ReservedAt: time.Now().UTC()}); err != nil {
		return none, err
	}
	defer func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		delete(d.starting, owner)
	}()
	d.afterReserve()
	err = ctx.Err()
	if err == nil {
		// Start fails only if the executable was not entered, with nothing
		// left of the fork.
		err = cmd.Start()
	}
	if err != nil {
		d.mu.Lock()
		defer d.mu.Unlock()
		if undo := d.unreserve(owner); undo != nil {
			return none, errors.Join(err, undo) // reserved for good
		}
		return none, notStarted(err)
	}
	d.afterSpawn()

	d.mu.Lock()
	defer d.mu.Unlock()
	d.children[owner] = &child{cmd: cmd}
	rec, settled, err := d.load(key)
	if err != nil {
		return none, err
	}
	if settled {
		return none, errIdentity
	}
	return rec.handle()
}

func (d *Driver) command(t Template) (*exec.Cmd, error) {
	cmd := exec.Command(t.Path, t.Args...) // no context: it would signal by itself
	cmd.Dir = t.Dir
	cmd.Env = make([]string, 0, len(t.Env)) // nil would inherit everything
	cmd.SysProcAttr = ownSession()
	for variable, ref := range t.Env {
		value, ok := d.lookupEnv(ref)
		if !ok || strings.ContainsRune(value, 0) {
			return nil, fmt.Errorf("proc: environment reference %q cannot be resolved", ref)
		}
		cmd.Env = append(cmd.Env, variable+"="+value)
	}
	return cmd, nil
}

// Find returns the recorded process of an attempt, whether or not it still
// runs. A reservation without one is an error, unless the host has restarted
// since: nothing survives that.
func (d *Driver) Find(ctx context.Context, key loom.ResourceKey) (loom.ResourceHandle, bool, error) {
	var none loom.ResourceHandle
	if err := errors.Join(ctx.Err(), validKey(key)); err != nil {
		return none, false, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	rec, settled, err := d.load(key)
	switch {
	case errors.Is(err, errNoRecord):
		return none, false, nil
	case errors.Is(err, ErrUnresolved) && rec.Host.Boot != d.host.Boot:
		return none, false, nil
	case err != nil:
		return none, false, err
	case settled:
		return none, false, nil
	}
	h, err := rec.handle()
	return h, err == nil, err
}

// List returns every recorded process of the scope that Stop has not
// confirmed to be gone. An unresolved reservation makes the inventory
// incomplete.
func (d *Driver) List(ctx context.Context, scope loom.ResourceScope) ([]loom.ResourceHandle, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reapEnded()
	owners, err := d.owners()
	if err != nil {
		return nil, err
	}
	var handles []loom.ResourceHandle
	for _, owner := range owners {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rec, err := d.read(owner + activeSuffix)
		if err != nil {
			return nil, err
		}
		if rec.Key.Scope != scope {
			continue
		}
		rec, _, err = d.load(rec.Key)
		if errors.Is(err, ErrUnresolved) && rec.Host.Boot != d.host.Boot {
			continue
		}
		if err != nil {
			return nil, err
		}
		h, err := rec.handle()
		if err != nil {
			return nil, err
		}
		handles = append(handles, h)
	}
	return handles, nil
}

// Alive reports the process the resource was started as. Others of its group
// may outlive it, until Stop.
func (d *Driver) Alive(ctx context.Context, h loom.ResourceHandle) (loom.ResourceStatus, error) {
	var none loom.ResourceStatus
	if err := ctx.Err(); err != nil {
		return none, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	rec, settled, err := d.loadInstance(h)
	if err != nil {
		return none, err
	}
	gone := loom.ResourceStatus{State: loom.ResourceGone, Reason: loom.ResourceReasonMissing}
	if settled {
		return gone, nil
	}
	group, err := d.observe(rec)
	switch {
	case err != nil:
		return none, err
	case group.running:
		return loom.ResourceStatus{State: loom.ResourceRunning}, nil
	case rec.Exit != nil:
		return rec.Exit.status(), nil
	case group.leader || !group.empty:
		// It ended, and whoever waited for it was not this driver.
		return loom.ResourceStatus{State: loom.ResourceExited}, nil
	}
	return gone, nil
}

// Stop ends the whole process group: SIGTERM, a grace period, SIGKILL. It
// verifies the group each time before it signals, and answers nil only when
// nothing of the group is left.
//
// A refused signal (EPERM) does not end it. macOS refuses to signal a group
// that is just ending, see killGroup, so Stop looks again and goes on. If the
// refusal had another cause, it is part of the error once ctx ends.
func (d *Driver) Stop(ctx context.Context, h loom.ResourceHandle) error {
	grace := d.grace
	if end, ok := ctx.Deadline(); ok {
		grace = min(grace, time.Until(end)/2)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	done, refused, err := d.signal(h, syscall.SIGTERM)
	if done || err != nil {
		return err
	}
	kill := time.NewTimer(grace)
	defer kill.Stop()
	poll := time.NewTicker(25 * time.Millisecond)
	defer poll.Stop()
	var sig syscall.Signal // none: only look
	for {
		select {
		case <-ctx.Done():
		case <-kill.C:
			sig = syscall.SIGKILL // and again, for what was forked meanwhile
		case <-poll.C:
		}
		if err := ctx.Err(); err != nil { // also if a timer was chosen
			return errors.Join(errStillRuns, err, refused)
		}
		done, again, err := d.signal(h, sig)
		if done || err != nil {
			return err
		}
		if sig != 0 {
			refused = again // what the latest signal met
		}
	}
}

// signal sends sig to what is left of the group, if it is verified to be the
// resource's, and settles the record once nothing is. A signal the kernel did
// not permit is answered as refused, apart from every other error: it proves
// neither that the group runs nor that it has ended.
func (d *Driver) signal(h loom.ResourceHandle, sig syscall.Signal) (done bool, refused, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	rec, settled, err := d.loadInstance(h)
	if err != nil || settled {
		return settled, nil, err
	}
	group, err := d.observe(rec)
	if err != nil {
		return false, nil, err
	}
	if group.empty {
		return true, nil, d.settle(rec.Key.OwnerDigest)
	}
	if sig == 0 {
		return false, nil, nil
	}
	err = d.signalGroup(rec.Process.Group, sig)
	if errors.Is(err, syscall.EPERM) {
		return false, fmt.Errorf("proc: %v to the process group: %w", sig, err), nil
	}
	return false, nil, err
}

// Abandon settles an unresolved reservation by the outside name of its
// resource. Call it only with proof that no process of that attempt runs, and
// none can still be spawned: from then on the attempt counts as absent. It is
// refused for an attempt with a recorded process, which Stop settles, or
// AbandonProcess if Stop cannot.
func (d *Driver) Abandon(outside string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	rec, err := d.named(outside)
	if err != nil {
		return err
	}
	if d.starts(rec) || rec.Process != nil {
		return errors.New("proc: the attempt is being started or has a recorded process")
	}
	return d.settle(rec.Key.OwnerDigest)
}

// AbandonProcess settles a recorded process of another PID namespace of this
// boot, by the outside name of its resource. A replaced container leaves such
// records if StateDir is on a volume. A PID says nothing across namespaces, so
// Alive and Stop refuse to guess, until the host restarts.
//
// Call it only with proof that nothing of that attempt runs, neither its
// process nor another of its group: from then on it counts as ended, and
// nothing is signalled. The proof, in words, is kept with the record. It is
// refused for every other attempt: Stop settles a process of this namespace or
// of an earlier boot, and Abandon a start without a recorded process.
func (d *Driver) AbandonProcess(outside, proof string) error {
	if strings.TrimSpace(proof) == "" {
		return errors.New("proc: a proof is required that nothing of the attempt runs")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	rec, err := d.named(outside)
	if err != nil {
		return err
	}
	switch p := rec.Process; {
	case d.starts(rec):
		return errors.New("proc: the attempt is being started, or was by this controller: Stop settles it")
	case p == nil:
		return ErrUnresolved
	case p.Boot != d.host.Boot || p.Space == d.host.Space:
		return errors.New("proc: the process is not of another PID namespace of this boot: Stop settles it")
	}
	rec.Proof = proof
	if err := d.save(rec); err != nil {
		return err
	}
	return d.settle(rec.Key.OwnerDigest)
}

// starts reports that this driver is starting the attempt, or did.
func (d *Driver) starts(rec *record) bool {
	owner := rec.Key.OwnerDigest
	return d.starting[owner] || d.children[owner] != nil
}

// named reads the record of an attempt that is not settled.
func (d *Driver) named(outside string) (*record, error) {
	owners, err := d.owners()
	if err != nil {
		return nil, err
	}
	for _, owner := range owners {
		rec, err := d.read(owner + activeSuffix)
		if err != nil {
			return nil, err
		}
		if rec.Key.Name == outside {
			return rec, nil
		}
	}
	return nil, errNoRecord
}
