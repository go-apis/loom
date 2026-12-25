package proc

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/go-apis/loom"
)

// The state directory has one file per attempt, named by its owner digest. A
// file is always complete: it is written elsewhere and then linked, which
// fails if the attempt exists, or renamed over the previous version. An
// attempt with nothing left to stop has its file renamed to settledSuffix, and
// stays reserved by it.
const (
	recordVersion = 1
	activeSuffix  = ".json"
	settledSuffix = ".settled"
	tempPattern   = ".tmp-*"
)

var digest = regexp.MustCompile(`^[0-9a-f]{64}$`)

type record struct {
	Version    int              `json:"version"`
	Key        loom.ResourceKey `json:"key"`
	Template   string           `json:"template"`
	Host       host             `json:"host"`
	ReservedAt time.Time        `json:"reserved_at"`
	// Process is nil until the spawned process is recorded.
	Process *identity `json:"process,omitempty"`
	// Members are the group's processes when it was last verified. While one
	// of them is left in it, the group is still the same one.
	Members []member `json:"members,omitempty"`
	Exit    *exit    `json:"exit,omitempty"`
	// Proof is what an operator gave to AbandonProcess.
	Proof string `json:"proof,omitempty"`
}

// identity is the immutable identity of the group's leader, and the Ref of a
// handle. A PID alone is reused.
type identity struct {
	Boot  string `json:"boot"`
	Space string `json:"space,omitempty"`
	PID   int    `json:"pid"`
	Start string `json:"start"`
	Group int    `json:"group"`
}

type member struct {
	PID   int    `json:"pid"`
	Start string `json:"start"`
}

type exit struct {
	Code   *int `json:"code,omitempty"` // nil if a signal ended it
	Signal bool `json:"signal,omitempty"`
}

func (e *exit) status() loom.ResourceStatus {
	status := loom.ResourceStatus{State: loom.ResourceExited, ExitCode: e.Code}
	switch {
	case e.Signal:
		status.Reason = loom.ResourceReasonKilled
	case e.Code != nil && *e.Code == 0:
		status.Reason = loom.ResourceReasonCompleted
	case e.Code != nil:
		status.Reason = loom.ResourceReasonFailed
	}
	return status
}

func (r *record) handle() (loom.ResourceHandle, error) {
	ref, err := json.Marshal(r.Process)
	return loom.ResourceHandle{Key: r.Key, Ref: ref}, err
}

func validKey(key loom.ResourceKey) error {
	s := key.Scope
	if s.InstallationID == "" || s.Service == "" || s.Driver == "" || key.Name == "" ||
		!digest.MatchString(key.OwnerDigest) || !digest.MatchString(key.SpecDigest) {
		return errKey
	}
	return nil
}

func openStateDir(dir string) error {
	if !filepath.IsAbs(dir) {
		return errors.New("proc: Config.StateDir must be an absolute path")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("proc: creating the state directory: %w", err)
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("proc: checking the state directory: %w", err)
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 || !ownedByUser(info) {
		return errors.New("proc: the state directory must be a directory that only the service's user can access")
	}
	return nil
}

// reserve claims the attempt for one start, ever.
func (d *Driver) reserve(rec record) error {
	owner := rec.Key.OwnerDigest
	d.mu.Lock()
	defer d.mu.Unlock()
	temp, err := d.writeTemp(rec)
	if err != nil {
		return notStarted(err)
	}
	defer os.Remove(temp)
	if err := os.Link(temp, d.path(owner+activeSuffix)); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return errReserved
		}
		return notStarted(err)
	}
	// Checked last: an attempt that is settled at any time before is seen.
	_, err = os.Lstat(d.path(owner + settledSuffix))
	if err == nil {
		return errors.Join(errReserved, d.unreserve(owner))
	}
	if errors.Is(err, fs.ErrNotExist) {
		err = d.syncDir()
	}
	if err != nil {
		if undo := d.unreserve(owner); undo != nil {
			return errors.Join(err, undo)
		}
		return notStarted(err)
	}
	d.starting[owner] = true
	return nil
}

// unreserve is for a reservation that is proved to have spawned nothing.
func (d *Driver) unreserve(owner string) error {
	return errors.Join(os.Remove(d.path(owner+activeSuffix)), d.syncDir())
}

// settle keeps the attempt reserved, with nothing left of it to find.
func (d *Driver) settle(owner string) error {
	if err := os.Rename(d.path(owner+activeSuffix), d.path(owner+settledSuffix)); err != nil {
		return err
	}
	delete(d.children, owner)
	return d.syncDir()
}

// load reads the attempt's record. If this driver spawned the process and
// could not record it then, it does so now. With ErrUnresolved the record is
// returned too.
func (d *Driver) load(key loom.ResourceKey) (rec *record, settled bool, err error) {
	rec, err = d.read(key.OwnerDigest + activeSuffix)
	if errors.Is(err, fs.ErrNotExist) {
		settled = true
		rec, err = d.read(key.OwnerDigest + settledSuffix)
	}
	if errors.Is(err, fs.ErrNotExist) {
		// Without its directory, a missing file says nothing.
		if _, err := os.Stat(d.dir); err != nil {
			return nil, false, err
		}
		return nil, false, errNoRecord
	}
	if err != nil {
		return nil, false, err
	}
	if rec.Key != key {
		return nil, false, errIdentity
	}
	if rec.Process != nil || settled {
		return rec, settled, nil
	}
	c := d.children[key.OwnerDigest]
	if c == nil {
		return rec, false, ErrUnresolved
	}
	// It has not been waited for, so its PID is still its own.
	p, found, err := lookupProcess(c.cmd.Process.Pid)
	if err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, errUnverified
	}
	rec.Process = &identity{Boot: d.host.Boot, Space: d.host.Space, PID: p.PID, Start: p.Start, Group: p.PID}
	rec.Members = []member{{p.PID, p.Start}}
	return rec, false, d.save(rec)
}

// loadInstance reads the record of exactly this instance.
func (d *Driver) loadInstance(h loom.ResourceHandle) (*record, bool, error) {
	if err := validKey(h.Key); err != nil {
		return nil, false, err
	}
	var id identity
	dec := json.NewDecoder(bytes.NewReader(h.Ref))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&id); err != nil {
		return nil, false, errIdentity
	}
	rec, settled, err := d.load(h.Key)
	if err != nil {
		return nil, false, err
	}
	if rec.Process == nil || *rec.Process != id {
		return nil, false, errIdentity
	}
	return rec, settled, nil
}

// owners lists the attempts that are not settled.
func (d *Driver) owners() ([]string, error) {
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return nil, err
	}
	var owners []string
	for _, e := range entries {
		if owner, ok := strings.CutSuffix(e.Name(), activeSuffix); ok {
			owners = append(owners, owner)
		}
	}
	return owners, nil
}

func (d *Driver) read(name string) (*record, error) {
	raw, err := os.ReadFile(d.path(name))
	if err != nil {
		return nil, err
	}
	var rec record
	owner, _, _ := strings.Cut(name, ".")
	if err := json.Unmarshal(raw, &rec); err != nil || rec.Version != recordVersion ||
		validKey(rec.Key) != nil || rec.Key.OwnerDigest != owner || rec.Host.Boot == "" {
		return nil, fmt.Errorf("proc: the record %s is not valid", name)
	}
	// A group of 0 or 1 would have a signal reach this group, or everything.
	if p := rec.Process; p != nil && (p.PID <= 1 || p.Group != p.PID || p.Start == "" || p.Boot != rec.Host.Boot || p.Space != rec.Host.Space) {
		return nil, fmt.Errorf("proc: the record %s is not valid", name)
	}
	return &rec, nil
}

// save replaces the attempt's record.
func (d *Driver) save(rec *record) error {
	temp, err := d.writeTemp(*rec)
	if err != nil {
		return err
	}
	if err := os.Rename(temp, d.path(rec.Key.OwnerDigest+activeSuffix)); err != nil {
		return errors.Join(err, os.Remove(temp))
	}
	return d.syncDir()
}

func (d *Driver) writeTemp(rec record) (name string, err error) {
	rec.Version = recordVersion
	raw, err := json.Marshal(rec)
	if err != nil {
		return "", err
	}
	f, err := os.CreateTemp(d.dir, tempPattern) // mode 0600
	if err != nil {
		return "", err
	}
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return "", errors.Join(err, os.Remove(f.Name()))
	}
	return f.Name(), nil
}

func (d *Driver) syncDir() error {
	dir, err := os.Open(d.dir)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func (d *Driver) path(name string) string { return filepath.Join(d.dir, name) }
