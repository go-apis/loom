package loomtest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/resourceid"
)

// FakeDriverConfig controls the fixture's capabilities, scope for name-based
// controls and starting time. The fake clock moves only when Advance is called.
type FakeDriverConfig struct {
	Local, ReplaySafe bool
	Scope             loom.ResourceScope
	StartAt           time.Time
}

// FakeResourceSpec is the closed schema used by FakeDriver. A template names
// fixture work, and refs are aliases. The fixture never resolves secrets.
type FakeResourceSpec struct {
	Template string                   `json:"template,omitempty"`
	Refs     []loom.ResourceSecretRef `json:"refs,omitempty"`
}

// FakeResourceCounts counts backend calls and actual creations for a full key.
type FakeResourceCounts struct {
	Starts, Finds, Probes, Stops, Creations int
}

type fakeResourceName struct {
	scope loom.ResourceScope
	name  string
}

type fakeResource struct {
	handle    loom.ResourceHandle
	state     string
	exitCode  int
	createdAt time.Time
}

// FakeDriver is a concurrency-safe, in-memory ResourceDriver and watcher.
// Create one with NewFakeDriver and keep it across controller restarts.
type FakeDriver struct {
	config FakeDriverConfig
	mu     sync.Mutex
	now    time.Time
	nextID uint64
	live   map[fakeResourceName]*fakeResource
	byID   map[string]*fakeResource // includes tombstones for immutable instance checks
	replay map[loom.ResourceKey]*fakeResource
	counts map[loom.ResourceKey]FakeResourceCounts

	failStarts int
	wedged     map[fakeResourceName]bool
	barriers   map[loom.ResourceKey]fakeStartBarriers
	partial    bool

	watchers   map[*fakeResourceWatch]struct{}
	watchFault FakeWatchFault
	heldHint   *loom.ResourceHandle
}

var (
	_ loom.ResourceDriver  = (*FakeDriver)(nil)
	_ loom.ResourceWatcher = (*FakeDriver)(nil)

	errFakeIdentity = errors.New("loomtest: resource identity mismatch")
	errFakeExists   = errors.New("loomtest: resource already exists")
	errFakePartial  = errors.New("loomtest: incomplete resource inventory")
)

func NewFakeDriver(config FakeDriverConfig) *FakeDriver {
	return &FakeDriver{
		config: config, now: config.StartAt,
		live:     make(map[fakeResourceName]*fakeResource),
		byID:     make(map[string]*fakeResource),
		replay:   make(map[loom.ResourceKey]*fakeResource),
		counts:   make(map[loom.ResourceKey]FakeResourceCounts),
		wedged:   make(map[fakeResourceName]bool),
		barriers: make(map[loom.ResourceKey]fakeStartBarriers),
		watchers: make(map[*fakeResourceWatch]struct{}),
	}
}

func (*FakeDriver) ValidateSpec(raw json.RawMessage) error {
	var spec FakeResourceSpec
	return loom.DecodeResourceSpec(raw, &spec)
}

func (d *FakeDriver) Local() bool      { return d.config.Local }
func (d *FakeDriver) ReplaySafe() bool { return d.config.ReplaySafe }

func (d *FakeDriver) Now() time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.now
}

func (d *FakeDriver) Advance(by time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.now = d.now.Add(by)
}

func (d *FakeDriver) Counts(key loom.ResourceKey) FakeResourceCounts {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.counts[key]
}

func (d *FakeDriver) CreatedAt(handle loom.ResourceHandle) (time.Time, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if item, err := d.instance(handle); err == nil {
		return item.createdAt, true
	}
	return time.Time{}, false
}

// FailStarts makes the next n Start calls return definite non-acceptance.
// A negative count makes the failure persistent until changed.
func (d *FakeDriver) FailStarts(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.failStarts = n
}

func (d *FakeDriver) Start(ctx context.Context, key loom.ResourceKey, _ json.RawMessage) (loom.ResourceHandle, error) {
	d.mu.Lock()
	counts := d.counts[key]
	counts.Starts++
	d.counts[key] = counts
	barriers := d.barriers[key]
	delete(d.barriers, key)
	d.mu.Unlock()

	if err := barriers.before.wait(ctx); err != nil {
		return loom.ResourceHandle{}, err
	}
	handle, err := d.start(key)
	if err != nil {
		return loom.ResourceHandle{}, err
	}
	if barriers.after != nil {
		if err := barriers.after.wait(ctx); err != nil {
			return loom.ResourceHandle{}, err // the creation survived the lost response
		}
	}
	return handle, nil
}

func (d *FakeDriver) start(key loom.ResourceKey) (loom.ResourceHandle, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.failStarts != 0 {
		if d.failStarts > 0 {
			d.failStarts--
		}
		return loom.ResourceHandle{}, &loom.ResourceNotStarted{}
	}
	existing := d.live[fakeResourceName{key.Scope, key.Name}]
	if existing != nil && existing.handle.Key != key {
		return loom.ResourceHandle{}, errFakeIdentity
	}
	if d.ReplaySafe() {
		if previous := d.replay[key]; previous != nil {
			return cloneResourceHandle(previous.handle), nil
		}
	}
	if existing != nil {
		return loom.ResourceHandle{}, errFakeExists
	}
	return d.create(key), nil
}

func (d *FakeDriver) create(key loom.ResourceKey) loom.ResourceHandle {
	d.nextID++
	item := &fakeResource{
		handle: loom.ResourceHandle{Key: key, Ref: strconv.AppendUint(nil, d.nextID, 10)},
		state:  loom.ResourceRunning, createdAt: d.now,
	}
	d.live[fakeResourceName{key.Scope, key.Name}] = item
	d.byID[string(item.handle.Ref)] = item
	if d.ReplaySafe() {
		d.replay[key] = item
	}
	counts := d.counts[key]
	counts.Creations++
	d.counts[key] = counts
	d.hint(item.handle)
	return cloneResourceHandle(item.handle)
}

func (d *FakeDriver) Find(ctx context.Context, key loom.ResourceKey) (loom.ResourceHandle, bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	counts := d.counts[key]
	counts.Finds++
	d.counts[key] = counts
	if err := ctx.Err(); err != nil {
		return loom.ResourceHandle{}, false, err
	}
	item := d.live[fakeResourceName{key.Scope, key.Name}]
	if item == nil {
		return loom.ResourceHandle{}, false, nil
	}
	if item.handle.Key != key {
		return loom.ResourceHandle{}, false, errFakeIdentity
	}
	return cloneResourceHandle(item.handle), true, nil
}

func (d *FakeDriver) Alive(ctx context.Context, h loom.ResourceHandle) (loom.ResourceStatus, error) {
	d.mu.Lock()
	counts := d.counts[h.Key]
	counts.Probes++
	d.counts[h.Key] = counts
	if d.wedged[fakeResourceName{h.Key.Scope, h.Key.Name}] {
		d.mu.Unlock()
		<-ctx.Done()
		return loom.ResourceStatus{}, ctx.Err()
	}
	defer d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return loom.ResourceStatus{}, err
	}
	item, err := d.instance(h)
	if err != nil {
		return loom.ResourceStatus{}, err
	}
	status := loom.ResourceStatus{State: item.state}
	if item.state == loom.ResourceExited {
		code := item.exitCode
		status.ExitCode = &code
		status.Reason = loom.ResourceReasonKilled
	}
	return status, nil
}

func (d *FakeDriver) Stop(ctx context.Context, h loom.ResourceHandle) error {
	d.mu.Lock()
	counts := d.counts[h.Key]
	counts.Stops++
	d.counts[h.Key] = counts
	if d.wedged[fakeResourceName{h.Key.Scope, h.Key.Name}] {
		d.mu.Unlock()
		<-ctx.Done()
		return ctx.Err()
	}
	defer d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	item, err := d.instance(h)
	if err != nil {
		return err
	}
	if item.state != loom.ResourceGone {
		d.remove(item)
	}
	return nil
}

func (d *FakeDriver) instance(h loom.ResourceHandle) (*fakeResource, error) {
	item := d.byID[string(h.Ref)]
	if item == nil || item.handle.Key != h.Key {
		return nil, errFakeIdentity
	}
	return item, nil
}

func (d *FakeDriver) remove(item *fakeResource) {
	key := item.handle.Key
	delete(d.live, fakeResourceName{key.Scope, key.Name})
	item.state = loom.ResourceGone
	d.hint(item.handle)
}

func cloneResourceHandle(h loom.ResourceHandle) loom.ResourceHandle {
	h.Ref = bytes.Clone(h.Ref)
	return h
}

// Plant creates an instance in the fixture's configured scope that has only a
// name: its ownership metadata is incomplete. No sweep takes that for an orphan.
// It suppresses the whole sweep (refused_ownership), so that nothing is stopped,
// of any driver, until the instance is removed. Use PlantOrphan for an instance
// that a sweep may stop.
func (d *FakeDriver) Plant(outside string) (loom.ResourceHandle, error) {
	return d.PlantKey(loom.ResourceKey{Scope: d.config.Scope, Name: outside})
}

// PlantOrphan creates an instance that no store has an attempt for, with the
// complete metadata Loom gives an instance of the named resource. A sweep
// recognizes it as an orphan, and with loom.Config.ResourceSweepCleanup stops it
// after the grace. Each call plants another. The fixture's configured scope must
// be that of the client: its installation, service and driver.
func (d *FakeDriver) PlantOrphan(resource string) (loom.ResourceHandle, error) {
	scope := d.config.Scope
	if scope.InstallationID == "" || scope.Service == "" || scope.Driver == "" {
		return loom.ResourceHandle{}, errors.New("loomtest: PlantOrphan needs the whole FakeDriverConfig.Scope")
	}
	key := loom.ResourceKey{Scope: scope}
	key.Name, key.OwnerDigest, key.SpecDigest = resourceid.Attempt{
		Installation: scope.InstallationID, Service: scope.Service, Driver: scope.Driver, Incarnation: uuid.NewString(),
		Aggregate: "Orphan", Namespace: "loomtest", InstanceID: uuid.NewString(), Resource: resource, Number: 1,
	}.Identity("{}")
	if !resourceid.Complete(key.Name, key.OwnerDigest, key.SpecDigest) {
		return loom.ResourceHandle{}, errors.New("loomtest: PlantOrphan needs the name of a resource")
	}
	return d.PlantKey(key)
}

// PlantKey creates an unrecorded resource with explicit ownership metadata.
func (d *FakeDriver) PlantKey(key loom.ResourceKey) (loom.ResourceHandle, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.live[fakeResourceName{key.Scope, key.Name}] != nil || d.replay[key] != nil {
		return loom.ResourceHandle{}, errFakeExists
	}
	return d.create(key), nil
}

// Kill reports a confirmed exit for the outside name in the configured scope.
func (d *FakeDriver) Kill(outside string, code int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if item := d.live[fakeResourceName{d.config.Scope, outside}]; item != nil {
		item.state, item.exitCode = loom.ResourceExited, code
		d.hint(item.handle)
	}
}

// Lose removes the outside name in the configured scope from inventory.
func (d *FakeDriver) Lose(outside string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if item := d.live[fakeResourceName{d.config.Scope, outside}]; item != nil {
		d.remove(item)
	}
}

// Wedge makes Alive and Stop on the outside name in the configured scope
// wait for cancellation.
func (d *FakeDriver) Wedge(outside string) { d.setWedge(outside, true) }

func (d *FakeDriver) Unwedge(outside string) { d.setWedge(outside, false) }

func (d *FakeDriver) setWedge(outside string, wedged bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	name := fakeResourceName{d.config.Scope, outside}
	if wedged {
		d.wedged[name] = true
	} else {
		delete(d.wedged, name)
	}
}

// PartialInventory makes List return an incomplete inventory with an error.
func (d *FakeDriver) PartialInventory(enabled bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.partial = enabled
}

func (d *FakeDriver) List(ctx context.Context, scope loom.ResourceScope) ([]loom.ResourceHandle, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var result []loom.ResourceHandle
	for name, item := range d.live {
		if name.scope == scope {
			result = append(result, cloneResourceHandle(item.handle))
		}
	}
	slices.SortFunc(result, func(a, b loom.ResourceHandle) int { return bytes.Compare(a.Ref, b.Ref) })
	if d.partial {
		return result[:len(result)/2], errFakePartial
	}
	return result, nil
}
