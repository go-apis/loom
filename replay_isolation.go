package loom

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/replay"
	"github.com/go-apis/loom/mesh"
)

// A replay runs a build on a captured instance (instance_fixture.go) without
// a live call: everything outside that Loom calls for a service is replaced by
// something that refuses, and counts what it refused. An effect that had
// settled returns its recorded result, as it does in any retry.
//
// These are all the places where a client calls outside, and what a replay has there:
//
//   - Once and Do, OnceReconciled's submit and lookup, and the Reconcile hook that Once asks: refuseEffect, right
//     before the callback is called (effects.go, effects_reconciled.go). What a
//     replay read of the journal before that does not let a call through;
//   - the bus, Mesh, resource drivers, blob stores, key wrappers and the hooks of Config: something that
//     refuses, in place of each (isolatedConfig). The client does not have the real one. Of a driver it can only ask what
//     it says of a spec and of itself;
//   - the archive store and its cache: none (isolatedConfig).
//
// Loom can refuse only what goes through Loom. A look, a handler, a policy, a
// reaction or a projection that opens a connection of its own, or uses a
// client it was built with, reaches whatever that points to. Give such code a
// substitute before a replay.

// ErrLiveCallRefused is wrapped by the error of every live call that a replay
// refused.
var ErrLiveCallRefused = errors.New("loom: a replay makes no live call")

// LiveCallRefusedError says which live call a replay refused.
type LiveCallRefusedError struct {
	Kind string // such as "effect.once", "mesh.offer" or "resource.start"
	Name string // the effect, the driver, the agent kind or the hook
	Key  string // which one: the effect's key, the attempt, the event
}

func (e *LiveCallRefusedError) Error() string {
	return fmt.Sprintf("%v: %s %s %s", ErrLiveCallRefused, e.Kind, e.Name, e.Key)
}

func (e *LiveCallRefusedError) Unwrap() error { return ErrLiveCallRefused }

// The kinds of live calls, as a replay counts them.
const (
	liveOnce      = "effect.once"
	liveSubmit    = "effect.submit" // OnceReconciled
	liveLookup    = "effect.lookup" // OnceReconciled
	liveMeshOffer = "mesh.offer"
	liveHook      = "hook"
)

// isolation is what a replay client refuses and records. It is nil in every
// client from New.
type isolation struct {
	now func() time.Time

	mu       sync.Mutex
	refused  map[replay.Call]int       // by kind, name and key
	effects  map[[2]string]effectAsked // by scope and key
	commands []replay.Command
	failures []replay.Failure
	offered  map[string]bool // agent requests and resource work already refused
}

type effectAsked struct {
	provider          string
	refused, replayed bool
}

func (i *isolation) refuse(kind, name, key string) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.refused[replay.Call{Kind: kind, Name: name, Key: key}]++
	return &LiveCallRefusedError{Kind: kind, Name: name, Key: key}
}

// first is true once for a key: a refused offer stays due, and one refusal of
// it says everything.
func (i *isolation) first(key string) bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	again := i.offered[key]
	i.offered[key] = true
	return !again
}

func (i *isolation) failed(runner string, err error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.failures = append(i.failures, replay.Failure{At: i.now(), Runner: runner, Error: asked(err).Error()})
}

func (i *isolation) calls() []replay.Call {
	i.mu.Lock()
	defer i.mu.Unlock()
	var out []replay.Call
	for call, n := range i.refused {
		call.Count = n
		out = append(out, call)
	}
	return out
}

// refuseEffect refuses the external call of an effect. It is called in place of the callback, with
// nothing between the two that could change. The reaction must not go on without the result, whatever
// it does with the error, so its scope remembers it.
func (es *effectScope) refuseEffect(kind, key, provider string) error {
	i := es.c.isolated
	err := i.refuse(kind, effectName(key), es.scope+" "+key)
	i.asked(es.scope, key, effectAsked{provider: provider, refused: true})
	es.mu.Lock()
	defer es.mu.Unlock()
	es.refused = errors.Join(es.refused, err)
	return err
}

// refusal is every call of the reaction that was refused so far, or nil.
func (es *effectScope) refusal() error {
	es.mu.Lock()
	defer es.mu.Unlock()
	return es.refused
}

// replayedEffect notes that a reaction was given a recorded result.
func (c *Client) replayedEffect(scope, key string) {
	if i := c.isolated; i != nil {
		i.asked(scope, key, effectAsked{replayed: true})
	}
}

// asked adds what became of an effect to what became of it before.
func (i *isolation) asked(scope, key string, now effectAsked) {
	i.mu.Lock()
	defer i.mu.Unlock()
	at := [2]string{scope, key}
	was := i.effects[at]
	i.effects[at] = effectAsked{cmp.Or(now.provider, was.provider), now.refused || was.refused, now.replayed || was.replayed}
}

// commandTap collects the commands of one unit of work. Only those of its
// last try count.
type commandTap struct {
	i     *isolation
	c     *Client
	notes []replay.Command
}

type commandTapKey struct{}

func (c *Client) tapCommands(ctx context.Context, cmds []Command) (context.Context, func(error)) {
	t := &commandTap{i: c.isolated, c: c}
	return context.WithValue(ctx, commandTapKey{}, t), func(err error) {
		if len(t.notes) == 0 { // refused before the unit began
			for _, cmd := range cmds {
				t.note(cmd, MetaFrom(ctx))
			}
		}
		said := asked(err)
		t.i.mu.Lock()
		defer t.i.mu.Unlock()
		for _, n := range t.notes {
			if err != nil {
				n.Error = said.Error()
			}
			t.i.commands = append(t.i.commands, n)
		}
	}
}

func commandTapOf(ctx context.Context) *commandTap {
	t, _ := ctx.Value(commandTapKey{}).(*commandTap)
	return t
}

func (t *commandTap) begin() {
	if t != nil {
		t.notes = nil
	}
}

func (t *commandTap) note(cmd Command, meta Metadata) {
	if t == nil {
		return
	}
	notes, _ := t.c.reg.describeCommand(cmd, t.i.now(), meta.CausationID, t.c.fireAt) // the record shows the error as the data
	t.notes = append(t.notes, notes...)
}

// describeCommand is the comparable form of a command, or of each command of a
// batch, with the data that Loom would store of it. fireAt says when a timer fires. A command that cannot be encoded is an
// error, and has it as its data.
func (r *Registry) describeCommand(cmd Command, now time.Time, cause string, fireAt func(*scheduledCommand) time.Time) (notes []replay.Command, failed error) {
	note := func(cmd Command, how, key string, at *time.Time) {
		ns, id := cmd.CommandTarget()
		data, err := r.storedJSON(cmd)
		if err != nil {
			failed = errors.Join(failed, err)
			data, _ = json.Marshal(asked(err).Error())
		}
		notes = append(notes, replay.Command{At: now, Cause: cause, How: how,
			Command: cmd.LoomCommand(), Namespace: ns, Target: id.String(), Key: key, FireAt: at, Data: data})
	}
	switch w := cmd.(type) {
	case *scheduledCommand:
		at := fireAt(w)
		note(w.Command, replay.CommandSchedule, timerKey(w.Command, w.key), &at)
	case *cancelTimer:
		note(w.Command, replay.CommandCancel, timerKey(w.Command, w.key), nil)
	case *asBatch:
		for _, item := range w.cmds {
			note(item, replay.CommandBatch, "", nil)
		}
	default:
		note(cmd, replay.CommandRun, "", nil)
	}
	return notes, failed
}

// isolatedConfig is cfg with everything outside replaced.
func isolatedConfig(cfg Config, i *isolation, f *InstanceFixture) (Config, error) {
	cfg.Bus = refusedBus{i}
	cfg.Mesh = refusedMesh{i}
	if cfg.Blobs != nil {
		cfg.Blobs = refusedBlobs{i}
	}
	if cfg.Keys != nil {
		cfg.Keys = isolatedKeys(cfg.Keys, i)
	}
	cfg.ArchiveStore, cfg.ArchiveOffload, cfg.Cache = nil, false, CacheConfig{}
	cfg.Retention, cfg.RetentionDryRun = 0, true
	cfg.Generation, cfg.ResourceRunner, cfg.ResourceSweepCleanup = -1, false, false

	if cfg.OnDeadLetter != nil {
		cfg.OnDeadLetter = func(_ context.Context, d DeadLetter) {
			_ = i.refuse(liveHook+".OnDeadLetter", d.Runner, fmt.Sprint(d.ID))
		}
	}
	if cfg.OnRunnerLag != nil {
		cfg.OnRunnerLag = func(_ context.Context, l RunnerLag) {
			_ = i.refuse(liveHook+".OnRunnerLag", l.Runner, fmt.Sprint(l.Seq))
		}
	}
	if cfg.OnLoopActing != nil {
		cfg.OnLoopActing = func(_ context.Context, a LoopActing) {
			_ = i.refuse(liveHook+".OnLoopActing", a.Aggregate, a.ID.String())
		}
	}
	if cfg.OnEffectInDoubt != nil {
		cfg.OnEffectInDoubt = func(_ context.Context, e EffectRecord) {
			_ = i.refuse(liveHook+".OnEffectInDoubt", effectName(e.Key), e.Scope+" "+e.Key)
		}
	}
	if cfg.Reconcile != nil {
		hooks := map[string]ReconcileFunc{}
		for name := range cfg.Reconcile {
			hooks[name] = func(_ context.Context, scope, key string) (json.RawMessage, bool, error) {
				return nil, false, i.refuse(liveHook+".Reconcile", name, scope+" "+key)
			}
		}
		cfg.Reconcile = hooks
	}
	if cfg.ResourceDrivers != nil {
		drivers := map[string]ResourceDriver{}
		for name, d := range cfg.ResourceDrivers {
			if !nilResourceDriver(d) {
				drivers[name] = refusedDriver{i, name, d}
			}
		}
		cfg.ResourceDrivers = drivers
	}
	// The captured attempts are visible only to their own installation.
	if rows := f.Tables["loom_resource_bindings"]; len(rows) == 1 {
		id, err := uuid.Parse(fixtureText(rows[0]["installation"]))
		if err != nil {
			return cfg, fmt.Errorf("loom: replay: the fixture's resource installation: %w", err)
		}
		cfg.ResourceInstallationID, cfg.ResourceHostID = id, fixtureText(rows[0]["host_id"])
	}
	return cfg, nil
}

type refusedBus struct{ i *isolation }

func (b refusedBus) Publish(_ context.Context, env *Envelope) error {
	return b.i.refuse("bus.publish", env.Type, fmt.Sprintf("%s:%d", env.Service, env.GlobalSeq))
}

func (b refusedBus) Subscribe(_ context.Context, group string, _ func(context.Context, *Envelope) error) error {
	return b.i.refuse("bus.subscribe", group, "")
}

type refusedMesh struct{ i *isolation }

func (m refusedMesh) OfferJob(_ context.Context, o mesh.Offer) (mesh.Offered, error) {
	return mesh.Offered{}, m.i.refuse(liveMeshOffer, o.Kind, o.IdempotencyKey)
}

func (m refusedMesh) CancelJob(_ context.Context, jobID, _ string) error {
	return m.i.refuse("mesh.cancel", "", jobID)
}

// refusedDriver refuses every call to the backend. What a driver says of a
// spec and of itself needs no backend, and looks need it.
type refusedDriver struct {
	i    *isolation
	name string
	real ResourceDriver
}

func (d refusedDriver) refuse(op, key string) error { return d.i.refuse("resource."+op, d.name, key) }

func (d refusedDriver) ValidateSpec(spec json.RawMessage) error {
	return d.real.ValidateSpec(slices.Clone(spec))
}
func (d refusedDriver) ReplaySafe() bool { return d.real.ReplaySafe() }
func (d refusedDriver) Local() bool      { return d.real.Local() }

func (d refusedDriver) Start(_ context.Context, key ResourceKey, _ json.RawMessage) (ResourceHandle, error) {
	return ResourceHandle{}, d.refuse("start", key.Name)
}

func (d refusedDriver) Find(_ context.Context, key ResourceKey) (ResourceHandle, bool, error) {
	return ResourceHandle{}, false, d.refuse("find", key.Name)
}

func (d refusedDriver) Alive(_ context.Context, h ResourceHandle) (ResourceStatus, error) {
	return ResourceStatus{}, d.refuse("alive", h.Key.Name)
}

func (d refusedDriver) Stop(_ context.Context, h ResourceHandle) error {
	return d.refuse("stop", h.Key.Name)
}

func (d refusedDriver) List(context.Context, ResourceScope) ([]ResourceHandle, error) {
	return nil, d.refuse("list", "")
}

func (d refusedDriver) Watch(context.Context, ResourceScope) (<-chan ResourceHandle, error) {
	return nil, d.refuse("watch", "")
}

// isolatedKeys keeps LocalKeys, which calls nothing, also among those of MultiKeys.
func isolatedKeys(keys KeyWrapper, i *isolation) KeyWrapper {
	switch k := keys.(type) {
	case *localKeys:
		return k
	case *multiKeys:
		all := make([]KeyWrapper, len(k.all))
		for n, one := range k.all {
			all[n] = isolatedKeys(one, i)
		}
		return &multiKeys{all: all}
	}
	return refusedKeys{i}
}

type refusedKeys struct{ i *isolation }

func (k refusedKeys) Wrap(context.Context, []byte) ([]byte, error) {
	return nil, k.i.refuse("keys.wrap", "", "")
}

func (k refusedKeys) Unwrap(context.Context, []byte) ([]byte, error) {
	return nil, k.i.refuse("keys.unwrap", "", "")
}

type refusedBlobs struct{ i *isolation }

func (b refusedBlobs) CreateUpload(_ context.Context, init UploadInit) (*UploadSession, error) {
	return nil, b.i.refuse("blob.create_upload", "", init.Key)
}

func (b refusedBlobs) Put(_ context.Context, init UploadInit, _ io.Reader) error {
	return b.i.refuse("blob.put", "", init.Key)
}

func (b refusedBlobs) Stat(_ context.Context, key string) (*BlobInfo, error) {
	return nil, b.i.refuse("blob.stat", "", key)
}

func (b refusedBlobs) Open(_ context.Context, key string) (io.ReadCloser, error) {
	return nil, b.i.refuse("blob.open", "", key)
}

func (b refusedBlobs) Delete(_ context.Context, key string) error {
	return b.i.refuse("blob.delete", "", key)
}

func (b refusedBlobs) DeletePrefix(_ context.Context, prefix string) error {
	return b.i.refuse("blob.delete_prefix", "", prefix)
}
