// Package podman is a Loom resource driver for containers and pods of a Podman
// service on this host. It uses the service's REST API on a Unix socket.
//
// The driver never repeats a start. Everything it creates bears the resource's
// name and labels with its whole key. It is started, observed and removed only
// by the immutable ID that Podman gave it, once the labels are verified.
package podman

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"github.com/go-apis/loom"
)

const defaultStopGrace = 10 * time.Second

var (
	errSpec     = errors.New("podman: the spec does not name a configured template")
	errExists   = errors.New("podman: the resource exists already and is never started again")
	errStarting = errors.New("podman: the resource is being started")
	// errUnstarted: a container is created and nothing says that it was
	// started. Its start may be lost, or may still take effect.
	errUnstarted = errors.New("podman: the container is created and not known to be started")
	errState     = errors.New("podman: the state of the container says nothing of its process")
	errAmbiguous = errors.New("podman: more than one object claims to be the resource")
	errUncertain = errors.New("podman: the outcome of a request is not known")
	errRemains   = errors.New("podman: the resource is not confirmed to be gone")
)

// Spec is what a loop holds. It names a template of either kind and carries
// nothing that is executed.
type Spec struct {
	Template string `json:"template"`
}

type Config struct {
	// Socket is the absolute path of the Podman service's Unix socket. There
	// is no default. Whoever can use it controls all of that service's
	// containers.
	Socket string
	// Containers and Pods are the trusted templates. No name may be in both.
	Containers map[string]ContainerTemplate
	Pods       map[string]PodTemplate
	// StopGrace is the time between SIGTERM and SIGKILL in whole seconds, 10
	// seconds by default. Stop shortens it to half the time its context has
	// left.
	StopGrace time.Duration
}

// Driver implements loom.ResourceDriver and loom.ResourceWatcher.
type Driver struct {
	api       *api
	templates map[string]template
	grace     time.Duration

	mu       sync.Mutex
	starting map[string]bool // by owner digest
}

var (
	_ loom.ResourceDriver  = (*Driver)(nil)
	_ loom.ResourceWatcher = (*Driver)(nil)
)

// New does not connect: the service may be down while the controller starts.
func New(cfg Config) (*Driver, error) {
	if !filepath.IsAbs(cfg.Socket) {
		return nil, errors.New("podman: Config.Socket must be an absolute path")
	}
	if cfg.StopGrace < 0 {
		return nil, errors.New("podman: Config.StopGrace is negative")
	}
	d := &Driver{api: newAPI(cfg.Socket), templates: map[string]template{}, grace: cfg.StopGrace, starting: map[string]bool{}}
	if d.grace == 0 {
		d.grace = defaultStopGrace
	}
	add := func(name string, t template) error {
		if _, taken := d.templates[name]; taken || name == "" {
			return fmt.Errorf("podman: template %q: the name is empty or used twice", name)
		}
		for _, c := range t.containers() {
			if err := c.validate(); err != nil {
				return fmt.Errorf("podman: template %q: %w", name, err)
			}
		}
		d.templates[name] = t
		return nil
	}
	for name, t := range cfg.Containers {
		if err := add(name, template{main: t.Container.clone(), noNetwork: t.NoNetwork}); err != nil {
			return nil, err
		}
	}
	for name, t := range cfg.Pods {
		own := template{pod: true, main: t.Main.clone(), noNetwork: t.NoNetwork}
		for _, c := range t.Sidecars {
			own.sidecars = append(own.sidecars, c.clone())
		}
		if err := add(name, own); err != nil {
			return nil, err
		}
	}
	return d, nil
}

// ReplaySafe is false: a name is unique only among the containers that exist,
// so nothing would stop a repeated start once the first container is removed.
func (d *Driver) ReplaySafe() bool { return false }
func (d *Driver) Local() bool      { return true }

func (d *Driver) ValidateSpec(raw json.RawMessage) error {
	_, err := d.template(raw)
	return err
}

func (d *Driver) template(raw json.RawMessage) (template, error) {
	var spec Spec
	if err := loom.DecodeResourceSpec(raw, &spec); err != nil {
		return template{}, err
	}
	t, ok := d.templates[spec.Template]
	if !ok {
		return template{}, errSpec
	}
	return t, nil
}

// Find returns the container or pod of an attempt in any state, also one that
// has exited or was never completed. Something else under its name or with its
// labels is an error.
func (d *Driver) Find(ctx context.Context, key loom.ResourceKey) (loom.ResourceHandle, bool, error) {
	if err := validKey(key); err != nil {
		return loom.ResourceHandle{}, false, err
	}
	o, found, err := d.locate(ctx, key)
	if err != nil || !found {
		return loom.ResourceHandle{}, false, err
	}
	h, err := handle(o, key)
	return h, err == nil, err
}

func (d *Driver) locate(ctx context.Context, key loom.ResourceKey) (top object, found bool, err error) {
	objects, err := d.api.list(ctx, labelOwner, key.OwnerDigest)
	if err != nil {
		return object{}, false, err
	}
	var members []object
	for _, o := range objects {
		if o.infra { // it inherits the labels of its pod
			continue
		}
		k, part, err := claimed(o)
		switch {
		case err != nil || k != key:
			return object{}, false, errForeign
		case part != partContainer && part != partPod:
			members = append(members, o)
		case found:
			return object{}, false, errAmbiguous
		default:
			top, found = o, true
		}
	}
	for _, m := range members {
		if m.pod != top.id {
			return object{}, false, errAmbiguous
		}
	}
	if found {
		return top, true, nil
	}
	// A container and a pod may bear the same name.
	for _, kind := range []string{containers, pods} {
		if _, taken, err := d.api.inspect(ctx, kind, key.Name); err != nil {
			return object{}, false, err
		} else if taken {
			return object{}, false, errForeign
		}
	}
	return object{}, false, nil
}

// List returns every container and pod of the scope, in any state. Anything
// of the installation whose labels cannot be trusted makes it fail, with a
// *loom.ResourceInventoryRefused that names it by kind and ID.
func (d *Driver) List(ctx context.Context, scope loom.ResourceScope) ([]loom.ResourceHandle, error) {
	objects, err := d.api.list(ctx, labelInstallation, scope.InstallationID)
	if err != nil {
		return nil, err
	}
	var handles []loom.ResourceHandle
	seen := map[loom.ResourceKey]object{}
	add := func(o object, key loom.ResourceKey) error {
		if other, twice := seen[key]; twice {
			return inDoubt(errAmbiguous, other, o) // either may be the copy
		}
		seen[key] = o
		h, err := handle(o, key)
		handles = append(handles, h)
		return err
	}
	for _, o := range objects { // pods are first
		if o.infra {
			continue
		}
		if s := scopeOf(o.labels); s != scope && s.Service != "" && s.Driver != "" {
			continue
		}
		key, part, err := claimed(o)
		if err != nil {
			return nil, inDoubt(err, o)
		}
		if part == partContainer || part == partPod {
			if err := add(o, key); err != nil {
				return nil, err
			}
			continue
		}
		if seen[key].id == o.pod {
			continue
		}
		// Its pod was created after the pods were listed, or is gone by now.
		pod, found, err := d.api.inspect(ctx, pods, o.pod)
		if err == nil && found {
			if err = verify(pod, key, partPod); err == nil {
				err = add(pod, key)
			} else {
				err = inDoubt(err, o, pod)
			}
		} else if err == nil {
			if _, found, err = d.api.inspect(ctx, containers, o.id); found {
				err = inDoubt(errAmbiguous, o)
			}
		}
		if err != nil {
			return nil, err
		}
	}
	return handles, nil
}

// Alive reports a container, or the main container of a pod.
func (d *Driver) Alive(ctx context.Context, h loom.ResourceHandle) (loom.ResourceStatus, error) {
	id, err := parseHandle(h)
	if err != nil {
		return loom.ResourceStatus{}, err
	}
	return d.status(ctx, id, h.Key)
}

func (d *Driver) status(ctx context.Context, id identity, key loom.ResourceKey) (loom.ResourceStatus, error) {
	var none loom.ResourceStatus
	starting := d.isStarting(key) // asked before the pod is, which may be completed meanwhile
	o, found, err := d.owned(ctx, id, key)
	if err != nil {
		return none, err
	}
	if !found {
		return loom.ResourceStatus{State: loom.ResourceGone, Reason: loom.ResourceReasonMissing}, nil
	}
	if o.kind == containers {
		return o.state.status()
	}
	for _, p := range o.parts {
		if p.Name != nameFor(key, partMain) {
			continue
		}
		c, found, err := d.api.inspect(ctx, containers, p.Id)
		if err != nil {
			return none, err
		}
		if !found || c.pod != o.id || verify(c, key, partMain) != nil {
			return none, errForeign
		}
		return c.state.status()
	}
	if starting {
		return none, errStarting
	}
	return d.withoutMain(ctx, o)
}

// withoutMain says how a pod stands that has no container of the main one's
// name. Names can be changed, so it has to be proven that no member is the
// main container: every one is read, and tells by its labels what it is.
func (d *Driver) withoutMain(ctx context.Context, pod object) (loom.ResourceStatus, error) {
	launched := false
	for _, p := range pod.parts {
		c, found, err := d.api.inspect(ctx, containers, p.Id)
		if err != nil {
			return loom.ResourceStatus{}, fmt.Errorf("%w: %w", errForeign, err)
		}
		if !found || c.pod != pod.id || !c.infra && mayBeMain(c) {
			return loom.ResourceStatus{}, errForeign
		}
		launched = launched || !c.state.StartedAt.IsZero()
	}
	if launched {
		// A launch asks for a start only when every container exists. So there
		// was a main container, and somebody removed it. How it ended is not
		// known.
		return loom.ResourceStatus{State: loom.ResourceExited}, nil
	}
	// The pod is partial: its launch ended before it could ask for a start.
	return loom.ResourceStatus{State: loom.ResourceExited, Reason: loom.ResourceReasonFailed}, nil
}

// owned inspects an instance by its ID, and verifies that it is the resource.
func (d *Driver) owned(ctx context.Context, id identity, key loom.ResourceKey) (o object, found bool, err error) {
	o, found, err = d.api.inspect(ctx, id.path(), id.ID)
	if err != nil || !found {
		return object{}, false, err
	}
	if o.id != id.ID || verify(o, key, id.Kind) != nil {
		return object{}, false, errForeign
	}
	return o, true, nil
}

func (s containerState) status() (loom.ResourceStatus, error) {
	started := !s.StartedAt.IsZero()
	switch s.Status {
	case "running", "paused", "stopping":
		return loom.ResourceStatus{State: loom.ResourceRunning}, nil
	case "exited", "stopped":
		status := loom.ResourceStatus{State: loom.ResourceExited, Reason: loom.ResourceReasonFailed}
		if s.ExitCode < 0 { // Podman never learned it
			status.Reason = ""
			return status, nil
		}
		status.ExitCode = &s.ExitCode
		switch {
		case s.ExitCode == 0:
			status.Reason = loom.ResourceReasonCompleted
		case s.OOMKilled || s.ExitCode > 128 && s.ExitCode <= 128+64: // by a signal
			status.Reason = loom.ResourceReasonKilled
		}
		return status, nil
	case "created", "initialized", "configured":
		switch {
		case started: // it ran, and the host restarted
			return loom.ResourceStatus{State: loom.ResourceExited}, nil
		case s.Error != "": // its one start was refused
			return loom.ResourceStatus{State: loom.ResourceExited, Reason: loom.ResourceReasonFailed}, nil
		}
		return loom.ResourceStatus{}, errUnstarted
	}
	return loom.ResourceStatus{}, errState
}

// Stop removes the container or the whole pod: SIGTERM, a grace period,
// SIGKILL. It answers nil only when Podman says that nothing is left of it.
func (d *Driver) Stop(ctx context.Context, h loom.ResourceHandle) error {
	id, err := parseHandle(h)
	if err != nil {
		return err
	}
	_, found, err := d.owned(ctx, id, h.Key)
	if err != nil {
		return err
	}
	if !found {
		return d.api.confirmGone(ctx, id, h.Key)
	}
	grace := d.grace
	if end, ok := ctx.Deadline(); ok {
		grace = min(grace, time.Until(end)/2)
	}
	return d.api.removeConfirmed(ctx, id, h.Key, grace)
}

// removeConfirmed removes a verified instance. What Podman replies to the
// removal is only of interest if the instance is still there.
func (a *api) removeConfirmed(ctx context.Context, id identity, key loom.ResourceKey, grace time.Duration) error {
	failed := a.remove(ctx, id.path(), id.ID, grace)
	if err := a.confirmGone(ctx, id, key); err != nil {
		return errors.Join(err, failed)
	}
	return nil
}

func (a *api) confirmGone(ctx context.Context, id identity, key loom.ResourceKey) error {
	_, found, err := a.inspect(ctx, id.path(), id.ID)
	if err != nil {
		return errors.Join(errRemains, err)
	}
	if found {
		return errRemains
	}
	if id.Kind != partPod {
		return nil
	}
	left, err := a.list(ctx, labelOwner, key.OwnerDigest)
	if err != nil {
		return errors.Join(errRemains, err)
	}
	for _, o := range left {
		if o.kind == containers && o.pod == id.ID {
			return errRemains
		}
	}
	return nil
}
