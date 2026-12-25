package podman

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/go-apis/loom"
	"github.com/google/uuid"
)

// notStarted marks err as proof that nothing was started or can still be.
func notStarted(err error) error { return errors.Join(err, &loom.ResourceNotStarted{}) }

// Start creates and starts the resource, unless anything of it exists.
func (d *Driver) Start(ctx context.Context, key loom.ResourceKey, raw json.RawMessage) (loom.ResourceHandle, error) {
	var none loom.ResourceHandle
	if err := validKey(key); err != nil {
		return none, notStarted(err)
	}
	t, err := d.template(raw)
	if err != nil {
		return none, notStarted(err)
	}
	if !d.begin(key) {
		return none, errStarting
	}
	defer d.end(key)
	images, err := t.resolve(ctx, d.api)
	if err != nil {
		return none, notStarted(err)
	}
	switch _, found, err := d.locate(ctx, key); {
	case found:
		return none, errExists
	case errors.Is(err, errForeign) || errors.Is(err, errAmbiguous):
		return none, err // a conflict needs an operator, not another try
	case err != nil:
		return none, notStarted(err)
	}

	l := launch{api: d.api, key: key, id: uuid.NewString()}
	top, err := l.create(ctx, t, images)
	if top.id == "" {
		if refused(err) {
			return none, notStarted(err)
		}
		return none, err
	}
	if err == nil {
		err = d.api.start(ctx, top.kind, top.id)
	}
	h, invalid := handle(top, key)
	switch {
	case invalid != nil:
		return none, invalid
	case err == nil:
		return h, nil
	case refused(err):
		// Podman answered, so no request is pending. If nothing ran, what was
		// created is taken back.
		if kept := l.discard(ctx, top.identity()); kept != nil {
			return none, errors.Join(err, kept)
		}
		return none, notStarted(err)
	}
	// The last reply is lost. If it was the start's, see whether that took
	// effect.
	if status, unknown := d.status(ctx, top.identity(), key); unknown == nil && status.State == loom.ResourceRunning {
		return h, nil
	}
	return none, err
}

func (d *Driver) begin(key loom.ResourceKey) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.starting[key.OwnerDigest] {
		return false
	}
	d.starting[key.OwnerDigest] = true
	return true
}

func (d *Driver) end(key loom.ResourceKey) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.starting, key.OwnerDigest)
}

func (d *Driver) isStarting(key loom.ResourceKey) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.starting[key.OwnerDigest]
}

// launch is the work of one call of Start.
type launch struct {
	api *api
	key loom.ResourceKey
	id  string
}

// create makes everything a template needs, and starts nothing. A pod's main
// container is made last, so a pod that has it is complete. If top has an ID
// it exists, even if err says that the rest does not.
func (l launch) create(ctx context.Context, t template, images []string) (top object, err error) {
	if !t.pod {
		spec := t.main.specFor(l.key, partContainer, l.id)
		spec.Image, spec.Network = images[0], network(t.noNetwork)
		return l.make(ctx, containers, partContainer, spec)
	}
	top, err = l.make(ctx, pods, partPod, podSpec{
		Name: l.key.Name, Labels: labelsFor(l.key, partPod, l.id), RestartPolicy: "no", Network: network(t.noNetwork),
		Hostname: "loom-" + l.key.OwnerDigest[:12], // by default the pod's name, which is too long
	})
	if err != nil {
		return object{}, err
	}
	all := t.containers()
	for i := len(all) - 1; i >= 0; i-- {
		part := partMain
		if i > 0 {
			part = partSidecar + strconv.Itoa(i-1)
		}
		spec := all[i].specFor(l.key, part, l.id)
		spec.Image, spec.Pod = images[i], top.id
		c, err := l.make(ctx, containers, part, spec)
		if err != nil {
			return top, err
		}
		if c.pod != top.id {
			return top, errForeign
		}
	}
	return top, nil
}

// make creates one object and verifies it by inspection. If the reply is
// lost it looks under the name, where this launch's label tells its own
// object from another's. The error is a refusal only if nothing was created.
func (l launch) make(ctx context.Context, kind, part string, spec any) (object, error) {
	ref, failed := l.api.create(ctx, kind, spec)
	if failed != nil {
		ref = nameFor(l.key, part)
	}
	o, found, err := l.api.inspect(ctx, kind, ref)
	switch {
	case err == nil && found && o.labels[labelLaunch] == l.id && verify(o, l.key, part) == nil:
		return o, nil
	case err == nil && found:
		return object{}, errForeign
	case err == nil && refused(failed):
		return object{}, failed
	}
	return object{}, fmt.Errorf("%w: %v", errUncertain, errors.Join(failed, err)) // hides a refusal
}

// discard removes what this launch created and Podman refused to complete or
// start. It fails if any container of it ran, or if that is not known.
func (l launch) discard(ctx context.Context, id identity) error {
	o, found, err := l.api.inspect(ctx, id.path(), id.ID)
	if err != nil || !found {
		return errors.Join(errRemains, err)
	}
	created := []object{o}
	for _, p := range o.parts {
		c, found, err := l.api.inspect(ctx, containers, p.Id)
		if err != nil || !found {
			return errors.Join(errRemains, err)
		}
		if !c.infra {
			created = append(created, c)
		}
	}
	for _, o := range created {
		if !o.state.StartedAt.IsZero() || o.labels[labelLaunch] != l.id {
			return errRemains
		}
	}
	return l.api.removeConfirmed(ctx, id, l.key, 0)
}
