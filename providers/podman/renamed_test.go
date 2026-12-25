package podman

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"testing"

	"github.com/go-apis/loom"
)

// member is a container of a pod by its present name.
func (l *lab) member(name string) object {
	l.Helper()
	o, found, err := l.raw.inspect(l.Context(), containers, name)
	if err != nil || !found {
		l.Fatalf("container %s: %v, %v", name, found, err)
	}
	return o
}

// rename does what "podman rename" does: the ID and the labels stay.
func (l *lab) rename(id, name string) {
	l.Helper()
	if err := l.raw.call(l.Context(), "rename", http.MethodPost, "/containers/"+id+"/rename", url.Values{"name": {name}}, nil, nil); err != nil {
		l.Fatal(err)
	}
}

// add puts a container into a pod by hand.
func (l *lab) add(h loom.ResourceHandle, name string, labels map[string]string) string {
	l.Helper()
	pod, err := parseHandle(h)
	if err != nil {
		l.Fatal(err)
	}
	id, err := l.raw.create(l.Context(), containers, containerSpec{
		Name: name, Pod: pod.ID, Labels: labels, Image: testImage, Entrypoint: []string{"/helper"}, Command: []string{"wait"}, RestartPolicy: "no",
	})
	if err != nil {
		l.Fatal(err)
	}
	return id
}

// partial leaves a pod with one sidecar and no main container, as a
// controller does that ends between the two.
func (l *lab) partial(d *Driver) loom.ResourceHandle {
	l.Helper()
	key := l.key()
	images, err := d.templates["half-broken"].resolve(l.Context(), d.api)
	if err != nil {
		l.Fatal(err)
	}
	launch := launch{api: d.api, key: key, id: "lost"}
	pod, err := launch.make(l.Context(), pods, partPod, podSpec{Name: key.Name, Labels: labelsFor(key, partPod, "lost"), Hostname: "partial", RestartPolicy: "no"})
	if err != nil {
		l.Fatal(err)
	}
	spec := d.templates["half-broken"].sidecars[0].specFor(key, partSidecar+"0", "lost")
	spec.Image, spec.Pod = images[1], pod.id
	if _, err := launch.make(l.Context(), containers, partSidecar+"0", spec); err != nil {
		l.Fatal(err)
	}
	return l.find(d, key)
}

// wantForeign: Alive, Find and List all refuse to say how the resource
// stands. List names the object, if it was given one.
func (l *lab) wantForeign(d *Driver, h loom.ResourceHandle, named string) {
	l.Helper()
	if status, err := d.Alive(l.Context(), h); !errors.Is(err, errForeign) || status != (loom.ResourceStatus{}) {
		l.Errorf("Alive = %+v, %v; want errForeign", status, err)
	}
	if _, found, err := d.Find(l.Context(), h.Key); found || !errors.Is(err, errForeign) {
		l.Errorf("Find = %v, %v; want errForeign", found, err)
	}
	_, err := d.List(l.Context(), l.scope)
	if refused, ok := errors.AsType[*loom.ResourceInventoryRefused](err); !errors.Is(err, errForeign) || !ok ||
		!slices.Equal(refused.Objects, []loom.ResourceObject{{Kind: partContainer, ID: named}}) {
		l.Errorf("List: %v; want errForeign and container %s", err, named)
	}
}

// wantReleased stops a pod, and checks that none of its containers is left.
func (l *lab) wantReleased(d *Driver, h loom.ResourceHandle) {
	l.Helper()
	pod, err := parseHandle(h)
	if err != nil {
		l.Fatal(err)
	}
	o, found, err := l.raw.inspect(l.Context(), pods, pod.ID)
	if err != nil || !found {
		l.Fatalf("the pod: %v, %v", found, err)
	}
	l.stop(d, h)
	for _, p := range o.parts {
		if _, found, err := l.raw.inspect(l.Context(), containers, p.Id); found || err != nil {
			l.Errorf("%s is left of the pod: %v, %v", p.Name, found, err)
		}
	}
	l.wantAbsent(d, h.Key)
	l.wantList(d, l.scope)
}

// A name can be changed, so a pod without a container of the main one's name
// is no proof that the job has ended or never ran.
func TestARenamedMainContainerIsNotAnEnd(t *testing.T) {
	for name, test := range map[string]func(*lab, *Driver){
		"renamed while it runs": func(l *lab, d *Driver) {
			h := l.start(d, l.key(), "pod")
			main := l.member(nameFor(h.Key, partMain))
			l.rename(main.id, "mine")
			l.wantForeign(d, h, main.id)
			l.mustExist(main.identity(), "running")
			l.rename(main.id, main.name) // which repairs it
			l.wantAlive(d, h, loom.ResourceRunning, "", noCode)
			l.wantFound(d, h)
			l.wantList(d, l.scope, h)
			l.rename(main.id, "mine")
			l.wantReleased(d, h) // by the pod's ID, so the name does not matter
		},
		"renamed after it exited": func(l *lab, d *Driver) {
			h := l.start(d, l.key(), "failing-pod")
			main := l.member(nameFor(h.Key, partMain))
			l.rename(main.id, "mine")
			l.wantForeign(d, h, main.id)
			l.wantReleased(d, h)
		},
		"renamed, and its name taken": func(l *lab, d *Driver) {
			h := l.start(d, l.key(), "pod")
			main := l.member(nameFor(h.Key, partMain))
			l.rename(main.id, "mine")
			l.add(h, main.name, nil)
			l.wantForeign(d, h, main.id)
			l.wantReleased(d, h)
		},
		"labels that name no part": func(l *lab, d *Driver) {
			h := l.partial(d)
			labels := labelsFor(h.Key, partMain, "x")
			delete(labels, labelPart)
			l.wantForeign(d, h, l.add(h, "mine", labels))
			l.wantReleased(d, h)
		},
		"a member that cannot be read": func(l *lab, d *Driver) {
			h := l.partial(d)
			sidecar := l.member(nameFor(h.Key, partSidecar+"0"))
			for _, how := range []faultKind{refuse, loseReply, garble} {
				l.fault("^GET /containers/"+sidecar.id+"/json$", how)
				if status, err := d.Alive(l.Context(), h); !errors.Is(err, errForeign) {
					l.Errorf("Alive = %+v, %v; want errForeign", status, err)
				}
			}
			l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonFailed, noCode) // once it can be
			l.wantReleased(d, h)
		},
		"a partial pod": func(l *lab, d *Driver) {
			h := l.partial(d)
			l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonFailed, noCode)
			l.wantFound(d, h)
			l.wantList(d, l.scope, h)
			l.add(h, "somebody's", nil) // it does not claim to be ours
			l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonFailed, noCode)
			l.wantFound(d, h)
			l.wantList(d, l.scope, h)
			l.wantReleased(d, h)
		},
		"removed after it started": func(l *lab, d *Driver) {
			h := l.start(d, l.key(), "pod")
			main := l.member(nameFor(h.Key, partMain))
			if err := l.raw.remove(l.Context(), containers, main.id, 0); err != nil {
				l.Fatal(err)
			}
			// It has ended, and nobody can say how.
			l.wantAlive(d, h, loom.ResourceExited, "", noCode)
			l.wantFound(d, h)
			l.wantList(d, l.scope, h)
			for _, p := range []string{partSidecar + "0", partSidecar + "1"} {
				if err := l.raw.remove(l.Context(), containers, l.member(nameFor(h.Key, p)).id, 0); err != nil {
					l.Fatal(err)
				}
			}
			l.wantAlive(d, h, loom.ResourceExited, "", noCode) // Podman's own container ran, too
			l.wantReleased(d, h)
		},
		"a release that is not confirmed": func(l *lab, d *Driver) {
			h := l.start(d, l.key(), "pod")
			main := l.member(nameFor(h.Key, partMain))
			l.rename(main.id, "mine")
			l.fault("^DELETE /pods/", refuse)
			if err := d.Stop(l.Context(), h); !errors.Is(err, errRemains) {
				l.Errorf("Stop = %v, want errRemains", err)
			}
			l.wantReleased(d, h)
		},
		"a renamed single container": func(l *lab, d *Driver) {
			h := l.start(d, l.key(), "worker")
			id, err := parseHandle(h)
			if err != nil {
				l.Fatal(err)
			}
			l.rename(id.ID, "mine")
			l.wantForeign(d, h, id.ID)
			if err := d.Stop(l.Context(), h); !errors.Is(err, errForeign) {
				l.Errorf("Stop = %v, want errForeign", err)
			}
			l.mustExist(id, "running")
			l.rename(id.ID, h.Key.Name)
			l.stop(d, h)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newLab(t, startFake(t))
			test(l, l.driver())
		})
	}

	// What it is for: a loop that replaces a pod that ended keeps this one.
	t.Run("the loop keeps the pod", func(t *testing.T) {
		t.Parallel()
		l := newLab(t, startFake(t))
		j := newJobs(l, l.driver())
		j.says(func(ctx context.Context) error {
			if pod, _ := loom.LookingAt(ctx).Resource("pod"); pod.Status == loom.ResourceExited {
				return loom.Restart(ctx, "pod", Spec{Template: "pod"})
			}
			return loom.Hold(ctx, "pod", Spec{Template: "pod"})
		})
		c, _ := j.start()
		if err := c.Dispatch(t.Context(), &takeJob{j.job}); err != nil {
			t.Fatal(err)
		}
		held := j.becomes(1, loom.ResourceRunning)
		main := l.member(held.Outside + "-" + partMain)
		l.rename(main.id, "mine")
		if pod := j.becomes(1, loom.ResourceUnknown); pod.Error != loom.ResourceDriverError {
			t.Errorf("told %+v", pod)
		}
		l.mustExist(main.identity(), "running")
		if n := l.count("^(DELETE|POST /pods/[0-9a-f]+/stop)"); n != 0 {
			t.Errorf("%d removals or stops", n)
		}
		j.says(func(ctx context.Context) error { return loom.Release(ctx, "pod") })
		j.becomes(1, loom.ResourceReleased)
		for _, id := range []identity{main.identity(), {Kind: partPod, ID: main.pod}} {
			if _, found, err := l.raw.inspect(t.Context(), id.path(), id.ID); found || err != nil {
				t.Errorf("the %s after the release: %v, %v", id.Kind, found, err)
			}
		}
	})
}
