package podman

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/cli/resources"
	"github.com/go-apis/loom/loomtest"
)

// These tests run whole controllers on the fake service, to show what an
// operator and a look get to see of the driver.

type jobState struct{}

func (*jobState) Fold(string, any) error { return nil }

type takeJob struct{ loom.CommandBase }

func (*takeJob) LoomCommand() string { return "TakeJob" }

type jobTaken struct{}

func (*jobTaken) LoomEvent() string { return "JobTaken" }

type syncLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *syncLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// jobs is a service, in the lab's scope, with one loop that holds a pod.
type jobs struct {
	*lab
	config loom.Config
	logs   syncLog
	job    loom.CommandBase
	look   func(context.Context) error

	mu  sync.Mutex
	pod loom.ResourceRecord // as the last look was told
}

func newJobs(l *lab, driver loom.ResourceDriver) *jobs {
	l.Helper()
	j := &jobs{lab: l, job: loom.CommandBase{Namespace: "ns", AggregateID: uuid.New()}}
	j.config = loom.Config{
		SQLitePath: loomtest.SQLitePath(l), Generation: -1, Logger: slog.New(slog.NewTextHandler(&j.logs, nil)),
		ResourceDrivers: map[string]loom.ResourceDriver{"podman": driver}, ResourceInstallationID: uuid.MustParse(l.scope.InstallationID),
		ResourceStateDir: filepath.Join(l.TempDir(), "state"), ResourceRunner: true,
		Registry: &loom.Registry{
			Service: l.scope.Service,
			Events:  []*loom.EventDef{{Name: "JobTaken", SchemaVersion: 1, New: func() any { return &jobTaken{} }}},
			Aggregates: []*loom.AggregateDef{{
				Name: "Job", NewState: func() loom.AggregateState { return &jobState{} },
				Resources: []loom.ResourceDef{{Name: "pod", Driver: "podman", StartTimeout: 20 * time.Second, StopTimeout: time.Minute}},
				Look: func(ctx context.Context) ([]loom.Command, error) {
					loom.LookAgain(ctx, 100*time.Millisecond)
					pod, _ := loom.LookingAt(ctx).Resource("pod")
					j.mu.Lock()
					j.pod = pod
					look := j.look
					j.mu.Unlock()
					return nil, look(ctx)
				},
				Commands: []*loom.CommandDef{{
					Name: "TakeJob", New: func() loom.Command { return &takeJob{} }, Emits: []string{"JobTaken"},
					Handle: func(context.Context, loom.AggregateState, loom.Command) ([]any, error) {
						return []any{&jobTaken{}}, nil
					},
				}},
			}},
		},
	}
	j.says(func(ctx context.Context) error { return loom.Hold(ctx, "pod", Spec{Template: "worker"}) })
	c := j.client()
	if err := c.Migrate(l.Context()); err != nil {
		l.Fatal(err)
	}
	auth := loom.ResourceAuthority{InstallationID: j.config.ResourceInstallationID, Actor: "operator", Reason: "test", Evidence: "record-1"}
	b, err := c.BindResources(l.Context(), auth)
	if err == nil {
		auth.Incarnation = b.Incarnation
		_, err = c.TrustResources(l.Context(), auth)
	}
	if err != nil {
		l.Fatal(err)
	}
	return j
}

func (j *jobs) says(look func(context.Context) error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.look = look
}

func (j *jobs) client() *loom.Client {
	j.Helper()
	c, err := loom.New(j.config)
	if err != nil {
		j.Fatal(err)
	}
	return c
}

// start runs a new controller, once the last one has let go of the lock.
func (j *jobs) start() (c *loom.Client, stop context.CancelFunc) {
	j.Helper()
	ctx, stop := context.WithCancel(j.Context())
	j.Cleanup(stop)
	c = j.client()
	var err error
	j.until("a controller to start", func() bool {
		err = c.Start(ctx, 200*time.Millisecond)
		return err == nil || !strings.Contains(err.Error(), "lock")
	})
	if err != nil {
		j.Fatal(err)
	}
	return c, stop
}

// until allows for work that is tried again only after LoopEvery, a minute.
func (j *jobs) until(what string, ok func() bool) {
	j.Helper()
	for deadline := time.Now().Add(2 * loom.LoopEvery); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			j.Fatalf("timed out waiting for %s; pod %+v\n%s", what, j.told(), &j.logs)
		}
	}
}

// refused waits for the sweep's warning, and answers it.
func (j *jobs) refused() (warning string) {
	j.Helper()
	j.until("the sweep's warning", func() bool {
		for line := range strings.Lines(j.logs.String()) {
			if strings.Contains(line, `msg="resource sweep refused`) {
				warning = line
			}
		}
		return warning != ""
	})
	return warning
}

func (j *jobs) told() loom.ResourceRecord {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.pod
}

func (j *jobs) becomes(attempt int, status string) loom.ResourceRecord {
	j.Helper()
	j.until(fmt.Sprintf("attempt %d to be %s", attempt, status), func() bool {
		p := j.told()
		return p.Attempt == attempt && p.Status == status
	})
	return j.told()
}

// An inventory that is refused because of an object says which, by the ID and
// kind that Podman gave it and by nothing that anybody chose.
func TestARefusedInventoryNamesTheObject(t *testing.T) {
	const secret = "SENTINEL"
	change := func(labels map[string]string, label, value string) map[string]string {
		if labels[label] = value; value == "" {
			delete(labels, label)
		}
		labels["note"] = secret + "-label"
		return labels
	}
	// Each case plants what makes the driver refuse, and answers what has to
	// be named and what must not be, though it is there.
	for name, plant := range map[string]func(*lab) (named, others []identity){
		"a missing label": func(l *lab) ([]identity, []identity) {
			key := l.key()
			return []identity{l.plant(containers, key.Name, change(labelsFor(key, partContainer, "x"), labelOwner, ""))}, nil
		},
		"no service": func(l *lab) ([]identity, []identity) {
			return []identity{l.plant(containers, secret+"-name", change(map[string]string{labelInstallation: l.scope.InstallationID}, labelName, secret))}, nil
		},
		"a malformed label": func(l *lab) ([]identity, []identity) {
			key := l.key()
			return []identity{l.plant(containers, key.Name, change(labelsFor(key, partContainer, "x"), labelSpec, secret+"-digest"))}, nil
		},
		"a malformed pod": func(l *lab) ([]identity, []identity) {
			key := l.key()
			return []identity{l.plant(pods, key.Name, change(labelsFor(key, partPod, "x"), labelVersion, secret))}, nil
		},
		"a copy": func(l *lab) ([]identity, []identity) {
			key := l.key()
			original := l.plant(containers, key.Name, labelsFor(key, partContainer, "x"))
			return []identity{l.plant(containers, secret+"-copy", labelsFor(key, partContainer, "x"))}, []identity{original}
		},
		"two of one identity": func(l *lab) ([]identity, []identity) {
			key := l.key() // a container and a pod may bear the same name
			return []identity{l.plant(pods, key.Name, labelsFor(key, partPod, "x")), l.plant(containers, key.Name, labelsFor(key, partContainer, "x"))}, nil
		},
		"a part in somebody's pod": func(l *lab) ([]identity, []identity) {
			key := l.key()
			pod := l.plant(pods, secret+"-pod", nil)
			spec := Container{Image: testImage, Entrypoint: []string{"/helper"}, Command: []string{"wait"}}.specFor(key, partMain, "x")
			spec.Pod = pod.ID
			id, err := l.raw.create(l.Context(), containers, spec)
			if err != nil {
				l.Fatal(err)
			}
			return []identity{pod, {Kind: partContainer, ID: id}}, nil
		},
		"nothing to name": func(l *lab) ([]identity, []identity) {
			l.fault("^GET /containers/json$", refuse) // of the operator
			l.fault("^GET /containers/json$", refuse) // of the sweep
			return nil, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newLab(t, startFake(t))
			j := newJobs(l, l.driver())
			named, others := plant(l)
			check := func(where, text string) {
				t.Helper()
				for _, id := range named {
					if !strings.Contains(text, id.Kind+" "+id.ID) {
						t.Errorf("%s does not name %s %s: %s", where, id.Kind, id.ID, text)
					}
				}
				for _, id := range others {
					if strings.Contains(text, id.ID) {
						t.Errorf("%s names the original: %s", where, text)
					}
				}
				if n := len(objectIDs(text)); n != len(named) {
					t.Errorf("%s names %d objects, want %d: %s", where, n, len(named), text)
				}
				for _, private := range []string{secret, testImage, labelPrefix, "loom-worker-", "/helper"} {
					if strings.Contains(text, private) {
						t.Errorf("%s shows %q: %s", where, private, text)
					}
				}
			}

			var out bytes.Buffer
			err := resources.Run(t.Context(), j.client(), []string{"reconcile"}, &out)
			if err == nil || loom.ResourceRefusal(errors.Unwrap(err)) != "refused_inventory" {
				t.Fatalf("reconcile: %v\n%s", err, &out)
			}
			// Beside the refusal it prints the binding, and nothing else.
			var shown map[string]any
			if err := json.Unmarshal(out.Bytes(), &shown); err != nil {
				t.Fatalf("%v\n%s", err, &out)
			}
			if _, err := uuid.Parse(fmt.Sprint(shown["incarnation"])); err != nil || len(shown) != 4 ||
				shown["outcome"] != "refused_inventory" || shown["bound"] != true || shown["trusted"] != true {
				t.Errorf("reconcile printed %s", &out)
			}
			check("reconcile", err.Error())

			j.start()
			warning := j.refused()
			if !strings.Contains(warning, "level=WARN") || !strings.Contains(warning, "decision=refused_inventory") {
				t.Errorf("warned %s", warning)
			}
			check("the sweep", warning)
		})
	}

	// podman container clone puts the copy of a pod's container into the same
	// pod, with all its labels and "-clone" added to its name. The guide's
	// "Refused sweep" has it removed, and nothing else.
	t.Run("a clone inside a held pod", func(t *testing.T) {
		t.Parallel()
		l := newLab(t, startFake(t))
		driver := l.driver()
		j := newJobs(l, driver)
		j.says(func(ctx context.Context) error { return loom.Hold(ctx, "pod", Spec{Template: "pod"}) })
		first, stop := j.start()
		if err := first.Dispatch(t.Context(), &takeJob{j.job}); err != nil {
			t.Fatal(err)
		}
		held := j.becomes(1, loom.ResourceRunning)

		handles, err := driver.List(t.Context(), l.scope)
		if err != nil || len(handles) != 1 || handles[0].Key.Name != held.Outside {
			t.Fatalf("List = %v, %v", handles, err)
		}
		pod := handles[0]
		id, err := parseHandle(pod)
		if err != nil {
			t.Fatal(err)
		}
		main, found, err := l.raw.inspect(t.Context(), containers, nameFor(pod.Key, partMain))
		if err != nil || !found {
			t.Fatalf("the main container: %v, %v", found, err)
		}
		// lives holds before, during and after: the same pod with the same
		// main container is there, and runs.
		lives := func(when string) {
			t.Helper()
			if status, err := driver.Alive(t.Context(), pod); err != nil || status.State != loom.ResourceRunning {
				t.Errorf("%s: Alive = %+v, %v", when, status, err)
			}
			l.mustExist(id, "")
			l.mustExist(main.identity(), "running")
			if now, found, err := l.raw.inspect(t.Context(), containers, main.name); err != nil || !found || now.id != main.id || now.pod != id.ID {
				t.Errorf("%s: the main container is %+v, %v, %v", when, now, found, err)
			}
			if now := j.told(); now.Attempt != 1 || now.Status != loom.ResourceRunning {
				t.Errorf("%s: told %+v", when, now)
			}
		}
		reconcile := func() (string, error) {
			var out bytes.Buffer
			err := resources.Run(t.Context(), j.client(), []string{"reconcile"}, &out)
			return out.String(), err
		}
		lives("before")

		spec := Container{Image: testImage, Entrypoint: []string{"/helper"}, Command: []string{"wait"}}.specFor(pod.Key, partMain, "x")
		spec.Name, spec.Labels, spec.Pod = main.name+"-clone", main.labels, main.pod
		clone, err := l.raw.create(t.Context(), containers, spec)
		if err == nil {
			err = l.raw.start(t.Context(), containers, clone)
		}
		if err != nil {
			t.Fatal(err)
		}
		names := func(where, text string) {
			t.Helper()
			if ids := objectIDs(text); !slices.Equal(ids, []string{clone}) || !strings.Contains(text, partContainer+" "+clone) {
				t.Errorf("%s names %v, want only container %s: %s", where, ids, clone, text)
			}
		}
		_, err = driver.List(t.Context(), l.scope)
		if refused, ok := errors.AsType[*loom.ResourceInventoryRefused](err); !ok || !slices.Equal(refused.Objects, []loom.ResourceObject{{Kind: partContainer, ID: clone}}) {
			t.Errorf("List: %v", err)
		}
		if _, err := reconcile(); err == nil || loom.ResourceRefusal(errors.Unwrap(err)) != "refused_inventory" {
			t.Errorf("reconcile: %v", err)
		} else {
			names("reconcile", err.Error())
		}
		stop() // a new controller sweeps at once
		_, stop = j.start()
		names("the sweep", j.refused())
		lives("beside the clone")
		// It is found by its ID. A lookup by its key, which only an unsettled
		// start needs, is refused until the copy is gone.
		if _, found, err := driver.Find(t.Context(), pod.Key); found || !errors.Is(err, errForeign) {
			t.Errorf("Find beside the clone = %v, %v", found, err)
		}

		// As the guide says: that container, by its ID.
		if err := l.raw.remove(t.Context(), containers, clone, 0); err != nil {
			t.Fatal(err)
		}
		l.wantList(driver, l.scope, pod)
		l.wantFound(driver, pod)
		if out, err := reconcile(); err != nil || !strings.Contains(out, `"listed": 1`) || !strings.Contains(out, `"matched": 1`) {
			t.Errorf("reconcile: %v\n%s", err, out)
		}
		complete := func() int { return strings.Count(j.logs.String(), `msg="resource sweep complete`) }
		before := complete()
		stop()
		j.start()
		j.until("a complete sweep", func() bool { return complete() > before })
		lives("without the clone")
		if n := l.count("^(DELETE|POST /pods/[0-9a-f]+/stop)"); n != 0 {
			t.Errorf("Loom removed or stopped something, %d times", n)
		}
	})

	t.Run("only a checked ID leaves the driver", func(t *testing.T) {
		for _, id := range []string{"", secret, strings.Repeat("a", 63), strings.Repeat("A", 64), strings.Repeat("a", 64) + "\n"} {
			if err := inDoubt(errForeign, object{kind: containers, id: id, name: secret}); err != errForeign {
				t.Errorf("%q: %v", id, err)
			}
		}
		err := inDoubt(errForeign, object{kind: pods, id: strings.Repeat("a", 64), name: secret})
		if _, ok := errors.AsType[*loom.ResourceInventoryRefused](err); !ok || !errors.Is(err, errForeign) || strings.Contains(err.Error(), secret) {
			t.Error(err)
		}
	})
}

func objectIDs(text string) (ids []string) {
	for _, word := range strings.FieldsFunc(text, func(r rune) bool { return !strings.ContainsRune("0123456789abcdefghijklmnopqrstuvwxyz", r) }) {
		if objectID.MatchString(word) && !slices.Contains(ids, word) {
			ids = append(ids, word)
		}
	}
	return ids
}

// killedStart is a driver whose controller is killed during its first Start,
// once the container is created or, with started, once it runs as well.
type killedStart struct {
	*Driver
	started bool
	reached chan loom.ResourceKey
	mu      sync.Mutex
	blind   bool // Alive fails
}

func (d *killedStart) Start(ctx context.Context, key loom.ResourceKey, raw json.RawMessage) (loom.ResourceHandle, error) {
	if d.reached == nil {
		return d.Driver.Start(ctx, key, raw)
	}
	reached := d.reached
	d.reached = nil
	t, err := d.template(raw)
	if err != nil {
		return loom.ResourceHandle{}, err
	}
	images, err := t.resolve(ctx, d.api)
	if err != nil {
		return loom.ResourceHandle{}, err
	}
	top, err := launch{api: d.api, key: key, id: uuid.NewString()}.create(ctx, t, images)
	if err == nil && d.started {
		err = d.api.start(ctx, top.kind, top.id)
	}
	if err != nil {
		return loom.ResourceHandle{}, err
	}
	reached <- key
	<-ctx.Done()
	return loom.ResourceHandle{}, ctx.Err()
}

func (d *killedStart) Alive(ctx context.Context, h loom.ResourceHandle) (loom.ResourceStatus, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.blind {
		return loom.ResourceStatus{}, errState
	}
	return d.Driver.Alive(ctx, h)
}

// A container that was created and never started stays unknown until its loop
// releases it. The release removes it by its ID, and nothing ever starts it.
// The guide's "A complete look" relies on the records seen here.
func TestACreatedContainerIsReleasedByID(t *testing.T) {
	unproven := func(t *testing.T, pod loom.ResourceRecord) {
		t.Helper()
		if pod.Error != loom.ResourceDriverError || pod.StartedAt != nil || pod.Last != nil {
			t.Fatalf("told %+v", pod)
		}
	}
	t.Run("created", func(t *testing.T) {
		t.Parallel()
		l := newLab(t, startFake(t))
		reached := make(chan loom.ResourceKey, 1)
		j := newJobs(l, &killedStart{Driver: l.driver(), reached: reached})
		first, kill := j.start()
		if err := first.Dispatch(t.Context(), &takeJob{j.job}); err != nil {
			t.Fatal(err)
		}
		key := <-reached
		kill()
		j.start()
		unproven(t, j.becomes(1, loom.ResourceUnknown))
		id, err := parseHandle(l.find(l.driver(), key))
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * loom.LoopSoon) // probes go on, and settle nothing
		unproven(t, j.becomes(1, loom.ResourceUnknown))
		l.mustExist(id, "created")

		j.says(func(ctx context.Context) error {
			switch pod, _ := loom.LookingAt(ctx).Resource("pod"); {
			case pod.Attempt == 1 && pod.Status == loom.ResourceReleased:
				return loom.Restart(ctx, "pod", Spec{Template: "worker"})
			case pod.Attempt == 1:
				return loom.Release(ctx, "pod")
			}
			return nil
		})
		second := j.becomes(2, loom.ResourceRunning)
		if _, found, err := l.raw.inspect(t.Context(), containers, id.ID); found || err != nil {
			t.Fatalf("the container is there: %v, %v", found, err)
		}
		if n := l.count("^DELETE /containers/" + id.ID + "$"); n != 1 {
			t.Errorf("%d removals by ID", n)
		}
		if n, all := l.count("^POST /containers/"+id.ID+"/"), l.count("/start$"); n != 0 || all != 1 {
			t.Errorf("%d requests to the container that was never started, and %d starts", n, all)
		}

		// One that has run says so, also when it cannot be reached.
		l.disconnect()
		if pod := j.becomes(2, loom.ResourceUnknown); pod.StartedAt == nil || !pod.StartedAt.Equal(*second.StartedAt) || pod.Error != loom.ResourceDriverError {
			t.Errorf("told %+v", pod)
		}
		l.connect()
		j.becomes(2, loom.ResourceRunning)
	})

	// The record of one that runs, and was never seen to, is the same.
	t.Run("started and never seen to run", func(t *testing.T) {
		t.Parallel()
		l := newLab(t, startFake(t))
		reached := make(chan loom.ResourceKey, 1)
		driver := &killedStart{Driver: l.driver(), reached: reached, started: true, blind: true}
		j := newJobs(l, driver)
		first, kill := j.start()
		if err := first.Dispatch(t.Context(), &takeJob{j.job}); err != nil {
			t.Fatal(err)
		}
		key := <-reached
		kill()
		j.start()
		unproven(t, j.becomes(1, loom.ResourceUnknown))
		id, err := parseHandle(l.find(l.driver(), key))
		if err != nil {
			t.Fatal(err)
		}
		l.mustExist(id, "running")
	})
}
