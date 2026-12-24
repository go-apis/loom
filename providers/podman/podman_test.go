package podman

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom"
)

// lifecycle is held against the fake by TestResourcePodmanLifecycle and
// against a real service by TestPodmanIntegration.
var lifecycle = []struct {
	name string
	test func(*lab)
}{
	{"a new controller adopts and stops a container", func(l *lab) { testAdoption(l, "worker", 1) }},
	{"a new controller adopts and stops a pod", func(l *lab) { testAdoption(l, "pod", 4) }},
	{"an exited container is adopted and not run again", testExited},
	{"scoped listing of all states", testListing},
	{"two installations", testTwoInstallations},
	{"partial create", testPartialCreate},
	{"dropped replies", testDroppedReplies},
	{"a request takes effect late", testLateRequest},
	{"a refused start", testRefusedStart},
	{"disconnection", testDisconnection},
	{"event stream recovery", testEvents},
	{"same name, wrong owner", testWrongOwner},
	{"cleanup by ID only", testCleanupByID},
}

func TestResourcePodmanLifecycle(t *testing.T) {
	for _, c := range lifecycle {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			c.test(newLab(t, startFake(t)))
		})
	}
}

// startFake serves a fake Podman on a socket of its own.
func startFake(t *testing.T) (socket string) {
	dir, err := os.MkdirTemp("", "p")
	if err != nil {
		t.Fatal(err)
	}
	socket = filepath.Join(dir, "s")
	fake := newFakePodman()
	fake.secrets["loom-podman-test"] = true
	server := serveUnix(t, socket, fake.mux)
	t.Cleanup(func() {
		_ = server.Close()
		_ = os.RemoveAll(dir)
	})
	return socket
}

func testAdoption(l *lab, template string, creations int) {
	d, key := l.driver(), l.key()
	l.wantAbsent(d, key)
	h := l.start(d, key, template)

	adopter := l.driver() // it shares nothing with the first
	l.wantFound(adopter, h)
	l.wantAlive(adopter, h, loom.ResourceRunning, "", noCode)
	l.wantList(adopter, l.scope, h)
	l.refuseStart(adopter, key)
	if n := l.count("^POST .*/create$"); n != creations {
		l.Errorf("%d creations, want %d", n, creations)
	}
	if n := l.count("/start$"); n != 1 {
		l.Errorf("%d starts, want 1", n)
	}

	l.stop(adopter, h)
	l.stop(d, h) // it can be repeated
	l.wantAbsent(d, key)
	l.wantList(d, l.scope)
}

func testExited(l *lab) {
	d := l.driver()
	for template, want := range map[string]struct {
		reason string
		code   int
	}{
		"failing":     {loom.ResourceReasonFailed, 7},
		"failing-pod": {loom.ResourceReasonFailed, 7}, // though its sidecar runs
		"done":        {loom.ResourceReasonCompleted, 0},
		"secret":      {loom.ResourceReasonCompleted, 0}, // it checks the value
	} {
		key := l.key()
		h := l.start(d, key, template)
		l.wantAlive(d, h, loom.ResourceExited, want.reason, want.code)
		adopter := l.driver()
		l.wantFound(adopter, h)
		l.refuseStart(adopter, key)
		l.wantAlive(adopter, h, loom.ResourceExited, want.reason, want.code)
		l.stop(adopter, h)
	}
	if n := l.count("/start$"); n != 4 {
		l.Errorf("%d starts, want one of each", n)
	}

	h := l.start(d, l.key(), "worker")
	id, err := parseHandle(h)
	if err != nil {
		l.Fatal(err)
	}
	l.kill(id.ID)
	l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonKilled, 137)
}

func testListing(l *lab) {
	d := l.driver()
	running, pod, exited := l.start(d, l.key(), "worker"), l.start(d, l.key(), "pod"), l.start(d, l.key(), "failing")
	l.wantAlive(d, exited, loom.ResourceExited, loom.ResourceReasonFailed, 7)
	createdKey := l.key()
	l.plant(containers, createdKey.Name, labelsFor(createdKey, partContainer, "lost"))
	created := l.find(d, createdKey)
	held := []loom.ResourceHandle{running, pod, exited, created}

	service, driver := l.scope, l.scope
	service.Service, driver.Driver = "orders.eu", "podman2"
	inService, inDriver := l.start(d, keyIn(service), "worker"), l.start(d, keyIn(driver), "pod")
	l.plant(containers, "loom-unlabelled-"+createdKey.OwnerDigest, nil) // a name proves nothing
	l.wantList(d, l.scope, held...)
	l.wantList(d, service, inService)
	l.wantList(d, driver, inDriver)

	// A part of an inventory is an error.
	incomplete := func(what string) {
		l.Helper()
		if list, err := d.List(l.Context(), l.scope); err == nil {
			l.Errorf("%s: List = %d handles and no error", what, len(list))
		}
	}
	for _, kind := range []string{containers, pods} {
		for what, f := range map[string]faultKind{"no reply": loseReply, "half a reply": garble, "a refusal": refuse} {
			l.fault("^GET /"+kind+"/json$", f)
			incomplete(what)
		}
	}
	l.wantList(d, l.scope, held...)

	// So is one with labels that cannot be trusted, here copied to another name.
	copied := l.plant(containers, "copy-"+createdKey.OwnerDigest, labelsFor(createdKey, partContainer, "copy"))
	incomplete("copied labels")
	if _, _, err := d.Find(l.Context(), createdKey); !errors.Is(err, errForeign) {
		l.Errorf("Find with copied labels: %v", err)
	}
	l.wantList(d, service, inService) // another service is not concerned
	l.mustExist(copied, "created")
}

func testTwoInstallations(l *lab) {
	other := l.newScope() // of the same service and driver, on the same backend
	d, otherD := l.driver(), l.driver()
	var held, others []loom.ResourceHandle
	for _, template := range []string{"worker", "pod"} {
		held = append(held, l.start(d, l.key(), template))
		others = append(others, l.start(otherD, keyIn(other), template))
	}
	l.wantList(d, l.scope, held...)
	l.wantList(d, other, others...)
	for i := range held {
		stolen := held[i] // the key of one, the instance of the other
		stolen.Ref = others[i].Ref
		if err := d.Stop(l.Context(), stolen); !errors.Is(err, errForeign) {
			l.Errorf("Stop across installations: %v", err)
		}
		if _, err := d.Alive(l.Context(), stolen); !errors.Is(err, errForeign) {
			l.Errorf("Alive across installations: %v", err)
		}
		l.stop(d, held[i])
	}
	l.wantList(d, l.scope)
	l.wantList(d, other, others...)
	for _, h := range others {
		l.wantAlive(otherD, h, loom.ResourceRunning, "", noCode)
		l.stop(otherD, h)
	}
}

func testPartialCreate(l *lab) {
	d := l.driver()
	// The second container's request is lost, so the main one is never made.
	key := l.key()
	l.fault("^GET /images/", loseReply) // nothing is created before these are known
	if _, err := d.Start(l.Context(), key, specFor("pod")); !isNotStarted(err) {
		l.Errorf("Start without an image's ID: %v", err)
	}
	l.fault("^POST /containers/create$", loseRequest)
	if _, err := d.Start(l.Context(), key, specFor("pod")); err == nil || isNotStarted(err) {
		l.Fatalf("Start = %v, want an unknown outcome", err)
	}
	adopter := l.driver()
	h := l.find(adopter, key)
	l.wantList(adopter, l.scope, h)
	l.wantAlive(adopter, h, loom.ResourceExited, loom.ResourceReasonFailed, noCode)
	l.refuseStart(adopter, key) // it is not completed either
	if n := l.count("/start$"); n != 0 {
		l.Errorf("a partial pod was started %d times", n)
	}
	// While its own launch is at work, a partial pod is no failure.
	adopter.begin(key)
	if _, err := adopter.Alive(l.Context(), h); !errors.Is(err, errStarting) {
		l.Errorf("Alive during the start: %v", err)
	}
	adopter.end(key)
	l.stop(adopter, h)

	// Podman refuses the container: nothing is pending, and the pod goes.
	key = l.key()
	l.fault("^POST /containers/create$", refuse)
	if _, err := d.Start(l.Context(), key, specFor("pod")); !isNotStarted(err) {
		l.Errorf("Start = %v, want proof that nothing started", err)
	}
	l.wantAbsent(d, key)
	// If the pod cannot be removed, there is no such proof.
	l.fault("^POST /containers/create$", refuse)
	l.fault("^DELETE /pods/", refuse)
	if _, err := d.Start(l.Context(), key, specFor("pod")); err == nil || isNotStarted(err) {
		l.Errorf("Start = %v, want an unknown outcome", err)
	}
	l.stop(d, l.find(d, key))
}

func testDroppedReplies(l *lab) {
	d := l.driver()
	// Creations and starts that took effect are recognized.
	for _, template := range []string{"worker", "pod"} {
		for _, request := range []string{"^POST /[a-z]+/create$", "^POST /containers/create$", "/start$"} {
			key := l.key()
			creations, starts := l.count("/create$"), l.count("/start$")
			l.fault(request, loseReply)
			h := l.start(d, key, template)
			l.wantFound(l.driver(), h)
			l.wantAlive(d, h, loom.ResourceRunning, "", noCode)
			l.wantList(d, l.scope, h)
			want := map[string]int{"worker": 1, "pod": 4}[template]
			if n := l.count("/create$") - creations; n != want {
				l.Errorf("%s: %d creations, want %d", template, n, want)
			}
			if n := l.count("/start$") - starts; n != 1 {
				l.Errorf("%s: %d starts, want 1", template, n)
			}
			// Nor does a stop need its replies.
			if template == "pod" {
				l.fault("^POST /pods/.*/stop$", loseReply)
			}
			l.fault("^DELETE ", loseReply)
			l.stop(d, h)
		}
	}

	// A create that did not arrive: absence, and no proof of it.
	key := l.key()
	l.fault("^POST /containers/create$", loseRequest)
	if _, err := d.Start(l.Context(), key, specFor("worker")); err == nil || isNotStarted(err) {
		l.Errorf("Start = %v, want an unknown outcome", err)
	}
	l.wantAbsent(d, key)

	// A start that did not arrive: created is neither running nor dead.
	l.fault("/start$", loseRequest)
	if _, err := d.Start(l.Context(), key, specFor("worker")); err == nil || isNotStarted(err) {
		l.Errorf("Start = %v, want an unknown outcome", err)
	}
	h := l.find(l.driver(), key)
	if status, err := d.Alive(l.Context(), h); !errors.Is(err, errUnstarted) {
		l.Errorf("Alive = %v, %v", status, err)
	}
	// A stop that did not arrive is not confirmed.
	l.fault("^DELETE ", loseRequest)
	if err := d.Stop(l.Context(), h); !errors.Is(err, errRemains) {
		l.Errorf("Stop = %v, want an unconfirmed one", err)
	}
	l.fault("^DELETE ", loseReply)
	l.fault("^GET /containers/.*/json$", refuse) // the look before it
	if err := d.Stop(l.Context(), h); err == nil {
		l.Error("Stop succeeded without a verified instance")
	}
	l.stop(d, h)
}

// A request outlives the Start that made it.
func testLateRequest(l *lab) {
	d := l.driver()
	give := func(key loom.ResourceKey, request string) *fault {
		l.Helper()
		f := l.fault(request, late)
		if _, err := d.Start(l.Context(), key, specFor("worker")); err == nil || isNotStarted(err) {
			l.Fatalf("Start = %v, want an unknown outcome", err)
		}
		return f
	}
	key := l.key()
	create := give(key, "/create$")
	l.wantAbsent(d, key)
	close(create.release)
	<-create.done
	h := l.find(d, key)
	l.refuseStart(d, key)
	if _, err := d.Alive(l.Context(), h); !errors.Is(err, errUnstarted) {
		l.Errorf("Alive: %v", err)
	}
	l.stop(d, h)

	key = l.key()
	start := give(key, "/start$")
	h = l.find(d, key)
	if _, err := d.Alive(l.Context(), h); !errors.Is(err, errUnstarted) {
		l.Errorf("Alive: %v", err)
	}
	close(start.release)
	<-start.done
	l.wantAlive(d, h, loom.ResourceRunning, "", noCode)
	l.stop(d, h)

	key = l.key()
	start = give(key, "/start$")
	l.stop(d, l.find(d, key)) // it wins over the start, which has no other target
	close(start.release)
	<-start.done
	l.wantAbsent(d, key)
}

func testRefusedStart(l *lab) {
	d, key := l.driver(), l.key()
	canceled, cancel := context.WithCancel(l.Context())
	cancel()
	if _, err := d.Start(canceled, key, specFor("worker")); !isNotStarted(err) {
		l.Errorf("a canceled Start = %v", err)
	}
	for _, template := range []string{"no-image", "no-secret", "unknown"} {
		if _, err := d.Start(l.Context(), key, specFor(template)); !isNotStarted(err) {
			l.Errorf("%s: Start = %v, want proof that nothing started", template, err)
		}
	}
	if n := l.count("^POST "); n != 0 {
		l.Errorf("%d changes for templates that cannot be resolved", n)
	}
	for _, template := range []string{"broken", "broken-pod"} {
		_, err := d.Start(l.Context(), key, specFor(template))
		if !isNotStarted(err) {
			l.Errorf("%s: Start = %v, want proof that nothing started", template, err)
		}
		if err != nil && strings.Contains(err.Error(), "backend text") {
			l.Errorf("%s: the error quotes Podman: %v", template, err)
		}
		l.wantAbsent(d, key)
	}
	// The refusal itself is lost, but Podman recorded it.
	l.fault("/start$", loseReply)
	if _, err := d.Start(l.Context(), key, specFor("broken")); err == nil || isNotStarted(err) {
		l.Errorf("Start = %v, want an unknown outcome", err)
	}
	h := l.find(d, key)
	l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonFailed, noCode)
	l.stop(d, h)
	// Here a sidecar ran, and Podman does not record why the main container
	// did not.
	if _, err := d.Start(l.Context(), key, specFor("half-broken")); err == nil || isNotStarted(err) {
		l.Errorf("half-broken: Start = %v, want an unknown outcome", err)
	}
	h = l.find(d, key)
	if status, err := d.Alive(l.Context(), h); !errors.Is(err, errUnstarted) {
		l.Errorf("half-broken: Alive = %v, %v", status, err)
	}
	l.stop(d, h)
	l.stop(d, l.start(d, key, "worker")) // it is free to be tried again
}

func testDisconnection(l *lab) {
	d := l.driver()
	h := l.start(d, l.key(), "worker")
	unavailable := func(what string) {
		l.Helper()
		if _, found, err := d.Find(l.Context(), h.Key); found || err == nil {
			l.Errorf("%s: Find = %v, %v", what, found, err)
		}
		if status, err := d.Alive(l.Context(), h); err == nil {
			l.Errorf("%s: Alive = %v", what, status)
		}
		if list, err := d.List(l.Context(), l.scope); err == nil {
			l.Errorf("%s: List = %v", what, list)
		}
		if err := d.Stop(l.Context(), h); err == nil {
			l.Errorf("%s: Stop succeeded", what)
		}
		if _, err := d.Watch(l.Context(), l.scope); err == nil {
			l.Errorf("%s: Watch succeeded", what)
		}
		if _, err := d.Start(l.Context(), l.key(), specFor("worker")); !isNotStarted(err) {
			l.Errorf("%s: Start = %v, though it could ask for nothing", what, err)
		}
	}
	l.disconnect()
	unavailable("no socket")

	// Something else answers there. Its 404 is not Podman's.
	d.api.http.Transport = notFound{}
	unavailable("another service")
	d = l.driver()

	l.connect()
	l.wantAlive(d, h, loom.ResourceRunning, "", noCode)
	l.wantFound(d, h)
	l.stop(d, h)
}

func testEvents(l *lab) {
	d, other := l.driver(), l.newScope()
	ctx, cancel := context.WithCancel(l.Context())
	defer cancel()
	hints, err := d.Watch(ctx, l.scope)
	if err != nil {
		l.Fatal(err)
	}
	hinted := func(key loom.ResourceKey) {
		l.Helper()
		timeout := time.After(10 * time.Second)
		for {
			select {
			case h, open := <-hints:
				if !open {
					l.Fatal("the stream ended")
				}
				if h.Key.Scope != l.scope {
					l.Errorf("a hint of %v", h.Key.Scope)
				}
				if h.Key == key {
					return
				}
			case <-timeout:
				l.Fatal("no hint")
			}
		}
	}
	quiet := func() { // until nothing more comes
		for {
			select {
			case <-hints:
			case <-time.After(300 * time.Millisecond):
				return
			}
		}
	}
	ended := func(what string) {
		l.Helper()
		timeout := time.After(10 * time.Second)
		for {
			select {
			case _, open := <-hints:
				if !open {
					return
				}
			case <-timeout:
				l.Fatalf("%s: the channel stays open", what)
			}
		}
	}
	mainOf := func(h loom.ResourceHandle) string {
		l.Helper()
		id, _ := parseHandle(h)
		if id.Kind == partContainer {
			return id.ID
		}
		o, found, err := l.raw.inspect(l.Context(), containers, nameFor(h.Key, partMain))
		if err != nil || !found {
			l.Fatalf("the main container: %v", err)
		}
		return o.id
	}

	l.stop(d, l.start(d, keyIn(other), "worker"))
	var held []loom.ResourceHandle
	for _, template := range []string{"worker", "pod"} {
		h := l.start(d, l.key(), template)
		hinted(h.Key)
		quiet()
		l.kill(mainOf(h))
		hinted(h.Key) // of the exit
		l.stop(d, h)
		held = append(held, l.start(d, l.key(), template))
	}

	// The connection is lost, and an exit is missed. Alive still tells it.
	l.disconnect()
	ended("disconnection")
	l.kill(mainOf(held[0]))
	if _, err := d.Watch(ctx, l.scope); err == nil {
		l.Fatal("Watch without a service")
	}
	l.connect()
	if hints, err = d.Watch(ctx, l.scope); err != nil {
		l.Fatal(err)
	}
	l.wantAlive(d, held[0], loom.ResourceExited, loom.ResourceReasonKilled, 137)
	quiet()
	l.kill(mainOf(held[1]))
	hinted(held[1].Key)
	cancel()
	ended("cancellation")
}

func testWrongOwner(l *lab) {
	d := l.driver()
	for _, kind := range []string{containers, pods} {
		part := strings.TrimSuffix(kind, "s")
		key := l.key()
		change := func(f func(*loom.ResourceKey)) loom.ResourceKey {
			k := key
			f(&k)
			return k
		}
		for what, labels := range map[string]map[string]string{
			"no labels": nil,
			"another owner": labelsFor(change(func(k *loom.ResourceKey) {
				k.OwnerDigest = strings.Repeat("b", 64)
			}), part, "x"),
			"another installation": labelsFor(change(func(k *loom.ResourceKey) {
				k.Scope.InstallationID = l.newScope().InstallationID
			}), part, "x"),
			"another spec":    labelsFor(change(func(k *loom.ResourceKey) { k.SpecDigest = strings.Repeat("b", 64) }), part, "x"),
			"another part":    labelsFor(key, partMain, "x"),
			"another version": func() map[string]string { m := labelsFor(key, part, "x"); m[labelVersion] = "2"; return m }(),
		} {
			planted := l.plant(kind, key.Name, labels)
			if h, found, err := d.Find(l.Context(), key); found || !errors.Is(err, errForeign) {
				l.Errorf("%s with %s: Find = %s, %v, %v", kind, what, h.Ref, found, err)
			}
			for _, template := range []string{"worker", "pod"} {
				if _, err := d.Start(l.Context(), key, specFor(template)); !errors.Is(err, errForeign) || isNotStarted(err) {
					l.Errorf("%s with %s: Start = %v, want a conflict", kind, what, err)
				}
			}
			ref, _ := json.Marshal(planted)
			h := loom.ResourceHandle{Key: key, Ref: ref}
			if _, err := d.Alive(l.Context(), h); !errors.Is(err, errForeign) {
				l.Errorf("%s with %s: Alive: %v", kind, what, err)
			}
			if err := d.Stop(l.Context(), h); !errors.Is(err, errForeign) {
				l.Errorf("%s with %s: Stop: %v", kind, what, err)
			}
			l.mustExist(planted, "created")
			if err := l.raw.remove(l.Context(), kind, planted.ID, 0); err != nil {
				l.Fatal(err)
			}
		}
	}
	if n := l.count("^(POST|DELETE) "); n != 0 {
		l.Errorf("%d changes despite the conflicts", n)
	}

	// The name is taken between the look and the creation.
	key := l.key()
	l.fault("^POST /containers/create$", refuse)
	taken := false
	d.api.http.Transport = roundTrip{d.api.http.Transport, func(request string) {
		if strings.HasSuffix(request, "/containers/create") && !taken {
			taken = true
			l.plant(containers, key.Name, labelsFor(key, partContainer, "another launch"))
		}
	}}
	if _, err := d.Start(l.Context(), key, specFor("worker")); !errors.Is(err, errForeign) || isNotStarted(err) {
		l.Errorf("Start = %v, want a conflict", err)
	}
	if n := l.count("^(POST .*/start|DELETE )"); n != 0 {
		l.Errorf("%d changes to another launch's container", n)
	}
}

func testCleanupByID(l *lab) {
	d := l.driver()
	for _, template := range []string{"worker", "pod"} {
		key := l.key()
		h := l.start(d, key, template)
		id, err := parseHandle(h)
		if err != nil {
			l.Fatal(err)
		}
		if err := l.raw.remove(l.Context(), id.path(), id.ID, 0); err != nil {
			l.Fatal(err)
		}
		// Another instance has the same name now, and even the same labels.
		planted := l.plant(id.path(), key.Name, labelsFor(key, id.Kind, "x"))
		l.stop(d, h)
		l.mustExist(planted, "created")

		for what, ref := range map[string]string{
			"no ID":        `{"kind":"container"}`,
			"a name":       `{"kind":"container","id":"` + key.Name + `"}`,
			"a short ID":   `{"kind":"` + id.Kind + `","id":"` + planted.ID[:12] + `"}`,
			"another kind": `{"kind":"image","id":"` + planted.ID + `"}`,
			"more fields":  `{"kind":"` + id.Kind + `","id":"` + planted.ID + `","name":"x"}`,
		} {
			if err := d.Stop(l.Context(), loom.ResourceHandle{Key: key, Ref: json.RawMessage(ref)}); err == nil {
				l.Errorf("Stop with %s succeeded", what)
			}
		}
		l.mustExist(planted, "created")
		if n := l.count("^(DELETE|POST) /[a-z]+/" + planted.ID); n != 0 {
			l.Errorf("%d changes to the other instance", n)
		}
	}
}

func isNotStarted(err error) bool {
	_, ok := errors.AsType[*loom.ResourceNotStarted](err)
	return ok
}
