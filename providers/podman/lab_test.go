package podman

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom"
	"github.com/google/uuid"
)

const testImage = "localhost/loom-podman-test:1"

// lab is one test's view of a Podman service: installations of its own, and a
// proxy in front of the service that loses requests and replies.
type lab struct {
	*testing.T
	backend string // the service's socket
	raw     *api   // the service itself, without the proxy
	socket  string // the proxy's
	proxy   *http.Server
	scope   loom.ResourceScope

	mu       sync.Mutex
	faults   []*fault
	requests []string // that reached the proxy, as "METHOD /path"
	mine     []identity
	scopes   []loom.ResourceScope
}

// fault applies once, to the first request that matches.
type fault struct {
	match   string // a regular expression for "METHOD /path"
	what    faultKind
	release chan struct{} // lets a late request go on
	done    chan struct{} // closed once it did
}

type faultKind int

const (
	loseRequest faultKind = iota // it never arrives
	loseReply                    // it takes effect
	late                         // it arrives after release, when nobody waits for it
	refuse                       // the service answers 500 and does nothing
	garble                       // half the reply arrives
)

func newLab(t *testing.T, backend string) *lab {
	// The test's own directory has too long a name for a socket.
	dir, err := os.MkdirTemp("", "p")
	if err != nil {
		t.Fatal(err)
	}
	l := &lab{T: t, backend: backend, raw: newAPI(backend), socket: filepath.Join(dir, "s")}
	l.scope = l.newScope()
	l.connect()
	t.Cleanup(func() {
		l.disconnect()
		l.checkRequests()
		l.cleanup()
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	return l
}

func serveUnix(t *testing.T, socket string, h http.Handler) *http.Server {
	t.Helper()
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: h, ErrorLog: log.New(io.Discard, "", 0)}
	go server.Serve(listener)
	return server
}

func (l *lab) newScope() loom.ResourceScope {
	s := loom.ResourceScope{InstallationID: uuid.NewString(), Service: "orders", Driver: "podman"}
	l.scopes = append(l.scopes, s)
	return s
}

func (l *lab) connect() {
	l.Helper()
	forward := &httputil.ReverseProxy{
		Rewrite:       func(r *httputil.ProxyRequest) { r.Out.URL.Scheme, r.Out.URL.Host = "http", "podman" },
		Transport:     l.raw.http.Transport,
		FlushInterval: -1,
		ErrorLog:      log.New(io.Discard, "", 0),
	}
	l.proxy = serveUnix(l.T, l.socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := r.Method + " " + strings.TrimPrefix(r.URL.Path, "/v4.0.0/libpod")
		f := l.meet(request)
		if f == nil {
			forward.ServeHTTP(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		r = r.Clone(context.WithoutCancel(r.Context()))
		r.Body = io.NopCloser(bytes.NewReader(body))
		got := httptest.NewRecorder()
		switch f.what {
		case refuse:
			reply(w, 500, map[string]any{"cause": "refused by the test", "response": 500})
			return
		case late:
			go func() {
				defer close(f.done)
				<-f.release
				forward.ServeHTTP(got, r)
			}()
		case loseReply:
			forward.ServeHTTP(got, r)
		case garble:
			forward.ServeHTTP(got, r)
			w.Header().Set("Content-Length", got.Header().Get("Content-Length"))
			_, _ = w.Write(got.Body.Bytes()[:got.Body.Len()/2])
		}
		panic(http.ErrAbortHandler) // closes the connection
	}))
}

// disconnect takes the socket away and cuts every connection.
func (l *lab) disconnect() { _ = l.proxy.Close() }

func (l *lab) fault(match string, what faultKind) *fault {
	l.mu.Lock()
	defer l.mu.Unlock()
	f := &fault{match: match, what: what, release: make(chan struct{}), done: make(chan struct{})}
	l.faults = append(l.faults, f)
	return f
}

func (l *lab) meet(request string) *fault {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.requests = append(l.requests, request)
	for i, f := range l.faults {
		if regexp.MustCompile(f.match).MatchString(request) {
			l.faults = slices.Delete(l.faults, i, i+1)
			return f
		}
	}
	return nil
}

// count answers how many requests matched so far.
func (l *lab) count(match string) (n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, r := range l.requests {
		if regexp.MustCompile(match).MatchString(r) {
			n++
		}
	}
	return n
}

var byID = regexp.MustCompile(`^(POST /(containers|pods)/[0-9a-f]{64}/(start|stop)|DELETE /(containers|pods)/[0-9a-f]{64}|POST /(containers|pods)/create)$`)

// checkRequests holds for every test: the driver changes what exists only by
// its full ID.
func (l *lab) checkRequests() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, r := range l.requests {
		if !strings.HasPrefix(r, "GET ") && !byID.MatchString(r) {
			l.Errorf("a change not by ID: %s", r)
		}
	}
	for _, f := range l.faults {
		l.Errorf("no request met the fault %q", f.match)
	}
}

// cleanup removes by ID what this test made, whether it passed or not.
func (l *lab) cleanup() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	left := l.mine
	for _, s := range l.scopes {
		objects, err := l.raw.list(ctx, labelInstallation, s.InstallationID)
		if err != nil {
			l.Error(err)
		}
		for _, o := range objects {
			left = append(left, o.identity())
		}
	}
	for _, id := range left { // pods first, with their containers
		_ = l.raw.remove(ctx, id.path(), id.ID, 0)
		if _, found, err := l.raw.inspect(ctx, id.path(), id.ID); found || err != nil {
			l.Errorf("%s %s is left behind: %v", id.Kind, id.ID, err)
		}
	}
}

func (l *lab) driver() *Driver {
	l.Helper()
	container := func(args ...string) Container {
		return Container{Image: testImage, Entrypoint: []string{"/helper"}, Command: args}
	}
	single := func(c Container) ContainerTemplate { return ContainerTemplate{Container: c, NoNetwork: true} }
	broken := container("wait")
	broken.Entrypoint = []string{"/missing"}
	secret, noSecret := container("secret"), container("wait")
	secret.SecretEnv = map[string]string{"TOKEN": "loom-podman-test"}
	noSecret.SecretEnv = map[string]string{"TOKEN": "loom-podman-missing"}
	d, err := New(Config{
		Socket: l.socket, StopGrace: 5 * time.Second,
		Containers: map[string]ContainerTemplate{
			"worker": single(container("wait")), "done": single(container("exit", "0")), "failing": single(container("exit", "7")),
			"broken": single(broken), "secret": single(secret), "no-secret": single(noSecret),
			"no-image": single(Container{Image: "localhost/loom-podman-missing:1"}),
		},
		Pods: map[string]PodTemplate{
			"pod":         {Main: container("wait"), Sidecars: []Container{container("wait"), container("exit", "0")}, NoNetwork: true},
			"failing-pod": {Main: container("exit", "7"), Sidecars: []Container{container("wait")}, NoNetwork: true},
			"broken-pod":  {Main: broken, NoNetwork: true},
			"half-broken": {Main: broken, Sidecars: []Container{container("wait")}, NoNetwork: true},
		},
	})
	if err != nil {
		l.Fatal(err)
	}
	return d
}

func specFor(template string) json.RawMessage {
	raw, _ := json.Marshal(Spec{Template: template})
	return raw
}

func keyIn(scope loom.ResourceScope) loom.ResourceKey {
	owner := strings.ReplaceAll(uuid.NewString()+uuid.NewString(), "-", "")
	return loom.ResourceKey{Scope: scope, Name: "loom-worker-" + owner, OwnerDigest: owner, SpecDigest: strings.Repeat("a", 64)}
}

func (l *lab) key() loom.ResourceKey { return keyIn(l.scope) }

func (l *lab) start(d *Driver, key loom.ResourceKey, template string) loom.ResourceHandle {
	l.Helper()
	h, err := d.Start(l.Context(), key, specFor(template))
	if err != nil {
		l.Fatalf("Start %s: %v", template, err)
	}
	if h.Key != key {
		l.Fatalf("Start answered the key %v", h.Key)
	}
	return h
}

// plant creates an object of somebody else, and answers its ID.
func (l *lab) plant(kind, name string, labels map[string]string) identity {
	l.Helper()
	var spec any = podSpec{Name: name, Labels: labels, Hostname: "planted", RestartPolicy: "no", Network: network(true)}
	if kind == containers {
		spec = containerSpec{Name: name, Labels: labels, Image: testImage, Entrypoint: []string{"/helper"}, Command: []string{"wait"}, RestartPolicy: "no", Network: network(true)}
	}
	id, err := l.raw.create(l.Context(), kind, spec)
	if err != nil {
		l.Fatal(err)
	}
	planted := object{kind: kind, id: id}.identity()
	l.mine = append(l.mine, planted)
	return planted
}

func (l *lab) mustExist(id identity, status string) {
	l.Helper()
	o, found, err := l.raw.inspect(l.Context(), id.path(), id.ID)
	if err != nil || !found || id.Kind == partContainer && o.state.Status != status {
		l.Errorf("%s %s: found %v, status %q, %v; want %q", id.Kind, id.ID, found, o.state.Status, err, status)
	}
}

func (l *lab) kill(id string) {
	l.Helper()
	if err := l.raw.call(l.Context(), "kill", http.MethodPost, "/containers/"+id+"/kill", url.Values{"signal": {"KILL"}}, nil, nil); err != nil {
		l.Fatal(err)
	}
}

func (l *lab) wantFound(d *Driver, want loom.ResourceHandle) {
	l.Helper()
	h, found, err := d.Find(l.Context(), want.Key)
	if err != nil || !found || h.Key != want.Key || string(h.Ref) != string(want.Ref) {
		l.Errorf("Find = %s, %v, %v; want %s", h.Ref, found, err, want.Ref)
	}
}

func (l *lab) wantAbsent(d *Driver, key loom.ResourceKey) {
	l.Helper()
	if h, found, err := d.Find(l.Context(), key); found || err != nil {
		l.Errorf("Find = %s, %v, %v; want absence", h.Ref, found, err)
	}
}

func (l *lab) find(d *Driver, key loom.ResourceKey) loom.ResourceHandle {
	l.Helper()
	h, found, err := d.Find(l.Context(), key)
	if err != nil || !found {
		l.Fatalf("Find = %v, %v", found, err)
	}
	return h
}

func (l *lab) wantList(d *Driver, scope loom.ResourceScope, want ...loom.ResourceHandle) {
	l.Helper()
	list, err := d.List(l.Context(), scope)
	if err != nil {
		l.Errorf("List: %v", err)
		return
	}
	refs := func(handles []loom.ResourceHandle) (refs []string) {
		for _, h := range handles {
			refs = append(refs, h.Key.Name+" "+string(h.Ref))
		}
		slices.Sort(refs)
		return refs
	}
	if got, want := refs(list), refs(want); !slices.Equal(got, want) {
		l.Errorf("List = %q, want %q", got, want)
	}
}

// wantAlive waits: a container is not seen to exit at once.
func (l *lab) wantAlive(d *Driver, h loom.ResourceHandle, state, reason string, code int) {
	l.Helper()
	var status loom.ResourceStatus
	var err error
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		status, err = d.Alive(l.Context(), h)
		got := noCode
		if status.ExitCode != nil {
			got = *status.ExitCode
		}
		if err == nil && status.State == state && status.Reason == reason && got == code {
			return
		}
	}
	l.Errorf("Alive = %+v, %v; want %s %q %d", status, err, state, reason, code)
}

const noCode = -1

func (l *lab) stop(d *Driver, h loom.ResourceHandle) {
	l.Helper()
	if err := d.Stop(l.Context(), h); err != nil {
		l.Errorf("Stop: %v", err)
	}
	l.wantAlive(d, h, loom.ResourceGone, loom.ResourceReasonMissing, noCode)
}

// refuseStart: an attempt that exists is not started again, and the refusal
// does not claim that nothing was started.
func (l *lab) refuseStart(d *Driver, key loom.ResourceKey) {
	l.Helper()
	before := l.count("^POST ")
	if _, err := d.Start(l.Context(), key, specFor("worker")); err == nil || isNotStarted(err) {
		l.Errorf("Start = %v, want a refusal that proves nothing", err)
	}
	if n := l.count("^POST ") - before; n != 0 {
		l.Errorf("a refused start made %d changes", n)
	}
}
