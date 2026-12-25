package podman

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// fakePodman answers the part of Podman's REST API that the driver uses, as
// Podman 4.9.3 was seen to. It runs nothing: a container's command says what
// would become of it. TestPodmanIntegration holds the same tests against a
// real service.
type fakePodman struct {
	mux *http.ServeMux

	mu       sync.Mutex
	objects  map[string]*fakeObject // by ID
	secrets  map[string]bool
	watchers map[chan []byte]map[string]string // with the labels they filter by
}

type fakeObject struct {
	seq     int
	kind    string
	infra   bool
	spec    containerSpec // a pod uses its name and labels
	state   containerState
	started int
}

func newFakePodman() *fakePodman {
	f := &fakePodman{
		mux: http.NewServeMux(), objects: map[string]*fakeObject{}, secrets: map[string]bool{},
		watchers: map[chan []byte]map[string]string{},
	}
	const root = "/v4.0.0/libpod"
	handle := func(pattern string, serve func(http.ResponseWriter, *http.Request)) {
		method, path, _ := strings.Cut(pattern, " ")
		f.mux.HandleFunc(method+" "+root+path, func(w http.ResponseWriter, r *http.Request) {
			f.mu.Lock()
			defer f.mu.Unlock()
			serve(w, r)
		})
	}
	for _, kind := range []string{containers, pods} {
		handle("GET /"+kind+"/json", func(w http.ResponseWriter, r *http.Request) { f.list(w, r, kind) })
		handle("POST /"+kind+"/create", func(w http.ResponseWriter, r *http.Request) { f.create(w, r, kind) })
		one := func(pattern string, serve func(http.ResponseWriter, *http.Request, string, *fakeObject)) {
			method, path, _ := strings.Cut(pattern, " ")
			handle(method+" /"+kind+"/{ref}"+path, func(w http.ResponseWriter, r *http.Request) {
				id := f.lookup(kind, r.PathValue("ref"))
				if id == "" {
					reply(w, 404, map[string]any{"cause": absent[kind], "message": "backend text", "response": 404})
					return
				}
				serve(w, r, id, f.objects[id])
			})
		}
		one("GET /json", f.inspect)
		one("POST /start", f.start)
		one("POST /stop", func(w http.ResponseWriter, _ *http.Request, id string, _ *fakeObject) {
			for _, c := range f.within(id) {
				f.end(c, 0)
			}
			w.WriteHeader(200)
		})
		one("POST /kill", func(w http.ResponseWriter, _ *http.Request, id string, _ *fakeObject) {
			f.end(id, 137)
			w.WriteHeader(204)
		})
		one("POST /rename", func(w http.ResponseWriter, r *http.Request, id string, o *fakeObject) {
			name := r.URL.Query().Get("name")
			if kind != containers || name == "" || f.lookup(kind, name) != "" {
				reply(w, 409, map[string]any{"cause": "that name is already in use", "response": 409})
				return
			}
			o.spec.Name = name
			f.event(id, "rename")
			w.WriteHeader(204)
		})
		one("DELETE ", func(w http.ResponseWriter, r *http.Request, id string, _ *fakeObject) {
			for _, c := range f.within(id) {
				f.end(c, 0)
				f.event(c, "remove")
				delete(f.objects, c)
			}
			delete(f.objects, id) // of a pod
			reply(w, 200, []any{})
		})
	}
	handle("GET /images/{name}/json", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("name") != testImage {
			reply(w, 404, map[string]any{"cause": "image not known", "response": 404})
			return
		}
		reply(w, 200, map[string]any{"Id": strings.Repeat("1", 64)})
	})
	handle("GET /secrets/{name}/json", func(w http.ResponseWriter, r *http.Request) {
		if !f.secrets[r.PathValue("name")] {
			reply(w, 404, map[string]any{"cause": "no such secret", "response": 404})
			return
		}
		reply(w, 200, map[string]any{"ID": "1"})
	})
	handle("POST /secrets/create", func(w http.ResponseWriter, r *http.Request) {
		f.secrets[r.URL.Query().Get("name")] = true
		reply(w, 200, map[string]any{"ID": "1"})
	})
	f.mux.HandleFunc("GET "+root+"/events", f.events)
	return f
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// lookup finds by ID, name or the beginning of an ID, as Podman does.
func (f *fakePodman) lookup(kind, ref string) string {
	for id, o := range f.objects {
		if o.kind == kind && (id == ref || o.spec.Name == ref || strings.HasPrefix(id, ref)) {
			return id
		}
	}
	return ""
}

// within answers the containers of a pod, in order, or the container itself.
func (f *fakePodman) within(id string) []string {
	if f.objects[id].kind == containers {
		return []string{id}
	}
	var ids []string
	for _, c := range f.sorted(containers) {
		if f.objects[c].spec.Pod == id {
			ids = append(ids, c)
		}
	}
	return ids
}

func (f *fakePodman) sorted(kind string) []string {
	var ids []string
	for id, o := range f.objects {
		if o.kind == kind {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b string) int { return f.objects[a].seq - f.objects[b].seq })
	return ids
}

func (f *fakePodman) add(o *fakeObject) string {
	raw := make([]byte, 32)
	_, _ = rand.Read(raw)
	id := hex.EncodeToString(raw)
	for _, other := range f.objects {
		o.seq = max(o.seq, other.seq+1)
	}
	o.state.Status = "created"
	f.objects[id] = o
	f.event(id, "create")
	return id
}

func (f *fakePodman) create(w http.ResponseWriter, r *http.Request, kind string) {
	o := &fakeObject{kind: kind}
	if err := json.NewDecoder(r.Body).Decode(&o.spec); err != nil {
		reply(w, 400, map[string]any{"response": 400})
		return
	}
	for _, other := range f.objects {
		if other.kind == kind && other.spec.Name == o.spec.Name {
			status := 500 // of a container
			if kind == pods {
				status = 409
			}
			reply(w, status, map[string]any{"cause": "that name is already in use", "response": status})
			return
		}
	}
	id := f.add(o)
	if kind == pods {
		f.add(&fakeObject{kind: containers, infra: true, spec: containerSpec{Name: id[:12] + "-infra", Pod: id, Labels: o.spec.Labels}})
	}
	reply(w, 201, map[string]any{"Id": id, "Warnings": []string{}})
}

func (f *fakePodman) list(w http.ResponseWriter, r *http.Request, kind string) {
	want := filterLabels(r)
	found := []any{}
	for _, id := range f.sorted(kind) {
		o := f.objects[id]
		if !hasLabels(o.spec.Labels, want) || kind == containers && r.URL.Query().Get("all") != "true" && o.state.Status != "running" {
			continue
		}
		item := map[string]any{"Id": id, "Labels": o.spec.Labels}
		if kind == containers {
			item["Names"], item["Pod"], item["IsInfra"], item["State"] = []string{o.spec.Name}, o.spec.Pod, o.infra, o.state.Status
		} else {
			item["Name"], item["Status"] = o.spec.Name, "Created"
		}
		found = append(found, item)
	}
	reply(w, 200, found)
}

func (f *fakePodman) inspect(w http.ResponseWriter, _ *http.Request, id string, o *fakeObject) {
	if o.kind == containers {
		reply(w, 200, map[string]any{
			"Id": id, "Name": o.spec.Name, "Pod": o.spec.Pod, "IsInfra": o.infra,
			"Config": map[string]any{"Labels": o.spec.Labels}, "State": o.state,
		})
		return
	}
	var parts []part
	for _, c := range f.within(id) {
		parts = append(parts, part{c, f.objects[c].spec.Name})
	}
	reply(w, 200, map[string]any{"Id": id, "Name": o.spec.Name, "Labels": o.spec.Labels, "State": "Created", "Containers": parts})
}

func (f *fakePodman) start(w http.ResponseWriter, _ *http.Request, id string, top *fakeObject) {
	status := 304
	for _, c := range f.within(id) {
		o := f.objects[c]
		if o.state.Status == "running" {
			continue
		}
		if status == 304 {
			status = 200
		}
		if len(o.spec.Entrypoint) > 0 && o.spec.Entrypoint[0] != "/helper" {
			if status = 409; top.kind == containers { // it is not recorded in a pod
				o.state.Error, status = "backend text", 500
			}
			continue
		}
		o.started++
		o.state = containerState{Status: "running", StartedAt: time.Now()}
		f.event(c, "start")
		if o.infra {
			continue
		}
		switch o.spec.Command[0] {
		case "exit":
			code, _ := strconv.Atoi(o.spec.Command[1])
			f.end(c, code)
		case "secret":
			code := 101
			if f.secrets[o.spec.SecretEnv["TOKEN"]] {
				code = 0
			}
			f.end(c, code)
		}
	}
	if status == 304 {
		w.WriteHeader(304)
		return
	}
	reply(w, status, map[string]any{"cause": "backend text", "response": status})
}

func (f *fakePodman) end(id string, code int) {
	if o := f.objects[id]; o.state.Status == "running" {
		o.state.Status, o.state.ExitCode = "exited", code
		f.event(id, "died")
	}
}

func (f *fakePodman) event(id, action string) {
	o := f.objects[id]
	if o.kind != containers {
		return
	}
	attributes := map[string]string{"name": o.spec.Name, "image": o.spec.Image}
	for k, v := range o.spec.Labels {
		attributes[k] = v
	}
	raw, _ := json.Marshal(map[string]any{"Type": "container", "Action": action, "Actor": map[string]any{"ID": id, "Attributes": attributes}})
	for events, want := range f.watchers {
		if hasLabels(o.spec.Labels, want) {
			events <- raw
		}
	}
}

func (f *fakePodman) events(w http.ResponseWriter, r *http.Request) {
	events := make(chan []byte, 1024)
	f.mu.Lock()
	f.watchers[events] = filterLabels(r)
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		delete(f.watchers, events)
	}()
	w.WriteHeader(200)
	for {
		_ = http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
			return
		case raw := <-events:
			_, _ = w.Write(append(raw, '\n'))
		}
	}
}

func filterLabels(r *http.Request) map[string]string {
	var filters map[string][]string
	_ = json.Unmarshal([]byte(r.URL.Query().Get("filters")), &filters)
	want := map[string]string{}
	for _, label := range filters["label"] {
		k, v, _ := strings.Cut(label, "=")
		want[k] = v
	}
	return want
}

func hasLabels(labels, want map[string]string) bool {
	for k, v := range want {
		if labels[k] != v {
			return false
		}
	}
	return true
}
