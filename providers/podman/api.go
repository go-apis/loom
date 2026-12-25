package podman

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const (
	// apiRoot is the oldest API that Podman 4 and 5 both serve.
	apiRoot = "http://podman/v4.0.0/libpod"
	// maxReply bounds what is read of one reply. A longer one is an error,
	// never a partial answer.
	maxReply = 64 << 20
)

// The causes by which Podman says that an object does not exist. A 404 without
// one may only mean that the server does not know the path.
var absent = map[string]string{
	"containers": "no such container",
	"pods":       "no such pod",
}

// api calls the REST API of one Podman service.
type api struct{ http *http.Client }

func newAPI(socket string) *api {
	return &api{&http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", socket)
			},
			// A request on a connection of its own is never sent twice.
			DisableKeepAlives:  true,
			DisableCompression: true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// refusal is a complete reply that is not a success: the server is done with
// the request. Any other error of a call leaves open what became of it. The
// server's message is left out, since it may hold parts of a template.
type refusal struct {
	op, cause string
	status    int
}

func (r *refusal) Error() string { return fmt.Sprintf("podman: %s: status %d", r.op, r.status) }

func refused(err error) bool {
	_, ok := errors.AsType[*refusal](err)
	return ok
}

func (a *api) send(ctx context.Context, op, method, path string, query url.Values, body any) (*http.Response, error) {
	var payload io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("podman: %s: %w", op, err)
		}
		payload = bytes.NewReader(raw)
	}
	target := apiRoot + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, target, payload)
	if err != nil {
		return nil, fmt.Errorf("podman: %s: %w", op, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := a.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("podman: %s: %w", op, err)
	}
	return res, nil
}

// call makes one request and decodes its whole reply into out, unless out is
// nil. 304 is a success: what was asked for is so already.
func (a *api) call(ctx context.Context, op, method, path string, query url.Values, body, out any) error {
	res, err := a.send(ctx, op, method, path, query, body)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxReply+1))
	if err != nil {
		return fmt.Errorf("podman: %s: reading the reply: %w", op, err)
	}
	if len(raw) > maxReply {
		return fmt.Errorf("podman: %s: the reply is too long", op)
	}
	if res.StatusCode/100 != 2 && res.StatusCode != http.StatusNotModified {
		var reply struct {
			Cause    string `json:"cause"`
			Response int    `json:"response"`
		}
		if json.Unmarshal(raw, &reply) != nil || reply.Response != res.StatusCode {
			reply.Cause = ""
		}
		return &refusal{op: op, cause: reply.Cause, status: res.StatusCode}
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("podman: %s: the reply is not valid", op)
	}
	return nil
}

type containerState struct {
	Status    string
	Error     string // of a start that was refused
	ExitCode  int
	OOMKilled bool
	StartedAt time.Time
}

// object is a container or a pod as Podman reports it.
type object struct {
	kind   string // "containers" or "pods", as in the API's paths
	id     string
	name   string
	pod    string // the ID of a container's pod
	infra  bool   // the container that Podman itself adds to a pod
	labels map[string]string

	state containerState // of a container that was inspected
	parts []part         // of a pod that was inspected
}

type part struct{ Id, Name string }

// inspect looks one object up by its ID, or by a name of ours, which cannot be
// the beginning of an ID. Only Podman's own word for it is absence.
func (a *api) inspect(ctx context.Context, kind, ref string) (o object, found bool, err error) {
	var reply struct {
		Id, Name, Pod string
		IsInfra       bool
		Labels        map[string]string // of a pod
		Config        struct{ Labels map[string]string }
		State         json.RawMessage // of a pod, a string
		Containers    []part
	}
	err = a.call(ctx, "inspect", http.MethodGet, "/"+kind+"/"+ref+"/json", nil, nil, &reply)
	if r, ok := errors.AsType[*refusal](err); ok && r.status == http.StatusNotFound && r.cause == absent[kind] {
		return object{}, false, nil
	}
	if err != nil {
		return object{}, false, err
	}
	o = object{kind: kind, id: reply.Id, name: reply.Name, pod: reply.Pod, infra: reply.IsInfra, labels: reply.Labels, parts: reply.Containers}
	if kind == containers {
		o.labels = reply.Config.Labels
		if err := json.Unmarshal(reply.State, &o.state); err != nil {
			return object{}, false, errors.New("podman: inspect: the reply is not valid")
		}
	}
	if !objectID.MatchString(o.id) {
		return object{}, false, errors.New("podman: inspect: the reply has no valid ID")
	}
	return o, true, nil
}

// list returns every pod and container with a label, in any state. Pods come
// first, so that a container without its pod in the list is a newer one.
func (a *api) list(ctx context.Context, label, value string) ([]object, error) {
	filters, err := json.Marshal(map[string][]string{"label": {label + "=" + value}})
	if err != nil {
		return nil, err
	}
	var found []object
	for _, kind := range []string{pods, containers} {
		query := url.Values{"filters": {string(filters)}}
		if kind == containers {
			query.Set("all", "true")
		}
		var reply []struct {
			Id, Name, Pod string
			Names         []string // of a container
			IsInfra       bool
			Labels        map[string]string
		}
		if err := a.call(ctx, "list "+kind, http.MethodGet, "/"+kind+"/json", query, nil, &reply); err != nil {
			return nil, err
		}
		for _, item := range reply {
			o := object{kind: kind, id: item.Id, name: item.Name, pod: item.Pod, infra: item.IsInfra, labels: item.Labels}
			if kind == containers && len(item.Names) > 0 {
				o.name = item.Names[0]
			}
			if !objectID.MatchString(o.id) || o.labels[label] != value {
				return nil, fmt.Errorf("podman: list %s: the reply is not valid", kind)
			}
			found = append(found, o)
		}
	}
	return found, nil
}

func (a *api) create(ctx context.Context, kind string, spec any) (id string, err error) {
	var reply struct{ Id string }
	if err := a.call(ctx, "create "+kind, http.MethodPost, "/"+kind+"/create", nil, spec, &reply); err != nil {
		return "", err
	}
	if !objectID.MatchString(reply.Id) {
		return "", fmt.Errorf("podman: create %s: the reply has no valid ID", kind)
	}
	return reply.Id, nil
}

func (a *api) start(ctx context.Context, kind, id string) error {
	return a.call(ctx, "start "+kind, http.MethodPost, "/"+kind+"/"+id+"/start", nil, nil, nil)
}

// remove ends and removes an object by its ID, with SIGKILL after grace. Its
// answer is no proof of the removal: inspect it afterwards.
func (a *api) remove(ctx context.Context, kind, id string, grace time.Duration) error {
	seconds := strconv.Itoa(int(max(grace, 0) / time.Second))
	query := url.Values{"force": {"true"}}
	var stopped error
	if kind == pods { // its removal takes no grace period in every version
		stopped = a.call(ctx, "stop", http.MethodPost, "/pods/"+id+"/stop", url.Values{"t": {seconds}}, nil, nil)
	} else {
		query.Set("timeout", seconds)
		query.Set("v", "true") // with its anonymous volumes
	}
	err := a.call(ctx, "remove", http.MethodDelete, "/"+kind+"/"+id, query, nil, nil)
	if err != nil {
		return errors.Join(stopped, err)
	}
	return nil
}

// imageID resolves an image that is present. Nothing is ever pulled.
func (a *api) imageID(ctx context.Context, image string) (string, error) {
	var reply struct{ Id string }
	if err := a.call(ctx, "image", http.MethodGet, "/images/"+url.PathEscape(image)+"/json", nil, nil, &reply); err != nil {
		return "", err
	}
	if !objectID.MatchString(reply.Id) {
		return "", errors.New("podman: image: the reply has no valid ID")
	}
	return reply.Id, nil
}

func (a *api) secretExists(ctx context.Context, name string) error {
	return a.call(ctx, "secret", http.MethodGet, "/secrets/"+name+"/json", nil, nil, nil)
}
