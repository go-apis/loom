package podman

import (
	"encoding/json"
	"io"
	"net/http"
	"os/exec"
	"strings"
	"testing"

	"github.com/go-apis/loom"
)

// notFound is a server that is not Podman.
type notFound struct{}

func (notFound) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 404, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"message":"page not found"}`)), Request: r}, nil
}

// roundTrip calls before with the path of each request it passes on.
type roundTrip struct {
	next   http.RoundTripper
	before func(path string)
}

func (t roundTrip) RoundTrip(r *http.Request) (*http.Response, error) {
	t.before(r.URL.Path)
	return t.next.RoundTrip(r)
}

func TestPodmanConfig(t *testing.T) {
	config := func(change func(*Config, *Container)) (*Driver, error) {
		c := Config{Socket: "/run/test.sock"}
		container := Container{Image: "localhost/a:1", SecretEnv: map[string]string{"A": "a"}, Mounts: []Mount{{Source: "/a", Target: "/b"}}}
		change(&c, &container)
		if c.Containers == nil {
			c.Containers = map[string]ContainerTemplate{"c": {Container: container}}
		}
		if c.Pods == nil {
			c.Pods = map[string]PodTemplate{"p": {Main: Container{Image: "a"}, Sidecars: []Container{container}}}
		}
		return New(c)
	}
	d, err := config(func(*Config, *Container) {})
	if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Config, *Container){
		"no socket":               func(c *Config, _ *Container) { c.Socket = "" },
		"a relative socket":       func(c *Config, _ *Container) { c.Socket = "podman.sock" },
		"a URL":                   func(c *Config, _ *Container) { c.Socket = "tcp://127.0.0.1:1" },
		"negative grace":          func(c *Config, _ *Container) { c.StopGrace = -1 },
		"no image":                func(_ *Config, c *Container) { c.Image = "" },
		"an image with a query":   func(_ *Config, c *Container) { c.Image = "a?b" },
		"NUL in an argument":      func(_ *Config, c *Container) { c.Command = []string{"a\x00b"} },
		"a relative directory":    func(_ *Config, c *Container) { c.Dir = "a" },
		"a value in a variable":   func(_ *Config, c *Container) { c.SecretEnv = map[string]string{"A=b": "a"} },
		"a path as a secret":      func(_ *Config, c *Container) { c.SecretEnv = map[string]string{"A": "../a"} },
		"a relative mount":        func(_ *Config, c *Container) { c.Mounts = []Mount{{Source: "a", Target: "/b"}} },
		"a mount that climbs":     func(_ *Config, c *Container) { c.Mounts = []Mount{{Source: "/a/../b", Target: "/b"}} },
		"a mount over everything": func(_ *Config, c *Container) { c.Mounts = []Mount{{Source: "/a", Target: "/"}} },
		"a name of both kinds":    func(c *Config, _ *Container) { c.Pods = map[string]PodTemplate{"c": {Main: Container{Image: "a"}}} },
	} {
		if _, err := config(change); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}

	if d.ReplaySafe() || !d.Local() {
		t.Error("the driver must be local and not replayable")
	}
	for _, name := range []string{"c", "p"} {
		if err := d.ValidateSpec(specFor(name)); err != nil {
			t.Error(err)
		}
	}
	for _, spec := range []string{`{}`, `{"template":"other"}`, `{"template":"c","image":"x"}`, `{"template":"c","env":{"A":"b"}}`, `"c"`} {
		if d.ValidateSpec(json.RawMessage(spec)) == nil {
			t.Errorf("accepted %s", spec)
		}
	}
}

// What the driver leaves in Podman says nothing of the spec.
func TestPodmanLabels(t *testing.T) {
	key := keyIn(loom.ResourceScope{InstallationID: "i", Service: "s", Driver: "d"})
	spec := Container{Image: "sentinel-image", Command: []string{"x"}}.specFor(key, partMain, "launch")
	raw, _ := json.Marshal(spec.Labels)
	if strings.Contains(string(raw), "sentinel") || spec.RestartPolicy != "no" {
		t.Errorf("labels %s, restart policy %q", raw, spec.RestartPolicy)
	}
	o := object{kind: containers, name: spec.Name, pod: strings.Repeat("1", 64), labels: spec.Labels}
	if err := verify(o, key, partMain); err != nil {
		t.Error(err)
	}
}

func TestPodmanStates(t *testing.T) {
	for raw, want := range map[string]string{
		`{"Status":"paused"}`:                                           loom.ResourceRunning,
		`{"Status":"stopping"}`:                                         loom.ResourceRunning,
		`{"Status":"stopped","ExitCode":1}`:                             loom.ResourceExited,
		`{"Status":"exited","ExitCode":-1}`:                             loom.ResourceExited,
		`{"Status":"created","StartedAt":"0001-01-01T00:00:00Z"}`:       "",
		`{"Status":"configured","StartedAt":"2026-12-24T18:23:17.82Z"}`: loom.ResourceExited, // the host restarted
		`{"Status":"removing"}`:                                         "",
		`{"Status":"unknown"}`:                                          "",
		`{}`:                                                            "",
	} {
		var s containerState
		if err := json.Unmarshal([]byte(raw), &s); err != nil {
			t.Fatal(err)
		}
		got, err := s.status()
		if got.State != want || (err == nil) != (want != "") || got.ExitCode != nil && *got.ExitCode < 0 {
			t.Errorf("%s: %+v, %v; want %q", raw, got, err, want)
		}
	}
}

func TestPodmanImportsNoBindings(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	if err != nil {
		t.Fatal(err)
	}
	for _, dep := range strings.Fields(string(out)) {
		if strings.Contains(dep, "containers/") || strings.Contains(dep, "podman") && !strings.HasSuffix(dep, "loom/providers/podman") {
			t.Errorf("the driver depends on %s", dep)
		}
	}
}
