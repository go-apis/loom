package podman

import (
	"archive/tar"
	"bytes"
	"context"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const socketVariable = "LOOM_TEST_PODMAN_SOCKET"

// TestPodmanIntegration runs the lifecycle tests against a real Podman service,
// which must be dedicated to them and empty. The README says how to make one.
func TestPodmanIntegration(t *testing.T) {
	socket := os.Getenv(socketVariable)
	if socket == "" {
		t.Skip(socketVariable + " is not set: nothing was tested against a real Podman service. " +
			"Set it to the socket of a dedicated, disposable one, never the host's")
	}
	refuseHostSocket(t, socket)
	a := newAPI(socket)

	// From here on, a service that does not answer is a failure and no skip.
	var version struct{ Version string }
	if err := a.call(t.Context(), "version", http.MethodGet, "/version", nil, nil, &version); err != nil {
		t.Fatalf("%s: %v", socketVariable, err)
	}
	t.Logf("Podman %s", version.Version)
	mustBeEmpty(t, a)

	image := importHelper(t, a)
	secret := url.Values{"name": {"loom-podman-test"}}
	res, err := a.http.Post(apiRoot+"/secrets/create?"+secret.Encode(), "text/plain", strings.NewReader("sentinel"))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("creating the secret: status %d", res.StatusCode)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		for _, path := range []string{"/secrets/loom-podman-test", "/images/" + image} {
			if err := a.call(ctx, "cleanup", http.MethodDelete, path, nil, nil, nil); err != nil {
				t.Error(err)
			}
		}
	})
	t.Run("lifecycle", func(t *testing.T) {
		for _, c := range lifecycle {
			t.Run(c.name, func(t *testing.T) {
				t.Parallel()
				c.test(newLab(t, socket))
			})
		}
	})
	mustBeEmpty(t, a)
}

// refuseHostSocket rejects the sockets that host and user services use.
func refuseHostSocket(t *testing.T, socket string) {
	t.Helper()
	resolved, err := filepath.EvalSymlinks(socket)
	if err != nil || !filepath.IsAbs(socket) {
		t.Fatalf("%s must be the absolute path of a socket: %v", socketVariable, err)
	}
	if hostSocket(resolved) {
		t.Fatalf("%s is a host or user service, not a disposable one", socketVariable)
	}
}

func hostSocket(resolved string) bool {
	for _, dir := range []string{"/run/podman", "/var/run/podman", "/run/docker.sock", "/var/run/docker.sock"} {
		if resolved == dir || strings.HasPrefix(resolved, dir+"/") {
			return true
		}
	}
	user, _ := filepath.Match("/run/user/*/podman/*", resolved)
	return user
}

func TestPodmanHostSocketIsRefused(t *testing.T) {
	for socket, want := range map[string]bool{
		"/run/podman/podman.sock":           true,
		"/run/user/1000/podman/podman.sock": true,
		"/run/docker.sock":                  true,
		"/tmp/disposable/podman.sock":       false,
	} {
		if hostSocket(socket) != want {
			t.Errorf("%s: want refused %v", socket, want)
		}
	}
}

func mustBeEmpty(t *testing.T, a *api) {
	t.Helper()
	for _, kind := range []string{pods, containers} {
		var found []struct{ Id string }
		if err := a.call(t.Context(), "list", http.MethodGet, "/"+kind+"/json", url.Values{"all": {"true"}}, nil, &found); err != nil {
			t.Fatal(err)
		}
		if len(found) != 0 {
			t.Fatalf("the service has %d %s: it is not a dedicated one, or a test left them", len(found), kind)
		}
	}
}

// importHelper makes the test image from the helper alone, without a registry.
func importHelper(t *testing.T, a *api) (id string) {
	t.Helper()
	helper := filepath.Join(t.TempDir(), "helper")
	build := exec.Command("go", "build", "-o", helper, "./testdata/helper")
	build.Env = slices.Concat(os.Environ(), []string{"CGO_ENABLED=0", "GOOS=linux"})
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building the helper: %v: %s", err, out)
	}
	raw, err := os.ReadFile(helper)
	if err != nil {
		t.Fatal(err)
	}
	var archive bytes.Buffer
	w := tar.NewWriter(&archive)
	if err := w.WriteHeader(&tar.Header{Name: "helper", Mode: 0755, Size: int64(len(raw))}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	res, err := a.http.Post(apiRoot+"/images/import?"+url.Values{"reference": {testImage}}.Encode(), "application/x-tar", &archive)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("importing the image: status %d", res.StatusCode)
	}
	id, err = a.imageID(t.Context(), testImage)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
