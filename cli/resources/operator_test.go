package resources_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/loomtest"
)

// localDriver is a driver whose instances only this host can manage, so that
// its controller takes the lock in ResourceStateDir.
type localDriver struct {
	loom.ResourceDriver
	onList func()
}

func (localDriver) Local() bool { return true }

func (d localDriver) List(ctx context.Context, scope loom.ResourceScope) ([]loom.ResourceHandle, error) {
	if d.onList != nil {
		d.onList()
	}
	return d.ResourceDriver.List(ctx, scope)
}

// localIn has a service use a local driver, with its lock in dir.
func localIn(dir string) func(*loom.Config) {
	return func(cfg *loom.Config) {
		cfg.ResourceStateDir = dir
		cfg.ResourceDrivers = map[string]loom.ResourceDriver{"fake": localDriver{ResourceDriver: cfg.ResourceDrivers["fake"]}}
	}
}

// liveService is what the process of TestLiveServiceProcess needs to know.
type liveService struct {
	DSN, Database, SQLitePath, StateDir string
	Installation, Lease                 uuid.UUID
}

const (
	liveServiceEnv   = "LOOM_TEST_LIVE_SERVICE"
	liveServiceReady = "the service holds its pod"
)

// TestLiveServiceProcess is no test of its own. TestOperatorOnALiveSQLiteStore
// runs it in a second process, as the service beside which an operator works.
func TestLiveServiceProcess(t *testing.T) {
	text := os.Getenv(liveServiceEnv)
	if text == "" {
		return
	}
	var live liveService
	if err := json.Unmarshal([]byte(text), &live); err != nil {
		t.Fatal(err)
	}
	store := e2e.ResourceStore{SQLitePath: live.SQLitePath}
	if live.DSN != "" {
		cfg, err := pgxpool.ParseConfig(live.DSN)
		if err != nil {
			t.Fatal(err)
		}
		cfg.ConnConfig.Database = live.Database
		if store.DB, err = pgxpool.NewWithConfig(t.Context(), cfg); err != nil {
			t.Fatal(err)
		}
	}
	var configure []func(*loom.Config)
	if live.StateDir != "" {
		configure = append(configure, localIn(live.StateDir))
	}
	s := newServiceOf(t, store, live.Installation, live.Lease, configure...)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	if err := s.client.Start(ctx, 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := s.client.Dispatch(ctx, &take{s.lease}); err != nil {
		t.Fatal(err)
	}
	s.until("the pod to run", func() bool { r, _ := s.attempt(1); return r.Status == loom.ResourceRunning })
	os.Stdout.WriteString(liveServiceReady + "\n")
	_, _ = io.Copy(io.Discard, os.Stdin) // until the parent closes it, or is gone
}

// runLive runs the service in another process until stop, or the end of the
// test.
func runLive(t *testing.T, s *service) (stop func()) {
	t.Helper()
	live := liveService{SQLitePath: s.config.SQLitePath, StateDir: s.config.ResourceStateDir, Installation: s.installation, Lease: s.lease.AggregateID}
	if s.store.DB != nil {
		cfg := s.store.DB.Config() // whose string still names the server's own database
		live.DSN, live.Database = cfg.ConnString(), cfg.ConnConfig.Database
	}
	text, err := json.Marshal(live)
	if err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// Not by the test's context, which ends before its cleanup does.
	cmd := exec.Command(self, "-test.run=^TestLiveServiceProcess$", "-test.v")
	cmd.Env = append(os.Environ(), liveServiceEnv+"="+string(text))
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var said strings.Builder
	lines := bufio.NewScanner(out)
	for lines.Scan() && !strings.Contains(lines.Text(), liveServiceReady) {
		said.WriteString(lines.Text() + "\n")
	}
	ended := false
	stop = func() {
		if ended {
			return
		}
		ended = true
		_ = in.Close()
		_, _ = io.Copy(io.Discard, out)
		if err := cmd.Wait(); err != nil {
			t.Errorf("the service's process: %v", err)
		}
	}
	t.Cleanup(stop)
	if !strings.Contains(lines.Text(), liveServiceReady) {
		t.Fatalf("the service did not run:\n%s", &said)
	}
	return stop
}

// On SQLite an operator changes nothing beside a controller in another
// process, and none can start while the operator does. Every other operator
// works as before.
func TestOperatorOnALiveSQLiteStore(t *testing.T) {
	const refusal = "refused_controller_running"
	trusted := func(t *testing.T, s *service) loom.ResourceBinding {
		t.Helper()
		auth := loom.ResourceAuthority{InstallationID: s.installation, HostID: "host-1", Actor: "operator", Reason: "test", Evidence: "record-1"}
		b, err := s.client.BindResources(t.Context(), auth)
		if err == nil {
			auth.Incarnation = b.Incarnation
			_, err = s.client.TrustResources(t.Context(), auth)
		}
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	authority := func(s *service, incarnation uuid.UUID) []string {
		return []string{"--installation", s.installation.String(), "--host", "host-1", "--binding-incarnation", incarnation.String(),
			"--actor", "operator", "--reason", "test", "--evidence", "record-2"}
	}
	owner := func(s *service) []string {
		return []string{"--aggregate", "Lease", "--namespace", "ns", "--id", s.lease.AggregateID.String(), "--resource", "pod"}
	}
	release := func(s *service, pod loom.ResourceInspection) []string {
		return slices.Concat([]string{"release"}, owner(s), []string{"--incarnation", pod.Incarnation, "--attempt", "1",
			"--confirm", pod.Outside, "--actor", "operator", "--reason", "test"})
	}
	released := func(t *testing.T, s *service) {
		t.Helper()
		s.until("the release", func() bool { r, _ := s.attempt(1); return r.Status == loom.ResourceReleased })
	}
	// inside starts the service in this process and has it hold its pod.
	inside := func(t *testing.T, s *service) loom.ResourceInspection {
		t.Helper()
		if err := s.client.Start(t.Context(), 200*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if err := s.client.Dispatch(t.Context(), &take{s.lease}); err != nil {
			t.Fatal(err)
		}
		s.until("the pod to run", func() bool { r, _ := s.attempt(1); return r.Status == loom.ResourceRunning })
		pod, _ := s.attempt(1)
		return pod
	}
	says := func(t *testing.T, s *service, want string) {
		t.Helper()
		var list struct {
			loom.ResourceList
			Controller string
		}
		if s.must(&list, "list", "--json"); list.Controller != want || list.Service != "lease" || list.Total != len(list.Items) {
			t.Fatalf("listed %+v, want controller %q", list, want)
		}
		var report struct {
			loom.ResourceInventory
			Controller string
		}
		if s.must(&report, "reconcile"); report.Controller != want || !report.Trusted {
			t.Fatalf("reported %+v, want controller %q", report, want)
		}
		if out := s.must(nil, "list"); strings.Contains(out, "controller="+want) != (want != "") || !strings.HasPrefix(out, `service="lease" resources=`) {
			t.Fatalf("listed, want controller %q\n%s", want, out)
		}
	}

	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		if store.DB != nil {
			s := newService(t, store, localIn(filepath.Join(t.TempDir(), "state")))
			trusted(t, s)
			runLive(t, s)
			says(t, s, "")
			pod, _ := s.attempt(1)
			s.must(nil, release(s, pod)...)
			released(t, s) // by the running service
			return
		}
		own := func(t *testing.T, configure ...func(*loom.Config)) *service {
			t.Helper()
			return newService(t, e2e.ResourceStore{SQLitePath: loomtest.SQLitePath(t)}, configure...)
		}

		t.Run("beside a service", func(t *testing.T) {
			t.Parallel()
			s := own(t, localIn(filepath.Join(t.TempDir(), "state")))
			b := trusted(t, s)
			stop := runLive(t, s)
			pod, _ := s.attempt(1)
			before := s.audited()

			auth := authority(s, b.Incarnation)
			for _, args := range [][]string{
				release(s, pod),
				replace(release(s, pod), "--attempt", "2"), // refused anyway, and that would be audited
				slices.Concat([]string{"resolve"}, release(s, pod)[1:len(release(s, pod))-4], auth, []string{"--epoch", "1", "--terminated", "--no-pending-launch"}),
				slices.Concat([]string{"reauthorize"}, owner(s), auth, []string{"--generation", "1", "--confirm", pod.InstanceID + "/pod"}),
				slices.Concat([]string{"settle-grant"}, owner(s), auth, []string{"--confirm", pod.InstanceID + "/pod"}),
				slices.Concat([]string{"reconcile", "--bind"}, auth),
				slices.Concat([]string{"reconcile", "--trust"}, auth),
				slices.Concat([]string{"reconcile", "--reset-trust"}, auth),
			} {
				s.refused(refusal, args...)
			}
			if got := s.audited(); !slices.Equal(got, before) {
				t.Fatalf("a refusal was written: %q after %q", got, before)
			}
			if now, _, err := s.client.ResourceBinding(t.Context()); err != nil || now.Incarnation != b.Incarnation || !now.Trusted {
				t.Fatalf("binding %+v, %v", now, err)
			}
			if r, _ := s.attempt(1); r.Status != loom.ResourceRunning || r.Blocked || r.BarrierGeneration != 0 {
				t.Fatalf("a refused action changed %+v", r)
			}
			says(t, s, "running")

			stop()
			says(t, s, "")
			s.must(nil, release(s, pod)...)
			if r, _ := s.attempt(1); r.Status != loom.ResourceStopping || !r.Blocked {
				t.Fatalf("after the release %+v", r)
			}
		})

		t.Run("no controller starts in the middle", func(t *testing.T) {
			t.Parallel()
			listing, resume := make(chan struct{}), make(chan struct{})
			block := false
			dir := filepath.Join(t.TempDir(), "state")
			s := own(t, localIn(dir), func(cfg *loom.Config) {
				driver := cfg.ResourceDrivers["fake"].(localDriver)
				driver.onList = func() {
					if block {
						close(listing)
						<-resume
					}
				}
				cfg.ResourceDrivers = map[string]loom.ResourceDriver{"fake": driver}
			})
			b := trusted(t, s)
			s.must(nil, slices.Concat([]string{"reconcile", "--reset-trust"}, authority(s, b.Incarnation))...)
			b, _, err := s.client.ResourceBinding(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			controller, err := loom.New(s.config)
			if err != nil {
				t.Fatal(err)
			}
			block = true
			done := make(chan error, 1)
			go func() {
				_, err := s.run(slices.Concat([]string{"reconcile", "--trust"}, authority(s, b.Incarnation))...)
				done <- err
			}()
			<-listing
			if err := controller.Start(t.Context(), time.Second); err == nil || !strings.Contains(err.Error(), "holds the installation and service lock") {
				t.Errorf("started during an operator's action: %v", err)
			}
			block = false
			close(resume)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if err := controller.Start(t.Context(), time.Second); err != nil {
				t.Fatalf("after the action: %v", err)
			}
		})

		t.Run("inside the service", func(t *testing.T) {
			t.Parallel()
			s := own(t, localIn(filepath.Join(t.TempDir(), "state")))
			trusted(t, s)
			pod := inside(t, s)
			says(t, s, "")
			// Another client of the same process is not another process.
			service := s.client
			var err error
			if s.client, err = loom.New(s.config); err != nil {
				t.Fatal(err)
			}
			says(t, s, "")
			s.refused("refused_stale_target", replace(release(s, pod), "--attempt", "2")...)
			s.client = service
			s.must(nil, release(s, pod)...)
			released(t, s)
			// The action has not given the service's lock away.
			second, err := loom.New(s.config)
			if err != nil {
				t.Fatal(err)
			}
			if err := second.Start(t.Context(), time.Second); err == nil {
				t.Fatal("a second controller started")
			}
		})

		t.Run("no ResourceStateDir", func(t *testing.T) {
			t.Parallel()
			s := own(t)
			trusted(t, s)
			runLive(t, s)
			says(t, s, "") // nothing can tell, and the guide says so
			pod, _ := s.attempt(1)
			s.must(nil, release(s, pod)...)
			released(t, s)
		})

		t.Run("a lock that cannot be taken", func(t *testing.T) {
			t.Parallel()
			dir := filepath.Join(t.TempDir(), "state")
			s := own(t, localIn(dir))
			b := trusted(t, s)
			before := s.audited()
			if err := os.RemoveAll(dir); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(dir, nil, 0o600); err != nil { // no directory
				t.Fatal(err)
			}
			s.refused("nothing was changed", slices.Concat([]string{"reconcile", "--reset-trust"}, authority(s, b.Incarnation))...)
			if got := s.audited(); !slices.Equal(got, before) {
				t.Fatalf("written: %q after %q", got, before)
			}
			says(t, s, "unknown")
			if _, err := s.client.ResourceControllerElsewhere(); err == nil || errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
		})
	})
}
