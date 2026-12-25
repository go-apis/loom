package loomtest_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/loomtest"
)

// freshLease is a migrated service on a store of its own that nobody has bound.
type freshLease struct {
	*loom.Client
	driver       *loomtest.FakeDriver
	installation uuid.UUID
}

func newFreshLease(t *testing.T, open func(loom.Config) (*loom.Client, error)) freshLease {
	t.Helper()
	f := freshLease{installation: uuid.New()}
	f.driver = loomtest.NewFakeDriver(loomtest.FakeDriverConfig{
		Scope: loom.ResourceScope{InstallationID: f.installation.String(), Service: "lease", Driver: "fake"},
	})
	look := func(context.Context) ([]loom.Command, error) { return nil, nil }
	var err error
	f.Client, err = open(loom.Config{
		Registry: leaseRegistry(look, "fake"), SQLitePath: loomtest.SQLitePath(t), Generation: -1,
		Logger:                 slog.New(slog.NewTextHandler(io.Discard, nil)),
		ResourceDrivers:        map[string]loom.ResourceDriver{"fake": f.driver},
		ResourceInstallationID: f.installation, ResourceHostID: "host-1",
		ResourceRunner: true, ResourceSweepCleanup: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f freshLease) inventory(t *testing.T) loom.ResourceInventory {
	t.Helper()
	report, err := f.InspectResourceInventory(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return report
}

// run starts the client until the end of the test.
func (f freshLease) run(t *testing.T) {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	t.Cleanup(func() {
		stop()
		time.Sleep(300 * time.Millisecond) // it leaves the store before the directory goes
	})
	if err := f.Start(ctx, time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestFakeDriverPlantsAnOrphan(t *testing.T) {
	clock := faultschedule.NewClock(time.Now().UTC().Truncate(time.Microsecond).Add(time.Hour))
	f := newFreshLease(t, func(cfg loom.Config) (*loom.Client, error) {
		return faultschedule.OpenController[loom.Config, loom.Client](cfg, clock)
	})
	loomtest.TrustFreshResourceStore(t, f.Client, f.installation, "host-1")
	plant := func(resource string) loom.ResourceHandle {
		t.Helper()
		h, err := f.driver.PlantOrphan(resource)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	first, second := plant("pod"), plant("pod")
	if first.Key == second.Key || !strings.HasPrefix(first.Key.Name, "loom-pod-") {
		t.Fatalf("planted %+v and %+v", first.Key, second.Key)
	}
	// Loom reads both as orphans, and what Plant makes as neither.
	bare, err := f.driver.Plant("loom-pod")
	if err != nil {
		t.Fatal(err)
	}
	if r := f.inventory(t); r.Listed != 3 || len(r.Orphaned) != 2 || len(r.Conflicting) != 1 || r.Conflicting[0].Outside != loom.ResourceUnrecognized ||
		r.Orphaned[0].Outside != first.Key.Name || r.Orphaned[1].Outside != second.Key.Name {
		t.Fatalf("reported %+v", r)
	}

	// The real sweep: suppressed by the one, and then it stops the others.
	f.run(t)
	pass := func(d time.Duration) {
		t.Helper()
		if err := clock.Advance(d); err != nil {
			t.Fatal(err)
		}
	}
	stops := func() [2]int {
		return [2]int{f.driver.Counts(first.Key).Stops, f.driver.Counts(second.Key).Stops}
	}
	pass(4 * loom.LoopEvery)
	if got := stops(); got != [2]int{} {
		t.Fatalf("%v stops beside incomplete metadata", got)
	}
	f.driver.Lose(bare.Key.Name)
	pass(4 * loom.LoopEvery) // the default grace is two
	if got := stops(); got != [2]int{1, 1} || f.inventory(t).Listed != 0 {
		t.Fatalf("%v stops, want one of each", got)
	}

	for _, resource := range []string{"", "a-b", "a b", strings.Repeat("a", 129)} {
		if h, err := f.driver.PlantOrphan(resource); err == nil {
			t.Errorf("planted %q as %+v", resource, h.Key)
		}
	}
	if h, err := loomtest.NewFakeDriver(loomtest.FakeDriverConfig{}).PlantOrphan("pod"); err == nil {
		t.Errorf("planted without a scope: %+v", h.Key)
	}
}

// failingTB stands for a test that TrustFreshResourceStore ends.
type failingTB struct {
	testing.TB
	failure string
}

func (f *failingTB) Fatalf(format string, args ...any) {
	f.failure = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

func TestTrustFreshResourceStore(t *testing.T) {
	// failure is how the helper fails the test, or empty.
	failure := func(t *testing.T, f freshLease, installation uuid.UUID, host string) string {
		t.Helper()
		tb, ended := &failingTB{TB: t}, make(chan struct{})
		go func() {
			defer close(ended)
			loomtest.TrustFreshResourceStore(tb, f.Client, installation, host)
		}()
		<-ended
		return tb.failure
	}
	binding := func(t *testing.T, f freshLease) (loom.ResourceBinding, bool) {
		t.Helper()
		b, ok, err := f.ResourceBinding(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return b, ok
	}

	t.Run("fresh", func(t *testing.T) {
		f := newFreshLease(t, loom.New)
		if err := f.Start(t.Context(), time.Second); err == nil {
			t.Fatal("started on an unbound store")
		}
		b := loomtest.TrustFreshResourceStore(t, f.Client, f.installation, "host-1")
		if !b.Trusted || b.InstallationID != f.installation || b.HostID != "host-1" || b.Incarnation == uuid.Nil {
			t.Fatalf("bound as %+v", b)
		}
		f.run(t)
	})

	t.Run("bound already", func(t *testing.T) {
		f := newFreshLease(t, loom.New)
		auth := loom.ResourceAuthority{InstallationID: f.installation, HostID: "host-1", Actor: "operator", Reason: "test", Evidence: "record-1"}
		bound, err := f.BindResources(t.Context(), auth)
		if err != nil {
			t.Fatal(err)
		}
		if got := failure(t, f, f.installation, "host-1"); !strings.Contains(got, "bound already (trusted: false)") {
			t.Fatalf("failed with %q", got)
		}
		if b, _ := binding(t, f); b.Trusted || b.Incarnation != bound.Incarnation {
			t.Fatalf("changed %+v to %+v", bound, b)
		}
		auth.Incarnation = bound.Incarnation
		if _, err := f.TrustResources(t.Context(), auth); err != nil {
			t.Fatal(err)
		}
		if got := failure(t, f, f.installation, "host-1"); !strings.Contains(got, "bound already (trusted: true)") {
			t.Fatalf("failed with %q", got)
		}
	})

	for name, plant := range map[string]func(*loomtest.FakeDriver) (loom.ResourceHandle, error){
		"an orphan":           func(d *loomtest.FakeDriver) (loom.ResourceHandle, error) { return d.PlantOrphan("pod") },
		"incomplete metadata": func(d *loomtest.FakeDriver) (loom.ResourceHandle, error) { return d.Plant("somebody-elses") },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFreshLease(t, loom.New)
			h, err := plant(f.driver)
			if err != nil {
				t.Fatal(err)
			}
			if got := failure(t, f, f.installation, "host-1"); !strings.Contains(got, "list 1 instances") {
				t.Fatalf("failed with %q", got)
			}
			if b, ok := binding(t, f); ok {
				t.Fatalf("bound as %+v", b)
			}
			if r := f.inventory(t); r.Listed != 1 || r.Matched != 0 || f.driver.Counts(h.Key).Stops != 0 {
				t.Fatalf("adopted or stopped: %+v", r)
			}
		})
	}

	t.Run("another installation or host", func(t *testing.T) {
		f := newFreshLease(t, loom.New)
		for _, got := range []string{failure(t, f, uuid.New(), "host-1"), failure(t, f, f.installation, "host-2")} {
			if !strings.Contains(got, "differs from this client's configuration") {
				t.Fatalf("failed with %q", got)
			}
		}
		if b, ok := binding(t, f); ok {
			t.Fatalf("bound as %+v", b)
		}
	})

	t.Run("outside a test", func(t *testing.T) {
		main := filepath.Join(t.TempDir(), "main.go")
		if err := os.WriteFile(main, []byte(`package main

import (
	"github.com/google/uuid"

	"github.com/go-apis/loom/loomtest"
)

func main() { loomtest.TrustFreshResourceStore(nil, nil, uuid.Nil, "") }
`), 0600); err != nil {
			t.Fatal(err)
		}
		out, err := exec.CommandContext(t.Context(), "go", "run", main).CombinedOutput()
		if err == nil || !strings.Contains(string(out), "called outside a test") {
			t.Fatalf("%v\n%s", err, out)
		}
	})
}
