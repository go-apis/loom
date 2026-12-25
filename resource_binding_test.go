package loom

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type localResourceTestDriver struct {
	ResourceDriver // A call other than Local or List fails the test.
	remote         bool
}

func (d localResourceTestDriver) Local() bool { return !d.remote }

func (localResourceTestDriver) List(context.Context, ResourceScope) ([]ResourceHandle, error) {
	return nil, nil
}

func TestALocalDriverRefusesAnElection(t *testing.T) {
	for _, name := range []string{"LOOM_GENERATION", "K_SERVICE", "K_REVISION"} {
		t.Setenv(name, "")
	}
	// Creating a pool does not connect. A refusal comes before any query.
	pool, err := pgxpool.New(t.Context(), "postgres://loom@127.0.0.1:1/none")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	config := func(t *testing.T) Config {
		return Config{
			Registry: &Registry{Service: "Lease", Aggregates: []*AggregateDef{{
				Name: "Lease", Resources: []ResourceDef{{Name: "pod", Driver: "local"}},
			}}},
			SQLitePath: filepath.Join(t.TempDir(), "loom.db"), Generation: -1,
			ResourceInstallationID: uuid.New(), ResourceHostID: "host-1",
			ResourceStateDir: filepath.Join(t.TempDir(), "state"),
			ResourceDrivers:  map[string]ResourceDriver{"local": localResourceTestDriver{}},
		}
	}
	open := func(t *testing.T, cfg Config) *Client {
		t.Helper()
		c, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if c.pool == nil {
			t.Cleanup(func() { _ = c.db.(*sqliteStorage).db.Close() })
		}
		return c
	}
	migrated := func(t *testing.T, cfg Config) *Client {
		t.Helper()
		c := open(t, cfg)
		if len(cfg.ResourceDrivers) != 0 {
			provisionResources(t, c)
		} else if err := c.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		return c
	}
	postgres := func(cfg Config) Config {
		cfg.SQLitePath, cfg.DB = "", pool
		return cfg
	}
	// peer is another controller for cfg's installation, with its own store.
	peer := func(t *testing.T, cfg Config) Config {
		cfg.SQLitePath = filepath.Join(t.TempDir(), "peer.db")
		return cfg
	}
	startsOnceFree := func(t *testing.T, c *Client) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			err := startResourceTest(t, t.Context(), c, time.Hour)
			if err == nil {
				return
			}
			if !errors.Is(err, errResourceControllerBusy) || time.Now().After(deadline) {
				t.Fatalf("lock was not released: %v", err)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	t.Run("handover", func(t *testing.T) {
		for name, set := range map[string]func(*testing.T, *Config){
			"config":      func(_ *testing.T, cfg *Config) { cfg.Generation = 7 },
			"environment": func(t *testing.T, cfg *Config) { cfg.Generation = 0; t.Setenv("LOOM_GENERATION", "7") },
			"pending lookup": func(t *testing.T, cfg *Config) {
				cfg.Generation = 0
				t.Setenv("K_SERVICE", "s")
				t.Setenv("K_REVISION", "r")
			},
		} {
			t.Run(name, func(t *testing.T) {
				cfg := config(t)
				set(t, &cfg)
				if err := startResourceTest(t, t.Context(), open(t, postgres(cfg)), 0); err == nil || !strings.Contains(err.Error(), "handover") {
					t.Errorf("postgres: %v", err)
				}
				refused, ok := errors.AsType[*sqliteGenerationRefused](startResourceTest(t, t.Context(), open(t, cfg), 0))
				if !ok || (refused.source == "") != (name == "pending lookup") {
					t.Errorf("sqlite: %v", refused)
				}
				if _, err := os.Stat(cfg.ResourceStateDir); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("refused controller touched the state directory: %v", err)
				}
			})
		}
		t.Run("finished lookup", func(t *testing.T) {
			c := open(t, postgres(config(t)))
			c.gen = generation{n: 7, source: genFromCloudRun}
			if err := startResourceTest(t, t.Context(), c, 0); err == nil || !strings.Contains(err.Error(), "handover") {
				t.Fatal(err)
			}
		})
	})

	t.Run("negative generation is not exclusivity", func(t *testing.T) {
		for _, generation := range []int64{-1, 0} {
			for _, dir := range []string{"", "relative/state"} {
				cfg := config(t)
				cfg.Generation, cfg.ResourceStateDir = generation, dir
				if err := startResourceTest(t, t.Context(), open(t, cfg), 0); err == nil || !strings.Contains(err.Error(), "ResourceStateDir") {
					t.Errorf("generation %d, state directory %q: %v", generation, dir, err)
				}
			}
			cfg := config(t)
			cfg.Generation, cfg.ResourceHostID = generation, " "
			if err := startResourceTest(t, t.Context(), open(t, postgres(cfg)), 0); err == nil || !strings.Contains(err.Error(), "ResourceHostID") {
				t.Errorf("postgres without a host, generation %d: %v", generation, err)
			}
		}
	})

	t.Run("one controller until shutdown", func(t *testing.T) {
		cfg := config(t)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		if err := startResourceTest(t, ctx, migrated(t, cfg), time.Hour); err != nil {
			t.Fatal(err)
		}
		second := migrated(t, peer(t, cfg))
		if err := startResourceTest(t, t.Context(), second, time.Hour); !errors.Is(err, errResourceControllerBusy) {
			t.Fatalf("competing controller: %v", err)
		}
		if err := startResourceTest(t, t.Context(), open(t, postgres(cfg)), 0); !errors.Is(err, errResourceControllerBusy) {
			t.Fatalf("competing PostgreSQL controller: %v", err)
		}
		// Another installation or service shares the directory freely.
		other := peer(t, cfg)
		other.ResourceInstallationID = uuid.New()
		if err := startResourceTest(t, t.Context(), migrated(t, other), time.Hour); err != nil {
			t.Fatalf("other installation: %v", err)
		}
		other = peer(t, cfg)
		other.Registry = &Registry{Service: "lease", Aggregates: cfg.Registry.Aggregates}
		if err := startResourceTest(t, t.Context(), migrated(t, other), time.Hour); err != nil {
			t.Fatalf("other service: %v", err)
		}
		stop()
		startsOnceFree(t, second)
	})

	t.Run("shutdown waits for the look", func(t *testing.T) {
		cfg := config(t)
		entered, finish := make(chan struct{}), make(chan struct{})
		def := *cfg.Registry.Aggregates[0]
		def.Look = func(ctx context.Context) ([]Command, error) {
			close(entered)
			<-ctx.Done()
			<-finish
			return nil, ctx.Err()
		}
		idle := peer(t, cfg)
		cfg.Registry = &Registry{Service: "Lease", Aggregates: []*AggregateDef{&def}}
		first := migrated(t, cfg)
		if _, err := first.db.Exec(t.Context(), `INSERT INTO loom_loop_due(service,aggregate_type,namespace,aggregate_id,next_look)VALUES('Lease','Lease','ns',$1,now())`, uuid.New()); err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		if err := startResourceTest(t, ctx, first, 20*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		case <-time.After(20 * time.Second):
			t.Fatal("no look")
		}
		stop()
		second := migrated(t, idle)
		for range 10 {
			if err := startResourceTest(t, t.Context(), second, time.Hour); !errors.Is(err, errResourceControllerBusy) {
				t.Fatalf("lock released under a running look: %v", err)
			}
			time.Sleep(5 * time.Millisecond)
		}
		close(finish)
		startsOnceFree(t, second)
	})

	t.Run("failed startup releases", func(t *testing.T) {
		cfg := config(t)
		failed := open(t, cfg) // not migrated
		if err := startResourceTest(t, t.Context(), failed, time.Hour); err == nil || errors.Is(err, errResourceControllerBusy) {
			t.Fatalf("unmigrated start: %v", err)
		}
		// Release is synchronous: the first try gets the lock.
		if err := startResourceTest(t, t.Context(), migrated(t, peer(t, cfg)), time.Hour); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("remote drivers need no host", func(t *testing.T) {
		cfg := config(t)
		cfg.ResourceDrivers = map[string]ResourceDriver{"local": localResourceTestDriver{remote: true}}
		cfg.ResourceStateDir, cfg.ResourceHostID, cfg.Generation = "", "", 7
		if lock, err := open(t, postgres(cfg)).lockLocalResources(); lock != nil || err != nil {
			t.Fatalf("lock=%v err=%v", lock, err)
		}
	})

	t.Run("stored binding", func(t *testing.T) {
		cfg := config(t)
		c := open(t, cfg)
		id := cfg.ResourceInstallationID
		for _, tc := range []struct {
			name         string
			installation uuid.UUID
			host         string
			want         error
		}{
			{"match", id, "host-1", nil},
			{"unprovisioned", uuid.Nil, "", errResourceUnbound},
			{"unprovisioned with a host", uuid.Nil, "host-1", errResourceUnbound},
			{"other installation", uuid.New(), "host-1", errResourceInstallationMismatch},
			{"other host", id, "host-2", errResourceHostMismatch},
			{"host case", id, "Host-1", errResourceHostMismatch},
			{"host prefix", id, "host-10", errResourceHostMismatch},
			{"no stored host", id, "", errResourceHostMismatch},
		} {
			if err := c.checkResourceBinding(tc.installation, tc.host); !errors.Is(err, tc.want) {
				t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
			}
		}
	})

	t.Run("persisted host mismatch", func(t *testing.T) {
		e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
			cfg := config(t)
			cfg.DB, cfg.SQLitePath = store.DB, store.SQLitePath
			provisioned := migrated(t, cfg)

			// Another host has its own state directory, so its lock is free.
			moved := cfg
			moved.ResourceHostID, moved.ResourceStateDir = "host-2", filepath.Join(t.TempDir(), "state")
			for range 2 { // the refusal gives the lock back
				if err := startResourceTest(t, t.Context(), open(t, moved), time.Hour); !errors.Is(err, errResourceHostMismatch) {
					t.Fatalf("takeover on another host: %v", err)
				}
			}
			other := cfg
			other.ResourceInstallationID = uuid.New()
			if err := startResourceTest(t, t.Context(), open(t, other), time.Hour); !errors.Is(err, errResourceInstallationMismatch) {
				t.Fatalf("other installation: %v", err)
			}
			// Dropping the local driver does not lift the stored host.
			moved.ResourceDrivers = map[string]ResourceDriver{"local": localResourceTestDriver{remote: true}}
			if err := startResourceTest(t, t.Context(), open(t, moved), time.Hour); !errors.Is(err, errResourceHostMismatch) {
				t.Fatalf("remote driver on another host: %v", err)
			}
			if err := startResourceTest(t, t.Context(), provisioned, time.Hour); err != nil {
				t.Fatalf("the bound host: %v", err)
			}
		})
		t.Run("no host to bind", func(t *testing.T) {
			cfg := config(t)
			cfg.ResourceHostID = ""
			c := open(t, postgres(cfg)) // refused before any query
			if _, err := c.BindResources(t.Context(), resourceTestAuthority(c, uuid.Nil)); err == nil || !strings.Contains(err.Error(), "ResourceHostID") {
				t.Fatal(err)
			}
		})
	})

	t.Run("no resources", func(t *testing.T) {
		cfg := Config{Registry: &Registry{Service: "legacy"}, SQLitePath: filepath.Join(t.TempDir(), "legacy.db")}
		c := migrated(t, cfg)
		if err := c.checkResourceBinding(uuid.Nil, ""); err != nil {
			t.Error(err)
		}
		if err := c.checkResourceBinding(uuid.New(), "host-2"); err != nil {
			t.Error(err)
		}
		if err := startResourceTest(t, t.Context(), c, time.Hour); err != nil {
			t.Fatal(err)
		}
		cfg.SQLitePath, cfg.DB, cfg.Generation = "", pool, 7
		if lock, err := open(t, cfg).lockLocalResources(); lock != nil || err != nil {
			t.Fatalf("lock=%v err=%v", lock, err)
		}
	})
}
