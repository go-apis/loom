package loom

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

// TestSQLiteRefusesWhatItCannotDo is acceptance check 5's start-time
// half: a Config pairing SQLitePath with a generation — Config.Generation,
// LOOM_GENERATION, or a Cloud Run deploy that would look one up — fails
// Client.Start before any runner starts (no Migrate ever ran, so a
// table-not-found error would be the tell if the check ran late), rather
// than let election.go's lead reach a *pgx.Conn a SQLite connection never
// has, or instances.go silently never see the second instance a shared
// Postgres database would have shown it.
func TestSQLiteRefusesWhatItCannotDo(t *testing.T) {
	newSQLiteClient := func(t *testing.T, gen int64) *Client {
		t.Helper()
		path := filepath.Join(t.TempDir(), "loom.db")
		cli, err := New(Config{SQLitePath: path, Registry: &Registry{Service: "test"}, Generation: gen})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return cli
	}

	assertRefused := func(t *testing.T, cli *Client, want string) {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		err := cli.Start(ctx, 0)
		if err == nil {
			t.Fatal("Start: want an error, got nil")
		}
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("Start error = %q, want it to name %q", err.Error(), want)
		}
	}

	t.Run("Config.Generation", func(t *testing.T) {
		cli := newSQLiteClient(t, 1761955200)
		assertRefused(t, cli, "Config.Generation")
	})

	t.Run("LOOM_GENERATION", func(t *testing.T) {
		t.Setenv("LOOM_GENERATION", "1793460000")
		cli := newSQLiteClient(t, 0)
		assertRefused(t, cli, "LOOM_GENERATION")
	})

	t.Run("a pending Cloud Run lookup", func(t *testing.T) {
		t.Setenv("K_SERVICE", "svc")
		t.Setenv("K_REVISION", "svc-00001-abc")
		cli := newSQLiteClient(t, 0)
		assertRefused(t, cli, "Cloud Run")
	})

	t.Run("no generation runs", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "loom.db")
		cli, err := New(Config{SQLitePath: path, Registry: &Registry{Service: "test"}})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if err := cli.Migrate(ctx); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		if err := cli.Start(ctx, 0); err != nil {
			t.Fatalf("Start: %v", err)
		}
	})

	t.Run("a negative Config.Generation turns it off", func(t *testing.T) {
		t.Setenv("K_SERVICE", "svc")
		t.Setenv("K_REVISION", "svc-00001-abc")
		path := filepath.Join(t.TempDir(), "loom.db")
		cli, err := New(Config{SQLitePath: path, Registry: &Registry{Service: "test"}, Generation: -1})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if err := cli.Migrate(ctx); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		if err := cli.Start(ctx, 0); err != nil {
			t.Fatalf("Start: %v", err)
		}
	})
}
