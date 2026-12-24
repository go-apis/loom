// Package e2e holds Loom's integration tests, and the store fixture they
// share with the runtime's own held-resource tests. It must not import loom:
// tests inside that package use it too.
package e2e

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ResourceStore is an empty store of a test's own. One field is set.
type ResourceStore struct {
	DB         *pgxpool.Pool
	SQLitePath string
}

// ResourceStores runs test as the subtests "postgres" and "sqlite". Unlike
// loomtest.Postgres it never skips: a PostgreSQL server that does not answer
// a ping fails the test. LOOM_TEST_STORE=sqlite asks for SQLite alone.
func ResourceStores(t *testing.T, test func(*testing.T, ResourceStore)) {
	t.Helper()
	if os.Getenv("LOOM_TEST_STORE") != "sqlite" {
		t.Run("postgres", func(t *testing.T) { test(t, ResourceStore{DB: resourcePostgres(t)}) })
	}
	t.Run("sqlite", func(t *testing.T) {
		test(t, ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")})
	})
}

func resourcePostgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dsn := os.Getenv("LOOM_TEST_PG")
	if dsn == "" {
		dsn = "postgres://postgres:mysecret@localhost:5432/postgres"
	}
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("held-resource tests need LOOM_TEST_PG: %v", err)
	}
	t.Cleanup(admin.Close)
	if err := admin.Ping(ctx); err != nil {
		t.Fatalf("held-resource tests need a live PostgreSQL server at LOOM_TEST_PG: %v", err)
	}
	name := "loom_resources_" + uuid.NewString()[:8]
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("dropping the test database: %v", err)
		}
	})
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Database = name
	cfg.MaxConns = 20
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}
