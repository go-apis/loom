// Package e2e holds Loom's integration tests, and the store fixture they
// share with the runtime's own held-resource tests. It must not import loom:
// tests inside that package use it too.
package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ResourceStore is an empty store of a test's own. One of DB and SQLitePath
// is set, once it is open.
type ResourceStore struct {
	DB         *pgxpool.Pool
	SQLitePath string

	postgres bool // what Own opens
}

// ResourceStores runs test as the subtests "postgres" and "sqlite". Unlike
// loomtest.Postgres it never skips: a PostgreSQL server that cannot
// be reached fails the test. LOOM_TEST_STORE=sqlite asks for SQLite alone.
func ResourceStores(t *testing.T, test func(*testing.T, ResourceStore)) {
	t.Helper()
	if os.Getenv("LOOM_TEST_STORE") != "sqlite" {
		t.Run("postgres", func(t *testing.T) { test(t, ResourceStore{DB: resourcePostgres(t)}) })
	}
	t.Run("sqlite", func(t *testing.T) {
		test(t, ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")})
	})
}

// ParallelResourceStores is ResourceStores for a test that mostly waits. It
// runs beside other tests, and its two stores beside each other. The store
// it hands out is not open yet: each independent case calls Own.
func ParallelResourceStores(t *testing.T, test func(*testing.T, ResourceStore)) {
	t.Helper()
	t.Parallel()
	if os.Getenv("LOOM_TEST_STORE") != "sqlite" {
		t.Run("postgres", func(t *testing.T) { t.Parallel(); test(t, ResourceStore{postgres: true}) })
	}
	t.Run("sqlite", func(t *testing.T) { t.Parallel(); test(t, ResourceStore{}) })
}

// ownPostgres bounds the databases that Own has open. Each has at most
// ownConns connections and one that creates or drops it, so all of them stay
// far below the server's limit, which other test binaries share.
var ownPostgres = make(chan struct{}, 12)

const ownConns = 6

// ownSQLite bounds the files likewise. Each commit waits for the disk, and
// too many at once make every case slow.
var ownSQLite = make(chan struct{}, 14)

// Postgres reports that the store is, or once it is open will be, PostgreSQL.
func (s ResourceStore) Postgres() bool { return s.postgres || s.DB != nil }

// Own opens an empty store that no other case uses. Call it once the case
// runs in parallel, never from the parent of parallel cases.
func (s ResourceStore) Own(t *testing.T) ResourceStore {
	t.Helper()
	if !s.postgres {
		ownSQLite <- struct{}{}
		t.Cleanup(func() { <-ownSQLite })
		return ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
	}
	ownPostgres <- struct{}{}
	t.Cleanup(func() { <-ownPostgres }) // after the database is dropped
	return ResourceStore{DB: newPostgres(t, ownConns)}
}

// Another opens one more empty store of the same kind, for a test that lends
// a few of them to many short cases. The caller bounds how many it opens.
func (s ResourceStore) Another(t *testing.T) ResourceStore {
	t.Helper()
	if !s.Postgres() {
		return ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
	}
	return ResourceStore{DB: newPostgres(t, 4)}
}

// BenchmarkStore opens an empty store, "postgres" or "sqlite", for a benchmark.
func BenchmarkStore(b *testing.B, store string) ResourceStore {
	b.Helper()
	if store == "sqlite" {
		return ResourceStore{SQLitePath: filepath.Join(b.TempDir(), "loom.db")}
	}
	return ResourceStore{DB: newPostgres(b, 20)}
}

func resourcePostgres(t *testing.T) *pgxpool.Pool { t.Helper(); return newPostgres(t, 20) }

func newPostgres(t testing.TB, conns int32) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("LOOM_TEST_PG")
	if dsn == "" {
		dsn = "postgres://postgres:mysecret@localhost:5432/postgres"
	}
	// admin has a connection only while it runs. A server that cannot be
	// reached fails the test: these tests never skip.
	admin := func(ctx context.Context, sql string) error {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			return fmt.Errorf("held-resource tests need a live PostgreSQL server at LOOM_TEST_PG: %w", err)
		}
		defer conn.Close(context.WithoutCancel(ctx))
		_, err = conn.Exec(ctx, sql)
		return err
	}
	name := "loom_resources_" + uuid.NewString()[:8]
	if err := admin(t.Context(), "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := admin(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("dropping the test database: %v", err)
		}
	})
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Database = name
	cfg.MaxConns = conns
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}
