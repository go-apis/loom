package loom

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Readiness is whether this instance can work with its store. Lag, a stalled
// runner and checks that are off or failed on the side are advice.
func TestProductGapG17(t *testing.T) {
	const runner = "projection:Notes"
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		open := func(t *testing.T, service string, health StorageHealthConfig, fold func(EntityState, *Event) error) *Client {
			t.Helper()
			reg := snapshotDispatchRegistry(0)
			reg.Service = service
			if fold != nil {
				reg.Projections[0].Fold = fold
			}
			c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg, Generation: -1, StorageHealth: health})
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			return c
		}
		note := func(t *testing.T, c *Client) {
			t.Helper()
			if err := c.Dispatch(t.Context(), &plannedCmd{CommandBase: CommandBase{AggregateID: uuid.New(), Namespace: "ns"}}); err != nil {
				t.Fatal(err)
			}
		}
		// start runs c's background work until the subtest ends.
		start := func(t *testing.T, c *Client) {
			t.Helper()
			if err := c.Start(t.Context(), 10*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = c.Close(context.Background()) }) // the test's context has ended
		}
		await := func(t *testing.T, c *Client, done func(HealthReport) bool) HealthReport {
			t.Helper()
			for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				d := c.Health(t.Context())
				if done(d) {
					return d
				}
				if time.Now().After(deadline) {
					t.Fatalf("health never got there: %+v", d)
				}
			}
		}
		check := func(t *testing.T, r Readiness, name string) HealthCheck {
			t.Helper()
			i := slices.IndexFunc(r.Checks, func(k HealthCheck) bool { return k.Name == name })
			if i < 0 {
				t.Fatalf("no %s check in %+v", name, r.Checks)
			}
			return r.Checks[i]
		}
		get := func(t *testing.T, c *Client, path string, want int) map[string]any {
			t.Helper()
			w := httptest.NewRecorder()
			c.HTTPHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
			var body map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != want {
				t.Fatalf("GET %s = %d %s, want %d", path, w.Code, w.Body, want)
			}
			return body
		}

		t.Run("healthy with optional checks off", func(t *testing.T) {
			c := open(t, "healthy", StorageHealthConfig{}, nil)
			d := c.Health(t.Context())
			if !d.Ready || d.State != "ready" || len(d.Actions) != 0 || d.Stalled == nil || len(d.Stalled) != 0 {
				t.Fatalf("health = %+v", d)
			}
			if got := check(t, d.Readiness, "storage"); got.State != "off" || got.Required || got.Err != nil {
				t.Errorf("storage check = %+v", got)
			}
			for _, name := range []string{"runners", "effects"} {
				if got := check(t, d.Readiness, name); got.State != "ok" || !got.Required {
					t.Errorf("%s check = %+v", name, got)
				}
			}
			if body := get(t, c, "/readiness", http.StatusOK); body["ready"] != true {
				t.Errorf("readiness = %v", body)
			}
		})

		t.Run("transient lag", func(t *testing.T) {
			c := open(t, "lag", StorageHealthConfig{}, nil)
			note(t, c)
			d := c.Health(t.Context())
			if !d.Ready || d.State != "warning" || len(d.Stalled) != 0 || len(d.Actions) != 1 || !strings.Contains(d.Actions[0], "catch-up") {
				t.Fatalf("health behind = %+v", d)
			}
			if r := d.Runners[0]; *r.Lag != 1 || r.Stalled || r.BehindSince == nil || r.StalledSince != nil {
				t.Errorf("runner behind = %+v", r)
			}
			get(t, c, "/readiness", http.StatusOK)
			start(t, c)
			await(t, c, func(d HealthReport) bool { return d.Ready && d.State == "ready" })
		})

		t.Run("stalled runner", func(t *testing.T) {
			c := open(t, "stall", StorageHealthConfig{}, func(EntityState, *Event) error { return errors.New("cannot fold") })
			note(t, c)
			start(t, c)
			d := await(t, c, func(d HealthReport) bool { return len(d.Stalled) > 0 })
			if !d.Ready || d.State != "warning" || !slices.Equal(d.Stalled, []string{runner}) || len(d.Actions) != 1 || !strings.Contains(d.Actions[0], "stalled") {
				t.Fatalf("health stalled = %+v", d)
			}
			if r := d.Runners[0]; !r.Stalled || r.StalledSince == nil || r.FailingSeq == 0 || !strings.Contains(r.LastError, "cannot fold") {
				t.Errorf("runner stalled = %+v", r)
			}
			if body := get(t, c, "/readiness", http.StatusOK); len(body["stalled"].([]any)) != 1 {
				t.Errorf("readiness = %v", body)
			}
		})

		t.Run("optional check fails", func(t *testing.T) {
			c := open(t, "optional", StorageHealthConfig{Interval: time.Hour}, nil)
			cause := errors.New("scan refused")
			c.db = failingScan{c.db, cause}
			// The second report does not scan again, and still has the cause.
			for range 2 {
				d := c.Health(t.Context())
				got := check(t, d.Readiness, "storage")
				if !d.Ready || d.State != "unknown" || got.State != "failed" || got.Required || !errors.Is(got.Err, cause) || got.Error != cause.Error() {
					t.Fatalf("health = %+v", d)
				}
			}
		})

		t.Run("unreachable store", func(t *testing.T) {
			var c *Client
			if store.DB == nil {
				c = open(t, "gone", StorageHealthConfig{}, nil)
				if err := c.db.(*sqliteStorage).db.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				l, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				addr := l.Addr().String()
				l.Close()
				pool, err := pgxpool.New(t.Context(), "postgres://nobody:hidden@"+addr+"/none?sslmode=disable")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(pool.Close)
				reg := snapshotDispatchRegistry(0)
				reg.Service = "gone"
				c = openResourceTest(t, Config{DB: pool, Registry: reg, Generation: -1})
			}
			d := c.Health(t.Context())
			if d.Ready || d.State != "unknown" || d.Stalled != nil || d.Runners != nil || d.FailedEffects != nil || len(d.Actions) != 2 {
				t.Fatalf("health = %+v", d)
			}
			for _, name := range []string{"runners", "effects"} {
				got := check(t, d.Readiness, name)
				if got.State != "failed" || got.Err == nil || got.Error != got.Err.Error() || strings.Contains(got.Error, "hidden") {
					t.Fatalf("%s check = %+v", name, got)
				}
				var dial *net.OpError
				if store.DB != nil && !errors.As(got.Err, &dial) {
					t.Errorf("%s check lost its cause: %v", name, got.Err)
				}
				if store.DB == nil && got.Error != "sql: database is closed" {
					t.Errorf("%s check lost its cause: %v", name, got.Err)
				}
			}
			body := get(t, c, "/readiness", http.StatusServiceUnavailable)
			if first := body["checks"].([]any)[0].(map[string]any); body["ready"] != false || first["error"] == "" || first["error"] == nil {
				t.Errorf("readiness = %v", body)
			}
			if body := get(t, c, "/health", http.StatusOK); body["ready"] != false {
				t.Errorf("health = %v", body)
			}
		})
	})

	// A store that answers without Loom's tables cannot serve either.
	t.Run("unmigrated store", func(t *testing.T) {
		c := openResourceTest(t, Config{SQLitePath: filepath.Join(t.TempDir(), "loom.db"), Registry: snapshotDispatchRegistry(0), Generation: -1})
		if r := c.Readiness(t.Context()); r.Ready || !strings.Contains(r.Checks[0].Error, "loom_events") {
			t.Fatalf("readiness = %+v", r)
		}
	})
}

// failingScan refuses the storage scan alone.
type failingScan struct {
	Storage
	err error
}

func (s failingScan) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	if strings.Contains(sql, "loom_event_archive") {
		return nil, s.err
	}
	return s.Storage.Query(ctx, sql, args...)
}
