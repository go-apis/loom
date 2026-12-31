package loom

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
)

// beforeRead runs then once, before the first statement that reads the table.
type beforeRead struct {
	Storage
	table string
	then  func()
	once  sync.Once
}

func (s *beforeRead) read(sql string) {
	if regexp.MustCompile(`FROM ` + s.table + `\b`).MatchString(sql) {
		s.once.Do(s.then)
	}
}

func (s *beforeRead) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	s.read(sql)
	return s.Storage.Query(ctx, sql, args...)
}

func (s *beforeRead) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	s.read(sql)
	return s.Storage.QueryRow(ctx, sql, args...)
}

// tinRegistry is the service of jarRegistry in a build with another ledger.
func tinRegistry() *Registry {
	reg := jarRegistry()
	reg.Ledgers[0].Name = "Tins"
	return reg
}

// TestLedgerKept: a build that declares no ledger finds one of its service in the store, at whatever moment it comes.
func TestLedgerKept(t *testing.T) {
	w05Stores(t, func(t *testing.T, store string) {
		// A store and a function that opens a build of it.
		open := func(t *testing.T) func(*Registry) *Client {
			cfg := Config{}
			if store == "postgres" {
				cfg.DB = checkpointPG(t, nil)
			} else {
				cfg.SQLitePath = filepath.Join(t.TempDir(), "loom.db")
			}
			return func(reg *Registry) *Client {
				t.Helper()
				own := cfg
				own.Registry = reg
				c, err := New(own)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { c.Close(context.Background()) })
				if err := c.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				return c
			}
		}
		denies := func(ctx context.Context) context.Context {
			return WithLedgerGate(ctx, func(context.Context, LedgerAsk) error { return errors.New("no") })
		}
		get := func(ctx context.Context, c *Client, method, path string) (int, string) {
			rec := httptest.NewRecorder()
			c.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(ctx, method, path, nil))
			return rec.Code, rec.Body.String()
		}

		t.Run("what a service without one pays", func(t *testing.T) {
			build := open(t)
			c := build(&Registry{Service: "jars"})
			counted := &countedStorage{Storage: c.db}
			g02SetStorage(t, c, counted)
			looks := func() (n int) {
				for _, sql := range counted.take() {
					if strings.Contains(sql, "loom_ledger") {
						n++
					}
				}
				return n
			}
			check := func(when string, each int) {
				t.Helper()
				id := uuid.NewString()
				for _, path := range []string{"/entities/x", "/aggregates/x/" + id + "?namespace=eu", "/registry", "/health"} {
					get(denies(t.Context()), c, "GET", path)
				}
				if n := looks(); n > 0 {
					t.Errorf("%s: routes that show nothing of a ledger looked for one %d times", when, n)
				}
				for _, path := range []string{"/events", "/dead_letters", "/batches", "/batches/" + id + "/failures"} {
					if status, body := get(t.Context(), c, "GET", path); status != http.StatusOK || looks() > 0 {
						t.Errorf("%s: %s of an open mount: got %d %s, want it without a look for a ledger", when, path, status, body)
					}
					if status, body := get(denies(t.Context()), c, "GET", path); status != http.StatusOK {
						t.Errorf("%s: %s: got %d %s", when, path, status, body)
					}
					if n := looks(); n > each {
						t.Errorf("%s: %s looked for a ledger %d times, want at most %d", when, path, n, each)
					}
				}
				for _, method := range []string{"GET", "POST"} {
					for _, path := range []string{"/ledgers/balances", "/ledgers/pending", "/ledgers/overdrawn"} {
						if status, body := get(t.Context(), c, method, path); status != http.StatusNotFound || body != "404 page not found\n" {
							t.Errorf("%s: %s %s: got %d %s", when, method, path, status, body)
						}
					}
				}
				looks()
			}
			check("no ledger", 1)
			other := jarRegistry()
			other.Service = "others"
			build(other)
			check("one of another service", 2)

			gone, cancel := context.WithCancel(denies(t.Context()))
			cancel()
			if err := c.LedgerGateway().ReadsEvery(gone); err == nil {
				t.Error("a store that does not answer is taken for one without a ledger")
			}
			build(jarRegistry())
			if status, body := get(denies(t.Context()), c, "GET", "/events"); status != http.StatusForbidden {
				t.Errorf("one of this service: got %d %s", status, body)
			}
			counted.take()
			if kept, err := c.keepsLedgers(t.Context(), c.db); err != nil || !kept || looks() > 0 {
				t.Errorf("a ledger that was found: got %t, %v, want it without a statement", kept, err)
			}
		})

		// The ledger and its first transfer come after the request, and before the statement that reads them.
		for path, table := range map[string]string{
			"/events": "loom_events", "/events/stats": "loom_events", "/dead_letters": "loom_dead_letters", "/stats": "loom_dead_letters", "/batches": "loom_batches",
		} {
			for name, reg := range map[string]*Registry{"one": {Service: "jars"}, "one more": tinRegistry()} {
				t.Run(name+" that comes during "+path, func(t *testing.T) {
					build := open(t)
					c, came := build(reg), false
					g02SetStorage(t, c, &beforeRead{Storage: c.db, table: table, then: func() {
						came = true
						jars := build(jarRegistry())
						if err := jars.Dispatch(t.Context(), &jarPost{Namespace: "eu", TransferID: uuid.New(), Giver: uuid.New(), Jar: uuid.New(), Amount: 5}); err != nil {
							t.Error(err)
						}
					}})
					// who may read every account that the build declares
					gated := WithLedgerGate(t.Context(), func(_ context.Context, ask LedgerAsk) error {
						if slices.Contains(ask.Roles, roleOfNobody) {
							return errors.New("no")
						}
						return nil
					})
					status, body := get(gated, c, "GET", path)
					if !came || status != http.StatusForbidden || strings.Contains(body, "Jars") || strings.Count(body, "\n") != 1 {
						t.Errorf("got %d %s (the ledger came: %t), want 403 and nothing else", status, body, came)
					}
				})
			}
		}
	})
}
