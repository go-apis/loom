package loom

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/go-apis/loom/internal/postgres"
	sqlitedialect "github.com/go-apis/loom/internal/sqlite"
)

// TestAHalfMadeLedger: the first Migrate of a ledger makes one table after the other. At each point between two of them, and for as long
// as it stays there, a service without a ledger works as if there were none, and the one that declares it is told to run Migrate.
func TestAHalfMadeLedger(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		own, clock := store.Own(t), faultschedule.NewClock(timerTestStart)
		alone := openTimerTest(t, timerConfig(own), clock)
		cfg := timerConfig(own)
		cfg.Registry = lawRegistry("books", &ledgerlaws.Rules{})
		books, err := newSimulatedClient(cfg, clock)
		if err != nil {
			t.Fatal(err)
		}
		bad := &timerNote{CommandBase: CommandBase{uuid.New(), "ns"}, Name: "x"}
		timerNotes.Store(bad.AggregateID, func(string) error { return errors.New("scripted") })
		t.Cleanup(func() { timerNotes.Delete(bad.AggregateID) })
		nobody := WithLedgerGate(t.Context(), func(context.Context, LedgerAsk) error { return errors.New("no") })

		ddl := sqlitedialect.LedgerDDL + sqlitedialect.LedgerTotalDDL
		if own.Postgres() {
			ddl = postgres.LedgerDDL + postgres.LedgerTotalDDL
		}
		for _, stmt := range ddlStatements(ddl) {
			if _, err := alone.db.Exec(t.Context(), stmt); err != nil {
				t.Fatal(err)
			}
			at, _, _ := strings.Cut(stmt, "(")
			works := func(what string, err error) {
				t.Helper()
				if err != nil {
					t.Errorf("after %s: %s: %v", at, what, err)
				}
			}
			one, err := newSimulatedClient(timerConfig(own), clock) // a process that knows nothing of its store yet
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range []*Client{alone, one} {
				note := &timerNote{CommandBase: CommandBase{uuid.New(), "ns"}, Name: "x"}
				works("dispatch", c.Dispatch(t.Context(), note))
				batch, err := c.EnqueueBatch(t.Context(), "ns", []Command{bad})
				works("a batch", err)
				_, err = c.batchStep(t.Context())
				works("a batch", err)
				failed, err := c.BatchFailures(t.Context(), batch)
				if works("failures of a batch", err); len(failed) != 1 {
					t.Errorf("after %s: %d failures of a batch, want 1", at, len(failed))
				}
				_, err = c.PreviewDeleteStream(t.Context(), "ns", note.AggregateID)
				works("preview a delete", err)
				_, err = c.DeleteStream(t.Context(), "ns", note.AggregateID)
				works("delete", err)
				for path, want := range map[string]int{
					"GET /stats": 200, "GET /events": 200, "GET /dead_letters": 200, "GET /batches/" + batch.String() + "/failures": 200, "POST /effects/resolve": 0,
					"GET /ledgers/balances": 404, "GET /ledgers/pending": 404, "GET /ledgers/overdrawn": 404,
				} {
					method, path, _ := strings.Cut(path, " ")
					var said [2]int
					for i, ctx := range []context.Context{t.Context(), nobody} {
						rec := httptest.NewRecorder()
						body := `{"event_id":"` + uuid.NewString() + `","reactor":"none","command_index":0,"resolution":"done","reason":"x"}`
						c.HTTPHandler().ServeHTTP(rec, httptest.NewRequestWithContext(operator(ctx, "ada"), method, path, strings.NewReader(body)))
						if said[i] = rec.Code; want != 0 && rec.Code != want || rec.Code >= 500 {
							t.Errorf("after %s: %s %s: %d %s", at, method, path, rec.Code, rec.Body)
						}
					}
					if said[0] != said[1] {
						t.Errorf("after %s: %s %s: %d, and %d behind Protect", at, method, path, said[0], said[1])
					}
				}
				_, err = c.Reset(t.Context())
				works("reset", err)
			}
			for what, ask := range map[string]func() error{
				"verify": func() error {
					_, err := books.VerifyLedgers(t.Context(), func(LedgerDifference) error { return nil })
					return err
				},
				"rebuild": func() error { _, err := books.RebuildLedgers(t.Context(), LedgerRebuildOptions{}); return err },
				"pending": func() error { _, err := books.PendingTransfers(t.Context(), time.Hour, 0, 10); return err },
				"post": func() error {
					return books.Dispatch(t.Context(), &lawGive[lawCash]{Namespace: "ns", TransferID: uuid.New(), Maker: uuid.New(), Hand: uuid.New(), Amount: 5, Unit: "EUR", Note: "x"})
				},
			} {
				err := ask()
				if what == "pending" && err == nil {
					continue // its table is there, and nothing waits
				}
				if err == nil || !strings.Contains(err.Error(), "Migrate") && !strings.Contains(err.Error(), "the store has no ledger of service books") {
					t.Errorf("after %s: %s: %v, want to be told that the ledger is not there", at, what, err)
				}
			}
		}
		if err := books.Migrate(context.WithValue(t.Context(), workflowMigrationKey{}, true)); err != nil {
			t.Fatal(err)
		}
		halfGives(t, books)
	})
}

// halfGives posts a transfer, which verify finds as it should be.
func halfGives(t *testing.T, c *Client) {
	t.Helper()
	if err := c.Dispatch(t.Context(), &lawGive[lawCash]{Namespace: "ns", TransferID: uuid.New(), Maker: uuid.New(), Hand: uuid.New(), Amount: 5, Unit: "EUR", Note: "x"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.VerifyLedgers(t.Context(), func(d LedgerDifference) error { t.Errorf("verify found %+v", d); return nil }); err != nil {
		t.Error(err)
	}
}

// TestAHalfMadeTotal: the first yearly total of a ledger that is in use. Until Migrate has made all three of its tables, both builds post and
// reset as before. Verify finds nothing wrong: it is an error that names the table which is not there.
func TestAHalfMadeTotal(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		own, clock := store.Own(t), faultschedule.NewClock(timerTestStart)
		build := func(rules *ledgerlaws.Rules) *Client {
			cfg := timerConfig(own)
			cfg.Registry = lawRegistry("books", rules)
			c, err := newSimulatedClient(cfg, clock)
			if err != nil {
				t.Fatal(err)
			}
			return c
		}
		migrating := context.WithValue(t.Context(), workflowMigrationKey{}, true)
		older := build(&ledgerlaws.Rules{})
		if err := older.Migrate(migrating); err != nil {
			t.Fatal(err)
		}
		newer := build(&ledgerlaws.Rules{Totals: []ledgerlaws.Total{{Ledger: "Cash", Name: "given", On: "hand", Zone: "UTC", Step: "settled", Transfers: []string{"Give"}}}})
		ddl := sqlitedialect.LedgerTotalDDL
		if own.Postgres() {
			ddl = postgres.LedgerTotalDDL
		}
		for _, stmt := range ddlStatements(ddl) {
			if _, err := older.db.Exec(t.Context(), stmt); err != nil {
				t.Fatal(err)
			}
			at, _, _ := strings.Cut(stmt, "(")
			for name, c := range map[string]*Client{"older": older, "newer": newer} {
				if err := c.Dispatch(t.Context(), &lawGive[lawCash]{Namespace: "ns", TransferID: uuid.New(), Maker: uuid.New(), Hand: uuid.New(), Amount: 5, Unit: "EUR", Note: "x"}); err != nil {
					t.Errorf("after %s: the %s build posts: %v", at, name, err)
				}
				_, err := c.VerifyLedgers(t.Context(), func(d LedgerDifference) error { t.Errorf("after %s: the %s build finds %+v", at, name, d); return nil })
				if err != nil && !(missingTable(err) && strings.Contains(err.Error(), "loom_ledger_total")) {
					t.Errorf("after %s: the %s build verifies: %v", at, name, err)
				}
				if _, err := c.Reset(t.Context()); err != nil {
					t.Errorf("after %s: the %s build resets: %v", at, name, err)
				}
				if n := countResource(t, c, `SELECT (SELECT count(*) FROM loom_events)+(SELECT count(*) FROM loom_ledger_entries)+(SELECT count(*) FROM loom_ledger_balances)`); n != 0 {
					t.Errorf("after %s: the reset left %d rows", at, n)
				}
			}
		}
		if err := newer.Migrate(migrating); err != nil {
			t.Fatal(err)
		}
		halfGives(t, newer)
	})
}
