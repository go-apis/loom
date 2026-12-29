package ledger_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/cli/ledger"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/books"
	booksgen "github.com/go-apis/loom/internal/e2e/books/loomgen"
)

func open(t *testing.T, store e2e.ResourceStore, reg *loom.Registry) *loom.Client {
	t.Helper()
	c, err := loom.New(loom.Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(context.Background()) })
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

// paid is a store in which so many workers were paid 5 before the totals were declared, and a
// client of a build that declares them.
func paid(t *testing.T, store e2e.ResourceStore, workers int) (c *loom.Client, one loom.TotalQuery) {
	t.Helper()
	before := books.NewRegistry()
	before.Ledgers[3].Totals = nil
	old := open(t, store, before)
	at := time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC)
	var cmds []loom.Command
	for range workers {
		worker := booksgen.WagesWorker(uuid.New())
		cmds = append(cmds, &booksgen.PostBonus{Namespace: "eu", TransferID: uuid.New(), Employer: booksgen.WagesEmployer(uuid.New()), Worker: worker, Amount: 5, Unit: "USD", At: at})
		one = loom.TotalQuery{Namespace: "eu", Account: worker, Total: "earned", Unit: "USD", Year: 2025}
	}
	if err := old.Dispatch(t.Context(), cmds...); err != nil {
		t.Fatal(err)
	}
	return open(t, store, books.NewRegistry()), one
}

// closedPipe is an output that fails, and keeps what was written to it.
type closedPipe struct{ bytes.Buffer }

var errPipe = errors.New("the pipe is closed")

func (w *closedPipe) Write(p []byte) (int, error) {
	w.Buffer.Write(p)
	return 0, errPipe
}

func line(total string, accounts int, done bool) string {
	return fmt.Sprintf(`{"ledger":"Wages","total":%q,"accounts":%d,"done":%v}`+"\n", total, accounts, done)
}

// TestLedgerRebuildStopped stops it after a hundred accounts. The next run does the one that is
// left.
func TestLedgerRebuildStopped(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c, one := paid(t, store.Own(t), 101)
		var pipe closedPipe
		if err := ledger.Run(t.Context(), c, []string{"rebuild", "--total", "earned"}, &pipe); !errors.Is(err, errPipe) || pipe.String() != line("earned", 100, false) {
			t.Fatalf("got %v, %s", err, pipe.String())
		}
		var not *loom.TotalNotFilledError
		if _, err := c.Total(t.Context(), one); !errors.As(err, &not) {
			t.Errorf("stopped half way: %v", err)
		}
		var out bytes.Buffer
		if err := ledger.Run(t.Context(), c, []string{"rebuild", "--total", "earned"}, &out); err != nil || out.String() != line("earned", 1, true) {
			t.Errorf("the second run: %v, %s", err, out.String())
		}
		if got, err := c.Total(t.Context(), one); err != nil || got.Net != 5 {
			t.Errorf("filled: %v, %v", got, err)
		}
	})
}

func TestLedgerRebuild(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c, one := paid(t, store.Own(t), 3)
		run := func(want string, args ...string) {
			t.Helper()
			var out bytes.Buffer
			if err := ledger.Run(t.Context(), c, append([]string{"rebuild"}, args...), &out); err != nil || out.String() != want {
				t.Errorf("%v printed\n%s%v\nwant\n%s", args, out.String(), err, want)
			}
		}
		var not *loom.TotalNotFilledError
		if _, err := c.Total(t.Context(), one); !errors.As(err, &not) {
			t.Fatalf("before it is filled: %v", err)
		}
		run(line("earned", 3, true), "--ledger", "Wages", "--total", "earned")
		if got, err := c.Total(t.Context(), one); err != nil || got.Net != 5 {
			t.Errorf("filled: %v, %v", got, err)
		}
		run(line("earned", 0, true) + line("paid", 3, true))
		run(line("earned", 0, true) + line("paid", 0, true))
		run(line("earned", 3, true), "--total=earned", "--all")

		for want, args := range map[string][]string{
			"ledger rebuild [--ledger NAME]": nil,
			`no command "verify"`:            {"verify"},
			`takes no "now"`:                 {"rebuild", "now"},
			"no such total":                  {"rebuild", "--total", "earnings"},
			"not defined: -service":          {"rebuild", "--service", "Books"},
		} {
			if err := ledger.Run(t.Context(), c, args, io.Discard); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%v: got %v, want an error with %q", args, err, want)
			}
		}
		for _, args := range [][]string{{"help"}, {"rebuild", "-h"}} {
			var out bytes.Buffer
			if err := ledger.Run(t.Context(), c, args, &out); err != nil || !strings.Contains(out.String(), "-total") {
				t.Errorf("%v: %v, %s", args, err, out.String())
			}
		}
	})
}

// TestLedgerLists: balances, pending and overdrawn print a line for each that there is, with the
// client of the service and as the loom binary does.
func TestLedgerLists(t *testing.T) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		store = store.Own(t)
		c := open(t, store, books.NewRegistry())
		customer, org := uuid.New(), uuid.New()
		bought := &booksgen.PostPurchase{Namespace: "eu", TransferID: uuid.New(), Customer: booksgen.CreditsCustomer(customer), Amount: 9007199254740993}
		waits := &booksgen.PostPay{Namespace: "eu", TransferID: uuid.New(), Org: booksgen.PayoutsOrg(org), Payee: booksgen.PayoutsPayee(uuid.New()), Amount: 9007199254740993, Unit: "USD", PaymentID: uuid.New()}
		if err := c.Dispatch(t.Context(), bought, waits); err != nil {
			t.Fatal(err)
		}
		// the store keeps the minimum of the newest build
		higher := books.NewRegistry()
		for _, l := range higher.Ledgers {
			for i := range l.Accounts {
				if l.Name == "Payouts" && l.Accounts[i].Name == "org" {
					l.Accounts[i].Min = new(int64(0))
				}
			}
		}
		open(t, store, higher)
		for _, bound := range []bool{true, false} {
			run := func(service string, args ...string) (string, error) {
				t.Helper()
				client := c
				if !bound {
					if store.Postgres() {
						return "", errors.New("skipped") // it reads the environment, see TestLedgerRebuildAlone
					}
					client, args = nil, append(args, "--service", service, "--sqlite", store.SQLitePath)
				}
				var out bytes.Buffer
				err := ledger.Run(t.Context(), client, args, &out)
				return out.String(), err
			}
			if !bound && store.Postgres() {
				continue
			}
			for what, want := range map[string]struct {
				lines int
				text  string
			}{
				"balances":                {4, `"available":"9007199254740993","balance":"9007199254740993","pending_in":"0","pending_out":"0"}`},
				"pending":                 {1, `"amount":"9007199254740993"`},
				"pending --older-than=1h": {0, ""},
				"overdrawn":               {1, `"available":"-9007199254740993","balance":"-9007199254740993","min":"0"`},
			} {
				got, err := run(c.Registry().Service, strings.Fields(what)...)
				if err != nil || strings.Count(got, "\n") != want.lines || !strings.Contains(got, want.text) {
					t.Errorf("%s printed\n%s%v\nwant %d lines with %s", what, got, err, want.lines, want.text)
				}
				if !bound {
					if got, err := run("boks", strings.Fields(what)...); err == nil || !strings.Contains(err.Error(), "no ledger of service boks") {
						t.Errorf("%s of another service: %v\n%s", what, err, got)
					}
				}
			}
		}
	})
}

// TestLedgerRebuildAlone runs it as the loom binary does, which has none of the service's code.
func TestLedgerRebuildAlone(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		c, one := paid(t, store, 3)
		args := []string{"rebuild", "--service", c.Registry().Service}
		if !store.Postgres() {
			args = append(args, "--sqlite", store.SQLitePath)
		} else {
			cfg := store.DB.Config().ConnConfig
			t.Setenv("PGHOST", cfg.Host)
			t.Setenv("PGPORT", strconv.Itoa(int(cfg.Port)))
			t.Setenv("PGUSER", cfg.User)
			t.Setenv("PGPASSWORD", cfg.Password)
			t.Setenv("PGDATABASE", cfg.Database)
			args = append(args, "--postgres")
		}
		var out bytes.Buffer
		if err := ledger.Run(t.Context(), nil, args, &out); err != nil || strings.Count(out.String(), `"accounts":3,"done":true`) != 2 {
			t.Fatalf("%v\n%s", err, out.String())
		}
		if got, err := c.Total(t.Context(), one); err != nil || got.Net != 5 {
			t.Errorf("filled: %v, %v", got, err)
		}
		args[2] = "Boks"
		if err := ledger.Run(t.Context(), nil, args, io.Discard); err == nil || !strings.Contains(err.Error(), "no such total of service Boks") {
			t.Errorf("another service: %v", err)
		}
	})
	missing := filepath.Join(t.TempDir(), "none.db")
	for _, args := range [][]string{
		{"rebuild"}, {"rebuild", "--service", "Books"}, {"rebuild", "--sqlite", missing}, {"rebuild", "--service", "Books", "--sqlite", missing, "--postgres"},
	} {
		if err := ledger.Run(t.Context(), nil, args, io.Discard); err == nil || !strings.Contains(err.Error(), "requires --service and one of") {
			t.Errorf("%v: %v", args, err)
		}
	}
	if err := ledger.Run(t.Context(), nil, []string{"rebuild", "--service", "Books", "--sqlite", missing}, io.Discard); err == nil {
		t.Error("it made a new store")
	}
	if left, _ := filepath.Glob(missing + "*"); len(left) > 0 {
		t.Errorf("it left %v", left)
	}
}
