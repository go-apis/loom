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
