// Package ledger provides the ledger command, for the loom binary and for an application.
package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"path/filepath"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
)

const usage = "ledger rebuild [--ledger NAME] [--total NAME] [--all] fills the yearly totals that were declared after transfers were posted"

// Run runs `ledger rebuild`. It fills the yearly totals that cannot be read yet, and prints
// one JSON line for each hundred accounts and one for each total that is done. Stopped at any
// moment, it goes on where it was when it is run again.
//
// It goes by what the store says, so it needs none of the service's code: without a client,
// --service names the service and --postgres (the PG environment) or --sqlite FILE the store.
func Run(ctx context.Context, client *loom.Client, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	if args[0] != "rebuild" {
		if args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
			_, err := fmt.Fprintln(out, usage)
			return err
		}
		return fmt.Errorf("ledger has no command %q: %s", args[0], usage)
	}
	fs := flag.NewFlagSet("ledger rebuild", flag.ContinueOnError)
	fs.SetOutput(out)
	var o loom.LedgerRebuildOptions
	fs.StringVar(&o.Ledger, "ledger", "", "the ledger (default all)")
	fs.StringVar(&o.Total, "total", "", "the total (default all)")
	fs.BoolVar(&o.All, "all", false, "write the totals again that are filled already, too")
	var service, sqlite string
	var postgres bool
	if client == nil {
		fs.StringVar(&service, "service", "", "the service")
		fs.StringVar(&sqlite, "sqlite", "", "its SQLite file, while the service is stopped")
		fs.BoolVar(&postgres, "postgres", false, "use the PostgreSQL of the PG environment variables")
	}
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("ledger rebuild takes no %q", fs.Arg(0))
	}
	if client == nil {
		if service == "" || (sqlite != "") == postgres {
			return errors.New("ledger rebuild requires --service and one of --sqlite FILE or --postgres")
		}
		cfg := loom.Config{Registry: &loom.Registry{Service: service}, Generation: -1}
		if postgres {
			pool, err := pgxpool.New(ctx, "")
			if err != nil {
				return errors.New("invalid PostgreSQL configuration")
			}
			defer pool.Close()
			cfg.DB = pool
		} else {
			path, err := filepath.Abs(sqlite)
			if err != nil {
				return err
			}
			cfg.SQLitePath = (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=rw"}).String()
		}
		c, err := loom.New(cfg)
		if err != nil {
			return err
		}
		defer c.Close(context.WithoutCancel(ctx))
		client = c
	}
	enc := json.NewEncoder(out)
	o.Progress = func(r loom.LedgerRebuild) error {
		if r.Done || r.Accounts%100 == 0 {
			return enc.Encode(r)
		}
		return nil
	}
	_, err := client.RebuildLedgers(ctx, o)
	return err
}
