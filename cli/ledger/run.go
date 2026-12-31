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
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
)

const usage = `ledger verify                                           compare the log, the entries, the balances and the yearly totals
ledger rebuild [--ledger NAME] [--total NAME] [--all] [--drop-lost]
                                                        write again what differs, and fill totals that were declared later
ledger balances                                         what each account has
ledger pending [--older-than 36h]                       the transfers that have neither settled nor failed
ledger overdrawn                                        the accounts with less available than their minimum`

// Run runs a command of `ledger`. balances, pending and overdrawn only read, and print one JSON line for
// each that there is, with its amounts as strings of digits in the smallest part, and the scale that the store has for
// them (loom.AccountBalance).
//
// verify only reads too (loom.Client.VerifyLedgers). It prints one JSON line for each difference and one at the
// end with what it has compared, and its error is loom.ErrLedgerDiffers if there was any.
//
// rebuild writes again what differs, and fills the yearly totals that cannot be read yet (loom.Client.RebuildLedgers).
// It prints one JSON line once the accounts that differ are held, one for each hundred accounts, and one for each ledger or
// total that is done. Stopped at any moment, it goes on where it was when it is run again.
//
// It goes by what the store says, so it needs none of the service's code: without a client,
// --service names the service and --postgres (the PG environment) or --sqlite FILE the store.
func Run(ctx context.Context, client *loom.Client, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	what := args[0]
	switch what {
	case "verify", "rebuild", "balances", "pending", "overdrawn":
	default:
		if args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
			_, err := fmt.Fprintln(out, usage)
			return err
		}
		return fmt.Errorf("ledger has no command %q: %s", what, usage)
	}
	fs := flag.NewFlagSet("ledger "+what, flag.ContinueOnError)
	fs.SetOutput(out)
	var o loom.LedgerRebuildOptions
	var olderThan time.Duration
	switch what {
	case "rebuild":
		fs.StringVar(&o.Ledger, "ledger", "", "the ledger (default all)")
		fs.StringVar(&o.Total, "total", "", "the total (default all)")
		fs.BoolVar(&o.All, "all", false, "write the totals again that are right already, too")
		fs.BoolVar(&o.DropLost, "drop-lost", false, "remove entries of transfers that are gone from the log, which has no event with their id: these can then be posted again")
	case "pending":
		fs.DurationVar(&olderThan, "older-than", 0, "only those that were recorded so long ago or before, such as 36h")
	}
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
		return fmt.Errorf("ledger %s takes no %q", what, fs.Arg(0))
	}
	if client == nil {
		if service == "" || (sqlite != "") == postgres {
			return fmt.Errorf("ledger %s requires --service and one of --sqlite FILE or --postgres", what)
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
			mode := "mode=rw"
			if what == "verify" {
				mode = "mode=ro"
			}
			cfg.SQLitePath = (&url.URL{Scheme: "file", Path: path, RawQuery: mode}).String()
		}
		c, err := loom.New(cfg)
		if err != nil {
			return err
		}
		defer c.Close(context.WithoutCancel(ctx))
		client = c
	}
	enc := json.NewEncoder(out)
	const page = 1000
	switch what {
	case "verify":
		proof, err := client.VerifyLedgers(ctx, func(d loom.LedgerDifference) error { return enc.Encode(d) })
		if err != nil && !errors.Is(err, loom.ErrLedgerDiffers) {
			return err
		}
		return errors.Join(enc.Encode(proof), err)
	case "balances":
		return each(enc, func(after loom.AccountBalance) ([]loom.AccountBalance, error) {
			return client.AccountBalances(ctx, after, page)
		})
	case "overdrawn":
		return each(enc, func(after loom.OverdrawnAccount) ([]loom.OverdrawnAccount, error) {
			return client.OverdrawnAccounts(ctx, after, page)
		})
	case "pending":
		return each(enc, func(after loom.PendingTransfer) ([]loom.PendingTransfer, error) {
			return client.PendingTransfers(ctx, olderThan, after.GlobalSeq, page)
		})
	}
	o.Progress = func(r loom.LedgerRebuild) error {
		if r.Done || r.Accounts%100 == 0 {
			return enc.Encode(r)
		}
		return nil
	}
	_, err := client.RebuildLedgers(ctx, o)
	return err
}

// each prints all pages of a list. A page goes on after the last line of the one before, so it is
// never read twice.
func each[T any](enc *json.Encoder, read func(after T) ([]T, error)) error {
	var after T
	for {
		page, err := read(after)
		if err != nil || len(page) == 0 {
			return err
		}
		for _, line := range page {
			if err := enc.Encode(line); err != nil {
				return err
			}
		}
		after = page[len(page)-1]
	}
}
