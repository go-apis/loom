package main

import (
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/status"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/providers/gkms"
)

const rewrapHelp = `usage: loom rewrap (--db DSN | --sqlite FILE) (--from-local HEX | --from-kms KEY) (--to-local HEX | --to-kms KEY) [--dry-run]

Wraps the stored data keys of all services in the store with a new key, in place. Sealed data stays as it is.

  --db DSN          PostgreSQL
  --sqlite FILE     an existing SQLite file
  --from-local HEX  the old master key, 64 hex characters
  --from-kms KEY    the old Cloud KMS key: projects/P/locations/L/keyRings/R/cryptoKeys/K
  --to-local HEX    the new master key
  --to-kms KEY      the new Cloud KMS key
  --dry-run         count the data keys under each key, and change nothing

It reports how many data keys it has rewrapped, how many were on the new key already, how many were gone meanwhile (shredded
or replaced), and whether one failed. It stops at the first failure and keeps what is done. A second run changes only what
came since. A data key that is made or replaced during a run may be found only by the next one.

A rewrap alone is not safe while services run: an instance that has only the old key cannot open what is moved. Either stop all
that uses the store, or go in this order, in which no instance meets a data key that it cannot open:

  1. Make the new key, and give the service the right to encrypt and decrypt with it.
  2. Deploy with the old key first and the new one second: loom.MultiKeys(old, new), or gkms.NewMulti. New data keys still go
     under the old one, and every instance opens both. Without this step an instance that has the old key alone could not
     open what its neighbour just made, nor could any after a rollback.
  3. When no instance of before step 2 is left: deploy with the new key first and the old one second.
  4. When no instance of before step 3 is left, of any service in the store: loom rewrap, with --dry-run first. Then --dry-run
     once more: it must find nothing under the old key.
  5. Deploy with the new key alone. After some time disable the old key, and do not destroy it yet: backups need it.

To go back, deploy what the step before had, one step at a time, and wait until no instance of the later one is left:

  from 1  nothing uses the new key yet
  from 2  the old key alone, if no instance of step 3 has run
  from 3  the old key first and the new one second, and not the old key alone
  from 4  nothing to undo, as every instance opens both. After a deploy of step 2, do steps 3 and 4 again
  from 5  enable the old key, then both keys again, the new one first

After step 3 the old key alone is safe again only once a rewrap from the new key to the old one has moved the data keys back.

Calls to KMS: for each data key a rewrap makes 2. A --dry-run makes 1 for one under the old key, and 2 for one that is on the new
key. So step 4 with its two dry runs takes 5 for each that it moves, 6 for each that was on the new key before, and 1 more if it
moves any, to check the new key. From step 3 until a data key is moved, each instance that opens it makes 2 instead of 1.

The runbook is docs/notes/key-move.md in https://github.com/go-apis/loom.
`

// rewrapFlags are the arguments of loom rewrap.
type rewrapFlags struct {
	dsn, sqlite, fromLocal, fromKMS, toLocal, toKMS string
	dry                                             bool
}

// parseRewrap reads the arguments. It answers flag.ErrHelp if they ask for help, and no error of its own has a value of one.
func parseRewrap(args []string) (f rewrapFlags, err error) {
	fs := flag.NewFlagSet("rewrap", flag.ContinueOnError)
	fs.SetOutput(io.Discard) // flag errors can include a supplied value
	fs.StringVar(&f.dsn, "db", "", "")
	fs.StringVar(&f.sqlite, "sqlite", "", "")
	fs.StringVar(&f.fromLocal, "from-local", "", "")
	fs.StringVar(&f.fromKMS, "from-kms", "", "")
	fs.StringVar(&f.toLocal, "to-local", "", "")
	fs.StringVar(&f.toKMS, "to-kms", "", "")
	fs.BoolVar(&f.dry, "dry-run", false, "")
	if err := fs.Parse(args); errors.Is(err, flag.ErrHelp) {
		return f, flag.ErrHelp
	} else if err != nil || fs.NArg() != 0 {
		return f, errors.New("rewrap: invalid arguments (see loom rewrap --help)")
	}
	if (f.dsn == "") == (f.sqlite == "") {
		return f, errors.New("rewrap: give exactly one of --db / --sqlite")
	}
	for _, side := range []struct{ name, local, kms string }{{"from", f.fromLocal, f.fromKMS}, {"to", f.toLocal, f.toKMS}} {
		if (side.local == "") == (side.kms == "") {
			return f, fmt.Errorf("rewrap: give exactly one of --%[1]s-local / --%[1]s-kms", side.name)
		}
	}
	return f, nil
}

// runRewrap re-wraps loom_keys rows from one KeyWrapper to another —
// master-key rotation, or moving LocalKeys → Cloud KMS. Sealed data is
// untouched; only the DEK wrapping changes. It is one step of the move that rewrapHelp
// describes, and not safe on its own while services run. No error has a value that it was given, which may be a key or have a password:
// neither its own nor what loom.RewrapKeys says of the store.
func runRewrap(ctx context.Context, args []string, out io.Writer) (err error) {
	f, err := parseRewrap(args)
	if errors.Is(err, flag.ErrHelp) {
		_, err := io.WriteString(out, rewrapHelp)
		return err
	} else if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	wrapper := func(local, kms, side string) (loom.KeyWrapper, error) {
		if kms != "" {
			return gkms.New(ctx, kms)
		}
		key, err := hex.DecodeString(local)
		if err != nil {
			return nil, fmt.Errorf("rewrap: --%s-local is not hex", side)
		}
		return loom.LocalKeys(key)
	}
	cfg := loom.RewrapConfig{DryRun: f.dry}
	if cfg.From, err = wrapper(f.fromLocal, f.fromKMS, "from"); err != nil {
		return err
	}
	defer closeKeys(cfg.From)
	if cfg.To, err = wrapper(f.toLocal, f.toKMS, "to"); err != nil {
		return err
	}
	defer closeKeys(cfg.To)
	if f.sqlite != "" {
		path, err := filepath.Abs(f.sqlite)
		if err != nil {
			return errors.New("rewrap: invalid SQLite file path")
		}
		cfg.SQLitePath = (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=rw"}).String()
	} else {
		if cfg.DB, err = pgxpool.New(ctx, f.dsn); err != nil {
			return errors.New("rewrap: --db is not a valid PostgreSQL DSN")
		}
		defer cfg.DB.Close()
	}
	report, err := loom.RewrapKeys(ctx, cfg)
	if f.dry {
		fmt.Fprintf(out, "dry run, nothing is changed: under the old key %d, ", report.UnderOld)
	}
	fmt.Fprintf(out, "rewrapped %d, already on the new key %d, gone meanwhile %d, failed %d\n", report.Rewrapped, report.OnTarget, report.Gone, report.Failed)
	if err != nil {
		return rewrapFailed(err)
	}
	if f.dry && report.UnderOld == 0 {
		fmt.Fprintln(out, "No data key was under the old key. That lasts only if every instance that wraps with it had stopped before this run: if not, run it again then, before you retire the old key.")
	} else {
		fmt.Fprintln(out, "Keep the old key: a data key that was made or replaced meanwhile may still need it. Once the last instance that wraps with it has stopped, run this again, and then with --dry-run until that finds none under it. See loom rewrap --help for the order that is safe while services run.")
	}
	return nil
}

// rewrapFailed adds the status that Cloud KMS gave. The error has the stream and the step, and leaves out all that others
// said, as that can have a key. A status code is a word of a fixed list, and tells a missing right from another key.
func rewrapFailed(err error) error {
	var codes []string
	var look func(error)
	look = func(err error) {
		defer func() { _ = recover() }() // the methods of an error are not Loom's: one that panics has no status
		if s, ok := err.(interface{ GRPCStatus() *status.Status }); ok {
			codes = append(codes, s.GRPCStatus().Code().String())
			return
		}
		switch err := err.(type) {
		case interface{ Unwrap() error }:
			look(err.Unwrap())
		case interface{ Unwrap() []error }:
			for _, err := range err.Unwrap() {
				look(err)
			}
		default: // Loom has the error of a KeyWrapper behind a guard, which can only be asked
			if s := (interface{ GRPCStatus() *status.Status })(nil); errors.As(err, &s) {
				codes = append(codes, s.GRPCStatus().Code().String())
			}
		}
	}
	look(err)
	if len(codes) == 0 {
		return err
	}
	return fmt.Errorf("%w (Cloud KMS answered %s)", err, strings.Join(codes, ", then "))
}

func closeKeys(keys loom.KeyWrapper) {
	if c, ok := keys.(io.Closer); ok {
		_ = c.Close()
	}
}
