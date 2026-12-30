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
came since. A data key that is made during a run may be found only by the next one.

It is safe to retire the old key once the last instance that wraps with it has stopped, and a --dry-run after that finds none
under it. A service that has the old key alone cannot read what is done: give it both first, with loom.MultiKeys.
`

// runRewrap re-wraps loom_keys rows from one KeyWrapper to another —
// master-key rotation, or moving LocalKeys → Cloud KMS. Sealed data is
// untouched; only the DEK wrapping changes. No error of its own has a value that it was given, which may be a key.
func runRewrap(ctx context.Context, args []string, out io.Writer) (err error) {
	fs := flag.NewFlagSet("rewrap", flag.ContinueOnError)
	fs.SetOutput(io.Discard) // flag errors can include a supplied value
	dsn := fs.String("db", "", "")
	sqlite := fs.String("sqlite", "", "")
	fromLocal := fs.String("from-local", "", "")
	fromKMS := fs.String("from-kms", "", "")
	toLocal := fs.String("to-local", "", "")
	toKMS := fs.String("to-kms", "", "")
	dry := fs.Bool("dry-run", false, "")
	if err := fs.Parse(args); errors.Is(err, flag.ErrHelp) {
		_, err := io.WriteString(out, rewrapHelp)
		return err
	} else if err != nil || fs.NArg() != 0 {
		return errors.New("rewrap: invalid arguments (see loom rewrap --help)")
	}
	if (*dsn == "") == (*sqlite == "") {
		return errors.New("rewrap: give exactly one of --db / --sqlite")
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	wrapper := func(local, kms, side string) (loom.KeyWrapper, error) {
		switch {
		case local != "" && kms != "":
			return nil, fmt.Errorf("rewrap: give exactly one of --%s-local / --%s-kms", side, side)
		case local != "":
			key, err := hex.DecodeString(local)
			if err != nil {
				return nil, fmt.Errorf("rewrap: --%s-local is not hex", side)
			}
			return loom.LocalKeys(key)
		case kms != "":
			return gkms.New(ctx, kms)
		default:
			return nil, fmt.Errorf("rewrap: give one of --%s-local / --%s-kms", side, side)
		}
	}
	cfg := loom.RewrapConfig{DryRun: *dry}
	if cfg.From, err = wrapper(*fromLocal, *fromKMS, "from"); err != nil {
		return err
	}
	defer closeKeys(cfg.From)
	if cfg.To, err = wrapper(*toLocal, *toKMS, "to"); err != nil {
		return err
	}
	defer closeKeys(cfg.To)
	if *sqlite != "" {
		path, err := filepath.Abs(*sqlite)
		if err != nil {
			return errors.New("rewrap: invalid SQLite file path")
		}
		cfg.SQLitePath = (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=rw"}).String()
	} else {
		if cfg.DB, err = pgxpool.New(ctx, *dsn); err != nil {
			return errors.New("rewrap: --db is not a valid PostgreSQL DSN")
		}
		defer cfg.DB.Close()
	}
	report, err := loom.RewrapKeys(ctx, cfg)
	if *dry {
		fmt.Fprintf(out, "dry run, nothing is changed: under the old key %d, ", report.UnderOld)
	}
	fmt.Fprintf(out, "rewrapped %d, already on the new key %d, gone meanwhile %d, failed %d\n", report.Rewrapped, report.OnTarget, report.Gone, report.Failed)
	if err != nil {
		return rewrapFailed(err)
	}
	if *dry && report.UnderOld == 0 {
		fmt.Fprintln(out, "No data key was under the old key. That lasts only if every instance that wraps with it had stopped before this run: if not, run it again then, before you retire the old key.")
	} else {
		fmt.Fprintln(out, "Keep the old key: a data key that was made or replaced meanwhile may still need it. Once the last instance that wraps with it has stopped, run this again, and then with --dry-run until that finds none under it.")
	}
	return nil
}

// rewrapFailed adds the status that Cloud KMS gave. The error has the stream and the step, and leaves out all that others
// said, as that can have a key. A status code is a word of a fixed list, and tells a missing right from another key.
func rewrapFailed(err error) error {
	var codes []string
	var look func(error)
	look = func(err error) {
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
