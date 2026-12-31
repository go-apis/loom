package main

import (
	"context"
	"encoding/hex"
	"flag"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/providers/gkms"
)

// runRewrap re-wraps loom_keys rows from one KeyWrapper to another —
// master-key rotation, or moving LocalKeys → Cloud KMS. Sealed data is
// untouched; only the DEK wrapping changes.
func runRewrap(args []string) error {
	fs := flag.NewFlagSet("rewrap", flag.ExitOnError)
	dsn := fs.String("db", "", "Postgres DSN (required)")
	fromLocal := fs.String("from-local", "", "current master key (64 hex chars)")
	fromKMS := fs.String("from-kms", "", "current Cloud KMS crypto key resource name")
	toLocal := fs.String("to-local", "", "new master key (64 hex chars)")
	toKMS := fs.String("to-kms", "", "new Cloud KMS crypto key resource name")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dsn == "" {
		return fmt.Errorf("rewrap: --db is required")
	}
	ctx := context.Background()
	wrapper := func(local, kms, side string) (loom.KeyWrapper, error) {
		switch {
		case local != "" && kms != "":
			return nil, fmt.Errorf("rewrap: give exactly one of --%s-local / --%s-kms", side, side)
		case local != "":
			key, err := hex.DecodeString(local)
			if err != nil {
				return nil, fmt.Errorf("rewrap: --%s-local is not hex: %w", side, err)
			}
			return loom.LocalKeys(key)
		case kms != "":
			return gkms.New(ctx, kms)
		default:
			return nil, fmt.Errorf("rewrap: give one of --%s-local / --%s-kms", side, side)
		}
	}
	from, err := wrapper(*fromLocal, *fromKMS, "from")
	if err != nil {
		return err
	}
	to, err := wrapper(*toLocal, *toKMS, "to")
	if err != nil {
		return err
	}
	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	n, err := loom.Rewrap(ctx, pool, from, to)
	if err != nil {
		return fmt.Errorf("rewrap: %d keys done, then: %w", n, err)
	}
	fmt.Printf("rewrapped %d data keys; none needs the old master now\n", n)
	fmt.Println("An instance that still wraps with the old master can make another at any time: once the last one has stopped, run this again before you retire that master.")
	return nil
}
