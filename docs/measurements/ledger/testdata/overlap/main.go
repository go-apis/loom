// Command overlap is the books service of internal/e2e/books, once built with v0.223.0 from before it had ledgers, with -tags v0223, and once with
// this Loom and the ledgers. ../../overlap.sh runs both on one store, and docs/measurements/ledger.md says what came of it.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/go-apis/loom"
)

var (
	mode    = flag.String("mode", "", "createdb, migrate, serve, start, pay, settle or verify")
	pg      = flag.String("pg", "", "PostgreSQL DSN")
	sqlite  = flag.String("sqlite", "", "SQLite file")
	release = flag.Int64("release", 0, "Config.Release")
	length  = flag.Duration("for", time.Second, "serve: how long")
	times   = flag.Int("times", 1, "migrate: how often")
	id      = flag.String("id", "", "pay and settle: the payment")
)

func must(err error) {
	if err != nil {
		fmt.Printf("FAIL %s, release %d, %s: %v\n", build, *release, *mode, err)
		os.Exit(1)
	}
}

// alive repeats what a deadlock with a migration ended, as a caller would.
func alive(deadlocks *atomic.Int64, f func() error) {
	for {
		err := f()
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != "40P01" {
			must(err)
			return
		}
		deadlocks.Add(1)
	}
}

// serve writes to the same few payments as the other build, and to new ones.
func serve(ctx context.Context, c *loom.Client) {
	must(c.Start(ctx, 50*time.Millisecond))
	var did, deadlocks atomic.Int64
	var longest atomic.Int64
	var wg sync.WaitGroup
	for n := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for end := time.Now().Add(*length); time.Now().Before(end); {
				payment := uuid.New()
				if did.Add(1)%2 == 0 {
					payment = uuid.NewSHA1(uuid.NameSpaceOID, []byte{byte(n)})
				}
				began := time.Now()
				alive(&deadlocks, func() error { return c.Dispatch(ctx, markPaid(payment)) })
				for took := int64(time.Since(began)); ; {
					if was := longest.Load(); took <= was || longest.CompareAndSwap(was, took) {
						break
					}
				}
			}
		}()
	}
	wg.Wait()
	fmt.Printf("ok   %s, release %d, was at work for %v: %d dispatches, none failed, %d were repeated after a deadlock, the longest took %v\n",
		build, *release, *length, did.Load(), deadlocks.Load(), time.Duration(longest.Load()).Round(time.Millisecond))
}

func main() {
	flag.Parse()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var pool *pgxpool.Pool
	if *pg != "" {
		var err error
		pool, err = pgxpool.New(ctx, *pg)
		must(err)
	}
	if *mode == "createdb" {
		_, err := pool.Exec(ctx, "CREATE DATABASE "+flag.Arg(0))
		must(err)
		return
	}
	c, err := loom.New(loom.Config{Registry: registry(), DB: pool, SQLitePath: *sqlite, Release: *release, ConflictRetries: 50, Logger: slog.New(slog.DiscardHandler)})
	must(err)
	switch *mode {
	case "migrate":
		var deadlocks atomic.Int64
		for range *times {
			alive(&deadlocks, func() error { return c.Migrate(ctx) })
		}
		fmt.Printf("ok   %s, release %d, migrated %d times, and %d more after a deadlock\n", build, *release, *times, deadlocks.Load())
	case "serve":
		serve(ctx, c)
	case "start":
		if err := c.Start(ctx, 50*time.Millisecond); err != nil {
			fmt.Printf("     %s, release %d, does not start: %v\n", build, *release, err)
			os.Exit(3)
		}
		fmt.Printf("ok   %s, release %d, starts\n", build, *release)
	default:
		payment, err := uuid.Parse(*id)
		must(errors.Join(err, ledger(ctx, c, payment)))
		fmt.Printf("ok   %s, release %d: %s\n", build, *release, *mode)
	}
}
