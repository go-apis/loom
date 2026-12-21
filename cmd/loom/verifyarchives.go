package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/providers/gcs"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func runVerifyArchives(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("verify-archives", flag.ContinueOnError)
	service := fs.String("service", "", "service name (required)")
	sqlite := fs.String("sqlite", "", "existing SQLite file (default: PostgreSQL using PG environment)")
	bucket := fs.String("bucket", "", "private GCS archive bucket for remote references")
	after := fs.Int64("after", 0, "exclusive starting sequence")
	limit := fs.Int("limit", 100, "events per page (1-250)")
	aggregate := fs.String("aggregate", "", "rehearse one stream of this aggregate")
	namespace := fs.String("namespace", "", "stream namespace")
	id := fs.String("id", "", "stream UUID")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *service == "" || *limit < 1 || *limit > 250 || *after < 0 {
		return errors.New("verify-archives: expected a service, nonnegative cursor and limit 1-250")
	}
	var stream uuid.UUID
	var streamFlags int
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "aggregate", "namespace", "id":
			streamFlags++
		}
	})
	if streamFlags > 0 {
		var err error
		stream, err = uuid.Parse(*id)
		if err != nil || *aggregate == "" || streamFlags != 3 {
			return errors.New("verify-archives: stream rehearsal requires aggregate, namespace and UUID")
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg := loom.Config{Registry: &loom.Registry{Service: *service}}
	if *sqlite != "" {
		path, err := filepath.Abs(*sqlite)
		if err != nil {
			return errors.New("verify-archives: invalid SQLite file path")
		}
		cfg.SQLitePath = (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}).String()
	} else {
		pool, err := pgxpool.New(ctx, "")
		if err != nil {
			return errors.New("verify-archives: invalid PostgreSQL configuration")
		}
		defer pool.Close()
		cfg.DB = pool
	}
	if *bucket != "" {
		store, err := gcs.New(ctx, gcs.Config{Bucket: *bucket})
		if err != nil {
			return errors.New("verify-archives: could not configure archive store")
		}
		cfg.ArchiveStore = store
	}
	client, err := loom.New(cfg)
	if err != nil {
		return errors.New("verify-archives: could not open client")
	}
	page := loom.ArchiveVerifyPage{After: *after, Limit: *limit}
	enc := json.NewEncoder(out)
	failed := false
	for {
		var result loom.ArchiveVerification
		if *aggregate == "" {
			result, err = client.VerifyArchives(ctx, page)
		} else {
			result, err = client.RehearseRestoreStream(ctx, *aggregate, *namespace, stream, page)
		}
		if err != nil && result.Checked == 0 {
			return err
		}
		if writeErr := enc.Encode(result); writeErr != nil {
			return writeErr
		}
		if err != nil {
			return err
		}
		if result.Checked == 0 {
			break
		}
		failed = failed || len(result.Failures) != 0
		page.After = result.LastSequence
	}
	if failed {
		return errors.New("verify-archives: archive verification failures")
	}
	return nil
}
