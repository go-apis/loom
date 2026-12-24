package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/url"
	"path/filepath"
	"time"

	"github.com/go-apis/loom"
	"github.com/jackc/pgx/v5/pgxpool"
)

func runPaging(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("paging", flag.ContinueOnError)
	fs.SetOutput(out)
	var r loom.ProjectionPageRequest
	trust := fs.Bool("trust-registration", false, "trust the stored document mapping after verifying the current model is public; typed scopes require the Go API")
	service := fs.String("service", "", "registered service")
	sqlite := fs.String("sqlite", "", "existing SQLite file")
	postgres := fs.Bool("postgres", false, "use PostgreSQL environment")
	fs.StringVar(&r.Namespace, "namespace", "", "registered namespace")
	fs.StringVar(&r.Projection, "projection", "", "registered projection")
	fs.StringVar(&r.Cursor, "cursor", "", "cursor returned by the preceding page")
	fs.IntVar(&r.Limit, "limit", 100, "maximum changes")
	fs.Int64Var(&r.MinSeq, "min-seq", 0, "minimum durable projection checkpoint")
	timeout := fs.Duration("timeout", 15*time.Second, "read and checkpoint wait deadline")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 || *service == "" || r.Namespace == "" || r.Projection == "" || (*sqlite != "") == *postgres || *timeout <= 0 {
		return errors.New("paging requires --service, --namespace, --projection and one of --sqlite FILE or --postgres")
	}
	if !*trust {
		return errors.New("paging has no application registry; verify the model is public and pass --trust-registration")
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	cfg := loom.Config{Registry: &loom.Registry{Service: *service}, Generation: -1}
	if *postgres {
		pool, err := pgxpool.New(ctx, "")
		if err != nil {
			return errors.New("invalid PostgreSQL configuration")
		}
		defer pool.Close()
		cfg.DB = pool
	} else {
		path, err := filepath.Abs(*sqlite)
		if err != nil {
			return err
		}
		cfg.SQLitePath = (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}).String()
	}
	c, err := loom.New(cfg)
	if err != nil {
		return err
	}
	page, err := c.ReadTrustedProjectionPage(ctx, r)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(page)
}
