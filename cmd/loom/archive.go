package main

import (
	"context"
	"encoding/json"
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
	"time"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/gblob"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

var errArchiveUsage = errors.New("archive: invalid arguments (see loom archive --help)")
var errArchiveIntegrity = errors.New("archive: integrity failures")

type archiveCommand struct {
	cost                 loom.ArchiveCostModel
	dryRun, singleBucket bool
	grace                time.Duration
	action               string
	registry             string
	service              string
	namespace            string
	aggregate            string
	sqlite               string
	bucket               string
	stream               uuid.UUID
	postgres             bool
	execute              bool
	page                 loom.ArchiveVerifyPage
}

const archiveHelp = `usage: loom archive <status|preview|cost|verify|restore> --registry FILE --service NAME --namespace NS --aggregate NAME (--postgres | --sqlite FILE)

  orphans --dry-run --bucket NAME --confirm-single-bucket [--grace 24h] (--postgres | --sqlite FILE)
                              Inventory candidates across the whole database (no registry or selectors)
  cost --window 24h --currency USD --storage-per-gib-month PRICE --read-per-1000 PRICE --write-per-1000 PRICE --retrieval-per-gib PRICE
       [--cold-sweep | [--read-requests N] [--write-requests N] [--retrieved-bytes N] [--sampled]]
                              Price current object references and measured traffic
  status                      Count hot, archived, offloaded and pinned events
  preview                     Estimate eligible events and logical bytes
  verify  [--after N] [--limit 1..250] [--bucket NAME]
                              Verify one page after the exclusive cursor
  restore --stream UUID [--bucket NAME] [--execute]
                              Rehearse the stream, or restore and pin its archived events
`

// Require one value for each selector so an appended flag cannot silently
// retarget an operator's command.
func archiveSelector(fs *flag.FlagSet, target *string, name, usage string) {
	fs.Func(name, usage, func(v string) error {
		if *target != "" || v == "" {
			return errArchiveUsage
		}
		*target = v
		return nil
	})
}

func parseArchive(args []string) (archiveCommand, error) {
	var c archiveCommand
	if len(args) == 0 {
		return c, errArchiveUsage
	}
	c.action = args[0]
	fs := flag.NewFlagSet("archive", flag.ContinueOnError)
	fs.SetOutput(io.Discard) // flag errors can include a supplied value
	archiveSelector(fs, &c.registry, "registry", "deployment archive manifest")
	archiveSelector(fs, &c.service, "service", "service name")
	archiveSelector(fs, &c.aggregate, "aggregate", "aggregate name")
	archiveSelector(fs, &c.namespace, "namespace", "stream namespace")
	archiveSelector(fs, &c.sqlite, "sqlite", "existing SQLite file")
	fs.BoolVar(&c.postgres, "postgres", false, "use PG environment")
	var stream string
	switch c.action {
	case "orphans":
		fs.BoolVar(&c.dryRun, "dry-run", false, "required read-only preview")
		fs.BoolVar(&c.singleBucket, "confirm-single-bucket", false, "confirm all services in this database use this one archive bucket")
		archiveSelector(fs, &c.bucket, "bucket", "single archive bucket")
		fs.DurationVar(&c.grace, "grace", 24*time.Hour, "minimum object age")
	case "cost":
		archiveCostFlags(fs, &c.cost)
	case "status", "preview":
	case "verify", "restore":
		fs.StringVar(&c.bucket, "bucket", "", "private GCS bucket")
		if c.action == "verify" {
			fs.Int64Var(&c.page.After, "after", 0, "exclusive cursor")
			fs.IntVar(&c.page.Limit, "limit", 100, "events per page")
		} else {
			archiveSelector(fs, &stream, "stream", "exact stream UUID")
			fs.BoolVar(&c.execute, "execute", false, "execute the restore")
		}
	default:
		return c, errArchiveUsage
	}
	parseErr := fs.Parse(args[1:])
	if errors.Is(parseErr, flag.ErrHelp) {
		return c, parseErr
	}
	if c.action == "orphans" {
		if parseErr != nil || fs.NArg() != 0 || !c.dryRun || !c.singleBucket || c.bucket == "" || c.grace < time.Minute || (c.sqlite != "") == c.postgres || c.registry != "" || c.service != "" || c.aggregate != "" || c.namespace != "" {
			return c, fmt.Errorf("%w: orphans requires --dry-run, --confirm-single-bucket, --bucket and exactly one database", errArchiveUsage)
		}
		return c, nil
	}
	if parseErr != nil || fs.NArg() != 0 || c.registry == "" || c.service == "" || c.aggregate == "" || c.namespace == "" || (c.sqlite != "") == c.postgres {
		return c, fmt.Errorf("%w: supply --registry, --service, --namespace, --aggregate and one of --postgres or --sqlite FILE", errArchiveUsage)
	}
	if c.action == "cost" {
		if err := c.cost.Validate(); err != nil {
			return c, fmt.Errorf("%w: %v", errArchiveUsage, err)
		}
	}
	if c.action == "verify" && (c.page.After < 0 || c.page.Limit < 1 || c.page.Limit > 250) {
		return c, fmt.Errorf("%w: after must be nonnegative and limit 1-250", errArchiveUsage)
	}
	if c.action == "restore" {
		id, err := uuid.Parse(stream)
		if err != nil || id == uuid.Nil || !strings.EqualFold(stream, id.String()) {
			return c, fmt.Errorf("%w: restore requires --stream UUID", errArchiveUsage)
		}
		c.stream = id
	}
	return c, nil
}

func runArchive(args []string, out io.Writer) error {
	return runArchiveWithLister(args, out, gblob.NewArchiveLister)
}

func runArchiveWithLister(args []string, out io.Writer, newLister func(context.Context, gblob.Config) (loom.ArchiveLister, error)) error {
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		_, err := io.WriteString(out, archiveHelp)
		return err
	}
	c, err := parseArchive(args)
	if errors.Is(err, flag.ErrHelp) {
		_, err = io.WriteString(out, archiveHelp)
		return err
	}
	if err != nil {
		return err
	}
	var m loom.ArchiveManifest
	var policy loom.ArchivePolicy
	if c.action != "orphans" {
		file, err := os.Open(c.registry)
		if err != nil {
			return errors.New("archive: could not open deployment registry")
		}
		defer file.Close()

		dec := json.NewDecoder(file)
		dec.DisallowUnknownFields()
		if dec.Decode(&m) != nil || dec.Decode(new(any)) != io.EOF || m.Version != 1 || m.Service != c.service {
			return fmt.Errorf("%w: invalid registry or service mismatch", errArchiveUsage)
		}
		var ok bool
		policy, ok = m.Aggregates[c.aggregate]
		if !ok || policy.Age < 0 {
			return fmt.Errorf("%w: aggregate missing or invalid in registry", errArchiveUsage)
		}
		if c.execute && !m.AllowRestore {
			return errors.New("archive: deployment registry does not allow restore")
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg := loom.Config{Registry: &loom.Registry{Service: m.Service}, RetentionDryRun: !c.execute}
	if c.postgres {
		pg, err := pgxpool.ParseConfig("")
		if err != nil {
			return errors.New("archive: invalid PostgreSQL configuration")
		}
		if !c.execute {
			pg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
		}
		cfg.DB, err = pgxpool.NewWithConfig(ctx, pg)
		if err != nil {
			return errors.New("archive: could not open PostgreSQL")
		}
		defer cfg.DB.Close()
	} else {
		path, err := filepath.Abs(c.sqlite)
		if err != nil {
			return errors.New("archive: invalid SQLite path")
		}
		mode := "mode=ro"
		if c.execute {
			mode = "mode=rw"
		}
		cfg.SQLitePath = (&url.URL{Scheme: "file", Path: path, RawQuery: mode}).String()
	}
	if c.bucket != "" && c.action != "orphans" {
		cfg.ArchiveStore, err = gblob.New(ctx, gblob.Config{Bucket: c.bucket})
		if err != nil {
			return errors.New("archive: could not configure GCS archive reader")
		}
	}
	client, err := loom.New(cfg)
	if err != nil {
		return errors.New("archive: could not configure client")
	}
	enc := json.NewEncoder(out)
	switch c.action {
	case "orphans":
		list, err := newLister(ctx, gblob.Config{Bucket: c.bucket})
		if err != nil {
			return errors.New("archive: could not configure archive inventory")
		}
		r, err := client.PreviewArchiveOrphans(ctx, list, c.bucket, c.grace)
		if err != nil {
			return fmt.Errorf("archive: %w", err)
		}
		return enc.Encode(r)
	case "cost":
		r, err := client.EstimateArchiveCost(ctx, c.aggregate, c.namespace, c.cost)
		if err != nil {
			return errors.New("archive: cost estimate failed (check database access, schema and numeric range)")
		}
		return enc.Encode(r)
	case "status", "preview":
		p, err := client.PreviewArchive(ctx, c.aggregate, c.namespace, policy)
		if err != nil {
			return errors.New("archive: inventory query failed")
		}
		if c.action == "preview" {
			return enc.Encode(p)
		}
		return enc.Encode(struct {
			Hot       int64 `json:"hot"`
			Archived  int64 `json:"archived"`
			Offloaded int64 `json:"offloaded"`
			Pinned    int64 `json:"pinned"`
		}{p.Hot, p.Archived, p.Offloaded, p.Pinned})
	case "verify":
		r, err := client.VerifyArchiveScope(ctx, c.aggregate, c.namespace, c.page)
		return writeArchivePage(enc, r, err)
	case "restore":
		if c.execute {
			n, err := client.RestoreStream(ctx, c.aggregate, c.namespace, c.stream)
			if err != nil {
				return errors.New("archive: stream restore failed")
			}
			return enc.Encode(struct {
				Restored int `json:"restored"`
			}{n})
		}
		for {
			r, err := client.RehearseRestoreStream(ctx, c.aggregate, c.namespace, c.stream, c.page)
			if err := writeArchivePage(enc, r, err); err != nil {
				return err
			}
			if r.Checked == 0 {
				return nil
			}
			c.page.After = r.LastSequence
		}
	default:
		return errArchiveUsage
	}
}

func writeArchivePage(enc *json.Encoder, r loom.ArchiveVerification, err error) error {
	if err == nil || r.Checked > 0 {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	if err != nil {
		return errors.New("archive: verification incomplete")
	}
	if len(r.Failures) > 0 {
		return errArchiveIntegrity
	}
	return nil
}
