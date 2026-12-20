package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"

	"github.com/go-apis/loom"
	"github.com/jackc/pgx/v5/pgxpool"
)

func runMigrations(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 || (args[0] != "status" && args[0] != "plan") {
		return errors.New("migrate: choose status or plan")
	}
	fs := flag.NewFlagSet("migrate "+args[0], flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	path := fs.String("registry", "", "JSON from Registry.MigrationSchema (required)")
	sqlite := fs.String("sqlite", "", "existing SQLite file (default: PostgreSQL using PG environment)")
	lists := fs.Bool("sqlite-list-indexes", false, "inspect optional SQLite document list indexes")
	if err := fs.Parse(args[1:]); err != nil {
		return errors.New("migrate: invalid arguments")
	}
	if fs.NArg() != 0 || *path == "" || (*lists && *sqlite == "") {
		return errors.New("migrate: expected --registry <file>; --sqlite-list-indexes requires --sqlite")
	}
	file, err := os.Open(*path)
	if err != nil {
		return errors.New("migrate: cannot open registry")
	}
	defer file.Close()
	var schema loom.MigrationSchema
	dec := json.NewDecoder(file)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&schema); err != nil {
		return errors.New("migrate: invalid registry")
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return errors.New("migrate: unexpected data after registry")
	}
	var pool *pgxpool.Pool
	if *sqlite == "" {
		pool, err = pgxpool.New(ctx, "")
		if err != nil {
			return errors.New("migrate: invalid PostgreSQL configuration")
		}
		defer pool.Close()
	}
	plan, err := schema.Plan(ctx, pool, *sqlite, *lists)
	if err != nil {
		return errors.New("migrate: catalog inspection failed; check the registry, database and read permissions")
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	if args[0] == "status" {
		return enc.Encode(struct {
			Service     string   `json:"service"`
			Engine      string   `json:"engine"`
			Status      string   `json:"status"`
			Changes     int      `json:"changes"`
			Limitations []string `json:"limitations"`
		}{plan.Service, plan.Engine, plan.Status, len(plan.Changes), plan.Limitations})
	}
	return enc.Encode(plan)
}
