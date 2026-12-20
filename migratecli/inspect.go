package migratecli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/internal/project"
	"github.com/jackc/pgx/v5/pgxpool"
	"gopkg.in/yaml.v3"
)

func inspect(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("migrate "+args[0], flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	selector := func(dest *string, name, usage string) {
		fs.Func(name, usage, func(value string) error {
			if *dest != "" || value == "" {
				return errors.New("expected one value")
			}
			*dest = value
			return nil
		})
	}
	var path, sqlite, dir string
	selector(&path, "registry", "deployment registry JSON")
	selector(&dir, "dir", "generated project directory")
	selector(&sqlite, "sqlite", "existing SQLite file")
	lists := fs.Bool("sqlite-list-indexes", false, "inspect optional SQLite document list indexes")
	if err := fs.Parse(args[1:]); err != nil {
		return errors.New("migrate: invalid arguments")
	}
	if fs.NArg() != 0 || (path == "") == (dir == "") || (*lists && sqlite == "") {
		return errors.New("migrate: choose exactly one of --registry or --dir; --sqlite-list-indexes requires --sqlite")
	}
	schema, err := migrationSchema(path, dir)
	if err != nil {
		return err
	}
	var pool *pgxpool.Pool
	if sqlite == "" {
		pool, err = pgxpool.New(ctx, "")
		if err != nil {
			return errors.New("migrate: invalid PostgreSQL configuration")
		}
		defer pool.Close()
	}
	plan, err := schema.Plan(ctx, pool, sqlite, *lists)
	if err != nil {
		return errors.New("migrate: catalog inspection failed; check the registry, database and read permissions")
	}
	return writeReport(out, args[0], plan)
}

func migrationSchema(path, dir string) (loom.MigrationSchema, error) {
	var schema loom.MigrationSchema
	if dir != "" {
		raw, err := os.ReadFile(filepath.Join(dir, "loom.yml"))
		var cfg struct{ Schema, Target string }
		if err != nil || yaml.Unmarshal(raw, &cfg) != nil || cfg.Schema == "" {
			return schema, errors.New("migrate: missing or invalid project configuration")
		}
		s, err := project.LoadSchema(dir, cfg.Schema)
		if err != nil {
			return schema, errors.New("migrate: cannot read project schema")
		}
		schema, err = gen.MigrationSchema(s, cfg.Target)
		if err != nil {
			return schema, errors.New("migrate: invalid project storage declarations")
		}
		return schema, nil
	}
	file, err := os.Open(path)
	if err != nil {
		return schema, errors.New("migrate: cannot open registry")
	}
	defer file.Close()

	dec := json.NewDecoder(file)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&schema); err != nil {
		return schema, errors.New("migrate: invalid registry")
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return schema, errors.New("migrate: unexpected data after registry")
	}
	return schema, nil
}
