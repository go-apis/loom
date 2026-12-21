// Package diagnosticscli prints a versioned readiness report for a project or bound Loom client.
package diagnosticscli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"io/fs"
	"os"
	"path"
	"sort"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/gen"
	"github.com/go-apis/loom/internal/project"
	"github.com/go-apis/loom/sdl"
	"gopkg.in/yaml.v3"
)

// Run handles arguments following "diagnostics". With a bound client it reads
// that client's database and process-local evidence. Standalone mode only reads
// project inputs and an explicitly selected SQLite catalog.
func Run(ctx context.Context, client *loom.Client, args []string, out io.Writer) error {
	const usage = "usage: loom diagnostics [--require-ready] [--dir PROJECT] [--sqlite FILE [--sqlite-list-indexes]]"
	flags := flag.NewFlagSet("diagnostics", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	requireReady := flags.Bool("require-ready", false, "fail unless readiness is ready")
	var dir, sqlite string
	var lists bool
	if client == nil {
		pathFlag := func(name string, dest *string) {
			flags.Func(name, "local path", func(value string) error {
				if *dest != "" || value == "" {
					return errors.New("expected one nonempty path")
				}
				*dest = value
				return nil
			})
		}
		pathFlag("dir", &dir)
		pathFlag("sqlite", &sqlite)
		flags.BoolVar(&lists, "sqlite-list-indexes", false, "inspect optional list indexes")
	}
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
		if errors.Is(err, flag.ErrHelp) {
			if client != nil {
				_, err = io.WriteString(out, "usage: diagnostics [--require-ready] (bound client)\n")
			} else {
				_, err = io.WriteString(out, usage+"\n")
			}
			return err
		}
		return errors.New("diagnostics: invalid arguments; see --help")
	}

	var report loom.DiagnosticReport
	var checkErr error
	if client != nil {
		report = client.Diagnostics(ctx)
	} else {
		if lists && sqlite == "" {
			return errors.New("diagnostics: --sqlite-list-indexes requires --sqlite")
		}
		if dir == "" {
			dir = "."
		}
		decl, err := diagnosticProject(dir)
		report = decl.Diagnose(ctx, sqlite, lists)
		if err != nil || report.Schema != "valid" {
			checkErr = errors.New("diagnostics: cannot validate project configuration and schema")
		} else if sqlite != "" && report.Migration == "unknown" {
			checkErr = errors.New("diagnostics: SQLite inspection unavailable")
		}
	}
	if err := json.NewEncoder(out).Encode(report); err != nil {
		return err
	}
	if checkErr != nil {
		return checkErr
	}
	if *requireReady && report.Readiness != "ready" {
		return errors.New("diagnostics: readiness requirement unmet")
	}
	return nil
}

// Anchor even symlink resolution at the selected root. Never load generated
// packages, registry bindings, generator output paths or extension programs.
func diagnosticProject(dir string) (loom.MigrationSchema, error) {
	var empty loom.MigrationSchema
	root, err := os.OpenRoot(dir)
	if err != nil {
		return empty, err
	}
	defer root.Close()
	fsys := root.FS()
	read := func(name string, limit int64) ([]byte, error) {
		info, err := fs.Stat(fsys, name)
		if err != nil || !info.Mode().IsRegular() || info.Size() > limit {
			return nil, errors.New("expected regular project file within size limit")
		}
		f, err := fsys.Open(name)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		b, err := io.ReadAll(io.LimitReader(f, limit+1))
		if int64(len(b)) > limit {
			return nil, errors.New("project input too large")
		}
		return b, err
	}
	b, err := read("loom.yml", 1<<20)
	if err != nil {
		return empty, err
	}
	var cfg project.Config
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil || dec.Decode(new(any)) != io.EOF ||
		cfg.Schema == "" || (cfg.Layout != "" && cfg.Layout != "flat" && cfg.Layout != "folders") ||
		(cfg.Wire != "" && cfg.Layout != "folders") {
		return empty, errors.New("invalid project configuration")
	}
	spec := path.Clean(cfg.Schema)
	if !fs.ValidPath(spec) {
		return empty, errors.New("schema must be inside the project")
	}
	var files []sdl.File
	remaining := int64(16 << 20)
	add := func(name string) error {
		if path.Ext(name) != ".loom" || len(files) >= 4096 {
			return errors.New("invalid schema file selection")
		}
		b, err := read(name, remaining)
		if err != nil {
			return err
		}
		remaining -= int64(len(b))
		files = append(files, sdl.File{Path: name, Src: string(b)})
		return nil
	}
	if info, err := fs.Stat(fsys, spec); err == nil && info.IsDir() {
		err = fs.WalkDir(fsys, spec, func(name string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || path.Ext(name) != ".loom" {
				return err
			}
			return add(name)
		})
		if err != nil {
			return empty, err
		}
	} else if err == nil {
		if err := add(spec); err != nil {
			return empty, err
		}
	} else {
		names, err := fs.Glob(fsys, spec)
		if err != nil {
			return empty, err
		}
		for _, name := range names {
			if err := add(name); err != nil {
				return empty, err
			}
		}
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
	schema, err := sdl.ParseFiles(files)
	if err != nil {
		return empty, err
	}
	return gen.MigrationSchema(schema, cfg.Target)
}
