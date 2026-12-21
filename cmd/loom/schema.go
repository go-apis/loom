package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"gopkg.in/yaml.v3"

	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

// runEmit powers the schema projections (OpenAPI, GraphQL SDL): load the
// service's schema via loom.yml, run the emitter, write the artifact.
func runEmit(args []string, defaultOut string, emit func(*schema.Schema) ([]byte, error)) error {
	fs := flag.NewFlagSet("emit", flag.ExitOnError)
	dir := fs.String("dir", ".", "service directory (where loom.yml lives)")
	out := fs.String("out", "", "output file")
	check := fs.Bool("check", false, "write nothing; exit non-zero when the output file is missing or stale")
	if err := fs.Parse(args); err != nil {
		return err
	}
	raw, err := os.ReadFile(filepath.Join(*dir, "loom.yml"))
	if err != nil {
		return fmt.Errorf("no loom.yml in %s: %w", *dir, err)
	}
	var cfg config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return fmt.Errorf("loom.yml: %w", err)
	}
	s, err := loadSchemas(*dir, cfg.Schema)
	if err != nil {
		return err
	}
	data, err := emit(s)
	if err != nil {
		return err
	}
	name := defaultOut
	if name == "" {
		name = s.Service + ".graphqls"
	}
	if *out != "" {
		name = *out
	} else {
		name = filepath.Join(*dir, name)
	}
	if *check {
		have, err := os.ReadFile(name)
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%s is missing: run the command without --check and commit it", name)
		}
		if err != nil {
			return err
		}
		if !bytes.Equal(have, data) {
			return fmt.Errorf("%s is stale: the schema says otherwise. Run the command without --check and commit it", name)
		}
		fmt.Println("current", name)
		return nil
	}
	if err := os.WriteFile(name, data, 0o644); err != nil {
		return err
	}
	fmt.Println("wrote", name)
	return nil
}

// runCheck parses and validates schemas without generating anything — for
// designing schemas before their services exist. Each argument is one
// schema: a .loom file, or a directory of them.
func runCheck(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("check wants schema files or directories")
	}
	for _, path := range args {
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		var s *schema.Schema
		if info.IsDir() {
			s, err = sdl.ParseDir(path)
		} else {
			s, err = sdl.ParsePaths([]string{path})
		}
		if err != nil {
			return err
		}
		fmt.Printf("%s: ok — service %s: %d aggregates, %d events, %d policies, %d processes, %d projections\n",
			path, s.Service, len(s.Aggregates), len(s.Events), len(s.Policies), len(s.Processes), len(s.Projections))
	}
	return nil
}
