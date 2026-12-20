package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/go-apis/loom/depgraph"
	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
	"gopkg.in/yaml.v3"
)

func runGraph(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("graph", flag.ContinueOnError)
	format := fs.String("format", "human", "human, json or mermaid")
	impact := fs.String("impact", "", "show downstream dependencies of service.Event")
	if err := fs.Parse(args); err != nil {
		return err
	}
	paths := fs.Args()
	if len(paths) == 0 {
		paths = []string{"."}
	}
	var schemas []*schema.Schema
	for _, path := range paths {
		s, err := graphSchema(path)
		if err != nil {
			return fmt.Errorf("graph input %q: %w", path, err)
		}
		schemas = append(schemas, s)
	}
	g, err := depgraph.Build(schemas...)
	if err != nil {
		return err
	}
	if *impact != "" {
		g, err = g.Impact(*impact)
		if err != nil {
			return err
		}
	}
	return g.Write(out, *format)
}

func graphSchema(path string) (*schema.Schema, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return sdl.ParsePaths([]string{path})
	}
	raw, err := os.ReadFile(filepath.Join(path, "loom.yml"))
	if os.IsNotExist(err) {
		return sdl.ParseDir(path)
	}
	if err != nil {
		return nil, err
	}
	var cfg config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return nil, err
	}
	if cfg.Schema == "" {
		return nil, fmt.Errorf("loom.yml has no schema path")
	}
	return loadSchemas(path, cfg.Schema)
}
