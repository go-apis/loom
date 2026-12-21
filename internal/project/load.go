package project

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-apis/loom/schema"
	"gopkg.in/yaml.v3"
)

// Project holds a service configuration and its compiled schema. Root keeps
// the caller's path spelling for source diagnostics and generated paths.
type Project struct {
	Root   string
	Config Config
	Schema *schema.Schema
}

// ReadConfig leaves file errors intact so graph can distinguish a schema
// directory with no loom.yml from a misconfigured service.
func ReadConfig(dir string) (Config, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "loom.yml"))
	if err != nil {
		return Config{}, err
	}
	return decode(raw, false)
}

// DiagnosticConfig operates on already bounded bytes, never re-opening a
// path outside the diagnostic caller's os.Root.
func DiagnosticConfig(raw []byte) (Config, error) {
	cfg, err := decode(raw, true)
	if err != nil {
		return Config{}, err
	}
	if err := cfg.validateLayout(); err != nil {
		return Config{}, err
	}
	if cfg.Wire != "" && cfg.Layout != "folders" {
		return Config{}, fmt.Errorf("loom.yml: wire requires folders layout")
	}
	return cfg, nil
}

func decode(raw []byte, strict bool) (Config, error) {
	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(strict)
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("loom.yml: %w", err)
	}
	if strict && dec.Decode(new(any)) != io.EOF {
		return Config{}, fmt.Errorf("loom.yml: expected one document")
	}
	if cfg.Schema == "" {
		return Config{}, fmt.Errorf("loom.yml: schema is required")
	}
	return cfg, nil
}

func (cfg Config) validateLayout() error {
	if cfg.Layout != "" && cfg.Layout != "flat" && cfg.Layout != "folders" {
		return fmt.Errorf("loom.yml: layout must be flat or folders, got %q", cfg.Layout)
	}
	return nil
}

// Load does not require a Go module for schema-only consumers.
func Load(dir string) (*Project, error) {
	cfg, err := ReadConfig(dir)
	if err != nil {
		return nil, err
	}
	return load(dir, cfg)
}

func load(dir string, cfg Config) (*Project, error) {
	s, err := LoadSchema(dir, cfg.Schema)
	if err != nil {
		return nil, err
	}
	return &Project{Root: dir, Config: cfg, Schema: s}, nil
}

// ForGeneration runs merge's optional staged-input check before reading
// go.mod or resolving any configured schema files.
func ForGeneration(dir string, preflight func(string, Config) error) (*Project, error) {
	cfg, err := ReadConfig(dir)
	if os.IsNotExist(err) {
		return nil, fmt.Errorf("no loom.yml in %s (run loom init first): %w", dir, err)
	}
	if err != nil {
		return nil, err
	}
	if preflight != nil {
		if err := preflight(dir, cfg); err != nil {
			return nil, err
		}
	}
	if cfg.Module == "" {
		cfg.Module, err = modulePath(dir)
		if err != nil {
			return nil, err
		}
	}
	if err := cfg.validateLayout(); err != nil {
		return nil, err
	}
	if cfg.Target != "" && cfg.Target != "postgres" && cfg.Target != "sqlite" {
		return nil, fmt.Errorf("loom.yml: target must be postgres or sqlite, got %q", cfg.Target)
	}
	// Absolute disk inputs distinguish shared schemas from logical ParseFiles names.
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	return load(root, cfg)
}

func modulePath(dir string) (string, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "go.mod"))
	if err != nil {
		return "", fmt.Errorf("cannot determine module (no loom.yml module and no go.mod): %w", err)
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "module "); ok {
			return strings.TrimSpace(rest), nil
		}
	}
	return "", fmt.Errorf("no module line in %s/go.mod", dir)
}
