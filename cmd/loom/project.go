package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-apis/loom/internal/project"
	"github.com/go-apis/loom/schema"
)

type config = project.Config

// loadSchemas reads loom.yml's schema: a directory (every *.loom under it,
// at any depth), a single file, or a glob. However many files it names,
// they are parsed as one schema, in path order.
func loadSchemas(dir, spec string) (*schema.Schema, error) {
	return project.LoadSchema(dir, spec)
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

func rel(dir, path string) string {
	if r, err := filepath.Rel(dir, path); err == nil {
		return r
	}
	return path
}
