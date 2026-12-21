package main

import (
	"path/filepath"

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

func rel(dir, path string) string {
	if r, err := filepath.Rel(dir, path); err == nil {
		return r
	}
	return path
}
