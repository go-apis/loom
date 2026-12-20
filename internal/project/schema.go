// Package project reads schema inputs shared by Loom's command-line tools.
package project

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/go-apis/loom/schema"
	"github.com/go-apis/loom/sdl"
)

// LoadSchema resolves a loom.yml schema file, directory or glob in dir.
func LoadSchema(dir, spec string) (*schema.Schema, error) {
	p := filepath.Join(dir, spec)
	if info, err := os.Stat(p); err == nil {
		if info.IsDir() {
			return sdl.ParseDir(p)
		}
		return sdl.ParsePaths([]string{p})
	}
	paths, err := filepath.Glob(p)
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("no schema files match %s", spec)
	}
	sort.Slice(paths, func(i, j int) bool { return filepath.ToSlash(paths[i]) < filepath.ToSlash(paths[j]) })
	return sdl.ParsePaths(paths)
}
