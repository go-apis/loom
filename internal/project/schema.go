// Package project reads schema inputs shared by Loom's command-line tools.
package project

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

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
	paths, err := GlobSchema(dir, spec)
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("no schema files match %s", spec)
	}
	sort.Slice(paths, func(i, j int) bool { return filepath.ToSlash(paths[i]) < filepath.ToSlash(paths[j]) })
	return sdl.ParsePaths(paths)
}

// GlobSchema expands only spec. The checkout directory may itself contain
// glob metacharacters and must be literal for both merge checks and loading.
func GlobSchema(dir, spec string) ([]string, error) {
	if filepath.Separator != '\\' {
		dir = strings.ReplaceAll(dir, `\`, `\\`)
	}
	dir = strings.NewReplacer("[", "[[]", "*", "[*]", "?", "[?]").Replace(dir)
	return filepath.Glob(filepath.Join(dir, spec))
}
