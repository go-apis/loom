package gen

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/go-apis/loom/schema"
)

// GenerationPlan snapshots one render, including the templates for missing
// stubs. Its disk checks always read the current files. Rebuild the plan if
// the schema, configuration or wiring inputs change. As with Generate, keep
// the working directory fixed when using relative paths.
type GenerationPlan struct {
	cfg   Config
	dirs  []string
	files map[string][]byte
	stubs map[string]string
}

// Plan renders a service without writing to disk.
func Plan(s *schema.Schema, cfg Config) (*GenerationPlan, error) {
	g, err := prepare(s, cfg)
	if err != nil {
		return nil, err
	}
	files, err := g.render()
	if err != nil {
		return nil, err
	}
	return &GenerationPlan{cfg: g.cfg, dirs: g.genDirs(), files: files, stubs: g.stubs()}, nil
}

// File returns a copy of a generated output by path, never a stub.
func (p *GenerationPlan) File(path string) ([]byte, bool) {
	body, ok := p.files[path]
	return bytes.Clone(body), ok
}

// Check compares this snapshot to disk with the same semantics as Check.
func (p *GenerationPlan) Check() (stale, missing []string, err error) {
	files := p.files
	for path, want := range files {
		got, err := os.ReadFile(path)
		if os.IsNotExist(err) {
			missing = append(missing, path)
		} else if err != nil {
			return nil, nil, err
		} else if !bytes.Equal(got, want) {
			stale = append(stale, path)
		}
	}
	for _, dir := range p.dirs {
		orphans, err := orphanGenFiles(dir, files)
		if err != nil {
			return nil, nil, err
		}
		stale = append(stale, orphans...)
	}
	sort.Strings(stale)
	sort.Strings(missing)
	return stale, missing, nil
}

// Apply writes the rendered files, prunes orphans, and creates missing
// stubs. Ownership is checked at apply time, not just at plan time.
func (p *GenerationPlan) Apply() (*Result, error) {
	cfg, files := p.cfg, p.files
	res := &Result{}
	// Opting in can introduce many new filenames. Check them all before
	// replacing anything, including when reverting to the grouped layout.
	for path := range files {
		info, err := os.Lstat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("gen: refusing to overwrite nonregular file %s", path)
		}
		existing, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if !HasGeneratedHeader(path, existing) {
			return nil, fmt.Errorf("gen: refusing to overwrite %s without Loom generated header", path)
		}
	}
	for path, out := range files {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, err
		}
		if err := os.WriteFile(path, out, 0o644); err != nil {
			return nil, err
		}
		res.Written = append(res.Written, path)
	}

	for _, dir := range p.dirs {
		orphans, err := orphanGenFiles(dir, files)
		if err != nil {
			return nil, err
		}
		for _, path := range orphans {
			if err := os.Remove(path); err != nil {
				return nil, err
			}
			res.Removed = append(res.Removed, path)
		}
	}

	for name, content := range p.stubs {
		path := filepath.Join(cfg.Dir, name)
		if _, err := os.Stat(path); err == nil {
			res.Skipped = append(res.Skipped, path)
			continue
		}
		if owner := declaredElsewhere(path, content); owner != "" {
			// the implementation lives in a file named otherwise
			res.Skipped = append(res.Skipped, owner)
			continue
		}
		if name == "registry.go" {
			if owner := registryElsewhere(cfg.Dir, filepath.Join(cfg.Dir, cfg.GenDir), filepath.Base(cfg.GenDir), path); owner != "" {
				// the registry is built in another package
				res.Skipped = append(res.Skipped, owner)
				continue
			}
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, err
		}
		if err := os.WriteFile(path, gofmt(path, content), 0o644); err != nil {
			return nil, err
		}
		res.Written = append(res.Written, path)
	}
	sort.Strings(res.Written)
	sort.Strings(res.Skipped)
	sort.Strings(res.Removed)
	return res, nil
}
