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
	files := p.files
	res := &Result{}
	// Check every destination before replacing anything.
	for path := range files {
		if _, err := existingOutput(path); err != nil {
			return nil, err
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
		path := filepath.Join(p.cfg.Dir, name)
		owner, err := p.stubOwner(path, name, content)
		if err != nil {
			return nil, err
		}
		if owner != "" {
			res.Skipped = append(res.Skipped, owner)
			continue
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

// existingOutput returns nil for a missing file and rejects files not owned by Loom.
func existingOutput(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil, nil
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
	return existing, nil
}

// stubOwner returns an existing implementation, if any. Stubs are never replaced.
func (p *GenerationPlan) stubOwner(path, name, content string) (string, error) {
	if _, err := os.Lstat(path); err == nil {
		return path, nil
	} else if !os.IsNotExist(err) {
		return "", err
	}
	if owner := declaredElsewhere(path, content); owner != "" {
		return owner, nil
	}
	if name == "registry.go" {
		cfg := p.cfg
		return registryElsewhere(cfg.Dir, filepath.Join(cfg.Dir, cfg.GenDir), filepath.Base(cfg.GenDir), path), nil
	}
	return "", nil
}
