package gen

import (
	"bytes"
	"path/filepath"
	"sort"
)

// Change describes a pending content change. A nil Before indicates a new
// file (including a missing implementation stub); a nil After means removal.
type Change struct {
	Path          string
	Before, After []byte
}

// Preview compares a plan to disk without writing. It excludes unchanged
// outputs and implemented stubs. The returned changes are ordered by path
// and may be modified without changing the plan.
func (p *GenerationPlan) Preview() ([]Change, error) {
	var changes []Change
	for path, out := range p.files {
		old, err := existingOutput(path)
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(old, out) {
			changes = append(changes, Change{path, old, bytes.Clone(out)})
		}
	}
	for _, dir := range p.dirs {
		paths, err := orphanGenFiles(dir, p.files)
		if err != nil {
			return nil, err
		}
		for _, path := range paths {
			old, err := existingOutput(path)
			if err != nil {
				return nil, err
			}
			if old != nil {
				changes = append(changes, Change{path, old, nil})
			}
		}
	}
	for name, content := range p.stubs {
		path := filepath.Join(p.cfg.Dir, name)
		owner, err := p.stubOwner(path, name, content)
		if err != nil {
			return nil, err
		}
		if owner == "" {
			changes = append(changes, Change{path, nil, gofmt(path, content)})
		}
	}
	sort.Slice(changes, func(i, j int) bool { return changes[i].Path < changes[j].Path })
	return changes, nil
}
