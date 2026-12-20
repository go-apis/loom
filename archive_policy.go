package loom

import "time"

// ArchivePolicy is the effective retention rule for one aggregate. Age zero
// keeps events hot. EndedOnly applies the runtime's workflow predicates.
type ArchivePolicy struct {
	Age       time.Duration `json:"age_ns"`
	EndedOnly bool          `json:"ended_only"`
}

// ArchiveManifest contains only the policy metadata needed by loom archive.
// Export it from the same Config that the service uses at deployment time.
type ArchiveManifest struct {
	Version      int                      `json:"version"`
	Service      string                   `json:"service"`
	AllowRestore bool                     `json:"allow_restore"`
	Aggregates   map[string]ArchivePolicy `json:"aggregates"`
}

// ArchiveManifest snapshots the configured registry and workflow fallback age.
// Config.Registry must be populated, as for New. Exporting neither opens
// storage nor invokes aggregate implementations.
func (cfg Config) ArchiveManifest() ArchiveManifest {
	m := ArchiveManifest{
		Version:      1,
		Service:      cfg.Registry.Service,
		AllowRestore: !cfg.RetentionDryRun,
		Aggregates:   make(map[string]ArchivePolicy, len(cfg.Registry.Aggregates)),
	}
	for _, a := range cfg.Registry.Aggregates {
		m.Aggregates[a.Name] = archivePolicy(a, cfg.Retention)
	}
	return m
}

func archivePolicy(a *AggregateDef, fallback time.Duration) ArchivePolicy {
	p := ArchivePolicy{EndedOnly: a.Look != nil}
	if a.ArchiveDays > 0 {
		p.Age = time.Duration(a.ArchiveDays) * 24 * time.Hour
	} else if p.EndedOnly && fallback > 0 {
		p.Age = fallback
	}
	return p
}
