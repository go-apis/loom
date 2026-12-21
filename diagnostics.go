package loom

import (
	"context"
	"time"
)

// DiagnosticReport is the version 1 redacted readiness document. Nil measurements
// were unavailable. See docs/notes/diagnostics.md for status and scope.
type DiagnosticReport struct {
	Source      string             `json:"source"`
	Version     int                `json:"version"`
	Readiness   string             `json:"readiness"`
	Schema      string             `json:"schema"`
	Migration   string             `json:"migration"`
	Lag         *DiagnosticLag     `json:"lag"`
	Performance []DiagnosticAdvice `json:"performance"`
	Caches      *CacheReport       `json:"caches"`
	Archives    DiagnosticArchives `json:"archives"`
	NextSteps   []string           `json:"next_steps"`
}

// DiagnosticLag counts registered runners. MaxPositions excludes bus and
// inconsistent checkpoints. It is nil when there are no measurable runners.
type DiagnosticLag struct {
	Runners      int    `json:"runners"`
	Unknown      int    `json:"unknown"`
	Failing      int    `json:"failing"`
	MaxPositions *int64 `json:"max_positions"`
}

// DiagnosticAdvice uses registration order instead of emitting application names.
type DiagnosticAdvice struct {
	Replays       int64  `json:"replays"`
	SnapshotEvery *int   `json:"suggested_snapshot_every"`
	Reason        string `json:"reason"`
}

// DiagnosticArchives separates current SQL inventory from historical integrity evidence.
type DiagnosticArchives struct {
	Present  *bool                  `json:"present"`
	LastPage *DiagnosticArchivePage `json:"last_page"`
}

// DiagnosticArchivePage is the last successfully inspected service-wide page
// on this client. Integrity failures count as completed inspections.
type DiagnosticArchivePage struct {
	At           time.Time `json:"at"`
	After        int64     `json:"after"`
	LastSequence int64     `json:"last_sequence"`
	Checked      int       `json:"checked"`
	Verified     int       `json:"verified"`
}

func (d *DiagnosticReport) assess() {
	d.Readiness = "ready"
	d.NextSteps = []string{}
	issue := func(state, action string) {
		if d.Readiness == "ready" || state == "attention" {
			d.Readiness = state
		}
		d.NextSteps = append(d.NextSteps, action)
	}
	if d.Schema != "valid" {
		issue("attention", "Review project configuration and storage declarations.")
	}
	switch d.Migration {
	case "pending", "review":
		issue("attention", "Inspect the read-only migration plan.")
	case "unknown":
		issue("unknown", "Check the deployment catalog with read-only migration status.")
	}
	if d.Lag == nil || d.Lag.Unknown > 0 {
		issue("unknown", "Inspect runner checkpoints and bus consumer lag.")
	}
	if d.Lag != nil && (d.Lag.Failing > 0 || d.Lag.MaxPositions != nil && *d.Lag.MaxPositions > 0) {
		issue("attention", "Inspect runner failures and catch-up history.")
	}
	if d.Archives.Present == nil || *d.Archives.Present {
		issue("unknown", "Review archive inventory and service-wide verification coverage.")
		if p := d.Archives.LastPage; p != nil && p.Checked > p.Verified {
			issue("attention", "Inspect the last archive verification failure before replay.")
		}
	}
	for _, a := range d.Performance {
		if a.SnapshotEvery != nil {
			d.NextSteps = append(d.NextSteps, "Review snapshot interval advice against representative replay traffic.")
			break
		}
	}
}

// Diagnose checks portable storage declarations offline. An explicit existing
// SQLite file additionally enables read-only migration inspection.
func (s MigrationSchema) Diagnose(ctx context.Context, sqlitePath string, listIndexes bool) DiagnosticReport {
	d := s.diagnosticSchema(sqlitePath != "", listIndexes)
	d.Source = "project"
	if d.Schema == "valid" && sqlitePath != "" {
		if p, err := s.Plan(ctx, nil, sqlitePath, listIndexes); err == nil {
			d.Migration = p.Status
		}
	}
	d.assess()
	return d
}

func (s MigrationSchema) diagnosticSchema(sqlite, listIndexes bool) DiagnosticReport {
	d := DiagnosticReport{Version: 1, Schema: "invalid", Migration: "unknown"}
	if s.Version == 1 && s.Service != "" && s.Tables != nil && s.Series != nil {
		if _, _, err := s.expected(false, sqlite, listIndexes); err == nil {
			d.Schema = "valid"
		}
	}
	return d
}

// Diagnostics observes the registered storage schema, database and process-local
// measurements. It never verifies archives, invokes handlers or applies migrations.
func (c *Client) Diagnostics(ctx context.Context) DiagnosticReport {
	d := c.reg.MigrationSchema().diagnosticSchema(c.pool == nil, c.sqliteListIndexes)
	d.Source = "client"
	if p, err := c.MigrationPlan(ctx); err == nil {
		d.Migration = p.Status
	}
	if _, runners, err := c.runners(ctx); err == nil {
		lag := DiagnosticLag{Runners: len(runners)}
		for _, r := range runners {
			if r.Kind == "process(bus)" || r.Lag < 0 {
				lag.Unknown++
			} else if lag.MaxPositions == nil || r.Lag > *lag.MaxPositions {
				lag.MaxPositions = ptr(r.Lag)
			}
			if r.Attempts > 0 || r.Stalled {
				lag.Failing++
			}
		}
		d.Lag = &lag
	}
	if p := c.perf(); p != nil {
		w := p.window(15*time.Minute, "", nil)
		d.Performance = make([]DiagnosticAdvice, 0, len(c.reg.Aggregates))
		for _, a := range c.reg.Aggregates {
			advice := snapshotAdvice(a.Name, w.workloadTotals[a.Name], a.SnapshotEvery, c.cacheAggregates[a.Name])
			d.Performance = append(d.Performance, DiagnosticAdvice{advice.Replays, advice.SnapshotEvery, advice.Reason})
		}
	}
	d.Caches = ptr(c.CacheStats())
	var present bool
	if err := c.db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM loom_events WHERE service=$1 AND archive_state=1)", c.reg.Service).Scan(&present); err == nil {
		d.Archives.Present = &present
	}
	if p := c.lastArchivePage.Load(); p != nil {
		d.Archives.LastPage = ptr(*p)
	}
	d.assess()
	return d
}
