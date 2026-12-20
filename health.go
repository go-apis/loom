package loom

import (
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"sync"
	"time"
)

// StorageHealthConfig applies to this client's service across all namespaces.
// Interval zero disables storage scans. Positive intervals must be at least one minute.
// Positive byte limits warn at equality and when growth projects a crossing within a day.
type StorageHealthConfig struct {
	Interval              time.Duration
	ServiceWarningBytes   int64
	AggregateWarningBytes map[string]int64
}

func (cfg StorageHealthConfig) validate(r *Registry) (StorageHealthConfig, error) {
	if cfg.Interval < 0 || cfg.Interval > 0 && cfg.Interval < time.Minute || cfg.ServiceWarningBytes < 0 {
		return cfg, fmt.Errorf("loom: storage health requires a nonnegative limit and an interval of zero or at least one minute")
	}
	for name, limit := range cfg.AggregateWarningBytes {
		if r.aggregateDef(name) == nil || limit < 0 {
			return cfg, fmt.Errorf("loom: invalid storage health aggregate limit for %q", name)
		}
	}
	if cfg.Interval == 0 && (cfg.ServiceWarningBytes > 0 || len(cfg.AggregateWarningBytes) > 0) {
		return cfg, fmt.Errorf("loom: storage health limits require a sampling interval")
	}
	cfg.AggregateWarningBytes = maps.Clone(cfg.AggregateWarningBytes)
	return cfg, nil
}

// StorageFootprint measures event payloads and SQL archive records only.
type StorageFootprint struct {
	LogicalBytes    int64 `json:"estimated_logical_bytes"`
	RemoteEvents    int64 `json:"remote_events"`
	UnknownArchives int64 `json:"unknown_archives"`
}

// StorageSample is a single SQL observation over all namespaces of the service.
type StorageSample struct {
	At         time.Time                   `json:"at"`
	Service    StorageFootprint            `json:"service"`
	Aggregates map[string]StorageFootprint `json:"aggregates"`
}

// StorageEstimate compares retained observations for a single scope.
type StorageEstimate struct {
	Aggregate     string            `json:"aggregate,omitempty"` // empty for the service
	LimitState    string            `json:"limit_state"`         // off, unknown, below, approaching or reached
	WarningBytes  int64             `json:"warning_bytes"`
	Current       *StorageFootprint `json:"current"`
	BytesPerDay   *float64          `json:"bytes_per_day"`
	DaysToWarning *float64          `json:"days_to_warning"`
}

// HealthRunner reports the persisted checkpoint. Bus consumers have no SQL lag.
type HealthRunner struct {
	Runner     string `json:"runner"`
	Kind       string `json:"kind"`
	Lag        *int64 `json:"lag"`
	Stalled    bool   `json:"stalled"`
	FailingSeq int64  `json:"failing_seq,omitempty"`
	Attempts   int    `json:"attempts,omitempty"`
}

// HealthReport summarizes the operational checks made by this instance.
type HealthReport struct {
	Service                string            `json:"service"`
	State                  string            `json:"state"`
	Actions                []string          `json:"actions"`
	ArchiveStoreConfigured bool              `json:"archive_store_configured"`
	Runners                []HealthRunner    `json:"runners"`
	FailedEffects          *bool             `json:"failed_effects"`
	Estimates              []StorageEstimate `json:"estimates"`
	History                []StorageSample   `json:"history"`
}

type storageHealthSampler struct {
	config    StorageHealthConfig
	mu        sync.Mutex
	pending   bool
	attempted time.Time
	failed    bool
	history   []StorageSample
}

func (c *Client) readStorageSample(ctx context.Context, now time.Time) (StorageSample, error) {
	s := StorageSample{At: now, Aggregates: make(map[string]StorageFootprint, len(c.reg.Aggregates))}
	for _, a := range c.reg.Aggregates {
		s.Aggregates[a.Name] = StorageFootprint{}
	}
	rows, err := c.db.Query(ctx, `SELECT e.aggregate_type,
 sum(CASE WHEN e.archive_state=1 THEN coalesce(length(a.packed),0) ELSE `+c.payloadSizeSQL()+` END),
 count(*) FILTER (WHERE e.archive_state=1 AND substr(a.packed,1,1)=$2 AND length(a.packed)=$3),
 count(*) FILTER (WHERE e.archive_state=1 AND (a.packed IS NULL OR NOT (
 (substr(a.packed,1,1)=$2 AND length(a.packed)=$3) OR (substr(a.packed,1,1)=$4 AND length(a.packed)>$5))))
 FROM loom_events e LEFT JOIN loom_event_archive a ON a.seq=e.global_seq
 WHERE e.service=$1 GROUP BY e.aggregate_type`, c.reg.Service, []byte{remoteVersion}, binary.Size(archiveRef{}), []byte{1}, archiveHeader)
	if err != nil {
		return s, err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var f StorageFootprint
		if err := rows.Scan(&name, &f.LogicalBytes, &f.RemoteEvents, &f.UnknownArchives); err != nil {
			return s, err
		}
		if _, ok := s.Aggregates[name]; ok {
			s.Aggregates[name] = f
		}
		s.Service.LogicalBytes += f.LogicalBytes
		s.Service.RemoteEvents += f.RemoteEvents
		s.Service.UnknownArchives += f.UnknownArchives
	}
	return s, rows.Err()
}

const healthHistoryLimit = 24

func (c *Client) storageHistory(ctx context.Context, now time.Time) ([]StorageSample, string) {
	h := &c.storageHealth
	if h.config.Interval == 0 {
		return nil, "Enable Config.StorageHealth.Interval to measure logical event storage."
	}
	h.mu.Lock()
	if !h.pending && (h.attempted.IsZero() || now.Sub(h.attempted) >= h.config.Interval) {
		h.pending = true
		h.attempted = now
		h.mu.Unlock()
		scanCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		sample, err := c.readStorageSample(scanCtx, now)
		cancel()
		h.mu.Lock()
		h.pending = false
		h.failed = err != nil
		if err == nil {
			if len(h.history) == healthHistoryLimit {
				h.history = h.history[1:]
			}
			h.history = append(h.history, sample)
		}
	}
	defer h.mu.Unlock()
	history := make([]StorageSample, len(h.history))
	for i, s := range h.history {
		history[i] = s
		history[i].Aggregates = maps.Clone(s.Aggregates)
	}
	if h.pending {
		return history, "Storage scan in progress. Refresh after it completes."
	}
	if h.failed {
		return history, "Storage scan failed. Check database connectivity, schema and query timeout before the next interval."
	}
	return history, ""
}

// Health reads runner and effect health and, when configured and due, samples storage.
// It performs no archive I/O. Unknown measurements remain nil.
func (c *Client) Health(ctx context.Context) HealthReport { return c.healthAt(ctx, time.Now().UTC()) }

func (c *Client) healthAt(ctx context.Context, now time.Time) HealthReport {
	d := HealthReport{Service: c.reg.Service, State: "ready", Actions: []string{}, ArchiveStoreConfigured: c.archiveStore != nil}
	_, runners, err := c.runners(ctx)
	if err != nil {
		d.issue("unknown", "Check database connectivity and checkpoint schema to read runner lag.")
	} else {
		d.Runners = make([]HealthRunner, 0, len(runners))
		for _, r := range runners {
			row := HealthRunner{Runner: r.Runner, Kind: r.Kind, Stalled: r.Stalled, FailingSeq: r.FailingSeq, Attempts: r.Attempts}
			if r.Kind != "process(bus)" {
				row.Lag = &r.Lag
			}
			d.Runners = append(d.Runners, row)
			if r.Stalled || r.Attempts > 0 {
				d.issue("warning", fmt.Sprintf("Inspect %s failures in Issues at sequence %d.", r.Runner, r.FailingSeq))
			} else if r.Lag > 0 {
				d.issue("warning", fmt.Sprintf("Check %s catch-up in Performance (%d sequence positions behind).", r.Runner, r.Lag))
			}
		}
	}
	var failed bool
	if err := c.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM loom_effects WHERE service=$1 AND status<>'done' AND status='failed')`, c.reg.Service).Scan(&failed); err != nil {
		d.issue("unknown", "Check database access to the effects journal.")
	} else {
		d.FailedEffects = &failed
		if failed {
			d.issue("warning", "Inspect failed effects in Issues.")
		}
	}
	history, reason := c.storageHistory(ctx, now)
	d.History = history
	if reason != "" {
		d.issue("unknown", reason)
	}
	cfg := c.storageHealth.config
	if reason == "" {
		d.checkColdArchives(history[len(history)-1].Service)
	} else {
		// Keep past observations visible, but do not use stale data as current.
		history = nil
	}
	d.addEstimate("", cfg.ServiceWarningBytes, history)
	for _, a := range c.reg.Aggregates {
		d.addEstimate(a.Name, cfg.AggregateWarningBytes[a.Name], history)
	}
	return d
}

func (d *HealthReport) issue(state, action string) {
	if d.State == "ready" || state == "warning" {
		d.State = state
	}
	d.Actions = append(d.Actions, action)
}

func (d *HealthReport) checkColdArchives(f StorageFootprint) {
	if f.UnknownArchives > 0 {
		d.issue("unknown", "Inspect unrecognized or missing SQL archive records with loom verify-archives.")
	}
	if f.RemoteEvents == 0 {
		return
	}
	if !d.ArchiveStoreConfigured {
		d.issue("warning", "Configure ArchiveStore on every reader before replaying cold events.")
	} else {
		d.issue("unknown", "Cold replay depends on external objects. Verify archive availability before replay.")
	}
}

func (s StorageSample) footprint(name string) StorageFootprint {
	if name == "" {
		return s.Service
	}
	return s.Aggregates[name]
}

func (d *HealthReport) addEstimate(name string, limit int64, history []StorageSample) {
	d.Estimates = append(d.Estimates, StorageEstimate{Aggregate: name, WarningBytes: limit})
	e := &d.Estimates[len(d.Estimates)-1]
	e.LimitState = "off"
	if limit > 0 {
		e.LimitState = "unknown"
	}
	if len(history) == 0 {
		return
	}
	first, last := history[0], history[len(history)-1]
	f := last.footprint(name)
	e.Current = &f
	if hours := last.At.Sub(first.At).Hours(); hours > 0 {
		rate := float64(f.LogicalBytes-first.footprint(name).LogicalBytes) * 24 / hours
		e.BytesPerDay = &rate
	}
	if limit == 0 {
		return
	}
	e.LimitState = "below"
	scope := name
	if name == "" {
		scope = "Service " + d.Service
	}
	if f.LogicalBytes >= limit {
		e.LimitState = "reached"
		days := 0.0
		e.DaysToWarning = &days
		d.issue("warning", scope+" reached its logical byte limit. Review retention and capacity.")
	} else if e.BytesPerDay != nil && *e.BytesPerDay > 0 {
		days := float64(limit-f.LogicalBytes) / *e.BytesPerDay
		e.DaysToWarning = &days
		if days <= 1 {
			e.LimitState = "approaching"
			d.issue("warning", scope+" is projected to reach its logical byte limit within a day. Review growth and retention.")
		}
	}
}
