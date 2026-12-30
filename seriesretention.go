package loom

import (
	"context"
	"fmt"
	"time"
)

// How long a series keeps its rows: Config.SeriesRetention when it names the
// series, the schema's @retain otherwise. The two differ in precision.
// @retain counts whole days and expires at UTC midnight, which plain
// Postgres does by dropping day partitions alone. An override is exact to
// the second, so maintenance also deletes the rows before the cutoff from
// the partition or chunk the cutoff falls in.

// validateSeriesRetention refuses an override that names no series, or whose
// duration a policy could not keep exactly.
func (r *Registry) validateSeriesRetention(overrides map[string]time.Duration) error {
	names := map[string]bool{}
	for _, def := range r.Series {
		names[def.Name] = true
	}
	for name, keep := range overrides {
		if !names[name] {
			return fmt.Errorf("loom: Config.SeriesRetention names series %q, which the schema does not declare", name)
		}
		if keep < time.Second || keep%time.Second != 0 {
			return fmt.Errorf("loom: Config.SeriesRetention of series %s is %s, want a positive number of whole seconds", name, keep)
		}
	}
	return nil
}

// partitionedSeries reports whether Migrate creates def partitioned by day
// on plain Postgres. The schema alone decides it: an override of a series
// without @retain leaves its table as it is.
func partitionedSeries(def *SeriesDef) bool {
	return def.RetainDays > 0 && def.PartitionDDL != ""
}

// seriesRetentionSeconds is how long def's rows are kept; 0 is forever.
func (c *Client) seriesRetentionSeconds(def *SeriesDef) int64 {
	if keep, ok := c.seriesRetention[def.Name]; ok {
		return int64(keep / time.Second)
	}
	return int64(max(def.RetainDays, 0)) * 24 * 60 * 60
}

// seriesCutoff is the time before which def's rows have expired. Call it
// only for a series that has a retention.
func (c *Client) seriesCutoff(def *SeriesDef, now time.Time) time.Time {
	if keep, ok := c.seriesRetention[def.Name]; ok {
		return now.UTC().Add(-keep)
	}
	return now.UTC().Truncate(24*time.Hour).AddDate(0, 0, -def.RetainDays)
}

// expireSeriesRows deletes the expired rows of every overridden series on
// Postgres. Partition upkeep and TimescaleDB's own job drop whole days and
// chunks only.
func (c *Client) expireSeriesRows(ctx context.Context, tx dbConn, timescale bool) error {
	if len(c.seriesRetention) == 0 {
		return nil
	}
	if timescale {
		// A chunk that @compress reached may hold more expired rows than
		// TimescaleDB lets one statement decompress by default.
		if _, err := tx.Exec(ctx, `SELECT set_config(name, '0', true) FROM pg_settings
			WHERE name = 'timescaledb.max_tuples_decompressed_per_dml_transaction'`); err != nil {
			return fmt.Errorf("loom: series expiry: %w", err)
		}
	}
	for _, ss := range sortedSeries(c.series) {
		def := ss.def
		if _, ok := c.seriesRetention[def.Name]; !ok {
			continue
		}
		cutoff := c.seriesCutoff(def, time.Now())
		if timescale {
			// Only the owner may drop chunks. For any other role the DELETE
			// empties them and the policy drops them later.
			if _, err := tx.Exec(ctx, `SELECT drop_chunks(c.oid::regclass, older_than => $2::timestamptz)
				FROM pg_class c WHERE c.oid = $1::regclass AND pg_has_role(c.relowner, 'USAGE')`, def.Table, cutoff); err != nil {
				return fmt.Errorf("loom: drop chunks %s: %w", def.Table, err)
			}
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE service=$1 AND %s < $2`,
			def.Table, quoteIdent(def.Time)), c.reg.Service, cutoff); err != nil {
			return fmt.Errorf("loom: expire %s: %w", def.Table, err)
		}
	}
	return nil
}

// migrateSeriesRetentionPolicy makes def's retention the one its hypertable's
// policy has: it moves an existing policy, which add_retention_policy's
// if_not_exists would keep as it is, and removes the policy of a series that
// keeps its rows forever.
func (c *Client) migrateSeriesRetentionPolicy(ctx context.Context, def *SeriesDef) error {
	fail := func(err error) error { return fmt.Errorf("loom: retention policy %s: %w", def.Table, err) }
	seconds := c.seriesRetentionSeconds(def)
	if seconds == 0 {
		if _, err := c.db.Exec(ctx, `SELECT remove_retention_policy($1::regclass, if_exists => TRUE)`, def.Table); err != nil {
			return fail(err)
		}
		return nil
	}
	after := fmt.Sprintf("%d seconds", seconds)
	if _, ok := c.seriesRetention[def.Name]; !ok {
		after = fmt.Sprintf("%d days", def.RetainDays)
	}
	// Compared as text: '3 days' equals '72:00:00' as an interval, but goes
	// back a different time across a daylight-saving change.
	if _, err := c.db.Exec(ctx, `SELECT alter_job(j.job_id, config => (j.config - 'drop_created_before') || jsonb_build_object('drop_after', $2::text))
		FROM timescaledb_information.jobs j
		WHERE j.proc_name = 'policy_retention' AND j.hypertable_schema = current_schema() AND j.hypertable_name = $1
		  AND (j.config->>'drop_after')::interval::text IS DISTINCT FROM ($2::text)::interval::text`, def.Table, after); err != nil {
		return fail(err)
	}
	if _, err := c.db.Exec(ctx,
		`SELECT add_retention_policy($1::regclass, ($2::text)::interval, if_not_exists => TRUE)`,
		def.Table, after); err != nil {
		return fail(err)
	}
	return nil
}
