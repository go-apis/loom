package loom

import (
	"bytes"
	"context"
	"fmt"
	"time"
)

const retentionSweepEvery = time.Hour

func (c *Client) archiveAge(a *AggregateDef) time.Duration {
	return archivePolicy(a, c.retention).Age
}

func (c *Client) hasRetention() bool {
	if c.retentionDryRun {
		return false
	}
	for _, a := range c.reg.Aggregates {
		if c.archiveAge(a) > 0 {
			return true
		}
	}
	return false
}

func (c *Client) runRetention(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := c.sweepRetention(ctx); err != nil && ctx.Err() == nil {
			c.log.ErrorContext(ctx, "retention sweep failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Ordinary streams age one event at a time. A workflow must have finished
// and its LAST event must have aged out. The due row includes parked loops.
// Share the exact predicate between the dry run and the row-locking worker.
func eligibleSQL(endedOnly bool) string {
	s := `e.service=$1 AND e.aggregate_type=$2 AND e.archive_state=0 AND e.at<$3`
	if endedOnly {
		s += ` AND NOT EXISTS (SELECT 1 FROM loom_loop_due d WHERE d.service=e.service AND d.namespace=e.namespace AND d.aggregate_type=e.aggregate_type AND d.aggregate_id=e.aggregate_id)
 AND NOT EXISTS (SELECT 1 FROM loom_events n WHERE n.service=e.service AND n.namespace=e.namespace AND n.aggregate_type=e.aggregate_type AND n.aggregate_id=e.aggregate_id AND n.at>=$3)`
	}
	return s
}

func (c *Client) sweepRetention(ctx context.Context) error {
	for _, a := range c.reg.Aggregates {
		if c.archiveAge(a) == 0 {
			continue
		}
		if _, err := c.archiveEvents(ctx, a.Name); err != nil {
			return err
		}
	}
	return nil
}

// ArchiveEvents applies just this aggregate's configured policy. Earlier
// batches remain committed on error; retrying skips already archived rows.
// Under the same policy it archives the aggregate's settled resource attempts
// (resource_retention.go), which are not in the count.
func (c *Client) ArchiveEvents(ctx context.Context, aggregate string) (int, error) {
	ctx, leave, err := c.enter(ctx, "archive events")
	if err != nil {
		return 0, err
	}
	defer leave()
	return c.archiveEvents(ctx, aggregate)
}

func (c *Client) archiveEvents(ctx context.Context, aggregate string) (int, error) {
	if c.retentionDryRun {
		return 0, fmt.Errorf("loom: retention is in dry-run mode")
	}
	if err := c.reg.notForLedgers("archive", aggregate, keepsSteps); err != nil {
		return 0, err
	}
	a := c.reg.aggregateDef(aggregate)
	if a == nil || c.archiveAge(a) == 0 {
		return 0, fmt.Errorf("loom: no archive policy for %q", aggregate)
	}
	if err := c.looksAgain(ctx, c.db); err != nil {
		return 0, err
	}
	cutoff := c.workflowNow().Add(-c.archiveAge(a))
	var after int64
	total := 0
	for {
		n, last, err := c.archiveBatch(ctx, a, cutoff, after)
		if err != nil {
			return total, err
		}
		if n == 0 {
			if err := c.archiveResources(ctx, aggregate, cutoff); err != nil {
				return total, err
			}
			if c.archiveOffload {
				_, err = c.offloadArchives(ctx, aggregate)
			}
			return total, err
		}
		total += n
		after = last
	}
}

func (c *Client) archiveBatch(ctx context.Context, a *AggregateDef, cutoff time.Time, after int64) (int, int64, error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback(ctx)
	if c.pool != nil {
		var ok bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, "loom:archive:"+c.reg.Service+":"+a.Name).Scan(&ok); err != nil || !ok {
			return 0, 0, err
		}
	}
	batch, err := readArchiveRows(ctx, tx, `SELECT e.global_seq,e.data::text FROM loom_events e WHERE `+eligibleSQL(a.Look != nil)+` AND e.global_seq>$4 ORDER BY e.global_seq LIMIT 250 FOR UPDATE OF e`, c.reg.Service, a.Name, cutoff, after)
	if err != nil || len(batch) == 0 {
		return 0, 0, err
	}
	for _, r := range batch {
		packed, err := packEvent(r.payload)
		if err != nil {
			return 0, 0, err
		}
		packed = append(packed, c.archiveIdentity(r.seq, packed)...)
		var stored []byte
		if err := tx.QueryRow(ctx, `INSERT INTO loom_event_archive(seq,packed,raw_bytes) VALUES ($1,$2,$3) RETURNING packed`, r.seq, packed, len(r.payload)).Scan(&stored); err != nil {
			return 0, 0, err
		}
		verified, err := eventPayload(nil, stored)
		if err != nil || !bytes.Equal(verified, r.payload) || !bytes.Equal(stored, packed) {
			return 0, 0, fmt.Errorf("loom: archive verification failed at %d", r.seq)
		}
		if _, err := tx.Exec(ctx, `UPDATE loom_events SET data='null',archive_state=1 WHERE global_seq=$1`, r.seq); err != nil {
			return 0, 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, 0, err
	}
	return len(batch), batch[len(batch)-1].seq, nil
}

// RetentionPreview reports logical payload sizes (not physical disk space).
type RetentionPreview struct {
	Aggregate             string     `json:"aggregate"`
	Policy                string     `json:"policy"`
	Hot                   int64      `json:"hot"`
	HotBytes              int64      `json:"hot_bytes"`
	Archived              int64      `json:"archived"`
	ArchiveBytes          int64      `json:"archive_bytes"`    // local payloads and remote references
	Offloaded             int64      `json:"offloaded"`        // subset of Archived
	OffloadOversize       int64      `json:"offload_oversize"` // local v1 events too large to offload
	OffloadOversizeReason string     `json:"offload_oversize_reason,omitempty"`
	Pinned                int64      `json:"pinned"`
	Eligible              int64      `json:"eligible"`
	EligibleBytes         int64      `json:"eligible_bytes"`
	LastDay               int64      `json:"last_day"`
	Oldest                *time.Time `json:"oldest,omitempty"`
}

// PreviewRetention is read-only. Counts are live estimates; execution
// rechecks age, workflow status and restoration pins under the row lock.
func (c *Client) PreviewRetention(ctx context.Context) ([]RetentionPreview, error) {
	now := nowUTC()
	stats, err := c.retentionStats(ctx, now, "", nil)
	if err != nil {
		return nil, err
	}
	out := make([]RetentionPreview, 0, len(c.reg.Aggregates))
	for _, a := range c.reg.Aggregates {
		p, err := c.retentionPreview(ctx, now, a.Name, archivePolicy(a, c.retention), stats[a.Name], "", nil)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, nil
}

// PreviewArchive reports inventory and eligibility for an exact aggregate and
// namespace using its deployment policy. Like PreviewRetention, it only reads.
func (c *Client) PreviewArchive(ctx context.Context, aggregate, namespace string, policy ArchivePolicy) (RetentionPreview, error) {
	if err := c.reg.notForLedgers("archive", aggregate, keepsSteps); err != nil {
		return RetentionPreview{}, err
	}
	now := nowUTC()
	stats, err := c.retentionStats(ctx, now, " AND e.aggregate_type=$6 AND e.namespace=$7", []any{aggregate, namespace})
	if err != nil {
		return RetentionPreview{}, err
	}
	return c.retentionPreview(ctx, now, aggregate, policy, stats[aggregate], " AND e.namespace=$4", []any{namespace})
}

func (c *Client) payloadSizeSQL() string {
	if c.pool == nil {
		return `length(CAST(e.data AS blob))`
	}
	return `octet_length(e.data::text)`
}

func (c *Client) retentionStats(ctx context.Context, now time.Time, scope string, args []any) (map[string]RetentionPreview, error) {
	size := c.payloadSizeSQL()
	rows, err := c.db.Query(ctx, `SELECT e.aggregate_type,
 count(*) FILTER (WHERE archive_state<>1),coalesce(sum(`+size+`) FILTER (WHERE archive_state<>1),0),
 count(*) FILTER (WHERE archive_state=1),coalesce(sum(length(a.packed)),0),count(*) FILTER (WHERE substr(a.packed,1,1)=$3),
 count(*) FILTER (WHERE archive_state=1 AND length(a.packed)>$4 AND substr(a.packed,1,1)=$5),
 count(*) FILTER (WHERE archive_state=2),count(*) FILTER (WHERE e.at>=$2),min(e.at)
 FROM loom_events e LEFT JOIN loom_event_archive a ON e.global_seq=a.seq WHERE e.service=$1`+scope+` GROUP BY e.aggregate_type`, append([]any{c.reg.Service, now.Add(-24 * time.Hour), []byte{remoteVersion}, c.maxPackedBytes, []byte{1}}, args...)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	stats := map[string]RetentionPreview{}
	for rows.Next() {
		var p RetentionPreview
		var oldest any
		if err := rows.Scan(&p.Aggregate, &p.Hot, &p.HotBytes, &p.Archived, &p.ArchiveBytes, &p.Offloaded, &p.OffloadOversize, &p.Pinned, &p.LastDay, &oldest); err != nil {
			return nil, err
		}
		if p.OffloadOversize > 0 {
			p.OffloadOversizeReason = fmt.Sprintf("Packed event exceeds the %d-byte offload limit and stays in SQL.", c.maxPackedBytes)
		}
		switch v := oldest.(type) {
		case time.Time:
			p.Oldest = &v
		case int64:
			t := time.UnixMicro(v).UTC()
			p.Oldest = &t
		}
		stats[p.Aggregate] = p
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return stats, nil
}

func (c *Client) retentionPreview(ctx context.Context, now time.Time, aggregate string, policy ArchivePolicy, p RetentionPreview, scope string, args []any) (RetentionPreview, error) {
	p.Aggregate = aggregate
	p.Policy = "Keep"
	if age := policy.Age; age > 0 {
		p.Policy = "Archive after " + age.String()
		if age%(24*time.Hour) == 0 {
			p.Policy = fmt.Sprintf("Archive after %dd", age/(24*time.Hour))
		}
		if policy.EndedOnly {
			p.Policy += " (ended only)"
		}
		if err := c.db.QueryRow(ctx, `SELECT count(*),coalesce(sum(`+c.payloadSizeSQL()+`),0) FROM loom_events e WHERE `+eligibleSQL(policy.EndedOnly)+scope, append([]any{c.reg.Service, aggregate, now.Add(-age)}, args...)...).Scan(&p.Eligible, &p.EligibleBytes); err != nil {
			return RetentionPreview{}, err
		}
	}
	return p, nil
}
